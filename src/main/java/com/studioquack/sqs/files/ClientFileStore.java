package com.studioquack.sqs.files;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.studioquack.sqs.execution.crypto.ExecutionContextCrypto;
import com.studioquack.sqs.execution.store.ExecutionContextRepository;
import com.studioquack.sqs.runtime.SubProcessCompletionRegistry;
import com.studioquack.sqs.secrets.OwnerOnlyFiles;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.SecureRandom;
import java.time.OffsetDateTime;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * The single secure path every file on the client travels. Duckbot attachments, webhook uploads
 * relayed as base64, a node's deploy-time {@code file} parameter, an oversized parameter spilled
 * out of the execution context, and anything handed between sandboxes all go through here.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class ClientFileStore {

    /** Prefix marking a parameter value as a handle into this store. */
    public static final String REF_PREFIX = "sq-file:";

    /** Reclaimed when the run reaches a terminal state. */
    public static final String SCOPE_RUN = "RUN";
    /** Reclaimed when the workflow's deployment is replaced or removed. */
    public static final String SCOPE_DEPLOY = "DEPLOY";

    /** Key inside the sealed envelope holding the base64 content. */
    private static final String CONTENT_KEY = "b64";
    /** Envelope keys when payloads > {@link #OFFLOAD_THRESHOLD_BYTES} are stream-encrypted to disk. */
    private static final String OFFLOAD_FILE_KEY = "offloadFile";
    private static final String OFFLOAD_DEK_KEY = "dek";
    private static final String OFFLOAD_IV_KEY = "iv";

    /** Hard per-file ceiling (256 MiB) preventing unbounded heap/disk allocation. */
    public static final long HARD_MAX_BYTES = 268_435_456L;
    /** Files strictly larger than 8 MiB stream-encrypt to {@code <dataDir>/files/<id>.sqf}. */
    public static final long OFFLOAD_THRESHOLD_BYTES = 8L * 1024 * 1024;

    private static final int GCM_IV_BYTES = 12;
    private static final int GCM_TAG_BITS = 128;
    private static final int STREAM_CHUNK_BYTES = 64 * 1024;
    private static final Pattern SAFE_FILE_ID = Pattern.compile("^[A-Za-z0-9_-]{1,64}$");
    private static final SecureRandom RANDOM = new SecureRandom();

    private final ClientFileRepository repository;
    private final ExecutionContextCrypto crypto;
    private final ObjectMapper objectMapper;

    /**
     * Per-file ceiling (capped at {@link #HARD_MAX_BYTES}). Payloads above 8 MiB offload encrypted
     * to {@code <dataDir>/files/<uuid>.sqf} so large Docling and Duckbot files never OOM the DB envelope.
     */
    @Value("${sqs.files.max-bytes:268435456}")
    private long maxBytes = HARD_MAX_BYTES;

    @Value("${sqs.data-dir:${SQS_DATA_DIR:./data}}")
    private String dataDir = "./data";

    @Autowired(required = false)
    private ObjectProvider<SubProcessCompletionRegistry> subProcessCompletionRegistry;

    @Autowired(required = false)
    private ObjectProvider<ExecutionContextRepository> executionContextRepository;

    /** What a caller gets back when resolving a ref. */
    public record StoredFile(String id, String fileName, String mimeType, long size, byte[] content) { }

    /** True when {@code value} is a handle into this store. */
    public static boolean isRef(Object value) {
        return value instanceof String s && s.startsWith(REF_PREFIX);
    }

    /**
     * Seals {@code content} and returns its {@code sq-file:<id>} handle.
     *
     * @throws IllegalArgumentException when the file exceeds {@link #maxBytes}, so an oversized input
     *                                  fails where the caller can report it rather than mid-execution
     */
    @Transactional
    public String store(String scope, String scopeKey, String fileName, String mimeType, byte[] content) {
        if (content == null) {
            throw new IllegalArgumentException("file content is required");
        }
        long effectiveMax = effectiveMaxBytes();
        if (content.length > effectiveMax) {
            throw new IllegalArgumentException(
                    "file '" + safeName(fileName) + "' is " + content.length
                            + " bytes, above the " + effectiveMax + " byte client limit");
        }
        String id = UUID.randomUUID().toString();
        String name = safeName(fileName);

        Path offloadedPath = null;
        String envelope;
        if (content.length > OFFLOAD_THRESHOLD_BYTES) {
            byte[] dek = new byte[32];
            byte[] iv = new byte[GCM_IV_BYTES];
            RANDOM.nextBytes(dek);
            RANDOM.nextBytes(iv);
            try {
                offloadedPath = writeOffloadedCiphertext(id, content, dek, iv);
                Map<String, Object> plain = new LinkedHashMap<>(3);
                plain.put(OFFLOAD_FILE_KEY, id + ".sqf");
                plain.put(OFFLOAD_DEK_KEY, Base64.getEncoder().encodeToString(dek));
                plain.put(OFFLOAD_IV_KEY, Base64.getEncoder().encodeToString(iv));
                envelope = writeEnvelope(crypto.sealMap(plain, id), id);
            } finally {
                Arrays.fill(dek, (byte) 0);
            }
        } else {
            Map<String, Object> plain = new LinkedHashMap<>();
            plain.put(CONTENT_KEY, Base64.getEncoder().encodeToString(content));
            envelope = writeEnvelope(crypto.sealMap(plain, id), id);
        }

        try {
            repository.save(ClientFileEntity.builder()
                    .id(id)
                    .scope(scope == null ? SCOPE_RUN : scope)
                    .scopeKey(scopeKey == null ? "" : scopeKey)
                    .fileName(name)
                    .mimeType(mimeType)
                    .sizeBytes(content.length)
                    .contentEnvelope(envelope)
                    .createdAt(OffsetDateTime.now())
                    .build());
        } catch (RuntimeException ex) {
            if (offloadedPath != null) {
                deleteOffloadedQuietly(offloadedPath);
            }
            throw ex;
        }

        log.debug("client-file.stored id={} name={} bytes={} offloaded={} scope={}/{}",
                id, name, content.length, offloadedPath != null, scope, scopeKey);
        return REF_PREFIX + id;
    }

    /**
     * Builds a {@link FileAccessScope} covering {@code runId}, its full parent/child sub-PI family
     * tree, {@code workflowId} (plus draft base id), and any workflow ids recorded for those runs.
     */
    public FileAccessScope buildAccessScope(String runId, String workflowId) {
        Set<String> runs = new LinkedHashSet<>();
        if (runId != null && !runId.isBlank()) {
            runs.add(runId.trim());
            SubProcessCompletionRegistry reg = subProcessCompletionRegistry == null
                    ? null : subProcessCompletionRegistry.getIfAvailable();
            if (reg != null) {
                runs.addAll(reg.familyRunIds(runId.trim()));
            }
        }
        Set<String> workflows = new LinkedHashSet<>();
        if (workflowId != null && !workflowId.isBlank()) {
            workflows.add(workflowId.trim());
        }
        if (!runs.isEmpty()) {
            ExecutionContextRepository ctxRepo = executionContextRepository == null
                    ? null : executionContextRepository.getIfAvailable();
            if (ctxRepo != null) {
                try {
                    for (String wf : ctxRepo.findDistinctWorkflowIdsByExecutionIdIn(runs)) {
                        if (wf != null && !wf.isBlank()) {
                            workflows.add(wf.trim());
                        }
                    }
                } catch (RuntimeException ignored) {
                    // Best-effort metadata lookup.
                }
            }
        }
        return FileAccessScope.of(runs, workflows);
    }

    /**
     * Resolves a {@code sq-file:<id>} handle strictly within {@code access} ({@code SCOPE_RUN} in
     * {@code allowedRunIds} or {@code SCOPE_DEPLOY} in {@code allowedWorkflowIds}).
     */
    @Transactional(readOnly = true)
    public Optional<StoredFile> resolveScoped(Object ref, FileAccessScope access) {
        if (!isRef(ref)) {
            return Optional.empty();
        }
        if (access == null) {
            return resolveUnscoped((String) ref);
        }
        String id = ((String) ref).substring(REF_PREFIX.length());
        ClientFileEntity entity = repository.findById(id).orElse(null);
        if (entity == null) {
            log.warn("client-file.missing id={} — the referencing parameter cannot be materialised", id);
            return Optional.empty();
        }
        if (!access.permits(entity.getScope(), entity.getScopeKey())) {
            log.warn("client-file.scope_denied id={} entityScope={}/{} allowedRuns={} allowedWorkflows={}",
                    id, entity.getScope(), entity.getScopeKey(),
                    access.allowedRunIds(), access.allowedWorkflowIds());
            return Optional.empty();
        }
        byte[] content = openContent(entity);
        if (content == null) {
            return Optional.empty();
        }
        return Optional.of(new StoredFile(
                entity.getId(), entity.getFileName(), entity.getMimeType(), entity.getSizeBytes(), content));
    }

    /**
     * Resolves a {@code sq-file:<id>} handle, enforcing {@link FileAccessScope#current()} when a
     * thread-bound scope is active and falling back to unscoped lookup for internal/test callers.
     */
    @Transactional(readOnly = true)
    public Optional<StoredFile> resolve(Object ref) {
        FileAccessScope current = FileAccessScope.current();
        if (current != null) {
            return resolveScoped(ref, current);
        }
        if (!isRef(ref)) {
            return Optional.empty();
        }
        return resolveUnscoped((String) ref);
    }

    private Optional<StoredFile> resolveUnscoped(String ref) {
        String id = ref.substring(REF_PREFIX.length());
        ClientFileEntity entity = repository.findById(id).orElse(null);
        if (entity == null) {
            log.warn("client-file.missing id={} — the referencing parameter cannot be materialised", id);
            return Optional.empty();
        }
        byte[] content = openContent(entity);
        if (content == null) {
            return Optional.empty();
        }
        return Optional.of(new StoredFile(
                entity.getId(), entity.getFileName(), entity.getMimeType(), entity.getSizeBytes(), content));
    }

    /** Everything held for one run or one workflow's deployment. */
    @Transactional(readOnly = true)
    public List<ClientFileEntity> listForScope(String scope, String scopeKey) {
        return repository.findByScopeAndScopeKey(scope, scopeKey);
    }

    /** Reclaims a run's files on terminal status, or a workflow's on redeploy. @return rows removed. */
    @Transactional
    public long deleteScope(String scope, String scopeKey) {
        if (scope == null || scopeKey == null || scopeKey.isBlank()) {
            return 0;
        }
        List<String> ids = repository.findIdsByScopeAndScopeKey(scope, scopeKey);
        long removed = repository.deleteByScopeAndScopeKey(scope, scopeKey);
        unlinkOffloadedIds(ids);
        if (removed > 0) {
            log.debug("client-file.scope_cleared scope={}/{} files={}", scope, scopeKey, removed);
        }
        return removed;
    }

    /** Bulk-reclaims {@code SCOPE_RUN} rows and any offloaded {@code .sqf} files for {@code runIds}. */
    @Transactional
    public int deleteRunScopes(Collection<String> runIds) {
        if (runIds == null || runIds.isEmpty()) {
            return 0;
        }
        List<String> ids = repository.findIdsByScopeAndScopeKeyIn(SCOPE_RUN, runIds);
        int removed = repository.deleteByScopeAndScopeKeyIn(SCOPE_RUN, runIds);
        unlinkOffloadedIds(ids);
        return removed;
    }

    /** Backstop for rows whose owning run never reported terminal. @return rows removed. */
    @Transactional
    public long deleteOlderThan(OffsetDateTime cutoff) {
        List<String> ids = repository.findIdsByCreatedAtBefore(cutoff);
        long removed = repository.deleteByCreatedAtBefore(cutoff);
        unlinkOffloadedIds(ids);
        return removed;
    }

    private String writeEnvelope(Map<String, Object> sealed, String id) {
        try {
            return objectMapper.writeValueAsString(sealed);
        } catch (Exception e) {
            // Fail loud, matching the execution-context policy: silently storing unsealed content
            // would put file plaintext in the database without anyone noticing.
            throw new IllegalStateException("client-file: could not serialise sealed envelope for " + id, e);
        }
    }

    private long effectiveMaxBytes() {
        return maxBytes <= 0 ? HARD_MAX_BYTES : Math.min(maxBytes, HARD_MAX_BYTES);
    }

    private Path resolveFilesDir() throws IOException {
        String base = (dataDir == null || dataDir.isBlank()) ? "./data" : dataDir.trim();
        Path dir = Path.of(base).toAbsolutePath().normalize().resolve("files");
        return OwnerOnlyFiles.ensureOwnerOnlyDir(dir);
    }

    private Path resolveSafeOffloadPath(String id) throws IOException {
        if (id == null || !SAFE_FILE_ID.matcher(id).matches()) {
            throw new IOException("Invalid client file id");
        }
        Path filesDir = resolveFilesDir();
        Path target = filesDir.resolve(id + ".sqf").normalize();
        if (!filesDir.equals(target.getParent())) {
            throw new IOException("Refusing escaped client file path");
        }
        if (Files.exists(target, LinkOption.NOFOLLOW_LINKS) && Files.isSymbolicLink(target)) {
            throw new IOException("Refusing symbolic link client file: " + target);
        }
        return target;
    }

    private Path writeOffloadedCiphertext(String id, byte[] content, byte[] dek, byte[] iv) {
        try {
            Path target = resolveSafeOffloadPath(id);
            Path filesDir = target.getParent();
            Path tmp = OwnerOnlyFiles.createOwnerOnlyTempFile(filesDir, id + ".", ".tmp", false);
            boolean moved = false;
            try {
                Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
                cipher.init(Cipher.ENCRYPT_MODE, new SecretKeySpec(dek, "AES"),
                        new GCMParameterSpec(GCM_TAG_BITS, iv));
                cipher.updateAAD(id.getBytes(StandardCharsets.UTF_8));
                try (FileChannel ch = FileChannel.open(
                        tmp,
                        StandardOpenOption.WRITE,
                        StandardOpenOption.TRUNCATE_EXISTING,
                        LinkOption.NOFOLLOW_LINKS)) {
                    int offset = 0;
                    while (offset < content.length) {
                        int chunk = Math.min(STREAM_CHUNK_BYTES, content.length - offset);
                        byte[] enc = cipher.update(content, offset, chunk);
                        if (enc != null && enc.length > 0) {
                            writeAll(ch, enc);
                        }
                        offset += chunk;
                    }
                    byte[] tail = cipher.doFinal();
                    if (tail != null && tail.length > 0) {
                        writeAll(ch, tail);
                    }
                    ch.force(true);
                }
                try {
                    Files.move(tmp, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
                } catch (AtomicMoveNotSupportedException ignored) {
                    Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING);
                }
                moved = true;
                OwnerOnlyFiles.restrictFileToOwner(target);
                return target;
            } finally {
                if (!moved) {
                    deleteOffloadedQuietly(tmp);
                }
            }
        } catch (Exception e) {
            throw new IllegalStateException("client-file: failed to stream-encrypt offloaded file " + id, e);
        }
    }

    private static void writeAll(FileChannel ch, byte[] data) throws IOException {
        ByteBuffer buf = ByteBuffer.wrap(data);
        while (buf.hasRemaining()) {
            ch.write(buf);
        }
    }

    private byte[] readOffloadedCiphertext(String id, Map<String, Object> plain, long expectedSize) throws Exception {
        Object dekObj = plain.get(OFFLOAD_DEK_KEY);
        Object ivObj = plain.get(OFFLOAD_IV_KEY);
        if (dekObj == null || ivObj == null) {
            log.warn("client-file.unreadable id={} — offload envelope missing key material", id);
            return null;
        }
        byte[] dek = Base64.getDecoder().decode(String.valueOf(dekObj));
        byte[] iv = Base64.getDecoder().decode(String.valueOf(ivObj));
        try {
            Path target = resolveSafeOffloadPath(id);
            if (!Files.exists(target, LinkOption.NOFOLLOW_LINKS)) {
                log.warn("client-file.missing_offload id={}", id);
                return null;
            }
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(Cipher.DECRYPT_MODE, new SecretKeySpec(dek, "AES"),
                    new GCMParameterSpec(GCM_TAG_BITS, iv));
            cipher.updateAAD(id.getBytes(StandardCharsets.UTF_8));
            int initialCap = (int) Math.max(0L, Math.min(expectedSize, 1024 * 1024L));
            ByteArrayOutputStream out = new ByteArrayOutputStream(initialCap);
            byte[] buf = new byte[STREAM_CHUNK_BYTES];
            long maxCipherBytes = HARD_MAX_BYTES + 64;
            long totalRead = 0;
            try (InputStream in = Files.newInputStream(target, StandardOpenOption.READ, LinkOption.NOFOLLOW_LINKS)) {
                int n;
                while ((n = in.read(buf)) >= 0) {
                    if (n == 0) {
                        continue;
                    }
                    totalRead += n;
                    if (totalRead > maxCipherBytes) {
                        throw new IOException("Offloaded client file exceeds hard ceiling");
                    }
                    byte[] dec = cipher.update(buf, 0, n);
                    if (dec != null && dec.length > 0) {
                        out.write(dec);
                    }
                }
                byte[] tail = cipher.doFinal();
                if (tail != null && tail.length > 0) {
                    out.write(tail);
                }
            }
            return out.toByteArray();
        } finally {
            Arrays.fill(dek, (byte) 0);
        }
    }

    private void unlinkOffloadedIds(List<String> ids) {
        if (ids == null || ids.isEmpty()) {
            return;
        }
        for (String id : ids) {
            if (id == null || !SAFE_FILE_ID.matcher(id).matches()) {
                continue;
            }
            try {
                Path target = resolveSafeOffloadPath(id);
                Files.deleteIfExists(target);
            } catch (IOException ignored) {
                // Best-effort file unlink after DB commit.
            }
        }
    }

    private static void deleteOffloadedQuietly(Path p) {
        try {
            Files.deleteIfExists(p);
        } catch (IOException ignored) {
        }
    }

    @SuppressWarnings("unchecked")
    private byte[] openContent(ClientFileEntity entity) {
        try {
            Map<String, Object> stored = objectMapper.readValue(entity.getContentEnvelope(), Map.class);
            Map<String, Object> plain = crypto.openMap(stored, entity.getId());
            if (plain == null) {
                log.warn("client-file.unreadable id={} — envelope carried no content", entity.getId());
                return null;
            }
            if (plain.get(OFFLOAD_FILE_KEY) != null) {
                return readOffloadedCiphertext(entity.getId(), plain, entity.getSizeBytes());
            }
            Object b64 = plain.get(CONTENT_KEY);
            if (b64 == null) {
                log.warn("client-file.unreadable id={} — envelope carried no content", entity.getId());
                return null;
            }
            return Base64.getDecoder().decode(String.valueOf(b64));
        } catch (Exception e) {

            log.warn("client-file.open_failed id={} type={}", entity.getId(), e.getClass().getSimpleName());
            return null;
        }
    }

    /**
     * Any separator is dropped and the remainder is restricted to an allowlist, which also keeps
     * shell-significant characters out of the bootstrap that decodes it.
     */
    static String safeName(String raw) {
        if (raw == null || raw.isBlank()) {
            return "file";
        }
        String base = raw.replace('\\', '/');
        int slash = base.lastIndexOf('/');
        if (slash >= 0) {
            base = base.substring(slash + 1);
        }
        base = base.replaceAll("[^A-Za-z0-9._-]", "_");
        // A name of dots only would still resolve to a directory entry.
        while (base.startsWith(".")) {
            base = base.substring(1);
        }
        if (base.isBlank()) {
            return "file";
        }
        return base.length() > 128 ? base.substring(base.length() - 128) : base;
    }
}
