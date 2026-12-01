package com.studioquack.sqs.files;

import com.studioquack.sqs.sandbox.SandboxJobRequest;
import com.studioquack.sqs.sandbox.oci.ContainerBootstrap;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HexFormat;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Turns {@code sq-file:} handles into real files inside the sandbox. Runs at dispatch, immediately
 * after inline secret resolution and before the context is baked into the script source — the
 * script must see the final value, and the bake is what freezes it.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class SandboxFileMaterializer {

    public static final int MAX_DEPTH = 32;
    /** Default sandbox /sandbox tmpfs size (64 MiB) when caller does not specify an override. */
    public static final long DEFAULT_TMPFS_BYTES = 64L * 1024 * 1024;
    /** Maximum share of the sandbox tmpfs that materialized files may consume (80%). */
    public static final double TMPFS_ATTACHMENT_RATIO = 0.80d;

    private final ClientFileStore clientFileStore;

    private static final class MaterializeState {
        final FileAccessScope scope;
        final long maxTotalBytes;
        final Map<String, SandboxJobRequest.AttachedFile> byId = new LinkedHashMap<>();
        final Map<String, String> claimedNames = new LinkedHashMap<>();
        final Set<Object> activePath = Collections.newSetFromMap(new IdentityHashMap<>());
        long totalBytes;

        MaterializeState(FileAccessScope scope, long effectiveTmpfsBytes) {
            this.scope = scope;
            long tmpfs = effectiveTmpfsBytes > 0 ? effectiveTmpfsBytes : DEFAULT_TMPFS_BYTES;
            this.maxTotalBytes = Math.max(1L, (long) (tmpfs * TMPFS_ATTACHMENT_RATIO));
        }

        void addFile(String id, SandboxJobRequest.AttachedFile file) {
            long size = file.content() == null ? 0L : file.content().length;
            if (totalBytes + size > maxTotalBytes) {
                throw new IllegalArgumentException(
                        "sandbox attached files total " + (totalBytes + size)
                                + " bytes, exceeding 80% of sandbox tmpfs budget ("
                                + maxTotalBytes + " bytes)");
            }
            byId.put(id, file);
            totalBytes += size;
        }
    }

    /** Builds a {@link FileAccessScope} for {@code runId} and {@code workflowId} via the backing store. */
    public FileAccessScope buildAccessScope(String runId, String workflowId) {
        return clientFileStore == null ? null : clientFileStore.buildAccessScope(runId, workflowId);
    }

    /**
     * Replaces handles in {@code trees} (in place) and returns the files to plant.
     *
     * <p>Deduplicated by file id: the same handle routinely appears in both the node's parameters and
     * its port inputs, and sending the bytes twice would double the payload for no benefit.
     */
    public List<SandboxJobRequest.AttachedFile> materialize(Object... trees) {
        return materializeScoped(FileAccessScope.current(), DEFAULT_TMPFS_BYTES, trees);
    }

    /**
     * Scoped materialization enforcing {@link FileAccessScope} on {@code sq-file:} handles and
     * capping total materialized bytes at {@code <= 80%} of {@code effectiveTmpfsBytes}.
     */
    public List<SandboxJobRequest.AttachedFile> materializeScoped(FileAccessScope scope,
                                                                  long effectiveTmpfsBytes,
                                                                  Object... trees) {
        if (trees == null || trees.length == 0) {
            return new ArrayList<>();
        }
        MaterializeState state = new MaterializeState(scope, effectiveTmpfsBytes);
        for (Object tree : trees) {
            walk(tree, state, 0);
        }
        if (!state.byId.isEmpty()) {
            log.debug("sandbox.files.materialised count={} totalBytes={}",
                    state.byId.size(), state.totalBytes);
        }
        return new ArrayList<>(state.byId.values());
    }

    @SuppressWarnings("unchecked")
    private void walk(Object node, MaterializeState state, int depth) {
        if (node == null || depth > MAX_DEPTH) {
            return;
        }
        if (node instanceof Map<?, ?> map) {
            if (!state.activePath.add(map)) {
                return;
            }
            try {
                for (Map.Entry<?, ?> entry : ((Map<Object, Object>) map).entrySet()) {
                    Object value = entry.getValue();
                    String path = resolveToPath(value, state, depth + 1);
                    if (path != null) {
                        ((Map<Object, Object>) map).put(entry.getKey(), path);
                    } else {
                        walk(value, state, depth + 1);
                    }
                }
            } finally {
                state.activePath.remove(map);
            }
        } else if (node instanceof List<?> list) {
            if (!state.activePath.add(list)) {
                return;
            }
            try {
                List<Object> items = (List<Object>) list;
                for (int i = 0; i < items.size(); i++) {
                    Object value = items.get(i);
                    String path = resolveToPath(value, state, depth + 1);
                    if (path != null) {
                        trySet(items, i, path);
                    } else {
                        walk(value, state, depth + 1);
                    }
                }
            } finally {
                state.activePath.remove(list);
            }
        }
    }

    /** @return the in-sandbox path when {@code value} was a resolvable handle / file item, else {@code null}. */
    private String resolveToPath(Object value, MaterializeState state, int depth) {
        if (depth > MAX_DEPTH) {
            return null;
        }
        // Plant bytes for the sandbox but do NOT replace the map — agents read name/data from the payload
        // (path substitution would strip them).
        if (value instanceof Map<?, ?> map) {
            plantFileItem(map, state);
            return null;
        }
        if (!ClientFileStore.isRef(value)) {
            return null;
        }
        return resolveHandleToPath((String) value, state);
    }

    /** Side-effect plant for an explicit file block (`{ name, data }` / `{ fileId }`); leaves the map in the tree. */
    private void plantFileItem(Map<?, ?> map, MaterializeState state) {
        Object fileId = map.get("fileId");
        if (ClientFileStore.isRef(fileId)) {
            resolveHandleToPath((String) fileId, state);
            return;
        }
        Object source = map.get("source");
        if (ClientFileStore.isRef(source)) {
            resolveHandleToPath((String) source, state);
            return;
        }
        if (!hasExplicitFileMetadata(map) || "text".equalsIgnoreCase(asText(source))) {
            return;
        }
        Object data = map.get("data");
        if (!(data instanceof String b64) || b64.isBlank() || ClientFileStore.isRef(b64)) {
            return;
        }
        try {
            byte[] bytes = java.util.Base64.getDecoder().decode(b64);
            String preferred = firstNonBlank(map.get("name"), map.get("fileName"), map.get("filename"), "file");
            String hex = sha256Hex(bytes);
            String id = "inline-" + hex;
            if (state.byId.containsKey(id)) {
                return;
            }
            String name = uniqueName(preferred, id, hex, state.claimedNames);
            state.addFile(id, new SandboxJobRequest.AttachedFile(name, bytes));
        } catch (IllegalArgumentException e) {
            if (e.getMessage() != null && e.getMessage().contains("exceeding 80% of sandbox tmpfs budget")) {
                throw e;
            }
            log.debug("sandbox.files: skip inline item (not base64): {}", e.getClass().getSimpleName());
        }
    }

    private static boolean hasExplicitFileMetadata(Map<?, ?> map) {
        if (map.containsKey("fileId")) {
            return true;
        }
        if (isNonBlankString(map.get("name"))
                || isNonBlankString(map.get("fileName"))
                || isNonBlankString(map.get("filename"))
                || isNonBlankString(map.get("mimeType"))
                || isNonBlankString(map.get("mime_type"))) {
            return true;
        }
        String kind = asText(map.get("kind"));
        if ("file".equalsIgnoreCase(kind)
                || "document".equalsIgnoreCase(kind)
                || "image".equalsIgnoreCase(kind)
                || "audio".equalsIgnoreCase(kind)
                || "video".equalsIgnoreCase(kind)) {
            return true;
        }
        return "base64".equalsIgnoreCase(asText(map.get("source")));
    }

    private static boolean isNonBlankString(Object v) {
        return v instanceof String s && !s.isBlank();
    }

    private static String asText(Object v) {
        return v instanceof String s ? s.trim() : null;
    }

    private static String firstNonBlank(Object a, Object b, Object c, String fallback) {
        if (a instanceof String s1 && !s1.isBlank()) {
            return s1;
        }
        if (b instanceof String s2 && !s2.isBlank()) {
            return s2;
        }
        if (c instanceof String s3 && !s3.isBlank()) {
            return s3;
        }
        return fallback;
    }

    private static String sha256Hex(byte[] bytes) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(md.digest(bytes));
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 unavailable", impossible);
        }
    }

    private String resolveHandleToPath(String handle, MaterializeState state) {
        String id = handle.substring(ClientFileStore.REF_PREFIX.length());
        SandboxJobRequest.AttachedFile already = state.byId.get(id);
        if (already != null) {
            return ContainerBootstrap.FILES_DIR + "/" + already.name();
        }
        Optional<ClientFileStore.StoredFile> resolved = state.scope != null
                ? clientFileStore.resolveScoped(handle, state.scope)
                : clientFileStore.resolve(handle);
        if (resolved.isEmpty()) {
            log.warn("sandbox.files: handle {} could not be resolved; leaving it unsubstituted", handle);
            return null;
        }
        String name = uniqueName(resolved.get().fileName(), id, id, state.claimedNames);
        state.addFile(id, new SandboxJobRequest.AttachedFile(name, resolved.get().content()));
        return ContainerBootstrap.FILES_DIR + "/" + name;
    }

    /**
     * Keeps the author's filename when it is free, and disambiguates only on a real clash.
     *
     * <p>Two different files can legitimately share a basename — the same document attached to two
     * parameters, say — and writing both to one path would silently give the node the wrong content.
     */
    private String uniqueName(String preferred, String id, String disambiguator, Map<String, String> claimedNames) {
        String name = ClientFileStore.safeName(preferred);
        String owner = claimedNames.get(name);
        if (owner == null) {
            claimedNames.put(name, id);
            return name;
        }
        if (owner.equals(id)) {
            return name;
        }
        String prefix = disambiguator.substring(0, Math.min(8, disambiguator.length()));
        String disambiguated = prefix + "-" + name;
        claimedNames.put(disambiguated, id);
        return disambiguated;
    }

    /** {@code List.of(...)} results are immutable; a value we cannot substitute is left as the handle. */
    private void trySet(List<Object> items, int index, String path) {
        try {
            items.set(index, path);
        } catch (UnsupportedOperationException immutable) {
            log.warn("sandbox.files: could not substitute into an immutable list; "
                    + "the handle stays and the node will report it");
        }
    }
}
