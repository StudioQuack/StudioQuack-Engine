package com.studioquack.sqs.sandbox.oci;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.FileTime;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Materialises OCI build context under {@code ${SQS_DATA_DIR}/oci-build/<buildId>/}. Re-validates
 * every path and enforces caps daemon-side (never trust the control plane).
 */
@Slf4j
@Component
public class OciBuildContextStore {

    /** Per-file ceiling (5 MiB). */
    public static final long MAX_FILE_BYTES = 5L * 1024 * 1024;
    /** Per-workspace total (50 MiB). */
    public static final long MAX_WORKSPACE_BYTES = 50L * 1024 * 1024;
    /** Daemon-wide ceiling across all staged workspaces (250 MiB). */
    public static final long MAX_DAEMON_STAGING_BYTES = 250L * 1024 * 1024;
    /** Stale build contexts older than 2 hours are swept on daemon startup. */
    public static final Duration STALE_CONTEXT_TTL = Duration.ofHours(2);

    private final Path dataDir;
    private final Clock clock;
    /** Key = buildId → path → sizeBytes. */
    private final ConcurrentHashMap<String, BuildQuota> quotas = new ConcurrentHashMap<>();
    /** Running total of staged bytes across all active buildIds on this daemon. */
    private final AtomicLong daemonStagedBytes = new AtomicLong();

    // Two constructors exist, so Spring cannot infer which to use and fails with "No default
    // constructor found" at startup. @Autowired pins the property-driven one; the package-visible
    // Path overloads stay for unit tests.
    @Autowired
    public OciBuildContextStore(@Value("${SQS_DATA_DIR:./data}") String dataDir) {
        this(Path.of(dataDir), Clock.systemUTC());
    }

    /** Package-visible constructor for unit tests. */
    OciBuildContextStore(Path dataDir) {
        this(dataDir, Clock.systemUTC());
    }

    /** Package-visible constructor with explicit clock for startup TTL sweep tests. */
    OciBuildContextStore(Path dataDir, Clock clock) {
        this.dataDir = dataDir.toAbsolutePath().normalize();
        this.clock = clock == null ? Clock.systemUTC() : clock;
        reconcileStartupContexts();
    }

    /**
     * Write plaintext file bytes under the build context. Re-validates path + caps, refuses
     * symlinks, and rolls back quota accounting if the filesystem write fails.
     */
    public Path writeFile(String buildId, String path, byte[] content) throws IOException {
        String bid = OciBuildPathValidator.requireBuildId(buildId);
        String normalisedPath = OciBuildPathValidator.normalizeAndValidate(path);
        if (content == null) {
            throw new IllegalArgumentException("OCI build file content is required.");
        }
        long sizeBytes = content.length;
        if (sizeBytes > MAX_FILE_BYTES) {
            throw new IllegalArgumentException(
                    "OCI build file exceeds " + MAX_FILE_BYTES + " bytes (D66 5 MiB cap).");
        }

        Path contextRoot = contextDir(bid);
        Path resolved = contextRoot.resolve(normalisedPath).normalize();
        ensureUnderRoot(contextRoot, resolved);

        BuildQuota quota = quotas.computeIfAbsent(bid, id -> new BuildQuota());
        QuotaReservation reservation = quota.reserve(normalisedPath, sizeBytes, daemonStagedBytes);
        boolean committed = false;
        try {
            Path rootBase = ociBuildRoot();
            Files.createDirectories(rootBase);
            if (Files.exists(contextRoot, LinkOption.NOFOLLOW_LINKS) && Files.isSymbolicLink(contextRoot)) {
                throw new IllegalArgumentException("OCI build context root must not be a symbolic link.");
            }
            Files.createDirectories(contextRoot);
            Path parent = resolved.getParent();
            Files.createDirectories(parent);

            // Walk path components without following symlinks AND verify canonical parent containment
            // so pre-planted directory symlinks under contextRoot cannot escape onto the host filesystem.
            Path check = contextRoot;
            Path rel = contextRoot.relativize(resolved);
            for (int i = 0; i < rel.getNameCount(); i++) {
                check = check.resolve(rel.getName(i));
                if (Files.exists(check, LinkOption.NOFOLLOW_LINKS) && Files.isSymbolicLink(check)) {
                    throw new IllegalArgumentException(
                            "OCI build path must not traverse or target a symbolic link.");
                }
            }
            Path realContextRoot = contextRoot.toRealPath();
            Path realParent = parent.toRealPath();
            if (!realParent.startsWith(realContextRoot)) {
                throw new IllegalArgumentException(
                        "OCI build path escapes context root via symbolic link.");
            }

            Files.write(resolved, content,
                    StandardOpenOption.CREATE,
                    StandardOpenOption.TRUNCATE_EXISTING,
                    StandardOpenOption.WRITE,
                    LinkOption.NOFOLLOW_LINKS);
            committed = true;
        } finally {
            if (!committed) {
                quota.rollback(reservation, daemonStagedBytes);
            }
        }
        // Log only buildId / path / size — never file contents.
        log.info("[T-31] OCI build context file written buildId={} path={} sizeBytes={}",
                bid, normalisedPath, sizeBytes);
        return resolved;
    }

    /** Absolute context directory for buildId; does not create it. */
    public Path contextDir(String buildId) {
        String bid = OciBuildPathValidator.requireBuildId(buildId);
        Path normalizedRoot = ociBuildRoot();
        Path candidate = normalizedRoot.resolve(bid).normalize();
        ensureStrictChild(normalizedRoot, candidate);
        return candidate;
    }

    /** True iff context directory exists as a directory (without following symlinks). */
    public boolean contextExists(String buildId) {
        try {
            Path dir = contextDir(buildId);
            return Files.isDirectory(dir, LinkOption.NOFOLLOW_LINKS);
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    /** Delete the entire context tree for buildId. Best-effort; never throws. */
    public void deleteContext(String buildId) {
        String bid;
        try {
            bid = OciBuildPathValidator.requireBuildId(buildId);
        } catch (IllegalArgumentException e) {
            log.warn("[T-31] OCI build context delete skipped — invalid buildId: {}", e.getMessage());
            return;
        }
        Path normalizedRoot = ociBuildRoot();
        Path dir = normalizedRoot.resolve(bid).normalize();
        try {
            ensureStrictChild(normalizedRoot, dir);
        } catch (IllegalArgumentException e) {
            log.warn("[T-31] OCI build context delete refused buildId={}: {}", bid, e.getMessage());
            releaseQuota(bid);
            return;
        }
        deleteTreeQuietly(dir, bid);
        releaseQuota(bid);
        log.info("[T-31] OCI build context deleted buildId={}", bid);
    }

    /** Current tracked entry count for a buildId (for tests). */
    public int entryCount(String buildId) {
        BuildQuota q = quotas.get(buildId);
        return q == null ? 0 : q.pathSizes.size();
    }

    /** Current tracked total bytes for a buildId (for tests). */
    public long totalBytes(String buildId) {
        BuildQuota q = quotas.get(buildId);
        return q == null ? 0L : q.totalBytes;
    }

    /** Current daemon-wide tracked staged bytes across all active buildIds (for tests). */
    long daemonTotalBytes() {
        return daemonStagedBytes.get();
    }

    private Path ociBuildRoot() {
        return dataDir.resolve("oci-build").normalize();
    }

    private void releaseQuota(String buildId) {
        BuildQuota removed = quotas.remove(buildId);
        if (removed != null) {
            long released = removed.clearAndDrain();
            if (released > 0) {
                daemonStagedBytes.updateAndGet(cur -> Math.max(0L, cur - released));
            }
        }
    }

    /**
     * Sweeps stale build directories older than {@link #STALE_CONTEXT_TTL} on startup and seeds
     * {@link #quotas} + {@link #daemonStagedBytes} from remaining on-disk contexts so daemon restarts
     * never reset staging quotas.
     */
    private void reconcileStartupContexts() {
        Path root = ociBuildRoot();
        if (!Files.isDirectory(root, LinkOption.NOFOLLOW_LINKS)) {
            return;
        }
        Instant cutoff = clock.instant().minus(STALE_CONTEXT_TTL);
        try (var children = Files.list(root)) {
            for (Path child : children.toList()) {
                try {
                    if (Files.isSymbolicLink(child)) {
                        Files.deleteIfExists(child);
                        continue;
                    }
                    if (!Files.isDirectory(child, LinkOption.NOFOLLOW_LINKS)) {
                        continue;
                    }
                    String rawName = child.getFileName().toString();
                    final String bid;
                    try {
                        bid = OciBuildPathValidator.requireBuildId(rawName);
                        ensureStrictChild(root, child.toAbsolutePath().normalize());
                    } catch (IllegalArgumentException invalid) {
                        deleteTreeQuietly(child, rawName);
                        continue;
                    }
                    Instant newestModified = newestModifiedTime(child);
                    if (newestModified.isBefore(cutoff)) {
                        log.info("[T-31] sweeping stale OCI build context buildId={} lastModified={}",
                                bid, newestModified);
                        deleteTreeQuietly(child, bid);
                        continue;
                    }
                    seedQuotaFromDisk(bid, child);
                } catch (Exception ex) {
                    log.warn("[T-31] startup OCI build context scan skipped entry={}: {}",
                            child.getFileName(), ex.toString());
                }
            }
        } catch (IOException e) {
            log.warn("[T-31] startup OCI build context scan failed: {}", e.toString());
        }
    }

    private Instant newestModifiedTime(Path dir) throws IOException {
        FileTime base = Files.getLastModifiedTime(dir, LinkOption.NOFOLLOW_LINKS);
        Instant newest = base.toInstant();
        try (var walk = Files.walk(dir)) {
            for (Path p : walk.toList()) {
                try {
                    Instant t = Files.getLastModifiedTime(p, LinkOption.NOFOLLOW_LINKS).toInstant();
                    if (t.isAfter(newest)) {
                        newest = t;
                    }
                } catch (IOException ignored) {
                    // ignore disappearing entry
                }
            }
        }
        return newest;
    }

    private void seedQuotaFromDisk(String bid, Path contextDir) throws IOException {
        BuildQuota seeded = new BuildQuota();
        long sum = 0L;
        try (var walk = Files.walk(contextDir)) {
            for (Path p : walk.toList()) {
                if (p.equals(contextDir) || Files.isSymbolicLink(p)
                        || !Files.isRegularFile(p, LinkOption.NOFOLLOW_LINKS)) {
                    continue;
                }
                long sz = Files.size(p);
                String rel = contextDir.relativize(p).toString().replace('\\', '/');
                seeded.pathSizes.put(rel, sz);
                sum += sz;
            }
        }
        if (sum > 0 || !seeded.pathSizes.isEmpty()) {
            seeded.totalBytes = sum;
            quotas.put(bid, seeded);
            daemonStagedBytes.addAndGet(sum);
        }
    }

    private static void deleteTreeQuietly(Path dir, String bid) {
        if (!Files.exists(dir, LinkOption.NOFOLLOW_LINKS)) {
            return;
        }
        try (var walk = Files.walk(dir)) {
            walk.sorted(Comparator.reverseOrder()).forEach(p -> {
                try {
                    Files.deleteIfExists(p);
                } catch (IOException ex) {
                    log.debug("[T-31] OCI build context delete path failed buildId={} path={}: {}",
                            bid, p, ex.getMessage());
                }
            });
        } catch (IOException e) {
            log.warn("[T-31] OCI build context delete walk failed buildId={}: {}",
                    bid, e.getMessage());
        }
    }

    /** Asserts {@code candidate} is a strict descendant of {@code root} (never {@code root} itself). */
    private static void ensureStrictChild(Path root, Path candidate) {
        Path normalizedRoot = root.toAbsolutePath().normalize();
        Path normalizedCandidate = candidate.toAbsolutePath().normalize();
        if (!normalizedCandidate.startsWith(normalizedRoot)
                || normalizedCandidate.equals(normalizedRoot)
                || normalizedCandidate.getNameCount() <= normalizedRoot.getNameCount()) {
            throw new IllegalArgumentException(
                    "OCI build path escapes context root after resolve.");
        }
    }

    /**
     * Defence vs symlink / {@code ..} tricks after resolve+normalize.
     * Package-visible for unit tests.
     */
    static void ensureUnderRoot(Path contextRoot, Path resolved) {
        ensureStrictChild(contextRoot, resolved);
    }

    record QuotaReservation(String path, Long previousSize, long delta) {
    }

    /** Per-buildId running totals; replace of the same path adjusts the delta. */
    static final class BuildQuota {
        final ConcurrentHashMap<String, Long> pathSizes = new ConcurrentHashMap<>();
        volatile long totalBytes;

        synchronized QuotaReservation reserve(String path, long newSize, AtomicLong daemonTotal) {
            // No entry-count cap: the byte budgets (per-file, per-workspace, and daemon-wide) are the
            // real bound — a fixed file count rejected legitimate large workspaces.
            Long old = pathSizes.get(path);
            long delta = newSize - (old != null ? old : 0L);
            long projected = totalBytes + delta;
            if (projected > MAX_WORKSPACE_BYTES) {
                throw new IllegalArgumentException(
                        "OCI build context would exceed " + MAX_WORKSPACE_BYTES
                                + " bytes (D66 50 MiB workspace cap).");
            }
            if (delta > 0) {
                while (true) {
                    long currentDaemon = daemonTotal.get();
                    if (currentDaemon + delta > MAX_DAEMON_STAGING_BYTES) {
                        throw new IllegalArgumentException(
                                "OCI build staging would exceed " + MAX_DAEMON_STAGING_BYTES
                                        + " bytes (250 MiB daemon cap).");
                    }
                    if (daemonTotal.compareAndSet(currentDaemon, currentDaemon + delta)) {
                        break;
                    }
                }
            } else if (delta < 0) {
                daemonTotal.updateAndGet(cur -> Math.max(0L, cur + delta));
            }
            pathSizes.put(path, newSize);
            totalBytes = projected;
            return new QuotaReservation(path, old, delta);
        }

        synchronized void rollback(QuotaReservation res, AtomicLong daemonTotal) {
            if (res == null) {
                return;
            }
            if (res.previousSize() == null) {
                pathSizes.remove(res.path());
            } else {
                pathSizes.put(res.path(), res.previousSize());
            }
            totalBytes = Math.max(0L, totalBytes - res.delta());
            if (res.delta() != 0L) {
                daemonTotal.updateAndGet(cur -> Math.max(0L, cur - res.delta()));
            }
        }

        synchronized long clearAndDrain() {
            long released = totalBytes;
            pathSizes.clear();
            totalBytes = 0L;
            return released;
        }
    }
}
