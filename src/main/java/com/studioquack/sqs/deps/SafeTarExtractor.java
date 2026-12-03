package com.studioquack.sqs.deps;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Streaming POSIX/ustar/PAX/GNU tar extractor for staged dependency archives. Refuses path
 * traversal, absolute paths, symlink ancestors, escaping symlinks, device/FIFO entries, corrupt
 * headers, and archive-bomb limits before any unsafe bytes reach disk.
 */
final class SafeTarExtractor {

    private static final int BLOCK_SIZE = 512;
    private static final int COPY_BUFFER_BYTES = 64 * 1024;
    private static final int MAX_PATH_LENGTH = 4_096;
    private static final int MAX_META_PAYLOAD_BYTES = 64 * 1024;

    static final int DEFAULT_MAX_ENTRIES = 100_000;
    static final long DEFAULT_MAX_TOTAL_BYTES = 1_536L * 1024 * 1024;
    static final long DEFAULT_MAX_ENTRY_BYTES = 512L * 1024 * 1024;

    record Limits(int maxEntries, long maxTotalBytes, long maxEntryBytes) {
        static Limits defaults() {
            return new Limits(DEFAULT_MAX_ENTRIES, DEFAULT_MAX_TOTAL_BYTES, DEFAULT_MAX_ENTRY_BYTES);
        }
    }

    record Summary(boolean sawArchive, int entries, long totalBytes) {
    }

    private SafeTarExtractor() {
    }

    static Summary extract(InputStream in, Path stageDir, Limits limits) throws IOException {
        if (in == null) {
            return new Summary(false, 0, 0);
        }
        Limits cap = limits == null ? Limits.defaults() : limits;
        Files.createDirectories(stageDir);
        Path stageReal = stageDir.toRealPath(LinkOption.NOFOLLOW_LINKS);

        byte[] header = new byte[BLOCK_SIZE];
        byte[] copyBuf = new byte[COPY_BUFFER_BYTES];
        Map<String, String> nextPax = new HashMap<>();
        String nextLongName = null;
        String nextLongLink = null;

        boolean sawArchive = false;
        int entries = 0;
        long totalBytes = 0;

        while (true) {
            int n = readBlock(in, header);
            if (n == 0) {
                break;
            }
            if (isAllZero(header)) {
                sawArchive = true;
                // Drain remaining blocking-factor zero padding so the writer does not hit SIGPIPE.
                drainQuietly(in, copyBuf);
                break;
            }
            sawArchive = true;
            entries++;
            if (entries > cap.maxEntries()) {
                throw new IOException("staged archive exceeds max entry count (" + cap.maxEntries() + ")");
            }

            verifyChecksum(header);

            byte rawType = header[156];
            byte type = rawType == 0 ? (byte) '0' : rawType;
            long headerSize = parseSize(header, 124, 12);
            long mode = parseOctalLenient(header, 100, 8);

            if (type == 'x' || type == 'g' || type == 'L' || type == 'K') {
                byte[] meta = readMetaPayload(in, headerSize);
                if (type == 'x') {
                    parsePaxRecords(meta, nextPax);
                } else if (type == 'L') {
                    nextLongName = trimTrailingNulls(new String(meta, StandardCharsets.UTF_8));
                } else if (type == 'K') {
                    nextLongLink = trimTrailingNulls(new String(meta, StandardCharsets.UTF_8));
                }
                // Global PAX headers ('g') are parsed for framing validation but never override paths.
                if (type == 'g') {
                    parsePaxRecords(meta, new HashMap<>());
                }
                continue;
            }

            String rawName = resolveName(header, nextPax, nextLongName);
            String rawLink = resolveLink(header, nextPax, nextLongLink);
            long entrySize = resolveSize(headerSize, nextPax);
            nextPax.clear();
            nextLongName = null;
            nextLongLink = null;

            switch (type) {
                case '5' -> {
                    if (entrySize != 0) {
                        throw new IOException("directory entry has non-zero size: " + rawName);
                    }
                    Path rel = normalizeEntryPath(rawName);
                    if (rel != null) {
                        Path dst = resolveInsideRoot(stageReal, rel);
                        ensureSafeParents(stageReal, dst);
                        createDirectorySafe(dst, rel);
                    }
                }
                case '0' -> {
                    Path rel = normalizeEntryPath(rawName);
                    if (rel == null) {
                        throw new IOException("regular file entry targets archive root");
                    }
                    if (entrySize < 0 || entrySize > cap.maxEntryBytes()) {
                        throw new IOException("staged file exceeds size cap: " + rel + " (" + entrySize + " bytes)");
                    }
                    if (entrySize > cap.maxTotalBytes() - totalBytes) {
                        throw new IOException("staged archive exceeds total byte cap (" + cap.maxTotalBytes() + ")");
                    }
                    Path dst = resolveInsideRoot(stageReal, rel);
                    ensureSafeParents(stageReal, dst);
                    extractRegularFile(in, dst, rel, entrySize, mode, copyBuf);
                    totalBytes += entrySize;
                }
                case '2' -> {
                    if (entrySize != 0) {
                        throw new IOException("symlink entry has non-zero size: " + rawName);
                    }
                    Path rel = normalizeEntryPath(rawName);
                    if (rel == null) {
                        throw new IOException("symlink entry targets archive root");
                    }
                    Path dst = resolveInsideRoot(stageReal, rel);
                    validateRelativeSymlink(stageReal, dst.getParent(), rawLink);
                    ensureSafeParents(stageReal, dst);
                    createSymlinkSafe(dst, rel, rawLink);
                }
                case '1' -> {
                    if (entrySize != 0) {
                        throw new IOException("hardlink entry has non-zero size: " + rawName);
                    }
                    Path rel = normalizeEntryPath(rawName);
                    if (rel == null) {
                        throw new IOException("hardlink entry targets archive root");
                    }
                    Path targetRel = normalizeEntryPath(rawLink);
                    if (targetRel == null) {
                        throw new IOException("hardlink target is invalid: " + rawLink);
                    }
                    Path linkSrc = resolveInsideRoot(stageReal, targetRel);
                    verifyNoSymlinkPath(stageReal, linkSrc);
                    if (!Files.isRegularFile(linkSrc, LinkOption.NOFOLLOW_LINKS)) {
                        throw new IOException("hardlink target must be an existing regular file: " + targetRel);
                    }
                    long srcSize = Files.size(linkSrc);
                    if (srcSize > cap.maxEntryBytes() || srcSize > cap.maxTotalBytes() - totalBytes) {
                        throw new IOException("staged archive exceeds byte cap via hardlink: " + rel);
                    }
                    Path dst = resolveInsideRoot(stageReal, rel);
                    ensureSafeParents(stageReal, dst);
                    copyHardlinkAsRegularFile(linkSrc, dst, rel, mode);
                    totalBytes += srcSize;
                }
                default -> throw new IOException(
                        "refusing unsupported tar entry type '" + (char) type + "' for " + rawName);
            }
        }

        return new Summary(sawArchive, entries, totalBytes);
    }

    private static int readBlock(InputStream in, byte[] buf) throws IOException {
        int off = 0;
        while (off < BLOCK_SIZE) {
            int r = in.read(buf, off, BLOCK_SIZE - off);
            if (r < 0) {
                if (off == 0) {
                    return 0;
                }
                throw new EOFException("truncated tar header (" + off + " of 512 bytes)");
            }
            off += r;
        }
        return off;
    }

    private static boolean isAllZero(byte[] block) {
        for (byte b : block) {
            if (b != 0) {
                return false;
            }
        }
        return true;
    }

    private static void drainQuietly(InputStream in, byte[] buf) {
        try {
            while (in.read(buf) != -1) {
                // discard trailing tar blocking-factor padding
            }
        } catch (IOException ignore) {
            // writer closed
        }
    }

    private static void verifyChecksum(byte[] header) throws IOException {
        long expected = parseOctalStrict(header, 148, 8);
        long unsignedSum = 0;
        long signedSum = 0;
        for (int i = 0; i < BLOCK_SIZE; i++) {
            int b = (i >= 148 && i < 156) ? 0x20 : (header[i] & 0xFF);
            unsignedSum += b;
            signedSum += (i >= 148 && i < 156) ? 0x20 : header[i];
        }
        if (expected != unsignedSum && expected != signedSum) {
            throw new IOException("invalid tar header checksum");
        }
    }

    private static long parseSize(byte[] header, int offset, int length) throws IOException {
        if ((header[offset] & 0x80) != 0) {
            // GNU base-256 binary size encoding; refuse negative sizes.
            if ((header[offset] & 0x40) != 0) {
                throw new IOException("negative tar entry size");
            }
            long value = header[offset] & 0x3FL;
            for (int i = 1; i < length; i++) {
                if (value > (Long.MAX_VALUE >>> 8)) {
                    throw new IOException("tar entry size overflow");
                }
                value = (value << 8) | (header[offset + i] & 0xFFL);
            }
            return value;
        }
        return parseOctalStrict(header, offset, length);
    }

    private static long parseOctalStrict(byte[] buf, int offset, int length) throws IOException {
        int start = offset;
        int end = offset + length;
        while (start < end && (buf[start] == ' ' || buf[start] == 0)) {
            start++;
        }
        while (end > start && (buf[end - 1] == ' ' || buf[end - 1] == 0)) {
            end--;
        }
        if (start == end) {
            return 0;
        }
        long val = 0;
        for (int i = start; i < end; i++) {
            byte b = buf[i];
            if (b < '0' || b > '7') {
                throw new IOException("invalid octal value in tar header");
            }
            if (val > (Long.MAX_VALUE >>> 3)) {
                throw new IOException("octal overflow in tar header");
            }
            val = (val << 3) + (b - '0');
        }
        return val;
    }

    private static long parseOctalLenient(byte[] buf, int offset, int length) {
        try {
            return parseOctalStrict(buf, offset, length);
        } catch (IOException e) {
            return 0;
        }
    }

    private static byte[] readMetaPayload(InputStream in, long size) throws IOException {
        if (size < 0 || size > MAX_META_PAYLOAD_BYTES) {
            throw new IOException("tar extended header exceeds cap (" + size + " bytes)");
        }
        int len = (int) size;
        byte[] data = new byte[len];
        int off = 0;
        while (off < len) {
            int r = in.read(data, off, len - off);
            if (r < 0) {
                throw new EOFException("truncated tar extended header");
            }
            off += r;
        }
        skipPadding(in, size);
        return data;
    }

    private static void parsePaxRecords(byte[] payload, Map<String, String> out) throws IOException {
        int i = 0;
        while (i < payload.length) {
            int space = i;
            while (space < payload.length && payload[space] != ' ') {
                space++;
            }
            if (space == i || space >= payload.length) {
                throw new IOException("malformed PAX extended header");
            }
            int recLen;
            try {
                recLen = Integer.parseInt(new String(payload, i, space - i, StandardCharsets.US_ASCII));
            } catch (NumberFormatException e) {
                throw new IOException("malformed PAX record length", e);
            }
            int minLen = (space - i) + 2;
            if (recLen < minLen || i + recLen > payload.length || payload[i + recLen - 1] != '\n') {
                throw new IOException("malformed PAX record framing");
            }
            int eq = space + 1;
            int recEnd = i + recLen - 1;
            while (eq < recEnd && payload[eq] != '=') {
                eq++;
            }
            if (eq > space + 1 && eq < recEnd) {
                String key = new String(payload, space + 1, eq - (space + 1), StandardCharsets.UTF_8);
                String val = new String(payload, eq + 1, recEnd - (eq + 1), StandardCharsets.UTF_8);
                out.put(key, val);
            }
            i += recLen;
        }
    }

    private static String resolveName(byte[] header, Map<String, String> pax, String gnuLongName) {
        String paxPath = pax.get("path");
        if (paxPath != null) {
            return paxPath;
        }
        if (gnuLongName != null) {
            return gnuLongName;
        }
        String name = parseString(header, 0, 100);
        String magic = parseString(header, 257, 6);
        if (magic.startsWith("ustar")) {
            String prefix = parseString(header, 345, 155);
            if (!prefix.isEmpty()) {
                return prefix + "/" + name;
            }
        }
        return name;
    }

    private static String resolveLink(byte[] header, Map<String, String> pax, String gnuLongLink) {
        String paxLink = pax.get("linkpath");
        if (paxLink != null) {
            return paxLink;
        }
        if (gnuLongLink != null) {
            return gnuLongLink;
        }
        return parseString(header, 157, 100);
    }

    private static long resolveSize(long headerSize, Map<String, String> pax) throws IOException {
        String paxSize = pax.get("size");
        if (paxSize == null) {
            return headerSize;
        }
        try {
            long parsed = Long.parseLong(paxSize);
            if (parsed < 0) {
                throw new IOException("negative PAX size");
            }
            return parsed;
        } catch (NumberFormatException e) {
            throw new IOException("malformed PAX size: " + paxSize, e);
        }
    }

    private static String parseString(byte[] buf, int offset, int length) {
        int end = offset;
        int limit = offset + length;
        while (end < limit && buf[end] != 0) {
            end++;
        }
        return new String(buf, offset, end - offset, StandardCharsets.UTF_8);
    }

    private static String trimTrailingNulls(String s) {
        int end = s.length();
        while (end > 0 && s.charAt(end - 1) == '\0') {
            end--;
        }
        return s.substring(0, end);
    }

    private static Path normalizeEntryPath(String raw) throws IOException {
        if (raw == null || raw.isEmpty()) {
            throw new IOException("empty path in staged archive");
        }
        if (raw.length() > MAX_PATH_LENGTH) {
            throw new IOException("path exceeds length cap in staged archive");
        }
        if (raw.indexOf('\0') >= 0 || raw.indexOf('\r') >= 0 || raw.indexOf('\n') >= 0 || raw.indexOf('\\') >= 0) {
            throw new IOException("illegal character in staged archive path");
        }
        if (raw.startsWith("/") || hasWindowsDrivePrefix(raw)) {
            throw new IOException("absolute path in staged archive is not allowed: " + raw);
        }
        String[] parts = raw.split("/");
        List<String> clean = new ArrayList<>(parts.length);
        for (String p : parts) {
            if (p.isEmpty() || ".".equals(p)) {
                continue;
            }
            if ("..".equals(p)) {
                throw new IOException("path traversal in staged archive: " + raw);
            }
            clean.add(p);
        }
        if (clean.isEmpty()) {
            return null;
        }
        Path rel = Path.of(clean.get(0));
        for (int i = 1; i < clean.size(); i++) {
            rel = rel.resolve(clean.get(i));
        }
        return rel;
    }

    private static boolean hasWindowsDrivePrefix(String s) {
        return s.length() >= 2 && Character.isLetter(s.charAt(0)) && s.charAt(1) == ':';
    }

    private static Path resolveInsideRoot(Path stageReal, Path rel) throws IOException {
        Path dst = stageReal.resolve(rel).normalize();
        if (!dst.startsWith(stageReal) || dst.equals(stageReal)) {
            throw new IOException("path escapes staging directory: " + rel);
        }
        return dst;
    }

    private static void ensureSafeParents(Path stageReal, Path dst) throws IOException {
        Path rel = stageReal.relativize(dst);
        Path cur = stageReal;
        for (int i = 0; i < rel.getNameCount() - 1; i++) {
            cur = cur.resolve(rel.getName(i));
            if (Files.exists(cur, LinkOption.NOFOLLOW_LINKS)) {
                if (Files.isSymbolicLink(cur)) {
                    throw new IOException("refusing symlink ancestor in staged archive: " + rel);
                }
                if (!Files.isDirectory(cur, LinkOption.NOFOLLOW_LINKS)) {
                    throw new IOException("refusing non-directory ancestor in staged archive: " + rel);
                }
            } else {
                Files.createDirectory(cur);
                setPosixMode(cur, "rwxr-xr-x");
            }
        }
    }

    private static void verifyNoSymlinkPath(Path stageReal, Path path) throws IOException {
        Path rel = stageReal.relativize(path);
        Path cur = stageReal;
        for (int i = 0; i < rel.getNameCount(); i++) {
            cur = cur.resolve(rel.getName(i));
            if (Files.isSymbolicLink(cur)) {
                throw new IOException("refusing symlink component in hardlink target: " + rel);
            }
        }
    }

    private static void createDirectorySafe(Path dst, Path rel) throws IOException {
        if (Files.exists(dst, LinkOption.NOFOLLOW_LINKS)) {
            if (Files.isSymbolicLink(dst) || !Files.isDirectory(dst, LinkOption.NOFOLLOW_LINKS)) {
                throw new IOException("refusing to replace non-directory with directory: " + rel);
            }
            return;
        }
        Files.createDirectory(dst);
        setPosixMode(dst, "rwxr-xr-x");
    }

    private static void extractRegularFile(InputStream in, Path dst, Path rel, long size, long mode,
                                           byte[] copyBuf) throws IOException {
        if (Files.exists(dst, LinkOption.NOFOLLOW_LINKS)) {
            if (Files.isSymbolicLink(dst) || Files.isDirectory(dst, LinkOption.NOFOLLOW_LINKS)) {
                throw new IOException("refusing to overwrite symlink or directory: " + rel);
            }
            Files.delete(dst);
        }
        try (OutputStream out = Files.newOutputStream(dst, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
            long remaining = size;
            while (remaining > 0) {
                int want = (int) Math.min(copyBuf.length, remaining);
                int r = in.read(copyBuf, 0, want);
                if (r < 0) {
                    throw new EOFException("truncated tar file entry: " + rel);
                }
                out.write(copyBuf, 0, r);
                remaining -= r;
            }
        }
        skipPadding(in, size);
        applyFileMode(dst, mode);
    }

    private static void validateRelativeSymlink(Path stageReal, Path linkParent, String rawTarget) throws IOException {
        if (rawTarget == null || rawTarget.isEmpty()) {
            throw new IOException("empty symlink target in staged archive");
        }
        if (rawTarget.length() > MAX_PATH_LENGTH) {
            throw new IOException("symlink target exceeds length cap");
        }
        if (rawTarget.indexOf('\0') >= 0 || rawTarget.indexOf('\r') >= 0
                || rawTarget.indexOf('\n') >= 0 || rawTarget.indexOf('\\') >= 0) {
            throw new IOException("illegal character in symlink target");
        }
        if (rawTarget.startsWith("/") || hasWindowsDrivePrefix(rawTarget)) {
            throw new IOException("absolute symlink in staged archive is not allowed: " + rawTarget);
        }
        Path cur = linkParent.normalize();
        if (!cur.startsWith(stageReal)) {
            throw new IOException("symlink parent outside staging directory");
        }
        for (String seg : rawTarget.split("/")) {
            if (seg.isEmpty() || ".".equals(seg)) {
                continue;
            }
            if ("..".equals(seg)) {
                cur = cur.getParent();
                if (cur == null || !cur.startsWith(stageReal)) {
                    throw new IOException("symlink escapes staging directory: " + rawTarget);
                }
                continue;
            }
            cur = cur.resolve(seg).normalize();
            if (!cur.startsWith(stageReal)) {
                throw new IOException("symlink escapes staging directory: " + rawTarget);
            }
        }
    }

    private static void createSymlinkSafe(Path dst, Path rel, String rawTarget) throws IOException {
        if (Files.exists(dst, LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("refusing to overwrite existing path with symlink: " + rel);
        }
        try {
            Files.createSymbolicLink(dst, Path.of(rawTarget));
        } catch (IOException | UnsupportedOperationException e) {
            // Unprivileged Windows hosts lack symlink creation rights; npm .bin shims are non-essential.
            if (isWindows() && isNodeBinEntry(rel)) {
                return;
            }
            throw e;
        }
    }

    private static void copyHardlinkAsRegularFile(Path linkSrc, Path dst, Path rel, long mode) throws IOException {
        if (Files.exists(dst, LinkOption.NOFOLLOW_LINKS)) {
            if (Files.isSymbolicLink(dst) || Files.isDirectory(dst, LinkOption.NOFOLLOW_LINKS)) {
                throw new IOException("refusing to overwrite symlink or directory via hardlink: " + rel);
            }
        }
        Files.copy(linkSrc, dst, LinkOption.NOFOLLOW_LINKS, StandardCopyOption.REPLACE_EXISTING);
        applyFileMode(dst, mode);
    }

    private static void skipPadding(InputStream in, long size) throws IOException {
        long pad = (BLOCK_SIZE - (size % BLOCK_SIZE)) % BLOCK_SIZE;
        while (pad > 0) {
            long skipped = in.skip(pad);
            if (skipped > 0) {
                pad -= skipped;
                continue;
            }
            if (in.read() < 0) {
                throw new EOFException("truncated tar entry padding");
            }
            pad--;
        }
    }

    private static void applyFileMode(Path dst, long rawMode) {
        // Strip setuid, setgid, and sticky bits; keep owner rw so staging cleanup always succeeds.
        int perm = (int) (rawMode & 0777L);
        setPosixMode(dst, (perm & 0111) != 0 ? "rwxr-xr-x" : "rw-r--r--");
    }

    private static void setPosixMode(Path path, String mode) {
        try {
            Files.setPosixFilePermissions(path, PosixFilePermissions.fromString(mode));
        } catch (UnsupportedOperationException | IOException ignore) {
            // Non-POSIX filesystem.
        }
    }

    private static boolean isWindows() {
        return System.getProperty("os.name", "").toLowerCase(Locale.ROOT).contains("win");
    }

    private static boolean isNodeBinEntry(Path rel) {
        return rel.getNameCount() >= 3
                && "node_modules".equals(rel.getName(0).toString())
                && ".bin".equals(rel.getName(1).toString());
    }
}
