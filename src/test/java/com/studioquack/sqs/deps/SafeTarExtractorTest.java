package com.studioquack.sqs.deps;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.util.Arrays;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SafeTarExtractorTest {

    @TempDir
    Path tmp;

    private static final boolean IS_POSIX = !System.getProperty("os.name", "").toLowerCase().contains("win");

    @Test
    void extractsRegularFilesDirsPermissionsAndRelativeSymlinks() throws Exception {
        ByteArrayOutputStream tar = new ByteArrayOutputStream();
        writeDir(tar, "./", 0755);
        writeDir(tar, "./node_modules/", 0755);
        writeDir(tar, "./node_modules/.bin/", 0755);
        // Forward relative symlink (target appears later in archive, just like npm .bin entries).
        writeSymlink(tar, "./node_modules/.bin/demo", "../demo/cli.js");
        writeFile(tar, "./node_modules/demo/cli.js", "#!/usr/bin/env node\n".getBytes(StandardCharsets.UTF_8), 04755);
        writeFile(tar, "./node_modules/demo/package.json", "{\"name\":\"demo\"}".getBytes(StandardCharsets.UTF_8), 0644);
        writeEnd(tar, 10); // include extra blocking-factor zero blocks

        Path stage = tmp.resolve("stage");
        ByteArrayInputStream in = new ByteArrayInputStream(tar.toByteArray());
        SafeTarExtractor.Summary summary = SafeTarExtractor.extract(in, stage, SafeTarExtractor.Limits.defaults());

        assertTrue(summary.sawArchive());
        assertEquals(0, in.available(), "trailing tar zero padding must be drained to avoid SIGPIPE");
        assertEquals("{\"name\":\"demo\"}", Files.readString(stage.resolve("node_modules/demo/package.json")));
        if (IS_POSIX) {
            Path link = stage.resolve("node_modules/.bin/demo");
            assertTrue(Files.isSymbolicLink(link));
            assertEquals(Path.of("../demo/cli.js"), Files.readSymbolicLink(link));

            Set<PosixFilePermission> execPerms = Files.getPosixFilePermissions(stage.resolve("node_modules/demo/cli.js"));
            assertTrue(execPerms.contains(PosixFilePermission.OWNER_EXECUTE));
            Set<PosixFilePermission> dataPerms = Files.getPosixFilePermissions(stage.resolve("node_modules/demo/package.json"));
            assertFalse(dataPerms.contains(PosixFilePermission.OWNER_EXECUTE));
        }
    }

    @Test
    void supportsPaxAndGnuLongPathsAndUstarPrefix() throws Exception {
        String paxPath = "node_modules/@scope/very-long-package-name/"
                + "a".repeat(60) + "/" + "b".repeat(60) + "/index.d.ts";
        String gnuPath = "python_pkg/" + "c".repeat(70) + "/" + "d".repeat(50) + "/mod.py";

        ByteArrayOutputStream tar = new ByteArrayOutputStream();
        writePaxEntry(tar, paxPath, "export const x = 1;\n".getBytes(StandardCharsets.UTF_8));
        writeGnuLongFile(tar, gnuPath, "X = 1\n".getBytes(StandardCharsets.UTF_8));
        writeUstarPrefixedFile(tar, "deep/prefix/segment", "leaf.txt", "ok".getBytes(StandardCharsets.UTF_8));
        writeEnd(tar, 2);

        Path stage = tmp.resolve("stage-long");
        SafeTarExtractor.extract(new ByteArrayInputStream(tar.toByteArray()), stage, SafeTarExtractor.Limits.defaults());

        assertEquals("export const x = 1;\n", Files.readString(stage.resolve(paxPath)));
        assertEquals("X = 1\n", Files.readString(stage.resolve(gnuPath)));
        assertEquals("ok", Files.readString(stage.resolve("deep/prefix/segment/leaf.txt")));
    }

    @Test
    void copiesVerifiedInRootRegularHardlink() throws Exception {
        ByteArrayOutputStream tar = new ByteArrayOutputStream();
        writeFile(tar, "pkg/a.txt", "hello".getBytes(StandardCharsets.UTF_8), 0644);
        writeHardlink(tar, "pkg/b.txt", "pkg/a.txt");
        writeEnd(tar, 2);

        Path stage = tmp.resolve("stage-hl");
        SafeTarExtractor.Summary summary = SafeTarExtractor.extract(
                new ByteArrayInputStream(tar.toByteArray()), stage, SafeTarExtractor.Limits.defaults());

        assertEquals("hello", Files.readString(stage.resolve("pkg/b.txt")));
        assertEquals(10, summary.totalBytes(), "hardlink copy must count against byte cap");
    }

    @Test
    void emptyStreamReturnsNoArchiveWithoutError() throws Exception {
        Path stage = tmp.resolve("stage-empty");
        SafeTarExtractor.Summary summary = SafeTarExtractor.extract(
                new ByteArrayInputStream(new byte[0]), stage, SafeTarExtractor.Limits.defaults());
        assertFalse(summary.sawArchive());
        assertEquals(0, summary.entries());
    }

    @Test
    void rejectsPathTraversalAndAbsolutePaths() throws Exception {
        for (String bad : new String[]{"/etc/passwd", "../outside.txt", "a/../../outside.txt", "C:/evil.txt", "a\\b"}) {
            ByteArrayOutputStream tar = new ByteArrayOutputStream();
            writeFile(tar, bad, "x".getBytes(StandardCharsets.UTF_8), 0644);
            writeEnd(tar, 2);

            Path stage = tmp.resolve("bad-" + Math.abs(bad.hashCode()));
            assertThrows(IOException.class, () -> SafeTarExtractor.extract(
                    new ByteArrayInputStream(tar.toByteArray()), stage, SafeTarExtractor.Limits.defaults()),
                    "must reject path: " + bad);
        }
    }

    @Test
    void rejectsAbsoluteAndEscapingSymlinks() throws Exception {
        for (String badLink : new String[]{"/etc/passwd", "../../outside", "sub/../../../outside", "C:/win"}) {
            ByteArrayOutputStream tar = new ByteArrayOutputStream();
            writeSymlink(tar, "pkg/evil", badLink);
            writeEnd(tar, 2);

            Path stage = tmp.resolve("badlink-" + Math.abs(badLink.hashCode()));
            assertThrows(IOException.class, () -> SafeTarExtractor.extract(
                    new ByteArrayInputStream(tar.toByteArray()), stage, SafeTarExtractor.Limits.defaults()),
                    "must reject symlink target: " + badLink);
            assertFalse(Files.exists(stage.resolve("pkg/evil"), LinkOption.NOFOLLOW_LINKS));
        }
    }

    @Test
    void rejectsSymlinkParentTarSlip() throws Exception {
        if (!IS_POSIX) {
            return;
        }
        ByteArrayOutputStream tar = new ByteArrayOutputStream();
        writeDir(tar, "real/", 0755);
        writeSymlink(tar, "alias", "real");
        writeFile(tar, "alias/pwn.txt", "nope".getBytes(StandardCharsets.UTF_8), 0644);
        writeEnd(tar, 2);

        Path stage = tmp.resolve("stage-slip");
        assertThrows(IOException.class, () -> SafeTarExtractor.extract(
                new ByteArrayInputStream(tar.toByteArray()), stage, SafeTarExtractor.Limits.defaults()));
        assertFalse(Files.exists(stage.resolve("real/pwn.txt")));
    }

    @Test
    void rejectsDeviceNodesFifosAndBadChecksum() throws Exception {
        for (byte type : new byte[]{'3', '4', '6'}) {
            ByteArrayOutputStream tar = new ByteArrayOutputStream();
            writeRawHeader(tar, "dev/bad", "", 0, type, 0600, null);
            writeEnd(tar, 2);
            Path stage = tmp.resolve("dev-" + type);
            assertThrows(IOException.class, () -> SafeTarExtractor.extract(
                    new ByteArrayInputStream(tar.toByteArray()), stage, SafeTarExtractor.Limits.defaults()));
        }

        byte[] corrupt = new byte[512];
        Arrays.fill(corrupt, (byte) 'X');
        Path stageCorrupt = tmp.resolve("corrupt");
        assertThrows(IOException.class, () -> SafeTarExtractor.extract(
                new ByteArrayInputStream(corrupt), stageCorrupt, SafeTarExtractor.Limits.defaults()));
    }

    @Test
    void enforcesEntryCountAndByteCaps() throws Exception {
        ByteArrayOutputStream tar = new ByteArrayOutputStream();
        writeFile(tar, "a.txt", "12345".getBytes(StandardCharsets.UTF_8), 0644);
        writeFile(tar, "b.txt", "67890".getBytes(StandardCharsets.UTF_8), 0644);
        writeEnd(tar, 2);
        byte[] bytes = tar.toByteArray();

        assertThrows(IOException.class, () -> SafeTarExtractor.extract(
                new ByteArrayInputStream(bytes), tmp.resolve("cap-entries"),
                new SafeTarExtractor.Limits(1, 1024, 1024)));

        assertThrows(IOException.class, () -> SafeTarExtractor.extract(
                new ByteArrayInputStream(bytes), tmp.resolve("cap-total"),
                new SafeTarExtractor.Limits(10, 8, 1024)));

        assertThrows(IOException.class, () -> SafeTarExtractor.extract(
                new ByteArrayInputStream(bytes), tmp.resolve("cap-entry"),
                new SafeTarExtractor.Limits(10, 1024, 4)));
    }

    @Test
    void rejectsEscapingHardlinkAndHardlinkToSymlink() throws Exception {
        ByteArrayOutputStream tar1 = new ByteArrayOutputStream();
        writeHardlink(tar1, "a.txt", "../../etc/passwd");
        writeEnd(tar1, 2);
        assertThrows(IOException.class, () -> SafeTarExtractor.extract(
                new ByteArrayInputStream(tar1.toByteArray()), tmp.resolve("hl-escape"),
                SafeTarExtractor.Limits.defaults()));

        if (IS_POSIX) {
            ByteArrayOutputStream tar2 = new ByteArrayOutputStream();
            writeFile(tar2, "real.txt", "ok".getBytes(StandardCharsets.UTF_8), 0644);
            writeSymlink(tar2, "sym.txt", "real.txt");
            writeHardlink(tar2, "copy.txt", "sym.txt");
            writeEnd(tar2, 2);
            assertThrows(IOException.class, () -> SafeTarExtractor.extract(
                    new ByteArrayInputStream(tar2.toByteArray()), tmp.resolve("hl-sym"),
                    SafeTarExtractor.Limits.defaults()));
        }
    }

    // ------------------------------------------------------------------
    // Minimal tar builders for deterministic test archives
    // ------------------------------------------------------------------

    static void writeDir(ByteArrayOutputStream out, String name, int mode) throws IOException {
        writeRawHeader(out, name, "", 0, (byte) '5', mode, null);
    }

    static void writeFile(ByteArrayOutputStream out, String name, byte[] data, int mode) throws IOException {
        writeRawHeader(out, name, "", data.length, (byte) '0', mode, null);
        out.write(data);
        pad(out, data.length);
    }

    static void writeUstarPrefixedFile(ByteArrayOutputStream out, String prefix, String name, byte[] data)
            throws IOException {
        writeRawHeader(out, name, "", data.length, (byte) '0', 0644, prefix);
        out.write(data);
        pad(out, data.length);
    }

    static void writeSymlink(ByteArrayOutputStream out, String name, String target) throws IOException {
        writeRawHeader(out, name, target, 0, (byte) '2', 0777, null);
    }

    static void writeHardlink(ByteArrayOutputStream out, String name, String target) throws IOException {
        writeRawHeader(out, name, target, 0, (byte) '1', 0644, null);
    }

    static void writePaxEntry(ByteArrayOutputStream out, String longPath, byte[] data) throws IOException {
        byte[] pax = paxRecord("path", longPath);
        writeRawHeader(out, "PaxHeader/x", "", pax.length, (byte) 'x', 0644, null);
        out.write(pax);
        pad(out, pax.length);
        writeRawHeader(out, "truncated", "", data.length, (byte) '0', 0644, null);
        out.write(data);
        pad(out, data.length);
    }

    static void writeGnuLongFile(ByteArrayOutputStream out, String longPath, byte[] data) throws IOException {
        byte[] nameBytes = (longPath + "\0").getBytes(StandardCharsets.UTF_8);
        writeRawHeader(out, "././@LongLink", "", nameBytes.length, (byte) 'L', 0644, null);
        out.write(nameBytes);
        pad(out, nameBytes.length);
        writeRawHeader(out, "truncated", "", data.length, (byte) '0', 0644, null);
        out.write(data);
        pad(out, data.length);
    }

    static void writeEnd(ByteArrayOutputStream out, int zeroBlocks) throws IOException {
        out.write(new byte[zeroBlocks * 512]);
    }

    private static byte[] paxRecord(String key, String value) {
        byte[] body = (" " + key + "=" + value + "\n").getBytes(StandardCharsets.UTF_8);
        int len = body.length + 1;
        while (Integer.toString(len).length() + body.length != len) {
            len = Integer.toString(len).length() + body.length;
        }
        byte[] prefix = Integer.toString(len).getBytes(StandardCharsets.US_ASCII);
        byte[] rec = new byte[prefix.length + body.length];
        System.arraycopy(prefix, 0, rec, 0, prefix.length);
        System.arraycopy(body, 0, rec, prefix.length, body.length);
        return rec;
    }

    private static void writeRawHeader(ByteArrayOutputStream out, String name, String link, long size,
                                       byte type, int mode, String prefix) throws IOException {
        byte[] h = new byte[512];
        putString(h, 0, 100, name);
        putOctal(h, 100, 8, mode);
        putOctal(h, 108, 8, 0);
        putOctal(h, 116, 8, 0);
        putOctal(h, 124, 12, size);
        putOctal(h, 136, 12, 0);
        Arrays.fill(h, 148, 156, (byte) ' ');
        h[156] = type;
        putString(h, 157, 100, link);
        putString(h, 257, 6, "ustar");
        h[263] = '0';
        h[264] = '0';
        if (prefix != null) {
            putString(h, 345, 155, prefix);
        }
        long sum = 0;
        for (byte b : h) {
            sum += (b & 0xFF);
        }
        String chk = String.format("%06o\0 ", sum);
        System.arraycopy(chk.getBytes(StandardCharsets.US_ASCII), 0, h, 148, 8);
        out.write(h);
    }

    private static void putString(byte[] dst, int off, int len, String value) {
        byte[] b = value.getBytes(StandardCharsets.UTF_8);
        System.arraycopy(b, 0, dst, off, Math.min(b.length, len));
    }

    private static void putOctal(byte[] dst, int off, int len, long value) {
        String s = Long.toOctalString(value);
        int width = len - 1;
        String padded = "0".repeat(Math.max(0, width - s.length())) + s;
        byte[] b = padded.getBytes(StandardCharsets.US_ASCII);
        System.arraycopy(b, 0, dst, off, Math.min(b.length, width));
        dst[off + len - 1] = 0;
    }

    private static void pad(ByteArrayOutputStream out, int size) throws IOException {
        int rem = (512 - (size % 512)) % 512;
        if (rem > 0) {
            out.write(new byte[rem]);
        }
    }
}
