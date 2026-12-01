package com.studioquack.sqs.sandbox.queue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.studioquack.sqs.execution.crypto.FilePayloadSeal;
import com.studioquack.sqs.secrets.OwnerOnlyFiles;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;
import java.util.zip.CRC32C;

/**
 * Durable write-ahead log. Append-only + fsync after every commit so a job survives a host crash;
 * each record carries a CRC32C (Castagnoli) so a torn tail write is detected and tolerated on
 * replay (the in-flight record is lost, nothing before it).
 */
public final class WriteAheadLog implements AutoCloseable {

    private static final byte[] MAGIC = "SQWL".getBytes(StandardCharsets.US_ASCII);
    private static final int VERSION = 1;
    private static final int HEADER_LEN = MAGIC.length + 4;
    public static final int MAX_RECORD = 1 << 20; // 1 MiB

    private final Path path;
    private final ObjectMapper mapper;
    private RandomAccessFile raf;
    private final Object lock = new Object();
    private boolean legacyUnsealedSeen;

    public WriteAheadLog(Path path, ObjectMapper mapper) throws IOException {
        this.path = path.toAbsolutePath().normalize();
        this.mapper = mapper;
        if (Files.exists(this.path, LinkOption.NOFOLLOW_LINKS) && Files.isSymbolicLink(this.path)) {
            throw new IOException("wal: refusing symbolic link " + this.path);
        }
        if (this.path.getParent() != null) {
            OwnerOnlyFiles.ensureOwnerOnlyDir(this.path.getParent());
        }
        // Create or touch without following symlinks and enforce 0600 permissions before opening RAF.
        try (FileChannel ignored = FileChannel.open(
                this.path,
                StandardOpenOption.CREATE,
                StandardOpenOption.READ,
                StandardOpenOption.WRITE,
                LinkOption.NOFOLLOW_LINKS)) {
            // File ensured.
        }
        OwnerOnlyFiles.restrictFileToOwner(this.path);
        this.raf = new RandomAccessFile(this.path.toFile(), "rw");
        try {
            if (raf.length() == 0) {
                writeHeader(raf);
            } else {
                verifyHeader();
            }
            raf.seek(raf.length());
        } catch (IOException e) {
            try {
                raf.close();
            } catch (IOException ignored) {
            }
            throw e;
        }
    }

    private static void writeHeader(RandomAccessFile targetRaf) throws IOException {
        targetRaf.seek(0);
        targetRaf.write(MAGIC);
        ByteBuffer v = ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(VERSION);
        targetRaf.write(v.array());
        targetRaf.getFD().sync();
    }

    private void verifyHeader() throws IOException {
        byte[] hdr = new byte[HEADER_LEN];
        raf.seek(0);
        raf.readFully(hdr);
        for (int i = 0; i < MAGIC.length; i++) {
            if (hdr[i] != MAGIC[i]) {
                throw new IOException("wal: bad magic; refusing to overwrite " + path);
            }
        }
        int v = ByteBuffer.wrap(hdr, MAGIC.length, 4).order(ByteOrder.LITTLE_ENDIAN).getInt();
        if (v != VERSION) {
            throw new IOException("wal: unsupported format_version " + v + " (we speak " + VERSION + ")");
        }
    }

    /** Serialises + appends a record and fsyncs. */
    public void append(WalRecord record) throws IOException {
        byte[] body = serializeValidatedRecord(record);
        byte[] hdrBytes = buildRecordHeader(body);
        synchronized (lock) {
            raf.seek(raf.length());
            raf.write(hdrBytes);
            raf.write(body);
            raf.write('\n');
            raf.getFD().sync();
        }
    }

    private byte[] serializeValidatedRecord(WalRecord record) throws IOException {
        byte[] plain = mapper.writeValueAsBytes(record);
        byte[] body = FilePayloadSeal.seal(sealKeyPath(), plain);
        if (body.length > MAX_RECORD) {
            throw new IOException("wal: record too large (" + body.length + " > " + MAX_RECORD + ")");
        }
        return body;
    }

    private Path sealKeyPath() {
        return path.resolveSibling(path.getFileName().toString() + ".sealkey");
    }

    private static byte[] buildRecordHeader(byte[] body) {
        CRC32C crc = new CRC32C();
        crc.update(body, 0, body.length);
        ByteBuffer hdr = ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN);
        hdr.putInt(body.length);
        hdr.putInt((int) crc.getValue());
        return hdr.array();
    }

    /**
     * Atomically compacts/rewrites the WAL with {@code liveRecords} via a {@code 0600} sibling
     * temporary file + fsync + atomic rename so crash mid-compaction never corrupts the log.
     */
    public void rewrite(List<WalRecord> liveRecords) throws IOException {
        synchronized (lock) {
            Path parent = path.getParent();
            if (parent == null) {
                throw new IOException("wal: path has no parent directory: " + path);
            }
            OwnerOnlyFiles.ensureOwnerOnlyDir(parent);
            Path tmp = OwnerOnlyFiles.createOwnerOnlyTempFile(
                    parent, path.getFileName().toString() + ".", ".compact.tmp", false);
            boolean moved = false;
            try {
                try (RandomAccessFile tmpRaf = new RandomAccessFile(tmp.toFile(), "rw")) {
                    writeHeader(tmpRaf);
                    if (liveRecords != null) {
                        for (WalRecord rec : liveRecords) {
                            if (rec == null) {
                                continue;
                            }
                            byte[] body = serializeValidatedRecord(rec);
                            tmpRaf.write(buildRecordHeader(body));
                            tmpRaf.write(body);
                            tmpRaf.write('\n');
                        }
                    }
                    tmpRaf.getFD().sync();
                }
                raf.close();
                try {
                    Files.move(tmp, path, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
                } catch (AtomicMoveNotSupportedException ignored) {
                    Files.move(tmp, path, StandardCopyOption.REPLACE_EXISTING);
                }
                moved = true;
                OwnerOnlyFiles.restrictFileToOwner(path);
                raf = new RandomAccessFile(path.toFile(), "rw");
                raf.seek(raf.length());
            } finally {
                if (!moved) {
                    try {
                        Files.deleteIfExists(tmp);
                    } catch (IOException ignored) {
                    }
                }
            }
        }
    }

    /**
     * Replays the log, returning EVERY record in insertion order (the caller reduces them to the
     * latest state per {@code jobId} by merging fields — a {@code submit} carries the language +
     * source, a {@code finish} the terminal state + outputs, so both must be folded, not just the
     * last). A torn / bad-CRC tail record is reported via {@code warn} and stops the scan — everything
     * before it is intact.
     */
    public boolean hadLegacyUnsealed() {
        return legacyUnsealedSeen;
    }

    public List<WalRecord> replay(Consumer<String> warn) throws IOException {
        List<WalRecord> records = new ArrayList<>();
        synchronized (lock) {
            legacyUnsealedSeen = false;
            long len = raf.length();
            raf.seek(HEADER_LEN);
            long pos = HEADER_LEN;
            while (pos + 8 <= len) {
                byte[] hdr = new byte[8];
                raf.readFully(hdr);
                ByteBuffer hb = ByteBuffer.wrap(hdr).order(ByteOrder.LITTLE_ENDIAN);
                int size = hb.getInt();
                int crcExpected = hb.getInt();
                if (size < 0 || size > MAX_RECORD || pos + 8 + size + 1 > len) {
                    warnTo(warn, "wal: torn/bogus record header at offset " + pos);
                    break;
                }
                byte[] body = new byte[size];
                raf.readFully(body);
                int nl = raf.read(); // trailing '\n'
                CRC32C crc = new CRC32C();
                crc.update(body, 0, body.length);
                if ((int) crc.getValue() != crcExpected) {
                    warnTo(warn, "wal: bad CRC at offset " + pos + "; stopping replay");
                    break;
                }
                if (nl != '\n') {
                    warnTo(warn, "wal: missing record terminator at offset " + pos);
                    break;
                }
                try {
                    byte[] plain;
                    if (FilePayloadSeal.isSealed(body)) {
                        plain = FilePayloadSeal.open(sealKeyPath(), body);
                    } else if (FilePayloadSeal.isLegacyJsonObject(body)) {
                        plain = body;
                        legacyUnsealedSeen = true;
                    } else {
                        throw new IOException("payload is not sealed");
                    }
                    WalRecord rec = mapper.readValue(plain, WalRecord.class);
                    if (rec.jobId() != null) {
                        records.add(rec);
                    }
                } catch (IOException e) {
                    throw e;
                } catch (Exception e) {
                    warnTo(warn, "wal: bad json at offset " + pos + ": " + e.getMessage());
                    // A single unparsable-but-CRC-valid record is skipped (Go parity: `continue`).
                }
                pos += 8 + size + 1;
            }
            if (pos < len) {
                warnTo(warn, "wal: truncating torn tail from " + len + " to " + pos);
                raf.setLength(pos);
                raf.getFD().sync();
            }
            raf.seek(pos);
        }
        return records;
    }

    @Override
    public void close() throws IOException {
        synchronized (lock) {
            raf.close();
        }
    }

    private static void warnTo(Consumer<String> warn, String msg) {
        if (warn != null) {
            warn.accept(msg);
        }
    }
}
