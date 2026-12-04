package com.studioquack.sqs.security.otp;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermission;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;

/**
 * Stores one pad file per id under the data directory and advances its cursor before the bytes are returned.
 * A consumed range is overwritten with 0x00. An exhausted pad does not wrap.
 */
@Component
public class OtpPadStore {

    public static final String EXHAUSTED = "otp pad exhausted";
    public static final String REPLAY = "otp offset already consumed";

    private static final int REPLAY_LIMIT = 2048;

    private final Path root;

    @Autowired
    public OtpPadStore(@Value("${sqs.channel.data-dir:${sqs.data-dir:./data}}") String dataDir) {
        this(Path.of(dataDir == null || dataDir.isBlank() ? "./data" : dataDir));
    }

    public OtpPadStore(Path dataDir) {
        if (dataDir == null) {
            throw new IllegalArgumentException("dataDir");
        }
        this.root = dataDir.resolve("otp-pads");
    }

    public void create(String padId, byte[] bytes) {
        String id = requireId(padId);
        if (bytes == null || bytes.length == 0) {
            throw new IllegalArgumentException("pad");
        }
        try {
            Files.createDirectories(root);
            Path file = padFile(id);
            if (Files.exists(file)) {
                throw new IllegalStateException("pad already exists");
            }
            Files.write(file, bytes);
            ownerOnly(file);
            Cursor cursor = new Cursor();
            cursor.total = bytes.length;
            cursor.next = 0;
            cursor.floor = 0;
            cursor.status = "ACTIVE";
            writeCursor(id, cursor);
        } catch (IOException ex) {
            throw new IllegalStateException("pad create refused");
        }
    }

    /**
     * Advances the cursor and fsyncs it, then returns that range and overwrites it with 0x00.
     * The same offset is not returned again.
     */
    public synchronized byte[] reserveAndTake(String padId, int length) {
        String id = requireId(padId);
        if (length <= 0) {
            throw new IllegalArgumentException("length");
        }
        Cursor cursor = readCursor(id);
        long end;
        try {
            end = Math.addExact(cursor.next, length);
        } catch (ArithmeticException ex) {
            throw new IllegalStateException(EXHAUSTED);
        }
        if (end > cursor.total) {
            throw new IllegalStateException(EXHAUSTED);
        }
        long offset = cursor.next;
        cursor.next = end;
        writeCursor(id, cursor);
        byte[] data = readRange(id, offset, length);
        zeroRange(id, offset, length);
        return data;
    }

    /**
     * Accepts a receiver offset once. A repeated or already-slid offset is refused, then the range is zeroed.
     */
    public synchronized void consumeReceiver(String padId, long offset, int length) {
        String id = requireId(padId);
        if (length <= 0 || offset < 0) {
            throw new IllegalArgumentException("offset");
        }
        Cursor cursor = readCursor(id);
        long end;
        try {
            end = Math.addExact(offset, length);
        } catch (ArithmeticException ex) {
            throw new IllegalStateException(EXHAUSTED);
        }
        if (end > cursor.total) {
            throw new IllegalStateException(EXHAUSTED);
        }
        String key = offset + ":" + length;
        if (offset < cursor.floor || cursor.replay.contains(key)) {
            throw new IllegalStateException(REPLAY);
        }
        cursor.replay.add(key);
        while (cursor.replay.size() > REPLAY_LIMIT) {
            String dropped = cursor.replay.remove(0);
            int colon = dropped.indexOf(':');
            long droppedOffset = Long.parseLong(dropped.substring(0, colon));
            int droppedLength = Integer.parseInt(dropped.substring(colon + 1));
            cursor.floor = Math.max(cursor.floor, droppedOffset + droppedLength);
        }
        writeCursor(id, cursor);
        zeroRange(id, offset, length);
    }

    public synchronized long remaining(String padId) {
        Cursor cursor = readCursor(requireId(padId));
        return cursor.total - cursor.next;
    }

    public synchronized void activate(String padId) {
        String id = requireId(padId);
        if (!Files.isRegularFile(padFile(id))) {
            throw new IllegalStateException("pad file missing");
        }
        Cursor cursor = readCursor(id);
        cursor.status = "ACTIVE";
        writeCursor(id, cursor);
    }

    private byte[] readRange(String padId, long offset, int length) {
        Path file = padFile(padId);
        try (FileChannel channel = FileChannel.open(file, StandardOpenOption.READ)) {
            ByteBuffer buf = ByteBuffer.allocate(length);
            channel.position(offset);
            while (buf.hasRemaining()) {
                int n = channel.read(buf);
                if (n < 0) {
                    throw new IllegalStateException(EXHAUSTED);
                }
            }
            return buf.array();
        } catch (IOException ex) {
            throw new IllegalStateException("pad read refused");
        }
    }

    private void zeroRange(String padId, long offset, int length) {
        Path file = padFile(padId);
        byte[] zeros = new byte[length];
        try (FileChannel channel = FileChannel.open(file, StandardOpenOption.WRITE)) {
            channel.position(offset);
            ByteBuffer buf = ByteBuffer.wrap(zeros);
            while (buf.hasRemaining()) {
                channel.write(buf);
            }
            channel.force(true);
        } catch (IOException ex) {
            throw new IllegalStateException("pad zeroize refused");
        } finally {
            Arrays.fill(zeros, (byte) 0);
        }
    }

    private Cursor readCursor(String padId) {
        Path path = cursorFile(padId);
        if (!Files.isRegularFile(path)) {
            throw new IllegalStateException("pad cursor missing");
        }
        try {
            String text = Files.readString(path, StandardCharsets.UTF_8);
            Cursor cursor = new Cursor();
            for (String line : text.split("\n")) {
                int eq = line.indexOf('=');
                if (eq < 0) {
                    continue;
                }
                String key = line.substring(0, eq);
                String value = line.substring(eq + 1).trim();
                switch (key) {
                    case "total" -> cursor.total = Long.parseLong(value);
                    case "next" -> cursor.next = Long.parseLong(value);
                    case "floor" -> cursor.floor = Long.parseLong(value);
                    case "status" -> cursor.status = value;
                    case "replay" -> {
                        if (!value.isEmpty()) {
                            cursor.replay.addAll(List.of(value.split(",")));
                        }
                    }
                    default -> {
                        // Ignore an unknown cursor field.
                    }
                }
            }
            return cursor;
        } catch (IOException | NumberFormatException ex) {
            throw new IllegalStateException("pad cursor refused");
        }
    }

    private void writeCursor(String padId, Cursor cursor) {
        StringBuilder text = new StringBuilder();
        text.append("total=").append(cursor.total).append('\n');
        text.append("next=").append(cursor.next).append('\n');
        text.append("floor=").append(cursor.floor).append('\n');
        text.append("status=").append(cursor.status).append('\n');
        text.append("replay=").append(String.join(",", cursor.replay)).append('\n');
        Path target = cursorFile(padId);
        Path tmp = root.resolve(padId + ".cursor.tmp");
        try {
            Files.writeString(tmp, text.toString(), StandardCharsets.UTF_8);
            try (FileChannel channel = FileChannel.open(tmp, StandardOpenOption.WRITE)) {
                channel.force(true);
            }
            ownerOnly(tmp);
            Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            ownerOnly(target);
        } catch (IOException atomicFailed) {
            try {
                Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING);
                ownerOnly(target);
            } catch (IOException ex) {
                throw new IllegalStateException("pad cursor refused");
            }
        }
    }

    private Path padFile(String padId) {
        return root.resolve(padId + ".sqpad");
    }

    private Path cursorFile(String padId) {
        return root.resolve(padId + ".cursor");
    }

    private static String requireId(String padId) {
        if (padId == null || !padId.matches("[A-Za-z0-9_\\-]{1,64}")) {
            throw new IllegalArgumentException("pad id");
        }
        return padId;
    }

    private static void ownerOnly(Path path) {
        try {
            Files.setPosixFilePermissions(path, Set.of(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE));
        } catch (IOException ignored) {
            // A file system without POSIX permissions still receives the zeroized range.
        }
    }

    private static final class Cursor {
        private long total;
        private long next;
        private long floor;
        private String status = "ACTIVE";
        private final List<String> replay = new ArrayList<>();
    }
}
