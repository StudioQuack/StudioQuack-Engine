package com.studioquack.common.security.entropy;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

/**
 * Reads {@code /dev/hwrng} when that device is readable.
 * Falls back only when {@code trngRequired} is false.
 */
public final class LinuxHwrngEntropySource implements IHardwareEntropySource {

    /** Default hardware RNG device. */
    public static final Path DEFAULT_DEVICE = Path.of("/dev/hwrng");

    private final Path device;
    private final boolean trngRequired;
    private final IHardwareEntropySource fallback;

    public LinuxHwrngEntropySource(boolean trngRequired) {
        this(DEFAULT_DEVICE, trngRequired, new StandardSecureRandomSource());
    }

    public LinuxHwrngEntropySource(Path device, boolean trngRequired, IHardwareEntropySource fallback) {
        if (device == null) {
            throw new IllegalArgumentException("device");
        }
        this.device = device;
        this.trngRequired = trngRequired;
        this.fallback = fallback;
    }

    @Override
    public byte[] nextBytes(int length) {
        if (length < 0 || length > MAX_BYTES) {
            throw new IllegalArgumentException("entropy length refused");
        }
        if (length == 0) {
            return new byte[0];
        }
        try {
            if (java.nio.file.Files.isReadable(device)) {
                return readExact(device, length);
            }
        } catch (IOException ex) {
            if (trngRequired) {
                throw new IllegalStateException("hardware entropy read failed", ex);
            }
        }
        if (trngRequired || fallback == null) {
            throw new IllegalStateException("hardware entropy required");
        }
        return fallback.nextBytes(length);
    }

    @Override
    public boolean hardwareBacked() {
        return java.nio.file.Files.isReadable(device);
    }

    private static byte[] readExact(Path device, int length) throws IOException {
        byte[] out = new byte[length];
        try (FileChannel channel = FileChannel.open(device, StandardOpenOption.READ)) {
            ByteBuffer buf = ByteBuffer.wrap(out);
            while (buf.hasRemaining()) {
                int n = channel.read(buf);
                if (n < 0) {
                    throw new IOException("hardware entropy device ended early");
                }
            }
        }
        return out;
    }
}
