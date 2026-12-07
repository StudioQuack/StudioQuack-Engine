package com.studioquack.sqs.security.hw;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.Comparator;
import java.util.concurrent.TimeUnit;

/**
 * Runs {@code tpm2_quote} with a fixed argument list and a three-second limit.
 * A missing tool or a failed quote returns no signature.
 */
final class OsTpmQuote {

    private OsTpmQuote() {
    }

    static byte[] attempt(byte[] message) {
        Path dir = null;
        Process process = null;
        try {
            dir = Files.createTempDirectory("sq-hw-quote-");
            Path signature = dir.resolve("sig.bin");
            Path quoted = dir.resolve("quote.bin");
            byte[] qualifier = MessageDigest.getInstance("SHA-256")
                    .digest(message == null ? new byte[0] : message);
            ProcessBuilder builder = new ProcessBuilder(
                    "tpm2_quote",
                    "-c", "0x81000001",
                    "-l", "sha256:0,2,4,7",
                    "-q", HwBinding.hex(qualifier),
                    "-m", quoted.toString(),
                    "-s", signature.toString(),
                    "-g", "sha256");
            builder.redirectOutput(ProcessBuilder.Redirect.DISCARD);
            builder.redirectError(ProcessBuilder.Redirect.DISCARD);
            process = builder.start();
            if (!process.waitFor(3, TimeUnit.SECONDS)) {
                process.destroyForcibly();
                return null;
            }
            if (process.exitValue() != 0 || !Files.isRegularFile(signature)) {
                return null;
            }
            long size = Files.size(signature);
            if (size <= 0 || size > 8192) {
                return null;
            }
            return Files.readAllBytes(signature);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            return null;
        } catch (Exception ex) {
            return null;
        } finally {
            if (process != null && process.isAlive()) {
                process.destroyForcibly();
            }
            deleteTree(dir);
        }
    }

    private static void deleteTree(Path dir) {
        if (dir == null) {
            return;
        }
        try (var walk = Files.walk(dir)) {
            walk.sorted(Comparator.reverseOrder()).forEach(path -> {
                try {
                    Files.deleteIfExists(path);
                } catch (Exception ignored) {
                    // A leftover temp file does not change the quote result.
                }
            });
        } catch (Exception ignored) {
            // The quote result is already decided.
        }
    }
}
