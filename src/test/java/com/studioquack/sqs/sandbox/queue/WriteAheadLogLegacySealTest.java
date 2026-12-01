package com.studioquack.sqs.sandbox.queue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.studioquack.sqs.execution.crypto.FilePayloadSeal;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.zip.CRC32C;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class WriteAheadLogLegacySealTest {

    private final ObjectMapper mapper = new ObjectMapper();

    @TempDir
    Path dir;

    @Test
    void legacyJsonObject_isKeptAndRewrittenSealed() throws Exception {
        Path wal = dir.resolve("sqs-jobs.wal");
        try (WriteAheadLog created = new WriteAheadLog(wal, mapper)) {
            // Header only.
        }
        String json = "{\"op\":\"submit\",\"jobId\":\"job-legacy\",\"language\":\"python\","
                + "\"source\":\"print(1)\",\"state\":\"QUEUED\",\"enqueuedAt\":"
                + System.currentTimeMillis() + ",\"environmentId\":\"env-1\"}";
        appendRecord(wal, json.getBytes(StandardCharsets.UTF_8));

        try (WriteAheadLog log = new WriteAheadLog(wal, mapper)) {
            var records = log.replay(msg -> { });
            assertThat(log.hadLegacyUnsealed()).isTrue();
            assertThat(records).extracting(WalRecord::jobId).containsExactly("job-legacy");
        }

        DurableJobQueue queue = DurableJobQueue.openAt(wal, mapper, "env-1");
        try {
            assertThat(queue.get("job-legacy")).isPresent();
            assertThat(queue.get("job-legacy").orElseThrow().language).isEqualTo("python");
        } finally {
            queue.close();
        }
        assertThat(everyRecordSealed(wal)).isTrue();
    }

    @Test
    void tamperedSeal_andPlainGarbage_failClosed() throws Exception {
        Path tamperedWal = dir.resolve("tampered.wal");
        try (WriteAheadLog created = new WriteAheadLog(tamperedWal, mapper)) {
            // Header only.
        }
        byte[] sealed = FilePayloadSeal.seal(
                tamperedWal.resolveSibling(tamperedWal.getFileName() + ".sealkey"),
                "{\"jobId\":\"job-tampered\"}".getBytes(StandardCharsets.UTF_8));
        sealed[sealed.length - 1] ^= 0x5a;
        appendRecord(tamperedWal, sealed);
        try (WriteAheadLog log = new WriteAheadLog(tamperedWal, mapper)) {
            assertThatThrownBy(() -> log.replay(msg -> { }))
                    .isInstanceOf(IOException.class);
        }
        assertThatThrownBy(() -> DurableJobQueue.openAt(tamperedWal, mapper, "env-1"))
                .isInstanceOf(IOException.class);

        Path garbage = dir.resolve("garbage.wal");
        try (WriteAheadLog created = new WriteAheadLog(garbage, mapper)) {
            // Header only.
        }
        appendRecord(garbage, "not-json".getBytes(StandardCharsets.UTF_8));
        try (WriteAheadLog log = new WriteAheadLog(garbage, mapper)) {
            assertThatThrownBy(() -> log.replay(msg -> { }))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("payload is not sealed");
        }
    }

    private static void appendRecord(Path file, byte[] body) throws IOException {
        CRC32C crc = new CRC32C();
        crc.update(body);
        ByteBuffer hdr = ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN);
        hdr.putInt(body.length);
        hdr.putInt((int) crc.getValue());
        try (RandomAccessFile raf = new RandomAccessFile(file.toFile(), "rw")) {
            raf.seek(raf.length());
            raf.write(hdr.array());
            raf.write(body);
            raf.write('\n');
        }
    }

    private static boolean everyRecordSealed(Path file) throws IOException {
        byte[] all = Files.readAllBytes(file);
        int pos = 8;
        boolean any = false;
        while (pos + 8 <= all.length) {
            int size = ByteBuffer.wrap(all, pos, 4).order(ByteOrder.LITTLE_ENDIAN).getInt();
            if (size < 0 || pos + 8 + size + 1 > all.length || all[pos + 8 + size] != '\n') {
                return false;
            }
            if (!FilePayloadSeal.isSealed(Arrays.copyOfRange(all, pos + 8, pos + 8 + size))) {
                return false;
            }
            any = true;
            pos += 8 + size + 1;
        }
        return any && pos == all.length;
    }
}
