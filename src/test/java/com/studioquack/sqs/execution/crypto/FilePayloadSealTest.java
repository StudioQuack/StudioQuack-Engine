package com.studioquack.sqs.execution.crypto;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class FilePayloadSealTest {

    @TempDir
    Path dir;

    @Test
    void sealedBytesRoundTrip_andPredicatesRejectEverythingElse() throws Exception {
        byte[] plain = "{\"commandId\":\"cmd-1\"}".getBytes(StandardCharsets.UTF_8);
        byte[] sealed = FilePayloadSeal.seal(dir.resolve("payload.sealkey"), plain);

        assertThat(FilePayloadSeal.isSealed(sealed)).isTrue();
        assertThat(FilePayloadSeal.isLegacyJsonObject(sealed)).isFalse();
        assertThat(FilePayloadSeal.open(dir.resolve("payload.sealkey"), sealed)).isEqualTo(plain);

        byte[] json = " \n{\"jobId\":\"job-1\"}\n ".getBytes(StandardCharsets.UTF_8);
        assertThat(FilePayloadSeal.isLegacyJsonObject(json)).isTrue();
        assertThat(FilePayloadSeal.isSealed(json)).isFalse();
        assertThat(FilePayloadSeal.isLegacyJsonObject("not-json".getBytes(StandardCharsets.UTF_8))).isFalse();
        assertThat(FilePayloadSeal.isSealed(null)).isFalse();
        assertThat(FilePayloadSeal.isLegacyJsonObject(new byte[]{'{'})).isFalse();

        byte[] tampered = sealed.clone();
        tampered[tampered.length - 1] ^= 0x5a;
        assertThat(FilePayloadSeal.isSealed(tampered)).isTrue();
        assertThatThrownBy(() -> FilePayloadSeal.open(dir.resolve("payload.sealkey"), tampered))
                .isInstanceOf(java.io.IOException.class);
        assertThatThrownBy(() -> FilePayloadSeal.open(dir.resolve("payload.sealkey"), json))
                .isInstanceOf(java.io.IOException.class)
                .hasMessageContaining("payload is not sealed");
    }
}
