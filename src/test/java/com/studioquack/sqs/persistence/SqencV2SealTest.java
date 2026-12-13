package com.studioquack.sqs.persistence;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Base64;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SqencV2SealTest {

    @BeforeEach
    @AfterEach
    void clear() {
        SqencV2Seal.onInstalled(null);
        SqencV2Seal.install(null);
        SqencV2Aad.clear();
    }

    @Test
    void prefixedRowsAreAes256_andUnprefixedRowsPassThrough() {
        byte[] raw = "0123456789abcdef".getBytes(StandardCharsets.UTF_8);
        SqencV2Seal.install(raw);
        String aad = "deployed_script|row-1|script";
        String sealed = SqencV2Seal.seal("print('hi')", aad);
        assertTrue(sealed.startsWith("sqenc:v2:"));
        assertFalse(sealed.contains("print('hi')"));
        assertEquals("print('hi')", SqencV2Seal.open(sealed, aad));
        assertEquals("legacy stdout", SqencV2Seal.open("legacy stdout", aad));

        String message = SqencV2Seal.seal("{\"voice\":true}", "conversation_message|m1|attachments_json");
        assertTrue(message.startsWith("sqenc:v2:"));
        assertEquals("{\"voice\":true}", SqencV2Seal.open(message));
        String log = SqencV2Seal.seal("out", "sandbox_log|slog1|stdout");
        assertTrue(log.startsWith("sqenc:v2:"));
        assertThrows(IllegalStateException.class, () -> SqencV2Seal.open(log, "sandbox_log|other|stdout"));
    }

    @Test
    void converterUsesBoundRowId_andLeavesPlaintextWhenNoKeyIsInstalled() {
        SqencV2Aad.bind("sandbox_log", "slog1");
        SqencV2Converter.SandboxStdout converter = new SqencV2Converter.SandboxStdout();
        assertEquals("plain", converter.convertToDatabaseColumn("plain"));
        assertEquals("plain", converter.convertToEntityAttribute("plain"));

        SqencV2Seal.install(Base64.getDecoder().decode(Base64.getEncoder().encode(
                "0123456789abcdef0123456789abcdef".getBytes(StandardCharsets.UTF_8))));
        String stored = converter.convertToDatabaseColumn("hello");
        assertTrue(stored.startsWith("sqenc:v2:"));
        assertEquals("hello", converter.convertToEntityAttribute(stored));
        assertEquals("sandbox_log|slog1|stdout", SqencV2Seal.embeddedAad(stored));
    }
}
