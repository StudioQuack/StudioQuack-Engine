package com.studioquack.sqs.channel.net;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.studioquack.common.security.envelope.Direction;
import com.studioquack.common.security.envelope.EnvelopeCrypto;
import com.studioquack.sqs.channel.ChannelKemIkm;
import com.studioquack.sqs.channel.config.SqsChannelProperties;
import com.studioquack.sqs.secrets.DaemonBoundSealedStore;
import com.studioquack.sqs.secrets.DaemonFileCustody;
import com.studioquack.sqs.secrets.SecretStoreNamespace;
import com.studioquack.sqs.secrets.os.InMemorySecretManager;
import com.studioquack.sqs.secrets.os.OsSecretManagerProperties;
import com.studioquack.sqs.secrets.os.UnavailableSecretManager;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WgPskStoreTest {

    private static final String ENV = "env-wg-psk";
    private static final ObjectMapper JSON = new ObjectMapper();

    @TempDir
    Path dataDir;

    @Test
    void sealedPsk_roundTrips_andCloseZerosThePlaintext() throws Exception {
        byte[] ikm = new byte[32];
        Arrays.fill(ikm, (byte) 3);
        byte[] psk = new byte[32];
        Arrays.fill(psk, (byte) 9);
        String sealed = JSON.writeValueAsString(EnvelopeCrypto.sealV2(
                ikm, Direction.BE_TO_AGENT, ENV, WgPskStore.JOB_KEY, psk, Instant.now().toEpochMilli()));
        ChannelKemIkm kem = new ChannelKemIkm();
        kem.install(ENV, ikm);
        DaemonFileCustody custody = custody(new InMemorySecretManager());
        WgPskStore store = new WgPskStore(custody, kem, dataDir, ENV, JSON);

        store.install(sealed, 42);

        assertTrue(store.holdsPlaintext());
        byte[] loaded = custody.wgPsk(dataDir).load().orElseThrow();
        assertArrayEquals(psk, loaded);
        byte[] wire = Files.readAllBytes(dataDir.resolve("net").resolve("wg-psk.key"));
        assertTrue(startsWithMagic(wire));
        assertFalse(new String(wire, java.nio.charset.StandardCharsets.ISO_8859_1).contains("plaintext"));
        store.close();
        assertFalse(store.holdsPlaintext());
        assertArrayEquals(psk, custody.wgPsk(dataDir).load().orElseThrow());
    }

    @Test
    void badEnvelopeOrMissingCustody_doesNotThrow() {
        ChannelKemIkm kem = new ChannelKemIkm();
        kem.install(ENV, new byte[]{1, 2, 3, 4});
        WgPskStore ready = new WgPskStore(custody(new InMemorySecretManager()), kem, dataDir, ENV, JSON);
        assertDoesNotThrow(() -> ready.install(null, 1));
        assertDoesNotThrow(() -> ready.install("not-json", 1));
        WgPskStore dark = new WgPskStore(custody(new UnavailableSecretManager()), kem, dataDir, ENV, JSON);
        assertDoesNotThrow(() -> dark.install("{\"v\":2}", 1));
        assertFalse(dark.holdsPlaintext());
    }

    private DaemonFileCustody custody(com.studioquack.sqs.secrets.os.OsSecretManager os) {
        SqsChannelProperties channel = new SqsChannelProperties();
        channel.setEnvId(ENV);
        return new DaemonFileCustody(os, new SecretStoreNamespace(new OsSecretManagerProperties(), channel), channel);
    }

    private static boolean startsWithMagic(byte[] wire) {
        byte[] magic = DaemonBoundSealedStore.MAGIC;
        if (wire.length < magic.length) {
            return false;
        }
        for (int i = 0; i < magic.length; i++) {
            if (wire[i] != magic[i]) {
                return false;
            }
        }
        return true;
    }
}
