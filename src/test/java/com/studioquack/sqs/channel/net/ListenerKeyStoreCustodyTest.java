package com.studioquack.sqs.channel.net;

import com.studioquack.sqs.channel.config.SqsChannelProperties;
import com.studioquack.sqs.secrets.DaemonBoundSealedStore;
import com.studioquack.sqs.secrets.DaemonFileCustody;
import com.studioquack.sqs.secrets.SecretStoreNamespace;
import com.studioquack.sqs.secrets.os.InMemorySecretManager;
import com.studioquack.sqs.secrets.os.OsSecretManager;
import com.studioquack.sqs.secrets.os.OsSecretManagerProperties;
import com.studioquack.sqs.secrets.os.SecretStoreUnavailableException;
import com.studioquack.sqs.secrets.os.UnavailableSecretManager;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Listener key custody: a null store stays plaintext, a sealed file is never opened as PEM, and a
 * required OS store that cannot seal does not write a private key.
 */
class ListenerKeyStoreCustodyTest {

    @TempDir
    Path dataDir;

    @Test
    void nullStore_writesPlaintext() throws Exception {
        ListenerKeyStore.loadOrCreate(dataDir, "env-a", null);
        assertTrue(Files.readString(keyPath()).contains("BEGIN PRIVATE KEY"));
    }

    @Test
    void custodyRequired_doesNotWritePlaintext() {
        DaemonBoundSealedStore sealed = custody(new UnavailableSecretManager()).netListenerKey(dataDir);
        assertThrows(SecretStoreUnavailableException.class,
                () -> ListenerKeyStore.loadOrCreate(dataDir, "env-a", sealed));
        assertFalse(Files.exists(keyPath()));
    }

    @Test
    void sealedFile_isNotReplacedWithPlaintextWhenCustodyIsDown() throws Exception {
        DaemonFileCustody up = custody(new InMemorySecretManager());
        ListenerKeyStore.loadOrCreate(dataDir, "env-a", up.netListenerKey(dataDir));
        byte[] sealedBytes = Files.readAllBytes(keyPath());
        assertTrue(startsWithMagic(sealedBytes));

        DaemonBoundSealedStore down = custody(new UnavailableSecretManager()).netListenerKey(dataDir);
        assertThrows(SecretStoreUnavailableException.class,
                () -> ListenerKeyStore.loadOrCreate(dataDir, "env-a", down, false));
        byte[] after = Files.readAllBytes(keyPath());
        assertTrue(startsWithMagic(after));
        assertFalse(new String(after, StandardCharsets.ISO_8859_1).contains("BEGIN PRIVATE KEY"));
    }

    private Path keyPath() {
        return dataDir.resolve("net").resolve("listener.key");
    }

    private static DaemonFileCustody custody(OsSecretManager os) {
        SqsChannelProperties channel = new SqsChannelProperties();
        channel.setEnvId("env-a");
        channel.setDataDir("unused");
        return new DaemonFileCustody(os, new SecretStoreNamespace(new OsSecretManagerProperties(), channel),
                channel);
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
