package com.studioquack.sqs.channel.net;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.studioquack.common.security.envelope.Direction;
import com.studioquack.common.security.envelope.EnvelopeCrypto;
import com.studioquack.common.security.envelope.SecureEnvelope;
import com.studioquack.sqs.channel.ChannelKemIkm;
import com.studioquack.sqs.secrets.DaemonBoundSealedStore;
import com.studioquack.sqs.secrets.DaemonFileCustody;
import lombok.extern.slf4j.Slf4j;

import java.nio.file.Path;
import java.util.Arrays;

/**
 * Stores the handshake's sealed WireGuard preshared key under daemon-bound custody.
 * A missing, unreadable, or unsealable value leaves the tunnel up.
 */
@Slf4j
public final class WgPskStore implements AutoCloseable {

    /** Envelope job key. Matches the control-plane broker. */
    public static final String JOB_KEY = "wg-psk";
    private static final int MAX_SEALED_CHARS = 65_536;

    private final DaemonFileCustody custody;
    private final ChannelKemIkm kem;
    private final Path dataDir;
    private final String envId;
    private final ObjectMapper mapper;
    private byte[] retained;

    public WgPskStore(DaemonFileCustody custody, ChannelKemIkm kem, Path dataDir,
                      String envId, ObjectMapper mapper) {
        this.custody = custody;
        this.kem = kem;
        this.dataDir = dataDir;
        this.envId = envId == null ? "" : envId;
        this.mapper = mapper;
    }

    /**
     * @return null when custody or the channel IKM holder is absent
     */
    public static WgPskStore open(DaemonFileCustody custody, ChannelKemIkm kem, Path dataDir,
                                  String envId, ObjectMapper mapper) {
        if (custody == null || kem == null || dataDir == null || mapper == null) {
            return null;
        }
        return new WgPskStore(custody, kem, dataDir, envId, mapper);
    }

    /**
     * Opens {@code sealedJson} and seals the 32-byte key to {@code net/wg-psk.key}.
     * Any failure is logged and swallowed.
     */
    public void install(String sealedJson, Integer epoch) {
        if (sealedJson == null || sealedJson.isBlank()) {
            return;
        }
        if (sealedJson.length() > MAX_SEALED_CHARS) {
            log.warn("channel/net: wireguard psk ignored (oversized); tunnel stays up");
            return;
        }
        byte[] ikm = null;
        byte[] psk = null;
        try {
            ikm = kem == null ? null : kem.ikmOrNull();
            if (ikm == null || ikm.length == 0 || custody == null || mapper == null) {
                return;
            }
            SecureEnvelope envelope = mapper.readValue(sealedJson, SecureEnvelope.class);
            psk = EnvelopeCrypto.open(ikm, envelope, Direction.BE_TO_AGENT, envId, JOB_KEY,
                    EnvelopeCrypto.DEFAULT_MAX_ENVELOPE_AGE_MS);
            if (psk == null || psk.length != 32) {
                return;
            }
            DaemonBoundSealedStore store = custody.wgPsk(dataDir);
            store.save(psk);
            hold(psk);
            log.info("channel/net: stored wireguard psk epoch={}", epoch);
        } catch (Exception ex) {
            log.warn("channel/net: wireguard psk not stored ({}); tunnel stays up", ex.toString());
        } finally {
            zero(psk);
            zero(ikm);
        }
    }

    /** Zeros the retained plaintext. The sealed file stays on disk. */
    @Override
    public void close() {
        byte[] previous = retained;
        retained = null;
        zero(previous);
    }

    boolean holdsPlaintext() {
        byte[] current = retained;
        if (current == null) {
            return false;
        }
        for (byte b : current) {
            if (b != 0) {
                return true;
            }
        }
        return false;
    }

    private void hold(byte[] psk) {
        byte[] previous = retained;
        retained = psk.clone();
        zero(previous);
    }

    private static void zero(byte[] raw) {
        if (raw != null) {
            Arrays.fill(raw, (byte) 0);
        }
    }
}
