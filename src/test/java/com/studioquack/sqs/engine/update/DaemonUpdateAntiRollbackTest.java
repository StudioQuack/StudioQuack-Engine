package com.studioquack.sqs.engine.update;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Refuse a release whose manifest time is earlier than the installed build. */
class DaemonUpdateAntiRollbackTest {

    private static final ObjectMapper OM = new ObjectMapper();
    private static final String V = "1.0.0";
    private static final String T1 = "2026-12-01T00:00:00Z";
    private static final String T2 = "2026-12-10T16:55:30Z";
    private static final String T3 = "2026-12-12T00:00:00Z";

    @Test
    void noMarkerAndNoStamp_allowsAnySignedRelease() throws Exception {
        verify(manifest(V, T1, "stable"), null, null);
    }

    @Test
    void noMarker_usesTheStampedIdentity(@TempDir Path tmp) throws Exception {
        Path state = tmp.resolve("installed-version.state");
        var floor = floor(V, T2);
        assertThrows(SecurityException.class, () -> verify(manifest(V, T1, "dev"), state, floor));
        verify(manifest(V, T2, "stable"), state, floor);
        verify(manifest(V, T3, "dev"), state, floor);
    }

    @Test
    void markerFromAPreviousInstall_thenTheNextRelease(@TempDir Path tmp) throws Exception {
        Path state = tmp.resolve("installed-version.state");
        DaemonUpdateService.recordVersionState(state, OM.readTree(manifest(V, T2, "stable")), null);
        assertThrows(SecurityException.class,
                () -> verify(manifest(V, T1, "stable"), state, floor(V, T2)));
        verify(manifest(V, T3, "stable"), state, floor(V, T2));
    }

    @Test
    void olderRelease_isRefusedWhateverChannelItNames(@TempDir Path tmp) throws Exception {
        Path state = tmp.resolve("installed-version.state");
        DaemonUpdateService.recordVersionState(state, OM.readTree(manifest(V, T3, "stable")), null);
        assertThrows(SecurityException.class,
                () -> verify(manifest(V, T1, "dev"), state, floor(V, T3)));
        verify(manifest(V, T3, "dev"), state, floor(V, T3));
    }

    @Test
    void sameVersionReinstall_isAllowed() throws Exception {
        verify(manifest(V, T2, "stable"), null, floor(V, T2));
        verify(manifest(V, T2, null), null, floor(V, T2));
    }

    @Test
    void corruptMarker_fallsBackToTheStamp(@TempDir Path tmp) throws Exception {
        Path state = tmp.resolve("installed-version.state");
        Files.writeString(state, "\u0000not-a-properties-file", StandardCharsets.ISO_8859_1);
        assertThrows(SecurityException.class,
                () -> verify(manifest(V, T1, "stable"), state, floor(V, T2)));
        verify(manifest(V, T3, "dev"), state, floor(V, T2));
    }

    @Test
    void unreadableMarker_fallsBackToTheStamp(@TempDir Path tmp) throws Exception {
        Path dir = tmp.resolve("installed-version.state");
        Files.createDirectory(dir);
        assertThrows(SecurityException.class,
                () -> verify(manifest(V, T1, "stable"), dir, floor(V, T2)));
    }

    @Test
    void markerThatStillNamesAChannel_loads(@TempDir Path tmp) throws Exception {
        Path state = tmp.resolve("installed-version.state");
        Files.writeString(state, "version=" + V + "\nbuiltAt=" + T2 + "\nchannel=stable\n");
        DaemonUpdateService.VersionState read = DaemonUpdateService.readVersionState(state);
        assertEquals(V, read.version());
        assertEquals(T2, read.builtAt());
        assertThrows(SecurityException.class, () -> verify(manifest(V, T1, "dev"), state, null));
    }

    @Test
    void loweredMarker_cannotDropBelowTheStamp() throws Exception {
        var marker = new DaemonUpdateService.VersionState(V, T1);
        var embedded = floor(V, T2);
        assertEquals(T2, DaemonUpdateService.releaseFloor(marker, embedded).builtAt());
        assertThrows(SecurityException.class, () -> DaemonUpdateService.verifyManifestFreshnessAndAntiRollback(
                OM.readTree(manifest(V, T1, "stable")), null, null, embedded));
    }

    @Test
    void allowRollback_installsAnOlderReleaseOnPurpose() throws Exception {
        String body = "{\"version\":\"" + V + "\",\"builtAt\":\"" + T1
                + "\",\"channel\":\"dev\",\"allowRollback\":true}";
        DaemonUpdateService.verifyManifestFreshnessAndAntiRollback(
                OM.readTree(body), null, null, floor(V, T3));
    }

    @Test
    void missingExpiresAt_isAccepted() throws Exception {
        verify(manifest(V, T3, "stable"), null, floor(V, T2));
    }

    @Test
    void freshInstall_seedsMarkerFromTheRunningBuild(@TempDir Path tmp) throws Exception {
        Path state = tmp.resolve("installed-version.state");
        assertTrue(DaemonUpdateService.seedInstalledMarker(state, floor(V, T2)));
        DaemonUpdateService.VersionState read = DaemonUpdateService.readVersionState(state);
        assertEquals(V, read.version());
        assertEquals(T2, read.builtAt());
        assertFalse(DaemonUpdateService.seedInstalledMarker(state, floor(V, T3)));
        assertEquals(T2, DaemonUpdateService.readVersionState(state).builtAt());
        assertFalse(DaemonUpdateService.seedInstalledMarker(tmp.resolve("unstamped.state"),
                new DaemonUpdateService.VersionState(V, null)));
    }

    @Test
    void blankVersion_stillRefusesAnOlderBuiltAt(@TempDir Path tmp) throws Exception {
        Path state = tmp.resolve("installed-version.state");
        Files.writeString(state, "builtAt=" + T3 + "\nchannel=stable\n");
        assertThrows(SecurityException.class, () -> verify(manifest(null, T1, "stable"), state, null));
        verify(manifest(null, T3, "stable"), state, null);
        verify(manifest(null, T1, "dev"), state, null);
    }

    @Test
    void blankCandidateVersion_stillRefusesAnOlderBuiltAt(@TempDir Path tmp) throws Exception {
        Path state = tmp.resolve("installed-version.state");
        Files.writeString(state, "version=" + V + "\nbuiltAt=" + T3 + "\nchannel=stable\n");
        assertThrows(SecurityException.class, () -> verify(manifest(null, T1, "stable"), state, null));
    }

    @Test
    void expiresAt_isRequiredAfterTheCutoff() throws Exception {
        var identity = floor(V, "2026-12-14T00:00:01Z");
        assertThrows(SecurityException.class,
                () -> verify(manifest(V, "2026-12-14T00:00:01Z", "stable"), null, identity));
        String future = Instant.now().plusSeconds(86_400).toString();
        String body = "{\"version\":\"" + V + "\",\"builtAt\":\"2026-12-14T00:00:01Z\",\"expiresAt\":\""
                + future + "\"}";
        DaemonUpdateService.verifyManifestFreshnessAndAntiRollback(OM.readTree(body), null, null, identity);
        assertThrows(SecurityException.class, () -> DaemonUpdateService.verifyManifestFreshnessAndAntiRollback(
                OM.readTree(manifest(V, T2, "stable")), null, null, floor(V, T2), Boolean.TRUE));
    }

    @Test
    void unresolvedStampTokens_areAbsent() {
        Properties properties = new Properties();
        properties.setProperty("version", "@sq.release.version@");
        properties.setProperty("builtAt", "${sq.release.builtAt}");
        assertNull(ReleaseIdentity.from(properties));
        properties.setProperty("version", V);
        properties.setProperty("builtAt", "@sq.release.builtAt@");
        assertEquals(V, ReleaseIdentity.from(properties).version());
        assertNull(ReleaseIdentity.from(properties).builtAt());
        properties.setProperty("version", "");
        assertNull(ReleaseIdentity.from(properties));
    }

    private static void verify(String json, Path state, DaemonUpdateService.VersionState embedded) throws Exception {
        DaemonUpdateService.verifyManifestFreshnessAndAntiRollback(OM.readTree(json), null, state, embedded);
    }

    private static DaemonUpdateService.VersionState floor(String version, String builtAt) {
        return new DaemonUpdateService.VersionState(version, builtAt);
    }

    private static String manifest(String version, String builtAt, String channel) {
        StringBuilder body = new StringBuilder("{");
        if (version != null) {
            body.append("\"version\":\"").append(version).append("\"");
        }
        if (builtAt != null) {
            if (body.length() > 1) {
                body.append(',');
            }
            body.append("\"builtAt\":\"").append(builtAt).append("\"");
        }
        if (channel != null) {
            if (body.length() > 1) {
                body.append(',');
            }
            body.append("\"channel\":\"").append(channel).append("\"");
        }
        return body.append('}').toString();
    }
}
