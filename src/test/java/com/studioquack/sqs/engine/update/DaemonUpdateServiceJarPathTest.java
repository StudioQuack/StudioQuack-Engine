package com.studioquack.sqs.engine.update;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The update writes the download beside the running boot jar, so the jar must resolve to a real
 * file path. 2026-11-04: the code source of a Spring Boot 3 fat jar reads {@code
 * jar:nested:/…/sqs.jar/!BOOT-INF/classes/!/}; resolved as-is it became a read-only nested-jar path
 * and every "Update daemon" aborted with UnsupportedOperationException.
 */
class DaemonUpdateServiceJarPathTest {

    @Test
    void nestedBootJarCodeSource_resolvesToTheJarFileOnDisk() {
        Path jar = DaemonUpdateService.jarPathFrom(
                "jar:nested:/opt/studioquack/sqs/sqs.jar/!BOOT-INF/classes/!/", "");

        assertEquals(Path.of("/opt/studioquack/sqs/sqs.jar"), jar);
        assertEquals("file", jar.getFileSystem().provider().getScheme());
    }

    @Test
    void escapedSpacesInTheInstallPath_areDecoded() {
        Path jar = DaemonUpdateService.jarPathFrom(
                "jar:nested:/Users/a%20b/StudioQuack/sqs.jar/!BOOT-INF/classes/!/", "");

        assertEquals(Path.of("/Users/a b/StudioQuack/sqs.jar"), jar);
    }

    @Test
    void plainFileJar_andClassPathFallback() {
        assertEquals(Path.of("/srv/sqs.jar"), DaemonUpdateService.jarPathFrom("file:/srv/sqs.jar", ""));
        assertEquals(Path.of("/srv/sqs.jar"),
                DaemonUpdateService.jarPathFrom("file:/work/target/classes/", "/srv/sqs.jar"));
    }

    @Test
    void notRunningFromAJar_isRefused() {
        assertThrows(IllegalStateException.class,
                () -> DaemonUpdateService.jarPathFrom("file:/work/target/classes/", "/work/target/classes"));
    }

    @Test
    void artifactPathValidation_acceptsCanonicalReleasePathsAndRejectsTraversal() {
        assertTrue(DaemonUpdateService.isValidArtifactPath("sqs", "sqs/linux/amd64/sqs-client-daemon-1.5.0.jar"));
        assertTrue(DaemonUpdateService.isValidArtifactPath("sqs", "sqs/macos/arm64/sqs-client-daemon-1.5.0.jar"));
        assertTrue(DaemonUpdateService.isValidArtifactPath("sqs", "sqs/darwin/arm64/sqs-client-daemon-1.5.0.jar"));
        assertTrue(DaemonUpdateService.isValidArtifactPath("sqs-pro", "sqs-pro/windows/amd64/sqs-pro-client-daemon-1.5.0.jar"));

        assertFalse(DaemonUpdateService.isValidArtifactPath("sqs", "sqs/linux/../sqs-client-daemon-1.5.0.jar"));
        assertFalse(DaemonUpdateService.isValidArtifactPath("sqs", "sqs-pro/linux/amd64/sqs-pro.jar"));
        assertFalse(DaemonUpdateService.isValidArtifactPath("sqs", "sqs/linux/amd64/sqs.jar?x=1"));
        assertFalse(DaemonUpdateService.isValidArtifactPath("sqs", "sqs\\windows\\amd64\\sqs.jar"));
    }

    @Test
    void antiRollback_honorsOptionalExpiresAtNeverRequiresItAndBlocksSemverDowngrades(@TempDir Path tmp)
            throws Exception {
        ObjectMapper om = new ObjectMapper();
        Path state = tmp.resolve("config/installed-version.state");

        // Manifest without expiresAt MUST succeed (live manifests do not carry expiresAt).
        var m1 = om.readTree("{\"version\":\"1.5.2\",\"builtAt\":\"2026-11-10T10:00:00Z\"}");
        DaemonUpdateService.verifyManifestFreshnessAndAntiRollback(m1, null, state);
        DaemonUpdateService.recordVersionState(state, m1, null);

        // Downgrade to 1.5.1 is rejected.
        var downgrade = om.readTree("{\"version\":\"1.5.1\"}");
        assertThrows(SecurityException.class,
                () -> DaemonUpdateService.verifyManifestFreshnessAndAntiRollback(downgrade, null, state));

        // Equal semver with older builtAt is rejected; newer builtAt succeeds.
        var olderRebuild = om.readTree("{\"version\":\"1.5.2\",\"builtAt\":\"2026-11-09T10:00:00Z\"}");
        assertThrows(SecurityException.class,
                () -> DaemonUpdateService.verifyManifestFreshnessAndAntiRollback(olderRebuild, null, state));
        var newerRebuild = om.readTree("{\"version\":\"1.5.2\",\"builtAt\":\"2026-11-11T10:00:00Z\"}");
        DaemonUpdateService.verifyManifestFreshnessAndAntiRollback(newerRebuild, null, state);

        // Expired manifest (when expiresAt IS present) is rejected.
        var expired = om.readTree("{\"version\":\"1.5.3\",\"expiresAt\":\""
                + Instant.now().minusSeconds(60) + "\"}");
        assertThrows(SecurityException.class,
                () -> DaemonUpdateService.verifyManifestFreshnessAndAntiRollback(expired, null, state));
    }

    @Test
    void boundedStreamingDownload_enforcesByteCap(@TempDir Path tmp) {
        byte[] payload = "0123456789ABCDEF".getBytes(StandardCharsets.US_ASCII);
        Path dest = tmp.resolve("jar.part");
        assertThrows(IOException.class, () -> DaemonUpdateService.streamBoundedWithSha256(
                new ByteArrayInputStream(payload), dest, 8L));
    }

    @Test
    void requireExpiresAt_rejectsAMissingStampAndAcceptsAFutureOne() throws Exception {
        ObjectMapper om = new ObjectMapper();
        var identity = new DaemonUpdateService.VersionState("1.5.2", "2026-11-10T10:00:00Z");
        var missing = om.readTree("{\"version\":\"1.5.2\",\"builtAt\":\"2026-11-10T10:00:00Z\"}");
        assertThrows(SecurityException.class, () -> DaemonUpdateService.verifyManifestFreshnessAndAntiRollback(
                missing, null, null, identity, Boolean.TRUE));
        String future = Instant.now().plusSeconds(3_600).toString();
        var stamped = om.readTree("{\"version\":\"1.5.2\",\"builtAt\":\"2026-11-10T10:00:00Z\",\"expiresAt\":\""
                + future + "\"}");
        DaemonUpdateService.verifyManifestFreshnessAndAntiRollback(stamped, null, null, identity, Boolean.TRUE);
    }
}
