package com.studioquack.sqs.engine.update;

import java.io.InputStream;
import java.util.Properties;

/** A blank or unresolved stamp is absent, so a local build does not invent a floor. */
final class ReleaseIdentity {

    private ReleaseIdentity() {
    }

    static DaemonUpdateService.VersionState load() {
        try (InputStream in = ReleaseIdentity.class.getResourceAsStream("/release-identity.properties")) {
            if (in == null) {
                return null;
            }
            Properties properties = new Properties();
            properties.load(in);
            return from(properties);
        } catch (Exception ex) {
            return null;
        }
    }

    static DaemonUpdateService.VersionState from(Properties properties) {
        if (properties == null) {
            return null;
        }
        String version = present(properties.getProperty("version"));
        if (version == null) {
            return null;
        }
        return new DaemonUpdateService.VersionState(version, present(properties.getProperty("builtAt")));
    }

    private static String present(String value) {
        if (value == null) {
            return null;
        }
        String trimmed = value.trim();
        if (trimmed.isEmpty() || trimmed.startsWith("${") || trimmed.startsWith("@") || trimmed.endsWith("@")) {
            return null;
        }
        return trimmed;
    }
}
