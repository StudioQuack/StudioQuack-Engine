package com.studioquack.sqs.secrets.os;

/**
 * Thrown when an {@link OsSecretManager} backend is configured and expected to hold secrets, but a
 * transient or environmental error prevents reading from it (for example a locked keychain, a
 * timed-out helper CLI, or an unreadable encrypted store file). Callers must fail closed rather
 * than treating the error as "secret absent" and generating or caching a replacement key.
 */
public class SecretStoreUnavailableException extends OsSecretException {

    public SecretStoreUnavailableException(String message) {
        super(message);
    }

    public SecretStoreUnavailableException(String message, Throwable cause) {
        super(message, cause);
    }
}
