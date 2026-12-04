package com.studioquack.sqs.security.hw;

/**
 * Hardware trust the engine can prove on this host.
 */
public enum HwTrustLevel {
    TPM2_AZURE_ATTESTED,
    TPM2_ATTESTED,
    SECURE_ENCLAVE,
    HW_FINGERPRINT_BOUND,
    UNVERIFIED_DEV
}
