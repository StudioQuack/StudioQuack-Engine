package com.studioquack.sqs.security.hw;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Locale;

/**
 * Reports a TPM trust level only after {@code tpm2_quote} returns a signature.
 * A missing device or a failed quote yields no evidence.
 */
public final class LinuxTpmAttestationProvider implements HardwareAttestationProvider {

    private final java.util.function.BooleanSupplier devicePresent;
    private final java.util.function.BooleanSupplier azureGuest;
    private final QuoteSource quotes;

    public LinuxTpmAttestationProvider() {
        this(() -> Files.exists(Path.of("/dev/tpmrm0")),
                LinuxTpmAttestationProvider::detectAzureGuest,
                OsTpmQuote::attempt);
    }

    public LinuxTpmAttestationProvider(java.util.function.BooleanSupplier devicePresent,
                                       java.util.function.BooleanSupplier azureGuest) {
        this(devicePresent, azureGuest, OsTpmQuote::attempt);
    }

    public LinuxTpmAttestationProvider(java.util.function.BooleanSupplier devicePresent,
                                       java.util.function.BooleanSupplier azureGuest,
                                       QuoteSource quotes) {
        this.devicePresent = devicePresent == null ? () -> false : devicePresent;
        this.azureGuest = azureGuest == null ? () -> false : azureGuest;
        this.quotes = quotes == null ? message -> null : quotes;
    }

    @Override
    public HwTrustLevel trustLevel() {
        return azureGuest.getAsBoolean() ? HwTrustLevel.TPM2_AZURE_ATTESTED : HwTrustLevel.TPM2_ATTESTED;
    }

    @Override
    public boolean available() {
        return devicePresent.getAsBoolean();
    }

    @Override
    public HwEvidence answerChallenge(HwChallengeContext context) {
        if (!available() || context == null) {
            return null;
        }
        byte[] message = HwBinding.quote(context.serverNonce(), context.envId(),
                context.kemIkm(), context.daemonJarSha512());
        byte[] signature = quotes.sign(message);
        if (signature == null || signature.length == 0) {
            return null;
        }
        return new HwEvidence(trustLevel(), HwBinding.hex(HwBinding.sha384(signature)));
    }

    /**
     * Reads the vendor string only to choose the trust level. The string is not retained.
     */
    static boolean detectAzureGuest() {
        try {
            String vendor = Files.readString(Path.of("/sys/class/dmi/id/sys_vendor"));
            return vendor != null && vendor.toLowerCase(Locale.ROOT).contains("microsoft");
        } catch (Exception ex) {
            return false;
        }
    }
}
