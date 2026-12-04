package com.studioquack.sqs.security.hw;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Locale;
import java.util.function.BooleanSupplier;

/**
 * Selects a TPM trust level when {@code /dev/tpmrm0} is present.
 * The quote digest is computed locally and does not include platform serials.
 */
public final class LinuxTpmAttestationProvider implements HardwareAttestationProvider {

    private final BooleanSupplier devicePresent;
    private final BooleanSupplier azureGuest;

    public LinuxTpmAttestationProvider() {
        this(() -> Files.exists(Path.of("/dev/tpmrm0")), LinuxTpmAttestationProvider::detectAzureGuest);
    }

    public LinuxTpmAttestationProvider(BooleanSupplier devicePresent, BooleanSupplier azureGuest) {
        this.devicePresent = devicePresent == null ? () -> false : devicePresent;
        this.azureGuest = azureGuest == null ? () -> false : azureGuest;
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
        if (!available() || context == null || context.osKeystoreSecret() == null) {
            return null;
        }
        String ak = HwBinding.akSha384(context.osKeystoreSecret());
        byte[] quote = HwBinding.quote(context.serverNonce(), context.envId(),
                context.kemIkm(), context.daemonJarSha512());
        byte[] proof = HwBinding.proof(context.kemIkm(), quote, context.serverNonce());
        return new HwEvidence(trustLevel(), ak, quote, proof);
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
