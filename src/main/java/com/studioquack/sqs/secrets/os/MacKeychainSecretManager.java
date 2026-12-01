package com.studioquack.sqs.secrets.os;

import com.studioquack.sqs.sandbox.runtime.CliRunner;
import lombok.extern.slf4j.Slf4j;

import java.util.List;
import java.util.Optional;

/**
 * MacOS {@link OsSecretManager} backed by the login Keychain via {@code /usr/bin/security} generic
 * passwords — real Apple Keychain custody, driven through {@link CliRunner} exactly like the
 * container-runtime CLIs (no JNI/native dependency). get →
 * {@code security find-generic-password -a <acct> -s <svc> -w} (prints the value; exit 44 when
 * absent);.
 */
@Slf4j
public class MacKeychainSecretManager extends CliBackedSecretManager {

    private static final String SECURITY = "security";
    /** {@code find-generic-password}'s "item not found" exit status. */
    private static final int ERR_NOT_FOUND = 44;

    private final String securityPath;

    public MacKeychainSecretManager() {
        this(CliRunner.lookPath(SECURITY));
    }

    MacKeychainSecretManager(String securityPath) {
        this.securityPath = securityPath;
    }

    private String requireSecurityPath() {
        if (securityPath == null || securityPath.isBlank()) {
            throw new SecretStoreUnavailableException("macOS security CLI is not available on this host");
        }
        return securityPath;
    }

    @Override
    public boolean available() {
        // macOS host + the security CLI resolvable on PATH. A create/read probe is deferred to the
        // first real use (get-or-create) so construction stays cheap and side-effect free.
        return osIs("mac") && securityPath != null;
    }

    @Override
    public String name() {
        return "macos-keychain";
    }

    /** Maximum interactive command line length safely below {@code security -i}'s 4096-byte buffer. */
    private static final int MAX_INTERACTIVE_LINE_CHARS = 3900;
    /** Parser/usage error returned by {@code /usr/bin/security} when options are rejected. */
    private static final int ERR_USAGE = 2;

    @Override
    public Optional<String> get(String service, String account) {
        CliRunner.Result r = run(List.of(requireSecurityPath(), "find-generic-password",
                "-a", account, "-s", service, "-w"));
        if (r.ok()) {
            String out = r.stdout();
            if (out == null || out.isBlank()) {
                return Optional.empty();
            }
            try {
                return Optional.of(dec(out));
            } catch (IllegalArgumentException e) {
                log.warn("keychain: value at service={} account={} is not valid Base64 — treating as absent",
                        service, account);
                return Optional.empty();
            }
        }
        if (!r.timedOut() && r.exitCode() == ERR_NOT_FOUND) {
            return Optional.empty();
        }
        throw new SecretStoreUnavailableException("keychain find-generic-password failed service=" + service
                + " account=" + account + " exit=" + r.exitCode() + " timedOut=" + r.timedOut()
                + " err=" + r.stderr());
    }

    @Override
    public void put(String service, String account, String secret) {
        String encoded = enc(secret);
        String interactiveCmd = buildInteractiveAddCommand(service, account, encoded);
        String cli = requireSecurityPath();
        if (interactiveCmd != null && interactiveCmd.length() <= MAX_INTERACTIVE_LINE_CHARS) {
            CliRunner.Result r = run(List.of(cli, "-i"), interactiveCmd);
            if (r.ok()) {
                return;
            }
            if (r.exitCode() != ERR_USAGE) {
                throw new OsSecretException("keychain add-generic-password (-i) failed service=" + service
                        + " account=" + account + " exit=" + r.exitCode() + " err=" + r.stderr());
            }
            log.warn("keychain: interactive security -i rejected command syntax (exit=2) for service={} account={}; "
                    + "falling back to direct invocation", service, account);
        }
        CliRunner.Result fallback = run(List.of(cli, "add-generic-password",
                "-a", account, "-s", service, "-U", "-w", encoded));
        if (!fallback.ok()) {
            throw new OsSecretException("keychain add-generic-password failed service=" + service
                    + " account=" + account + " exit=" + fallback.exitCode() + " err=" + fallback.stderr());
        }
    }

    /**
     * Builds the single-line command fed to {@code security -i} on stdin so {@code encoded} (Base64)
     * never appears in process {@code argv} ({@code ps}). Returns {@code null} if {@code service} or
     * {@code account} contains raw newline/NUL characters that {@code security -i} cannot parse on one line.
     */
    static String buildInteractiveAddCommand(String service, String account, String base64Secret) {
        if (service == null || account == null || base64Secret == null) {
            return null;
        }
        if (containsLineBreakOrNul(service) || containsLineBreakOrNul(account) || containsLineBreakOrNul(base64Secret)) {
            return null;
        }
        return "add-generic-password -a \"" + escapeInteractiveToken(account)
                + "\" -s \"" + escapeInteractiveToken(service)
                + "\" -U -w \"" + escapeInteractiveToken(base64Secret) + "\"\n";
    }

    private static boolean containsLineBreakOrNul(String s) {
        return s.indexOf('\n') >= 0 || s.indexOf('\r') >= 0 || s.indexOf('\0') >= 0;
    }

    private static String escapeInteractiveToken(String s) {
        return s.replace("\\", "\\\\").replace("\"", "\\\"");
    }

    @Override
    public boolean delete(String service, String account) {
        CliRunner.Result r = run(List.of(requireSecurityPath(), "delete-generic-password",
                "-a", account, "-s", service));
        return r.ok();
    }
}
