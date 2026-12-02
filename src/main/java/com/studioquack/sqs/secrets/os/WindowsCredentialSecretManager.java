package com.studioquack.sqs.secrets.os;

import com.studioquack.sqs.sandbox.runtime.CliRunner;
import com.studioquack.sqs.secrets.OwnerOnlyFiles;
import lombok.extern.slf4j.Slf4j;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

/**
 * Windows {@link OsSecretManager} backed by DPAPI ({@code LocalMachine} scope combined with an
 * owner-ACL 32-byte entropy key) driven through PowerShell so unattended S4U scheduled tasks can
 * unseal secrets across host reboots without an interactive password logon.
 *
 * <p>Secret plaintext is streamed to PowerShell on stdin (Base64) and returned on stdout (Base64),
 * while target/staging/entropy paths are passed exclusively via child environment variables
 * ({@code SQ_DPAPI_TMP}, {@code SQ_DPAPI_DEST}, {@code SQ_DPAPI_ENTROPY}) so neither secrets nor
 * paths are interpolated into PowerShell source code or exposed on the command line.
 */
@Slf4j
public class WindowsCredentialSecretManager extends CliBackedSecretManager {

    private static final int ERR_NOT_FOUND = 44;
    private static final int STREAM_CAP_BYTES = 256 * 1024;
    private static final int ENTROPY_BYTES = 32;
    private static final String ENTROPY_FILE = ".entropy.key";
    static final byte[] V2_MAGIC = "SQDP2".getBytes(StandardCharsets.US_ASCII);
    private static final SecureRandom RANDOM = new SecureRandom();

    static final String GET_SCRIPT =
            "$ErrorActionPreference = 'Stop';"
            + " if (-not (Test-Path -LiteralPath $env:SQ_DPAPI_DEST)) { exit 44 };"
            + " Add-Type -AssemblyName System.Security;"
            + " $p = [IO.File]::ReadAllBytes($env:SQ_DPAPI_DEST);"
            + " if ($p.Length -gt 5 -and $p[0] -eq 83 -and $p[1] -eq 81 -and $p[2] -eq 68 -and $p[3] -eq 80 -and $p[4] -eq 50) {"
            + " $e = [IO.File]::ReadAllBytes($env:SQ_DPAPI_ENTROPY);"
            + " $c = New-Object byte[] ($p.Length - 5);"
            + " [Array]::Copy($p, 5, $c, 0, $c.Length);"
            + " $b = [Security.Cryptography.ProtectedData]::Unprotect($c, $e, 'LocalMachine')"
            + " } else {"
            + " $b = [Security.Cryptography.ProtectedData]::Unprotect($p, $null, 'CurrentUser')"
            + " };"
            + " [Console]::Out.Write([Convert]::ToBase64String($b))";

    static final String PUT_SCRIPT =
            "$ErrorActionPreference = 'Stop';"
            + " Add-Type -AssemblyName System.Security;"
            + " $in = [Console]::In.ReadToEnd().Trim();"
            + " $b = [Convert]::FromBase64String($in);"
            + " $e = [IO.File]::ReadAllBytes($env:SQ_DPAPI_ENTROPY);"
            + " $c = [Security.Cryptography.ProtectedData]::Protect($b, $e, 'LocalMachine');"
            + " $hdr = [Text.Encoding]::ASCII.GetBytes('SQDP2');"
            + " $p = New-Object byte[] ($hdr.Length + $c.Length);"
            + " [Array]::Copy($hdr, 0, $p, 0, $hdr.Length);"
            + " [Array]::Copy($c, 0, $p, $hdr.Length, $c.Length);"
            + " [IO.File]::WriteAllBytes($env:SQ_DPAPI_TMP, $p);"
            + " if ([IO.File].GetMethod('Move', [Type[]]@([string],[string],[bool])) -ne $null) {"
            + " [IO.File]::Move($env:SQ_DPAPI_TMP, $env:SQ_DPAPI_DEST, $true)"
            + " } else {"
            + " Move-Item -LiteralPath $env:SQ_DPAPI_TMP -Destination $env:SQ_DPAPI_DEST -Force"
            + " }";

    static final String DELETE_SCRIPT =
            "$ErrorActionPreference = 'Stop';"
            + " if (Test-Path -LiteralPath $env:SQ_DPAPI_DEST) {"
            + " Remove-Item -LiteralPath $env:SQ_DPAPI_DEST -Force; 'deleted'"
            + " } else { 'absent' }";

    private final String powershellPath;
    private final Path storeDir;

    public WindowsCredentialSecretManager(Path dataDir) {
        String ps = CliRunner.lookPath("powershell");
        this.powershellPath = ps != null ? ps : CliRunner.lookPath("pwsh");
        this.storeDir = dataDir.resolve("dpapi");
    }

    @Override
    public boolean available() {
        return osIs("win") && powershellPath != null;
    }

    @Override
    public String name() {
        return "windows-dpapi";
    }

    /** Filesystem-safe, collision-resistant file for a {@code (service, account)} pair. */
    Path blobFile(String service, String account) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] h = md.digest((service + "\u0000" + account).getBytes(StandardCharsets.UTF_8));
            return storeDir.resolve(HexFormat.of().formatHex(h) + ".bin");
        } catch (Exception e) {
            throw new OsSecretException("windows dpapi: cannot derive blob file name", e);
        }
    }

    @Override
    public Optional<String> get(String service, String account) {
        Path dest = blobFile(service, account);
        if (Files.notExists(dest, LinkOption.NOFOLLOW_LINKS)) {
            return Optional.empty();
        }
        if (Files.isSymbolicLink(dest)) {
            throw new SecretStoreUnavailableException("windows dpapi: refusing symbolic link blob " + dest);
        }
        boolean legacyCurrentUser = !hasV2Magic(dest);
        Map<String, String> env = legacyCurrentUser
                ? Map.of("SQ_DPAPI_DEST", dest.toString())
                : Map.of("SQ_DPAPI_DEST", dest.toString(), "SQ_DPAPI_ENTROPY", ensureEntropyFile().toString());
        CliRunner.Result r = runPowerShell(GET_SCRIPT, null, env);
        if (r.ok()) {
            if (r.stdout() == null || r.stdout().isBlank()) {
                return Optional.empty();
            }
            String secret;
            try {
                secret = dec(r.stdout());
            } catch (IllegalArgumentException e) {
                log.warn("windows dpapi: blob for service={} account={} not valid Base64 — treating as absent",
                        service, account);
                return Optional.empty();
            }
            if (legacyCurrentUser) {
                try {
                    put(service, account, secret);
                } catch (Exception ex) {
                    log.debug("windows dpapi: deferred v2 migration for service={} account={} ({})",
                            service, account, ex.toString());
                }
            }
            return Optional.of(secret);
        }
        if (!r.timedOut() && r.exitCode() == ERR_NOT_FOUND) {
            return Optional.empty();
        }
        throw new SecretStoreUnavailableException("windows dpapi unprotect failed service=" + service
                + " account=" + account + " exit=" + r.exitCode() + " timedOut=" + r.timedOut()
                + " err=" + r.stderr());
    }

    @Override
    public void put(String service, String account, String secret) {
        Path dest = blobFile(service, account);
        Path tmp = null;
        try {
            OwnerOnlyFiles.ensureOwnerOnlyDir(storeDir);
            if (Files.exists(dest, LinkOption.NOFOLLOW_LINKS) && Files.isSymbolicLink(dest)) {
                throw new OsSecretException("windows dpapi: refusing symbolic link target " + dest);
            }
            Path entropy = ensureEntropyFile();
            tmp = OwnerOnlyFiles.createOwnerOnlyTempFile(
                    storeDir, dest.getFileName().toString() + ".", ".tmp", false);
            CliRunner.Result r = runPowerShell(
                    PUT_SCRIPT,
                    enc(secret),
                    Map.of(
                            "SQ_DPAPI_TMP", tmp.toString(),
                            "SQ_DPAPI_DEST", dest.toString(),
                            "SQ_DPAPI_ENTROPY", entropy.toString()));
            if (!r.ok()) {
                throw new OsSecretException("windows dpapi protect failed service=" + service
                        + " account=" + account + " exit=" + r.exitCode() + " err=" + r.stderr());
            }
            OwnerOnlyFiles.restrictFileToOwner(dest);
        } catch (OsSecretException e) {
            throw e;
        } catch (IOException e) {
            throw new OsSecretException("windows dpapi: failed preparing restricted blob path for service="
                    + service + " account=" + account, e);
        } finally {
            if (tmp != null) {
                try {
                    Files.deleteIfExists(tmp);
                } catch (IOException ignored) {
                }
            }
        }
    }

    static boolean hasV2Magic(Path blob) {
        try {
            if (!Files.isRegularFile(blob, LinkOption.NOFOLLOW_LINKS)) {
                return false;
            }
            byte[] head = Files.readAllBytes(blob);
            if (head.length <= V2_MAGIC.length) {
                return false;
            }
            for (int i = 0; i < V2_MAGIC.length; i++) {
                if (head[i] != V2_MAGIC[i]) {
                    return false;
                }
            }
            return true;
        } catch (IOException e) {
            return false;
        }
    }

    synchronized Path ensureEntropyFile() {
        Path entropy = storeDir.resolve(ENTROPY_FILE);
        try {
            OwnerOnlyFiles.ensureOwnerOnlyDir(storeDir);
            if (Files.exists(entropy, LinkOption.NOFOLLOW_LINKS)) {
                if (Files.isSymbolicLink(entropy) || !Files.isRegularFile(entropy, LinkOption.NOFOLLOW_LINKS)) {
                    throw new SecretStoreUnavailableException(
                            "windows dpapi: entropy path is not a regular file: " + entropy);
                }
                byte[] existing = Files.readAllBytes(entropy);
                if (existing.length != ENTROPY_BYTES) {
                    throw new SecretStoreUnavailableException(
                            "windows dpapi: entropy file has unexpected length (" + existing.length + ")");
                }
                OwnerOnlyFiles.restrictFileToOwner(entropy);
                return entropy;
            }
            byte[] generated = new byte[ENTROPY_BYTES];
            RANDOM.nextBytes(generated);
            OwnerOnlyFiles.writeAtomic(entropy, generated);
            return entropy;
        } catch (SecretStoreUnavailableException e) {
            throw e;
        } catch (IOException e) {
            throw new SecretStoreUnavailableException(
                    "windows dpapi: failed to load or persist entropy file at " + entropy, e);
        }
    }

    @Override
    public boolean delete(String service, String account) {
        Path dest = blobFile(service, account);
        if (Files.notExists(dest, LinkOption.NOFOLLOW_LINKS)) {
            return false;
        }
        CliRunner.Result r = runPowerShell(DELETE_SCRIPT, null, Map.of("SQ_DPAPI_DEST", dest.toString()));
        return r.ok() && r.stdout() != null && r.stdout().contains("deleted");
    }

    private CliRunner.Result runPowerShell(String script, String stdin, Map<String, String> extraEnv) {
        long start = System.nanoTime();
        ProcessBuilder pb = new ProcessBuilder(
                powershellPath, "-NoProfile", "-NonInteractive", "-Command", script);
        if (extraEnv != null && !extraEnv.isEmpty()) {
            pb.environment().putAll(extraEnv);
        }
        Process proc;
        try {
            proc = pb.start();
        } catch (IOException e) {
            long ms = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            return new CliRunner.Result(-1, "", "spawn failed: " + e.getMessage(), false, ms);
        }

        ByteArrayOutputStream outBuf = new ByteArrayOutputStream();
        ByteArrayOutputStream errBuf = new ByteArrayOutputStream();
        Thread outReader = drainAsync(proc.getInputStream(), outBuf);
        Thread errReader = drainAsync(proc.getErrorStream(), errBuf);

        try (var os = proc.getOutputStream()) {
            if (stdin != null) {
                os.write(stdin.getBytes(StandardCharsets.UTF_8));
                os.flush();
            }
        } catch (IOException ignored) {
        }

        boolean finished;
        try {
            finished = proc.waitFor(CLI_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            proc.destroyForcibly();
            long ms = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            return new CliRunner.Result(-1, awaitBuf(outReader, outBuf), awaitBuf(errReader, errBuf), false, ms);
        }

        boolean timedOut = false;
        int exit;
        if (!finished) {
            timedOut = true;
            proc.destroyForcibly();
            exit = -1;
        } else {
            exit = proc.exitValue();
        }
        String out = awaitBuf(outReader, outBuf);
        String err = awaitBuf(errReader, errBuf);
        long ms = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        return new CliRunner.Result(exit, out, err, timedOut, ms);
    }

    private static Thread drainAsync(InputStream in, ByteArrayOutputStream sink) {
        return Thread.ofVirtual().name("win-dpapi-drain").start(() -> {
            byte[] chunk = new byte[8192];
            int n;
            try (in) {
                while ((n = in.read(chunk)) != -1) {
                    synchronized (sink) {
                        if (sink.size() < STREAM_CAP_BYTES) {
                            sink.write(chunk, 0, Math.min(n, STREAM_CAP_BYTES - sink.size()));
                        }
                    }
                }
            } catch (IOException ignored) {
            }
        });
    }

    private static String awaitBuf(Thread reader, ByteArrayOutputStream sink) {
        try {
            reader.join(2_000L);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        synchronized (sink) {
            return sink.toString(StandardCharsets.UTF_8);
        }
    }
}
