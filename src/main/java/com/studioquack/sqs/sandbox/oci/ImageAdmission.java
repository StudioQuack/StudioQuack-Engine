package com.studioquack.sqs.sandbox.oci;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.studioquack.sqs.config.HostAllowlists;
import com.studioquack.sqs.sandbox.runtime.CliRunner;
import com.studioquack.sqs.sandbox.stateful.OciCli;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;

/**
 * Image-ref gate for a run, a pull, and a Containerfile {@code FROM}. Local transports are refused.
 * An empty registry allow-list permits every registry. An engine-local name is never pulled.
 */
public final class ImageAdmission {

    /** Cap for {@code image exists} and an image-id lookup. A pull uses the caller's own budget. */
    public static final Duration INSPECT_TIMEOUT = Duration.ofSeconds(60);

    private static final Logger log = LoggerFactory.getLogger(ImageAdmission.class);
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final ConcurrentHashMap<String, Boolean> CHECKED_ONBUILD = new ConcurrentHashMap<>();
    private static final int ERROR_LINE_LIMIT = 180;

    private ImageAdmission() {
    }

    /** A {@code FROM} image and the {@code --platform} value the build asks for, when it has one. */
    public record ImageRef(String name, String platform) {
    }

    /** One runtime invocation. {@code timedOut} is set when the budget expired. */
    public record CallResult(int exitCode, boolean timedOut, String stdout, String stderr) {
        public CallResult(int exitCode, boolean timedOut, String stdout) {
            this(exitCode, timedOut, stdout, "");
        }
    }

    /** Runs one runtime argv under {@code timeout}. */
    @FunctionalInterface
    public interface RuntimeCall {
        CallResult call(List<String> argv, Duration timeout);
    }

    /** {@code true} for the empty base image {@code scratch}. */
    public static boolean scratch(String image) {
        return image != null && "scratch".equalsIgnoreCase(image.trim());
    }

    /**
     * {@code true} for a name this engine tags itself ({@code sq-local/…} or {@code localhost/…}
     * with no registry port). A {@code localhost:5000/…} registry reference is not engine-local.
     */
    public static boolean engineLocalName(String image) {
        String body = stripDocker(image == null ? "" : image);
        String lower = body.toLowerCase(Locale.ROOT);
        return lower.startsWith("sq-local/") || lower.startsWith("localhost/");
    }

    /**
     * Refuses a blank ref, a flag-shaped ref, and a local transport ({@code oci-archive:},
     * {@code containers-storage:}, and the rest of that set). Does not consult the allow-list.
     * A {@code docker://} prefix is the same reference without the prefix.
     */
    public static String admit(String image) {
        String safe = HardeningArgs.requireSafeImageRef(image);
        if (scratch(safe)) {
            return safe;
        }
        return stripDocker(HardeningArgs.requireValidOciRegistryRef(safe));
    }

    /** {@code true} when a missing registry image may be pulled. Engine-local names are not pulls. */
    public static boolean pullPermitted(String image) {
        String admitted = admit(image);
        if (scratch(admitted) || engineLocalName(admitted)) {
            return false;
        }
        return HostAllowlists.permitsRegistry(HardeningArgs.registryHost(admitted));
    }

    /**
     * {@code true} when an image-config document carries a non-empty {@code config.OnBuild} array.
     * A bare JSON array is that array. Blank, {@code null}, and {@code []} are empty.
     */
    public static boolean hasOnBuild(String json) {
        if (json == null) {
            return false;
        }
        String trimmed = json.trim();
        if (trimmed.isEmpty() || "null".equals(trimmed) || "[]".equals(trimmed)) {
            return false;
        }
        JsonNode root;
        try {
            root = JSON.readTree(trimmed);
        } catch (IOException e) {
            throw new IllegalStateException("base image ONBUILD config could not be read");
        }
        if (root == null || root.isNull()) {
            return false;
        }
        JsonNode onBuild = root.isArray() ? root : root.path("config").path("OnBuild");
        if (onBuild.isMissingNode() || onBuild.isNull()) {
            return false;
        }
        if (!onBuild.isArray()) {
            throw new IllegalStateException("base image ONBUILD config could not be read");
        }
        return !onBuild.isEmpty();
    }

    /** {@code true} when {@code stderr} is the runtime reporting that the image is not local. */
    public static boolean reportsImageMissing(String stderr) {
        if (stderr == null || stderr.isBlank()) {
            return false;
        }
        String lower = stderr.toLowerCase(Locale.ROOT);
        return lower.contains("image not known")
                || lower.contains("no such image")
                || lower.contains("no image found");
    }

    /** Ensures {@code image} is in the local store. Does not pull an image the allow-list refuses. */
    public static void ensureLocal(OciCli cli, String image, Duration pullBudget) {
        ensureLocal(cli, image, pullBudget, null);
    }

    /**
     * Ensures {@code image} is local. {@code pullLog} receives pull progress when a pull runs.
     * A missing image is pulled under {@code pullBudget}.
     */
    public static void ensureLocal(OciCli cli, String image, Duration pullBudget, Consumer<String> pullLog) {
        ensureLocal(cli, image, null, pullBudget, pullLog, false);
    }

    /**
     * Ensures {@code image} is local for {@code platform} when the build names one.
     * An engine recipe may pull a base the allow-list omits.
     */
    public static void ensureLocal(OciCli cli, String image, String platform, Duration pullBudget,
                                    Consumer<String> pullLog, boolean engineRecipe) {
        if (cli == null || cli.cliPath() == null || cli.cliPath().isBlank()) {
            throw new IllegalStateException("OCI runtime unavailable");
        }
        ensure(image, platform, pullBudget, ociCall(cli, pullLog), cli.cliPath(), pullLog, engineRecipe);
    }

    /**
     * Pulls {@code image} after the runtime has already reported it missing. Does not probe
     * {@code image exists} again.
     */
    public static void pullMissing(OciCli cli, String image, Duration pullBudget, Consumer<String> pullLog) {
        if (cli == null || cli.cliPath() == null || cli.cliPath().isBlank()) {
            throw new IllegalStateException("OCI runtime unavailable");
        }
        pullAdmitted(admit(image), null, pullBudget, ociCall(cli, pullLog), cli.cliPath(), pullLog, false);
    }

    /** Same as {@link #pullMissing(OciCli, String, Duration, Consumer)} through {@link CliRunner}. */
    public static void pullMissingProcess(String cliPath, String image, Duration pullBudget) {
        if (cliPath == null || cliPath.isBlank()) {
            throw new IllegalStateException("OCI runtime unavailable");
        }
        pullAdmitted(admit(image), null, pullBudget, (argv, timeout) -> {
            CliRunner.Result result = CliRunner.run(argv, timeout);
            return new CallResult(result.exitCode(), result.timedOut(), result.stdout(), result.stderr());
        }, cliPath, null, false);
    }

    /** Refuses a base image whose stored config carries an ONBUILD trigger. */
    public static void refuseOnBuild(OciCli cli, String image, Duration pullBudget) {
        long deadline = System.nanoTime() + (pullBudget == null ? INSPECT_TIMEOUT : pullBudget).toNanos();
        refuseOnBuild(cli, new ImageRef(image, null), deadline, null, false);
    }

    /** Reads the stored config. A missing base is pulled with the time still left before {@code deadlineNanos}. */
    public static void refuseOnBuild(OciCli cli, ImageRef base, long deadlineNanos, Consumer<String> pullLog,
                                      boolean engineRecipe) {
        if (cli == null || cli.cliPath() == null || cli.cliPath().isBlank()) {
            throw new IllegalStateException("OCI runtime unavailable");
        }
        refuseOnBuild(ociCall(cli, pullLog), cli.cliPath(), base, deadlineNanos, INSPECT_TIMEOUT, pullLog,
                engineRecipe);
    }

    /**
     * Reads the stored config. The pull uses the time still left before {@code deadlineNanos}.
     * The id lookup uses {@code inspectTimeout}.
     */
    public static void refuseOnBuild(RuntimeCall call, String cliPath, ImageRef base, long deadlineNanos,
                                      Duration inspectTimeout, Consumer<String> pullLog, boolean engineRecipe) {
        if (base == null || base.name() == null) {
            return;
        }
        String admitted = admit(base.name());
        if (scratch(admitted)) {
            return;
        }
        Duration pullBudget = remaining(deadlineNanos);
        ensure(admitted, base.platform(), pullBudget, call, cliPath, pullLog, engineRecipe);
        String id = imageId(call, cliPath, admitted, cap(inspectTimeout, remaining(deadlineNanos)));
        if (id == null) {
            throw new IllegalStateException(
                    "base image " + admitted + " could not be inspected for ONBUILD instructions");
        }
        Boolean known = CHECKED_ONBUILD.get(id);
        if (known == null) {
            known = storedConfigCarriesOnBuild(call, cliPath, admitted, id,
                    cap(inspectTimeout, remaining(deadlineNanos)));
            CHECKED_ONBUILD.put(id, known);
        }
        if (known) {
            throw new IllegalStateException(
                    "base image " + admitted
                            + " carries ONBUILD instructions, which this engine refuses. "
                            + "Use a base image with no ONBUILD triggers.");
        }
    }

    static Duration remaining(long deadlineNanos) {
        long left = deadlineNanos - System.nanoTime();
        if (left <= 0) {
            return Duration.ZERO;
        }
        return Duration.ofNanos(left);
    }

    /** Drops a recorded image id so a later check reads the config again. */
    static void clearCheckedImagesForTests() {
        CHECKED_ONBUILD.clear();
    }

    /** {@code true} when the local image's OS and architecture are the platform the build named. */
    static boolean platformMatches(String requested, String actual) {
        if (requested == null || actual == null) {
            return false;
        }
        String[] want = requested.trim().split("/");
        String[] have = actual.trim().split("/");
        if (want.length >= 2 && have.length >= 2) {
            return want[0].equalsIgnoreCase(have[0]) && want[1].equalsIgnoreCase(have[1]);
        }
        if (want.length == 1 && have.length >= 2) {
            return want[0].equalsIgnoreCase(have[1]);
        }
        return false;
    }

    /** Config blob for {@code imageId} under a runtime graph root, or null when the id is not 64 hex. */
    static Path configBlob(Path graphRoot, String imageId) {
        if (graphRoot == null || imageId == null) {
            return null;
        }
        String id = imageId.startsWith("sha256:") ? imageId.substring("sha256:".length()) : imageId;
        id = id.trim().toLowerCase(Locale.ROOT);
        if (!id.matches("[0-9a-f]{64}")) {
            return null;
        }
        String fileName = "=" + Base64.getEncoder().encodeToString(
                ("sha256:" + id).getBytes(StandardCharsets.US_ASCII));
        if (!Files.isDirectory(graphRoot)) {
            return null;
        }
        try (DirectoryStream<Path> children = Files.newDirectoryStream(graphRoot)) {
            for (Path child : children) {
                if (!child.getFileName().toString().endsWith("-images") || !Files.isDirectory(child)) {
                    continue;
                }
                Path blob = child.resolve(id).resolve(fileName);
                if (Files.isRegularFile(blob)) {
                    return blob;
                }
            }
        } catch (IOException e) {
            return null;
        }
        return null;
    }

    private static void ensure(String image, String platform, Duration pullBudget, RuntimeCall call, String cliPath,
                                Consumer<String> pullLog, boolean engineRecipe) {
        String admitted = scratch(image) ? image : admit(image);
        if (scratch(admitted)) {
            return;
        }
        Duration probe = cap(INSPECT_TIMEOUT, pullBudget);
        CallResult exists = call.call(List.of(cliPath, "image", "exists", "--", admitted), probe);
        if (exists != null && exists.timedOut()) {
            throw new IllegalStateException(
                    "image " + admitted + " could not be checked for presence in time, so it was not pulled");
        }
        if (exists == null || exists.exitCode() < 0) {
            return;
        }
        if (exists.exitCode() == 0 && platformMatchesLocal(call, cliPath, admitted, platform, probe)) {
            return;
        }
        pullAdmitted(admitted, platform, pullBudget, call, cliPath, pullLog, engineRecipe);
    }

    private static boolean platformMatchesLocal(RuntimeCall call, String cliPath, String admitted, String platform,
                                                 Duration probe) {
        if (platform == null || platform.isBlank()) {
            return true;
        }
        CallResult arch = call.call(List.of(
                cliPath, "image", "inspect", "--format", "{{.Os}}/{{.Architecture}}", "--", admitted), probe);
        if (arch == null || arch.timedOut() || arch.exitCode() != 0 || arch.stdout() == null) {
            return false;
        }
        return platformMatches(platform, arch.stdout());
    }

    private static void pullAdmitted(String admitted, String platform, Duration pullBudget, RuntimeCall call,
                                      String cliPath, Consumer<String> pullLog, boolean engineRecipe) {
        if (engineLocalName(admitted)) {
            throw new IllegalArgumentException("image " + admitted + " is not present locally");
        }
        if (!pullPermitted(admitted)) {
            // An engine recipe pulls its own base when the allow-list omits that registry.
            if (!engineRecipe) {
                throw new IllegalArgumentException(
                        "refused image '" + admitted + "': registry "
                                + HardeningArgs.registryHost(admitted) + " is not allowed");
            }
            log.warn("pulling registry {} for an engine image; sqs.sandbox.allowed-registries does not list it",
                    HardeningArgs.registryHost(admitted));
        }
        if (pullBudget == null || pullBudget.isZero() || pullBudget.isNegative() || pullBudget.toMillis() < 1) {
            throw new IllegalStateException("image " + admitted + " could not be pulled in time");
        }
        if (pullLog != null) {
            pullLog.accept("pulling " + admitted);
        }
        List<String> argv = new ArrayList<>();
        argv.add(cliPath);
        argv.add("pull");
        if (platform != null && !platform.isBlank()) {
            argv.add("--platform");
            argv.add(platform);
        }
        argv.add("--");
        argv.add(admitted);
        CallResult pull = call.call(List.copyOf(argv), pullBudget);
        if (pull != null && pull.exitCode() == 0 && !pull.timedOut()) {
            return;
        }
        if (pull != null && pull.timedOut()) {
            throw new IllegalStateException("image " + admitted + " could not be pulled in time");
        }
        String line = boundedErrorLine(pull == null ? "" : firstNonBlank(pull.stderr(), pull.stdout()));
        if (line.isEmpty()) {
            throw new IllegalStateException("image " + admitted + " could not be pulled");
        }
        throw new IllegalStateException("image " + admitted + " could not be pulled: " + line);
    }

    private static String imageId(RuntimeCall call, String cliPath, String admitted, Duration timeout) {
        if (timeout == null || timeout.toMillis() < 1) {
            return null;
        }
        CallResult id = call.call(List.of(
                cliPath, "image", "inspect", "--format", "{{.Id}}", "--", admitted), timeout);
        if (id == null || id.timedOut() || id.exitCode() != 0 || id.stdout() == null) {
            return null;
        }
        String text = id.stdout().trim();
        if (text.startsWith("sha256:")) {
            text = text.substring("sha256:".length());
        }
        text = text.toLowerCase(Locale.ROOT);
        return text.matches("[0-9a-f]{64}") ? text : null;
    }

    private static boolean storedConfigCarriesOnBuild(RuntimeCall call, String cliPath, String admitted,
                                                       String id, Duration timeout) {
        if (timeout == null || timeout.toMillis() < 1) {
            throw new IllegalStateException(
                    "base image " + admitted + " could not be inspected for ONBUILD instructions");
        }
        CallResult info = call.call(List.of(cliPath, "info", "--format", "{{.Store.GraphRoot}}"), timeout);
        if (info == null || info.timedOut() || info.exitCode() != 0 || info.stdout() == null
                || info.stdout().isBlank()) {
            throw new IllegalStateException(
                    "base image " + admitted + " could not be inspected for ONBUILD instructions");
        }
        Path blob = configBlob(Path.of(info.stdout().trim()), id);
        if (blob == null) {
            throw new IllegalStateException(
                    "base image " + admitted + " could not be inspected for ONBUILD instructions");
        }
        try {
            return hasOnBuild(Files.readString(blob));
        } catch (IOException e) {
            throw new IllegalStateException(
                    "base image " + admitted + " could not be inspected for ONBUILD instructions");
        }
    }

    /** Last non-empty line, bounded, with a credential-shaped line omitted. */
    static String boundedErrorLine(String text) {
        if (text == null || text.isBlank()) {
            return "";
        }
        String last = "";
        for (String part : text.split("\\R")) {
            if (!part.isBlank()) {
                last = part.trim();
            }
        }
        last = last.replace('\r', ' ');
        if (last.length() > ERROR_LINE_LIMIT) {
            last = last.substring(0, ERROR_LINE_LIMIT);
        }
        String lower = last.toLowerCase(Locale.ROOT);
        if (lower.contains("authorization:") || lower.contains("bearer ")
                || lower.contains("password=") || lower.contains("secret=")) {
            return "";
        }
        return last;
    }

    private static String firstNonBlank(String first, String second) {
        if (first != null && !first.isBlank()) {
            return first;
        }
        return second == null ? "" : second;
    }

    private static RuntimeCall ociCall(OciCli cli, Consumer<String> pullLog) {
        return (argv, timeout) -> {
            boolean pull = argv.size() > 1 && "pull".equals(argv.get(1));
            if (pull && cli.spawnsHostProcesses()) {
                OciBuildLogStreamer.Outcome outcome = OciBuildLogStreamer.runStreaming(argv, timeout, chunk -> {
                    if (pullLog != null) {
                        pullLog.accept(chunk);
                    }
                });
                if (outcome == null) {
                    return new CallResult(-1, false, "", "");
                }
                return new CallResult(outcome.exitCode(), outcome.timedOut(), "", outcome.lastErrorLine());
            }
            OciCli.Result result = cli.run(argv, timeout);
            if (pull && pullLog != null && result.stdout() != null && !result.stdout().isBlank()) {
                pullLog.accept(result.stdout());
            }
            return new CallResult(result.exitCode(), result.timedOut(), result.stdout(), result.stderr());
        };
    }

    private static Duration cap(Duration limit, Duration budget) {
        Duration bounded = limit == null ? INSPECT_TIMEOUT : limit;
        if (budget == null) {
            return bounded;
        }
        return budget.compareTo(bounded) < 0 ? budget : bounded;
    }

    private static String stripDocker(String image) {
        if (image.regionMatches(true, 0, "docker://", 0, "docker://".length())) {
            return image.substring("docker://".length());
        }
        return image;
    }
}
