package com.studioquack.sqs.sandbox.oci;

import com.studioquack.sqs.sandbox.stateful.OciCli;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

/**
 * Before {@code podman build}, every external {@code FROM} base is present locally and has no
 * {@code ONBUILD} triggers. A missing base is pulled with the time still left on the build.
 */
public final class BaseImageGuard {

    private BaseImageGuard() {
    }

    /** Time still left before {@code deadlineNanos}, or zero when the budget is spent. */
    public static Duration remaining(long deadlineNanos) {
        return ImageAdmission.remaining(deadlineNanos);
    }

    /** Inspects each ref. A missing base is pulled with the time still left before {@code deadlineNanos}. */
    public static void refuseOnBuild(OciCli cli, List<ImageAdmission.ImageRef> baseImages, long deadlineNanos,
                                      Consumer<String> pullLog, boolean engineRecipe) {
        if (baseImages == null || baseImages.isEmpty()) {
            return;
        }
        for (ImageAdmission.ImageRef base : baseImages) {
            if (remaining(deadlineNanos).toMillis() < 1) {
                throw new IllegalStateException("image " + base.name() + " could not be pulled in time");
            }
            ImageAdmission.refuseOnBuild(cli, base, deadlineNanos, pullLog, engineRecipe);
        }
    }

    /**
     * Inspects each ref through {@code call}. A pull receives the time still left on the build.
     * An id lookup keeps {@code inspectTimeout}.
     */
    public static void refuseOnBuild(List<ImageAdmission.ImageRef> baseImages, String cliPath, long deadlineNanos,
                                      Duration inspectTimeout, ImageAdmission.RuntimeCall call,
                                      Consumer<String> pullLog, boolean engineRecipe) {
        if (baseImages == null || baseImages.isEmpty()) {
            return;
        }
        for (ImageAdmission.ImageRef base : baseImages) {
            Duration left = remaining(deadlineNanos);
            if (left.toMillis() < 1) {
                throw new IllegalStateException("image " + base.name() + " could not be pulled in time");
            }
            ImageAdmission.refuseOnBuild(call, cliPath, base, deadlineNanos, inspectTimeout, pullLog, engineRecipe);
        }
    }

    /**
     * {@code FROM} images in {@code content}, skipping {@code scratch} and an earlier stage name.
     * Author Containerfiles use {@link ContainerfilePolicy#externalBaseImages}.
     */
    public static List<ImageAdmission.ImageRef> plainFromImages(String content) {
        List<ImageAdmission.ImageRef> out = new ArrayList<>();
        if (content == null || content.isBlank()) {
            return out;
        }
        String text = content.startsWith("\uFEFF") ? content.substring(1) : content;
        List<String> prior = new ArrayList<>();
        String current = null;
        for (String raw : text.split("\n", -1)) {
            String line = raw.endsWith("\r") ? raw.substring(0, raw.length() - 1) : raw;
            String trimmed = line.trim();
            if (trimmed.isEmpty() || trimmed.charAt(0) == '#') {
                continue;
            }
            if (!trimmed.regionMatches(true, 0, "FROM", 0, 4)) {
                continue;
            }
            if (trimmed.length() > 4 && !Character.isWhitespace(trimmed.charAt(4))) {
                continue;
            }
            String[] tokens = trimmed.split("\\s+");
            int idx = 1;
            String platform = null;
            while (idx < tokens.length && tokens[idx].startsWith("-")) {
                if (tokens[idx].startsWith("--platform=")) {
                    platform = tokens[idx].substring("--platform=".length());
                } else if ("--platform".equals(tokens[idx]) && idx + 1 < tokens.length) {
                    platform = tokens[++idx];
                } else if (!tokens[idx].contains("=")) {
                    idx++;
                }
                idx++;
            }
            if (idx >= tokens.length) {
                continue;
            }
            String image = tokens[idx];
            String alias = null;
            if (idx + 2 < tokens.length && "as".equalsIgnoreCase(tokens[idx + 1])) {
                alias = tokens[idx + 2];
            }
            boolean earlier = (current != null && current.equals(image)) || prior.contains(image);
            if (!ImageAdmission.scratch(image) && !earlier) {
                out.add(new ImageAdmission.ImageRef(image, platform));
            }
            if (current != null && !current.isBlank()) {
                prior.add(current);
            }
            current = alias;
        }
        return List.copyOf(out);
    }
}
