package com.studioquack.sqs.sandbox.oci;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.EnumSet;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Cgroup controllers this host's container runtime cannot apply. Rootless Podman without delegated
 * controllers (a WSL podman machine on Windows, a Linux host without a systemd user session)
 * accepts {@code --memory} / {@code --cpus} / {@code --pids-limit}, then crun refuses the
 * container ({@code memory.max} missing, or "controller `pids` is not available") and no sandbox
 * starts at all.
 */
@Slf4j
public final class CgroupCaps {

    /** Cgroup v2 controllers behind the sandbox caps. */
    public enum Controller { MEMORY, CPU, PIDS }

    private static final Set<Controller> MISSING = ConcurrentHashMap.newKeySet();
    /** When true, memory and pids caps are never dropped. */
    private static volatile boolean isolationEnforce;
    private static final Pattern UNAVAILABLE_CONTROLLER = Pattern.compile("controller `?([a-z]+)`? is not available");
    private static final Pattern CONTROLLER_TOKEN = Pattern.compile("[a-z]+");

    private CgroupCaps() {
    }

    /** Mirrors {@code sqs.sandbox.isolation-enforce}. Memory and pids caps stay mandatory. */
    public static void setIsolationEnforce(boolean enforce) {
        isolationEnforce = enforce;
    }

    public static boolean isolationEnforce() {
        return isolationEnforce;
    }

    /** False once a detached start or trusted host probe proved the host cannot apply {@code controller}. */
    public static boolean applies(Controller controller) {
        return !MISSING.contains(controller);
    }

    /**
     * Parses available cgroup controller names from trusted sources (such as Linux
     * {@code /sys/fs/cgroup/.../cgroup.controllers} or {@code podman info}'s
     * {@code Host.CgroupControllers} JSON list). Never pass untrusted container stdout/stderr here.
     */
    public static Set<Controller> parseControllers(CharSequence controllersText) {
        EnumSet<Controller> out = EnumSet.noneOf(Controller.class);
        if (controllersText == null) {
            return out;
        }
        Matcher m = CONTROLLER_TOKEN.matcher(controllersText.toString().toLowerCase(Locale.ROOT));
        while (m.find()) {
            switch (m.group()) {
                case "memory" -> out.add(Controller.MEMORY);
                case "cpu", "cpuset" -> out.add(Controller.CPU);
                case "pids" -> out.add(Controller.PIDS);
                default -> {
                    // ignore other kernel controllers (io, rdma, hugetlb, misc)
                }
            }
        }
        return out;
    }

    /**
     * Trusted Linux cgroup v2 probe: resolves the process's own cgroup hierarchy from
     * {@code /proc/self/cgroup} under {@code /sys/fs/cgroup} and reads {@code cgroup.controllers}.
     *
     * @return the delegated controller set on a Linux cgroup v2 host, or {@code null} when cgroup v2
     *         files are not present (e.g. macOS/Windows host talking to a VM, or cgroups v1)
     */
    public static Set<Controller> probeLinuxCgroupV2Controllers(Path procSelfCgroup, Path sysFsCgroupRoot) {
        if (sysFsCgroupRoot == null) {
            return null;
        }
        Path rootControllers = sysFsCgroupRoot.resolve("cgroup.controllers");
        if (!Files.isRegularFile(rootControllers)) {
            return null;
        }
        Path targetDir = sysFsCgroupRoot;
        if (procSelfCgroup != null && Files.isRegularFile(procSelfCgroup)) {
            try {
                for (String line : Files.readAllLines(procSelfCgroup)) {
                    if (line != null && line.startsWith("0::")) {
                        String rel = line.substring(3).trim();
                        while (rel.startsWith("/")) {
                            rel = rel.substring(1);
                        }
                        if (!rel.isEmpty()) {
                            Path candidate = sysFsCgroupRoot.resolve(rel).normalize();
                            if (candidate.startsWith(sysFsCgroupRoot.normalize())) {
                                targetDir = candidate;
                            }
                        }
                        break;
                    }
                }
            } catch (IOException ignored) {
                // fall back to sysFsCgroupRoot
            }
        }
        Path cursor = targetDir;
        Path normalizedRoot = sysFsCgroupRoot.normalize();
        while (cursor != null && cursor.startsWith(normalizedRoot)) {
            Path controllersFile = cursor.resolve("cgroup.controllers");
            if (Files.isRegularFile(controllersFile)) {
                try {
                    return parseControllers(Files.readString(controllersFile));
                } catch (IOException ignored) {
                    // walk up toward root
                }
            }
            if (cursor.equals(normalizedRoot)) {
                break;
            }
            cursor = cursor.getParent();
        }
        return null;
    }

    /**
     * Marks the controller whose control file the runtime could not open. Pass the stderr of a
     * detached {@code podman run -d} only.
     *
     * @return true when this call newly marked a controller — the caller retries the start once
     *         without it; false for any other failure or an already-known controller
     */
    public static boolean noteDetachedStartFailure(CharSequence runtimeStderr) {
        Controller controller = missingController(runtimeStderr);
        if (controller == null) {
            return false;
        }
        if (isolationEnforce && (controller == Controller.MEMORY || controller == Controller.PIDS)) {
            // Do not remember the gap and do not ask the caller to retry without the cap.
            log.error("sandbox: cgroup {} controller is unavailable while isolation-enforce is on",
                    controller.name().toLowerCase(Locale.ROOT));
            return false;
        }
        if (!MISSING.add(controller)) {
            return false;
        }
        log.warn("sandbox: the container runtime cannot apply the cgroup {} controller on this host — "
                        + "sandbox containers start without that limit from now on (degraded posture)",
                controller.name().toLowerCase(Locale.ROOT));
        return true;
    }

    /**
     * The controller the runtime reported it cannot use, or null. crun words it two ways:
     * "open `memory.max` for writing: No such file or directory" and "controller `pids` is not
     * available under …/cgroup.controllers".
     */
    public static Controller missingController(CharSequence output) {
        if (output == null) {
            return null;
        }
        String text = output.toString();
        Matcher unavailable = UNAVAILABLE_CONTROLLER.matcher(text);
        if (unavailable.find()) {
            return switch (unavailable.group(1)) {
                case "memory" -> Controller.MEMORY;
                case "cpu", "cpuset" -> Controller.CPU;
                case "pids" -> Controller.PIDS;
                default -> null;
            };
        }
        if (!text.toLowerCase(Locale.ROOT).contains("no such file or directory")) {
            return null;
        }
        if (text.contains("memory.max") || text.contains("memory.swap.max")) {
            return Controller.MEMORY;
        }
        if (text.contains("cpu.max") || text.contains("cpu.weight")) {
            return Controller.CPU;
        }
        if (text.contains("pids.max")) {
            return Controller.PIDS;
        }
        return null;
    }

    /** Tests only: the flags are process-wide. */
    static void resetForTests() {
        MISSING.clear();
        isolationEnforce = false;
    }
}
