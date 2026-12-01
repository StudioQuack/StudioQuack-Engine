package com.studioquack.sqs.sandbox.stateful;

import com.fasterxml.jackson.databind.JsonNode;

/**
 * Resource caps applied to a stateful instance, decoded from the daemon-command payload's {@code
 * caps:{cpu, ramMb, diskMb, gpu?}} object (built by the control plane {@code
 * StatefulInstanceServiceImpl}). Mirrors {@code StatefulInstanceStartRequest} field names/units so
 * the wire contract lives in one shape.
 */
public record StatefulCaps(int cpu, int ramMb, int diskMb, Integer gpu) {

    /** The defaults mirror {@code StatefulInstanceStartRequest} (cpu 1, 512 MiB, 1024 MiB). */
    public static StatefulCaps defaults() {
        return new StatefulCaps(1, 512, 1024, null);
    }

    /**
     * Zero caps — {@code StatefulRunArgs} omits {@code --cpus}/{@code --memory}/{@code --storage-opt}
     * for non-positive values, so the container is bounded only by the runtime's own machine limit.
     * The built-in node library starts with these (and, as the engine's own runtime, without a pid
     * cap either); never use for user-started instances.
     */
    public static StatefulCaps uncapped() {
        return new StatefulCaps(0, 0, 0, null);
    }

    /** Decodes a {@code caps} JSON object, falling back to {@link #defaults()} per-field. */
    public static StatefulCaps fromJson(JsonNode caps) {
        if (caps == null || !caps.isObject()) {
            return defaults();
        }
        int cpu = caps.path("cpu").asInt(1);
        int ramMb = caps.path("ramMb").asInt(512);
        int diskMb = caps.path("diskMb").asInt(1024);
        JsonNode gpuNode = caps.get("gpu");
        Integer gpu = (gpuNode == null || gpuNode.isNull()) ? null : gpuNode.asInt();
        return new StatefulCaps(Math.max(1, cpu), Math.max(1, ramMb), Math.max(1, diskMb), gpu);
    }

    /** True when a positive GPU count was requested. */
    public boolean hasGpu() {
        return gpu != null && gpu > 0;
    }

    /** Container label carrying serialized {@code cpu:ramMb:diskMb(:gpu)} caps for reconcile recovery. */
    public static final String CAPS_LABEL = "studioquack.sqs.caps";

    /**
     * User OCI cold start. Each dimension falls back to {@link #defaults()} when unset, so a declared
     * RAM does not drop CPU or disk. Clamped to sane upper ceilings.
     */
    public static StatefulCaps forUserImage(double cpus, int ramMb, int diskMb) {
        StatefulCaps defaults = defaults();
        int cpu = cpus > 0 ? Math.min(64, (int) Math.ceil(cpus)) : defaults.cpu();
        int ram = ramMb > 0 ? Math.min(262_144, ramMb) : defaults.ramMb();
        int disk = diskMb > 0 ? Math.min(524_288, diskMb) : defaults.diskMb();
        return new StatefulCaps(cpu, ram, disk, null);
    }

    /**
     * Resolves user stateful container caps from {@link com.studioquack.sqs.sandbox.SandboxJobRequest},
     * falling back per-field to {@link #defaults()} (1 CPU, 512 MiB RAM, 1024 MiB disk) when unset.
     */
    public static StatefulCaps fromJobOrDefaults(com.studioquack.sqs.sandbox.SandboxJobRequest job) {
        if (job == null) {
            return defaults();
        }
        int ramMb = job.limits() != null ? job.limits().ramMb() : 0;
        return forUserImage(job.cpus(), ramMb, job.diskMb());
    }

    /** Encodes caps for the {@link #CAPS_LABEL} container label. */
    public String toLabelValue() {
        return cpu + ":" + ramMb + ":" + diskMb + (gpu != null && gpu > 0 ? ":" + gpu : "");
    }

    /** Restores caps from {@link #CAPS_LABEL}, falling back to {@link #defaults()} for unlabeled user containers. */
    public static StatefulCaps fromLabelOrDefaults(String raw) {
        if (raw == null || raw.isBlank()) {
            return defaults();
        }
        String[] parts = raw.trim().split(":");
        if (parts.length < 3) {
            return defaults();
        }
        try {
            int cpu = Math.max(1, Math.min(64, Integer.parseInt(parts[0])));
            int ram = Math.max(1, Math.min(262_144, Integer.parseInt(parts[1])));
            int disk = Math.max(1, Math.min(524_288, Integer.parseInt(parts[2])));
            Integer gpu = parts.length >= 4 && !parts[3].isBlank()
                    ? Math.max(0, Math.min(8, Integer.parseInt(parts[3])))
                    : null;
            return new StatefulCaps(cpu, ram, disk, gpu != null && gpu > 0 ? gpu : null);
        } catch (NumberFormatException ignored) {
            return defaults();
        }
    }
}
