package com.studioquack.sqs.docling;

import com.studioquack.sqs.sandbox.oci.GpuCapabilityProbe;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.lang.Nullable;
import org.springframework.stereotype.Component;

import java.util.Locale;

/**
 * Picks the Docling side-car image, container platform, and accelerator posture for this host.
 */
@Component
public class DoclingImageResolver {

    /**
     * CPU variant — multi-arch (amd64 + arm64). The tag must be a version, not {@code latest}.
     * Pinned to the same release as {@link #DEFAULT_GPU_IMAGE}.
     */
    public static final String CPU_IMAGE = "quay.io/docling-project/docling-serve-cpu:v1.18.0";


    public static final String DEFAULT_GPU_IMAGE = "quay.io/docling-project/docling-serve-cu130:v1.18.0";

    /** Null in tests / minimal assemblies: no probe means "no GPU passthrough" (safe default). */
    private final GpuCapabilityProbe gpuProbe;
    private final String gpuImage;

    public DoclingImageResolver(@Nullable GpuCapabilityProbe gpuProbe,
                                @Value("${sqs.docling.gpu-image:" + DEFAULT_GPU_IMAGE + "}") String gpuImage) {
        this.gpuProbe = gpuProbe;
        this.gpuImage = (gpuImage == null || gpuImage.isBlank()) ? DEFAULT_GPU_IMAGE : gpuImage.trim();
    }

    /** Effective image/device/gpu-count/platform tuple plus the human-readable reason it was chosen. */
    public record DoclingPlatform(String image, String device, int gpus, String platform, String reason) {
        public DoclingPlatform(String image, String device, int gpus, String reason) {
            this(image, device, gpus, defaultPlatform(), reason);
        }
    }

    /** Normalizes JVM or runtime CPU arch spellings to OCI platform names. */
    public static String normalizeArch(String raw) {
        if (raw == null || raw.isBlank()) {
            return "amd64";
        }
        String norm = raw.trim().toLowerCase(Locale.ROOT);
        return switch (norm) {
            case "x86_64", "amd64", "x64" -> "amd64";
            case "aarch64", "arm64", "armv8", "armv8l" -> "arm64";
            default -> norm;
        };
    }

    /** Normalizes runtime OS and arch to {@code <os>/<arch>} (containers always run Linux). */
    public static String normalizePlatform(String os, String arch) {
        String normOs = (os == null || os.isBlank()) ? "linux" : os.trim().toLowerCase(Locale.ROOT);
        if (!"linux".equals(normOs)) {
            normOs = "linux";
        }
        return normOs + "/" + normalizeArch(arch);
    }

    /** Default container platform inferred from this JVM's architecture. */
    public static String defaultPlatform() {
        return normalizePlatform("linux", System.getProperty("os.arch", ""));
    }

    /** Only {@code linux/amd64} and {@code linux/arm64} publish CUDA Docling images. */
    public static boolean supportsCudaPlatform(String platform) {
        return "linux/amd64".equals(platform) || "linux/arm64".equals(platform);
    }

    /**
     * Resolves the platform using the JVM architecture as the fallback runtime architecture.
     */
    public DoclingPlatform resolve(String explicitImage, String explicitDevice, int explicitGpus) {
        return resolve(explicitImage, explicitDevice, explicitGpus, "linux", System.getProperty("os.arch", ""));
    }

    /**
     * Resolves the image, device, GPU count, and OCI platform. Blank {@code explicitImage} means
     * auto; blank {@code explicitDevice} follows the image choice; {@code explicitGpus < 0} means
     * auto (1 with the GPU image, else 0).
     */
    public DoclingPlatform resolve(String explicitImage, String explicitDevice, int explicitGpus,
                                   String runtimeOs, String runtimeArch) {
        String platform = normalizePlatform(runtimeOs, runtimeArch);
        if (explicitImage != null && !explicitImage.isBlank()) {
            String device = (explicitDevice == null || explicitDevice.isBlank())
                    ? "cpu" : explicitDevice.trim();
            int gpus = explicitGpus >= 0 ? explicitGpus : 0;
            return new DoclingPlatform(explicitImage.trim(), device, gpus, platform,
                    "explicit sqs.docling.image override");
        }
        boolean gpu = gpuProbe != null && gpuProbe.gpuPassthroughAvailable();
        if (gpu && supportsCudaPlatform(platform)) {
            String device = (explicitDevice == null || explicitDevice.isBlank())
                    ? "cuda" : explicitDevice.trim();
            int gpus = explicitGpus >= 0 ? explicitGpus : 1;
            return new DoclingPlatform(gpuImage, device, gpus, platform,
                    "GPU passthrough detected (CDI) — CUDA variant " + gpuImage + " for " + platform);
        }
        if (gpu) {
            String device = (explicitDevice == null || explicitDevice.isBlank())
                    ? "cpu" : explicitDevice.trim();
            int gpus = Math.max(explicitGpus, 0);
            return new DoclingPlatform(CPU_IMAGE, device, gpus, platform,
                    "GPU passthrough detected but no CUDA image is published for " + platform
                            + " — multi-arch CPU variant");
        }
        String device = (explicitDevice == null || explicitDevice.isBlank())
                ? "cpu" : explicitDevice.trim();
        int gpus = Math.max(explicitGpus, 0);
        return new DoclingPlatform(CPU_IMAGE, device, gpus, platform,
                "no GPU passthrough — multi-arch CPU variant for " + platform);
    }
}
