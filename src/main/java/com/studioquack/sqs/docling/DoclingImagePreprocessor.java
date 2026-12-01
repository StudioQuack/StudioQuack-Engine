package com.studioquack.sqs.docling;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import javax.imageio.ImageIO;
import javax.imageio.ImageReader;
import javax.imageio.stream.ImageInputStream;
import java.awt.Graphics2D;
import java.awt.RenderingHints;
import java.awt.image.BufferedImage;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;
import java.util.Iterator;
import java.util.Locale;
import java.util.Set;

/**
 * Shrinks oversized bitmaps before they are POSTed to the local docling-serve side-car. A
 * multi-megabyte GIF or scan can be tens of thousands of pixels on a side even when the compressed
 * file looks modest — the daemon owns those bytes, so it must downscale them before the convert
 * call rather than hoping the side-car will.
 */
@Slf4j
@Component
public class DoclingImagePreprocessor {

    /**
     * Default long-edge ceiling in pixels ({@code sqs.docling.max-image-long-edge-px}).
     * WHY 1800: ~letter-page width at ~200 DPI; enough for OCR; cuts pixels vs multi-k-px scans
     * roughly quadratically.
     */
    public static final int DEFAULT_MAX_IMAGE_LONG_EDGE_PX = 1800;

    /**
     * Hard header-level decompression bomb ceiling (64 megapixels ~ 256 MiB RGBA peak) checked via
     * {@link ImageReader} before {@link ImageIO#read} allocates a raster in JVM heap.
     */
    public static final long MAX_IMAGE_PIXELS = 64_000_000L;

    private static final Set<String> IMAGE_EXTENSIONS = Set.of(
            "gif", "png", "jpg", "jpeg", "webp", "bmp", "tiff", "tif");

    private final int maxImageLongEdgePx;

    public DoclingImagePreprocessor(
            @Value("${sqs.docling.max-image-long-edge-px:1800}") int maxImageLongEdgePx) {
        this.maxImageLongEdgePx = maxImageLongEdgePx;
    }

    /** Bytes + identity ready for {@link DoclingClient#convert}. */
    public record PreparedDocument(byte[] bytes, String filename, String mimeType) {}

    /**
     * Prepare document bytes for convert. Images over the long-edge ceiling are scaled
     * proportionally and re-encoded as PNG; everything else is returned unchanged.
     */
    public PreparedDocument prepare(byte[] bytes, String filename, String mimeType) {
        if (bytes != null && isOfficeZip(filename)) {
            rejectOfficeZipBomb(bytes);
        }
        if (bytes == null || !isImage(filename, mimeType)) {
            return new PreparedDocument(bytes, filename, mimeType);
        }

        // Inspect header dimensions BEFORE allocating a raster so decompression bombs fail cleanly.
        int[] dims = probeHeaderDimensions(bytes, filename, mimeType);
        if (dims != null) {
            int headerW = dims[0];
            int headerH = dims[1];
            if (headerW <= 0 || headerH <= 0 || (long) headerW * (long) headerH > MAX_IMAGE_PIXELS) {
                throw new DoclingConversionException("image dimensions " + headerW + "x" + headerH
                        + " exceed the " + MAX_IMAGE_PIXELS + "-pixel safety limit");
            }
            // 0 / negative disables downscaling; under-ceiling bitmaps keep original bytes without raster decode.
            if (maxImageLongEdgePx <= 0 || Math.max(headerW, headerH) <= maxImageLongEdgePx) {
                return new PreparedDocument(bytes, filename, mimeType);
            }
        } else {
            return new PreparedDocument(bytes, filename, mimeType);
        }

        final BufferedImage image;
        try {
            image = ImageIO.read(new ByteArrayInputStream(bytes));
        } catch (Exception e) {
            // Never dump pixels/content — name/size/mime only.
            log.warn("docling: image decode failed; posting original bytes (name={}, size={}, mime={}): {}",
                    filename, bytes.length, mimeType, e.toString());
            return new PreparedDocument(bytes, filename, mimeType);
        }
        if (image == null) {
            log.warn("docling: image decode returned null; posting original bytes (name={}, size={}, mime={})",
                    filename, bytes.length, mimeType);
            return new PreparedDocument(bytes, filename, mimeType);
        }

        int srcW = image.getWidth();
        int srcH = image.getHeight();
        int longEdge = Math.max(srcW, srcH);
        if (longEdge <= maxImageLongEdgePx) {
            // Never upscale — under-ceiling bitmaps keep original encoding and bytes.
            return new PreparedDocument(bytes, filename, mimeType);
        }

        // Pin the long edge exactly to the ceiling so OCR pixel budget is deterministic.
        final int dstW;
        final int dstH;
        if (srcW >= srcH) {
            dstW = maxImageLongEdgePx;
            dstH = Math.max(1, (int) Math.round(srcH * ((double) maxImageLongEdgePx / srcW)));
        } else {
            dstH = maxImageLongEdgePx;
            dstW = Math.max(1, (int) Math.round(srcW * ((double) maxImageLongEdgePx / srcH)));
        }

        try {
            // TYPE_INT_RGB: OCR does not need alpha; avoids format surprises from indexed GIFs.
            BufferedImage scaled = new BufferedImage(dstW, dstH, BufferedImage.TYPE_INT_RGB);
            Graphics2D g = scaled.createGraphics();
            try {
                g.setRenderingHint(RenderingHints.KEY_INTERPOLATION,
                        RenderingHints.VALUE_INTERPOLATION_BILINEAR);
                g.drawImage(image, 0, 0, dstW, dstH, null);
            } finally {
                g.dispose();
            }

            ByteArrayOutputStream out = new ByteArrayOutputStream();
            // PNG after resize: stable, lossless for OCR, avoids re-animating GIF frames.
            if (!ImageIO.write(scaled, "png", out)) {
                log.warn("docling: PNG encode failed; posting original bytes (name={}, size={}, mime={})",
                        filename, bytes.length, mimeType);
                return new PreparedDocument(bytes, filename, mimeType);
            }
            byte[] pngBytes = out.toByteArray();
            String outFilename = rewriteExtensionToPng(filename);
            log.info("docling: downscaled image before convert name={} {}x{} ({} bytes) -> {}x{} ({} bytes) mime=image/png",
                    filename, srcW, srcH, bytes.length, dstW, dstH, pngBytes.length);
            return new PreparedDocument(pngBytes, outFilename, "image/png");
        } catch (Exception e) {
            log.warn("docling: image resize failed; posting original bytes (name={}, size={}, mime={}): {}",
                    filename, bytes.length, mimeType, e.toString());
            return new PreparedDocument(bytes, filename, mimeType);
        }
    }

    /**
     * Reads image dimensions from header metadata without decoding pixel rasters.
     * Returns {@code null} when no {@link ImageReader} recognizes the stream or the header is corrupt.
     */
    private static int[] probeHeaderDimensions(byte[] bytes, String filename, String mimeType) {
        try (ImageInputStream iis = ImageIO.createImageInputStream(new ByteArrayInputStream(bytes))) {
            if (iis == null) {
                return null;
            }
            Iterator<ImageReader> readers = ImageIO.getImageReaders(iis);
            if (!readers.hasNext()) {
                return null;
            }
            ImageReader reader = readers.next();
            try {
                // seekForwardOnly would make getNumImages(true) fail on a normal PNG.
                reader.setInput(iis, false, true);
                int frames;
                try {
                    frames = reader.getNumImages(true);
                } catch (Exception unreadable) {
                    return null;
                }
                if (frames <= 0) {
                    return null;
                }
                long pixels = 0;
                int w0 = 0;
                int h0 = 0;
                for (int i = 0; i < frames; i++) {
                    int w = reader.getWidth(i);
                    int h = reader.getHeight(i);
                    if (w <= 0 || h <= 0) {
                        return null;
                    }
                    if (i == 0) {
                        w0 = w;
                        h0 = h;
                    }
                    pixels += (long) w * (long) h;
                    if (pixels > MAX_IMAGE_PIXELS) {
                        return new int[] { Integer.MAX_VALUE, 2 };
                    }
                }
                return new int[] { w0, h0 };
            } finally {
                reader.dispose();
            }
        } catch (Exception e) {
            log.warn("docling: image header probe failed (name={}, size={}, mime={}): {}",
                    filename, bytes.length, mimeType, e.toString());
            return null;
        }
    }

    private static boolean isOfficeZip(String filename) {
        String ext = extensionOf(filename);
        return "docx".equals(ext) || "xlsx".equals(ext) || "pptx".equals(ext);
    }

    /** Rejects zip entries whose declared ratio or uncompressed size would expand without bound. */
    private static void rejectOfficeZipBomb(byte[] bytes) {
        try (ZipInputStream zin = new ZipInputStream(new ByteArrayInputStream(bytes))) {
            ZipEntry entry;
            int entries = 0;
            long declared = 0;
            while ((entry = zin.getNextEntry()) != null) {
                entries++;
                if (entries > 4096) {
                    throw new DoclingConversionException("office archive has too many entries");
                }
                long size = entry.getSize();
                long compressed = entry.getCompressedSize();
                if (size > 0) {
                    declared += size;
                    if (compressed > 0 && size / compressed > 100) {
                        throw new DoclingConversionException("office archive compression ratio is too high");
                    }
                }
                if (declared > 64L * 1024 * 1024) {
                    throw new DoclingConversionException("office archive uncompressed size is too large");
                }
            }
        } catch (DoclingConversionException rejected) {
            throw rejected;
        } catch (Exception e) {
            throw new DoclingConversionException("office archive could not be scanned");
        }
    }

    /** Image if mime is {@code image/*} OR the filename uses a common image extension. */
    static boolean isImage(String filename, String mimeType) {
        if (mimeType != null) {
            String m = mimeType.trim().toLowerCase(Locale.ROOT);
            if (m.startsWith("image/")) {
                return true;
            }
        }
        return hasImageExtension(filename);
    }

    private static boolean hasImageExtension(String filename) {
        String ext = extensionOf(filename);
        return ext != null && IMAGE_EXTENSIONS.contains(ext);
    }

    /**
     * Swap a known image extension for {@code .png}; leave non-image / extensionless names alone
     * so callers that keyed identity on the original name stay coherent.
     */
    static String rewriteExtensionToPng(String filename) {
        if (filename == null || filename.isBlank()) {
            return filename;
        }
        int dot = filename.lastIndexOf('.');
        if (dot <= 0 || dot == filename.length() - 1) {
            return filename;
        }
        String ext = filename.substring(dot + 1).toLowerCase(Locale.ROOT);
        if (!IMAGE_EXTENSIONS.contains(ext)) {
            return filename;
        }
        return filename.substring(0, dot) + ".png";
    }

    private static String extensionOf(String filename) {
        if (filename == null || filename.isBlank()) {
            return null;
        }
        int dot = filename.lastIndexOf('.');
        if (dot <= 0 || dot == filename.length() - 1) {
            return null;
        }
        return filename.substring(dot + 1).toLowerCase(Locale.ROOT);
    }
}
