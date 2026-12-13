package com.studioquack.sqs.maintenance;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Removes the enrolment bearer from VM provisioning files after enrolment succeeds.
 */
@Slf4j
@Component
public class CloudInitCustomDataShredder {

    static final Path OVF_ENV = Path.of("/var/lib/waagent/ovf-env.xml");
    static final Path INSTANCE_PICKLE = Path.of("/var/lib/cloud/instance/obj.pkl");

    private static final Pattern CUSTOM_DATA = Pattern.compile(
            "(?is)(<[^\\s>]*CustomData[^>]*>)([^<]*)(</[^>]*CustomData>)");

    public int shredAfterEnrollment(String bearer) {
        String os = System.getProperty("os.name", "");
        if (!os.toLowerCase(Locale.ROOT).contains("linux")) {
            return 0;
        }
        return shred(bearer, OVF_ENV, INSTANCE_PICKLE);
    }

    int shred(String bearer, Path ovfEnv, Path pickle) {
        int changed = 0;
        try {
            if (ovfEnv != null && Files.isRegularFile(ovfEnv) && Files.isWritable(ovfEnv)) {
                String original = Files.readString(ovfEnv);
                String redacted = redact(original, bearer);
                if (!redacted.equals(original)) {
                    Files.writeString(ovfEnv, redacted);
                    changed++;
                }
            }
        } catch (Exception ex) {
            log.warn("provisioning file was not scrubbed: {}", ex.toString());
        }
        try {
            if (pickle != null && Files.isRegularFile(pickle) && Files.isWritable(pickle)) {
                Files.deleteIfExists(pickle);
                changed++;
            }
        } catch (Exception ex) {
            log.warn("provisioning pickle was not removed: {}", ex.toString());
        }
        return changed;
    }

    static String redact(String text, String bearer) {
        if (text == null || bearer == null || bearer.length() < 8) {
            return text;
        }
        String out = redactCustomData(text, bearer);
        out = out.replace(bearer, "[redacted]");
        byte[] raw = bearer.getBytes(StandardCharsets.UTF_8);
        out = out.replace(Base64.getEncoder().encodeToString(raw), "[redacted]");
        out = out.replace(Base64.getMimeEncoder().encodeToString(raw), "[redacted]");
        out = out.replace(Base64.getUrlEncoder().withoutPadding().encodeToString(raw), "[redacted]");
        return out;
    }

    private static String redactCustomData(String xml, String bearer) {
        Matcher matcher = CUSTOM_DATA.matcher(xml);
        StringBuilder rewritten = new StringBuilder();
        boolean changed = false;
        while (matcher.find()) {
            String decoded = tryDecode(matcher.group(2).trim());
            if (decoded != null && decoded.contains(bearer)) {
                matcher.appendReplacement(rewritten,
                        Matcher.quoteReplacement(matcher.group(1) + "redacted" + matcher.group(3)));
                changed = true;
            }
        }
        if (!changed) {
            return xml;
        }
        matcher.appendTail(rewritten);
        return rewritten.toString();
    }

    private static String tryDecode(String body) {
        if (body.isEmpty()) {
            return null;
        }
        try {
            return new String(Base64.getMimeDecoder().decode(body), StandardCharsets.UTF_8);
        } catch (IllegalArgumentException ex) {
            return null;
        }
    }
}
