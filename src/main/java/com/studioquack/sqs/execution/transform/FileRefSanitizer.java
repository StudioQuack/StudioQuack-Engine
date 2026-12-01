package com.studioquack.sqs.execution.transform;

import com.studioquack.sqs.files.ClientFileStore;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Keeps file ContentBlocks REF-only across transform paths (JOLT today; edge-script
 * pre-step next). Inline base64 aliases are stripped when an {@code sq-file:} handle
 * is already present — bytes materialise later at sandbox bake / Docling / Duckbot.
 *
 * <p>Shared so JOLT and the edge-transform workspace cannot drift.
 */
public final class FileRefSanitizer {

    /** Max nesting depth walked before stopping recursion (prevents StackOverflowError). */
    public static final int MAX_DEPTH = 32;

    /** Inline file payload aliases — ContentBlocks / LLM helpers disagree on the key name. */
    private static final Set<String> INLINE_FILE_PAYLOAD_KEYS =
            Set.of("data", "content", "base64", "b64", "bytes");

    private FileRefSanitizer() {
    }

    /**
     * Walk maps/lists up to {@link #MAX_DEPTH} and strip inline file payloads from ContentBlocks
     * that already carry an {@code sq-file:} ref. Mutates mutable containers in place and falls
     * back to copy-on-write when encountering unmodifiable maps or lists.
     */
    public static Object stripInlineFileBytes(Object node) {
        return stripInlineFileBytes(node, 0);
    }

    @SuppressWarnings("unchecked")
    private static Object stripInlineFileBytes(Object node, int depth) {
        if (node == null || depth > MAX_DEPTH) {
            return node;
        }
        if (node instanceof Map<?, ?> rawMap) {
            Map<String, Object> map = (Map<String, Object>) rawMap;
            Map<String, Object> copy = null;
            if (depth < MAX_DEPTH) {
                List<Map.Entry<String, Object>> snapshot = new ArrayList<>(map.entrySet());
                for (Map.Entry<String, Object> e : snapshot) {
                    Object curVal = e.getValue();
                    Object stripped = stripInlineFileBytes(curVal, depth + 1);
                    if (stripped != curVal) {
                        if (copy != null) {
                            copy.put(e.getKey(), stripped);
                        } else {
                            try {
                                e.setValue(stripped);
                            } catch (UnsupportedOperationException uoe) {
                                copy = new LinkedHashMap<>(map);
                                copy.put(e.getKey(), stripped);
                            }
                        }
                    }
                }
            }
            Map<String, Object> target = copy != null ? copy : map;
            if (isFileRefContentBlock(target)) {
                if (copy != null) {
                    stripFilePayloadKeys(copy);
                    return copy;
                }
                try {
                    stripFilePayloadKeys(map);
                    return map;
                } catch (UnsupportedOperationException uoe) {
                    copy = new LinkedHashMap<>(map);
                    stripFilePayloadKeys(copy);
                    return copy;
                }
            }
            return target;
        }
        if (node instanceof List<?> rawList) {
            if (depth >= MAX_DEPTH) {
                return rawList;
            }
            List<Object> list = (List<Object>) rawList;
            List<Object> copy = null;
            for (int i = 0; i < list.size(); i++) {
                Object curElem = list.get(i);
                Object stripped = stripInlineFileBytes(curElem, depth + 1);
                if (stripped != curElem) {
                    if (copy != null) {
                        copy.set(i, stripped);
                    } else {
                        try {
                            list.set(i, stripped);
                        } catch (UnsupportedOperationException uoe) {
                            copy = new ArrayList<>(list);
                            copy.set(i, stripped);
                        }
                    }
                }
            }
            return copy != null ? copy : list;
        }
        return node;
    }

    /**
     * True when the map is a ContentBlock addressed by an {@code sq-file:} handle. A bare
     * {@code source=sq-file} WITHOUT a resolvable handle does NOT qualify: the inline bytes are
     * then the only copy (a voice clip the ingest left handle-less arrives exactly like that),
     * and stripping them would empty the block for every downstream consumer.
     */
    private static boolean isFileRefContentBlock(Map<String, Object> map) {
        if (ClientFileStore.isRef(map.get("fileId"))) {
            return true;
        }
        // Wire mistake: payload key holds the handle instead of base64.
        for (String key : INLINE_FILE_PAYLOAD_KEYS) {
            if (ClientFileStore.isRef(map.get(key))) {
                return true;
            }
        }
        return false;
    }

    /** Drop inline bytes; keep / promote the {@code sq-file:} handle under {@code fileId}. */
    private static void stripFilePayloadKeys(Map<String, Object> map) {
        if (!ClientFileStore.isRef(map.get("fileId"))) {
            for (String key : INLINE_FILE_PAYLOAD_KEYS) {
                Object v = map.get(key);
                if (ClientFileStore.isRef(v)) {
                    map.put("fileId", v);
                    break;
                }
            }
        }
        for (String key : INLINE_FILE_PAYLOAD_KEYS) {
            map.remove(key);
        }
        map.put("source", "sq-file");
    }
}
