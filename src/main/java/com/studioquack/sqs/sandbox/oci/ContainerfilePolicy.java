package com.studioquack.sqs.sandbox.oci;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * Fail-closed check of the Containerfile {@code podman build} will actually compile. Buildah
 * honors per-instruction {@code RUN --network} and {@code RUN --mount}: a staged file can escape
 * the build network and bind-mount the host even when the CLI {@code --network} flag is pinned
 * to {@code sqs-build}. Only the instruction allow-list is accepted.
 */
public final class ContainerfilePolicy {

    /** A rejected instruction. The message names the line and the reason, not the file body. */
    public static final class Violation extends IllegalArgumentException {
        public final int line;

        public Violation(int line, String reason) {
            super("line " + line + ": " + reason);
            this.line = line;
        }
    }

    private ContainerfilePolicy() {
    }

    /**
     * The file Buildah picks when {@code -f} is omitted: {@code Containerfile},
     * then {@code Dockerfile}. {@code null} when neither is present.
     */
    public static Path resolveBuildFile(Path contextDir) {
        if (contextDir == null) {
            return null;
        }
        Path containerfile = contextDir.resolve("Containerfile");
        if (Files.isRegularFile(containerfile)) {
            return containerfile;
        }
        Path dockerfile = contextDir.resolve("Dockerfile");
        if (Files.isRegularFile(dockerfile)) {
            return dockerfile;
        }
        return null;
    }

    /** @throws Violation when a RUN flag is outside the allow-list, or a heredoc is unterminated */
    public static void validate(String content) {
        parse(content, null);
    }

    /**
     * External {@code FROM} images after a successful {@link #validate(String)}. {@code scratch} and
     * an earlier stage name are omitted. A local transport fails the parse.
     */
    public static List<ImageAdmission.ImageRef> externalBaseImages(String content) {
        List<ImageAdmission.ImageRef> bases = new ArrayList<>();
        parse(content, bases);
        return List.copyOf(bases);
    }

    private static void parse(String content, List<ImageAdmission.ImageRef> bases) {
        if (content == null) {
            throw new Violation(1, "Containerfile is missing");
        }
        String text = content.startsWith("\uFEFF") ? content.substring(1) : content;
        String[] raw = text.split("\n", -1);
        List<Phys> lines = new ArrayList<>(raw.length);
        for (int i = 0; i < raw.length; i++) {
            String row = raw[i];
            if (row.endsWith("\r")) {
                row = row.substring(0, row.length() - 1);
            }
            lines.add(new Phys(i + 1, row));
        }
        char escape = '\\';
        boolean directives = true;
        boolean sawEscape = false;
        List<Here> heredocs = new ArrayList<>();
        StageBook stages = new StageBook();
        int i = 0;
        while (i < lines.size()) {
            if (!heredocs.isEmpty()) {
                Here here = heredocs.get(0);
                String cmp = here.stripTabs ? stripTabs(lines.get(i).text) : lines.get(i).text;
                if (cmp.equals(here.word)) {
                    heredocs.remove(0);
                }
                i++;
                continue;
            }
            Phys phys = lines.get(i);
            if (phys.text.isBlank()) {
                directives = false;
                i++;
                continue;
            }
            if (isComment(phys.text)) {
                if (isSyntaxDirective(phys.text)) {
                    throw new Violation(phys.number, "parser directive syntax= is not allowed");
                }
                if (directives && isDirective(phys.text)) {
                    escape = applyDirective(phys, escape, sawEscape);
                    // Only an escape directive consumes the one-shot slot. A
                    // preceding # syntax= must not hide a later # escape=.
                    if ("escape".equals(directiveKey(phys.text))) {
                        sawEscape = true;
                    }
                } else {
                    directives = false;
                }
                i++;
                continue;
            }
            directives = false;
            StringBuilder logical = new StringBuilder();
            int startLine = phys.number;
            boolean inContinuation = false;
            while (true) {
                if (i >= lines.size()) {
                    throw new Violation(startLine, "unterminated line continuation");
                }
                String piece = lines.get(i).text;
                if (inContinuation && (piece.isBlank() || isComment(piece))) {
                    // Buildah skips blank and comment lines inside an active continuation without
                    // ending the continued instruction.
                    i++;
                    continue;
                }
                int prefixEnd = continuationPrefixEnd(piece, escape);
                if (prefixEnd >= 0) {
                    logical.append(piece, 0, prefixEnd);
                    inContinuation = true;
                    i++;
                    if (i >= lines.size()) {
                        throw new Violation(startLine, "unterminated line continuation");
                    }
                    continue;
                }
                logical.append(piece);
                i++;
                break;
            }
            String instruction = logical.toString();
            checkInstruction(instruction, startLine, stages, bases);
            heredocs.addAll(findHeredocs(instruction, startLine));
        }
        if (!heredocs.isEmpty()) {
            throw new Violation(heredocs.get(0).openLine, "unterminated heredoc");
        }
    }

    private static boolean isSyntaxDirective(String text) {
        return isDirective(text) && "syntax".equals(directiveKey(text));
    }

    private static String directiveKey(String text) {
        String body = text.trim().substring(1).trim();
        int eq = body.indexOf('=');
        return eq < 0 ? "" : body.substring(0, eq).trim().toLowerCase(Locale.ROOT);
    }

    private static char applyDirective(Phys phys, char current, boolean sawEscape) {
        String body = phys.text.trim().substring(1).trim();
        int eq = body.indexOf('=');
        String key = body.substring(0, eq).trim().toLowerCase(Locale.ROOT);
        String value = body.substring(eq + 1).trim();
        if (!"escape".equals(key)) {
            return current;
        }
        if (sawEscape) {
            throw new Violation(phys.number, "duplicate escape directive");
        }
        if (value.length() != 1 || (value.charAt(0) != '\\' && value.charAt(0) != '`')) {
            throw new Violation(phys.number, "invalid escape directive");
        }
        return value.charAt(0);
    }

    private static final Set<String> INSTRUCTIONS = Set.of(
            "FROM", "ARG", "ENV", "WORKDIR", "COPY", "RUN", "EXPOSE", "USER", "ENTRYPOINT", "CMD", "LABEL");

    private static final Set<String> MOUNT_KEYS = Set.of(
            "type", "target", "dst", "destination", "ro", "readonly", "id", "sharing", "mode", "uid", "gid");

    private static final Set<String> COPY_FLAGS = Set.of(
            "--from", "--chown", "--chmod", "--link", "--parents", "--exclude", "--checksum");

    private static void checkInstruction(String instruction, int line, StageBook stages,
                                          List<ImageAdmission.ImageRef> bases) {
        List<Tok> tokens = tokens(instruction, line);
        if (tokens.isEmpty()) {
            return;
        }
        String op = tokens.get(0).text.toUpperCase(Locale.ROOT);
        if (!INSTRUCTIONS.contains(op)) {
            throw new Violation(line, "instruction " + bound(op) + " is not allowed");
        }
        switch (op) {
            case "FROM" -> {
                FromRef from = parseFrom(tokens, line);
                // A FROM that names an earlier stage is not an image reference.
                if (bases != null && !ImageAdmission.scratch(from.image()) && !stages.earlierStage(from.image())) {
                    bases.add(new ImageAdmission.ImageRef(from.image(), from.platform()));
                }
                stages.open(from.alias());
            }
            case "RUN" -> parseRun(tokens, line);
            case "COPY" -> parseCopy(tokens, line, stages);
            default -> {
                // ARG, ENV, WORKDIR, EXPOSE, USER, ENTRYPOINT, CMD, LABEL have no host-mount flags.
            }
        }
    }

    private record FromRef(String image, String alias, String platform) {
    }

    private static FromRef parseFrom(List<Tok> tokens, int line) {
        int idx = 1;
        String platform = null;
        while (idx < tokens.size() && tokens.get(idx).text.startsWith("-")) {
            Tok flag = tokens.get(idx);
            if (flag.tainted || !(flag.text.equals("--platform") || flag.text.startsWith("--platform="))) {
                throw new Violation(line, "FROM flag " + bound(flag.text) + " is not allowed");
            }
            if (flag.text.startsWith("--platform=")) {
                platform = flag.text.substring("--platform=".length());
            } else {
                idx++;
                if (idx >= tokens.size() || tokens.get(idx).tainted || tokens.get(idx).text.isBlank()) {
                    throw new Violation(line, "FROM flag --platform is not allowed");
                }
                platform = tokens.get(idx).text;
            }
            idx++;
        }
        if (idx >= tokens.size()) {
            throw new Violation(line, "FROM image is not allowed");
        }
        Tok imageTok = tokens.get(idx);
        if (imageTok.tainted) {
            throw new Violation(line, "FROM image is not allowed");
        }
        String image;
        try {
            image = ImageAdmission.admit(imageTok.text);
        } catch (IllegalArgumentException e) {
            throw new Violation(line, "FROM image is not allowed");
        }
        rejectInternalImage(line, image);
        idx++;
        if (idx < tokens.size() && tokens.get(idx).text.equalsIgnoreCase("AS")) {
            if (idx + 1 >= tokens.size() || tokens.get(idx + 1).tainted || tokens.get(idx + 1).text.isBlank()) {
                throw new Violation(line, "FROM stage alias is not allowed");
            }
            String alias = tokens.get(idx + 1).text;
            if (alias.indexOf('/') >= 0 || alias.indexOf(':') >= 0 || alias.startsWith("-")) {
                throw new Violation(line, "FROM stage alias is not allowed");
            }
            return new FromRef(image, alias, platform);
        }
        return new FromRef(image, null, platform);
    }

    private static void parseRun(List<Tok> tokens, int line) {
        // Exec form has no RUN flags. JSON contents are the command, not flags.
        if (tokens.size() > 1 && tokens.get(1).text.startsWith("[")) {
            return;
        }
        int idx = 1;
        while (idx < tokens.size()) {
            Tok tok = tokens.get(idx);
            String token = tok.text;
            if ("--".equals(token)) {
                return;
            }
            if (!token.startsWith("-")) {
                return;
            }
            if (tok.tainted) {
                throw new Violation(line, "RUN flag " + bound(token) + " is not allowed");
            }
            String name = token;
            String inline = null;
            int eq = token.indexOf('=');
            if (eq >= 0) {
                name = token.substring(0, eq);
                inline = token.substring(eq + 1);
            }
            if (!"--mount".equals(name)) {
                throw new Violation(line, "RUN flag " + bound(name) + " is not allowed");
            }
            String spec = inline;
            if (spec == null) {
                if (idx + 1 < tokens.size() && !tokens.get(idx + 1).text.startsWith("-")) {
                    Tok next = tokens.get(++idx);
                    if (next.tainted) {
                        throw new Violation(line, "RUN flag --mount is not allowed");
                    }
                    spec = next.text;
                } else {
                    throw new Violation(line, "RUN --mount is missing its spec");
                }
            }
            checkMount(line, spec);
            idx++;
        }
    }

    private static void parseCopy(List<Tok> tokens, int line, StageBook stages) {
        int idx = 1;
        while (idx < tokens.size()) {
            Tok tok = tokens.get(idx);
            String token = tok.text;
            if ("--".equals(token)) {
                return;
            }
            if (!token.startsWith("-")) {
                return;
            }
            if (tok.tainted) {
                throw new Violation(line, "COPY flag " + bound(token) + " is not allowed");
            }
            String name = token;
            String inline = null;
            int eq = token.indexOf('=');
            if (eq >= 0) {
                name = token.substring(0, eq);
                inline = token.substring(eq + 1);
            }
            if (!COPY_FLAGS.contains(name)) {
                throw new Violation(line, "COPY flag " + bound(name) + " is not allowed");
            }
            if ("--from".equals(name)) {
                String ref = inline;
                if (ref == null) {
                    if (idx + 1 < tokens.size() && !tokens.get(idx + 1).text.startsWith("-")) {
                        Tok next = tokens.get(++idx);
                        if (next.tainted) {
                            throw new Violation(line, "COPY --from is not allowed");
                        }
                        ref = next.text;
                    } else {
                        throw new Violation(line, "COPY --from is not allowed");
                    }
                }
                checkCopyFrom(line, ref, stages);
            }
            idx++;
        }
    }

    private static void checkCopyFrom(int line, String ref, StageBook stages) {
        if (ref == null || ref.isBlank()) {
            throw new Violation(line, "COPY --from is not allowed");
        }
        rejectInternalImage(line, ref);
        if (ref.chars().allMatch(Character::isDigit)) {
            int index;
            try {
                index = Integer.parseInt(ref);
            } catch (NumberFormatException e) {
                throw new Violation(line, "COPY --from " + bound(ref) + " is not allowed");
            }
            if (!stages.priorIndex(index)) {
                throw new Violation(line, "COPY --from " + bound(ref) + " is not allowed");
            }
            return;
        }
        if (!stages.priorAlias(ref)) {
            throw new Violation(line, "COPY --from " + bound(ref) + " is not allowed");
        }
    }

    private static void rejectInternalImage(int line, String image) {
        String lower = image.toLowerCase(Locale.ROOT);
        if (lower.startsWith("sq-local/") || lower.contains("/sq-local/")
                || lower.startsWith("localhost/") || lower.startsWith("localhost:")) {
            throw new Violation(line, "image " + bound(image) + " is not allowed");
        }
    }

    private static void checkMount(int line, String spec) {
        String type = null;
        for (String opt : splitOptions(spec)) {
            int eq = opt.indexOf('=');
            String key = (eq < 0 ? opt : opt.substring(0, eq)).trim().toLowerCase(Locale.ROOT);
            String value = eq < 0 ? "" : opt.substring(eq + 1).trim();
            if (key.isEmpty() || !MOUNT_KEYS.contains(key)) {
                throw new Violation(line, "RUN --mount key " + bound(key) + " is not allowed");
            }
            if ("type".equals(key)) {
                type = value.toLowerCase(Locale.ROOT);
            }
        }
        if (!"cache".equals(type) && !"tmpfs".equals(type)) {
            throw new Violation(line, "RUN --mount type " + bound(type == null ? "" : type) + " is not allowed");
        }
    }

    private static List<String> splitOptions(String spec) {
        List<String> opts = new ArrayList<>();
        StringBuilder cur = new StringBuilder();
        char quote = 0;
        for (int i = 0; i < spec.length(); i++) {
            char c = spec.charAt(i);
            if (quote != 0) {
                if (c == quote) {
                    quote = 0;
                }
                cur.append(c);
                continue;
            }
            if (c == '\'' || c == '"') {
                quote = c;
                cur.append(c);
                continue;
            }
            if (c == ',') {
                opts.add(cur.toString());
                cur.setLength(0);
                continue;
            }
            cur.append(c);
        }
        if (!cur.isEmpty()) {
            opts.add(cur.toString());
        }
        return opts;
    }

    private static List<Tok> tokens(String instruction, int line) {
        List<Tok> out = new ArrayList<>();
        int i = 0;
        int n = instruction.length();
        while (i < n) {
            while (i < n && Character.isWhitespace(instruction.charAt(i))) {
                i++;
            }
            if (i >= n) {
                break;
            }
            StringBuilder sb = new StringBuilder();
            char quote = 0;
            boolean tainted = false;
            while (i < n) {
                char c = instruction.charAt(i);
                if (quote != 0) {
                    if (c == quote) {
                        quote = 0;
                        i++;
                        continue;
                    }
                    if (c == '\\' || c == '$' || c == '\'' || c == '"') {
                        tainted = true;
                    }
                    sb.append(c);
                    i++;
                    continue;
                }
                if (c == '\'' || c == '"') {
                    // Quotes are not part of the token, so a quoted flag is still a flag.
                    tainted = true;
                    quote = c;
                    i++;
                    continue;
                }
                if (c == '\\' || c == '$') {
                    tainted = true;
                }
                if (Character.isWhitespace(c)) {
                    break;
                }
                sb.append(c);
                i++;
            }
            if (quote != 0) {
                throw new Violation(line, "unterminated quote");
            }
            if (!sb.isEmpty()) {
                out.add(new Tok(sb.toString(), tainted));
            }
        }
        return out;
    }

    /** Heredoc redirects outside quotes. Body lines must not be parsed as instructions. */
    private static List<Here> findHeredocs(String instruction, int line) {
        List<Here> found = new ArrayList<>();
        int i = 0;
        int n = instruction.length();
        while (i < n) {
            char c = instruction.charAt(i);
            if (c == '\'' || c == '"') {
                int end = instruction.indexOf(c, i + 1);
                if (end < 0) {
                    break;
                }
                i = end + 1;
                continue;
            }
            if (c == '<' && i + 1 < n && instruction.charAt(i + 1) == '<') {
                i += 2;
                boolean strip = false;
                if (i < n && instruction.charAt(i) == '-') {
                    strip = true;
                    i++;
                }
                while (i < n && Character.isWhitespace(instruction.charAt(i))) {
                    i++;
                }
                if (i >= n) {
                    throw new Violation(line, "invalid heredoc");
                }
                char q = instruction.charAt(i);
                String word;
                if (q == '\'' || q == '"') {
                    int end = instruction.indexOf(q, i + 1);
                    if (end < 0) {
                        throw new Violation(line, "invalid heredoc");
                    }
                    word = instruction.substring(i + 1, end);
                    i = end + 1;
                } else {
                    int start = i;
                    while (i < n && !Character.isWhitespace(instruction.charAt(i)) && instruction.charAt(i) != '<') {
                        i++;
                    }
                    word = instruction.substring(start, i);
                }
                if (word.isEmpty()) {
                    throw new Violation(line, "invalid heredoc");
                }
                found.add(new Here(word, strip, line));
                continue;
            }
            i++;
        }
        return found;
    }

    private static boolean continues(String rawLine, char escape) {
        return continuationPrefixEnd(rawLine, escape) >= 0;
    }

    /**
     * Index of the trailing continuation {@code escape} after stripping trailing spaces and tabs,
     * or {@code -1} when {@code rawLine} does not continue onto the next physical line.
     */
    private static int continuationPrefixEnd(String rawLine, char escape) {
        int end = rawLine.length();
        while (end > 0 && (rawLine.charAt(end - 1) == ' ' || rawLine.charAt(end - 1) == '\t')) {
            end--;
        }
        int count = 0;
        for (int k = end - 1; k >= 0 && rawLine.charAt(k) == escape; k--) {
            count++;
        }
        return (count % 2) == 1 ? end - 1 : -1;
    }

    private static boolean isComment(String text) {
        int i = 0;
        while (i < text.length() && Character.isWhitespace(text.charAt(i))) {
            i++;
        }
        return i < text.length() && text.charAt(i) == '#';
    }

    private static boolean isDirective(String text) {
        String body = text.trim().substring(1).trim();
        int eq = body.indexOf('=');
        if (eq <= 0) {
            return false;
        }
        String key = body.substring(0, eq).trim();
        if (key.isEmpty()) {
            return false;
        }
        for (int i = 0; i < key.length(); i++) {
            char c = key.charAt(i);
            if (!Character.isLetterOrDigit(c) && c != '-') {
                return false;
            }
        }
        return true;
    }

    private static String stripTabs(String text) {
        int i = 0;
        while (i < text.length() && text.charAt(i) == '\t') {
            i++;
        }
        return text.substring(i);
    }

    private static String bound(String value) {
        if (value == null) {
            return "";
        }
        String trimmed = value.length() > 64 ? value.substring(0, 64) : value;
        return trimmed.replace('\n', ' ').replace('\r', ' ');
    }

    private record Phys(int number, String text) {
    }

    private record Here(String word, boolean stripTabs, int openLine) {
    }

    /** One lexer token. {@code tainted} means the raw text contained a quote, backslash, or {@code $}. */
    private record Tok(String text, boolean tainted) {
    }

    /**
     * Stages opened by {@code FROM} in this file. An alias becomes usable by {@code COPY --from}
     * only after a later {@code FROM} starts the next stage.
     */
    private static final class StageBook {
        private final List<String> priorAliases = new ArrayList<>();
        private int count;
        private String currentAlias;

        void open(String alias) {
            if (count > 0 && currentAlias != null && !currentAlias.isBlank()) {
                priorAliases.add(currentAlias);
            }
            count++;
            currentAlias = alias;
        }

        boolean priorAlias(String ref) {
            for (String alias : priorAliases) {
                if (alias.equals(ref)) {
                    return true;
                }
            }
            return false;
        }

        /** {@code true} when {@code ref} names a stage this file has already opened, including the current one. */
        boolean earlierStage(String ref) {
            if (ref == null || ref.isBlank()) {
                return false;
            }
            if (currentAlias != null && currentAlias.equals(ref)) {
                return true;
            }
            if (priorAlias(ref)) {
                return true;
            }
            if (ref.length() > 1 && ref.charAt(0) == '0') {
                return false;
            }
            if (!ref.chars().allMatch(Character::isDigit)) {
                return false;
            }
            try {
                int index = Integer.parseInt(ref);
                return index >= 0 && index < count;
            } catch (NumberFormatException e) {
                return false;
            }
        }

        boolean priorIndex(int index) {
            return index >= 0 && index < count - 1;
        }
    }
}
