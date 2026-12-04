package com.studioquack.sqs.security;

import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.junit.AnalyzeClasses;
import com.tngtech.archunit.junit.ArchTest;
import com.tngtech.archunit.lang.ArchRule;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.ObjectInputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Compile-time bans for native deserialization, shell-string process launch, and weak algorithms.
 * Explicit argv launch through {@code CliRunner} stays allowed.
 */
@AnalyzeClasses(packages = "com.studioquack", importOptions = ImportOption.DoNotIncludeTests.class)
class SecurityInvariantsArchTest {

    @ArchTest
    static final ArchRule no_object_input_stream = noClasses()
            .should().dependOnClassesThat().haveFullyQualifiedName(ObjectInputStream.class.getName());

    @ArchTest
    static final ArchRule no_jackson_default_typing = noClasses()
            .should().callMethodWhere(com.tngtech.archunit.core.domain.JavaCall.Predicates.target(
                    com.tngtech.archunit.core.domain.properties.HasName.Predicates.name("enableDefaultTyping")
                            .or(com.tngtech.archunit.core.domain.properties.HasName.Predicates.name("activateDefaultTyping"))));

    @ArchTest
    static final ArchRule no_runtime_exec_string = noClasses()
            .should().callMethod(Runtime.class, "exec", String.class);

    @ArchTest
    static final ArchRule no_runtime_exec_string_env = noClasses()
            .should().callMethod(Runtime.class, "exec", String.class, String[].class);

    @ArchTest
    static final ArchRule no_runtime_exec_string_env_dir = noClasses()
            .should().callMethod(Runtime.class, "exec", String.class, String[].class, java.io.File.class);

    @ArchTest
    static final ArchRule no_runtime_exec_array = noClasses()
            .should().callMethod(Runtime.class, "exec", String[].class);

    @ArchTest
    static final ArchRule no_runtime_exec_array_env = noClasses()
            .should().callMethod(Runtime.class, "exec", String[].class, String[].class);

    @ArchTest
    static final ArchRule no_runtime_exec_array_env_dir = noClasses()
            .should().callMethod(Runtime.class, "exec", String[].class, String[].class, java.io.File.class);

    private static final Pattern WEAK_ALGORITHM = Pattern.compile(
            "getInstance\\(\\s*\"(?:MD5|SHA-1|SHA1|DES|DESede|RC4|AES/ECB[^\"]*|RC2|PKCS1Padding)\"\\s*[,)]");

    @Test
    void productionSourcesRejectWeakAlgorithms() throws IOException {
        Path root = Path.of("src/main/java");
        assertTrue(Files.isDirectory(root), "src/main/java must be the surefire working directory");
        List<String> hits = new ArrayList<>();
        try (Stream<Path> walk = Files.walk(root)) {
            walk.filter(path -> path.toString().endsWith(".java")).forEach(path -> {
                String text;
                try {
                    text = Files.readString(path);
                } catch (IOException e) {
                    throw new IllegalStateException(path.toString(), e);
                }
                if (WEAK_ALGORITHM.matcher(text).find()
                        || text.contains("ObjectInputStream")
                        || text.contains("enableDefaultTyping")
                        || text.contains("activateDefaultTyping")
                        || text.contains("Runtime.getRuntime().exec")) {
                    hits.add(path.toString());
                }
            });
        }
        assertTrue(hits.isEmpty(), "forbidden primitive in production sources: " + hits);
    }
}
