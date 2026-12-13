package com.studioquack.sqs.persistence;

import jakarta.persistence.AttributeConverter;
import jakarta.persistence.Converter;

/**
 * Seals one text column with {@link SqencV2Seal}. The associated data is {@code table|id|column}
 * when an entity listener has bound the row id, otherwise {@code table|column}.
 */
public abstract class SqencV2Converter implements AttributeConverter<String, String> {

    private final String table;
    private final String column;

    protected SqencV2Converter(String table, String column) {
        this.table = table;
        this.column = column;
    }

    @Override
    public String convertToDatabaseColumn(String attribute) {
        return SqencV2Seal.seal(attribute, SqencV2Aad.aad(table, column));
    }

    @Override
    public String convertToEntityAttribute(String dbData) {
        return SqencV2Seal.open(dbData);
    }

    @Converter
    public static final class DeployedScriptBody extends SqencV2Converter {
        public DeployedScriptBody() {
            super("deployed_script", "script");
        }
    }

    @Converter
    public static final class ConversationContent extends SqencV2Converter {
        public ConversationContent() {
            super("conversation_message", "content");
        }
    }

    @Converter
    public static final class ConversationAttachments extends SqencV2Converter {
        public ConversationAttachments() {
            super("conversation_message", "attachments_json");
        }
    }

    @Converter
    public static final class SandboxStdout extends SqencV2Converter {
        public SandboxStdout() {
            super("sandbox_log", "stdout");
        }
    }

    @Converter
    public static final class SandboxStderr extends SqencV2Converter {
        public SandboxStderr() {
            super("sandbox_log", "stderr");
        }
    }

    @Converter
    public static final class SandboxInput extends SqencV2Converter {
        public SandboxInput() {
            super("sandbox_log", "input_json");
        }
    }

    @Converter
    public static final class SandboxOutput extends SqencV2Converter {
        public SandboxOutput() {
            super("sandbox_log", "output_json");
        }
    }

    @Converter
    public static final class SandboxError extends SqencV2Converter {
        public SandboxError() {
            super("sandbox_log", "error_message");
        }
    }

    @Converter
    public static final class SandboxAppliedInputs extends SqencV2Converter {
        public SandboxAppliedInputs() {
            super("sandbox_log", "applied_inputs_json");
        }
    }

    @Converter
    public static final class SandboxUnknownInputs extends SqencV2Converter {
        public SandboxUnknownInputs() {
            super("sandbox_log", "unknown_input_parameters_json");
        }
    }

    @Converter
    public static final class ConversationThinking extends SqencV2Converter {
        public ConversationThinking() {
            super("conversation_message", "thinking_json");
        }
    }
}
