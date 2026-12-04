package com.studioquack.sqs.persistence;

import com.studioquack.sqs.command.store.DeployedScriptEntity;
import com.studioquack.sqs.conversation.ConversationMessageEntity;
import com.studioquack.sqs.status.log.SandboxLogEntity;
import jakarta.persistence.PostPersist;
import jakarta.persistence.PostUpdate;
import jakarta.persistence.PrePersist;
import jakarta.persistence.PreUpdate;

/**
 * Binds the row id before a flush so {@link SqencV2Converter} can include it in the seal's
 * associated data.
 */
public class SqencV2EntityListener {

    @PrePersist
    @PreUpdate
    public void bind(Object entity) {
        if (entity instanceof DeployedScriptEntity row) {
            SqencV2Aad.bind("deployed_script", row.getId());
        } else if (entity instanceof ConversationMessageEntity row) {
            SqencV2Aad.bind("conversation_message", row.getId());
        } else if (entity instanceof SandboxLogEntity row) {
            SqencV2Aad.bind("sandbox_log", row.getId());
        }
    }

    @PostPersist
    @PostUpdate
    public void clear(Object entity) {
        SqencV2Aad.clear();
    }
}
