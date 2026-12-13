package com.studioquack.sqs.persistence;

import com.studioquack.sqs.execution.crypto.ExecutionContextCrypto;
import com.studioquack.sqs.execution.crypto.OsKeychainContextKeyProvider;
import com.studioquack.sqs.maintenance.CloudInitCustomDataShredder;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Component;

/**
 * Runs once enrolment succeeds: scrubs VM provisioning files and seals leftover plaintext columns.
 */
@Slf4j
@Component
public class PostEnrollmentMaintenance {

    private final ObjectProvider<OsKeychainContextKeyProvider> keys;
    private final ObjectProvider<ExecutionContextCrypto> crypto;
    private final ObjectProvider<SqencColumnMigration> migration;
    private final ObjectProvider<CloudInitCustomDataShredder> shredder;

    public PostEnrollmentMaintenance(ObjectProvider<OsKeychainContextKeyProvider> keys,
                                     ObjectProvider<ExecutionContextCrypto> crypto,
                                     ObjectProvider<SqencColumnMigration> migration,
                                     ObjectProvider<CloudInitCustomDataShredder> shredder) {
        this.keys = keys;
        this.crypto = crypto;
        this.migration = migration;
        this.shredder = shredder;
    }

    public void afterEnrollment(String bearer) {
        CloudInitCustomDataShredder files = shredder.getIfAvailable();
        if (files != null) {
            try {
                files.shredAfterEnrollment(bearer);
            } catch (Exception ex) {
                log.warn("provisioning files were not scrubbed: {}", ex.toString());
            }
        }
        try {
            if (!SqencV2Seal.enabled()) {
                OsKeychainContextKeyProvider provider = keys.getIfAvailable();
                if (provider != null) {
                    provider.clearNegativeCache();
                }
                ExecutionContextCrypto contextCrypto = crypto.getIfAvailable();
                if (contextCrypto != null) {
                    try {
                        contextCrypto.init();
                    } catch (Exception ex) {
                        log.warn("seal key is not enrolled: {}", ex.toString());
                    }
                }
            }
            SqencColumnMigration columns = migration.getIfAvailable();
            if (columns != null) {
                columns.onSealKeyAvailable();
            }
        } catch (Exception ex) {
            log.warn("sqenc column migration failed: {}", ex.toString());
        }
    }
}
