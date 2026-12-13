package com.studioquack.sqs.persistence;

import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;

/**
 * Rewrites unprefixed plaintext in the sealed text columns to {@code sqenc:v2:} once the seal key
 * is installed. A missing key or a failed rewrite is logged and does not stop startup.
 */
@Slf4j
@Component
public class SqencColumnMigration {

    private static final String[][] COLUMNS = {
            {"sandbox_log", "applied_inputs_json"},
            {"sandbox_log", "unknown_input_parameters_json"},
            {"conversation_message", "thinking_json"}
    };

    private final JdbcTemplate jdbc;
    private final Object lock = new Object();
    private volatile boolean completed;

    public SqencColumnMigration(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
        SqencV2Seal.onInstalled(this::onSealKeyAvailable);
    }

    @EventListener(ApplicationReadyEvent.class)
    public void onApplicationReady() {
        migrate();
    }

    /** Runs again when the seal key is installed after enrolment. */
    public void onSealKeyAvailable() {
        migrate();
    }

    public int migrate() {
        synchronized (lock) {
            if (completed) {
                return 0;
            }
            if (!SqencV2Seal.enabled()) {
                log.warn("sqenc column migration deferred: seal key is not enrolled");
                return 0;
            }
            try {
                int rewritten = 0;
                for (String[] column : COLUMNS) {
                    rewritten += rewrite(column[0], column[1]);
                }
                completed = true;
                if (rewritten > 0) {
                    log.info("sqenc column migration sealed {} legacy value(s)", rewritten);
                }
                return rewritten;
            } catch (Exception ex) {
                log.warn("sqenc column migration failed: {}", ex.toString());
                return 0;
            }
        }
    }

    private int rewrite(String table, String column) {
        String select = "select id, " + column + " from " + table
                + " where " + column + " is not null and " + column + " not like 'sqenc:v2:%'";
        List<String[]> pending = new ArrayList<>();
        jdbc.query(select, rs -> {
            String id = rs.getString(1);
            String plain = rs.getString(2);
            if (id == null || plain == null || plain.isBlank() || plain.startsWith(SqencV2Seal.PREFIX)) {
                return;
            }
            pending.add(new String[] {id, plain});
        });
        int rewritten = 0;
        for (String[] row : pending) {
            String sealed = SqencV2Seal.seal(row[1], table + "|" + row[0] + "|" + column);
            if (sealed == null || !sealed.startsWith(SqencV2Seal.PREFIX)) {
                continue;
            }
            rewritten += jdbc.update("update " + table + " set " + column + " = ? where id = ?", sealed, row[0]);
        }
        return rewritten;
    }
}
