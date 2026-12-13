package com.studioquack.sqs.persistence;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Legacy plaintext columns are sealed on startup once the seal key is installed. */
class SqencColumnMigrationTest {

    private Connection connection;
    private JdbcTemplate jdbc;
    private SqencColumnMigration migration;

    @BeforeEach
    void schema() throws Exception {
        SqencV2Seal.onInstalled(null);
        SqencV2Seal.install(null);
        connection = DriverManager.getConnection(
                "jdbc:h2:mem:sqenc-col-mig-" + System.nanoTime() + ";DB_CLOSE_DELAY=-1");
        jdbc = new JdbcTemplate(new SingleConnectionDataSource(connection, true));
        jdbc.execute("""
                create table sandbox_log (
                  id varchar(64) primary key,
                  workflow_execution_id varchar(128) not null,
                  node_id varchar(128) not null,
                  status varchar(32) not null,
                  applied_inputs_json clob,
                  unknown_input_parameters_json clob,
                  cdate timestamp not null
                )
                """);
        jdbc.execute("""
                create table conversation_message (
                  id varchar(64) primary key,
                  conversation_id varchar(128) not null,
                  role varchar(32) not null,
                  thinking_json clob,
                  created_at timestamp not null
                )
                """);
        jdbc.update("insert into sandbox_log (id, workflow_execution_id, node_id, status, "
                        + "applied_inputs_json, unknown_input_parameters_json, cdate) "
                        + "values ('slog1','run','node','COMPLETED',?,?,current_timestamp)",
                "{\"a\":1}", "[\"dropped\"]");
        jdbc.update("insert into conversation_message (id, conversation_id, role, thinking_json, created_at) "
                        + "values ('m1','c1','assistant',?,current_timestamp)",
                "[{\"text\":\"think\"}]");
        migration = new SqencColumnMigration(jdbc);
    }

    @AfterEach
    void clear() throws Exception {
        SqencV2Seal.onInstalled(null);
        SqencV2Seal.install(null);
        if (connection != null) {
            connection.close();
        }
    }

    @Test
    void startupRewritesLegacyPlaintextOnceTheSealKeyIsInstalled() {
        migration.onApplicationReady();
        assertFalse(stored("sandbox_log", "applied_inputs_json", "slog1").startsWith("sqenc:v2:"));

        SqencV2Seal.install("0123456789abcdef".getBytes(StandardCharsets.UTF_8));

        assertTrue(stored("sandbox_log", "applied_inputs_json", "slog1").startsWith("sqenc:v2:"));
        assertTrue(stored("sandbox_log", "unknown_input_parameters_json", "slog1").startsWith("sqenc:v2:"));
        assertTrue(stored("conversation_message", "thinking_json", "m1").startsWith("sqenc:v2:"));
        assertEquals("{\"a\":1}", SqencV2Seal.open(
                stored("sandbox_log", "applied_inputs_json", "slog1"),
                "sandbox_log|slog1|applied_inputs_json"));
        assertEquals("[{\"text\":\"think\"}]", SqencV2Seal.open(
                stored("conversation_message", "thinking_json", "m1"),
                "conversation_message|m1|thinking_json"));
    }

    private String stored(String table, String column, String id) {
        return jdbc.queryForObject("select " + column + " from " + table + " where id = ?", String.class, id);
    }
}
