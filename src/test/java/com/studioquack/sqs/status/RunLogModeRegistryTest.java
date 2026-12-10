package com.studioquack.sqs.status;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class RunLogModeRegistryTest {

    @Test
    void registerIfAbsent_firstWriterWins() {
        RunLogModeRegistry registry = new RunLogModeRegistry();
        assertThat(registry.registerIfAbsent("run-1", RunLogMode.DESIGNER_STREAM)).isTrue();
        assertThat(registry.registerIfAbsent("run-1", RunLogMode.METADATA_ONLY)).isFalse();
        assertThat(registry.modeOf("run-1")).isEqualTo(RunLogMode.DESIGNER_STREAM);
    }

    @Test
    void unknownRun_failsClosedToMetadataOnly() {
        RunLogModeRegistry registry = new RunLogModeRegistry();
        assertThat(registry.modeOf("missing")).isEqualTo(RunLogMode.METADATA_ONLY);
        assertThat(registry.isMetadataOnly("missing")).isTrue();
        assertThat(registry.isDesignerStream("missing")).isFalse();
        assertThat(registry.isIntegrityProbe("missing")).isFalse();
    }

    @Test
    void integrityProbe_tracksAndRemovesWithRun() {
        RunLogModeRegistry registry = new RunLogModeRegistry();
        registry.registerIfAbsent("probe-1", RunLogMode.METADATA_ONLY);
        registry.markIntegrityProbe("probe-1");
        assertThat(registry.isIntegrityProbe("probe-1")).isTrue();
        registry.remove("probe-1");
        assertThat(registry.isIntegrityProbe("probe-1")).isFalse();
        assertThat(registry.size()).isZero();
    }

    @Test
    void blankOrNull_isIgnored() {
        RunLogModeRegistry registry = new RunLogModeRegistry();
        assertThat(registry.registerIfAbsent(null, RunLogMode.METADATA_ONLY)).isFalse();
        assertThat(registry.registerIfAbsent("  ", RunLogMode.METADATA_ONLY)).isFalse();
        assertThat(registry.registerIfAbsent("run", null)).isFalse();
        assertThat(registry.size()).isZero();
    }
}
