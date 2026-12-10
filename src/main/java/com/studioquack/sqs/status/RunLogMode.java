package com.studioquack.sqs.status;

/**
 * Per-run policy that decides how a run's per-node sandbox logs reach the control plane.
 * Designer runs stream live rows; production runs keep payloads local and ship metadata only.
 */
public enum RunLogMode {

    /** Designer Run: live mirror plus a local sealed row. */
    DESIGNER_STREAM,

    /** Production run: local sealed row, metadata JSON on the wire. */
    METADATA_ONLY
}
