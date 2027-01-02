import type * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import type * as SqlClient from "effect/sql/SqlClient";

/** Names the row that holds the newest compaction whose earlier output is already gone. */
export const expiredOutputMark = (threadId: string) => `expired-output:${threadId}`;

/** CTE of threads whose history a live run fork, or a fork of it, still shows, or a pending merge-back reads. */
export const shownThreads = (sql: SqlClient.SqlClient) => sql`shown(thread_id) AS (
    SELECT CASE WHEN json_valid(payload_json)
      THEN json_extract(payload_json, '$.forkedFrom.threadId') END
    FROM orchestration_v2_projection_threads
    WHERE deleted_at IS NULL
      AND (CASE WHEN json_valid(payload_json)
        THEN json_extract(payload_json, '$.forkedFrom.type') END) = 'run'
    UNION
    SELECT transfer.source_thread_id
    FROM orchestration_v2_projection_context_transfers AS transfer
    JOIN orchestration_v2_projection_threads AS target
      ON target.thread_id = transfer.target_thread_id
    WHERE transfer.type = 'merge_back' AND transfer.status = 'pending'
      AND target.deleted_at IS NULL
    UNION
    SELECT CASE WHEN json_valid(fork.payload_json)
      THEN CASE WHEN json_extract(fork.payload_json, '$.forkedFrom.type') = 'run'
        THEN json_extract(fork.payload_json, '$.forkedFrom.threadId') END
      -- A damaged fork row no longer names its source, but the transfer that made the fork does.
      ELSE (
        SELECT transfer.source_thread_id
        FROM orchestration_v2_projection_context_transfers AS transfer
        WHERE transfer.type = 'fork' AND transfer.target_thread_id = fork.thread_id
      ) END
    FROM shown
    JOIN orchestration_v2_projection_threads AS fork ON fork.thread_id = shown.thread_id
  )`;

// FORK POLICY: Permanently disabled; never delete old tool calls, reasoning, or subagent steps.
// ON EVERY UPSTREAM MERGE: recheck if upstream promoted StepRetention/deleteOldToolCalls to default,
// renamed or bypassed the flag, or added another pruning path, and undo it.
export const makeStepRetention = (_sql: SqlClient.SqlClient) => {
  const disabled = () => Effect.succeed(0);
  return {
    deleteIdleSteps: (_now: DateTime.Utc, _betweenPages: Effect.Effect<void>) => disabled(),
    expireCompactedOutput: (_now: DateTime.Utc, _betweenPages: Effect.Effect<void>) => disabled(),
    deleteStepNodes: (_betweenPages: Effect.Effect<void>) => disabled(),
  };
};
