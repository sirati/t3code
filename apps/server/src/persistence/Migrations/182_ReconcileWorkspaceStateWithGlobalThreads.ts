import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;

  // 1. Remove workspace state rows belonging to soft-deleted threads.
  yield* sql`
    DELETE FROM thread_workspace_state
    WHERE EXISTS (
      SELECT 1
      FROM orchestration_v2_projection_threads t
      WHERE t.thread_id = thread_workspace_state.thread_id
        AND t.deleted_at IS NOT NULL
    )
  `;

  // 2. Propagate global archive state onto workspace rows and clear stale pin/sent-from state.
  yield* sql`
    UPDATE thread_workspace_state
    SET
      archived_at = COALESCE(
        archived_at,
        (
          SELECT t.archived_at
          FROM orchestration_v2_projection_threads t
          WHERE t.thread_id = thread_workspace_state.thread_id
        )
      ),
      pinned_at = NULL,
      sent_from_workspace_id = NULL
    WHERE (archived_at IS NULL OR pinned_at IS NOT NULL OR sent_from_workspace_id IS NOT NULL)
      AND EXISTS (
        SELECT 1
        FROM orchestration_v2_projection_threads t
        WHERE t.thread_id = thread_workspace_state.thread_id
          AND t.deleted_at IS NULL
          AND t.archived_at IS NOT NULL
      )
  `;

  // 3. Unarchive threads that are globally unarchived yet have every workspace row archived
  // (preserving partial per-workspace archive where at least one row is already unarchived).
  yield* sql`
    UPDATE thread_workspace_state
    SET
      archived_at = NULL,
      sent_from_workspace_id = NULL
    WHERE archived_at IS NOT NULL
      AND thread_id IN (
        SELECT s.thread_id
        FROM thread_workspace_state s
        INNER JOIN orchestration_v2_projection_threads t
          ON t.thread_id = s.thread_id
        WHERE t.deleted_at IS NULL
          AND t.archived_at IS NULL
        GROUP BY s.thread_id
        HAVING COUNT(*) > 0
           AND SUM(CASE WHEN s.archived_at IS NULL THEN 1 ELSE 0 END) = 0
      )
  `;

  // 4. Propagate global settlement onto non-archived workspace rows while preserving existing timestamps.
  yield* sql`
    UPDATE thread_workspace_state
    SET
      settled_at = COALESCE(
        settled_at,
        (
          SELECT COALESCE(
            json_extract(t.payload_json, '$.settledAt'),
            json_extract(t.payload_json, '$.updatedAt'),
            t.updated_at
          )
          FROM orchestration_v2_projection_threads t
          WHERE t.thread_id = thread_workspace_state.thread_id
            AND json_valid(t.payload_json)
        ),
        seen_at
      ),
      pinned_at = NULL,
      sent_from_workspace_id = NULL
    WHERE archived_at IS NULL
      AND (settled_at IS NULL OR pinned_at IS NOT NULL OR sent_from_workspace_id IS NOT NULL)
      AND EXISTS (
        SELECT 1
        FROM orchestration_v2_projection_threads t
        WHERE t.thread_id = thread_workspace_state.thread_id
          AND t.deleted_at IS NULL
          AND t.archived_at IS NULL
          AND json_valid(t.payload_json)
          AND json_extract(t.payload_json, '$.settledOverride') = 'settled'
      )
  `;

  // 5. Unsettle threads that are globally unsettled yet have every non-archived workspace row
  // settled (preserving legitimate partial per-workspace settle where at least one row is unsettled).
  yield* sql`
    UPDATE thread_workspace_state
    SET settled_at = NULL
    WHERE archived_at IS NULL
      AND settled_at IS NOT NULL
      AND thread_id IN (
        SELECT s.thread_id
        FROM thread_workspace_state s
        INNER JOIN orchestration_v2_projection_threads t
          ON t.thread_id = s.thread_id
        WHERE s.archived_at IS NULL
          AND t.deleted_at IS NULL
          AND t.archived_at IS NULL
          AND json_valid(t.payload_json)
          AND COALESCE(json_extract(t.payload_json, '$.settledOverride'), '') != 'settled'
        GROUP BY s.thread_id
        HAVING COUNT(*) > 0
           AND SUM(CASE WHEN s.settled_at IS NULL THEN 1 ELSE 0 END) = 0
      )
  `;
});
