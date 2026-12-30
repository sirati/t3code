import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;

  // Prune legacy pre-Wave-6 rows for non-listed subthreads (matching WorkspaceProfileStore.listedThreadSql)
  // and orphaned thread_ids no longer present in orchestration_v2_projection_threads.
  yield* sql`
    DELETE FROM thread_workspace_state
    WHERE NOT EXISTS (
      SELECT 1
      FROM orchestration_v2_projection_threads t
      WHERE t.thread_id = thread_workspace_state.thread_id
        AND (
          CASE
            WHEN json_valid(t.payload_json) THEN
              json_extract(t.payload_json, '$.lineage.relationshipToParent') IS NOT 'subagent'
              AND json_extract(t.payload_json, '$.lineage.sideChat') IS NOT 1
              AND json_extract(t.payload_json, '$.lineage.workflowStep') IS NOT 1
              AND json_extract(t.payload_json, '$.delegatedFrom') IS NULL
            ELSE 1
          END
        ) = 1
    )
  `;
});
