import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;

  // Normalize pre-Wave-13 implicit job forks from archived side-chat/fork rows into settled subagents.
  yield* sql`
    UPDATE orchestration_v2_projection_threads
    SET
      archived_at = NULL,
      title = CASE
        WHEN substr(title, 1, 7) = '[Fork] ' THEN '[Task] ' || substr(title, 8)
        ELSE title
      END,
      payload_json = json_remove(
        json_set(
          payload_json,
          '$.lineage.relationshipToParent', 'subagent',
          '$.archivedAt', NULL,
          '$.settledAt', COALESCE(json_extract(payload_json, '$.settledAt'), archived_at, updated_at),
          '$.settledOverride', 'settled',
          '$.title', CASE
            WHEN substr(COALESCE(json_extract(payload_json, '$.title'), title), 1, 7) = '[Fork] '
              THEN '[Task] ' || substr(COALESCE(json_extract(payload_json, '$.title'), title), 8)
            ELSE COALESCE(json_extract(payload_json, '$.title'), title)
          END
        ),
        '$.lineage.sideChat'
      )
    WHERE deleted_at IS NULL
      AND json_valid(payload_json)
      AND (
        LOWER(thread_id) LIKE 'fork-send:%'
        OR LOWER(thread_id) LIKE 'agent-city:fork-loop:%'
        OR LOWER(thread_id) LIKE 'postbox-triage:%'
        OR LOWER(thread_id) LIKE 'postbox-escalation:%'
        OR LOWER(thread_id) LIKE 't3-reminder-fork:%'
        OR LOWER(thread_id) LIKE 't3-verifier:%'
      )
      AND (
        archived_at IS NOT NULL
        OR json_extract(payload_json, '$.archivedAt') IS NOT NULL
        OR json_extract(payload_json, '$.lineage.relationshipToParent') = 'fork'
        OR json_extract(payload_json, '$.lineage.sideChat') = 1
      )
  `;

  yield* sql`
    DELETE FROM thread_workspace_state
    WHERE LOWER(thread_id) LIKE 'fork-send:%'
       OR LOWER(thread_id) LIKE 'agent-city:fork-loop:%'
       OR LOWER(thread_id) LIKE 'postbox-triage:%'
       OR LOWER(thread_id) LIKE 'postbox-escalation:%'
       OR LOWER(thread_id) LIKE 't3-reminder-fork:%'
       OR LOWER(thread_id) LIKE 't3-verifier:%'
  `;
});
