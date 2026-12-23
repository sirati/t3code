import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;

  yield* sql`
    CREATE TABLE IF NOT EXISTS thread_workspace_state (
      thread_id TEXT NOT NULL,
      workspace_id TEXT NOT NULL,
      seen_at TEXT NOT NULL,
      last_sent_at TEXT,
      settled_at TEXT,
      archived_at TEXT,
      pinned_at TEXT,
      group_json TEXT,
      PRIMARY KEY (thread_id, workspace_id)
    )
  `;

  yield* sql`
    CREATE INDEX IF NOT EXISTS idx_thread_workspace_state_workspace_id
    ON thread_workspace_state (workspace_id)
  `;

  yield* sql`
    CREATE INDEX IF NOT EXISTS idx_thread_workspace_state_thread_id
    ON thread_workspace_state (thread_id)
  `;
});
