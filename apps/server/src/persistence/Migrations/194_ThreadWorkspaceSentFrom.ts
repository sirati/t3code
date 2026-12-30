import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;

  const columns = yield* sql<{ readonly name: string }>`PRAGMA table_info(thread_workspace_state)`;
  if (!columns.some((column) => column.name === "sent_from_workspace_id")) {
    yield* sql`ALTER TABLE thread_workspace_state ADD COLUMN sent_from_workspace_id TEXT`;
  }
});
