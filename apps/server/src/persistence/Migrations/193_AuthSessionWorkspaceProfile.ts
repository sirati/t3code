import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;

  const sessionColumns = yield* sql<{ readonly name: string }>`PRAGMA table_info(auth_sessions)`;
  if (!sessionColumns.some((column) => column.name === "workspace_profile_id")) {
    yield* sql`ALTER TABLE auth_sessions ADD COLUMN workspace_profile_id TEXT`;
  }

  const deviceColumns = yield* sql<{
    readonly name: string;
  }>`PRAGMA table_info(auth_connect_devices)`;
  if (!deviceColumns.some((column) => column.name === "workspace_profile_id")) {
    yield* sql`ALTER TABLE auth_connect_devices ADD COLUMN workspace_profile_id TEXT`;
  }
});
