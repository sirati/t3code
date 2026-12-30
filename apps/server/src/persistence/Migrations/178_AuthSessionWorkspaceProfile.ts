import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`ALTER TABLE auth_sessions ADD COLUMN workspace_profile_id TEXT`;
  yield* sql`ALTER TABLE auth_connect_devices ADD COLUMN workspace_profile_id TEXT`;
});
