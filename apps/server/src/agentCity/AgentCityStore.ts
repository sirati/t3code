import {
  AgentCityError,
  AgentCityId,
  type AgentCityPostboxRoute,
  AgentCityRole,
  type AgentCitySummary,
  type AgentCityWorker,
  IsoDateTime,
  type MailboxMessage,
  MailboxMessageId,
  MailboxTriageAction,
  ModelSelection,
  NonNegativeInt,
  PostboxId,
  ProjectId,
  RunId,
  ThreadId,
  TrimmedNonEmptyString,
} from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";

interface CityRow {
  readonly id: string;
  readonly name: string;
  readonly project_id: string;
  readonly root_thread_id: string;
  readonly triage_model_json: string | null;
  readonly created_at: string;
  readonly updated_at: string;
}

interface WorkerRow {
  readonly city_id: string;
  readonly role: string;
  readonly label: string;
  readonly thread_id: string;
  readonly parent_thread_id: string | null;
  readonly postbox_id: string | null;
  readonly created_at: string;
}

interface RouteRow {
  readonly postbox_id: string;
  readonly city_id: string | null;
  readonly from_role: string | null;
  readonly to_role: string | null;
  readonly to_thread_id: string;
  readonly base_thread_id: string | null;
  readonly enabled: number;
  readonly created_at: string;
}

interface MailboxRow {
  readonly id: string;
  readonly postbox_id: string;
  readonly city_id: string | null;
  readonly from_thread_id: string | null;
  readonly to_thread_id: string;
  readonly subject: string | null;
  readonly raw_body: string;
  readonly triage_action: string | null;
  readonly triage_summary: string | null;
  readonly triage_reason: string | null;
  readonly delivered_at: string | null;
  readonly delivered_run_id: string | null;
  readonly created_at: string;
}

const ModelSelectionJson = Schema.fromJsonString(ModelSelection);
const decodeModelSelectionJson = Schema.decodeUnknownOption(ModelSelectionJson);
const encodeModelSelectionJson = Schema.encodeSync(ModelSelectionJson);
const decodeRole = Schema.decodeUnknownSync(AgentCityRole);
const decodeTriageAction = Schema.decodeUnknownSync(MailboxTriageAction);

function parseModelSelectionJson(raw: string | null): ModelSelection | null {
  if (raw === null) return null;
  const decoded = decodeModelSelectionJson(raw);
  return decoded._tag === "Some" ? decoded.value : null;
}

function mapWorkerRow(row: WorkerRow): AgentCityWorker {
  return {
    role: decodeRole(row.role),
    label: TrimmedNonEmptyString.make(row.label),
    threadId: ThreadId.make(row.thread_id),
    parentThreadId: row.parent_thread_id === null ? null : ThreadId.make(row.parent_thread_id),
    ...(row.postbox_id === null ? {} : { postboxId: PostboxId.make(row.postbox_id) }),
    createdAt: IsoDateTime.make(row.created_at),
  };
}

function mapRouteRow(row: RouteRow): AgentCityPostboxRoute {
  return {
    postboxId: PostboxId.make(row.postbox_id),
    cityId: row.city_id === null ? null : AgentCityId.make(row.city_id),
    fromRole: row.from_role === null ? null : decodeRole(row.from_role),
    toRole: row.to_role === null ? null : decodeRole(row.to_role),
    toThreadId: ThreadId.make(row.to_thread_id),
    baseThreadId: row.base_thread_id === null ? null : ThreadId.make(row.base_thread_id),
    enabled: row.enabled !== 0,
    createdAt: IsoDateTime.make(row.created_at),
  };
}

function mapMailboxRow(row: MailboxRow): MailboxMessage {
  return {
    id: MailboxMessageId.make(row.id),
    postboxId: PostboxId.make(row.postbox_id),
    cityId: row.city_id === null ? null : AgentCityId.make(row.city_id),
    fromThreadId: row.from_thread_id === null ? null : ThreadId.make(row.from_thread_id),
    toThreadId: ThreadId.make(row.to_thread_id),
    subject: row.subject,
    rawBody: row.raw_body,
    triageAction: row.triage_action === null ? null : decodeTriageAction(row.triage_action),
    triageSummary: row.triage_summary,
    triageReason: row.triage_reason,
    deliveredAt: row.delivered_at === null ? null : IsoDateTime.make(row.delivered_at),
    deliveredRunId: row.delivered_run_id === null ? null : RunId.make(row.delivered_run_id),
    createdAt: IsoDateTime.make(row.created_at),
  };
}

const mapSqlError = (operation: string) => (error: unknown) =>
  new AgentCityError({
    code: "internal",
    message: `${operation}: ${error instanceof Error ? error.message : String(error)}`,
  });

export interface AgentCityStoreShape {
  readonly createCity: (input: {
    readonly id: AgentCityId;
    readonly name: string;
    readonly projectId: ProjectId;
    readonly rootThreadId: ThreadId;
    readonly triageModelSelection: ModelSelection | null;
    readonly now: IsoDateTime;
    readonly workers: ReadonlyArray<AgentCityWorker>;
    readonly routes: ReadonlyArray<AgentCityPostboxRoute>;
  }) => Effect.Effect<AgentCitySummary, AgentCityError>;
  readonly getCityById: (id: AgentCityId) => Effect.Effect<AgentCitySummary | null, AgentCityError>;
  readonly getCityByThreadId: (
    threadId: ThreadId,
  ) => Effect.Effect<AgentCitySummary | null, AgentCityError>;
  readonly listCities: (
    projectId?: ProjectId,
  ) => Effect.Effect<ReadonlyArray<AgentCitySummary>, AgentCityError>;
  readonly findRouteForRecipient: (
    toThreadId: ThreadId,
    postboxId?: PostboxId,
  ) => Effect.Effect<AgentCityPostboxRoute | null, AgentCityError>;
  readonly insertMailboxMessage: (input: {
    readonly id: MailboxMessageId;
    readonly postboxId: PostboxId;
    readonly cityId: AgentCityId | null;
    readonly fromThreadId: ThreadId | null;
    readonly toThreadId: ThreadId;
    readonly subject: string | null;
    readonly rawBody: string;
    readonly createdAt: IsoDateTime;
  }) => Effect.Effect<MailboxMessage, AgentCityError>;
  readonly updateMailboxTriage: (input: {
    readonly id: MailboxMessageId;
    readonly triageAction: MailboxTriageAction;
    readonly triageSummary: string;
    readonly triageReason: string;
    readonly deliveredAt: IsoDateTime | null;
    readonly deliveredRunId: RunId | null;
  }) => Effect.Effect<MailboxMessage, AgentCityError>;
  readonly getMailboxMessage: (
    id: MailboxMessageId,
  ) => Effect.Effect<MailboxMessage | null, AgentCityError>;
  readonly listMailboxMessages: (input: {
    readonly cityId?: AgentCityId | undefined;
    readonly postboxId?: PostboxId | undefined;
    readonly toThreadId?: ThreadId | undefined;
    readonly limit?: number | undefined;
  }) => Effect.Effect<ReadonlyArray<MailboxMessage>, AgentCityError>;
}

export class AgentCityStore extends Context.Service<AgentCityStore, AgentCityStoreShape>()(
  "t3/agentCity/AgentCityStore",
) {}

const make = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;

  // Self-contained DDL avoids numbered SQLite migration collisions on upstream merges.
  yield* sql`
    CREATE TABLE IF NOT EXISTS agent_cities (
      id TEXT PRIMARY KEY,
      name TEXT NOT NULL,
      project_id TEXT NOT NULL,
      root_thread_id TEXT NOT NULL,
      triage_model_json TEXT,
      created_at TEXT NOT NULL,
      updated_at TEXT NOT NULL
    )
  `.pipe(Effect.orDie);

  yield* sql`
    CREATE TABLE IF NOT EXISTS agent_city_workers (
      city_id TEXT NOT NULL,
      role TEXT NOT NULL,
      label TEXT NOT NULL,
      thread_id TEXT NOT NULL UNIQUE,
      parent_thread_id TEXT,
      postbox_id TEXT,
      created_at TEXT NOT NULL,
      PRIMARY KEY (city_id, role)
    )
  `.pipe(Effect.orDie);

  yield* sql`
    CREATE INDEX IF NOT EXISTS idx_agent_city_workers_thread
      ON agent_city_workers (thread_id)
  `.pipe(Effect.orDie);

  yield* sql`
    CREATE TABLE IF NOT EXISTS agent_city_postbox_routes (
      postbox_id TEXT PRIMARY KEY,
      city_id TEXT,
      from_role TEXT,
      to_role TEXT,
      to_thread_id TEXT NOT NULL,
      base_thread_id TEXT,
      enabled INTEGER NOT NULL DEFAULT 1,
      created_at TEXT NOT NULL
    )
  `.pipe(Effect.orDie);

  yield* sql`
    CREATE INDEX IF NOT EXISTS idx_agent_city_postbox_routes_recipient
      ON agent_city_postbox_routes (to_thread_id)
  `.pipe(Effect.orDie);

  yield* sql`
    CREATE TABLE IF NOT EXISTS agent_city_mailbox_messages (
      id TEXT PRIMARY KEY,
      postbox_id TEXT NOT NULL,
      city_id TEXT,
      from_thread_id TEXT,
      to_thread_id TEXT NOT NULL,
      subject TEXT,
      raw_body TEXT NOT NULL,
      triage_action TEXT,
      triage_summary TEXT,
      triage_reason TEXT,
      delivered_at TEXT,
      delivered_run_id TEXT,
      created_at TEXT NOT NULL
    )
  `.pipe(Effect.orDie);

  yield* sql`
    CREATE INDEX IF NOT EXISTS idx_agent_city_mailbox_city_created
      ON agent_city_mailbox_messages (city_id, created_at DESC)
  `.pipe(Effect.orDie);

  yield* sql`
    CREATE INDEX IF NOT EXISTS idx_agent_city_mailbox_recipient_created
      ON agent_city_mailbox_messages (to_thread_id, created_at DESC)
  `.pipe(Effect.orDie);

  const hydrateCity = Effect.fn("AgentCityStore.hydrateCity")(function* (row: CityRow) {
    const workerRows = yield* sql<WorkerRow>`
      SELECT city_id, role, label, thread_id, parent_thread_id, postbox_id, created_at
      FROM agent_city_workers
      WHERE city_id = ${row.id}
      ORDER BY created_at ASC, role ASC
    `.pipe(Effect.mapError(mapSqlError("Failed to read Agent City workers")));

    const routeRows = yield* sql<RouteRow>`
      SELECT postbox_id, city_id, from_role, to_role, to_thread_id, base_thread_id, enabled, created_at
      FROM agent_city_postbox_routes
      WHERE city_id = ${row.id}
      ORDER BY created_at ASC
    `.pipe(Effect.mapError(mapSqlError("Failed to read Agent City postbox routes")));

    const countRows = yield* sql<{ readonly count: number }>`
      SELECT COUNT(*) AS count
      FROM agent_city_mailbox_messages
      WHERE city_id = ${row.id}
        AND (triage_action IS NULL OR triage_action = 'batch')
    `.pipe(Effect.mapError(mapSqlError("Failed to count Agent City mailbox messages")));

    return {
      id: AgentCityId.make(row.id),
      name: TrimmedNonEmptyString.make(row.name),
      projectId: ProjectId.make(row.project_id),
      rootThreadId: ThreadId.make(row.root_thread_id),
      triageModelSelection: parseModelSelectionJson(row.triage_model_json),
      workers: workerRows.map(mapWorkerRow),
      routes: routeRows.map(mapRouteRow),
      pendingMailboxCount: NonNegativeInt.make(Number(countRows[0]?.count ?? 0)),
      createdAt: IsoDateTime.make(row.created_at),
      updatedAt: IsoDateTime.make(row.updated_at),
    } satisfies AgentCitySummary;
  });

  const getCityById = Effect.fn("AgentCityStore.getCityById")(function* (id: AgentCityId) {
    const rows = yield* sql<CityRow>`
      SELECT id, name, project_id, root_thread_id, triage_model_json, created_at, updated_at
      FROM agent_cities
      WHERE id = ${id}
      LIMIT 1
    `.pipe(Effect.mapError(mapSqlError("Failed to query Agent City")));
    const row = rows[0];
    return row === undefined ? null : yield* hydrateCity(row);
  });

  return AgentCityStore.of({
    createCity: Effect.fn("AgentCityStore.createCity")(function* (input) {
      const triageJson =
        input.triageModelSelection === null
          ? null
          : encodeModelSelectionJson(input.triageModelSelection);
      yield* sql`
        INSERT INTO agent_cities (id, name, project_id, root_thread_id, triage_model_json, created_at, updated_at)
        VALUES (${input.id}, ${input.name}, ${input.projectId}, ${input.rootThreadId}, ${triageJson}, ${input.now}, ${input.now})
      `.pipe(Effect.mapError(mapSqlError("Failed to insert Agent City")));

      for (const worker of input.workers) {
        yield* sql`
          INSERT INTO agent_city_workers (city_id, role, label, thread_id, parent_thread_id, postbox_id, created_at)
          VALUES (${input.id}, ${worker.role}, ${worker.label}, ${worker.threadId}, ${worker.parentThreadId}, ${worker.postboxId ?? null}, ${worker.createdAt})
        `.pipe(Effect.mapError(mapSqlError("Failed to insert Agent City worker")));
      }

      for (const route of input.routes) {
        yield* sql`
          INSERT INTO agent_city_postbox_routes (postbox_id, city_id, from_role, to_role, to_thread_id, base_thread_id, enabled, created_at)
          VALUES (${route.postboxId}, ${route.cityId}, ${route.fromRole}, ${route.toRole}, ${route.toThreadId}, ${route.baseThreadId}, ${route.enabled ? 1 : 0}, ${route.createdAt})
        `.pipe(Effect.mapError(mapSqlError("Failed to insert Agent City postbox route")));
      }

      const created = yield* getCityById(input.id);
      if (created === null) {
        return yield* new AgentCityError({
          code: "internal",
          message: "Created Agent City could not be reloaded.",
        });
      }
      return created;
    }),

    getCityById,

    getCityByThreadId: Effect.fn("AgentCityStore.getCityByThreadId")(function* (threadId) {
      const workerRows = yield* sql<{ readonly city_id: string }>`
        SELECT city_id FROM agent_city_workers WHERE thread_id = ${threadId} LIMIT 1
      `.pipe(Effect.mapError(mapSqlError("Failed to look up Agent City by worker thread")));
      if (workerRows[0] !== undefined) {
        return yield* getCityById(AgentCityId.make(workerRows[0].city_id));
      }
      const rootRows = yield* sql<{ readonly id: string }>`
        SELECT id FROM agent_cities WHERE root_thread_id = ${threadId} LIMIT 1
      `.pipe(Effect.mapError(mapSqlError("Failed to look up Agent City by root thread")));
      if (rootRows[0] !== undefined) {
        return yield* getCityById(AgentCityId.make(rootRows[0].id));
      }
      return null;
    }),

    listCities: Effect.fn("AgentCityStore.listCities")(function* (projectId) {
      const rows =
        projectId === undefined
          ? yield* sql<CityRow>`
              SELECT id, name, project_id, root_thread_id, triage_model_json, created_at, updated_at
              FROM agent_cities
              ORDER BY updated_at DESC
            `.pipe(Effect.mapError(mapSqlError("Failed to list Agent Cities")))
          : yield* sql<CityRow>`
              SELECT id, name, project_id, root_thread_id, triage_model_json, created_at, updated_at
              FROM agent_cities
              WHERE project_id = ${projectId}
              ORDER BY updated_at DESC
            `.pipe(Effect.mapError(mapSqlError("Failed to list project Agent Cities")));
      return yield* Effect.forEach(rows, hydrateCity);
    }),

    findRouteForRecipient: Effect.fn("AgentCityStore.findRouteForRecipient")(
      function* (toThreadId, postboxId) {
        if (postboxId !== undefined) {
          const byId = yield* sql<RouteRow>`
          SELECT postbox_id, city_id, from_role, to_role, to_thread_id, base_thread_id, enabled, created_at
          FROM agent_city_postbox_routes
          WHERE postbox_id = ${postboxId}
          LIMIT 1
        `.pipe(Effect.mapError(mapSqlError("Failed to look up postbox route")));
          if (byId[0] !== undefined) return mapRouteRow(byId[0]);
        }
        const byRecipient = yield* sql<RouteRow>`
        SELECT postbox_id, city_id, from_role, to_role, to_thread_id, base_thread_id, enabled, created_at
        FROM agent_city_postbox_routes
        WHERE to_thread_id = ${toThreadId} AND enabled = 1
        ORDER BY created_at ASC
        LIMIT 1
      `.pipe(Effect.mapError(mapSqlError("Failed to look up recipient postbox route")));
        return byRecipient[0] === undefined ? null : mapRouteRow(byRecipient[0]);
      },
    ),

    insertMailboxMessage: Effect.fn("AgentCityStore.insertMailboxMessage")(function* (input) {
      yield* sql`
        INSERT INTO agent_city_mailbox_messages (
          id, postbox_id, city_id, from_thread_id, to_thread_id, subject, raw_body, created_at
        )
        VALUES (
          ${input.id}, ${input.postboxId}, ${input.cityId}, ${input.fromThreadId},
          ${input.toThreadId}, ${input.subject}, ${input.rawBody}, ${input.createdAt}
        )
      `.pipe(Effect.mapError(mapSqlError("Failed to insert mailbox message")));
      return {
        id: input.id,
        postboxId: input.postboxId,
        cityId: input.cityId,
        fromThreadId: input.fromThreadId,
        toThreadId: input.toThreadId,
        subject: input.subject,
        rawBody: input.rawBody,
        triageAction: null,
        triageSummary: null,
        triageReason: null,
        deliveredAt: null,
        deliveredRunId: null,
        createdAt: input.createdAt,
      };
    }),

    updateMailboxTriage: Effect.fn("AgentCityStore.updateMailboxTriage")(function* (input) {
      yield* sql`
        UPDATE agent_city_mailbox_messages
        SET triage_action = ${input.triageAction},
            triage_summary = ${input.triageSummary},
            triage_reason = ${input.triageReason},
            delivered_at = ${input.deliveredAt},
            delivered_run_id = ${input.deliveredRunId}
        WHERE id = ${input.id}
      `.pipe(Effect.mapError(mapSqlError("Failed to update mailbox triage")));
      const rows = yield* sql<MailboxRow>`
        SELECT id, postbox_id, city_id, from_thread_id, to_thread_id, subject, raw_body,
               triage_action, triage_summary, triage_reason, delivered_at, delivered_run_id, created_at
        FROM agent_city_mailbox_messages
        WHERE id = ${input.id}
        LIMIT 1
      `.pipe(Effect.mapError(mapSqlError("Failed to reload mailbox message")));
      const row = rows[0];
      if (row === undefined) {
        return yield* new AgentCityError({
          code: "not_found",
          message: `Mailbox message ${input.id} not found.`,
        });
      }
      return mapMailboxRow(row);
    }),

    getMailboxMessage: Effect.fn("AgentCityStore.getMailboxMessage")(function* (id) {
      const rows = yield* sql<MailboxRow>`
        SELECT id, postbox_id, city_id, from_thread_id, to_thread_id, subject, raw_body,
               triage_action, triage_summary, triage_reason, delivered_at, delivered_run_id, created_at
        FROM agent_city_mailbox_messages
        WHERE id = ${id}
        LIMIT 1
      `.pipe(Effect.mapError(mapSqlError("Failed to read mailbox message")));
      return rows[0] === undefined ? null : mapMailboxRow(rows[0]);
    }),

    listMailboxMessages: Effect.fn("AgentCityStore.listMailboxMessages")(function* (input) {
      const limit = Math.max(1, Math.min(200, input.limit ?? 50));
      let rows: ReadonlyArray<MailboxRow>;
      if (input.postboxId !== undefined) {
        rows = yield* sql<MailboxRow>`
          SELECT id, postbox_id, city_id, from_thread_id, to_thread_id, subject, raw_body,
                 triage_action, triage_summary, triage_reason, delivered_at, delivered_run_id, created_at
          FROM agent_city_mailbox_messages
          WHERE postbox_id = ${input.postboxId}
          ORDER BY created_at DESC
          LIMIT ${limit}
        `.pipe(Effect.mapError(mapSqlError("Failed to list postbox messages")));
      } else if (input.toThreadId !== undefined) {
        rows = yield* sql<MailboxRow>`
          SELECT id, postbox_id, city_id, from_thread_id, to_thread_id, subject, raw_body,
                 triage_action, triage_summary, triage_reason, delivered_at, delivered_run_id, created_at
          FROM agent_city_mailbox_messages
          WHERE to_thread_id = ${input.toThreadId}
          ORDER BY created_at DESC
          LIMIT ${limit}
        `.pipe(Effect.mapError(mapSqlError("Failed to list recipient mailbox messages")));
      } else if (input.cityId !== undefined) {
        rows = yield* sql<MailboxRow>`
          SELECT id, postbox_id, city_id, from_thread_id, to_thread_id, subject, raw_body,
                 triage_action, triage_summary, triage_reason, delivered_at, delivered_run_id, created_at
          FROM agent_city_mailbox_messages
          WHERE city_id = ${input.cityId}
          ORDER BY created_at DESC
          LIMIT ${limit}
        `.pipe(Effect.mapError(mapSqlError("Failed to list city mailbox messages")));
      } else {
        rows = yield* sql<MailboxRow>`
          SELECT id, postbox_id, city_id, from_thread_id, to_thread_id, subject, raw_body,
                 triage_action, triage_summary, triage_reason, delivered_at, delivered_run_id, created_at
          FROM agent_city_mailbox_messages
          ORDER BY created_at DESC
          LIMIT ${limit}
        `.pipe(Effect.mapError(mapSqlError("Failed to list mailbox messages")));
      }
      return rows.map(mapMailboxRow);
    }),
  });
});

export const layer = Layer.effect(AgentCityStore, make);
