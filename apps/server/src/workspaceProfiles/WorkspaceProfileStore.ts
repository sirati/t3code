import { IsoDateTime, ThreadId } from "@t3tools/contracts/baseSchemas";
import { ThreadGroup } from "@t3tools/contracts/orchestrationV2";
import { T3WorkspaceProfileId } from "@t3tools/contracts/workspaceProfileId";
import type { ThreadWorkspaceStateEntry } from "@t3tools/contracts/workspaceProfiles";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";

import { PersistenceSqlError } from "../persistence/Errors.ts";

export interface ThreadBaselineSnapshot {
  readonly threadId: ThreadId;
  readonly createdAt: IsoDateTime;
  readonly settledOverride: "settled" | "active" | null;
  readonly settledAt: IsoDateTime | null;
  readonly archivedAt: IsoDateTime | null;
  readonly pinnedAt: IsoDateTime | null;
  readonly group: ThreadGroup | null;
  readonly isListed: boolean;
  readonly parentThreadId: ThreadId | null;
  readonly rootThreadId: ThreadId | null;
}

export interface ThreadLineageSnapshot {
  readonly threadId: ThreadId;
  readonly isListed: boolean;
  readonly parentThreadId: ThreadId | null;
  readonly rootThreadId: ThreadId | null;
  readonly archivedAt: IsoDateTime | null;
}

interface RawThreadWorkspaceStateRow {
  readonly thread_id: string;
  readonly workspace_id: string;
  readonly seen_at: string;
  readonly last_sent_at: string | null;
  readonly sent_from_workspace_id: string | null;
  readonly settled_at: string | null;
  readonly archived_at: string | null;
  readonly pinned_at: string | null;
  readonly group_json: string | null;
}

interface RawThreadBaselineRow {
  readonly thread_id: string;
  readonly created_at: string;
  readonly archived_at: string | null;
  readonly settled_override: string | null;
  readonly settled_at: string | null;
  readonly pinned_at: string | null;
  readonly group_json: string | null;
  readonly is_listed: number;
  readonly parent_thread_id: string | null;
  readonly root_thread_id: string | null;
}

interface RawThreadLineageRow {
  readonly thread_id: string;
  readonly archived_at: string | null;
  readonly is_listed: number;
  readonly parent_thread_id: string | null;
  readonly root_thread_id: string | null;
}

const decodeThreadGroup = Schema.decodeUnknownOption(Schema.fromJsonString(ThreadGroup));

function parseGroupJson(raw: string | null): ThreadGroup | null {
  if (!raw) return null;
  return Option.getOrNull(decodeThreadGroup(raw));
}

function encodeGroupJson(group: ThreadGroup | null): string | null {
  return group === null ? null : JSON.stringify(group);
}

function mapStateRow(row: RawThreadWorkspaceStateRow): ThreadWorkspaceStateEntry {
  return {
    threadId: ThreadId.make(row.thread_id),
    workspaceId: row.workspace_id,
    seenAt: IsoDateTime.make(row.seen_at),
    lastSentAt: row.last_sent_at === null ? null : IsoDateTime.make(row.last_sent_at),
    sentFromWorkspaceId: row.sent_from_workspace_id,
    settledAt: row.settled_at === null ? null : IsoDateTime.make(row.settled_at),
    archivedAt: row.archived_at === null ? null : IsoDateTime.make(row.archived_at),
    pinnedAt: row.pinned_at === null ? null : IsoDateTime.make(row.pinned_at),
    group: parseGroupJson(row.group_json),
  };
}

function mapBaselineRow(row: RawThreadBaselineRow): ThreadBaselineSnapshot {
  const settledOverride =
    row.settled_override === "settled" || row.settled_override === "active"
      ? row.settled_override
      : null;
  return {
    threadId: ThreadId.make(row.thread_id),
    createdAt: IsoDateTime.make(row.created_at),
    settledOverride,
    settledAt: row.settled_at === null ? null : IsoDateTime.make(row.settled_at),
    archivedAt: row.archived_at === null ? null : IsoDateTime.make(row.archived_at),
    pinnedAt: row.pinned_at === null ? null : IsoDateTime.make(row.pinned_at),
    group: parseGroupJson(row.group_json),
    isListed: row.is_listed !== 0,
    parentThreadId: row.parent_thread_id === null ? null : ThreadId.make(row.parent_thread_id),
    rootThreadId: row.root_thread_id === null ? null : ThreadId.make(row.root_thread_id),
  };
}

function mapLineageRow(row: RawThreadLineageRow): ThreadLineageSnapshot {
  return {
    threadId: ThreadId.make(row.thread_id),
    isListed: row.is_listed !== 0,
    parentThreadId: row.parent_thread_id === null ? null : ThreadId.make(row.parent_thread_id),
    rootThreadId: row.root_thread_id === null ? null : ThreadId.make(row.root_thread_id),
    archivedAt: row.archived_at === null ? null : IsoDateTime.make(row.archived_at),
  };
}

export class WorkspaceProfileStore extends Context.Service<
  WorkspaceProfileStore,
  {
    readonly listAll: () => Effect.Effect<
      ReadonlyArray<ThreadWorkspaceStateEntry>,
      PersistenceSqlError
    >;
    readonly listByThreadId: (
      threadId: ThreadId,
    ) => Effect.Effect<ReadonlyArray<ThreadWorkspaceStateEntry>, PersistenceSqlError>;
    readonly listByWorkspaceId: (
      workspaceId: T3WorkspaceProfileId,
    ) => Effect.Effect<ReadonlyArray<ThreadWorkspaceStateEntry>, PersistenceSqlError>;
    readonly listByThreadIds: (
      threadIds: ReadonlyArray<ThreadId>,
    ) => Effect.Effect<
      ReadonlyMap<ThreadId, ReadonlyArray<ThreadWorkspaceStateEntry>>,
      PersistenceSqlError
    >;
    readonly listUnsettledByWorkspaceId: (
      workspaceId: T3WorkspaceProfileId,
    ) => Effect.Effect<ReadonlyArray<ThreadWorkspaceStateEntry>, PersistenceSqlError>;
    readonly listArchivedOrHiddenThreadIdsForWorkspace: (
      workspaceId: T3WorkspaceProfileId,
      activeWorkspaceIds: ReadonlyArray<T3WorkspaceProfileId>,
    ) => Effect.Effect<ReadonlyArray<ThreadId>, PersistenceSqlError>;
    readonly listExistingNonDeletedThreads: () => Effect.Effect<
      ReadonlyArray<ThreadBaselineSnapshot>,
      PersistenceSqlError
    >;
    readonly getThreadBaseline: (
      threadId: ThreadId,
    ) => Effect.Effect<ThreadBaselineSnapshot | null, PersistenceSqlError>;
    readonly getThreadLineagesByIds: (
      threadIds: ReadonlyArray<ThreadId>,
    ) => Effect.Effect<ReadonlyMap<ThreadId, ThreadLineageSnapshot>, PersistenceSqlError>;
    readonly upsert: (entry: ThreadWorkspaceStateEntry) => Effect.Effect<void, PersistenceSqlError>;
    readonly upsertMany: (
      entries: ReadonlyArray<ThreadWorkspaceStateEntry>,
    ) => Effect.Effect<void, PersistenceSqlError>;
    readonly replaceByThreadId: (
      threadId: ThreadId,
      entries: ReadonlyArray<ThreadWorkspaceStateEntry>,
    ) => Effect.Effect<void, PersistenceSqlError>;
    readonly deleteByThreadAndWorkspace: (
      threadId: ThreadId,
      workspaceId: T3WorkspaceProfileId,
    ) => Effect.Effect<void, PersistenceSqlError>;
    readonly deleteByThreadId: (threadId: ThreadId) => Effect.Effect<void, PersistenceSqlError>;
    readonly deleteByWorkspaceId: (
      workspaceId: T3WorkspaceProfileId,
    ) => Effect.Effect<ReadonlyArray<ThreadId>, PersistenceSqlError>;
  }
>()("t3/workspaceProfiles/WorkspaceProfileStore") {}

const make = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;

  const wrapError =
    (operation: string) =>
    <A, E, R>(effect: Effect.Effect<A, E, R>): Effect.Effect<A, PersistenceSqlError, R> =>
      effect.pipe(
        Effect.mapError(
          (cause) =>
            new PersistenceSqlError({
              operation,
              detail: cause instanceof Error ? cause.message : String(cause),
              cause,
            }),
        ),
      );

  // Matches listed top-level threads (`isListedThreadLineage` and not remote-delegated) so
  // subagents, remote delegates, side chats, and workflow steps never bloat workspace state.
  const listedThreadSql = sql`(
    NOT json_valid(t.payload_json)
    OR (
      json_extract(t.payload_json, '$.lineage.relationshipToParent') IS NOT 'subagent'
      AND json_extract(t.payload_json, '$.lineage.sideChat') IS NOT 1
      AND json_extract(t.payload_json, '$.lineage.workflowStep') IS NOT 1
      AND json_extract(t.payload_json, '$.delegatedFrom') IS NULL
    )
  )`;

  const listAll = Effect.fn("WorkspaceProfileStore.listAll")(function* () {
    const rows = yield* sql<RawThreadWorkspaceStateRow>`
      SELECT s.thread_id, s.workspace_id, s.seen_at, s.last_sent_at, s.sent_from_workspace_id, s.settled_at, s.archived_at, s.pinned_at, s.group_json
      FROM thread_workspace_state s
      INNER JOIN orchestration_v2_projection_threads t
        ON t.thread_id = s.thread_id
      WHERE t.deleted_at IS NULL
        AND ${listedThreadSql}
    `.pipe(wrapError("WorkspaceProfileStore.listAll"));
    return rows.map(mapStateRow);
  });

  const listByThreadId = Effect.fn("WorkspaceProfileStore.listByThreadId")(function* (
    threadId: ThreadId,
  ) {
    const rows = yield* sql<RawThreadWorkspaceStateRow>`
      SELECT thread_id, workspace_id, seen_at, last_sent_at, sent_from_workspace_id, settled_at, archived_at, pinned_at, group_json
      FROM thread_workspace_state
      WHERE thread_id = ${threadId}
    `.pipe(wrapError("WorkspaceProfileStore.listByThreadId"));
    return rows.map(mapStateRow);
  });

  const listByWorkspaceId = Effect.fn("WorkspaceProfileStore.listByWorkspaceId")(function* (
    workspaceId: T3WorkspaceProfileId,
  ) {
    const rows = yield* sql<RawThreadWorkspaceStateRow>`
      SELECT thread_id, workspace_id, seen_at, last_sent_at, sent_from_workspace_id, settled_at, archived_at, pinned_at, group_json
      FROM thread_workspace_state
      WHERE workspace_id = ${workspaceId}
    `.pipe(wrapError("WorkspaceProfileStore.listByWorkspaceId"));
    return rows.map(mapStateRow);
  });

  const listByThreadIds = Effect.fn("WorkspaceProfileStore.listByThreadIds")(function* (
    threadIds: ReadonlyArray<ThreadId>,
  ) {
    const grouped = new Map<ThreadId, ThreadWorkspaceStateEntry[]>();
    if (threadIds.length === 0) {
      return grouped as ReadonlyMap<ThreadId, ReadonlyArray<ThreadWorkspaceStateEntry>>;
    }
    const chunkSize = 400;
    for (let offset = 0; offset < threadIds.length; offset += chunkSize) {
      const slice = threadIds.slice(offset, offset + chunkSize);
      const rows = yield* sql<RawThreadWorkspaceStateRow>`
        SELECT thread_id, workspace_id, seen_at, last_sent_at, sent_from_workspace_id, settled_at, archived_at, pinned_at, group_json
        FROM thread_workspace_state
        WHERE ${sql.in("thread_id", slice)}
      `.pipe(wrapError("WorkspaceProfileStore.listByThreadIds"));
      for (const row of rows) {
        const entry = mapStateRow(row);
        const bucket = grouped.get(entry.threadId);
        if (bucket) {
          bucket.push(entry);
        } else {
          grouped.set(entry.threadId, [entry]);
        }
      }
    }
    return grouped as ReadonlyMap<ThreadId, ReadonlyArray<ThreadWorkspaceStateEntry>>;
  });

  const listUnsettledByWorkspaceId = Effect.fn("WorkspaceProfileStore.listUnsettledByWorkspaceId")(
    function* (workspaceId: T3WorkspaceProfileId) {
      const rows = yield* sql<RawThreadWorkspaceStateRow>`
        SELECT s.thread_id, s.workspace_id, s.seen_at, s.last_sent_at, s.sent_from_workspace_id, s.settled_at, s.archived_at, s.pinned_at, s.group_json
        FROM thread_workspace_state s
        INNER JOIN orchestration_v2_projection_threads t
          ON t.thread_id = s.thread_id
        WHERE s.workspace_id = ${workspaceId}
          AND s.archived_at IS NULL
          AND s.settled_at IS NULL
          AND t.deleted_at IS NULL
          AND t.archived_at IS NULL
          AND ${listedThreadSql}
      `.pipe(wrapError("WorkspaceProfileStore.listUnsettledByWorkspaceId"));
      return rows.map(mapStateRow);
    },
  );

  const listArchivedOrHiddenThreadIdsForWorkspace = Effect.fn(
    "WorkspaceProfileStore.listArchivedOrHiddenThreadIdsForWorkspace",
  )(function* (
    workspaceId: T3WorkspaceProfileId,
    activeWorkspaceIds: ReadonlyArray<T3WorkspaceProfileId>,
  ) {
    const activeSet = new Set(activeWorkspaceIds);
    const rows = yield* sql<{
      readonly thread_id: string;
      readonly workspace_id: string;
      readonly archived_at: string | null;
    }>`
      SELECT s.thread_id, s.workspace_id, s.archived_at
      FROM thread_workspace_state s
      INNER JOIN orchestration_v2_projection_threads t
        ON t.thread_id = s.thread_id
      WHERE t.deleted_at IS NULL
        AND ${listedThreadSql}
    `.pipe(wrapError("WorkspaceProfileStore.listArchivedOrHiddenThreadIdsForWorkspace"));
    const byThread = new Map<
      ThreadId,
      Array<{ readonly workspaceId: string; readonly archivedAt: string | null }>
    >();
    for (const row of rows) {
      if (!activeSet.has(row.workspace_id)) continue;
      const tid = ThreadId.make(row.thread_id);
      const bucket = byThread.get(tid);
      if (bucket) {
        bucket.push({ workspaceId: row.workspace_id, archivedAt: row.archived_at });
      } else {
        byThread.set(tid, [{ workspaceId: row.workspace_id, archivedAt: row.archived_at }]);
      }
    }
    const result: ThreadId[] = [];
    for (const [threadId, entries] of byThread) {
      const own = entries.find((entry) => entry.workspaceId === workspaceId);
      if (own === undefined || own.archivedAt !== null) {
        result.push(threadId);
      }
    }
    return result;
  });

  const listExistingNonDeletedThreads = Effect.fn(
    "WorkspaceProfileStore.listExistingNonDeletedThreads",
  )(function* () {
    const rows = yield* sql<RawThreadBaselineRow>`
      SELECT
        t.thread_id,
        t.created_at,
        t.archived_at,
        CASE WHEN json_valid(t.payload_json) THEN json_extract(t.payload_json, '$.settledOverride') END AS settled_override,
        CASE WHEN json_valid(t.payload_json) THEN json_extract(t.payload_json, '$.settledAt') END AS settled_at,
        CASE WHEN json_valid(t.payload_json) THEN json_extract(t.payload_json, '$.pinnedAt') END AS pinned_at,
        CASE WHEN json_valid(t.payload_json) THEN json_extract(t.payload_json, '$.group') END AS group_json,
        1 AS is_listed,
        CASE WHEN json_valid(t.payload_json) THEN json_extract(t.payload_json, '$.lineage.parentThreadId') END AS parent_thread_id,
        CASE WHEN json_valid(t.payload_json) THEN json_extract(t.payload_json, '$.lineage.rootThreadId') END AS root_thread_id
      FROM orchestration_v2_projection_threads t
      WHERE t.deleted_at IS NULL
        AND ${listedThreadSql}
    `.pipe(wrapError("WorkspaceProfileStore.listExistingNonDeletedThreads"));
    return rows.map(mapBaselineRow);
  });

  const getThreadBaseline = Effect.fn("WorkspaceProfileStore.getThreadBaseline")(function* (
    threadId: ThreadId,
  ) {
    const rows = yield* sql<RawThreadBaselineRow>`
      SELECT
        t.thread_id,
        t.created_at,
        t.archived_at,
        CASE WHEN json_valid(t.payload_json) THEN json_extract(t.payload_json, '$.settledOverride') END AS settled_override,
        CASE WHEN json_valid(t.payload_json) THEN json_extract(t.payload_json, '$.settledAt') END AS settled_at,
        CASE WHEN json_valid(t.payload_json) THEN json_extract(t.payload_json, '$.pinnedAt') END AS pinned_at,
        CASE WHEN json_valid(t.payload_json) THEN json_extract(t.payload_json, '$.group') END AS group_json,
        CASE WHEN ${listedThreadSql} THEN 1 ELSE 0 END AS is_listed,
        CASE WHEN json_valid(t.payload_json) THEN json_extract(t.payload_json, '$.lineage.parentThreadId') END AS parent_thread_id,
        CASE WHEN json_valid(t.payload_json) THEN json_extract(t.payload_json, '$.lineage.rootThreadId') END AS root_thread_id
      FROM orchestration_v2_projection_threads t
      WHERE t.thread_id = ${threadId} AND t.deleted_at IS NULL
      LIMIT 1
    `.pipe(wrapError("WorkspaceProfileStore.getThreadBaseline"));
    const first = rows[0];
    return first ? mapBaselineRow(first) : null;
  });

  const getThreadLineagesByIds = Effect.fn("WorkspaceProfileStore.getThreadLineagesByIds")(
    function* (threadIds: ReadonlyArray<ThreadId>) {
      const result = new Map<ThreadId, ThreadLineageSnapshot>();
      if (threadIds.length === 0) {
        return result as ReadonlyMap<ThreadId, ThreadLineageSnapshot>;
      }
      const chunkSize = 400;
      for (let offset = 0; offset < threadIds.length; offset += chunkSize) {
        const slice = threadIds.slice(offset, offset + chunkSize);
        const rows = yield* sql<RawThreadLineageRow>`
          SELECT
            t.thread_id,
            t.archived_at,
            CASE WHEN ${listedThreadSql} THEN 1 ELSE 0 END AS is_listed,
            CASE WHEN json_valid(t.payload_json) THEN json_extract(t.payload_json, '$.lineage.parentThreadId') END AS parent_thread_id,
            CASE WHEN json_valid(t.payload_json) THEN json_extract(t.payload_json, '$.lineage.rootThreadId') END AS root_thread_id
          FROM orchestration_v2_projection_threads t
          WHERE t.deleted_at IS NULL
            AND ${sql.in("t.thread_id", slice)}
        `.pipe(wrapError("WorkspaceProfileStore.getThreadLineagesByIds"));
        for (const row of rows) {
          const mapped = mapLineageRow(row);
          result.set(mapped.threadId, mapped);
        }
      }
      return result as ReadonlyMap<ThreadId, ThreadLineageSnapshot>;
    },
  );

  const upsertSql = (entry: ThreadWorkspaceStateEntry) => sql`
    INSERT INTO thread_workspace_state (
      thread_id,
      workspace_id,
      seen_at,
      last_sent_at,
      sent_from_workspace_id,
      settled_at,
      archived_at,
      pinned_at,
      group_json
    )
    VALUES (
      ${entry.threadId},
      ${entry.workspaceId},
      ${entry.seenAt},
      ${entry.lastSentAt},
      ${entry.sentFromWorkspaceId},
      ${entry.settledAt},
      ${entry.archivedAt},
      ${entry.pinnedAt},
      ${encodeGroupJson(entry.group)}
    )
    ON CONFLICT (thread_id, workspace_id) DO UPDATE SET
      seen_at = excluded.seen_at,
      last_sent_at = excluded.last_sent_at,
      sent_from_workspace_id = excluded.sent_from_workspace_id,
      settled_at = excluded.settled_at,
      archived_at = excluded.archived_at,
      pinned_at = excluded.pinned_at,
      group_json = excluded.group_json
  `;

  const upsert = Effect.fn("WorkspaceProfileStore.upsert")(function* (
    entry: ThreadWorkspaceStateEntry,
  ) {
    yield* upsertSql(entry).pipe(wrapError("WorkspaceProfileStore.upsert"));
  });

  const upsertMany = Effect.fn("WorkspaceProfileStore.upsertMany")(function* (
    entries: ReadonlyArray<ThreadWorkspaceStateEntry>,
  ) {
    if (entries.length === 0) return;
    yield* sql
      .withTransaction(Effect.forEach(entries, (entry) => upsertSql(entry), { discard: true }))
      .pipe(wrapError("WorkspaceProfileStore.upsertMany"));
  });

  const replaceByThreadId = Effect.fn("WorkspaceProfileStore.replaceByThreadId")(function* (
    threadId: ThreadId,
    entries: ReadonlyArray<ThreadWorkspaceStateEntry>,
  ) {
    yield* sql
      .withTransaction(
        Effect.gen(function* () {
          yield* sql`
            DELETE FROM thread_workspace_state
            WHERE thread_id = ${threadId}
          `;
          if (entries.length > 0) {
            yield* Effect.forEach(entries, (entry) => upsertSql(entry), { discard: true });
          }
        }),
      )
      .pipe(wrapError("WorkspaceProfileStore.replaceByThreadId"));
  });

  const deleteByThreadAndWorkspace = Effect.fn("WorkspaceProfileStore.deleteByThreadAndWorkspace")(
    function* (threadId: ThreadId, workspaceId: T3WorkspaceProfileId) {
      yield* sql`
        DELETE FROM thread_workspace_state
        WHERE thread_id = ${threadId} AND workspace_id = ${workspaceId}
      `.pipe(wrapError("WorkspaceProfileStore.deleteByThreadAndWorkspace"));
    },
  );

  const deleteByThreadId = Effect.fn("WorkspaceProfileStore.deleteByThreadId")(function* (
    threadId: ThreadId,
  ) {
    yield* sql`
      DELETE FROM thread_workspace_state
      WHERE thread_id = ${threadId}
    `.pipe(wrapError("WorkspaceProfileStore.deleteByThreadId"));
  });

  const deleteByWorkspaceId = Effect.fn("WorkspaceProfileStore.deleteByWorkspaceId")(function* (
    workspaceId: T3WorkspaceProfileId,
  ) {
    const affected = yield* sql<{ readonly thread_id: string }>`
      SELECT DISTINCT thread_id
      FROM thread_workspace_state
      WHERE workspace_id = ${workspaceId}
    `.pipe(wrapError("WorkspaceProfileStore.deleteByWorkspaceId.select"));
    yield* sql`
      DELETE FROM thread_workspace_state
      WHERE workspace_id = ${workspaceId}
    `.pipe(wrapError("WorkspaceProfileStore.deleteByWorkspaceId.delete"));
    yield* sql`
      UPDATE thread_workspace_state
      SET sent_from_workspace_id = NULL
      WHERE sent_from_workspace_id = ${workspaceId}
    `.pipe(wrapError("WorkspaceProfileStore.deleteByWorkspaceId.clearSentFrom"));
    return affected.map((row) => ThreadId.make(row.thread_id));
  });

  return {
    listAll,
    listByThreadId,
    listByWorkspaceId,
    listByThreadIds,
    listUnsettledByWorkspaceId,
    listArchivedOrHiddenThreadIdsForWorkspace,
    listExistingNonDeletedThreads,
    getThreadBaseline,
    getThreadLineagesByIds,
    upsert,
    upsertMany,
    replaceByThreadId,
    deleteByThreadAndWorkspace,
    deleteByThreadId,
    deleteByWorkspaceId,
  };
});

export const layer = Layer.effect(WorkspaceProfileStore, make);

export const layerMemory = (filename = ":memory:") =>
  layer.pipe(Layer.provide(NodeSqliteClient.layer({ filename })));
