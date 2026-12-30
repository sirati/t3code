import {
  AgentCityError,
  AgentCityId,
  type AgentCityPostboxRoute,
  AgentCityRole,
  type AgentCitySummary,
  type AgentCityWorker,
  type AgentMailbox,
  MailboxDeliveryMethod,
  type MailboxMessage,
  MailboxMessageId,
  MailboxModelFallbackEntry,
  type MailboxSearchField,
  type MailboxSearchMatch,
  type MailboxSummaryEntry,
  MailboxTriageAction,
  PostboxDeliveryMode,
  PostboxId,
  PostboxMessageStatus,
  PostboxTriageActionSummary,
} from "@t3tools/contracts/agentCity";
import {
  IsoDateTime,
  MessageId,
  NonNegativeInt,
  ProjectId,
  RunId,
  ThreadId,
  TrimmedNonEmptyString,
} from "@t3tools/contracts/baseSchemas";
import { ModelSelection } from "@t3tools/contracts/modelSelection";
import { ProviderDriverKind } from "@t3tools/contracts/providerInstance";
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

interface MailboxConfigRow {
  readonly postbox_id: string;
  readonly owner_thread_id: string;
  readonly base_thread_id: string;
  readonly city_id: string | null;
  readonly harness: string | null;
  readonly model_selection_json: string;
  readonly fallback_chain_json: string;
  readonly active_fallback_index: number;
  readonly base_fork_run_id: string | null;
  readonly additional_instructions_json: string;
  readonly enabled: number;
  readonly created_at: string;
  readonly updated_at: string;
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
  readonly external_source: string | null;
  readonly attempted_steer: number;
  readonly steered: number | null;
  readonly compact_summary: string | null;
  readonly delivered_text: string | null;
  readonly delivery_method: string | null;
  readonly redirected_to_thread_id: string | null;
  readonly escalated_thread_id: string | null;
  readonly triage_fork_thread_id: string | null;
  readonly re_audit_count: number;
  readonly updated_at: string | null;
  readonly status: string | null;
  readonly delivery_mode: string | null;
  readonly sender_title: string | null;
  readonly quoted_spans_json: string | null;
  readonly actions_json: string | null;
  readonly reply_to_sender_text: string | null;
  readonly delivered_message_id: string | null;
}

const ModelSelectionJson = Schema.fromJsonString(ModelSelection);
const decodeModelSelectionJson = Schema.decodeUnknownOption(ModelSelectionJson);
const encodeModelSelectionJson = Schema.encodeSync(ModelSelectionJson);
const FallbackChainJson = Schema.fromJsonString(Schema.Array(MailboxModelFallbackEntry));
const decodeFallbackChainJson = Schema.decodeUnknownOption(FallbackChainJson);
const encodeFallbackChainJson = Schema.encodeSync(FallbackChainJson);
const StringArrayJson = Schema.fromJsonString(Schema.Array(Schema.String));
const decodeStringArrayJson = Schema.decodeUnknownOption(StringArrayJson);
const encodeStringArrayJson = Schema.encodeSync(StringArrayJson);
const decodeRole = Schema.decodeUnknownSync(AgentCityRole);
const decodeTriageAction = Schema.decodeUnknownSync(MailboxTriageAction);
const decodeDeliveryMethod = Schema.decodeUnknownOption(MailboxDeliveryMethod);
const decodePostboxStatus = Schema.decodeUnknownOption(PostboxMessageStatus);
const decodePostboxDeliveryMode = Schema.decodeUnknownOption(PostboxDeliveryMode);
const PostboxActionsJson = Schema.fromJsonString(Schema.Array(PostboxTriageActionSummary));
const decodePostboxActionsJson = Schema.decodeUnknownOption(PostboxActionsJson);
const encodePostboxActionsJson = Schema.encodeSync(PostboxActionsJson);

function parsePostboxActionsJson(raw: string | null): ReadonlyArray<PostboxTriageActionSummary> {
  if (raw === null) return [];
  const decoded = decodePostboxActionsJson(raw);
  return decoded._tag === "Some" ? decoded.value : [];
}

function parsePostboxStatus(
  raw: string | null,
  triageAction: MailboxTriageAction | null,
  deliveryMethod: MailboxDeliveryMethod | null,
): PostboxMessageStatus {
  if (raw !== null) {
    const decoded = decodePostboxStatus(raw);
    if (decoded._tag === "Some") return decoded.value;
  }
  if (triageAction === null) return "processing";
  if (triageAction === "escalate" || deliveryMethod === "escalated") return "escalated";
  if (triageAction === "drop") return "dismissed";
  if (triageAction === "withhold" || triageAction === "batch" || deliveryMethod === "withheld") {
    return "held";
  }
  return "delivered";
}

function parsePostboxDeliveryMode(
  raw: string | null,
  triageAction: MailboxTriageAction | null,
  quotedSpans: ReadonlyArray<string>,
): PostboxDeliveryMode | null {
  if (raw !== null) {
    const decoded = decodePostboxDeliveryMode(raw);
    if (decoded._tag === "Some") return decoded.value;
  }
  if (triageAction === null) return null;
  switch (triageAction) {
    case "forward":
      return "passthrough";
    case "trim":
      return quotedSpans.length > 0 ? "quoted" : "summary";
    case "escalate":
      return "escalated";
    case "redirect":
      return "redirected";
    case "withhold":
    case "batch":
      return "held";
    case "drop":
      return "dismissed";
    case "urgent":
    case "digest":
      return "summary";
  }
}

function parseModelSelectionJson(raw: string | null): ModelSelection | null {
  if (raw === null) return null;
  const decoded = decodeModelSelectionJson(raw);
  return decoded._tag === "Some" ? decoded.value : null;
}

function parseFallbackChainJson(raw: string): ReadonlyArray<MailboxModelFallbackEntry> {
  const decoded = decodeFallbackChainJson(raw);
  return decoded._tag === "Some" ? decoded.value : [];
}

function parseStringArrayJson(raw: string): ReadonlyArray<string> {
  const decoded = decodeStringArrayJson(raw);
  return decoded._tag === "Some" ? decoded.value : [];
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

function mapMailboxConfigRow(row: MailboxConfigRow): AgentMailbox {
  const modelSelection = parseModelSelectionJson(row.model_selection_json);
  if (modelSelection === null) {
    throw new Error(`Invalid model_selection_json for mailbox ${row.postbox_id}`);
  }
  return {
    postboxId: PostboxId.make(row.postbox_id),
    ownerThreadId: ThreadId.make(row.owner_thread_id),
    baseThreadId: ThreadId.make(row.base_thread_id),
    cityId: row.city_id === null ? null : AgentCityId.make(row.city_id),
    harness: row.harness === null ? null : ProviderDriverKind.make(row.harness),
    modelSelection,
    fallbackChain: parseFallbackChainJson(row.fallback_chain_json),
    activeFallbackIndex: NonNegativeInt.make(Math.max(0, Number(row.active_fallback_index ?? 0))),
    baseForkRunId: row.base_fork_run_id === null ? null : RunId.make(row.base_fork_run_id),
    additionalInstructions: parseStringArrayJson(row.additional_instructions_json),
    enabled: row.enabled !== 0,
    createdAt: IsoDateTime.make(row.created_at),
    updatedAt: IsoDateTime.make(row.updated_at),
  };
}

function mapDeliveryMethod(raw: string | null): MailboxDeliveryMethod | null {
  if (raw === null) return null;
  const decoded = decodeDeliveryMethod(raw);
  return decoded._tag === "Some" ? decoded.value : null;
}

function mapMailboxRow(row: MailboxRow): MailboxMessage {
  const triageAction = row.triage_action === null ? null : decodeTriageAction(row.triage_action);
  const deliveryMethod = mapDeliveryMethod(row.delivery_method);
  const quotedSpans =
    row.quoted_spans_json === null ? [] : parseStringArrayJson(row.quoted_spans_json);
  const actions = parsePostboxActionsJson(row.actions_json);
  const status = parsePostboxStatus(row.status, triageAction, deliveryMethod);
  const deliveryMode = parsePostboxDeliveryMode(row.delivery_mode, triageAction, quotedSpans);
  return {
    id: MailboxMessageId.make(row.id),
    postboxId: PostboxId.make(row.postbox_id),
    cityId: row.city_id === null ? null : AgentCityId.make(row.city_id),
    fromThreadId: row.from_thread_id === null ? null : ThreadId.make(row.from_thread_id),
    toThreadId: ThreadId.make(row.to_thread_id),
    subject: row.subject,
    rawBody: row.raw_body,
    triageAction,
    triageSummary: row.triage_summary,
    triageReason: row.triage_reason,
    deliveredAt: row.delivered_at === null ? null : IsoDateTime.make(row.delivered_at),
    deliveredRunId: row.delivered_run_id === null ? null : RunId.make(row.delivered_run_id),
    createdAt: IsoDateTime.make(row.created_at),
    externalSource: row.external_source,
    attemptedSteer: row.attempted_steer !== 0,
    steered: row.steered === null ? null : row.steered !== 0,
    compactSummary: row.compact_summary,
    deliveredText: row.delivered_text,
    deliveryMethod,
    redirectedToThreadId:
      row.redirected_to_thread_id === null ? null : ThreadId.make(row.redirected_to_thread_id),
    escalatedThreadId:
      row.escalated_thread_id === null ? null : ThreadId.make(row.escalated_thread_id),
    triageForkThreadId:
      row.triage_fork_thread_id === null ? null : ThreadId.make(row.triage_fork_thread_id),
    reAuditCount: NonNegativeInt.make(Math.max(0, Number(row.re_audit_count ?? 0))),
    updatedAt: IsoDateTime.make(row.updated_at ?? row.created_at),
    status,
    deliveryMode,
    senderTitle: row.sender_title,
    quotedSpans,
    actions,
    replyToSenderText: row.reply_to_sender_text,
    deliveredMessageId:
      row.delivered_message_id === null ? null : MessageId.make(row.delivered_message_id),
  };
}

function mapMailboxSummaryRow(row: MailboxRow): MailboxSummaryEntry {
  return {
    id: MailboxMessageId.make(row.id),
    postboxId: PostboxId.make(row.postbox_id),
    cityId: row.city_id === null ? null : AgentCityId.make(row.city_id),
    fromThreadId: row.from_thread_id === null ? null : ThreadId.make(row.from_thread_id),
    externalSource: row.external_source,
    toThreadId: ThreadId.make(row.to_thread_id),
    subject: row.subject,
    // Strictly returns only the compact summary (or legacy triage summary), never raw_body.
    compactSummary: row.compact_summary ?? row.triage_summary,
    triageAction: row.triage_action === null ? null : decodeTriageAction(row.triage_action),
    attemptedSteer: row.attempted_steer !== 0,
    steered: row.steered === null ? null : row.steered !== 0,
    deliveryMethod: mapDeliveryMethod(row.delivery_method),
    deliveredAt: row.delivered_at === null ? null : IsoDateTime.make(row.delivered_at),
    redirectedToThreadId:
      row.redirected_to_thread_id === null ? null : ThreadId.make(row.redirected_to_thread_id),
    escalatedThreadId:
      row.escalated_thread_id === null ? null : ThreadId.make(row.escalated_thread_id),
    triageForkThreadId:
      row.triage_fork_thread_id === null ? null : ThreadId.make(row.triage_fork_thread_id),
    reAuditCount: NonNegativeInt.make(Math.max(0, Number(row.re_audit_count ?? 0))),
    createdAt: IsoDateTime.make(row.created_at),
  };
}

function makeBodyExcerpt(body: string, query: string, radius = 90): string {
  const lowerBody = body.toLowerCase();
  const lowerQuery = query.toLowerCase();
  const index = lowerBody.indexOf(lowerQuery);
  if (index < 0) return body.slice(0, radius * 2);
  const start = Math.max(0, index - radius);
  const end = Math.min(body.length, index + query.length + radius);
  const prefix = start > 0 ? "..." : "";
  const suffix = end < body.length ? "..." : "";
  return `${prefix}${body.slice(start, end).replace(/\s+/g, " ").trim()}${suffix}`;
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
  readonly upsertMailbox: (input: {
    readonly postboxId: PostboxId;
    readonly ownerThreadId: ThreadId;
    readonly baseThreadId: ThreadId;
    readonly cityId: AgentCityId | null;
    readonly harness: ProviderDriverKind | null;
    readonly modelSelection: ModelSelection;
    readonly fallbackChain: ReadonlyArray<MailboxModelFallbackEntry>;
    readonly activeFallbackIndex: number;
    readonly baseForkRunId: RunId | null;
    readonly additionalInstructions: ReadonlyArray<string>;
    readonly enabled: boolean;
    readonly now: IsoDateTime;
  }) => Effect.Effect<AgentMailbox, AgentCityError>;
  readonly getMailboxByOwnerThreadId: (
    ownerThreadId: ThreadId,
  ) => Effect.Effect<AgentMailbox | null, AgentCityError>;
  readonly getMailboxByPostboxId: (
    postboxId: PostboxId,
  ) => Effect.Effect<AgentMailbox | null, AgentCityError>;
  readonly getMailboxByBaseThreadId: (
    baseThreadId: ThreadId,
  ) => Effect.Effect<AgentMailbox | null, AgentCityError>;
  readonly listPostboxBaseThreadMap: () => Effect.Effect<
    ReadonlyMap<ThreadId, ThreadId>,
    AgentCityError
  >;
  readonly updateMailboxBaseForkRun: (input: {
    readonly postboxId: PostboxId;
    readonly baseForkRunId: RunId;
    readonly now: IsoDateTime;
  }) => Effect.Effect<AgentMailbox, AgentCityError>;
  readonly updateMailboxModelState: (input: {
    readonly postboxId: PostboxId;
    readonly modelSelection: ModelSelection;
    readonly activeFallbackIndex: number;
    readonly fallbackChain?: ReadonlyArray<MailboxModelFallbackEntry> | undefined;
    readonly now: IsoDateTime;
  }) => Effect.Effect<AgentMailbox, AgentCityError>;
  readonly appendMailboxInstruction: (input: {
    readonly postboxId: PostboxId;
    readonly instruction: string;
    readonly baseForkRunId: RunId | null;
    readonly now: IsoDateTime;
  }) => Effect.Effect<AgentMailbox, AgentCityError>;
  readonly insertMailboxMessage: (input: {
    readonly id: MailboxMessageId;
    readonly postboxId: PostboxId;
    readonly cityId: AgentCityId | null;
    readonly fromThreadId: ThreadId | null;
    readonly externalSource?: string | null | undefined;
    readonly toThreadId: ThreadId;
    readonly subject: string | null;
    readonly rawBody: string;
    readonly senderTitle?: string | null | undefined;
    readonly attemptedSteer?: boolean | undefined;
    readonly compactSummary?: string | null | undefined;
    readonly createdAt: IsoDateTime;
  }) => Effect.Effect<MailboxMessage, AgentCityError>;
  readonly markMailboxProcessing: (input: {
    readonly id: MailboxMessageId;
    readonly triageForkThreadId: ThreadId;
    readonly senderTitle?: string | null | undefined;
    readonly now: IsoDateTime;
  }) => Effect.Effect<MailboxMessage, AgentCityError>;
  readonly updateMailboxCompactSummary: (input: {
    readonly id: MailboxMessageId;
    readonly compactSummary: string;
    readonly now: IsoDateTime;
  }) => Effect.Effect<MailboxMessage, AgentCityError>;
  readonly updateMailboxTriage: (input: {
    readonly id: MailboxMessageId;
    readonly triageAction: MailboxTriageAction;
    readonly triageSummary: string;
    readonly triageReason: string;
    readonly deliveredAt: IsoDateTime | null;
    readonly deliveredRunId: RunId | null;
    readonly compactSummary?: string | null | undefined;
    readonly steered?: boolean | null | undefined;
    readonly deliveredText?: string | null | undefined;
    readonly deliveryMethod?: MailboxDeliveryMethod | null | undefined;
    readonly redirectedToThreadId?: ThreadId | null | undefined;
    readonly escalatedThreadId?: ThreadId | null | undefined;
    readonly triageForkThreadId?: ThreadId | null | undefined;
    readonly status?: PostboxMessageStatus | undefined;
    readonly deliveryMode?: PostboxDeliveryMode | null | undefined;
    readonly senderTitle?: string | null | undefined;
    readonly quotedSpans?: ReadonlyArray<string> | undefined;
    readonly actions?: ReadonlyArray<PostboxTriageActionSummary> | undefined;
    readonly replyToSenderText?: string | null | undefined;
    readonly deliveredMessageId?: MessageId | null | undefined;
    readonly incrementReAuditCount?: boolean | undefined;
    readonly updatedAt?: IsoDateTime | undefined;
  }) => Effect.Effect<MailboxMessage, AgentCityError>;
  readonly updateMailboxDelivery: (input: {
    readonly id: MailboxMessageId;
    readonly deliveredAt: IsoDateTime;
    readonly deliveredRunId: RunId | null;
    readonly deliveryMethod: MailboxDeliveryMethod;
    readonly steered?: boolean | undefined;
    readonly updatedAt: IsoDateTime;
  }) => Effect.Effect<MailboxMessage, AgentCityError>;
  readonly getMailboxMessage: (
    id: MailboxMessageId,
  ) => Effect.Effect<MailboxMessage | null, AgentCityError>;
  readonly findActiveTriageMessageByFork: (
    forkThreadId: ThreadId,
  ) => Effect.Effect<MailboxMessage | null, AgentCityError>;
  readonly listMailboxMessages: (input: {
    readonly cityId?: AgentCityId | undefined;
    readonly postboxId?: PostboxId | undefined;
    readonly toThreadId?: ThreadId | undefined;
    readonly limit?: number | undefined;
  }) => Effect.Effect<ReadonlyArray<MailboxMessage>, AgentCityError>;
  readonly browseMailboxMessages: (input: {
    readonly cityId?: AgentCityId | undefined;
    readonly postboxId?: PostboxId | undefined;
    readonly toThreadId?: ThreadId | undefined;
    readonly limit?: number | undefined;
  }) => Effect.Effect<ReadonlyArray<MailboxSummaryEntry>, AgentCityError>;
  readonly searchMailboxMessages: (input: {
    readonly query: string;
    readonly cityId?: AgentCityId | undefined;
    readonly postboxId?: PostboxId | undefined;
    readonly toThreadId?: ThreadId | undefined;
    readonly limit?: number | undefined;
  }) => Effect.Effect<ReadonlyArray<MailboxSearchMatch>, AgentCityError>;
  readonly listMessagesForReAudit: (input: {
    readonly postboxId?: PostboxId | undefined;
    readonly toThreadId?: ThreadId | undefined;
    readonly messageIds?: ReadonlyArray<MailboxMessageId> | undefined;
    readonly since?: IsoDateTime | undefined;
    readonly limit?: number | undefined;
  }) => Effect.Effect<ReadonlyArray<MailboxMessage>, AgentCityError>;
}

export class AgentCityStore extends Context.Service<AgentCityStore, AgentCityStoreShape>()(
  "t3/agentCity/AgentCityStore",
) {}

const MAILBOX_SELECT_COLUMNS = `
  id, postbox_id, city_id, from_thread_id, to_thread_id, subject, raw_body,
  triage_action, triage_summary, triage_reason, delivered_at, delivered_run_id, created_at,
  external_source, attempted_steer, steered, compact_summary, delivered_text,
  delivery_method, redirected_to_thread_id, escalated_thread_id, triage_fork_thread_id,
  re_audit_count, updated_at,
  status, delivery_mode, sender_title, quoted_spans_json, actions_json,
  reply_to_sender_text, delivered_message_id
`;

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
    CREATE TABLE IF NOT EXISTS agent_city_mailboxes (
      postbox_id TEXT PRIMARY KEY,
      owner_thread_id TEXT NOT NULL UNIQUE,
      base_thread_id TEXT NOT NULL,
      city_id TEXT,
      harness TEXT,
      model_selection_json TEXT NOT NULL,
      fallback_chain_json TEXT NOT NULL DEFAULT '[]',
      active_fallback_index INTEGER NOT NULL DEFAULT 0,
      base_fork_run_id TEXT,
      additional_instructions_json TEXT NOT NULL DEFAULT '[]',
      enabled INTEGER NOT NULL DEFAULT 1,
      created_at TEXT NOT NULL,
      updated_at TEXT NOT NULL
    )
  `.pipe(Effect.orDie);

  yield* sql`
    CREATE INDEX IF NOT EXISTS idx_agent_city_mailboxes_base_thread
      ON agent_city_mailboxes (base_thread_id)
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
      created_at TEXT NOT NULL,
      external_source TEXT,
      attempted_steer INTEGER NOT NULL DEFAULT 0,
      steered INTEGER,
      compact_summary TEXT,
      delivered_text TEXT,
      delivery_method TEXT,
      redirected_to_thread_id TEXT,
      escalated_thread_id TEXT,
      triage_fork_thread_id TEXT,
      re_audit_count INTEGER NOT NULL DEFAULT 0,
      updated_at TEXT,
      status TEXT,
      delivery_mode TEXT,
      sender_title TEXT,
      quoted_spans_json TEXT,
      actions_json TEXT,
      reply_to_sender_text TEXT,
      delivered_message_id TEXT
    )
  `.pipe(Effect.orDie);

  // Additive column migration for pre-existing databases.
  const existingColumns = yield* sql<{ readonly name: string }>`
    PRAGMA table_info(agent_city_mailbox_messages)
  `.pipe(Effect.orDie);
  const columnNames = new Set(existingColumns.map((col) => col.name));
  const additiveColumns: ReadonlyArray<readonly [string, string]> = [
    ["external_source", "ALTER TABLE agent_city_mailbox_messages ADD COLUMN external_source TEXT"],
    [
      "attempted_steer",
      "ALTER TABLE agent_city_mailbox_messages ADD COLUMN attempted_steer INTEGER NOT NULL DEFAULT 0",
    ],
    ["steered", "ALTER TABLE agent_city_mailbox_messages ADD COLUMN steered INTEGER"],
    ["compact_summary", "ALTER TABLE agent_city_mailbox_messages ADD COLUMN compact_summary TEXT"],
    ["delivered_text", "ALTER TABLE agent_city_mailbox_messages ADD COLUMN delivered_text TEXT"],
    ["delivery_method", "ALTER TABLE agent_city_mailbox_messages ADD COLUMN delivery_method TEXT"],
    [
      "redirected_to_thread_id",
      "ALTER TABLE agent_city_mailbox_messages ADD COLUMN redirected_to_thread_id TEXT",
    ],
    [
      "escalated_thread_id",
      "ALTER TABLE agent_city_mailbox_messages ADD COLUMN escalated_thread_id TEXT",
    ],
    [
      "triage_fork_thread_id",
      "ALTER TABLE agent_city_mailbox_messages ADD COLUMN triage_fork_thread_id TEXT",
    ],
    [
      "re_audit_count",
      "ALTER TABLE agent_city_mailbox_messages ADD COLUMN re_audit_count INTEGER NOT NULL DEFAULT 0",
    ],
    ["updated_at", "ALTER TABLE agent_city_mailbox_messages ADD COLUMN updated_at TEXT"],
    ["status", "ALTER TABLE agent_city_mailbox_messages ADD COLUMN status TEXT"],
    ["delivery_mode", "ALTER TABLE agent_city_mailbox_messages ADD COLUMN delivery_mode TEXT"],
    ["sender_title", "ALTER TABLE agent_city_mailbox_messages ADD COLUMN sender_title TEXT"],
    [
      "quoted_spans_json",
      "ALTER TABLE agent_city_mailbox_messages ADD COLUMN quoted_spans_json TEXT",
    ],
    ["actions_json", "ALTER TABLE agent_city_mailbox_messages ADD COLUMN actions_json TEXT"],
    [
      "reply_to_sender_text",
      "ALTER TABLE agent_city_mailbox_messages ADD COLUMN reply_to_sender_text TEXT",
    ],
    [
      "delivered_message_id",
      "ALTER TABLE agent_city_mailbox_messages ADD COLUMN delivered_message_id TEXT",
    ],
  ];
  for (const [name, ddl] of additiveColumns) {
    if (!columnNames.has(name)) {
      yield* sql.unsafe(ddl).pipe(Effect.orDie);
    }
  }

  yield* sql`
    CREATE INDEX IF NOT EXISTS idx_agent_city_mailbox_city_created
      ON agent_city_mailbox_messages (city_id, created_at DESC)
  `.pipe(Effect.orDie);

  yield* sql`
    CREATE INDEX IF NOT EXISTS idx_agent_city_mailbox_recipient_created
      ON agent_city_mailbox_messages (to_thread_id, created_at DESC)
  `.pipe(Effect.orDie);

  yield* sql`
    CREATE INDEX IF NOT EXISTS idx_agent_city_mailbox_postbox_created
      ON agent_city_mailbox_messages (postbox_id, created_at DESC)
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

  const getMailboxByPostboxId = Effect.fn("AgentCityStore.getMailboxByPostboxId")(function* (
    postboxId: PostboxId,
  ) {
    const rows = yield* sql<MailboxConfigRow>`
      SELECT postbox_id, owner_thread_id, base_thread_id, city_id, harness,
             model_selection_json, fallback_chain_json, active_fallback_index,
             base_fork_run_id, additional_instructions_json, enabled, created_at, updated_at
      FROM agent_city_mailboxes
      WHERE postbox_id = ${postboxId}
      LIMIT 1
    `.pipe(Effect.mapError(mapSqlError("Failed to query mailbox by postboxId")));
    return rows[0] === undefined ? null : mapMailboxConfigRow(rows[0]);
  });

  const getMailboxByOwnerThreadId = Effect.fn("AgentCityStore.getMailboxByOwnerThreadId")(
    function* (ownerThreadId: ThreadId) {
      const rows = yield* sql<MailboxConfigRow>`
      SELECT postbox_id, owner_thread_id, base_thread_id, city_id, harness,
             model_selection_json, fallback_chain_json, active_fallback_index,
             base_fork_run_id, additional_instructions_json, enabled, created_at, updated_at
      FROM agent_city_mailboxes
      WHERE owner_thread_id = ${ownerThreadId}
      LIMIT 1
    `.pipe(Effect.mapError(mapSqlError("Failed to query mailbox by ownerThreadId")));
      return rows[0] === undefined ? null : mapMailboxConfigRow(rows[0]);
    },
  );

  const getMailboxByBaseThreadId = Effect.fn("AgentCityStore.getMailboxByBaseThreadId")(function* (
    baseThreadId: ThreadId,
  ) {
    const rows = yield* sql<MailboxConfigRow>`
      SELECT postbox_id, owner_thread_id, base_thread_id, city_id, harness,
             model_selection_json, fallback_chain_json, active_fallback_index,
             base_fork_run_id, additional_instructions_json, enabled, created_at, updated_at
      FROM agent_city_mailboxes
      WHERE base_thread_id = ${baseThreadId}
      ORDER BY updated_at DESC
      LIMIT 1
    `.pipe(Effect.mapError(mapSqlError("Failed to query mailbox by baseThreadId")));
    return rows[0] === undefined ? null : mapMailboxConfigRow(rows[0]);
  });

  const queryMailboxRows = Effect.fn("AgentCityStore.queryMailboxRows")(function* (input: {
    readonly cityId?: AgentCityId | undefined;
    readonly postboxId?: PostboxId | undefined;
    readonly toThreadId?: ThreadId | undefined;
    readonly limit?: number | undefined;
  }) {
    const limit = Math.max(1, Math.min(200, input.limit ?? 50));
    if (input.postboxId !== undefined) {
      return yield* sql
        .unsafe<MailboxRow>(
          `SELECT ${MAILBOX_SELECT_COLUMNS}
         FROM agent_city_mailbox_messages
         WHERE postbox_id = ?
         ORDER BY created_at DESC, rowid DESC
         LIMIT ?`,
          [input.postboxId, limit],
        )
        .pipe(Effect.mapError(mapSqlError("Failed to list postbox messages")));
    }
    if (input.toThreadId !== undefined) {
      return yield* sql
        .unsafe<MailboxRow>(
          `SELECT ${MAILBOX_SELECT_COLUMNS}
         FROM agent_city_mailbox_messages
         WHERE to_thread_id = ?
         ORDER BY created_at DESC, rowid DESC
         LIMIT ?`,
          [input.toThreadId, limit],
        )
        .pipe(Effect.mapError(mapSqlError("Failed to list recipient mailbox messages")));
    }
    if (input.cityId !== undefined) {
      return yield* sql
        .unsafe<MailboxRow>(
          `SELECT ${MAILBOX_SELECT_COLUMNS}
         FROM agent_city_mailbox_messages
         WHERE city_id = ?
         ORDER BY created_at DESC, rowid DESC
         LIMIT ?`,
          [input.cityId, limit],
        )
        .pipe(Effect.mapError(mapSqlError("Failed to list city mailbox messages")));
    }
    return yield* sql
      .unsafe<MailboxRow>(
        `SELECT ${MAILBOX_SELECT_COLUMNS}
       FROM agent_city_mailbox_messages
       ORDER BY created_at DESC, rowid DESC
       LIMIT ?`,
        [limit],
      )
      .pipe(Effect.mapError(mapSqlError("Failed to list mailbox messages")));
  });

  const getMailboxMessage = Effect.fn("AgentCityStore.getMailboxMessage")(function* (
    id: MailboxMessageId,
  ) {
    const rows = yield* sql
      .unsafe<MailboxRow>(
        `SELECT ${MAILBOX_SELECT_COLUMNS}
       FROM agent_city_mailbox_messages
       WHERE id = ?
       LIMIT 1`,
        [id],
      )
      .pipe(Effect.mapError(mapSqlError("Failed to read mailbox message")));
    return rows[0] === undefined ? null : mapMailboxRow(rows[0]);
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

    upsertMailbox: Effect.fn("AgentCityStore.upsertMailbox")(function* (input) {
      const modelJson = encodeModelSelectionJson(input.modelSelection);
      const fallbackJson = encodeFallbackChainJson(input.fallbackChain);
      const instructionsJson = encodeStringArrayJson(input.additionalInstructions);

      yield* sql`
        INSERT INTO agent_city_mailboxes (
          postbox_id, owner_thread_id, base_thread_id, city_id, harness,
          model_selection_json, fallback_chain_json, active_fallback_index,
          base_fork_run_id, additional_instructions_json, enabled, created_at, updated_at
        )
        VALUES (
          ${input.postboxId}, ${input.ownerThreadId}, ${input.baseThreadId}, ${input.cityId},
          ${input.harness}, ${modelJson}, ${fallbackJson}, ${input.activeFallbackIndex},
          ${input.baseForkRunId}, ${instructionsJson}, ${input.enabled ? 1 : 0},
          ${input.now}, ${input.now}
        )
        ON CONFLICT(owner_thread_id) DO UPDATE SET
          base_thread_id = excluded.base_thread_id,
          city_id = excluded.city_id,
          harness = excluded.harness,
          model_selection_json = excluded.model_selection_json,
          fallback_chain_json = excluded.fallback_chain_json,
          active_fallback_index = excluded.active_fallback_index,
          base_fork_run_id = COALESCE(excluded.base_fork_run_id, agent_city_mailboxes.base_fork_run_id),
          additional_instructions_json = excluded.additional_instructions_json,
          enabled = excluded.enabled,
          updated_at = excluded.updated_at
      `.pipe(Effect.mapError(mapSqlError("Failed to upsert agent mailbox")));

      // Keep route table synchronized for legacy lookups.
      yield* sql`
        INSERT INTO agent_city_postbox_routes (
          postbox_id, city_id, from_role, to_role, to_thread_id, base_thread_id, enabled, created_at
        )
        VALUES (
          ${input.postboxId}, ${input.cityId}, NULL, NULL,
          ${input.ownerThreadId}, ${input.baseThreadId}, ${input.enabled ? 1 : 0}, ${input.now}
        )
        ON CONFLICT(postbox_id) DO UPDATE SET
          base_thread_id = excluded.base_thread_id,
          enabled = excluded.enabled
      `.pipe(Effect.mapError(mapSqlError("Failed to sync mailbox postbox route")));

      const reloaded = yield* getMailboxByOwnerThreadId(input.ownerThreadId);
      if (reloaded === null) {
        return yield* new AgentCityError({
          code: "internal",
          message: `Mailbox for thread ${input.ownerThreadId} could not be reloaded.`,
        });
      }
      return reloaded;
    }),

    getMailboxByOwnerThreadId,
    getMailboxByPostboxId,
    getMailboxByBaseThreadId,

    listPostboxBaseThreadMap: Effect.fn("AgentCityStore.listPostboxBaseThreadMap")(function* () {
      const rows = yield* sql<{
        readonly base_thread_id: string;
        readonly owner_thread_id: string;
      }>`
        SELECT base_thread_id, owner_thread_id
        FROM agent_city_mailboxes
      `.pipe(Effect.mapError(mapSqlError("Failed to list postbox base threads")));
      const routeRows = yield* sql<{
        readonly base_thread_id: string | null;
        readonly to_thread_id: string;
      }>`
        SELECT base_thread_id, to_thread_id
        FROM agent_city_postbox_routes
        WHERE base_thread_id IS NOT NULL
      `.pipe(Effect.mapError(mapSqlError("Failed to list postbox route base threads")));
      const map = new Map<ThreadId, ThreadId>();
      for (const row of routeRows) {
        if (row.base_thread_id !== null) {
          map.set(ThreadId.make(row.base_thread_id), ThreadId.make(row.to_thread_id));
        }
      }
      for (const row of rows) {
        map.set(ThreadId.make(row.base_thread_id), ThreadId.make(row.owner_thread_id));
      }
      return map as ReadonlyMap<ThreadId, ThreadId>;
    }),

    updateMailboxBaseForkRun: Effect.fn("AgentCityStore.updateMailboxBaseForkRun")(
      function* (input) {
        yield* sql`
        UPDATE agent_city_mailboxes
        SET base_fork_run_id = ${input.baseForkRunId},
            updated_at = ${input.now}
        WHERE postbox_id = ${input.postboxId}
      `.pipe(Effect.mapError(mapSqlError("Failed to update mailbox base fork run")));
        const reloaded = yield* getMailboxByPostboxId(input.postboxId);
        if (reloaded === null) {
          return yield* new AgentCityError({
            code: "not_found",
            message: `Mailbox ${input.postboxId} was not found.`,
          });
        }
        return reloaded;
      },
    ),

    updateMailboxModelState: Effect.fn("AgentCityStore.updateMailboxModelState")(function* (input) {
      const modelJson = encodeModelSelectionJson(input.modelSelection);
      if (input.fallbackChain !== undefined) {
        const fallbackJson = encodeFallbackChainJson(input.fallbackChain);
        yield* sql`
          UPDATE agent_city_mailboxes
          SET model_selection_json = ${modelJson},
              fallback_chain_json = ${fallbackJson},
              active_fallback_index = ${input.activeFallbackIndex},
              updated_at = ${input.now}
          WHERE postbox_id = ${input.postboxId}
        `.pipe(Effect.mapError(mapSqlError("Failed to update mailbox model and fallback state")));
      } else {
        yield* sql`
          UPDATE agent_city_mailboxes
          SET model_selection_json = ${modelJson},
              active_fallback_index = ${input.activeFallbackIndex},
              updated_at = ${input.now}
          WHERE postbox_id = ${input.postboxId}
        `.pipe(Effect.mapError(mapSqlError("Failed to update mailbox model state")));
      }
      const reloaded = yield* getMailboxByPostboxId(input.postboxId);
      if (reloaded === null) {
        return yield* new AgentCityError({
          code: "not_found",
          message: `Mailbox ${input.postboxId} was not found.`,
        });
      }
      return reloaded;
    }),

    appendMailboxInstruction: Effect.fn("AgentCityStore.appendMailboxInstruction")(
      function* (input) {
        const existing = yield* getMailboxByPostboxId(input.postboxId);
        if (existing === null) {
          return yield* new AgentCityError({
            code: "not_found",
            message: `Mailbox ${input.postboxId} was not found.`,
          });
        }
        const nextInstructions = [...existing.additionalInstructions, input.instruction];
        const nextJson = encodeStringArrayJson(nextInstructions);
        const nextForkRun = input.baseForkRunId ?? existing.baseForkRunId;
        yield* sql`
        UPDATE agent_city_mailboxes
        SET additional_instructions_json = ${nextJson},
            base_fork_run_id = ${nextForkRun},
            updated_at = ${input.now}
        WHERE postbox_id = ${input.postboxId}
      `.pipe(Effect.mapError(mapSqlError("Failed to append mailbox instruction")));
        const reloaded = yield* getMailboxByPostboxId(input.postboxId);
        if (reloaded === null) {
          return yield* new AgentCityError({
            code: "not_found",
            message: `Mailbox ${input.postboxId} was not found.`,
          });
        }
        return reloaded;
      },
    ),

    insertMailboxMessage: Effect.fn("AgentCityStore.insertMailboxMessage")(function* (input) {
      const attemptedSteer = input.attemptedSteer === true;
      const externalSource = input.externalSource ?? null;
      const compactSummary = input.compactSummary ?? null;
      const senderTitle = input.senderTitle ?? null;
      yield* sql`
        INSERT INTO agent_city_mailbox_messages (
          id, postbox_id, city_id, from_thread_id, to_thread_id, subject, raw_body, created_at,
          external_source, attempted_steer, compact_summary, re_audit_count, updated_at,
          status, sender_title
        )
        VALUES (
          ${input.id}, ${input.postboxId}, ${input.cityId}, ${input.fromThreadId},
          ${input.toThreadId}, ${input.subject}, ${input.rawBody}, ${input.createdAt},
          ${externalSource}, ${attemptedSteer ? 1 : 0}, ${compactSummary}, 0, ${input.createdAt},
          ${"processing"}, ${senderTitle}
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
        externalSource,
        attemptedSteer,
        steered: null,
        compactSummary,
        deliveredText: null,
        deliveryMethod: null,
        redirectedToThreadId: null,
        escalatedThreadId: null,
        triageForkThreadId: null,
        reAuditCount: NonNegativeInt.make(0),
        updatedAt: input.createdAt,
        status: "processing",
        deliveryMode: null,
        senderTitle,
        quotedSpans: [],
        actions: [],
        replyToSenderText: null,
        deliveredMessageId: null,
      };
    }),

    markMailboxProcessing: Effect.fn("AgentCityStore.markMailboxProcessing")(function* (input) {
      yield* sql`
        UPDATE agent_city_mailbox_messages
        SET triage_fork_thread_id = ${input.triageForkThreadId},
            status = ${"processing"},
            sender_title = COALESCE(${input.senderTitle ?? null}, sender_title),
            updated_at = ${input.now}
        WHERE id = ${input.id}
      `.pipe(Effect.mapError(mapSqlError("Failed to mark mailbox message processing")));
      const reloaded = yield* getMailboxMessage(input.id);
      if (reloaded === null) {
        return yield* new AgentCityError({
          code: "not_found",
          message: `Mailbox message ${input.id} not found.`,
        });
      }
      return reloaded;
    }),

    updateMailboxCompactSummary: Effect.fn("AgentCityStore.updateMailboxCompactSummary")(
      function* (input) {
        yield* sql`
        UPDATE agent_city_mailbox_messages
        SET compact_summary = ${input.compactSummary},
            updated_at = ${input.now}
        WHERE id = ${input.id}
      `.pipe(Effect.mapError(mapSqlError("Failed to update mailbox compact summary")));
        const reloaded = yield* getMailboxMessage(input.id);
        if (reloaded === null) {
          return yield* new AgentCityError({
            code: "not_found",
            message: `Mailbox message ${input.id} not found.`,
          });
        }
        return reloaded;
      },
    ),

    updateMailboxTriage: Effect.fn("AgentCityStore.updateMailboxTriage")(function* (input) {
      const existing = yield* getMailboxMessage(input.id);
      if (existing === null) {
        return yield* new AgentCityError({
          code: "not_found",
          message: `Mailbox message ${input.id} not found.`,
        });
      }
      const nextCompactSummary =
        input.compactSummary !== undefined
          ? input.compactSummary
          : (existing.compactSummary ?? null);
      const nextSteered =
        input.steered !== undefined
          ? input.steered === null
            ? null
            : input.steered
              ? 1
              : 0
          : existing.steered === undefined || existing.steered === null
            ? null
            : existing.steered
              ? 1
              : 0;
      const nextDeliveredText =
        input.deliveredText !== undefined ? input.deliveredText : (existing.deliveredText ?? null);
      const nextDeliveryMethod =
        input.deliveryMethod !== undefined
          ? input.deliveryMethod
          : (existing.deliveryMethod ?? null);
      const nextRedirectedTo =
        input.redirectedToThreadId !== undefined
          ? input.redirectedToThreadId
          : (existing.redirectedToThreadId ?? null);
      const nextEscalated =
        input.escalatedThreadId !== undefined
          ? input.escalatedThreadId
          : (existing.escalatedThreadId ?? null);
      const nextFork =
        input.triageForkThreadId !== undefined
          ? input.triageForkThreadId
          : (existing.triageForkThreadId ?? null);
      const nextReAuditCount = (existing.reAuditCount ?? 0) + (input.incrementReAuditCount ? 1 : 0);
      const nextUpdatedAt =
        input.updatedAt ?? input.deliveredAt ?? existing.updatedAt ?? existing.createdAt;
      const nextQuotedSpans =
        input.quotedSpans !== undefined ? input.quotedSpans : (existing.quotedSpans ?? []);
      const nextActions = input.actions !== undefined ? input.actions : (existing.actions ?? []);
      const nextStatus =
        input.status ?? parsePostboxStatus(null, input.triageAction, nextDeliveryMethod);
      const nextDeliveryMode =
        input.deliveryMode !== undefined
          ? input.deliveryMode
          : parsePostboxDeliveryMode(null, input.triageAction, nextQuotedSpans);
      const nextSenderTitle =
        input.senderTitle !== undefined ? input.senderTitle : (existing.senderTitle ?? null);
      const nextReplyToSenderText =
        input.replyToSenderText !== undefined
          ? input.replyToSenderText
          : (existing.replyToSenderText ?? null);
      const nextDeliveredMessageId =
        input.deliveredMessageId !== undefined
          ? input.deliveredMessageId
          : (existing.deliveredMessageId ?? null);
      const quotedSpansJson = encodeStringArrayJson(nextQuotedSpans);
      const actionsJson = encodePostboxActionsJson(nextActions);

      yield* sql`
        UPDATE agent_city_mailbox_messages
        SET triage_action = ${input.triageAction},
            triage_summary = ${input.triageSummary},
            triage_reason = ${input.triageReason},
            delivered_at = ${input.deliveredAt},
            delivered_run_id = ${input.deliveredRunId},
            compact_summary = ${nextCompactSummary},
            steered = ${nextSteered},
            delivered_text = ${nextDeliveredText},
            delivery_method = ${nextDeliveryMethod},
            redirected_to_thread_id = ${nextRedirectedTo},
            escalated_thread_id = ${nextEscalated},
            triage_fork_thread_id = ${nextFork},
            re_audit_count = ${nextReAuditCount},
            updated_at = ${nextUpdatedAt},
            status = ${nextStatus},
            delivery_mode = ${nextDeliveryMode},
            sender_title = ${nextSenderTitle},
            quoted_spans_json = ${quotedSpansJson},
            actions_json = ${actionsJson},
            reply_to_sender_text = ${nextReplyToSenderText},
            delivered_message_id = ${nextDeliveredMessageId}
        WHERE id = ${input.id}
      `.pipe(Effect.mapError(mapSqlError("Failed to update mailbox triage")));

      const reloaded = yield* getMailboxMessage(input.id);
      if (reloaded === null) {
        return yield* new AgentCityError({
          code: "not_found",
          message: `Mailbox message ${input.id} not found.`,
        });
      }
      return reloaded;
    }),

    updateMailboxDelivery: Effect.fn("AgentCityStore.updateMailboxDelivery")(function* (input) {
      const existing = yield* getMailboxMessage(input.id);
      if (existing === null) {
        return yield* new AgentCityError({
          code: "not_found",
          message: `Mailbox message ${input.id} not found.`,
        });
      }
      const nextSteered =
        input.steered !== undefined
          ? input.steered
            ? 1
            : 0
          : existing.steered === undefined || existing.steered === null
            ? null
            : existing.steered
              ? 1
              : 0;
      yield* sql`
        UPDATE agent_city_mailbox_messages
        SET delivered_at = ${input.deliveredAt},
            delivered_run_id = ${input.deliveredRunId},
            delivery_method = ${input.deliveryMethod},
            steered = ${nextSteered},
            updated_at = ${input.updatedAt}
        WHERE id = ${input.id}
      `.pipe(Effect.mapError(mapSqlError("Failed to update mailbox delivery")));
      const reloaded = yield* getMailboxMessage(input.id);
      if (reloaded === null) {
        return yield* new AgentCityError({
          code: "not_found",
          message: `Mailbox message ${input.id} not found.`,
        });
      }
      return reloaded;
    }),

    getMailboxMessage,

    findActiveTriageMessageByFork: Effect.fn("AgentCityStore.findActiveTriageMessageByFork")(
      function* (forkThreadId) {
        const rows = yield* sql
          .unsafe<MailboxRow>(
            `SELECT ${MAILBOX_SELECT_COLUMNS}
         FROM agent_city_mailbox_messages
         WHERE triage_fork_thread_id = ? AND status = 'processing'
         ORDER BY created_at DESC, rowid DESC
         LIMIT 1`,
            [forkThreadId],
          )
          .pipe(Effect.mapError(mapSqlError("Failed to look up active postbox triage fork")));
        return rows[0] === undefined ? null : mapMailboxRow(rows[0]);
      },
    ),

    listMailboxMessages: Effect.fn("AgentCityStore.listMailboxMessages")(function* (input) {
      const rows = yield* queryMailboxRows(input);
      return rows.map(mapMailboxRow);
    }),

    browseMailboxMessages: Effect.fn("AgentCityStore.browseMailboxMessages")(function* (input) {
      const rows = yield* queryMailboxRows(input);
      return rows.map(mapMailboxSummaryRow);
    }),

    searchMailboxMessages: Effect.fn("AgentCityStore.searchMailboxMessages")(function* (input) {
      const limit = Math.max(1, Math.min(200, input.limit ?? 50));
      const trimmedQuery = input.query.trim();
      const pattern = `%${trimmedQuery.toLowerCase()}%`;

      const clauses: string[] = [
        "(LOWER(COALESCE(compact_summary, '')) LIKE ? OR LOWER(COALESCE(triage_summary, '')) LIKE ? OR LOWER(raw_body) LIKE ? OR LOWER(COALESCE(subject, '')) LIKE ?)",
      ];
      const params: Array<string | number> = [pattern, pattern, pattern, pattern];

      if (input.postboxId !== undefined) {
        clauses.push("postbox_id = ?");
        params.push(input.postboxId);
      } else if (input.toThreadId !== undefined) {
        clauses.push("to_thread_id = ?");
        params.push(input.toThreadId);
      } else if (input.cityId !== undefined) {
        clauses.push("city_id = ?");
        params.push(input.cityId);
      }
      params.push(limit);

      const rows = yield* sql
        .unsafe<MailboxRow>(
          `SELECT ${MAILBOX_SELECT_COLUMNS}
         FROM agent_city_mailbox_messages
         WHERE ${clauses.join(" AND ")}
         ORDER BY created_at DESC, rowid DESC
         LIMIT ?`,
          params,
        )
        .pipe(Effect.mapError(mapSqlError("Failed to search mailbox messages")));

      const lowerQuery = trimmedQuery.toLowerCase();
      return rows.map((row): MailboxSearchMatch => {
        const summary = mapMailboxSummaryRow(row);
        const matchedIn: MailboxSearchField[] = [];
        const summaryText = (row.compact_summary ?? row.triage_summary ?? "").toLowerCase();
        if (summaryText.includes(lowerQuery)) matchedIn.push("summary");
        if (row.raw_body.toLowerCase().includes(lowerQuery)) matchedIn.push("body");
        if ((row.subject ?? "").toLowerCase().includes(lowerQuery)) matchedIn.push("subject");
        return {
          ...summary,
          matchedIn,
          bodyExcerpt: matchedIn.includes("body")
            ? makeBodyExcerpt(row.raw_body, trimmedQuery)
            : null,
        };
      });
    }),

    listMessagesForReAudit: Effect.fn("AgentCityStore.listMessagesForReAudit")(function* (input) {
      const limit = Math.max(1, Math.min(100, input.limit ?? 20));
      const clauses: string[] = [];
      const params: Array<string | number> = [];

      if (input.postboxId !== undefined) {
        clauses.push("postbox_id = ?");
        params.push(input.postboxId);
      } else if (input.toThreadId !== undefined) {
        clauses.push("to_thread_id = ?");
        params.push(input.toThreadId);
      }
      if (input.since !== undefined) {
        clauses.push("created_at >= ?");
        params.push(input.since);
      }
      if (input.messageIds !== undefined && input.messageIds.length > 0) {
        const placeholders = input.messageIds.map(() => "?").join(", ");
        clauses.push(`id IN (${placeholders})`);
        params.push(...input.messageIds);
      }
      const whereClause = clauses.length > 0 ? `WHERE ${clauses.join(" AND ")}` : "";
      params.push(limit);

      const rows = yield* sql
        .unsafe<MailboxRow>(
          `SELECT ${MAILBOX_SELECT_COLUMNS}
         FROM agent_city_mailbox_messages
         ${whereClause}
         ORDER BY created_at DESC, rowid DESC
         LIMIT ?`,
          params,
        )
        .pipe(Effect.mapError(mapSqlError("Failed to query mailbox messages for re-audit")));
      return rows.map(mapMailboxRow);
    }),
  });
});

export const layer = Layer.effect(AgentCityStore, make);
