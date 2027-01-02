// oxlint-disable effecttsgo/node-builtin-import -- Kept sessions are native processes found through unix sockets and record files.
// oxlint-disable effecttsgo/global-timers -- A detach waits on a native child's exit and clears its deadline on every path.
/**
 * Opt-in: Claude and Codex run under `t3-session-keeper`, which owns the CLI and only copies its
 * stdio. At shutdown a busy session detaches instead of stopping; its keeper holds the output until
 * the next server reattaches it through a continuation run.
 */
import * as NodeChildProcess from "node:child_process";
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodeNet from "node:net";
import * as NodePath from "node:path";

import {
  NodeId,
  ProviderSessionId,
  ProviderThreadId,
  ProviderTurnId,
  RunAttemptId,
  RunId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import {
  OrchestrationV2AppThread,
  OrchestrationV2PendingBackgroundTask,
  OrchestrationV2ProviderThread,
  OrchestrationV2Subagent,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";
import * as Context from "effect/Context";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

import * as ServerConfig from "../config.ts";
import {
  exportActiveThreadCredentials,
  PersistedMcpCredential,
} from "../mcp/McpSessionRegistry.ts";

const KEEP_SESSIONS_ENV = "T3CODE_KEEP_SESSIONS";
const SESSION_KEEPER_PATH_ENV = "T3CODE_SESSION_KEEPER_PATH";
/** The keeper's exit code after letting go of a session that keeps running. */
const DETACHED_EXIT_CODE = 75;
const DETACH_DEADLINE_MS = 10_000;
const SHUTDOWN_SIGNALS = ["SIGTERM", "SIGINT"] as const;
const RESERVED_KEPT_STATE_FILES = new Set(["mcp-gateway.json", "async-inbox.json"]);

/** Whether a launcher exit was a detach, after which its session lives on in the keeper. */
export const isDetachedExit = (code: number | null, signal: NodeJS.Signals | null) =>
  code === DETACHED_EXIT_CODE || signal === "SIGUSR1";

/**
 * Remembers JSON-RPC requests a provider still waits on, so a successor can show them again.
 * It only reads the stream. Claude needs none: its CLI re-sends open prompts on `initialize`.
 * With `replyMethods`, it also tracks the client's own open requests and the results of those
 * methods, for a successor that answers a handshake itself instead of repeating it (ACP).
 */
export class PendingRequests {
  private readonly open = new Map<string, string>();
  private readonly clientOpen = new Map<string, string>();
  private readonly replies = new Map<string, string>();
  private outputTail = "";
  private inputTail = "";
  private inputFrozen = false;

  private readonly replyMethods: ReadonlySet<string> | undefined;

  constructor(replyMethods?: ReadonlySet<string>) {
    this.replyMethods = replyMethods;
  }

  output(chunk: Buffer | string): void {
    this.outputTail = this.scan(this.outputTail + chunk.toString(), (line, message) => {
      if ("method" in message && "id" in message) {
        this.open.set(String(message.id), line);
        return;
      }
      if (this.replyMethods === undefined || !("id" in message)) return;
      const id = String(message.id);
      const method = this.clientOpen.get(id);
      if (method === undefined) return;
      this.clientOpen.delete(id);
      if (this.replyMethods.has(method) && "result" in message) {
        this.replies.set(method, JSON.stringify(message.result));
      }
    });
  }

  /** Answers written after a detach request never reach the provider, so they no longer count. */
  freezeInput(): void {
    this.inputFrozen = true;
  }

  input(chunk: Buffer | string): void {
    if (this.inputFrozen) return;
    this.inputTail = this.scan(this.inputTail + chunk.toString(), (_line, message) => {
      if (!("id" in message)) return;
      if (!("method" in message)) this.open.delete(String(message.id));
      else if (this.replyMethods !== undefined) {
        this.clientOpen.set(String(message.id), String(message.method));
      }
    });
  }

  lines(): ReadonlyArray<string> {
    return [...this.open.values()];
  }

  /** Takes over what a predecessor left open, so another restart keeps it as well. */
  restore(record: {
    readonly replies?: ReadonlyArray<{ readonly method: string; readonly result: string }>;
    readonly clientRequests?: ReadonlyArray<{ readonly id: string; readonly method: string }>;
  }): void {
    for (const { method, result } of record.replies ?? []) this.replies.set(method, result);
    for (const { id, method } of record.clientRequests ?? []) this.clientOpen.set(id, method);
  }

  /** The client's own requests the provider has not answered yet. */
  clientRequests(): ReadonlyArray<{ readonly id: string; readonly method: string }> {
    return [...this.clientOpen].map(([id, method]) => ({ id, method }));
  }

  /** The latest result of each tracked method, as JSON. */
  replyResults(): ReadonlyArray<{ readonly method: string; readonly result: string }> {
    return [...this.replies].map(([method, result]) => ({ method, result }));
  }

  private scan(text: string, visit: (line: string, message: Record<string, unknown>) => void) {
    const lines = text.split("\n");
    const tail = lines.pop() ?? "";
    for (const line of lines) {
      // Cheap filter before parsing: only requests and responses carry an id.
      if (!line.includes('"id"')) continue;
      const message = Option.getOrUndefined(decodeLine(line));
      if (typeof message === "object" && message !== null) {
        visit(line, message as Record<string, unknown>);
      }
    }
    return tail;
  }
}

const KeptTextSegment = Schema.Struct({
  nativeItemId: Schema.String,
  sourceMessageId: Schema.optionalKey(Schema.NullOr(Schema.String)),
  text: Schema.String,
  startedAt: Schema.String,
  finalAnswer: Schema.optionalKey(Schema.Boolean),
});
export type KeptTextSegment = typeof KeptTextSegment.Type;

const KeptAcpToolState = Schema.Struct({
  toolCallId: Schema.String,
  kind: Schema.optionalKey(Schema.String),
  title: Schema.optionalKey(Schema.String),
  status: Schema.optionalKey(
    Schema.Literals(["pending", "inProgress", "requiresAction", "completed", "failed"]),
  ),
  command: Schema.optionalKey(Schema.String),
  detail: Schema.optionalKey(Schema.String),
  data: Schema.Record(Schema.String, Schema.Unknown),
  startedAt: Schema.optionalKey(Schema.String),
  backgroundCommandTaskId: Schema.optionalKey(Schema.String),
});
export type KeptAcpToolState = typeof KeptAcpToolState.Type;

const KeptAcpTurnSnapshot = Schema.Struct({
  nativeTurnId: Schema.String,
  nextAssistantSegment: Schema.Number,
  nextReasoningSegment: Schema.Number,
  nextUserSegment: Schema.Number,
  assistant: Schema.optionalKey(KeptTextSegment),
  reasoning: Schema.optionalKey(KeptTextSegment),
  closedNamedAssistant: Schema.optionalKey(Schema.Array(KeptTextSegment)),
  closedNamedReasoning: Schema.optionalKey(Schema.Array(KeptTextSegment)),
  itemOrdinals: Schema.Array(Schema.Tuple([Schema.String, Schema.Number])),
  promptSettled: Schema.optionalKey(Schema.Boolean),
  replyOpen: Schema.optionalKey(Schema.Boolean),
  openTools: Schema.optionalKey(Schema.Array(KeptAcpToolState)),
  runningBackgroundTaskIds: Schema.optionalKey(Schema.Array(Schema.String)),
});
export type KeptAcpTurnSnapshot = typeof KeptAcpTurnSnapshot.Type;

const KeptClaudeTurnSnapshot = Schema.Struct({
  nativeTurnId: Schema.String,
  streamMessageId: Schema.NullOr(Schema.String),
  assistantNextBlockIndex: Schema.Array(Schema.Tuple([Schema.String, Schema.Number])),
  assistantSnapshotBlockIndex: Schema.Array(Schema.Tuple([Schema.String, Schema.Number])),
  reasoningNextBlockIndex: Schema.Array(Schema.Tuple([Schema.String, Schema.Number])),
  assistantStreamBlocks: Schema.Array(
    Schema.Struct({
      blockIndex: Schema.Number,
      itemId: Schema.String,
      text: Schema.String,
      startedAt: Schema.String,
    }),
  ),
  reasoningStreamBlocks: Schema.Array(
    Schema.Struct({
      blockIndex: Schema.Number,
      itemId: Schema.String,
      text: Schema.String,
      startedAt: Schema.String,
      ordinal: Schema.Number,
    }),
  ),
  itemOrdinals: Schema.Array(Schema.Tuple([Schema.String, Schema.Number])),
  emittedAssistantItemIds: Schema.Array(Schema.String),
});
export type KeptClaudeTurnSnapshot = typeof KeptClaudeTurnSnapshot.Type;

const KeptCodexTurnSnapshot = Schema.Struct({
  nativeTurnId: Schema.String,
  agentMessages: Schema.Array(
    Schema.Struct({
      itemId: Schema.String,
      text: Schema.String,
    }),
  ),
  reasoningParts: Schema.Array(
    Schema.Struct({
      key: Schema.String,
      nativeItemId: Schema.String,
      stream: Schema.Literals(["summary", "content"]),
      index: Schema.Number,
      text: Schema.String,
    }),
  ),
  planItems: Schema.Array(
    Schema.Struct({
      itemId: Schema.String,
      text: Schema.String,
    }),
  ),
  itemPositions: Schema.Array(
    Schema.Tuple([
      Schema.String,
      Schema.Struct({
        ordinal: Schema.Number,
        startedAt: Schema.String,
      }),
    ]),
  ),
});
export type KeptCodexTurnSnapshot = typeof KeptCodexTurnSnapshot.Type;

const JsonOrchestrationV2ProviderThread = Schema.toCodecJson(OrchestrationV2ProviderThread);
const JsonOrchestrationV2AppThread = Schema.toCodecJson(OrchestrationV2AppThread);
const JsonOrchestrationV2Subagent = Schema.toCodecJson(OrchestrationV2Subagent);

const KeptCodexParentTurnRef = Schema.Struct({
  nativeTurnId: Schema.String,
  providerTurnId: ProviderTurnId,
  providerTurnOrdinal: Schema.Number,
  rootNodeId: NodeId,
  itemParentNodeId: NodeId,
  runId: Schema.NullOr(RunId),
  attemptId: RunAttemptId,
});

const KeptCodexSubagentActiveTurnSnapshot = Schema.Struct({
  turn: KeptCodexTurnSnapshot,
  providerTurnId: ProviderTurnId,
  providerTurnOrdinal: Schema.Number,
  providerNodeId: NodeId,
  providerNodeStartedAt: Schema.NullOr(Schema.String),
  startedAt: Schema.String,
});

const KeptCodexSubagentSnapshot = Schema.Struct({
  nativeThreadId: Schema.String,
  parentNativeThreadId: Schema.NullOr(Schema.String),
  parentTurn: Schema.optionalKey(KeptCodexParentTurnRef),
  providerThread: JsonOrchestrationV2ProviderThread,
  childThread: JsonOrchestrationV2AppThread,
  subagentNodeId: NodeId,
  childRootNodeId: NodeId,
  childThreadId: ThreadId,
  nativeTurnIds: Schema.Array(Schema.String),
  startedAt: Schema.String,
  turnItemId: TurnItemId,
  turnItemOrdinal: Schema.Number,
  task: JsonOrchestrationV2Subagent,
  activeTurn: Schema.optionalKey(KeptCodexSubagentActiveTurnSnapshot),
});
export type KeptCodexSubagentSnapshot = typeof KeptCodexSubagentSnapshot.Type;

const KeptClaudeSubagentSnapshot = Schema.Struct({
  taskId: Schema.String,
  task: JsonOrchestrationV2Subagent,
  nativeTaskType: Schema.optionalKey(Schema.String),
  rootNodeId: NodeId,
  childThreadId: ThreadId,
  childThread: Schema.NullOr(JsonOrchestrationV2AppThread),
  childRootNodeId: NodeId,
  turnItemId: TurnItemId,
  turnItemOrdinal: Schema.Number,
  providerTurnId: ProviderTurnId,
  runToolUseId: Schema.NullOr(Schema.String),
  effort: Schema.optionalKey(Schema.String),
  nextChildItemOrdinal: Schema.Number,
  resultNativeItemId: Schema.String,
  resultItemOrdinal: Schema.NullOr(Schema.Number),
  lastAssistantText: Schema.NullOr(Schema.String),
  lastAssistantMessageId: Schema.NullOr(Schema.String),
  receivedStreamedStep: Schema.optionalKey(Schema.Boolean),
  progressStepCount: Schema.optionalKey(Schema.Number),
  inActiveTurn: Schema.optionalKey(Schema.Boolean),
  backgrounded: Schema.optionalKey(Schema.Boolean),
});
export type KeptClaudeSubagentSnapshot = typeof KeptClaudeSubagentSnapshot.Type;

/** What a busy session needs to continue on the next server. */
const KeptConsumer = Schema.Struct({
  threadId: ThreadId,
  providerThreadId: ProviderThreadId,
  nativeTurnIds: Schema.Array(Schema.String),
  runId: Schema.optionalKey(RunId),
  attemptId: Schema.optionalKey(RunAttemptId),
  providerTurnId: Schema.optionalKey(ProviderTurnId),
  providerTurnOrdinal: Schema.optionalKey(Schema.Number),
  continueRun: Schema.optionalKey(Schema.Boolean),
  acpTurn: Schema.optionalKey(KeptAcpTurnSnapshot),
  claudeTurn: Schema.optionalKey(KeptClaudeTurnSnapshot),
  claudeSubagents: Schema.optionalKey(Schema.Array(KeptClaudeSubagentSnapshot)),
  codexTurn: Schema.optionalKey(KeptCodexTurnSnapshot),
  codexSubagents: Schema.optionalKey(Schema.Array(KeptCodexSubagentSnapshot)),
});
export type KeptConsumer = typeof KeptConsumer.Type;

const KeptAcpDetachedCommand = Schema.Struct({
  kind: Schema.Literals(["background_command", "unawaited_tool"]),
  nativeThreadId: Schema.String,
  toolCallId: Schema.String,
  backgroundCommandTaskId: Schema.optionalKey(Schema.String),
  description: Schema.optionalKey(Schema.String),
  command: Schema.optionalKey(Schema.String),
  title: Schema.optionalKey(Schema.String),
  status: Schema.optionalKey(
    Schema.Literals(["pending", "inProgress", "requiresAction", "completed", "failed"]),
  ),
  awaited: Schema.optionalKey(Schema.Boolean),
  awaitedAtMs: Schema.optionalKey(Schema.Number),
  holdExpired: Schema.optionalKey(Schema.Boolean),
});

const KeptAcpRestoredAwaitedTask = Schema.Struct({
  nativeThreadId: Schema.String,
  task: OrchestrationV2PendingBackgroundTask,
  awaitedAtMs: Schema.optionalKey(Schema.Number),
});

const KeptAcpSubagentSnapshot = Schema.Struct({
  nativeTaskId: Schema.String,
  rootSessionId: Schema.String,
  childThreadId: ThreadId,
  childRootNodeId: NodeId,
  turnItemId: TurnItemId,
  turnItemOrdinal: Schema.Number,
  providerTurnId: ProviderTurnId,
  parentProviderThreadId: ProviderThreadId,
  childSessionId: Schema.NullOr(Schema.String),
  workerIds: Schema.optionalKey(Schema.Array(Schema.String)),
  assistantText: Schema.optionalKey(Schema.String),
  task: JsonOrchestrationV2Subagent,
});

const KeptAcpClientTerminal = Schema.Struct({
  terminalId: Schema.String,
  sessionId: Schema.String,
  commandLine: Schema.String,
  socket: Schema.optionalKey(Schema.NullOr(Schema.String)),
  unit: Schema.optionalKey(Schema.NullOr(Schema.String)),
  output: Schema.String,
  truncated: Schema.Boolean,
  limit: Schema.Number,
  exitStatus: Schema.optionalKey(
    Schema.Struct({
      exitCode: Schema.NullOr(Schema.Number),
      signal: Schema.NullOr(Schema.String),
    }),
  ),
  released: Schema.Boolean,
});

const KeptAcpBackgroundSnapshot = Schema.Struct({
  runningBackgroundTaskIds: Schema.optionalKey(Schema.Array(Schema.String)),
  detachedCommands: Schema.optionalKey(Schema.Array(KeptAcpDetachedCommand)),
  restoredDetachedAwaitedTasks: Schema.optionalKey(Schema.Array(KeptAcpRestoredAwaitedTask)),
  holdExpiredCommandIds: Schema.optionalKey(Schema.Array(Schema.String)),
  idleOutlivingSubagents: Schema.optionalKey(Schema.Array(KeptAcpSubagentSnapshot)),
  carryoverSubagents: Schema.optionalKey(
    Schema.Struct({
      sessionId: Schema.String,
      projectsLateUpdates: Schema.Boolean,
      subagents: Schema.Array(KeptAcpSubagentSnapshot),
    }),
  ),
  wakeBuffer: Schema.optionalKey(Schema.Array(Schema.Unknown)),
  midTurnUnreportedCompletedTaskIds: Schema.optionalKey(Schema.Array(Schema.String)),
  unassignedEndedDetachedAwaitedIds: Schema.optionalKey(Schema.Array(Schema.String)),
  clientTerminals: Schema.optionalKey(Schema.Array(KeptAcpClientTerminal)),
});
export type KeptAcpBackgroundSnapshot = typeof KeptAcpBackgroundSnapshot.Type;

const KeptSession = Schema.Struct({
  providerSessionId: ProviderSessionId,
  driver: ProviderDriverKind,
  threadId: ThreadId,
  providerThreadId: ProviderThreadId,
  socket: Schema.String,
  unit: Schema.NullOr(Schema.String),
  /** Provider requests that were waiting for an answer when the session detached. */
  pending: Schema.Array(Schema.String),
  /** Native turns in flight, for providers that must be told which turn they continue. */
  nativeTurnIds: Schema.Array(Schema.String),
  consumers: Schema.optionalKey(Schema.Array(KeptConsumer)),
  /** Whether a continuation run picks the session up, or its next turn reattaches it. */
  continueRun: Schema.Boolean,
  /** Handshake results a successor answers itself instead of repeating the handshake (ACP). */
  replies: Schema.optionalKey(
    Schema.Array(Schema.Struct({ method: Schema.String, result: Schema.String })),
  ),
  /** The client's own requests still open at the detach, such as an ACP prompt in flight. */
  clientRequests: Schema.optionalKey(
    Schema.Array(Schema.Struct({ id: Schema.String, method: Schema.String })),
  ),
  /** Running ACP background task ids when detached between turns. */
  acpRunningBackgroundTaskIds: Schema.optionalKey(Schema.Array(Schema.String)),
  /** Full ACP background tracking state preserved across consecutive reloads. */
  acpBackground: Schema.optionalKey(KeptAcpBackgroundSnapshot),
  /** Optional ACP runtime mode key (e.g. local gateway vs OAuth) preserved across reloads. */
  acpRuntimeModeKey: Schema.optionalKey(Schema.String),
  /** SHA-256 hashes and scopes of MCP bearer tokens still held by the kept subprocess. */
  mcpCredentials: Schema.optionalKey(Schema.Array(PersistedMcpCredential)),
});
export type KeptSession = typeof KeptSession.Type;
const decodeKeptSession = Schema.decodeUnknownOption(Schema.fromJsonString(KeptSession));
const encodeKeptSession = Schema.encodeSync(Schema.fromJsonString(KeptSession));
const decodeLine = Schema.decodeUnknownOption(Schema.fromJsonString(Schema.Unknown));

export interface SessionActivity {
  readonly busy: boolean;
  readonly threadId: ThreadId;
  readonly providerThreadId: ProviderThreadId;
  readonly nativeTurnIds?: ReadonlyArray<string>;
  readonly consumers?: ReadonlyArray<KeptConsumer>;
  /** Extra threads whose MCP credentials and gateway bindings should survive reload without eager reattach. */
  readonly mcpThreadIds?: ReadonlyArray<ThreadId>;
  /** Active run identity for single-consumer sessions when a turn is in flight. */
  readonly runId?: RunId;
  readonly attemptId?: RunAttemptId;
  readonly providerTurnId?: ProviderTurnId;
  readonly providerTurnOrdinal?: number;
  readonly acpTurn?: KeptAcpTurnSnapshot;
  readonly claudeTurn?: KeptClaudeTurnSnapshot;
  readonly claudeSubagents?: ReadonlyArray<KeptClaudeSubagentSnapshot>;
  readonly codexTurn?: KeptCodexTurnSnapshot;
  readonly codexSubagents?: ReadonlyArray<KeptCodexSubagentSnapshot>;
  readonly acpRunningBackgroundTaskIds?: ReadonlyArray<string>;
  readonly acpBackground?: KeptAcpBackgroundSnapshot;
  readonly acpRuntimeModeKey?: string;
  /** False when no active turn is in flight (e.g. idle or background work between turns). */
  readonly continueRun?: boolean;
}

/** A provider process running under a keeper on this server. */
export interface KeeperBackedSession {
  readonly providerSessionId: ProviderSessionId;
  readonly driver: ProviderDriverKind;
  readonly pid: number;
  readonly socket: string;
  readonly unit: string | undefined;
  /** Unanswered JSON-RPC requests, for providers that do not re-send them to a new client. */
  readonly pending: PendingRequests | undefined;
  /** Read synchronously, so a shutdown can decide before anything is interrupted. */
  readonly activity: () => SessionActivity | undefined;
  readonly exited: Promise<void>;
  /** Optional promise that settles once the adapter finishes draining pre-detach output. */
  readonly drained?: Promise<void> | undefined;
  /** Runs synchronously on shutdown signal right after SIGUSR1 is sent to the provider launcher. */
  readonly onDetach?: () => void;
}

export interface ReattachedKeptTurns {
  readonly nativeTurnIds: ReadonlyArray<string>;
  readonly release: Effect.Effect<void>;
  readonly consumer?: KeptConsumer | undefined;
  readonly acpBackground?: KeptAcpBackgroundSnapshot | undefined;
}

export interface SessionKeeperShape {
  /** The keeper binary, when this server keeps sessions across restarts. */
  readonly keeperPath: string | undefined;
  readonly socketFor: (providerSessionId: ProviderSessionId) => string;
  readonly register: (session: KeeperBackedSession) => () => void;
  /** The kept session the next spawn for this provider session reattaches, taken once. */
  readonly takeReattach: (providerSessionId: ProviderSessionId) => KeptSession | undefined;
  /** Peeks a pending kept session without consuming it. */
  readonly peekReattach?: (providerSessionId: ProviderSessionId) => KeptSession | undefined;
  /** Detaches every live session at shutdown and returns their threads. */
  readonly detachBusy: Effect.Effect<ReadonlySet<ThreadId>>;
  readonly keptThreadIds: () => ReadonlySet<ThreadId>;
  /** Threads whose MCP credentials and gateway bindings are preserved across shutdown reload. */
  readonly keptMcpThreadIds?: () => ReadonlySet<ThreadId>;
  /** Provider sessions currently protected from teardown or recovery across a restart. */
  readonly keptProviderSessionIds?: () => ReadonlySet<ProviderSessionId>;
  /** Whether this provider session is currently detaching for a smooth restart. */
  readonly isDetaching?: (providerSessionId: ProviderSessionId) => boolean;
  /** Whether this provider session is being kept alive across the current shutdown handover. */
  readonly isKeptForShutdown?: (providerSessionId: ProviderSessionId) => boolean;
  /** Live kept sessions discovered on startup that still need reattachment. */
  readonly takePendingResumeSessions?: () => ReadonlyArray<KeptSession>;
  /** Clears startup kept protection for a single session once reattached and unblocks its thread waiters. */
  readonly markSessionReattached?: (
    providerSessionId: ProviderSessionId,
    threadIds?: ReadonlyArray<ThreadId>,
  ) => void;
  /** Drops a thread from startup kept protection (e.g. if reattachment failed). */
  readonly forgetKeptThread?: (threadId: ThreadId, providerSessionId?: ProviderSessionId) => void;
  /** Clears startup kept-thread protection once all kept sessions have been reattached. */
  readonly clearStartupKept?: () => void;
  /** Removes stale startup record files and stops genuine unrecorded orphan keeper sockets after startup completes. */
  readonly reapOrphanKeepers?: Effect.Effect<void>;
  /** Unblocks any thread waiters without clearing startup kept protection (e.g. on shutdown interrupt). */
  readonly releasePendingReattachWaiters?: () => void;
  /** Waits until a thread's background startup reattach completes, or returns immediately if none is pending. */
  readonly awaitThreadReattached?: (threadId: ThreadId) => Effect.Effect<void>;
  /** MCP credentials saved by the previous server for still-alive kept sessions. */
  readonly keptMcpCredentials?: () => ReadonlyArray<PersistedMcpCredential>;
  /** Starts a legacy continuation run for each session kept by the previous server. */
  readonly resumeKept: Effect.Effect<void>;
  /** Legacy fallback for pre-upgrade records whose prior run was cancelled before restart. */
  readonly offerLegacyContinuation?: (session: {
    readonly threadId: ThreadId;
    readonly providerThreadId: ProviderThreadId;
    readonly providerSessionId: ProviderSessionId;
    readonly driver: ProviderDriverKind;
  }) => Effect.Effect<void>;
  /** Holds a reattached session's provider output until its adapter registers the kept turns. */
  readonly holdReattached: (
    providerSessionId: ProviderSessionId,
    nativeTurnIds: ReadonlyArray<string>,
    consumers?: ReadonlyArray<KeptConsumer>,
    options?: {
      readonly idle?: boolean;
      readonly acpRunningBackgroundTaskIds?: ReadonlyArray<string>;
      readonly acpBackground?: KeptAcpBackgroundSnapshot;
    },
  ) => Promise<void>;
  /** Releases held output for a session reattached between turns (no active turn). */
  readonly releaseIdleReattach?: (
    providerSessionId: ProviderSessionId,
    providerThreadId?: ProviderThreadId,
  ) =>
    | {
        readonly acpRunningBackgroundTaskIds?: ReadonlyArray<string>;
        readonly acpBackground?: KeptAcpBackgroundSnapshot;
      }
    | undefined;
  /** Takes held idle-reattach background state and an explicit release Effect, without unblocking output yet. */
  readonly takeIdleReattach?: (providerSessionId: ProviderSessionId) =>
    | {
        readonly release: Effect.Effect<void>;
        readonly acpRunningBackgroundTaskIds?: ReadonlyArray<string>;
        readonly acpBackground?: KeptAcpBackgroundSnapshot;
      }
    | undefined;
  /** Takes a reattached idle consumer with preserved subagents and its hold release, once. */
  readonly reattachedIdleConsumer?: (
    providerSessionId: ProviderSessionId,
    providerThreadId?: ProviderThreadId,
  ) =>
    | {
        readonly consumer: KeptConsumer;
        readonly release: Effect.Effect<void>;
      }
    | undefined;
  /** Settles once a reattached session's continuation turn is attached; undefined otherwise. */
  readonly whenReattached: (providerSessionId: ProviderSessionId) => Promise<void> | undefined;
  /** The kept native turns a reattached session continues, taken once, and the release. */
  readonly reattachedTurns: (
    providerSessionId: ProviderSessionId,
    providerThreadId?: ProviderThreadId,
  ) => ReattachedKeptTurns | undefined;
  /** Whether a registered session's keeper pass-through is still alive and answering probes. */
  readonly isSessionAlive: (providerSessionId: ProviderSessionId) => Effect.Effect<boolean>;
  /** Registered keeper process metadata for a live session, if any. */
  readonly getRegisteredSessionProcess?: (providerSessionId: ProviderSessionId) =>
    | {
        readonly pid: number;
        readonly unit: string | undefined;
        readonly socket: string;
      }
    | undefined;
}

export class SessionKeeper extends Context.Service<SessionKeeper, SessionKeeperShape>()(
  "t3/provider/SessionKeeper",
) {}

const hash = (value: string) =>
  NodeCrypto.createHash("sha256").update(value).digest("hex").slice(0, 12);

// A probe frame gets an answer without taking over the session or its held output.
const PROBE_FRAME = Buffer.from([8, 0, 0, 0, 0]);
const PROBE_TIMEOUT_MS = 2_000;

export const isKeeperSocketAlive = (socket: string) =>
  new Promise<boolean>((resolve) => {
    let settled = false;
    const probe = NodeNet.connect(socket);
    let timer: ReturnType<typeof setTimeout> | undefined;
    const finish = (alive: boolean) => {
      if (settled) return;
      settled = true;
      if (timer !== undefined) clearTimeout(timer);
      probe.destroy();
      resolve(alive);
    };
    timer = setTimeout(() => finish(false), PROBE_TIMEOUT_MS);
    timer.unref?.();
    probe.once("connect", () => probe.write(PROBE_FRAME));
    probe.once("data", () => finish(true));
    probe.once("error", () => finish(false));
    probe.once("close", () => finish(false));
  });

export const stopKeeperSocket = (keeperPath: string, socket: string) =>
  new Promise<void>((resolve) => {
    NodeChildProcess.execFile(keeperPath, ["stop", socket], () => resolve());
  });

const isAlive = isKeeperSocketAlive;
const stopKeeper = stopKeeperSocket;

const safeRemoveSync = (filePath: string) => {
  try {
    NodeFS.rmSync(filePath, { force: true });
  } catch {}
};

const writeRecordAtomicSync = (dirPath: string, filePath: string, content: string) => {
  NodeFS.mkdirSync(dirPath, { recursive: true, mode: 0o700 });
  const tmpFile = `${filePath}.${process.pid}.${NodeCrypto.randomBytes(4).toString("hex")}.tmp`;
  NodeFS.writeFileSync(tmpFile, content, { mode: 0o600 });
  NodeFS.renameSync(tmpFile, filePath);
};

const DETACH_DRAIN_GRACE_MS = 500;

const keptSessionThreadIds = (session: Pick<KeptSession, "threadId" | "consumers">) =>
  session.consumers !== undefined && session.consumers.length > 0
    ? session.consumers.map((consumer) => consumer.threadId)
    : [session.threadId];

const hasPreservedSubagents = (consumer: KeptConsumer): boolean =>
  (consumer.codexSubagents?.length ?? 0) > 0 || (consumer.claudeSubagents?.length ?? 0) > 0;

const consumersFromActivity = (
  activity: SessionActivity,
): ReadonlyArray<KeptConsumer> | undefined => {
  if (activity.consumers !== undefined) return activity.consumers;
  const hasClaudeSubagents =
    activity.claudeSubagents !== undefined && activity.claudeSubagents.length > 0;
  const hasCodexSubagents =
    activity.codexSubagents !== undefined && activity.codexSubagents.length > 0;
  if (
    activity.runId === undefined &&
    activity.attemptId === undefined &&
    activity.providerTurnId === undefined &&
    activity.providerTurnOrdinal === undefined &&
    activity.acpTurn === undefined &&
    activity.claudeTurn === undefined &&
    activity.codexTurn === undefined &&
    !hasClaudeSubagents &&
    !hasCodexSubagents
  ) {
    return undefined;
  }
  return [
    {
      threadId: activity.threadId,
      providerThreadId: activity.providerThreadId,
      nativeTurnIds: activity.nativeTurnIds ?? [],
      ...(activity.continueRun === false ? { continueRun: false } : {}),
      ...(activity.runId === undefined ? {} : { runId: activity.runId }),
      ...(activity.attemptId === undefined ? {} : { attemptId: activity.attemptId }),
      ...(activity.providerTurnId === undefined ? {} : { providerTurnId: activity.providerTurnId }),
      ...(activity.providerTurnOrdinal === undefined
        ? {}
        : { providerTurnOrdinal: activity.providerTurnOrdinal }),
      ...(activity.acpTurn === undefined ? {} : { acpTurn: activity.acpTurn }),
      ...(activity.claudeTurn === undefined ? {} : { claudeTurn: activity.claudeTurn }),
      ...(hasClaudeSubagents ? { claudeSubagents: activity.claudeSubagents } : {}),
      ...(activity.codexTurn === undefined ? {} : { codexTurn: activity.codexTurn }),
      ...(hasCodexSubagents ? { codexSubagents: activity.codexSubagents } : {}),
    },
  ];
};

const make = Effect.gen(function* () {
  const config = yield* ServerConfig.ServerConfig;
  const continuations = yield* ProviderContinuationRequests.ProviderContinuationRequests;
  const environment = yield* HostProcess.Environment;
  const keeperPath =
    environment[KEEP_SESSIONS_ENV] === "1" ? environment[SESSION_KEEPER_PATH_ENV] : undefined;
  const recordsDir = NodePath.join(config.stateDir, "kept-sessions");
  const socketDir = environment.XDG_RUNTIME_DIR || recordsDir;
  const socketPrefix = `t3-keeper-${hash(config.stateDir)}-`;
  const issuedSockets = new Set<string>();
  let shuttingDown = false;
  let orphanReapCompleted = false;
  // Each fresh launch gets its own socket so replacement runtimes and rapid reopenings never
  // collide with a previous keeper finishing teardown; reattach uses KeptSession.socket.
  const socketFor = (providerSessionId: ProviderSessionId) => {
    const socket = NodePath.join(
      socketDir,
      `${socketPrefix}${hash(providerSessionId).slice(0, 8)}-${NodeCrypto.randomBytes(4).toString("hex")}.sock`,
    );
    if (!orphanReapCompleted) {
      issuedSockets.add(socket);
    }
    return socket;
  };
  const sessions = new Map<ProviderSessionId, KeeperBackedSession>();
  const reattached = new Map<
    ProviderSessionId,
    Map<ProviderThreadId | undefined, ReattachedKeptTurns>
  >();
  const reattachedIdle = new Map<
    ProviderSessionId,
    Map<
      ProviderThreadId,
      {
        readonly consumer: KeptConsumer;
        readonly release: Effect.Effect<void>;
        readonly releaseSync: () => void;
      }
    >
  >();
  const idleReleases = new Map<
    ProviderSessionId,
    {
      readonly release: () => void;
      readonly acpRunningBackgroundTaskIds?: ReadonlyArray<string>;
      readonly acpBackground?: KeptAcpBackgroundSnapshot;
    }
  >();
  const kept = new Map<ProviderSessionId, KeptSession>();
  const pendingResume = new Map<ProviderSessionId, KeptSession>();
  const startupKeptRecords = new Map<ProviderSessionId, KeptSession>();
  const recordFilesBySessionId = new Map<ProviderSessionId, Set<string>>();
  const staleStartupRecordFiles = new Set<string>();
  const startupClientTerminalSocketsBySession = new Map<ProviderSessionId, Set<string>>();
  const keptCredentials: Array<PersistedMcpCredential> = [];
  const awaitingTurn = new Map<ProviderSessionId, Promise<void>>();
  const startupKeptThreads = new Set<ThreadId>();
  const startupKeptSessionIds = new Set<ProviderSessionId>();
  const startupThreadsBySession = new Map<ProviderSessionId, Set<ThreadId>>();
  const pendingReattachByThread = new Map<
    ThreadId,
    { readonly promise: Promise<void>; readonly resolve: () => void }
  >();
  const shutdownKeptThreads = new Set<ThreadId>();
  const shutdownKeptMcpThreads = new Set<ThreadId>();
  const shutdownKeptSessionIds = new Set<ProviderSessionId>();

  const unlinkSessionRecordFiles = (providerSessionId: ProviderSessionId, keepPath?: string) => {
    const files = recordFilesBySessionId.get(providerSessionId);
    if (files === undefined) return;
    for (const file of files) {
      if (keepPath !== undefined && file === keepPath) continue;
      safeRemoveSync(file);
      files.delete(file);
    }
    if (files.size === 0) {
      recordFilesBySessionId.delete(providerSessionId);
    }
  };

  const registerPendingReattachThread = (threadId: ThreadId) => {
    if (pendingReattachByThread.has(threadId)) return;
    let resolve = () => {};
    const promise = new Promise<void>((res) => {
      resolve = res;
    });
    pendingReattachByThread.set(threadId, { promise, resolve });
  };
  const resolvePendingReattachThread = (threadId: ThreadId) => {
    const entry = pendingReattachByThread.get(threadId);
    if (entry === undefined) return;
    pendingReattachByThread.delete(threadId);
    entry.resolve();
  };
  const releasePendingReattachWaiters = () => {
    for (const entry of pendingReattachByThread.values()) {
      entry.resolve();
    }
    pendingReattachByThread.clear();
  };
  const clearStartupThreadIfUnreferenced = (threadId: ThreadId) => {
    for (const threads of startupThreadsBySession.values()) {
      if (threads.has(threadId)) return;
    }
    startupKeptThreads.delete(threadId);
    resolvePendingReattachThread(threadId);
  };

  // Load kept session records into memory without unlinking files or stopping sockets.
  // Consumed files and orphan sockets are cleaned up only after startup and reattach succeed,
  // so a boot crash (e.g. MigrationError or port conflict) never wipes live keepers.
  if (keeperPath !== undefined) {
    yield* Effect.promise(async () => {
      NodeFS.mkdirSync(recordsDir, { recursive: true, mode: 0o700 });
      const seenCredentialHashes = new Set<string>();
      for (const name of NodeFS.readdirSync(recordsDir)) {
        if (!name.endsWith(".json") || RESERVED_KEPT_STATE_FILES.has(name)) continue;
        const file = NodePath.join(recordsDir, name);
        let session: KeptSession | undefined;
        try {
          session = Option.getOrUndefined(decodeKeptSession(NodeFS.readFileSync(file, "utf8")));
        } catch {
          staleStartupRecordFiles.add(file);
          continue;
        }
        if (session !== undefined && (await isAlive(session.socket))) {
          kept.set(session.providerSessionId, session);
          pendingResume.set(session.providerSessionId, session);
          startupKeptRecords.set(session.providerSessionId, session);
          let files = recordFilesBySessionId.get(session.providerSessionId);
          if (files === undefined) {
            files = new Set();
            recordFilesBySessionId.set(session.providerSessionId, files);
          }
          files.add(file);
          startupKeptSessionIds.add(session.providerSessionId);
          const sessionThreads = new Set(keptSessionThreadIds(session));
          startupThreadsBySession.set(session.providerSessionId, sessionThreads);
          for (const threadId of sessionThreads) {
            startupKeptThreads.add(threadId);
          }
          const clientTerminalSockets = new Set<string>();
          for (const terminal of session.acpBackground?.clientTerminals ?? []) {
            if (terminal.socket != null) clientTerminalSockets.add(terminal.socket);
          }
          if (clientTerminalSockets.size > 0) {
            startupClientTerminalSocketsBySession.set(
              session.providerSessionId,
              clientTerminalSockets,
            );
          }
          if (session.mcpCredentials !== undefined) {
            for (const credential of session.mcpCredentials) {
              if (seenCredentialHashes.has(credential.tokenHash)) continue;
              seenCredentialHashes.add(credential.tokenHash);
              keptCredentials.push(credential);
            }
          }
        } else {
          staleStartupRecordFiles.add(file);
        }
      }
    });
  }

  const detaching = new Map<
    ProviderSessionId,
    { session: KeeperBackedSession; activity: SessionActivity }
  >();
  // Runs before anything else in shutdown: detach EVERY live registered session with a valid
  // route (busy OR idle) so live processes, background commands, daemons, and state survive reload.
  const detachBusyNow = () => {
    shuttingDown = true;
    for (const session of sessions.values()) {
      if (detaching.has(session.providerSessionId)) continue;
      // Runs inside a signal listener, so one session failing must not stop the others or the exit.
      try {
        const activity = session.activity();
        if (activity === undefined) continue;
        // Mark detaching before signaling so EOF handlers preserve in-memory turn snapshots.
        detaching.set(session.providerSessionId, { session, activity });
        try {
          process.kill(session.pid, "SIGUSR1");
        } catch (error) {
          detaching.delete(session.providerSessionId);
          throw error;
        }
        session.onDetach?.();
        session.pending?.freezeInput();
      } catch {}
    }
  };
  if (keeperPath !== undefined) {
    yield* Effect.acquireRelease(
      Effect.sync(() => {
        for (const signal of SHUTDOWN_SIGNALS) process.prependListener(signal, detachBusyNow);
      }),
      () =>
        Effect.sync(() => {
          for (const signal of SHUTDOWN_SIGNALS) process.removeListener(signal, detachBusyNow);
        }),
    );
  }

  const recordDetached = Effect.fn("SessionKeeper.recordDetached")(function* ({
    session,
    activity,
  }: {
    readonly session: KeeperBackedSession;
    readonly activity: SessionActivity;
  }) {
    const detached = yield* Effect.promise(async () => {
      let timer: ReturnType<typeof setTimeout> | undefined;
      const done = await Promise.race([
        session.exited.then(() => true),
        new Promise<boolean>((resolve) => {
          timer = setTimeout(() => resolve(false), DETACH_DEADLINE_MS);
        }),
      ]);
      clearTimeout(timer);
      if (done && session.drained !== undefined) {
        let drainTimer: ReturnType<typeof setTimeout> | undefined;
        await Promise.race([
          session.drained.catch(() => undefined),
          new Promise<void>((resolve) => {
            drainTimer = setTimeout(resolve, DETACH_DRAIN_GRACE_MS);
          }),
        ]);
        clearTimeout(drainTimer);
      }
      return done;
    });
    // A launcher that never let go ends with this server.
    if (!detached) {
      detaching.delete(session.providerSessionId);
      return undefined;
    }
    // Re-read activity after the frontend drained pre-DETACH bytes so no streamed text is lost.
    const latestActivity = (() => {
      try {
        const refreshed = session.activity();
        if (refreshed === undefined) return activity;
        if (activity.busy && !refreshed.busy) return activity;
        return refreshed;
      } catch {
        return activity;
      }
    })();
    // Only now is the list final: requests the CLI sent until it let go still wait for an answer.
    const replies = session.pending?.replyResults() ?? [];
    const clientRequests = session.pending?.clientRequests() ?? [];
    const consumers = consumersFromActivity(latestActivity);
    const threadIds = [
      ...new Set(
        consumers !== undefined && consumers.length > 0
          ? consumers.map((consumer) => consumer.threadId)
          : [latestActivity.threadId],
      ),
    ];
    const mcpThreadIds = [...new Set([...threadIds, ...(latestActivity.mcpThreadIds ?? [])])];
    const mcpCredentials = yield* exportActiveThreadCredentials(new Set(mcpThreadIds));
    const record: KeptSession = {
      providerSessionId: session.providerSessionId,
      driver: session.driver,
      threadId: latestActivity.threadId,
      providerThreadId: latestActivity.providerThreadId,
      socket: session.socket,
      unit: session.unit ?? null,
      pending: session.pending?.lines() ?? [],
      nativeTurnIds: latestActivity.nativeTurnIds ?? [],
      ...(consumers === undefined ? {} : { consumers }),
      continueRun: latestActivity.continueRun ?? latestActivity.busy,
      ...(replies.length === 0 ? {} : { replies }),
      ...(clientRequests.length === 0 ? {} : { clientRequests }),
      ...(latestActivity.acpRunningBackgroundTaskIds === undefined ||
      latestActivity.acpRunningBackgroundTaskIds.length === 0
        ? {}
        : { acpRunningBackgroundTaskIds: latestActivity.acpRunningBackgroundTaskIds }),
      ...(latestActivity.acpBackground === undefined
        ? {}
        : { acpBackground: latestActivity.acpBackground }),
      ...(latestActivity.acpRuntimeModeKey === undefined
        ? {}
        : { acpRuntimeModeKey: latestActivity.acpRuntimeModeKey }),
      ...(mcpCredentials.length === 0 ? {} : { mcpCredentials }),
    };
    const file = NodePath.join(recordsDir, `${hash(session.providerSessionId)}.json`);
    writeRecordAtomicSync(recordsDir, file, encodeKeptSession(record));
    unlinkSessionRecordFiles(session.providerSessionId, file);
    return { providerSessionId: session.providerSessionId, threadIds, mcpThreadIds };
  });

  const offerLegacyContinuation: NonNullable<SessionKeeperShape["offerLegacyContinuation"]> = (
    session,
  ) =>
    Effect.logInfo("Continuing a provider session kept across the restart", {
      threadId: session.threadId,
      providerSessionId: session.providerSessionId,
    }).pipe(
      Effect.andThen(
        continuations.offer({
          threadId: session.threadId,
          providerThreadId: session.providerThreadId,
          driver: session.driver,
          detail: null,
          delivery: "adapter_buffered",
          notification: {
            source: { kind: "background_task" },
            outcome: "updated",
            summary: "Continued after T3 Code restarted",
          },
        }),
      ),
    );

  const releaseIdleReattach: NonNullable<SessionKeeperShape["releaseIdleReattach"]> = (
    providerSessionId,
    providerThreadId,
  ) => {
    if (providerThreadId !== undefined) {
      const idleMap = reattachedIdle.get(providerSessionId);
      if (idleMap !== undefined) {
        const target = idleMap.get(providerThreadId);
        if (target !== undefined) {
          idleMap.delete(providerThreadId);
          target.releaseSync();
        }
        return undefined;
      }
      if (reattached.has(providerSessionId)) {
        return undefined;
      }
    }
    const entry = idleReleases.get(providerSessionId);
    if (entry === undefined) return undefined;
    idleReleases.delete(providerSessionId);
    reattachedIdle.delete(providerSessionId);
    entry.release();
    if (!reattached.has(providerSessionId)) {
      awaitingTurn.delete(providerSessionId);
    }
    return {
      ...(entry.acpRunningBackgroundTaskIds === undefined
        ? {}
        : { acpRunningBackgroundTaskIds: entry.acpRunningBackgroundTaskIds }),
      ...(entry.acpBackground === undefined ? {} : { acpBackground: entry.acpBackground }),
    };
  };

  const takeIdleReattach: NonNullable<SessionKeeperShape["takeIdleReattach"]> = (
    providerSessionId,
  ) => {
    const entry = idleReleases.get(providerSessionId);
    if (entry === undefined) return undefined;
    idleReleases.delete(providerSessionId);
    reattachedIdle.delete(providerSessionId);
    let released = false;
    const release = Effect.sync(() => {
      if (released) return;
      released = true;
      entry.release();
      if (!reattached.has(providerSessionId)) {
        awaitingTurn.delete(providerSessionId);
      }
    });
    return {
      release,
      ...(entry.acpRunningBackgroundTaskIds === undefined
        ? {}
        : { acpRunningBackgroundTaskIds: entry.acpRunningBackgroundTaskIds }),
      ...(entry.acpBackground === undefined ? {} : { acpBackground: entry.acpBackground }),
    };
  };

  const reapOrphanKeepers: NonNullable<SessionKeeperShape["reapOrphanKeepers"]> = Effect.promise(
    async () => {
      if (keeperPath === undefined || shuttingDown) return;
      for (const file of staleStartupRecordFiles) {
        if (shuttingDown) return;
        safeRemoveSync(file);
        staleStartupRecordFiles.delete(file);
      }
      for (const [sessionId, files] of recordFilesBySessionId) {
        if (shuttingDown) return;
        if (kept.has(sessionId) || pendingResume.has(sessionId)) continue;
        for (const file of files) {
          safeRemoveSync(file);
          files.delete(file);
        }
        if (files.size === 0) {
          recordFilesBySessionId.delete(sessionId);
        }
      }
      if (shuttingDown) return;

      const addActiveOwnedSockets = (target: Set<string>) => {
        for (const socket of issuedSockets) target.add(socket);
        for (const session of sessions.values()) {
          target.add(session.socket);
          const restoredTerminals = startupClientTerminalSocketsBySession.get(
            session.providerSessionId,
          );
          if (restoredTerminals !== undefined) {
            for (const sock of restoredTerminals) target.add(sock);
          }
          try {
            const act = session.activity();
            for (const terminal of act?.acpBackground?.clientTerminals ?? []) {
              if (terminal.socket != null) target.add(terminal.socket);
            }
          } catch {}
        }
        for (const session of kept.values()) {
          target.add(session.socket);
          for (const terminal of session.acpBackground?.clientTerminals ?? []) {
            if (terminal.socket != null) target.add(terminal.socket);
          }
        }
      };

      const protectedSockets = new Set<string>();
      addActiveOwnedSockets(protectedSockets);
      if (NodeFS.existsSync(recordsDir)) {
        for (const name of NodeFS.readdirSync(recordsDir)) {
          if (!name.endsWith(".json") || RESERVED_KEPT_STATE_FILES.has(name)) continue;
          try {
            const decoded = Option.getOrUndefined(
              decodeKeptSession(NodeFS.readFileSync(NodePath.join(recordsDir, name), "utf8")),
            );
            if (decoded === undefined) continue;
            protectedSockets.add(decoded.socket);
            for (const terminal of decoded.acpBackground?.clientTerminals ?? []) {
              if (terminal.socket != null) protectedSockets.add(terminal.socket);
            }
          } catch {}
        }
      }

      for (const name of NodeFS.existsSync(socketDir) ? NodeFS.readdirSync(socketDir) : []) {
        if (shuttingDown) return;
        if (!name.startsWith(socketPrefix)) continue;
        const socket = NodePath.join(socketDir, name);
        if (protectedSockets.has(socket)) continue;
        // Re-check live ownership right before stopping so concurrent spawns are never killed.
        const currentOwned = new Set<string>();
        addActiveOwnedSockets(currentOwned);
        if (currentOwned.has(socket)) continue;
        await stopKeeper(keeperPath, socket);
      }
      orphanReapCompleted = true;
      issuedSockets.clear();
    },
  ).pipe(Effect.withSpan("SessionKeeper.reapOrphanKeepers"));

  return SessionKeeper.of({
    keeperPath,
    socketFor,
    register: (session) => {
      sessions.set(session.providerSessionId, session);
      return () => {
        if (sessions.get(session.providerSessionId) === session) {
          sessions.delete(session.providerSessionId);
        }
      };
    },
    takeReattach: (providerSessionId) => {
      const session = kept.get(providerSessionId);
      kept.delete(providerSessionId);
      return session;
    },
    peekReattach: (providerSessionId) => kept.get(providerSessionId),
    detachBusy: Effect.gen(function* () {
      shuttingDown = true;
      releasePendingReattachWaiters();
      if (keeperPath === undefined) return new Set<ThreadId>();
      detachBusyNow();
      const detached = yield* Effect.forEach([...detaching.values()], recordDetached, {
        concurrency: "unbounded",
      });
      for (const entry of detached) {
        if (entry === undefined) continue;
        shutdownKeptSessionIds.add(entry.providerSessionId);
        for (const threadId of entry.threadIds) shutdownKeptThreads.add(threadId);
        for (const threadId of entry.mcpThreadIds) shutdownKeptMcpThreads.add(threadId);
      }
      // Carry forward any kept sessions from the previous server that were not yet reattached
      // before this server shut down, so multi-hop restarts never drop or kill them.
      const unattachedById = new Map<ProviderSessionId, KeptSession>(kept);
      for (const [id, record] of startupKeptRecords) {
        if (!unattachedById.has(id)) unattachedById.set(id, record);
      }
      for (const unattached of unattachedById.values()) {
        if (
          detaching.has(unattached.providerSessionId) ||
          sessions.has(unattached.providerSessionId)
        ) {
          continue;
        }
        if (!(yield* Effect.promise(() => isAlive(unattached.socket)))) continue;
        const file = NodePath.join(recordsDir, `${hash(unattached.providerSessionId)}.json`);
        writeRecordAtomicSync(recordsDir, file, encodeKeptSession(unattached));
        unlinkSessionRecordFiles(unattached.providerSessionId, file);
        shutdownKeptSessionIds.add(unattached.providerSessionId);
        for (const threadId of keptSessionThreadIds(unattached)) {
          shutdownKeptThreads.add(threadId);
          shutdownKeptMcpThreads.add(threadId);
        }
        for (const credential of unattached.mcpCredentials ?? []) {
          shutdownKeptMcpThreads.add(credential.threadId);
        }
      }
      return shutdownKeptThreads;
    }).pipe(Effect.withSpan("SessionKeeper.detachBusy")),
    keptThreadIds: () => new Set([...startupKeptThreads, ...shutdownKeptThreads]),
    keptMcpThreadIds: () => new Set([...shutdownKeptThreads, ...shutdownKeptMcpThreads]),
    keptProviderSessionIds: () => new Set([...startupKeptSessionIds, ...shutdownKeptSessionIds]),
    isDetaching: (providerSessionId) => detaching.has(providerSessionId),
    isKeptForShutdown: (providerSessionId) =>
      detaching.has(providerSessionId) || shutdownKeptSessionIds.has(providerSessionId),
    takePendingResumeSessions: () => {
      const list = [...pendingResume.values()];
      pendingResume.clear();
      for (const session of list) {
        const sessionThreads = keptSessionThreadIds(session);
        startupThreadsBySession.set(session.providerSessionId, new Set(sessionThreads));
        for (const threadId of sessionThreads) {
          registerPendingReattachThread(threadId);
        }
      }
      return list;
    },
    markSessionReattached: (providerSessionId, threadIds) => {
      startupKeptSessionIds.delete(providerSessionId);
      startupKeptRecords.delete(providerSessionId);
      const tracked = startupThreadsBySession.get(providerSessionId);
      startupThreadsBySession.delete(providerSessionId);
      if (!shuttingDown) {
        unlinkSessionRecordFiles(providerSessionId);
      }
      const toCheck = new Set<ThreadId>([...(tracked ?? []), ...(threadIds ?? [])]);
      for (const threadId of toCheck) {
        clearStartupThreadIfUnreferenced(threadId);
      }
    },
    forgetKeptThread: (threadId, providerSessionId) => {
      if (providerSessionId !== undefined) {
        const tracked = startupThreadsBySession.get(providerSessionId);
        if (tracked !== undefined) {
          tracked.delete(threadId);
          if (tracked.size === 0) {
            startupThreadsBySession.delete(providerSessionId);
          }
        }
        // Only drop session-level protection once no tracked threads remain on this shared session.
        if (tracked === undefined || tracked.size === 0) {
          startupKeptSessionIds.delete(providerSessionId);
          startupKeptRecords.delete(providerSessionId);
          kept.delete(providerSessionId);
          pendingResume.delete(providerSessionId);
          if (!shuttingDown) {
            unlinkSessionRecordFiles(providerSessionId);
          }
        }
        clearStartupThreadIfUnreferenced(threadId);
      } else {
        startupKeptThreads.delete(threadId);
        resolvePendingReattachThread(threadId);
      }
    },
    clearStartupKept: () => {
      startupKeptThreads.clear();
      startupKeptSessionIds.clear();
      startupThreadsBySession.clear();
      releasePendingReattachWaiters();
    },
    reapOrphanKeepers,
    releasePendingReattachWaiters,
    awaitThreadReattached: Effect.fn("SessionKeeper.awaitThreadReattached")(function* (threadId) {
      const entry = pendingReattachByThread.get(threadId);
      if (entry !== undefined) {
        yield* Effect.promise(() => entry.promise);
      }
    }),
    keptMcpCredentials: () => keptCredentials,
    holdReattached: (providerSessionId, nativeTurnIds, consumers, options) => {
      let release = () => {};
      const released = new Promise<void>((resolve) => {
        release = resolve;
      });
      awaitingTurn.set(providerSessionId, released);
      const activeConsumers =
        options?.idle === true
          ? []
          : consumers?.filter((consumer) => consumer.continueRun !== false);
      const idleSubagentConsumers =
        consumers?.filter(
          (consumer) =>
            (options?.idle === true || consumer.continueRun === false) &&
            hasPreservedSubagents(consumer),
        ) ?? [];
      if (
        options?.idle === true ||
        (consumers !== undefined && consumers.length > 0 && activeConsumers?.length === 0)
      ) {
        if (idleSubagentConsumers.length === 0) {
          idleReleases.set(providerSessionId, {
            release,
            ...(options?.acpRunningBackgroundTaskIds === undefined
              ? {}
              : { acpRunningBackgroundTaskIds: options.acpRunningBackgroundTaskIds }),
            ...(options?.acpBackground === undefined
              ? {}
              : { acpBackground: options.acpBackground }),
          });
          return released;
        }
        const pendingIdle = new Set(
          idleSubagentConsumers.map((consumer) => consumer.providerThreadId),
        );
        const releaseAllIdle = () => {
          pendingIdle.clear();
          reattachedIdle.delete(providerSessionId);
          idleReleases.delete(providerSessionId);
          awaitingTurn.delete(providerSessionId);
          release();
        };
        reattachedIdle.set(
          providerSessionId,
          new Map(
            idleSubagentConsumers.map((consumer) => {
              const releaseSync = () => {
                pendingIdle.delete(consumer.providerThreadId);
                if (pendingIdle.size > 0) return;
                releaseAllIdle();
              };
              return [
                consumer.providerThreadId,
                {
                  consumer,
                  releaseSync,
                  release: Effect.sync(releaseSync),
                },
              ];
            }),
          ),
        );
        idleReleases.set(providerSessionId, {
          release: releaseAllIdle,
          ...(options?.acpRunningBackgroundTaskIds === undefined
            ? {}
            : { acpRunningBackgroundTaskIds: options.acpRunningBackgroundTaskIds }),
          ...(options?.acpBackground === undefined ? {} : { acpBackground: options.acpBackground }),
        });
        return released;
      }
      const pendingActive = new Set(
        activeConsumers?.map((consumer) => consumer.providerThreadId) ?? [undefined],
      );
      const pendingIdle = new Set(
        idleSubagentConsumers.map((consumer) => consumer.providerThreadId),
      );
      const maybeRelease = () => {
        if (pendingActive.size === 0) {
          reattached.delete(providerSessionId);
        }
        if (pendingIdle.size === 0) {
          reattachedIdle.delete(providerSessionId);
          idleReleases.delete(providerSessionId);
        }
        if (pendingActive.size > 0 || pendingIdle.size > 0) return;
        awaitingTurn.delete(providerSessionId);
        release();
      };
      const entries: ReadonlyArray<
        readonly [ProviderThreadId | undefined, ReadonlyArray<string>, KeptConsumer | undefined]
      > = activeConsumers?.map(
        (consumer) => [consumer.providerThreadId, consumer.nativeTurnIds, consumer] as const,
      ) ?? [[undefined, nativeTurnIds, undefined] as const];
      reattached.set(
        providerSessionId,
        new Map(
          entries.map(([id, ids, consumer]) => [
            id,
            {
              nativeTurnIds: ids,
              ...(consumer === undefined ? {} : { consumer }),
              ...(options?.acpBackground === undefined
                ? {}
                : { acpBackground: options.acpBackground }),
              release: Effect.sync(() => {
                pendingActive.delete(id);
                maybeRelease();
              }),
            },
          ]),
        ),
      );
      if (idleSubagentConsumers.length > 0) {
        reattachedIdle.set(
          providerSessionId,
          new Map(
            idleSubagentConsumers.map((consumer) => {
              const releaseSync = () => {
                pendingIdle.delete(consumer.providerThreadId);
                maybeRelease();
              };
              return [
                consumer.providerThreadId,
                {
                  consumer,
                  releaseSync,
                  release: Effect.sync(releaseSync),
                },
              ];
            }),
          ),
        );
        idleReleases.set(providerSessionId, {
          release: () => {
            pendingIdle.clear();
            maybeRelease();
          },
          ...(options?.acpRunningBackgroundTaskIds === undefined
            ? {}
            : { acpRunningBackgroundTaskIds: options.acpRunningBackgroundTaskIds }),
          ...(options?.acpBackground === undefined ? {} : { acpBackground: options.acpBackground }),
        });
      }
      if (pendingActive.size === 0 && pendingIdle.size === 0) {
        maybeRelease();
      }
      return released;
    },
    releaseIdleReattach,
    takeIdleReattach,
    reattachedIdleConsumer: (providerSessionId, providerThreadId) => {
      const idleConsumers = reattachedIdle.get(providerSessionId);
      if (idleConsumers === undefined) return undefined;
      if (providerThreadId !== undefined) {
        const entry = idleConsumers.get(providerThreadId);
        if (entry === undefined) return undefined;
        idleConsumers.delete(providerThreadId);
        return { consumer: entry.consumer, release: entry.release };
      }
      if (idleConsumers.size === 1) {
        const [key, entry] = [...idleConsumers.entries()][0]!;
        idleConsumers.delete(key);
        return { consumer: entry.consumer, release: entry.release };
      }
      return undefined;
    },
    whenReattached: (providerSessionId) => awaitingTurn.get(providerSessionId),
    reattachedTurns: (providerSessionId, providerThreadId) => {
      const consumers = reattached.get(providerSessionId);
      if (consumers !== undefined) {
        if (consumers.has(providerThreadId)) {
          const turns = consumers.get(providerThreadId);
          consumers.delete(providerThreadId);
          return turns;
        }
        if (providerThreadId === undefined && consumers.size === 1) {
          const [key, turns] = [...consumers.entries()][0]!;
          consumers.delete(key);
          return turns;
        }
        return undefined;
      }
      // If a turn starts on an idle-reattached session before explicit idle release, unblock it.
      releaseIdleReattach(providerSessionId, providerThreadId);
      return undefined;
    },
    isSessionAlive: Effect.fn("SessionKeeper.isSessionAlive")(function* (
      providerSessionId: ProviderSessionId,
    ) {
      return yield* Effect.promise(async () => {
        const session = sessions.get(providerSessionId);
        if (session === undefined) return false;
        if (!(await isAlive(session.socket))) return false;
        return sessions.get(providerSessionId) === session;
      });
    }),
    getRegisteredSessionProcess: (providerSessionId) => {
      const session = sessions.get(providerSessionId);
      if (session === undefined) return undefined;
      return {
        pid: session.pid,
        unit: session.unit,
        socket: session.socket,
      };
    },
    offerLegacyContinuation,
    resumeKept: Effect.forEach(
      [...kept.values()]
        .filter((session) => session.continueRun)
        .flatMap((session) =>
          (session.consumers ?? [session])
            .filter((consumer) => !("continueRun" in consumer) || consumer.continueRun !== false)
            .map((consumer) => ({ ...session, ...consumer })),
        ),
      offerLegacyContinuation,
      { discard: true },
    ),
  });
});

// Shares the continuation worker's request queue through the same layer reference.
export const layer = Layer.effect(SessionKeeper, make).pipe(
  Layer.provide(ProviderContinuationRequests.layer),
);
