// oxlint-disable effecttsgo/node-builtin-import -- Kept listener metadata is persisted in stateDir/kept-sessions/async-inbox.json.
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";

import type { MailboxDeliveryId, MailboxMessageId } from "@t3tools/contracts/agentCity";
import { NonNegativeInt, RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2DomainEvent,
  OrchestrationV2ExecutionNode,
  OrchestrationV2Run,
  OrchestrationV2Subagent,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import {
  ASYNC_INBOX_LISTENER_ID_PARAM,
  ASYNC_INBOX_WAIT_PATH,
} from "@t3tools/shared/asyncInboxListener";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Digest from "effect/crypto/Digest";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Stream from "effect/Stream";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServer from "effect/http/HttpServer";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import * as NetAddress from "effect/net/NetAddress";

import * as ServerConfig from "../config.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import { forkParked } from "../serverActivation.ts";
import {
  type AsyncInboxDelivery,
  type AsyncInboxSourceKind,
  type EnqueueDeliveryOutcome,
  type EnqueueIncomingMessageInput,
  type MailboxInboxBrokerShape,
  MailboxInboxConfigOverride,
  MAX_RECEIVE_WAIT_MS,
  makeMailboxInboxBroker,
} from "./MailboxInboxBroker.ts";

export { ASYNC_INBOX_LISTENER_ID_PARAM, ASYNC_INBOX_WAIT_PATH };

const MAX_ENDED_TOKEN_HINTS = 512;
const MAX_TOKENS_PER_RUN = 16;
const ASYNC_INBOX_STATE_FILE = "async-inbox.json";

const PersistedAsyncInboxListener = Schema.Struct({
  listenerId: Schema.String,
  tokenHash: Schema.String,
  threadId: ThreadId,
  runId: RunId,
  createdAtMs: Schema.Number,
});

const PersistedAsyncInboxState = Schema.Struct({
  version: Schema.Literal(1),
  listeners: Schema.Array(PersistedAsyncInboxListener),
});

const decodePersistedAsyncInbox = Schema.decodeUnknownOption(
  Schema.fromJsonString(PersistedAsyncInboxState),
);
const encodePersistedAsyncInbox = Schema.encodeSync(
  Schema.fromJsonString(PersistedAsyncInboxState),
);

function readAsyncInboxFile(filePath: string): string | undefined {
  try {
    return NodeFS.readFileSync(filePath, "utf8");
  } catch {
    return undefined;
  }
}

export class AsyncInboxBaseUrlOverride extends Context.Reference<string | undefined>(
  "t3/agentCity/AsyncInboxBaseUrlOverride",
  {
    defaultValue: () => undefined,
  },
) {}

export function subagentForbiddenMessage(threadId: ThreadId): string {
  return `Async inbox listener may only be started by thread ${threadId}, not by a native subagent`;
}

function bytesToHex(bytes: Uint8Array): string {
  let out = "";
  for (const byte of bytes) {
    out += byte.toString(16).padStart(2, "0");
  }
  return out;
}

function bytesToBase64Url(bytes: Uint8Array): string {
  return Buffer.from(bytes).toString("base64url");
}

function constantTimeStringEqual(left: string, right: string): boolean {
  if (left.length !== right.length) return false;
  let diff = 0;
  for (let i = 0; i < left.length; i += 1) {
    diff |= left.charCodeAt(i) ^ right.charCodeAt(i);
  }
  return diff === 0;
}

function shellSingleQuote(value: string): string {
  return `'${value.replaceAll("'", "'\\''")}'`;
}

export function buildAsyncInboxListenerCommand(waitUrl: string): string {
  return `curl -sS --no-buffer --retry 15 --retry-delay 1 --retry-max-time 30 --retry-connrefused ${shellSingleQuote(waitUrl)}`;
}

export function buildAsyncInboxInstruction(steerFallbackTimeoutMs: number): string {
  const timeoutSeconds = Math.max(1, Math.round(steerFallbackTimeoutMs / 1_000));
  return (
    "NEVER block synchronously on an MCP tool call or in a foreground terminal. " +
    "Run `command` ONLY in an asynchronous background terminal while continuing your work. " +
    `When a message arrives, the command prints JSON and exits; acknowledge receipt with t3_mailbox_receive({ ackDeliveryIds }) within ${timeoutSeconds} seconds to cancel steer fallback, then re-start a background listener if needed. ` +
    'When this turn ends, the listener exits automatically with {"status":"turn_ended"}.'
  );
}

export function buildAsyncInboxIsolationNotice(threadId: ThreadId, runId: RunId): string {
  return `This listener is exclusively for thread ${threadId} (run ${runId}); never put its token in environment variables and never share or run it inside native subagents.`;
}

function buildAckInstruction(
  deliveryIds: ReadonlyArray<MailboxDeliveryId>,
  steerFallbackTimeoutMs: number,
): string {
  const timeoutSeconds = Math.max(1, Math.round(steerFallbackTimeoutMs / 1_000));
  const idsJson = JSON.stringify(deliveryIds);
  return `Acknowledge receipt with t3_mailbox_receive({ ackDeliveryIds: ${idsJson} }) within ${timeoutSeconds} seconds to cancel steer fallback, then re-start a background terminal listener command if you want to keep listening.`;
}

function runKey(threadId: ThreadId, runId: RunId): string {
  return `${threadId}\0${runId}`;
}

function commandMatchesListener(
  commandText: string,
  session: { readonly listenerId: string; readonly token: string | null },
): boolean {
  return (
    commandText.includes(session.listenerId) ||
    (session.token !== null && commandText.includes(session.token))
  );
}

/**
 * Rejects native subagent `command_execution` items (which share the parent PID and MCP token).
 * Root commands use `run.rootNodeId` or a direct `tool_call` child with no `subagent` ancestor;
 * any `subagent` node, non-root node outside that chain, or subagent `providerThreadId` returns true.
 */
export function isCommandExecutionFromSubagent(input: {
  readonly item: Pick<
    Extract<OrchestrationV2TurnItem, { readonly type: "command_execution" }>,
    "nodeId" | "providerThreadId"
  >;
  readonly run: Pick<OrchestrationV2Run, "id" | "rootNodeId" | "providerThreadId">;
  readonly nodes: ReadonlyArray<
    Pick<OrchestrationV2ExecutionNode, "id" | "parentNodeId" | "rootNodeId" | "kind">
  >;
  readonly subagents?: ReadonlyArray<Pick<OrchestrationV2Subagent, "id" | "providerThreadId">>;
}): boolean {
  const { item, run, nodes, subagents } = input;

  if (
    item.nodeId !== null &&
    subagents !== undefined &&
    subagents.some((subagent) => subagent.id === item.nodeId)
  ) {
    return true;
  }

  if (
    item.providerThreadId !== null &&
    run.providerThreadId !== null &&
    item.providerThreadId !== run.providerThreadId &&
    subagents !== undefined &&
    subagents.some((subagent) => subagent.providerThreadId === item.providerThreadId)
  ) {
    return true;
  }

  if (item.nodeId === null) {
    return false;
  }

  if (run.rootNodeId !== null && item.nodeId === run.rootNodeId) {
    return false;
  }

  const nodesById = new Map(nodes.map((node) => [node.id, node]));
  const startNode = nodesById.get(item.nodeId);

  if (startNode === undefined) {
    // A non-root nodeId that does not correspond to a known root-owned tool_call node is treated as non-root/subagent.
    return run.rootNodeId !== null;
  }

  if (startNode.kind === "root_turn") {
    return false;
  }
  if (startNode.kind === "subagent") {
    return true;
  }

  const visited = new Set<string>();
  let current:
    | Pick<OrchestrationV2ExecutionNode, "id" | "parentNodeId" | "rootNodeId" | "kind">
    | undefined = startNode;
  let reachedRoot = false;

  while (current !== undefined && !visited.has(current.id)) {
    visited.add(current.id);
    if (current.kind === "subagent") {
      return true;
    }
    if (run.rootNodeId !== null && current.id === run.rootNodeId) {
      reachedRoot = true;
      break;
    }
    if (current.parentNodeId === null) {
      break;
    }
    if (run.rootNodeId !== null && current.parentNodeId === run.rootNodeId) {
      reachedRoot = true;
      break;
    }
    current = nodesById.get(current.parentNodeId);
  }

  if (run.rootNodeId !== null) {
    // Only a `tool_call` child node descending directly from `run.rootNodeId` (with no subagent ancestor) is root-owned.
    return !(reachedRoot && startNode.kind === "tool_call");
  }

  return false;
}

export interface MintedAsyncInboxListener {
  readonly listenerId: string;
  readonly token: string;
  readonly threadId: ThreadId;
  readonly runId: RunId;
  readonly waitUrl: string;
  readonly command: string;
  readonly instruction: string;
  readonly isolationNotice: string;
}

export interface AsyncInboxPublicListenerHandle {
  readonly listenerId: string;
  readonly threadId: ThreadId;
  readonly runId: RunId;
  readonly waitUrl: string;
  readonly command: string;
  readonly instruction: string;
  readonly isolationNotice: string;
}

export interface AsyncInboxReceiveToolInput {
  readonly threadId: ThreadId;
  readonly action?: "listen" | "poll" | "ack" | "unregister" | undefined;
  readonly waitMs?: number | undefined;
  readonly limit?: number | undefined;
  readonly autoAck?: boolean | undefined;
  readonly ackDeliveryIds?: ReadonlyArray<MailboxDeliveryId> | undefined;
  readonly ackMessageIds?: ReadonlyArray<MailboxMessageId> | undefined;
  readonly unregister?: boolean | undefined;
}

export interface AsyncInboxReceiveToolOutput {
  readonly messages: ReadonlyArray<AsyncInboxDelivery>;
  readonly acknowledgedCount: typeof NonNegativeInt.Type;
  readonly listenerActive: boolean;
  readonly timedOut: boolean;
  readonly steerFallbackTimeoutMs: typeof NonNegativeInt.Type;
  readonly nonBlocking: boolean;
  readonly ignoredWaitMs?: typeof NonNegativeInt.Type | undefined;
  readonly listener: AsyncInboxPublicListenerHandle | null;
  readonly warning?: string | undefined;
}

export interface AsyncInboxWaitQuery {
  readonly threadId?: string | undefined;
  readonly token?: string | undefined;
  readonly listenerId?: string | undefined;
  readonly timeoutMs?: number | undefined;
}

export interface AsyncInboxHttpMessagePayload {
  readonly deliveryId: MailboxDeliveryId;
  readonly messageId: MailboxMessageId;
  readonly postboxId: string;
  readonly sourceKind: AsyncInboxSourceKind;
  readonly fromThreadId: ThreadId | null;
  readonly fromLabel: string;
  readonly fromLink: string | null;
  readonly externalSource: string | null;
  readonly subject: string | null;
  readonly compactSummary: string | null;
  readonly body: string;
  readonly deliveredText: string;
  readonly triageAction: string;
  readonly urgent: boolean;
  readonly enqueuedAt: string;
  readonly acknowledged: boolean;
}

export type AsyncInboxWaitHttpBody =
  | {
      readonly status: "messages";
      readonly threadId: ThreadId;
      readonly runId: RunId;
      readonly listenerId: string;
      readonly messages: ReadonlyArray<AsyncInboxHttpMessagePayload>;
      readonly ackDeliveryIds: ReadonlyArray<MailboxDeliveryId>;
      readonly ackInstruction: string;
      readonly steerFallbackTimeoutMs: number;
    }
  | {
      readonly status: "turn_ended";
      readonly threadId: ThreadId;
      readonly runId: RunId;
      readonly reason: string;
    }
  | {
      readonly status: "unregistered";
      readonly threadId: ThreadId;
      readonly runId: RunId;
    }
  | {
      readonly status: "timeout";
      readonly threadId: ThreadId;
      readonly runId: RunId;
    }
  | {
      readonly status: "server_reloading";
      readonly threadId: ThreadId;
      readonly runId: RunId;
      readonly message: string;
    }
  | {
      readonly status: "error";
      readonly error:
        | "method_not_allowed"
        | "missing_parameters"
        | "invalid_token"
        | "token_revoked"
        | "thread_mismatch"
        | "listener_id_mismatch"
        | "run_mismatch"
        | "subagent_forbidden";
      readonly message: string;
    };

export interface AsyncInboxWaitHttpResult {
  readonly status: number;
  readonly body: AsyncInboxWaitHttpBody;
  readonly headers?: Record<string, string> | undefined;
}

export interface AsyncInboxNodeRequest {
  readonly method?: string | undefined;
  readonly url?: string | undefined;
}

export interface AsyncInboxNodeResponse {
  readonly writableEnded?: boolean | undefined;
  readonly destroyed?: boolean | undefined;
  writeHead(statusCode: number, headers?: Record<string, string>): unknown;
  end(chunk?: string): unknown;
  on?(event: "close", listener: () => void): unknown;
  off?(event: "close", listener: () => void): unknown;
  removeListener?(event: "close", listener: () => void): unknown;
}

type WaitStopReason =
  | { readonly _tag: "turn_ended"; readonly runStatus: string }
  | { readonly _tag: "subagent_rejected" }
  | { readonly _tag: "unregistered" }
  | { readonly _tag: "revoked" }
  | { readonly _tag: "shutdown" };

interface ListenerSession {
  readonly listenerId: string;
  readonly token: string | null;
  readonly tokenHash: string;
  readonly threadId: ThreadId;
  readonly runId: RunId;
  readonly createdAtMs: number;
  revoked: boolean;
  revokedReason: WaitStopReason | null;
}

interface ActiveWaiter {
  readonly session: ListenerSession;
  readonly stopSignal: Deferred.Deferred<WaitStopReason>;
}

interface EndedTokenHint {
  readonly threadId: ThreadId;
  readonly runId: RunId;
  readonly runStatus: string;
}

export interface AsyncInboxServiceShape {
  /** Shared inbox broker backing both `t3_mailbox` postbox mail and general `t3_thread_send` / external messages. */
  readonly broker: MailboxInboxBrokerShape;
  /** Starts watching `OrchestratorV2` lifecycle & turn-item events for run-scoped auto-exit and live subagent guards. */
  readonly start: () => Effect.Effect<void>;
  /** Processes a single orchestration domain event (used by `start()` and deterministic tests). */
  readonly handleOrchestratorEvent: (event: OrchestrationV2DomainEvent) => Effect.Effect<void>;
  /** Mints a cryptographically random run-scoped listener token + background shell command for `(threadId, activeRunId)`. */
  readonly mintListener: (input: {
    readonly threadId: ThreadId;
    readonly runId?: RunId | undefined;
    readonly baseUrl?: string | undefined;
  }) => Effect.Effect<MintedAsyncInboxListener | null>;
  /** Strictly non-blocking handler for `t3_mailbox_receive`. Never waits or sleeps. */
  readonly receiveNonBlocking: (
    input: AsyncInboxReceiveToolInput,
  ) => Effect.Effect<AsyncInboxReceiveToolOutput>;
  /** True only when `threadId` has a currently open, verified async-terminal HTTP listener bound to its active run. */
  readonly hasActiveVerifiedListener: (
    threadId: ThreadId,
    expectedRunId?: RunId,
  ) => Effect.Effect<boolean>;
  /** Resolves once `hasActiveVerifiedListener(threadId, expectedRunId)` equals `expectedActive`. */
  readonly awaitVerifiedListenerState: (
    threadId: ThreadId,
    expectedActive: boolean,
    expectedRunId?: RunId,
  ) => Effect.Effect<void>;
  /** Enqueues any incoming message (`mailbox`, `thread_send`, `external_tool`, `reminder`) into the shared broker. */
  readonly enqueueIncomingMessage: (
    input: EnqueueIncomingMessageInput,
  ) => Effect.Effect<EnqueueDeliveryOutcome>;
  /** Handles `GET /api/internal/async-inbox/wait` long-poll requests with strict token, threadId, runId, and subagent checks. */
  readonly handleWaitRequest: (
    query: AsyncInboxWaitQuery,
  ) => Effect.Effect<AsyncInboxWaitHttpResult>;
  /** Revokes all active listener tokens for `threadId` and exits open long-poll waits cleanly. */
  readonly unregisterThread: (threadId: ThreadId) => Effect.Effect<void>;
  /** Persists active listener token hashes for smooth reload and signals active waiters with HTTP 503. */
  readonly prepareForReload?: Effect.Effect<void>;
  /** Removes the consumed startup reload file once the server has completed startup. */
  readonly finalizeStartupKept?: Effect.Effect<void>;
}

export class AsyncInboxService extends Context.Service<AsyncInboxService, AsyncInboxServiceShape>()(
  "t3/agentCity/AsyncInboxService",
) {}

function parseWaitQueryFromUrl(rawUrl: string | undefined): AsyncInboxWaitQuery {
  if (rawUrl === undefined) return {};
  try {
    const parsed = new URL(rawUrl, "http://127.0.0.1");
    const threadId = parsed.searchParams.get("threadId")?.trim() || undefined;
    const token = parsed.searchParams.get("token")?.trim() || undefined;
    const listenerId = parsed.searchParams.get(ASYNC_INBOX_LISTENER_ID_PARAM)?.trim() || undefined;
    const timeoutRaw = parsed.searchParams.get("timeoutMs");
    let timeoutMs: number | undefined;
    if (timeoutRaw !== null && timeoutRaw.trim().length > 0) {
      const numeric = Number(timeoutRaw);
      if (Number.isFinite(numeric) && numeric >= 0) {
        timeoutMs = Math.min(MAX_RECEIVE_WAIT_MS, Math.floor(numeric));
      }
    }
    return {
      ...(threadId === undefined ? {} : { threadId }),
      ...(token === undefined ? {} : { token }),
      ...(listenerId === undefined ? {} : { listenerId }),
      ...(timeoutMs === undefined ? {} : { timeoutMs }),
    };
  } catch {
    return {};
  }
}

function loopbackHostFor(address: NetAddress.IpAddress): string {
  return NetAddress.isUnspecified(address)
    ? "127.0.0.1"
    : NetAddress.formatUrlHostString(NetAddress.formatIp(address));
}

function formatConfigBaseUrl(config: Pick<ServerConfig.ServerConfig["Service"], "host" | "port">) {
  const host =
    config.host === undefined ||
    config.host === "" ||
    config.host === "0.0.0.0" ||
    config.host === "::"
      ? "127.0.0.1"
      : config.host.includes(":") && !config.host.startsWith("[")
        ? `[${config.host}]`
        : config.host;
  return `http://${host}:${config.port}`;
}

function toHttpMessagePayload(delivery: AsyncInboxDelivery): AsyncInboxHttpMessagePayload {
  return {
    deliveryId: delivery.deliveryId,
    messageId: delivery.messageId,
    postboxId: delivery.postboxId,
    sourceKind: delivery.sourceKind,
    fromThreadId: delivery.fromThreadId,
    fromLabel: delivery.fromLabel,
    fromLink: delivery.fromLink,
    externalSource: delivery.externalSource,
    subject: delivery.subject,
    compactSummary: delivery.compactSummary,
    body: delivery.message,
    deliveredText: delivery.deliveredText,
    triageAction: delivery.triageAction,
    urgent: delivery.urgent,
    enqueuedAt: delivery.enqueuedAt,
    acknowledged: delivery.acknowledged,
  };
}

const make = Effect.gen(function* () {
  const scope = yield* Effect.scope;
  const random = yield* SecureRandom.SecureRandom;
  const digest = yield* Digest.Digest;
  const threads = yield* ThreadManagement.ThreadManagementService;
  const orchestratorOpt = yield* Effect.serviceOption(Orchestrator.OrchestratorV2);
  const mcpProviderSessionsOpt = yield* Effect.serviceOption(
    McpProviderSessions.McpProviderSessions,
  );
  const serverConfigOpt = yield* Effect.serviceOption(ServerConfig.ServerConfig);
  const layerHttpServerOpt = yield* Effect.serviceOption(HttpServer.HttpServer);
  const inboxConfigOverride = yield* MailboxInboxConfigOverride;
  const baseUrlOverride = yield* AsyncInboxBaseUrlOverride;

  const broker = makeMailboxInboxBroker(scope, inboxConfigOverride);

  if (Option.isSome(mcpProviderSessionsOpt)) {
    yield* mcpProviderSessionsOpt.value.setAsyncInboxActive(true);
    yield* Effect.addFinalizer(() => mcpProviderSessionsOpt.value.setAsyncInboxActive(false));
  }

  const sessionsByTokenHash = new Map<string, ListenerSession>();
  const sessionsByListenerId = new Map<string, ListenerSession>();
  const sessionsByRunKey = new Map<string, Set<ListenerSession>>();
  const endedTokenHints = new Map<string, EndedTokenHint>();
  const activeWaitersByThread = new Map<ThreadId, Set<ActiveWaiter>>();
  const activeWaitersByListenerId = new Map<string, Set<ActiveWaiter>>();
  const listenerStateWatchers = new Map<ThreadId, Set<() => void>>();
  const waiterDrainedWatchers = new Set<() => void>();
  let started = false;
  let reloading = false;
  let persistedForShutdown = false;
  let hasStartupStateFile = false;
  let startupRestoreCompleted = false;

  const notifyWaiterDrainedIfEmpty = () => {
    if (activeWaitersByListenerId.size > 0) return;
    for (const notify of Array.from(waiterDrainedWatchers)) {
      notify();
    }
    waiterDrainedWatchers.clear();
  };

  const notifyListenerStateWatchers = (threadId: ThreadId) => {
    const watchers = listenerStateWatchers.get(threadId);
    if (watchers === undefined || watchers.size === 0) return;
    for (const notify of Array.from(watchers)) {
      notify();
    }
  };

  const hashToken = (token: string): Effect.Effect<string> =>
    digest
      .digest(Digest.sha256, new TextEncoder().encode(token))
      .pipe(Effect.map(bytesToHex), Effect.orDie);

  const rememberEndedToken = (tokenHash: string, hint: EndedTokenHint) => {
    endedTokenHints.delete(tokenHash);
    endedTokenHints.set(tokenHash, hint);
    while (endedTokenHints.size > MAX_ENDED_TOKEN_HINTS) {
      const oldest = endedTokenHints.keys().next().value;
      if (oldest === undefined) break;
      endedTokenHints.delete(oldest);
    }
  };

  const resolveBaseUrl = Effect.fn("AsyncInboxService.resolveBaseUrl")(function* (
    explicitBaseUrl?: string,
  ) {
    if (explicitBaseUrl !== undefined && explicitBaseUrl.trim().length > 0) {
      return explicitBaseUrl.replace(/\/+$/, "");
    }
    if (baseUrlOverride !== undefined && baseUrlOverride.trim().length > 0) {
      return baseUrlOverride.replace(/\/+$/, "");
    }
    const httpServerOpt = Option.orElse(
      yield* Effect.serviceOption(HttpServer.HttpServer),
      () => layerHttpServerOpt,
    );
    if (
      Option.isSome(httpServerOpt) &&
      NetAddress.isInetAddress(httpServerOpt.value.address) &&
      httpServerOpt.value.address.port > 0
    ) {
      return `http://${loopbackHostFor(httpServerOpt.value.address.address)}:${httpServerOpt.value.address.port}`;
    }
    if (Option.isSome(serverConfigOpt)) {
      return formatConfigBaseUrl(serverConfigOpt.value);
    }
    return `http://127.0.0.1:${ServerConfig.DEFAULT_PORT}`;
  });

  const signalWaitersForListener = (listenerId: string, reason: WaitStopReason) =>
    Effect.suspend(() => {
      const waiters = activeWaitersByListenerId.get(listenerId);
      if (waiters === undefined || waiters.size === 0) return Effect.void;
      return Effect.forEach(
        Array.from(waiters),
        (waiter) => Deferred.succeed(waiter.stopSignal, reason).pipe(Effect.asVoid),
        { discard: true },
      );
    });

  const revokeSession = Effect.fn("AsyncInboxService.revokeSession")(function* (
    session: ListenerSession,
    reason: WaitStopReason,
  ) {
    session.revoked = true;
    session.revokedReason = reason;
    sessionsByTokenHash.delete(session.tokenHash);
    sessionsByListenerId.delete(session.listenerId);
    const key = runKey(session.threadId, session.runId);
    const runSet = sessionsByRunKey.get(key);
    if (runSet !== undefined) {
      runSet.delete(session);
      if (runSet.size === 0) {
        sessionsByRunKey.delete(key);
      }
    }
    if (reason._tag === "turn_ended") {
      rememberEndedToken(session.tokenHash, {
        threadId: session.threadId,
        runId: session.runId,
        runStatus: reason.runStatus,
      });
    }
    yield* signalWaitersForListener(session.listenerId, reason);
  });

  const endRunListeners = Effect.fn("AsyncInboxService.endRunListeners")(function* (
    threadId: ThreadId,
    runId: RunId,
    runStatus: string,
  ) {
    const key = runKey(threadId, runId);
    const runSessions = sessionsByRunKey.get(key);
    if (runSessions !== undefined) {
      for (const session of Array.from(runSessions)) {
        yield* revokeSession(session, { _tag: "turn_ended", runStatus });
      }
    }
    const threadWaiters = activeWaitersByThread.get(threadId);
    if (threadWaiters !== undefined) {
      for (const waiter of Array.from(threadWaiters)) {
        if (waiter.session.runId === runId) {
          yield* Deferred.succeed(waiter.stopSignal, { _tag: "turn_ended", runStatus }).pipe(
            Effect.asVoid,
          );
        }
      }
    }
    // If any unread fallbackOnDisconnect deliveries remain once the run ends and no waiters stay open,
    // flush them so inter-agent / external messages are never stranded.
    const remainingForOtherRuns = Array.from(activeWaitersByThread.get(threadId) ?? []).some(
      (waiter) => waiter.session.runId !== runId && !waiter.session.revoked,
    );
    if (!remainingForOtherRuns) {
      yield* broker.flushFallbackOnDisconnect(threadId, { force: true });
    }
  });

  const persistActiveListeners = () => {
    if (persistedForShutdown) return;
    persistedForShutdown = true;
    if (Option.isNone(serverConfigOpt)) return;
    if (!startupRestoreCompleted) return;
    const active = Array.from(sessionsByListenerId.values())
      .filter((session) => !session.revoked)
      .map((session) => ({
        listenerId: session.listenerId,
        tokenHash: session.tokenHash,
        threadId: session.threadId,
        runId: session.runId,
        createdAtMs: session.createdAtMs,
      }));
    const recordsDir = NodePath.join(serverConfigOpt.value.stateDir, "kept-sessions");
    const filePath = NodePath.join(recordsDir, ASYNC_INBOX_STATE_FILE);
    if (active.length === 0) {
      // Never delete an unconsumed startup reload file on a crashed boot before startup completed.
      if (hasStartupStateFile) return;
      try {
        NodeFS.rmSync(filePath, { force: true });
      } catch {}
      return;
    }
    try {
      NodeFS.mkdirSync(recordsDir, { recursive: true, mode: 0o700 });
      const tmpPath = `${filePath}.${process.pid}.tmp`;
      NodeFS.writeFileSync(tmpPath, encodePersistedAsyncInbox({ version: 1, listeners: active }), {
        mode: 0o600,
      });
      NodeFS.renameSync(tmpPath, filePath);
      hasStartupStateFile = false;
    } catch {}
  };

  const finalizeStartupKept: NonNullable<AsyncInboxServiceShape["finalizeStartupKept"]> =
    Effect.sync(() => {
      if (reloading || persistedForShutdown || !hasStartupStateFile) return;
      if (Option.isNone(serverConfigOpt)) return;
      hasStartupStateFile = false;
      const filePath = NodePath.join(
        serverConfigOpt.value.stateDir,
        "kept-sessions",
        ASYNC_INBOX_STATE_FILE,
      );
      try {
        NodeFS.rmSync(filePath, { force: true });
      } catch {}
    });

  const prepareForReload: NonNullable<AsyncInboxServiceShape["prepareForReload"]> = Effect.gen(
    function* () {
      reloading = true;
      persistActiveListeners();
      // Signal active waiters with 503 Retry-After: 1 without revoking their listener tokens.
      for (const listenerId of Array.from(activeWaitersByListenerId.keys())) {
        yield* signalWaitersForListener(listenerId, { _tag: "shutdown" });
      }
      if (activeWaitersByListenerId.size === 0) return;
      const drained = yield* Deferred.make<void>();
      const onDrained = () => {
        Deferred.doneUnsafe(drained, Exit.void);
      };
      waiterDrainedWatchers.add(onDrained);
      if (activeWaitersByListenerId.size === 0) {
        waiterDrainedWatchers.delete(onDrained);
        return;
      }
      yield* Deferred.await(drained).pipe(
        Effect.timeoutOption("500 millis"),
        Effect.ensuring(
          Effect.sync(() => {
            waiterDrainedWatchers.delete(onDrained);
          }),
        ),
        Effect.asVoid,
      );
    },
  ).pipe(Effect.withSpan("AsyncInboxService.prepareForReload"));

  const loadRunInspection = Effect.fn("AsyncInboxService.loadRunInspection")(function* (
    threadId: ThreadId,
    targetRunId?: RunId,
  ) {
    const records = yield* threads
      .getThreadRecords(
        threadId,
        ["runs", "nodes", "turnItems", "subagents"],
        targetRunId === undefined
          ? { turnItemTypes: ["command_execution"] }
          : {
              turnItemRunIds: [targetRunId],
              turnItemTypes: ["command_execution"],
            },
      )
      .pipe(Effect.orElseSucceed(() => null));

    const runs: ReadonlyArray<OrchestrationV2Run> = records?.runs ?? [];
    const nodes: ReadonlyArray<OrchestrationV2ExecutionNode> = records?.nodes ?? [];
    const turnItems: ReadonlyArray<OrchestrationV2TurnItem> = records?.turnItems ?? [];
    const subagents: ReadonlyArray<OrchestrationV2Subagent> = records?.subagents ?? [];

    const activeRunFromRecords = ThreadManagement.latestActiveRun({ runs });
    const targetRunFromRecords =
      targetRunId === undefined
        ? undefined
        : runs.find((candidate) => candidate.id === targetRunId);

    if (activeRunFromRecords !== undefined || targetRunFromRecords !== undefined) {
      return {
        activeRunId: activeRunFromRecords?.id ?? null,
        targetRun: targetRunFromRecords ?? null,
        nodes,
        turnItems,
        subagents,
      };
    }

    // Fallback for lightweight harnesses that mock `getThreadShell` without full `runs` rows.
    const shell = yield* threads.getThreadShell(threadId).pipe(Effect.orElseSucceed(() => null));
    const shellActiveRunId = shell !== null && shell.deletedAt === null ? shell.activeRunId : null;
    return {
      activeRunId: shellActiveRunId,
      targetRun: null,
      nodes,
      turnItems,
      subagents,
    };
  });

  // Restore active listener token hashes saved by the previous server across a smooth reload
  // without deleting async-inbox.json until startup completes (finalizeStartupKept).
  if (Option.isSome(serverConfigOpt)) {
    const filePath = NodePath.join(
      serverConfigOpt.value.stateDir,
      "kept-sessions",
      ASYNC_INBOX_STATE_FILE,
    );
    const raw = readAsyncInboxFile(filePath);
    if (raw !== undefined) {
      hasStartupStateFile = true;
      const decoded = Option.getOrUndefined(decodePersistedAsyncInbox(raw));
      if (decoded !== undefined) {
        for (const entry of decoded.listeners) {
          const inspection = yield* loadRunInspection(entry.threadId, entry.runId);
          const stillActive =
            (inspection.targetRun !== null && ThreadManagement.isActiveRun(inspection.targetRun)) ||
            (inspection.targetRun === null && inspection.activeRunId === entry.runId);
          if (!stillActive) continue;
          const restored: ListenerSession = {
            listenerId: entry.listenerId,
            token: null,
            tokenHash: entry.tokenHash,
            threadId: entry.threadId,
            runId: entry.runId,
            createdAtMs: entry.createdAtMs,
            revoked: false,
            revokedReason: null,
          };
          sessionsByTokenHash.set(restored.tokenHash, restored);
          sessionsByListenerId.set(restored.listenerId, restored);
          const key = runKey(restored.threadId, restored.runId);
          let runSet = sessionsByRunKey.get(key);
          if (runSet === undefined) {
            runSet = new Set();
            sessionsByRunKey.set(key, runSet);
          }
          runSet.add(restored);
        }
      }
    }
  }
  startupRestoreCompleted = true;

  // Persist active listener metadata and wake any open HTTP long-poll waiters with retryable 503 on shutdown.
  yield* Effect.addFinalizer(() => prepareForReload);

  const checkSessionAllowedForRoot = Effect.fn("AsyncInboxService.checkSessionAllowedForRoot")(
    function* (
      session: ListenerSession,
    ): Effect.fn.Return<
      | { readonly ok: true }
      | { readonly ok: false; readonly reason: "turn_ended"; readonly runStatus: string }
      | { readonly ok: false; readonly reason: "run_mismatch" }
      | { readonly ok: false; readonly reason: "subagent_forbidden" }
    > {
      if (session.revoked) {
        if (session.revokedReason?._tag === "turn_ended") {
          return { ok: false, reason: "turn_ended", runStatus: session.revokedReason.runStatus };
        }
        if (session.revokedReason?._tag === "subagent_rejected") {
          return { ok: false, reason: "subagent_forbidden" };
        }
        return { ok: false, reason: "run_mismatch" };
      }

      const inspection = yield* loadRunInspection(session.threadId, session.runId);
      const targetRun = inspection.targetRun;

      if (targetRun !== null && ThreadManagement.isTerminalRunStatus(targetRun.status)) {
        yield* endRunListeners(session.threadId, session.runId, targetRun.status);
        return { ok: false, reason: "turn_ended", runStatus: targetRun.status };
      }

      if (inspection.activeRunId === null) {
        if (targetRun === null) {
          yield* endRunListeners(session.threadId, session.runId, "completed");
          return { ok: false, reason: "turn_ended", runStatus: "completed" };
        }
        if (!ThreadManagement.isActiveRun(targetRun)) {
          yield* endRunListeners(session.threadId, session.runId, targetRun.status);
          return { ok: false, reason: "turn_ended", runStatus: targetRun.status };
        }
      } else if (inspection.activeRunId !== session.runId) {
        yield* revokeSession(session, { _tag: "revoked" });
        return { ok: false, reason: "run_mismatch" };
      }

      if (targetRun !== null) {
        for (const item of inspection.turnItems) {
          if (item.type !== "command_execution") continue;
          if (item.runId !== null && item.runId !== session.runId) continue;
          if (!commandMatchesListener(item.input, session)) continue;
          if (
            isCommandExecutionFromSubagent({
              item,
              run: targetRun,
              nodes: inspection.nodes,
              subagents: inspection.subagents,
            })
          ) {
            yield* revokeSession(session, { _tag: "subagent_rejected" });
            return { ok: false, reason: "subagent_forbidden" };
          }
        }
      }

      return { ok: true };
    },
  );

  // Untraced: this runs for every orchestration reactor event.
  const handleOrchestratorEvent: AsyncInboxServiceShape["handleOrchestratorEvent"] =
    Effect.fnUntraced(function* (event) {
      if (event.type === "run.updated") {
        if (ThreadManagement.isTerminalRunStatus(event.payload.status)) {
          yield* endRunListeners(event.threadId, event.payload.id, event.payload.status);
        }
        return;
      }

      if (event.type === "turn-item.updated") {
        const item = event.payload;
        if (item.type !== "command_execution" || item.runId === null) return;
        const runSessions = sessionsByRunKey.get(runKey(event.threadId, item.runId));
        if (runSessions === undefined || runSessions.size === 0) return;

        const matching = Array.from(runSessions).filter((session) =>
          commandMatchesListener(item.input, session),
        );
        if (matching.length === 0) return;

        const inspection = yield* loadRunInspection(event.threadId, item.runId);
        const targetRun = inspection.targetRun;
        if (targetRun === null) return;

        const fromSubagent = isCommandExecutionFromSubagent({
          item,
          run: targetRun,
          nodes: inspection.nodes,
          subagents: inspection.subagents,
        });
        if (!fromSubagent) return;

        for (const session of matching) {
          yield* revokeSession(session, { _tag: "subagent_rejected" });
        }
      }
    });

  const start: AsyncInboxServiceShape["start"] = Effect.fn("AsyncInboxService.start")(function* () {
    if (started) return;
    started = true;
    if (Option.isNone(orchestratorOpt)) return;
    const orchestrator = orchestratorOpt.value;
    yield* forkParked(
      Stream.runForEach(orchestrator.streamReactorEvents("withTurnItems"), (event) =>
        handleOrchestratorEvent(event).pipe(
          Effect.catchCause((cause) =>
            Effect.logWarning("AsyncInboxService event handler failed", {
              eventType: event.type,
              threadId: event.threadId,
              cause,
            }),
          ),
        ),
      ).pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("AsyncInboxService lifecycle stream stopped", { cause }),
        ),
      ),
    ).pipe(Effect.provideService(Scope.Scope, scope));
  });

  const mintListener: AsyncInboxServiceShape["mintListener"] = Effect.fn(
    "AsyncInboxService.mintListener",
  )(function* (input) {
    let boundRunId = input.runId;
    if (boundRunId === undefined) {
      const inspection = yield* loadRunInspection(input.threadId);
      boundRunId = inspection.activeRunId ?? undefined;
    }
    if (boundRunId === undefined) {
      return null;
    }

    const tokenBytes = yield* random.randomBytes(32).pipe(Effect.orDie);
    const idBytes = yield* random.randomBytes(12).pipe(Effect.orDie);
    const token = bytesToBase64Url(tokenBytes);
    const tokenHash = yield* hashToken(token);
    const listenerId = `inbx_${bytesToHex(idBytes)}`;
    const nowMs = yield* Clock.currentTimeMillis;

    const session: ListenerSession = {
      listenerId,
      token,
      tokenHash,
      threadId: input.threadId,
      runId: boundRunId,
      createdAtMs: nowMs,
      revoked: false,
      revokedReason: null,
    };

    const key = runKey(input.threadId, boundRunId);
    let runSet = sessionsByRunKey.get(key);
    if (runSet === undefined) {
      runSet = new Set();
      sessionsByRunKey.set(key, runSet);
    }
    // Cap tokens minted within one run while keeping live connections untouched.
    while (runSet.size >= MAX_TOKENS_PER_RUN) {
      const oldest = Array.from(runSet).find(
        (candidate) => (activeWaitersByListenerId.get(candidate.listenerId)?.size ?? 0) === 0,
      );
      if (oldest === undefined) break;
      yield* revokeSession(oldest, { _tag: "revoked" });
    }

    sessionsByTokenHash.set(tokenHash, session);
    sessionsByListenerId.set(listenerId, session);
    runSet.add(session);

    const baseUrl = yield* resolveBaseUrl(input.baseUrl);
    const waitUrl =
      `${baseUrl}${ASYNC_INBOX_WAIT_PATH}` +
      `?threadId=${encodeURIComponent(input.threadId)}` +
      `&${ASYNC_INBOX_LISTENER_ID_PARAM}=${encodeURIComponent(listenerId)}` +
      `&token=${encodeURIComponent(token)}`;

    return {
      listenerId,
      token,
      threadId: input.threadId,
      runId: boundRunId,
      waitUrl,
      command: buildAsyncInboxListenerCommand(waitUrl),
      instruction: buildAsyncInboxInstruction(broker.steerFallbackTimeoutMs),
      isolationNotice: buildAsyncInboxIsolationNotice(input.threadId, boundRunId),
    };
  });

  const unregisterThread: AsyncInboxServiceShape["unregisterThread"] = Effect.fn(
    "AsyncInboxService.unregisterThread",
  )(function* (threadId) {
    const threadSessions = Array.from(sessionsByListenerId.values()).filter(
      (session) => session.threadId === threadId,
    );
    for (const session of threadSessions) {
      yield* revokeSession(session, { _tag: "unregistered" });
    }
    yield* broker.unregisterListener(threadId);
  });

  const hasActiveVerifiedListener: AsyncInboxServiceShape["hasActiveVerifiedListener"] = Effect.fn(
    "AsyncInboxService.hasActiveVerifiedListener",
  )(function* (threadId, expectedRunId) {
    const waiters = activeWaitersByThread.get(threadId);
    if (waiters === undefined || waiters.size === 0) return false;
    const hasBrokerWaiter = yield* broker.hasVerifiedWaiter(threadId);
    if (!hasBrokerWaiter) return false;

    for (const waiter of waiters) {
      if (waiter.session.revoked) continue;
      if (expectedRunId !== undefined && waiter.session.runId !== expectedRunId) continue;
      return true;
    }
    return false;
  });

  const awaitVerifiedListenerState: AsyncInboxServiceShape["awaitVerifiedListenerState"] =
    Effect.fn("AsyncInboxService.awaitVerifiedListenerState")(
      function* (threadId, expectedActive, expectedRunId) {
        while (true) {
          const current = yield* hasActiveVerifiedListener(threadId, expectedRunId);
          if (current === expectedActive) return;
          const changed = yield* Deferred.make<void>();
          let watchers = listenerStateWatchers.get(threadId);
          if (watchers === undefined) {
            watchers = new Set();
            listenerStateWatchers.set(threadId, watchers);
          }
          const onChange = () => {
            Deferred.doneUnsafe(changed, Exit.void);
          };
          watchers.add(onChange);
          const recheck = yield* hasActiveVerifiedListener(threadId, expectedRunId);
          if (recheck === expectedActive) {
            watchers.delete(onChange);
            if (watchers.size === 0) listenerStateWatchers.delete(threadId);
            return;
          }
          yield* Deferred.await(changed).pipe(
            Effect.ensuring(
              Effect.sync(() => {
                watchers.delete(onChange);
                if (watchers.size === 0) listenerStateWatchers.delete(threadId);
              }),
            ),
          );
        }
      },
    );

  const receiveNonBlocking: AsyncInboxServiceShape["receiveNonBlocking"] = Effect.fn(
    "AsyncInboxService.receiveNonBlocking",
  )(function* (input) {
    const requestedWaitMs =
      input.waitMs !== undefined && input.waitMs > 0
        ? NonNegativeInt.make(input.waitMs)
        : undefined;

    if (input.unregister === true || input.action === "unregister") {
      const drained = yield* broker.drainImmediate({
        threadId: input.threadId,
        ackDeliveryIds: input.ackDeliveryIds,
        ackMessageIds: input.ackMessageIds,
        unregister: true,
        preserveListenerState: true,
      });
      yield* unregisterThread(input.threadId);
      return {
        messages: [],
        acknowledgedCount: drained.acknowledgedCount,
        listenerActive: false,
        timedOut: false,
        steerFallbackTimeoutMs: drained.steerFallbackTimeoutMs,
        nonBlocking: true,
        ...(requestedWaitMs === undefined ? {} : { ignoredWaitMs: requestedWaitMs }),
        listener: null,
      };
    }

    const drained = yield* broker.drainImmediate({
      threadId: input.threadId,
      limit: input.limit,
      autoAck: input.autoAck,
      ackDeliveryIds: input.ackDeliveryIds,
      ackMessageIds: input.ackMessageIds,
      preserveListenerState: true,
    });

    const shouldMintListener = input.action !== "ack";
    const minted = shouldMintListener ? yield* mintListener({ threadId: input.threadId }) : null;

    const listener: AsyncInboxPublicListenerHandle | null =
      minted === null
        ? null
        : {
            listenerId: minted.listenerId,
            threadId: minted.threadId,
            runId: minted.runId,
            waitUrl: minted.waitUrl,
            command: minted.command,
            instruction: minted.instruction,
            isolationNotice: minted.isolationNotice,
          };

    const warnings: string[] = [];
    if (requestedWaitMs !== undefined) {
      warnings.push(
        `t3_mailbox_receive never blocks synchronously (ignored waitMs=${requestedWaitMs}). Run listener.command strictly in an asynchronous background terminal while continuing your work.`,
      );
    }
    if (shouldMintListener && listener === null) {
      warnings.push(
        `Thread ${input.threadId} has no active run right now, so a run-scoped async inbox listener token could not be minted.`,
      );
    }

    const listenerActive = yield* hasActiveVerifiedListener(input.threadId);

    return {
      messages: drained.messages,
      acknowledgedCount: drained.acknowledgedCount,
      listenerActive,
      timedOut: false,
      steerFallbackTimeoutMs: drained.steerFallbackTimeoutMs,
      nonBlocking: true,
      ...(requestedWaitMs === undefined ? {} : { ignoredWaitMs: requestedWaitMs }),
      listener,
      ...(warnings.length === 0 ? {} : { warning: warnings.join(" ") }),
    };
  });

  const handleWaitRequest: AsyncInboxServiceShape["handleWaitRequest"] = Effect.fn(
    "AsyncInboxService.handleWaitRequest",
  )(function* (query): Effect.fn.Return<AsyncInboxWaitHttpResult> {
    if (!query.threadId || !query.token) {
      return {
        status: 400,
        body: {
          status: "error",
          error: "missing_parameters",
          message: "Both `threadId` and `token` query parameters are required.",
        },
      };
    }

    const tokenHash = yield* hashToken(query.token);
    const session = sessionsByTokenHash.get(tokenHash);
    const tokenMatches =
      session !== undefined &&
      constantTimeStringEqual(session.tokenHash, tokenHash) &&
      (session.token === null || constantTimeStringEqual(session.token, query.token));
    if (!tokenMatches) {
      const endedHint = endedTokenHints.get(tokenHash);
      if (endedHint !== undefined) {
        if (endedHint.threadId !== query.threadId) {
          return {
            status: 403,
            body: {
              status: "error",
              error: "thread_mismatch",
              message: `Listener token does not belong to thread ${query.threadId}.`,
            },
          };
        }
        return {
          status: 200,
          body: {
            status: "turn_ended",
            threadId: endedHint.threadId,
            runId: endedHint.runId,
            reason: endedHint.runStatus,
          },
        };
      }
      return {
        status: 401,
        body: {
          status: "error",
          error: "invalid_token",
          message: "Async inbox listener token is invalid or expired.",
        },
      };
    }

    if (query.threadId !== session.threadId) {
      return {
        status: 403,
        body: {
          status: "error",
          error: "thread_mismatch",
          message: `Listener token does not belong to thread ${query.threadId}.`,
        },
      };
    }

    if (query.listenerId !== undefined && query.listenerId !== session.listenerId) {
      return {
        status: 403,
        body: {
          status: "error",
          error: "listener_id_mismatch",
          message: `Listener id ${query.listenerId} does not match this listener token.`,
        },
      };
    }

    const preCheck = yield* checkSessionAllowedForRoot(session);
    if (!preCheck.ok) {
      if (preCheck.reason === "turn_ended") {
        return {
          status: 200,
          body: {
            status: "turn_ended",
            threadId: session.threadId,
            runId: session.runId,
            reason: preCheck.runStatus,
          },
        };
      }
      if (preCheck.reason === "subagent_forbidden") {
        return {
          status: 403,
          body: {
            status: "error",
            error: "subagent_forbidden",
            message: subagentForbiddenMessage(session.threadId),
          },
        };
      }
      return {
        status: 403,
        body: {
          status: "error",
          error: "run_mismatch",
          message: `Listener token is bound to stale run ${session.runId} on thread ${session.threadId}.`,
        },
      };
    }

    if (reloading) {
      return {
        status: 503,
        headers: { "retry-after": "1" },
        body: {
          status: "server_reloading",
          threadId: session.threadId,
          runId: session.runId,
          message: "Server is reloading; retry shortly.",
        },
      };
    }

    const stopSignal = yield* Deferred.make<WaitStopReason>();
    const activeWaiter: ActiveWaiter = { session, stopSignal };

    let threadWaiters = activeWaitersByThread.get(session.threadId);
    if (threadWaiters === undefined) {
      threadWaiters = new Set();
      activeWaitersByThread.set(session.threadId, threadWaiters);
    }
    threadWaiters.add(activeWaiter);

    let sessionWaiters = activeWaitersByListenerId.get(session.listenerId);
    if (sessionWaiters === undefined) {
      sessionWaiters = new Set();
      activeWaitersByListenerId.set(session.listenerId, sessionWaiters);
    }
    sessionWaiters.add(activeWaiter);

    let deliveredResponse = false;

    const cleanupWaiter = Effect.sync(() => {
      threadWaiters.delete(activeWaiter);
      if (threadWaiters.size === 0) {
        activeWaitersByThread.delete(session.threadId);
      }
      sessionWaiters.delete(activeWaiter);
      if (sessionWaiters.size === 0) {
        activeWaitersByListenerId.delete(session.listenerId);
      }
      notifyListenerStateWatchers(session.threadId);
      notifyWaiterDrainedIfEmpty();
    });

    const waitResult = yield* broker
      .waitForDeliveries<WaitStopReason>({
        threadId: session.threadId,
        autoAck: false,
        markVerifiedWaiter: true,
        onVerifiedWaiterChange: () => {
          notifyListenerStateWatchers(session.threadId);
        },
        stopSignal,
        ...(query.timeoutMs === undefined ? {} : { timeoutMs: query.timeoutMs }),
        beforeDrain: () =>
          checkSessionAllowedForRoot(session).pipe(
            Effect.map((check): WaitStopReason | undefined => {
              if (check.ok) return undefined;
              if (check.reason === "turn_ended") {
                return { _tag: "turn_ended", runStatus: check.runStatus };
              }
              if (check.reason === "subagent_forbidden") {
                return { _tag: "subagent_rejected" };
              }
              return { _tag: "revoked" };
            }),
          ),
      })
      .pipe(
        Effect.onInterrupt(() =>
          cleanupWaiter.pipe(
            Effect.andThen(
              deliveredResponse
                ? Effect.void
                : broker.flushFallbackOnDisconnect(session.threadId).pipe(Effect.asVoid),
            ),
          ),
        ),
        Effect.ensuring(cleanupWaiter),
      );

    deliveredResponse = true;

    if (waitResult.status === "messages") {
      const ackDeliveryIds = waitResult.messages.map((item) => item.deliveryId);
      return {
        status: 200,
        body: {
          status: "messages",
          threadId: session.threadId,
          runId: session.runId,
          listenerId: session.listenerId,
          messages: waitResult.messages.map(toHttpMessagePayload),
          ackDeliveryIds,
          ackInstruction: buildAckInstruction(ackDeliveryIds, waitResult.steerFallbackTimeoutMs),
          steerFallbackTimeoutMs: waitResult.steerFallbackTimeoutMs,
        },
      };
    }

    if (waitResult.status === "timeout") {
      return {
        status: 200,
        body: {
          status: "timeout",
          threadId: session.threadId,
          runId: session.runId,
        },
      };
    }

    switch (waitResult.reason._tag) {
      case "turn_ended":
        return {
          status: 200,
          body: {
            status: "turn_ended",
            threadId: session.threadId,
            runId: session.runId,
            reason: waitResult.reason.runStatus,
          },
        };
      case "unregistered":
        return {
          status: 200,
          body: {
            status: "unregistered",
            threadId: session.threadId,
            runId: session.runId,
          },
        };
      case "subagent_rejected":
        return {
          status: 403,
          body: {
            status: "error",
            error: "subagent_forbidden",
            message: subagentForbiddenMessage(session.threadId),
          },
        };
      case "revoked":
        return {
          status: 200,
          body: {
            status: "turn_ended",
            threadId: session.threadId,
            runId: session.runId,
            reason: waitResult.reason._tag,
          },
        };
      case "shutdown":
        return {
          status: 503,
          headers: { "retry-after": "1" },
          body: {
            status: "server_reloading",
            threadId: session.threadId,
            runId: session.runId,
            message: "Server is reloading; retry shortly.",
          },
        };
    }
  });

  return AsyncInboxService.of({
    broker,
    start,
    handleOrchestratorEvent,
    mintListener,
    receiveNonBlocking,
    hasActiveVerifiedListener,
    awaitVerifiedListenerState,
    enqueueIncomingMessage: broker.enqueueIncoming,
    handleWaitRequest,
    unregisterThread,
    prepareForReload,
    finalizeStartupKept,
  });
});

export const layer = Layer.effect(AsyncInboxService, make);

/**
 * Bridges `AgentCityService` onto `AsyncInboxService.broker` via `MailboxInboxConfigOverride`,
 * so postbox mail (`t3_mailbox`), inter-agent messages (`t3_thread_send`), and HTTP long-poll
 * listeners all share one queue with zero edits to `AgentCityService.ts`.
 */
export const layerMailboxBrokerBridge = Layer.effect(
  MailboxInboxConfigOverride,
  Effect.map(AsyncInboxService, (asyncInbox) => ({
    sharedBroker: asyncInbox.broker,
  })),
);

/**
 * Effect `HttpRouter` route for `GET /api/internal/async-inbox/wait`.
 * Mount with a single line inside `server.ts`'s `layerMakeRoutes`.
 */
export const routeLayer = HttpRouter.use((router) =>
  Effect.gen(function* () {
    const service = yield* AsyncInboxService;
    yield* router.add(
      "GET",
      ASYNC_INBOX_WAIT_PATH,
      Effect.gen(function* () {
        const request = yield* HttpServerRequest.HttpServerRequest;
        const query = parseWaitQueryFromUrl(request.url);
        const result = yield* service.handleWaitRequest(query);
        const headers = {
          "cache-control": "no-store",
          "x-content-type-options": "nosniff",
          ...result.headers,
        };
        // Empty 503 body so `curl --retry` never concatenates transient 503 text before the final 200 JSON.
        if (result.status === 503) {
          return HttpServerResponse.empty({ status: 503, headers });
        }
        return HttpServerResponse.jsonUnsafe(result.body, {
          status: result.status,
          headers,
        });
      }),
    );
  }),
);

/**
 * Standalone Node HTTP request/response adapter for `GET /api/internal/async-inbox/wait`.
 * Suitable for direct mounting on a raw `node:http` server or custom router.
 */
export async function handleAsyncInboxWaitRequest(
  service: AsyncInboxServiceShape,
  req: AsyncInboxNodeRequest,
  res: AsyncInboxNodeResponse,
): Promise<void> {
  const writeJson = (
    status: number,
    body: AsyncInboxWaitHttpBody,
    headers?: Record<string, string>,
  ) => {
    if (res.writableEnded === true || res.destroyed === true) return;
    if (status === 503) {
      res.writeHead(503, {
        "cache-control": "no-store",
        "x-content-type-options": "nosniff",
        ...headers,
      });
      res.end();
      return;
    }
    res.writeHead(status, {
      "content-type": "application/json; charset=utf-8",
      "cache-control": "no-store",
      "x-content-type-options": "nosniff",
      ...headers,
    });
    res.end(JSON.stringify(body));
  };

  if (req.method !== undefined && req.method !== "GET") {
    writeJson(405, {
      status: "error",
      error: "method_not_allowed",
      message: "Async inbox wait endpoint only accepts GET requests.",
    });
    return;
  }

  const query = parseWaitQueryFromUrl(req.url);
  const fiber = Effect.runFork(service.handleWaitRequest(query));

  const onResponseClose = () => {
    // In Node 18+, `res.on("close")` with `!res.writableEnded` reliably signals client abort/disconnect.
    if (res.writableEnded !== true) {
      void Effect.runPromise(Fiber.interrupt(fiber));
    }
  };
  res.on?.("close", onResponseClose);

  try {
    const result = await Effect.runPromise(Fiber.await(fiber));
    if (Exit.isSuccess(result)) {
      writeJson(result.value.status, result.value.body, result.value.headers);
    }
  } finally {
    if (res.off !== undefined) {
      res.off("close", onResponseClose);
    } else if (res.removeListener !== undefined) {
      res.removeListener("close", onResponseClose);
    }
  }
}
