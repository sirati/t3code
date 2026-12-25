import {
  buildSelfForkParentResumeMessage,
  CommandId,
  deriveSelfForkTitle,
  latestProviderTurnForAttempt,
  MessageId,
  OrchestratorMcpFailure,
  SELF_FORK_MAX_PENDING_PER_RUN,
  SELF_FORK_PENDING_MESSAGE,
  SELF_FORK_PENDING_NO_RESUME_MESSAGE,
  SelfForkRequestId,
  ThreadId,
  type ContextTransferId,
  type ModelSelection,
  type OrchestrationV2AppThread,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2ProviderCapabilities,
  type OrchestrationV2ProviderSession,
  type OrchestrationV2ProviderThread,
  type OrchestrationV2ProviderTurn,
  type OrchestrationV2Run,
  type OrchestrationV2RunAttempt,
  type OrchestrationV2ThreadForkSourcePoint,
  type ProviderInteractionMode,
  type ProviderThreadId,
  type RunId,
  type SelfForkDeferralReason,
  type SelfForkForkedResult,
  type SelfForkMode,
  type SelfForkPendingTurnEndResult,
  type SelfForkResumeBranchOutcome,
  type SelfForkToolResult,
} from "@t3tools/contracts";
import * as KeyedLock from "@t3tools/shared/KeyedLock";
import { modelSelectionCommandType } from "@t3tools/shared/model";
import { formatThreadLink } from "@t3tools/shared/threadLinks";
import * as Cause from "effect/Cause";
import * as Context from "effect/Context";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import type * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import * as SecureRandom from "effect/crypto/SecureRandom";

import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import { CliproxyAccountPinStore } from "../provider/antigravityAuthSupport.ts";
import { forkParked } from "../serverActivation.ts";
import { canForkBusySourceNatively, isActiveRun } from "./CommandPolicy.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as WorkspaceProfileService from "../workspaceProfiles/WorkspaceProfileService.ts";

const MAX_REMEMBERED_ENTRIES = 4_096;
const DEFAULT_FORK_TRANSFER_SETTLE_TIMEOUT_MS = 15_000;

export class SelfForkTransferSettleTimeoutMs extends Context.Reference<number>(
  "t3/orchestration-v2/SelfForkService/TransferSettleTimeoutMs",
  { defaultValue: () => DEFAULT_FORK_TRANSFER_SETTLE_TIMEOUT_MS },
) {}

export interface SelfForkRequestInput {
  readonly sourceThreadId: ThreadId;
  readonly activeRunId?: RunId | null | undefined;
  readonly forkPrompt: string;
  readonly parentContinuePrompt?: string | undefined;
  readonly title?: string | undefined;
  readonly mode?: SelfForkMode | undefined;
  readonly clientRequestId?: string | undefined;
  readonly autoResumeParent?: boolean | undefined;
  readonly modelSelection?: ModelSelection | undefined;
  readonly interactionMode?: ProviderInteractionMode | undefined;
  readonly formatLink?: ((threadId: ThreadId, title?: string) => string) | undefined;
}

export interface PendingSelfForkSummary {
  readonly forkRequestId: SelfForkRequestId;
  readonly sourceThreadId: ThreadId;
  readonly sourceRunId: RunId;
  readonly title: string;
  readonly autoResumeParent: boolean;
  readonly clientRequestId: string | undefined;
}

export interface ImmediateSelfForkEligibilityInput {
  readonly capabilities: OrchestrationV2ProviderCapabilities | undefined;
  readonly activeRun: OrchestrationV2Run;
  readonly runs: ReadonlyArray<OrchestrationV2Run>;
  readonly providerThreads: ReadonlyArray<OrchestrationV2ProviderThread>;
  readonly providerTurns: ReadonlyArray<OrchestrationV2ProviderTurn>;
  readonly attempts: ReadonlyArray<OrchestrationV2RunAttempt>;
  readonly activeProviderThreadId: ProviderThreadId | null;
}

export type ImmediateSelfForkEligibilityDecision =
  | {
      readonly eligible: true;
      readonly sourceRun: OrchestrationV2Run;
      readonly sourcePoint: OrchestrationV2ThreadForkSourcePoint;
    }
  | {
      readonly eligible: false;
      readonly reason: SelfForkDeferralReason;
      readonly note: string;
    };

function providerTurnForRun(
  attempts: ReadonlyArray<OrchestrationV2RunAttempt>,
  providerTurns: ReadonlyArray<OrchestrationV2ProviderTurn>,
  run: OrchestrationV2Run,
): OrchestrationV2ProviderTurn | undefined {
  if (run.activeAttemptId === null) return undefined;
  const latest = latestProviderTurnForAttempt(providerTurns, run.activeAttemptId);
  if (latest !== undefined) return latest;
  const namedTurnId = attempts.find(
    (candidate) => candidate.id === run.activeAttemptId,
  )?.providerTurnId;
  return namedTurnId === undefined || namedTurnId === null
    ? undefined
    : providerTurns.find((turn) => turn.id === namedTurnId);
}

/**
 * Decides whether `mode: "immediate_from_last_completed"` can fork immediately with a native
 * cache-preserving fork while `activeRun` is still running. Returns a deferral reason whenever
 * immediate execution would fall back to `portable_context` (prompt-cache miss) or has no prior
 * completed turn.
 */
export function evaluateImmediateSelfForkEligibility(
  input: ImmediateSelfForkEligibilityInput,
): ImmediateSelfForkEligibilityDecision {
  const { capabilities, activeRun } = input;
  if (
    capabilities === undefined ||
    !capabilities.threads.canForkThread ||
    capabilities.threads.canForkWhileSourceRunning !== true ||
    !capabilities.threads.canForkFromTurn ||
    capabilities.identity.nativeThreadIds !== "strong"
  ) {
    return {
      eligible: false,
      reason: "provider_cannot_fork_while_running",
      note: "Deferred to after_turn because this provider cannot natively fork while a turn is running without losing prompt cache.",
    };
  }

  const priorCompletedOrWaiting = input.runs
    .filter(
      (run) =>
        run.id !== activeRun.id &&
        run.ordinal < activeRun.ordinal &&
        (run.status === "completed" || run.status === "waiting"),
    )
    .toSorted((left, right) => right.ordinal - left.ordinal);

  const priorCheckpointed = priorCompletedOrWaiting.find(
    (run) => run.status === "completed" && run.checkpointId !== null,
  );
  const sourceRun = priorCheckpointed ?? priorCompletedOrWaiting[0];
  if (sourceRun === undefined) {
    return {
      eligible: false,
      reason: "no_prior_stable_run",
      note: "Deferred to after_turn because no prior completed turn exists to fork from yet.",
    };
  }

  const providerThreadId = sourceRun.providerThreadId ?? input.activeProviderThreadId;
  const sourceProviderThread =
    providerThreadId === null
      ? undefined
      : input.providerThreads.find((candidate) => candidate.id === providerThreadId);
  if (sourceProviderThread?.nativeThreadRef?.strength !== "strong") {
    return {
      eligible: false,
      reason: "weak_native_thread",
      note: "Deferred to after_turn because the prior turn lacks a strong native thread reference.",
    };
  }

  const sourceTurn = providerTurnForRun(input.attempts, input.providerTurns, sourceRun);
  const hasNativeTurnBoundary = sourceTurn?.nativeTurnRef != null;
  if (!canForkBusySourceNatively(capabilities, hasNativeTurnBoundary)) {
    return {
      eligible: false,
      reason: "no_native_turn_boundary",
      note: "Deferred to after_turn because the prior turn has no native turn boundary for mid-turn forking.",
    };
  }

  return {
    eligible: true,
    sourceRun,
    sourcePoint:
      priorCheckpointed !== undefined
        ? { type: "latest_stable" }
        : { type: "run", runId: sourceRun.id },
  };
}

interface PendingSelfForkEntry {
  readonly forkRequestId: SelfForkRequestId;
  readonly sourceThreadId: ThreadId;
  readonly sourceRunId: RunId;
  readonly forkPrompt: string;
  readonly parentContinuePrompt: string | undefined;
  readonly title: string;
  readonly autoResumeParent: boolean;
  readonly clientRequestId: string | undefined;
  readonly modelSelection: ModelSelection | undefined;
  readonly interactionMode: ProviderInteractionMode | undefined;
  readonly formatLink: ((threadId: ThreadId, title?: string) => string) | undefined;
}

type ClientRequestRecord =
  | {
      readonly kind: "pending";
      readonly sourceRunId: RunId;
      readonly result: SelfForkPendingTurnEndResult;
    }
  | {
      readonly kind: "completed";
      readonly result: SelfForkForkedResult;
    };

function rememberBoundedSet(set: Set<string>, key: string, maxSize: number): void {
  set.delete(key);
  set.add(key);
  for (const oldest of set) {
    if (set.size <= maxSize) break;
    set.delete(oldest);
  }
}

function setBoundedMap<K, V>(map: Map<K, V>, key: K, value: V, maxSize: number): void {
  map.delete(key);
  map.set(key, value);
  for (const oldest of map.keys()) {
    if (map.size <= maxSize) break;
    map.delete(oldest);
  }
}

function clientRequestKey(threadId: ThreadId, clientRequestId: string): string {
  return `${threadId}\0${clientRequestId}`;
}

function runClaimKey(threadId: ThreadId, runId: RunId): string {
  return `${threadId}:${runId}`;
}

function isOrchestratorThreadNotFoundError(error: Orchestrator.OrchestratorV2Error): boolean {
  return (
    error._tag === "OrchestratorProjectionError" &&
    typeof error.cause === "object" &&
    error.cause !== null &&
    "_tag" in error.cause &&
    (error.cause as { readonly _tag?: unknown })._tag === "ProjectionStoreThreadNotFoundError"
  );
}

function errorMessage(error: unknown): string {
  if (error instanceof Error && error.message.length > 0) return error.message;
  if (
    typeof error === "object" &&
    error !== null &&
    "message" in error &&
    typeof (error as { readonly message?: unknown }).message === "string" &&
    (error as { readonly message: string }).message.length > 0
  ) {
    return (error as { readonly message: string }).message;
  }
  return String(error);
}

function resolveSessionCapabilities(input: {
  readonly thread: Pick<OrchestrationV2AppThread, "providerInstanceId" | "activeProviderThreadId">;
  readonly activeRun: OrchestrationV2Run | undefined;
  readonly providerThreads: ReadonlyArray<OrchestrationV2ProviderThread>;
  readonly providerSessions: ReadonlyArray<OrchestrationV2ProviderSession>;
}): OrchestrationV2ProviderCapabilities | undefined {
  const providerThreadId =
    input.activeRun?.providerThreadId ?? input.thread.activeProviderThreadId ?? null;
  const providerThread =
    providerThreadId === null
      ? undefined
      : input.providerThreads.find((candidate) => candidate.id === providerThreadId);
  if (providerThread?.providerSessionId != null) {
    const exactSession = input.providerSessions.find(
      (session) =>
        session.id === providerThread.providerSessionId &&
        session.providerInstanceId === input.thread.providerInstanceId,
    );
    if (exactSession !== undefined) return exactSession.capabilities;
  }
  return input.providerSessions.findLast(
    (session) => session.providerInstanceId === input.thread.providerInstanceId,
  )?.capabilities;
}

function isRelevantEvent(event: OrchestrationV2DomainEvent): boolean {
  return (
    event.type === "run.updated" ||
    event.type === "thread.deleted" ||
    event.type === "thread.archived"
  );
}

export interface SelfForkServiceShape {
  readonly start: () => Effect.Effect<void, never, Scope.Scope>;
  readonly handleEvent: (event: OrchestrationV2DomainEvent) => Effect.Effect<void>;
  readonly requestSelfFork: (
    input: SelfForkRequestInput,
  ) => Effect.Effect<SelfForkToolResult, OrchestratorMcpFailure>;
  readonly hasPendingSelfFork: (threadId: ThreadId, runId?: RunId) => Effect.Effect<boolean>;
  readonly getPendingSelfForks: (
    threadId: ThreadId,
  ) => Effect.Effect<ReadonlyArray<PendingSelfForkSummary>>;
}

export class SelfForkService extends Context.Service<SelfForkService, SelfForkServiceShape>()(
  "t3/orchestration-v2/SelfForkService",
) {}

const make = Effect.gen(function* () {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const pinStore = yield* CliproxyAccountPinStore;
  const random = yield* SecureRandom.SecureRandom;
  const adapterRegistry = yield* Effect.serviceOption(
    ProviderAdapterRegistry.ProviderAdapterRegistryV2,
  );
  const serverEnvironment = yield* Effect.serviceOption(ServerEnvironment.ServerEnvironment);
  const workspaceProfiles = Option.getOrUndefined(
    yield* Effect.serviceOption(WorkspaceProfileService.WorkspaceProfileService),
  );
  const forkSettleTimeoutMs = yield* SelfForkTransferSettleTimeoutMs;
  const threadLock = yield* KeyedLock.make<ThreadId>();

  const pendingByThread = new Map<ThreadId, Array<PendingSelfForkEntry>>();
  const inFlightThreads = new Set<ThreadId>();
  const claimedRuns = new Set<string>();
  const clientRequests = new Map<string, ClientRequestRecord>();

  const allocateForkRequestId = Effect.fn("SelfForkService.allocateForkRequestId")(function* () {
    return SelfForkRequestId.make(`self-fork:${yield* random.uuidV4()}`);
  });

  const resolvePreferredAccount = Effect.fn("SelfForkService.resolvePreferredAccount")(function* (
    sourceThreadId: ThreadId,
  ) {
    const resolved = yield* pinStore
      .resolveBoundAccount(sourceThreadId)
      .pipe(Effect.orElseSucceed(() => undefined));
    return resolved ?? pinStore.getPinnedAccount(sourceThreadId) ?? null;
  });

  const resolveCapabilities = Effect.fn("SelfForkService.resolveCapabilities")(function* (input: {
    readonly thread: OrchestrationV2AppThread;
    readonly activeRun: OrchestrationV2Run | undefined;
    readonly providerThreads: ReadonlyArray<OrchestrationV2ProviderThread>;
    readonly providerSessions: ReadonlyArray<OrchestrationV2ProviderSession>;
  }): Effect.fn.Return<OrchestrationV2ProviderCapabilities | undefined> {
    const fromSession = resolveSessionCapabilities(input);
    if (fromSession !== undefined) return fromSession;
    if (Option.isNone(adapterRegistry)) return undefined;
    const registry = adapterRegistry.value;
    if (registry.getMetadata !== undefined) {
      const metadata = yield* registry
        .getMetadata(input.thread.providerInstanceId)
        .pipe(Effect.orElseSucceed(() => undefined));
      if (metadata !== undefined) return metadata.capabilities;
    }
    const adapter = yield* registry
      .get(input.thread.providerInstanceId)
      .pipe(Effect.orElseSucceed(() => undefined));
    if (adapter === undefined) return undefined;
    return yield* adapter.getCapabilities().pipe(Effect.orElseSucceed(() => undefined));
  });

  const resolveThreadLink = Effect.fn("SelfForkService.resolveThreadLink")(function* (
    targetThreadId: ThreadId,
    title: string,
    formatLink: ((threadId: ThreadId, title?: string) => string) | undefined,
  ): Effect.fn.Return<string | undefined> {
    if (formatLink !== undefined) {
      return formatLink(targetThreadId, title);
    }
    if (Option.isSome(serverEnvironment)) {
      const environmentId = yield* serverEnvironment.value.getEnvironmentId.pipe(
        Effect.orElseSucceed(() => undefined),
      );
      if (environmentId !== undefined) {
        return formatThreadLink({ environmentId, threadId: targetThreadId }, title);
      }
    }
    return undefined;
  });

  const awaitForkTransferSettled = Effect.fn("SelfForkService.awaitForkTransferSettled")(
    function* (params: {
      readonly targetThreadId: ThreadId;
      readonly transferId: ContextTransferId;
      readonly targetRunId: RunId | null;
      readonly afterSequence: number;
    }) {
      const alreadySettled = yield* orchestrator
        .getThreadRecords(params.targetThreadId, ["contextTransfers", "runs"])
        .pipe(
          Effect.map((records) => {
            const transfer = records.contextTransfers.find((t) => t.id === params.transferId);
            if (transfer !== undefined && transfer.status !== "pending") return true;
            if (params.targetRunId !== null) {
              const run = records.runs.find((r) => r.id === params.targetRunId);
              if (run !== undefined && run.status !== "preparing" && run.status !== "starting") {
                return true;
              }
            }
            return false;
          }),
          Effect.orElseSucceed(() => false),
        );
      if (alreadySettled) return;

      yield* orchestrator.streamReactorEvents("lifecycle", params.afterSequence).pipe(
        Stream.filter(
          (event) =>
            event.threadId === params.targetThreadId &&
            ((event.type === "context-transfer.updated" &&
              event.payload.id === params.transferId &&
              event.payload.status !== "pending") ||
              (event.type === "run.updated" &&
                params.targetRunId !== null &&
                event.payload.id === params.targetRunId &&
                event.payload.status !== "preparing" &&
                event.payload.status !== "starting") ||
              event.type === "thread.deleted"),
        ),
        Stream.take(1),
        Stream.runDrain,
        Effect.timeoutOption(Duration.millis(forkSettleTimeoutMs)),
        Effect.ignore,
      );
    },
  );

  interface ExecutedSingleFork {
    readonly result: SelfForkForkedResult;
    readonly transferId: ContextTransferId | undefined;
    readonly forkSequence: number;
  }

  const executeSingleFork = Effect.fn("SelfForkService.executeSingleFork")(function* (params: {
    readonly forkRequestId: SelfForkRequestId;
    readonly sourceThread: OrchestrationV2AppThread;
    readonly sourceRunId: RunId;
    readonly sourcePoint: OrchestrationV2ThreadForkSourcePoint;
    readonly forkPrompt: string;
    readonly title: string;
    readonly preferredAccount: string | null;
    readonly modelSelection: ModelSelection | undefined;
    readonly interactionMode: ProviderInteractionMode | undefined;
    readonly formatLink: ((threadId: ThreadId, title?: string) => string) | undefined;
  }): Effect.fn.Return<ExecutedSingleFork, OrchestratorMcpFailure> {
    const targetThreadId = ThreadId.make(params.forkRequestId);

    // Copy soft CLIProxy preferred-account affinity BEFORE dispatching `thread.fork` and the
    // first prompt so the forked provider session opens on the same account for prompt cache hits.
    if (params.preferredAccount !== null) {
      pinStore.pinThreadAccount(targetThreadId, params.preferredAccount);
    }

    const rollbackPin = Effect.sync(() => {
      if (params.preferredAccount !== null) {
        pinStore.clearPinnedAccount(targetThreadId);
        pinStore.forgetThread(targetThreadId);
      }
    });

    const forkExit = yield* Effect.exit(
      orchestrator.dispatch({
        type: "thread.fork",
        commandId: CommandId.make(`server:self-fork:fork:${params.forkRequestId}`),
        sourceThreadId: params.sourceThread.id,
        targetThreadId,
        sourcePoint: params.sourcePoint,
        title: params.title,
        createdBy: "agent",
        creationSource: "mcp",
      }),
    );
    if (Exit.isFailure(forkExit)) {
      yield* rollbackPin;
      if (Cause.hasInterruptsOnly(forkExit.cause)) {
        return yield* Effect.interrupt;
      }
      return yield* new OrchestratorMcpFailure({
        code: "orchestration_error",
        message: `Could not fork thread ${params.sourceThread.id}: ${errorMessage(Cause.squash(forkExit.cause))}`,
      });
    }

    const forkDispatched = forkExit.value;
    if (workspaceProfiles !== undefined) {
      yield* workspaceProfiles
        .inheritThreadWorkspaces({
          sourceThreadId: params.sourceThread.id,
          targetThreadId,
        })
        .pipe(
          Effect.catchCause((cause) =>
            Cause.hasInterruptsOnly(cause)
              ? Effect.interrupt
              : Effect.logWarning("Failed to inherit workspace affinity onto self-forked thread", {
                  sourceThreadId: params.sourceThread.id,
                  targetThreadId,
                  cause,
                }),
          ),
        );
    }
    const transferEvent = forkDispatched.storedEvents.find(
      (stored) => stored.event.type === "context-transfer.created",
    );
    const transferId =
      transferEvent?.event.type === "context-transfer.created"
        ? transferEvent.event.payload.id
        : undefined;

    if (
      params.interactionMode !== undefined &&
      params.interactionMode !== params.sourceThread.interactionMode
    ) {
      yield* orchestrator
        .dispatch({
          type: "thread.interaction-mode.set",
          commandId: CommandId.make(`server:self-fork:interaction-mode:${params.forkRequestId}`),
          threadId: targetThreadId,
          interactionMode: params.interactionMode,
        })
        .pipe(
          Effect.mapError(
            (error) =>
              new OrchestratorMcpFailure({
                code: "orchestration_error",
                message: `Forked thread ${targetThreadId}, but could not apply interactionMode: ${errorMessage(error)}`,
              }),
          ),
        );
    }

    if (params.modelSelection !== undefined) {
      const commandType = modelSelectionCommandType(
        params.sourceThread.providerInstanceId,
        params.modelSelection,
      );
      yield* orchestrator
        .dispatch({
          type: commandType,
          commandId: CommandId.make(`server:self-fork:model:${params.forkRequestId}`),
          threadId: targetThreadId,
          modelSelection: params.modelSelection,
        })
        .pipe(
          Effect.mapError(
            (error) =>
              new OrchestratorMcpFailure({
                code: "orchestration_error",
                message: `Forked thread ${targetThreadId}, but could not apply modelSelection: ${errorMessage(error)}`,
              }),
          ),
        );
    }

    const startDispatched = yield* orchestrator
      .dispatch({
        type: "message.dispatch",
        commandId: CommandId.make(`server:self-fork:start:${params.forkRequestId}`),
        messageId: MessageId.make(`t3-self-fork-start:${params.forkRequestId}`),
        threadId: targetThreadId,
        senderThreadId: params.sourceThread.id,
        text: params.forkPrompt,
        attachments: [],
        ...(params.modelSelection === undefined ? {} : { modelSelection: params.modelSelection }),
        dispatchMode: { type: "start_immediately" },
        createdBy: "agent",
        creationSource: "mcp",
      })
      .pipe(
        Effect.mapError(
          (error) =>
            new OrchestratorMcpFailure({
              code: "orchestration_error",
              message: `Forked thread ${targetThreadId}, but could not start its first turn: ${errorMessage(error)}`,
            }),
        ),
      );

    const createdRun = startDispatched.storedEvents.find(
      (stored) => stored.event.type === "run.created",
    );
    const targetRunId =
      createdRun?.event.type === "run.created" ? createdRun.event.payload.id : null;
    const link = yield* resolveThreadLink(targetThreadId, params.title, params.formatLink);

    const result: SelfForkForkedResult = {
      status: "forked" as const,
      forkRequestId: params.forkRequestId,
      sourceThreadId: params.sourceThread.id,
      sourceRunId: params.sourceRunId,
      targetThreadId,
      targetRunId,
      title: params.title,
      ...(link === undefined ? {} : { link }),
      ...(params.preferredAccount === null ? {} : { preferredAccount: params.preferredAccount }),
      message:
        link === undefined
          ? `Forked thread into "${params.title}" (${targetThreadId}) and started the branch.`
          : `Forked thread into ${link} (${targetThreadId}) and started the branch.`,
    };
    return {
      result,
      transferId,
      forkSequence: forkDispatched.sequence,
    };
  });

  const cancelPendingForThread = Effect.fn("SelfForkService.cancelPendingForThread")(function* (
    threadId: ThreadId,
    reason: string,
    runId?: RunId,
  ) {
    const existing = pendingByThread.get(threadId);
    if (existing === undefined || existing.length === 0) return;

    const remaining: Array<PendingSelfForkEntry> = [];
    const cancelled: Array<PendingSelfForkEntry> = [];
    for (const entry of existing) {
      if (runId === undefined || entry.sourceRunId === runId) {
        cancelled.push(entry);
      } else {
        remaining.push(entry);
      }
    }
    if (cancelled.length === 0) return;

    if (remaining.length === 0) {
      pendingByThread.delete(threadId);
    } else {
      pendingByThread.set(threadId, remaining);
    }

    for (const entry of cancelled) {
      if (entry.clientRequestId !== undefined) {
        const key = clientRequestKey(threadId, entry.clientRequestId);
        const record = clientRequests.get(key);
        if (record?.kind === "pending" && record.result.forkRequestId === entry.forkRequestId) {
          clientRequests.delete(key);
        }
      }
    }

    yield* Effect.logInfo("cancelled pending self-fork request(s)", {
      sourceThreadId: threadId,
      ...(runId === undefined ? {} : { sourceRunId: runId }),
      cancelledCount: cancelled.length,
      reason,
    });
  });

  const executePendingBatch = Effect.fn("SelfForkService.executePendingBatch")(function* (
    sourceThreadId: ThreadId,
    completedRun: OrchestrationV2Run,
  ) {
    const existing = pendingByThread.get(sourceThreadId);
    if (existing === undefined || existing.length === 0) return;

    const batch = existing.filter((entry) => entry.sourceRunId === completedRun.id);
    if (batch.length === 0) return;

    if (
      !completedRun.checkpointId &&
      (yield* orchestrator
        .hasUnsettledCheckpointCapture(sourceThreadId)
        .pipe(Effect.orElseSucceed(() => false)))
    ) {
      return;
    }

    const remaining = existing.filter((entry) => entry.sourceRunId !== completedRun.id);
    if (remaining.length === 0) {
      pendingByThread.delete(sourceThreadId);
    } else {
      pendingByThread.set(sourceThreadId, remaining);
    }

    const claimKey = runClaimKey(sourceThreadId, completedRun.id);
    rememberBoundedSet(claimedRuns, claimKey, MAX_REMEMBERED_ENTRIES);
    inFlightThreads.add(sourceThreadId);

    yield* Effect.gen(function* () {
      const records = yield* orchestrator
        .getThreadRecords(sourceThreadId, ["runs"])
        .pipe(Effect.orElseSucceed(() => undefined));
      if (
        records === undefined ||
        records.thread.deletedAt !== null ||
        records.thread.archivedAt !== null
      ) {
        for (const entry of batch) {
          if (entry.clientRequestId !== undefined) {
            clientRequests.delete(clientRequestKey(sourceThreadId, entry.clientRequestId));
          }
        }
        yield* Effect.logInfo("skipped pending self-fork because source thread is closed", {
          sourceThreadId,
          sourceRunId: completedRun.id,
          count: batch.length,
        });
        return;
      }

      const preferredAccount = yield* resolvePreferredAccount(sourceThreadId);
      const outcomes: Array<SelfForkResumeBranchOutcome> = [];
      const pendingTransfers: Array<{
        readonly targetThreadId: ThreadId;
        readonly transferId: ContextTransferId;
        readonly targetRunId: RunId | null;
        readonly afterSequence: number;
      }> = [];

      for (const entry of batch) {
        const resultExit = yield* Effect.exit(
          executeSingleFork({
            forkRequestId: entry.forkRequestId,
            sourceThread: records.thread,
            sourceRunId: completedRun.id,
            sourcePoint: { type: "run", runId: completedRun.id },
            forkPrompt: entry.forkPrompt,
            title: entry.title,
            preferredAccount,
            modelSelection: entry.modelSelection,
            interactionMode: entry.interactionMode,
            formatLink: entry.formatLink,
          }),
        );

        if (Exit.isSuccess(resultExit)) {
          const executed = resultExit.value;
          const forked = executed.result;
          if (entry.clientRequestId !== undefined) {
            setBoundedMap(
              clientRequests,
              clientRequestKey(sourceThreadId, entry.clientRequestId),
              { kind: "completed", result: forked },
              MAX_REMEMBERED_ENTRIES,
            );
          }
          if (executed.transferId !== undefined) {
            pendingTransfers.push({
              targetThreadId: forked.targetThreadId,
              transferId: executed.transferId,
              targetRunId: forked.targetRunId,
              afterSequence: executed.forkSequence,
            });
          }
          outcomes.push({
            targetThreadId: forked.targetThreadId,
            title: forked.title,
            ...(forked.link === undefined ? {} : { link: forked.link }),
            targetRunId: forked.targetRunId,
          });
          continue;
        }

        if (Cause.hasInterruptsOnly(resultExit.cause)) {
          return yield* Effect.interrupt;
        }
        const failureReason = errorMessage(Cause.squash(resultExit.cause));
        if (entry.clientRequestId !== undefined) {
          clientRequests.delete(clientRequestKey(sourceThreadId, entry.clientRequestId));
        }
        yield* Effect.logWarning("deferred self-fork execution failed for branch", {
          sourceThreadId,
          sourceRunId: completedRun.id,
          forkRequestId: entry.forkRequestId,
          error: failureReason,
        });
        outcomes.push({
          targetThreadId: ThreadId.make(entry.forkRequestId),
          title: entry.title,
          targetRunId: null,
          error: failureReason,
        });
      }

      const shouldResumeParent = batch.some((entry) => entry.autoResumeParent);
      if (!shouldResumeParent) return;

      // Wait for each fork's native `session.forkThread` transfer to consume while the parent is
      // still idle; otherwise starting the parent's resume run immediately marks `sourceBusy = true`
      // and forces providers without `canForkWhileSourceRunning` (Antigravity) onto `portable_context`.
      if (pendingTransfers.length > 0) {
        yield* Effect.forEach(pendingTransfers, (transfer) => awaitForkTransferSettled(transfer), {
          concurrency: "unbounded",
          discard: true,
        });
      }

      const customContinuePrompts: Array<string> = [];
      for (const entry of batch) {
        const trimmed = entry.parentContinuePrompt?.trim();
        if (trimmed && !customContinuePrompts.includes(trimmed)) {
          customContinuePrompts.push(trimmed);
        }
      }
      const parentContinuePrompt =
        customContinuePrompts.length === 0 ? undefined : customContinuePrompts.join("\n\n");
      const resumeText = buildSelfForkParentResumeMessage({
        parentContinuePrompt,
        forks: outcomes,
      });

      yield* orchestrator
        .dispatch({
          type: "message.dispatch",
          commandId: CommandId.make(`server:self-fork:resume:${sourceThreadId}:${completedRun.id}`),
          messageId: MessageId.make(`t3-self-fork-resume:${sourceThreadId}:${completedRun.id}`),
          threadId: sourceThreadId,
          text: resumeText,
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
          createdBy: "agent",
          creationSource: "server",
        })
        .pipe(
          Effect.catchCause((cause) =>
            Effect.logWarning("failed to auto-resume parent thread after self-fork", {
              sourceThreadId,
              sourceRunId: completedRun.id,
              cause,
            }),
          ),
        );
    }).pipe(
      Effect.ensuring(
        Effect.sync(() => {
          inFlightThreads.delete(sourceThreadId);
        }),
      ),
    );
  });

  const handleEventLocked = Effect.fn("SelfForkService.handleEventLocked")(function* (
    event: OrchestrationV2DomainEvent,
  ) {
    if (event.type === "thread.deleted" || event.type === "thread.archived") {
      yield* cancelPendingForThread(event.threadId, event.type);
      return;
    }
    if (event.type !== "run.updated") return;

    const run = event.payload;
    if (
      run.status === "preparing" ||
      run.status === "queued" ||
      run.status === "starting" ||
      run.status === "running" ||
      run.status === "waiting"
    ) {
      return;
    }
    if (
      run.status === "failed" ||
      run.status === "interrupted" ||
      run.status === "cancelled" ||
      run.status === "rolled_back"
    ) {
      yield* cancelPendingForThread(event.threadId, `run_${run.status}`, run.id);
      return;
    }

    // status === "completed"
    yield* executePendingBatch(event.threadId, run);
  });

  const handleEvent: SelfForkServiceShape["handleEvent"] = Effect.fn("SelfForkService.handleEvent")(
    function* (event) {
      if (!isRelevantEvent(event)) return;
      yield* threadLock.withLock(event.threadId, handleEventLocked(event));
    },
    (effect, event) =>
      effect.pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("self-fork event handling failed", {
            threadId: event.threadId,
            eventType: event.type,
            cause,
          }),
        ),
      ),
  );

  const start: SelfForkServiceShape["start"] = Effect.fn("SelfForkService.start")(function* () {
    const reactions = yield* KeyedLock.makeRunner<ThreadId>();
    yield* forkParked(
      Stream.runForEach(orchestrator.streamReactorEvents("lifecycle"), (event) =>
        isRelevantEvent(event) ? reactions.run(event.threadId, handleEvent(event)) : Effect.void,
      ),
    );
  });

  const requestSelfFork: SelfForkServiceShape["requestSelfFork"] = Effect.fn(
    "SelfForkService.requestSelfFork",
  )(function* (input) {
    return yield* threadLock.withLock(
      input.sourceThreadId,
      Effect.gen(function* () {
        const records = yield* orchestrator
          .getThreadRecords(input.sourceThreadId, [
            "runs",
            "attempts",
            "providerThreads",
            "providerTurns",
            "providerSessions",
          ])
          .pipe(
            Effect.mapError((error) => {
              const notFound = isOrchestratorThreadNotFoundError(error);
              return new OrchestratorMcpFailure({
                code: notFound ? "thread_not_found" : "orchestration_error",
                message: notFound
                  ? "The calling thread was not found."
                  : `Could not read thread ${input.sourceThreadId}: ${errorMessage(error)}`,
              });
            }),
          );

        const sourceThread = records.thread;
        if (sourceThread.deletedAt !== null) {
          return yield* new OrchestratorMcpFailure({
            code: "thread_not_found",
            message: "The calling thread was not found.",
          });
        }
        if (sourceThread.id.startsWith("t3-verifier:")) {
          return yield* new OrchestratorMcpFailure({
            code: "invalid_request",
            message: "Turn-completion verifier threads cannot fork themselves.",
          });
        }
        if (sourceThread.lineage.sideChat === true) {
          return yield* new OrchestratorMcpFailure({
            code: "invalid_request",
            message: "Side chats cannot fork themselves.",
          });
        }
        if (sourceThread.archivedAt !== null) {
          return yield* new OrchestratorMcpFailure({
            code: "invalid_request",
            message: "Archived threads cannot fork themselves.",
          });
        }

        const activeRunIds = new Set(records.runs.filter(isActiveRun).map((run) => run.id));

        // Idempotency check before cap enforcement so retrying an existing key never fails.
        if (input.clientRequestId !== undefined) {
          const key = clientRequestKey(sourceThread.id, input.clientRequestId);
          const existing = clientRequests.get(key);
          if (existing !== undefined) {
            if (existing.kind === "completed" || activeRunIds.has(existing.sourceRunId)) {
              return existing.result;
            }
            clientRequests.delete(key);
          }
        }

        const requestedMode: SelfForkMode = input.mode ?? "after_turn";
        const autoResumeParent = input.autoResumeParent ?? true;
        const resolvedTitle = deriveSelfForkTitle(
          input.title,
          input.forkPrompt,
          sourceThread.title,
        );

        const explicitActive =
          input.activeRunId == null
            ? undefined
            : records.runs.find((run) => run.id === input.activeRunId && isActiveRun(run));
        const activeRun = explicitActive ?? records.runs.findLast(isActiveRun);

        // If the thread is already idle, execute immediately from its latest completed/waiting turn.
        if (activeRun === undefined) {
          const latestForkable = records.runs
            .filter((run) => run.status === "completed" || run.status === "waiting")
            .toSorted((left, right) => right.ordinal - left.ordinal)[0];
          if (latestForkable === undefined) {
            return yield* new OrchestratorMcpFailure({
              code: "invalid_request",
              message:
                "Cannot self-fork: this thread has no active run and no completed turn to fork from.",
            });
          }
          const forkRequestId = yield* allocateForkRequestId();
          const preferredAccount = yield* resolvePreferredAccount(sourceThread.id);
          const { result: forked } = yield* executeSingleFork({
            forkRequestId,
            sourceThread,
            sourceRunId: latestForkable.id,
            sourcePoint: { type: "run", runId: latestForkable.id },
            forkPrompt: input.forkPrompt,
            title: resolvedTitle,
            preferredAccount,
            modelSelection: input.modelSelection,
            interactionMode: input.interactionMode,
            formatLink: input.formatLink,
          });
          if (input.clientRequestId !== undefined) {
            setBoundedMap(
              clientRequests,
              clientRequestKey(sourceThread.id, input.clientRequestId),
              { kind: "completed", result: forked },
              MAX_REMEMBERED_ENTRIES,
            );
          }
          return forked;
        }

        // Optional fast path: fork immediately from the last completed turn only when the provider
        // can natively fork while the source run is active without falling back to portable_context.
        let deferredFromImmediate:
          | { readonly reason: SelfForkDeferralReason; readonly note: string }
          | undefined;
        if (requestedMode === "immediate_from_last_completed") {
          const capabilities = yield* resolveCapabilities({
            thread: sourceThread,
            activeRun,
            providerThreads: records.providerThreads,
            providerSessions: records.providerSessions,
          });
          const eligibility = evaluateImmediateSelfForkEligibility({
            capabilities,
            activeRun,
            runs: records.runs,
            providerThreads: records.providerThreads,
            providerTurns: records.providerTurns,
            attempts: records.attempts,
            activeProviderThreadId: sourceThread.activeProviderThreadId,
          });
          if (eligibility.eligible) {
            const forkRequestId = yield* allocateForkRequestId();
            const preferredAccount = yield* resolvePreferredAccount(sourceThread.id);
            const { result: forked } = yield* executeSingleFork({
              forkRequestId,
              sourceThread,
              sourceRunId: eligibility.sourceRun.id,
              sourcePoint: eligibility.sourcePoint,
              forkPrompt: input.forkPrompt,
              title: resolvedTitle,
              preferredAccount,
              modelSelection: input.modelSelection,
              interactionMode: input.interactionMode,
              formatLink: input.formatLink,
            });
            if (input.clientRequestId !== undefined) {
              setBoundedMap(
                clientRequests,
                clientRequestKey(sourceThread.id, input.clientRequestId),
                { kind: "completed", result: forked },
                MAX_REMEMBERED_ENTRIES,
              );
            }
            return forked;
          }
          deferredFromImmediate = {
            reason: eligibility.reason,
            note: eligibility.note,
          };
        }

        // Default / deferred `after_turn` path: queue pending fork bound to `(sourceThreadId, activeRun.id)`.
        const previousList = pendingByThread.get(sourceThread.id) ?? [];
        const currentList: Array<PendingSelfForkEntry> = [];
        for (const candidate of previousList) {
          if (activeRunIds.has(candidate.sourceRunId)) {
            currentList.push(candidate);
          } else if (candidate.clientRequestId !== undefined) {
            const staleKey = clientRequestKey(sourceThread.id, candidate.clientRequestId);
            const record = clientRequests.get(staleKey);
            if (
              record?.kind === "pending" &&
              record.result.forkRequestId === candidate.forkRequestId
            ) {
              clientRequests.delete(staleKey);
            }
          }
        }
        const pendingForThisRun = currentList.filter((entry) => entry.sourceRunId === activeRun.id);
        if (pendingForThisRun.length >= SELF_FORK_MAX_PENDING_PER_RUN) {
          return yield* new OrchestratorMcpFailure({
            code: "invalid_request",
            message: `At most ${SELF_FORK_MAX_PENDING_PER_RUN} pending self-forks can be queued per run. End your turn now to execute the queued forks before requesting more.`,
          });
        }

        const forkRequestId = yield* allocateForkRequestId();
        const entry: PendingSelfForkEntry = {
          forkRequestId,
          sourceThreadId: sourceThread.id,
          sourceRunId: activeRun.id,
          forkPrompt: input.forkPrompt,
          parentContinuePrompt: input.parentContinuePrompt,
          title: resolvedTitle,
          autoResumeParent,
          clientRequestId: input.clientRequestId,
          modelSelection: input.modelSelection,
          interactionMode: input.interactionMode,
          formatLink: input.formatLink,
        };

        const nextList = [...currentList, entry];
        pendingByThread.set(sourceThread.id, nextList);

        const pendingCount = pendingForThisRun.length + 1;
        const result: SelfForkPendingTurnEndResult = {
          status: "pending_turn_end",
          forkRequestId,
          sourceThreadId: sourceThread.id,
          sourceRunId: activeRun.id,
          pendingCount,
          autoResumeParent,
          ...(deferredFromImmediate === undefined
            ? {}
            : {
                deferredFromMode: "immediate_from_last_completed" as const,
                deferredReason: deferredFromImmediate.reason,
                note: deferredFromImmediate.note,
              }),
          message: autoResumeParent
            ? SELF_FORK_PENDING_MESSAGE
            : SELF_FORK_PENDING_NO_RESUME_MESSAGE,
        };

        if (input.clientRequestId !== undefined) {
          setBoundedMap(
            clientRequests,
            clientRequestKey(sourceThread.id, input.clientRequestId),
            { kind: "pending", sourceRunId: activeRun.id, result },
            MAX_REMEMBERED_ENTRIES,
          );
        }

        return result;
      }),
    );
  });

  const hasPendingSelfFork: SelfForkServiceShape["hasPendingSelfFork"] = Effect.fn(
    "SelfForkService.hasPendingSelfFork",
  )((threadId, runId) =>
    Effect.sync(() => {
      if (runId !== undefined && claimedRuns.has(runClaimKey(threadId, runId))) {
        return true;
      }
      if (runId === undefined && inFlightThreads.has(threadId)) {
        return true;
      }
      const list = pendingByThread.get(threadId);
      if (list === undefined || list.length === 0) return false;
      return runId === undefined ? true : list.some((entry) => entry.sourceRunId === runId);
    }),
  );

  const getPendingSelfForks: SelfForkServiceShape["getPendingSelfForks"] = Effect.fn(
    "SelfForkService.getPendingSelfForks",
  )((threadId) =>
    Effect.sync(() =>
      (pendingByThread.get(threadId) ?? []).map((entry): PendingSelfForkSummary => ({
        forkRequestId: entry.forkRequestId,
        sourceThreadId: entry.sourceThreadId,
        sourceRunId: entry.sourceRunId,
        title: entry.title,
        autoResumeParent: entry.autoResumeParent,
        clientRequestId: entry.clientRequestId,
      })),
    ),
  );

  return SelfForkService.of({
    start,
    handleEvent,
    requestSelfFork,
    hasPendingSelfFork,
    getPendingSelfForks,
  });
});

export const layer = Layer.effect(SelfForkService, make);
