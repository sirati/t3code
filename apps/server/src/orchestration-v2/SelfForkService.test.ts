import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import {
  CheckpointId,
  CommandId,
  EnvironmentId,
  EventId,
  MessageId,
  NodeId,
  ProjectId,
  ProviderSessionId,
  ProviderThreadId,
  ProviderTurnId,
  RunAttemptId,
  RunId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2AppThread,
  OrchestrationV2Command,
  OrchestrationV2ConversationMessage,
  OrchestrationV2ProviderCapabilities,
  OrchestrationV2ProviderSession,
  OrchestrationV2ProviderThread,
  OrchestrationV2ProviderTurn,
  OrchestrationV2Run,
  OrchestrationV2RunAttempt,
  OrchestrationV2ThreadProjection,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import { checkpointWorkspace } from "@t3tools/provider-testing/replayWorkspace";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";

import {
  SELF_FORK_MAX_PENDING_PER_RUN,
  SELF_FORK_PENDING_MESSAGE,
  SELF_FORK_PENDING_NO_RESUME_MESSAGE,
} from "../../../../packages/contracts/src/selfFork.ts";
const TURN_COMPLETION_VERIFIER_THREAD_ID_PREFIX = "t3-verifier:";
import * as McpToolkitSupport from "../../testkit/McpToolkitSupport.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import { AntigravityProviderCapabilities } from "../provider/acp/AntigravityConfig.ts";
import {
  CliproxyAccountPinStore,
  makeCliproxyAccountPinStore,
} from "../provider/antigravityAuthSupport.ts";
import { ClaudeProviderCapabilities } from "./Adapters/ClaudeAdapterSupport.ts";
import { CodexProviderCapabilities } from "./Adapters/CodexAdapterSupport.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as SelfForkService from "./SelfForkService.ts";
import * as WorkspaceProfileService from "../workspaceProfiles/WorkspaceProfileService.ts";
import * as WorkspaceProfileStore from "../workspaceProfiles/WorkspaceProfileStore.ts";

const NOW = DateTime.makeUnsafe("2026-12-23T10:30:00.000Z");
const ENV_ID = EnvironmentId.make("env:self-fork-test");
const PROJECT_ID = ProjectId.make("project:self-fork-test");
const ANTIGRAVITY_INSTANCE = ProviderInstanceId.make("antigravity");
const ANTIGRAVITY_DRIVER = ProviderDriverKind.make("antigravity");
const CLAUDE_INSTANCE = ProviderInstanceId.make("claudeAgent");
const CLAUDE_DRIVER = ProviderDriverKind.make("claudeAgent");
const CODEX_INSTANCE = ProviderInstanceId.make("codex");
const CODEX_DRIVER = ProviderDriverKind.make("codex");

const ANTIGRAVITY_NEGOTIATED_CAPABILITIES: OrchestrationV2ProviderCapabilities = {
  ...AntigravityProviderCapabilities,
  threads: {
    ...AntigravityProviderCapabilities.threads,
    canForkThread: true,
  },
};

function makeThread(
  id: ThreadId,
  overrides: Partial<OrchestrationV2AppThread> = {},
): OrchestrationV2AppThread {
  const providerInstanceId = overrides.providerInstanceId ?? ANTIGRAVITY_INSTANCE;
  return {
    id,
    projectId: PROJECT_ID,
    title: "Main thread",
    providerInstanceId,
    modelSelection: { instanceId: providerInstanceId, model: "gemini-3-pro" },
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    worktreePath: null,
    createdBy: "user",
    creationSource: "web",
    activeProviderThreadId: ProviderThreadId.make(`pt:${id}`),
    lineage: {
      parentThreadId: null,
      relationshipToParent: null,
      rootThreadId: id,
    },
    forkedFrom: null,
    createdAt: NOW,
    updatedAt: NOW,
    archivedAt: null,
    settledOverride: null,
    settledAt: null,
    unsettledAt: null,
    snoozedUntil: null,
    snoozedAt: null,
    lastSnoozeWakeAt: null,
    limitRecovery: null,
    rollbackFailure: null,
    rollbackUnrestored: null,
    pinnedAt: null,
    pinOrderKey: null,
    activeOrderKey: null,
    activeOrderAt: null,
    autoSettleDisabledAt: null,
    guestShare: null,
    lastVisitedAt: null,
    opens: null,
    deletedAt: null,
    ...overrides,
  };
}

function makeRun(
  threadId: ThreadId,
  runId: RunId,
  overrides: Partial<OrchestrationV2Run> = {},
): OrchestrationV2Run {
  const providerInstanceId = overrides.providerInstanceId ?? ANTIGRAVITY_INSTANCE;
  return {
    id: runId,
    threadId,
    ordinal: 1,
    providerInstanceId,
    providerThreadId: ProviderThreadId.make(`pt:${threadId}`),
    modelSelection: { instanceId: providerInstanceId, model: "gemini-3-pro" },
    status: "running",
    userMessageId: MessageId.make(`msg:${runId}`),
    rootNodeId: NodeId.make(`node:${runId}`),
    activeAttemptId: RunAttemptId.make(`attempt:${runId}`),
    queuePosition: null,
    checkpointId: null,
    contextHandoffId: null,
    requestedAt: NOW,
    startedAt: NOW,
    completedAt: null,
    ...overrides,
  };
}

function makeProviderSession(
  id: ProviderSessionId,
  providerInstanceId: ProviderInstanceId,
  driver: ProviderDriverKind,
  capabilities: OrchestrationV2ProviderCapabilities,
): OrchestrationV2ProviderSession {
  return {
    id,
    driver,
    providerInstanceId,
    status: "ready",
    cwd: "/tmp/self-fork-test",
    model: "test-model",
    capabilities,
    createdAt: NOW,
    updatedAt: NOW,
    lastError: null,
  };
}

function makeProviderThread(
  threadId: ThreadId,
  providerInstanceId: ProviderInstanceId,
  driver: ProviderDriverKind,
  sessionId: ProviderSessionId,
  strength: "strong" | "weak" = "strong",
): OrchestrationV2ProviderThread {
  return {
    id: ProviderThreadId.make(`pt:${threadId}`),
    appThreadId: threadId,
    ownerNodeId: null,
    providerInstanceId,
    driver,
    providerSessionId: sessionId,
    status: "idle",
    nativeThreadRef: { driver, nativeId: `native:${threadId}`, strength },
    nativeConversationHeadRef: null,
    handoffIds: [],
    forkedFrom: null,
    firstRunOrdinal: 1,
    lastRunOrdinal: 1,
    createdAt: NOW,
    updatedAt: NOW,
  };
}

function makeProviderTurn(
  threadId: ThreadId,
  run: OrchestrationV2Run,
  driver: ProviderDriverKind,
  nativeTurnId: string | null,
): OrchestrationV2ProviderTurn {
  return {
    id: ProviderTurnId.make(`turn:${run.id}`),
    providerThreadId: run.providerThreadId ?? ProviderThreadId.make(`pt:${threadId}`),
    nodeId: run.rootNodeId ?? NodeId.make(`node:${run.id}`),
    runAttemptId: run.activeAttemptId!,
    nativeTurnRef:
      nativeTurnId === null ? null : { driver, nativeId: nativeTurnId, strength: "strong" },
    ordinal: run.ordinal,
    status: run.status === "completed" ? "completed" : "running",
    startedAt: NOW,
    completedAt: run.status === "completed" ? NOW : null,
  };
}

interface FakeThreadState {
  thread: OrchestrationV2AppThread;
  runs: Array<OrchestrationV2Run>;
  attempts: Array<OrchestrationV2RunAttempt>;
  messages: Array<OrchestrationV2ConversationMessage>;
  providerThreads: Array<OrchestrationV2ProviderThread>;
  providerTurns: Array<OrchestrationV2ProviderTurn>;
  providerSessions: Array<OrchestrationV2ProviderSession>;
}

function makeFakeHarness(
  options: {
    readonly unsettledCheckpoints?: Set<ThreadId>;
    readonly onDispatch?: (command: OrchestrationV2Command) => void;
    readonly failForkTitles?: ReadonlySet<string>;
  } = {},
) {
  const threads = new Map<ThreadId, FakeThreadState>();
  const dispatched: Array<OrchestrationV2Command> = [];
  const unsettled = options.unsettledCheckpoints ?? new Set<ThreadId>();

  const orchestratorOverrides: Partial<Orchestrator.OrchestratorV2Shape> = {
    dispatch: (command) =>
      Effect.gen(function* () {
        const typedCommand = command as OrchestrationV2Command;
        options.onDispatch?.(typedCommand);
        dispatched.push(typedCommand);
        if (typedCommand.type === "thread.fork") {
          if (typedCommand.title !== undefined && options.failForkTitles?.has(typedCommand.title)) {
            return yield* new Orchestrator.OrchestratorDispatchError({
              commandId: typedCommand.commandId,
              commandType: typedCommand.type,
              cause: `Injected failure for ${typedCommand.title}`,
            });
          }
          const source = threads.get(typedCommand.sourceThreadId);
          if (source === undefined) {
            return yield* new Orchestrator.OrchestratorProjectionError({
              threadId: typedCommand.sourceThreadId,
              cause: new ProjectionStore.ProjectionStoreThreadNotFoundError({
                threadId: typedCommand.sourceThreadId,
              }),
            });
          }
          threads.set(typedCommand.targetThreadId, {
            thread: makeThread(typedCommand.targetThreadId, {
              title: typedCommand.title ?? `${source.thread.title} fork`,
              providerInstanceId: source.thread.providerInstanceId,
              modelSelection: source.thread.modelSelection,
              runtimeMode: source.thread.runtimeMode,
              interactionMode: source.thread.interactionMode,
              lineage: {
                parentThreadId: typedCommand.sourceThreadId,
                relationshipToParent: "fork",
                rootThreadId: source.thread.lineage.rootThreadId,
                ...(typedCommand.sideChat ? { sideChat: true } : {}),
              },
            }),
            runs: [],
            attempts: [],
            messages: [],
            providerThreads: [],
            providerTurns: [],
            providerSessions: source.providerSessions,
          });
        }
        if (typedCommand.type === "thread.interaction-mode.set") {
          const state = threads.get(typedCommand.threadId);
          if (state !== undefined) {
            state.thread = { ...state.thread, interactionMode: typedCommand.interactionMode };
          }
        }
        if (
          typedCommand.type === "thread.model-selection.set" ||
          typedCommand.type === "provider.switch"
        ) {
          const state = threads.get(typedCommand.threadId);
          if (state !== undefined) {
            state.thread = {
              ...state.thread,
              providerInstanceId: typedCommand.modelSelection.instanceId,
              modelSelection: typedCommand.modelSelection,
            };
          }
        }
        if (typedCommand.type === "message.dispatch") {
          const state = threads.get(typedCommand.threadId);
          if (state !== undefined) {
            const nextOrdinal = state.runs.length + 1;
            const createdRun = makeRun(
              typedCommand.threadId,
              RunId.make(`run:${typedCommand.threadId}:${nextOrdinal}`),
              {
                ordinal: nextOrdinal,
                providerInstanceId: state.thread.providerInstanceId,
                modelSelection: typedCommand.modelSelection ?? state.thread.modelSelection,
                status: "running",
                userMessageId: typedCommand.messageId,
                completedAt: null,
              },
            );
            state.runs.push(createdRun);
            state.messages.push({
              id: typedCommand.messageId,
              threadId: typedCommand.threadId,
              runId: createdRun.id,
              nodeId: createdRun.rootNodeId,
              role: "user",
              text: typedCommand.text,
              attachments: [],
              streaming: false,
              createdBy: typedCommand.createdBy,
              creationSource: typedCommand.creationSource,
              ...(typedCommand.senderThreadId === undefined
                ? {}
                : { senderThreadId: typedCommand.senderThreadId }),
              createdAt: NOW,
              updatedAt: NOW,
            });
            return {
              sequence: dispatched.length,
              storedEvents: [
                {
                  sequence: dispatched.length,
                  commandId: typedCommand.commandId,
                  event: {
                    id: EventId.make(`evt:${dispatched.length}`),
                    type: "run.created" as const,
                    threadId: typedCommand.threadId,
                    runId: createdRun.id,
                    providerInstanceId: state.thread.providerInstanceId,
                    occurredAt: NOW,
                    payload: createdRun,
                  },
                },
              ],
            };
          }
        }
        return { sequence: dispatched.length, storedEvents: [] };
      }),
    getThreadRecords: ((threadId: ThreadId) =>
      Effect.suspend(() => {
        const state = threads.get(threadId);
        if (state === undefined) {
          return Effect.fail(
            new Orchestrator.OrchestratorProjectionError({
              threadId,
              cause: new ProjectionStore.ProjectionStoreThreadNotFoundError({ threadId }),
            }),
          );
        }
        return Effect.succeed({
          thread: state.thread,
          runs: state.runs,
          attempts: state.attempts,
          messages: state.messages,
          providerThreads: state.providerThreads,
          providerTurns: state.providerTurns,
          providerSessions: state.providerSessions,
          runtimeRequests: [],
          subagents: [],
          turnItems: [],
          contextTransfers: [],
        } as unknown as OrchestrationV2ThreadProjection);
      })) as Orchestrator.OrchestratorV2Shape["getThreadRecords"],
    hasUnsettledCheckpointCapture: (threadId) => Effect.succeed(unsettled.has(threadId)),
    streamReactorEvents: () => Stream.empty,
  };
  const orchestrator = Orchestrator.OrchestratorV2.of(
    orchestratorOverrides as Orchestrator.OrchestratorV2Shape,
  );

  const envLayer = Layer.succeed(ServerEnvironment.ServerEnvironment, {
    getEnvironmentId: Effect.succeed(ENV_ID),
    getDescriptor: Effect.succeed({
      environmentId: ENV_ID,
      label: "Test",
      platform: { os: "linux" as const, arch: "x64" as const },
      serverVersion: "0.0.0",
      capabilities: { repositoryIdentity: false },
    }),
  });

  return { threads, dispatched, unsettled, orchestrator, envLayer };
}

it.layer(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer))("SelfForkService", (it) => {
  it.effect(
    "evaluateImmediateSelfForkEligibility enforces native cache-preserving fork rules",
    () =>
      Effect.sync(() => {
        const threadId = ThreadId.make("thread:elig");
        const claudeSessionId = ProviderSessionId.make("ps:claude");
        const codexSessionId = ProviderSessionId.make("ps:codex");
        const run1 = makeRun(threadId, RunId.make("run:1"), {
          ordinal: 1,
          providerInstanceId: CLAUDE_INSTANCE,
          status: "completed",
          checkpointId: CheckpointId.make("cp:1"),
          completedAt: NOW,
        });
        const run2 = makeRun(threadId, RunId.make("run:2"), {
          ordinal: 2,
          providerInstanceId: CLAUDE_INSTANCE,
          status: "running",
        });

        // Claude: canForkWhileSourceRunning=true, exposesNativeTurnId=false -> eligible with latest_stable.
        const claudeDecision = SelfForkService.evaluateImmediateSelfForkEligibility({
          capabilities: ClaudeProviderCapabilities,
          activeRun: run2,
          runs: [run1, run2],
          providerThreads: [
            makeProviderThread(threadId, CLAUDE_INSTANCE, CLAUDE_DRIVER, claudeSessionId),
          ],
          providerTurns: [],
          attempts: [],
          activeProviderThreadId: ProviderThreadId.make(`pt:${threadId}`),
        });
        expect(claudeDecision).toEqual({
          eligible: true,
          sourceRun: run1,
          sourcePoint: { type: "latest_stable" },
        });

        // Codex: requires nativeTurnRef on prior turn.
        const codexRun1 = { ...run1, providerInstanceId: CODEX_INSTANCE };
        const codexRun2 = { ...run2, providerInstanceId: CODEX_INSTANCE };
        const codexWithoutBoundary = SelfForkService.evaluateImmediateSelfForkEligibility({
          capabilities: CodexProviderCapabilities,
          activeRun: codexRun2,
          runs: [codexRun1, codexRun2],
          providerThreads: [
            makeProviderThread(threadId, CODEX_INSTANCE, CODEX_DRIVER, codexSessionId),
          ],
          providerTurns: [makeProviderTurn(threadId, codexRun1, CODEX_DRIVER, null)],
          attempts: [],
          activeProviderThreadId: ProviderThreadId.make(`pt:${threadId}`),
        });
        expect(codexWithoutBoundary.eligible).toBe(false);
        if (!codexWithoutBoundary.eligible) {
          expect(codexWithoutBoundary.reason).toBe("no_native_turn_boundary");
        }

        const codexWithBoundary = SelfForkService.evaluateImmediateSelfForkEligibility({
          capabilities: CodexProviderCapabilities,
          activeRun: codexRun2,
          runs: [codexRun1, codexRun2],
          providerThreads: [
            makeProviderThread(threadId, CODEX_INSTANCE, CODEX_DRIVER, codexSessionId),
          ],
          providerTurns: [makeProviderTurn(threadId, codexRun1, CODEX_DRIVER, "native-turn-1")],
          attempts: [],
          activeProviderThreadId: ProviderThreadId.make(`pt:${threadId}`),
        });
        expect(codexWithBoundary).toEqual({
          eligible: true,
          sourceRun: codexRun1,
          sourcePoint: { type: "latest_stable" },
        });

        // Antigravity: canForkWhileSourceRunning unset -> deferred.
        const agyDecision = SelfForkService.evaluateImmediateSelfForkEligibility({
          capabilities: ANTIGRAVITY_NEGOTIATED_CAPABILITIES,
          activeRun: run2,
          runs: [run1, run2],
          providerThreads: [
            makeProviderThread(
              threadId,
              ANTIGRAVITY_INSTANCE,
              ANTIGRAVITY_DRIVER,
              ProviderSessionId.make("ps:agy"),
            ),
          ],
          providerTurns: [],
          attempts: [],
          activeProviderThreadId: ProviderThreadId.make(`pt:${threadId}`),
        });
        expect(agyDecision.eligible).toBe(false);
        if (!agyDecision.eligible) {
          expect(agyDecision.reason).toBe("provider_cannot_fork_while_running");
        }

        // Turn 1 (no prior completed run) on Claude -> deferred.
        const turn1Decision = SelfForkService.evaluateImmediateSelfForkEligibility({
          capabilities: ClaudeProviderCapabilities,
          activeRun: run2,
          runs: [run2],
          providerThreads: [
            makeProviderThread(threadId, CLAUDE_INSTANCE, CLAUDE_DRIVER, claudeSessionId),
          ],
          providerTurns: [],
          attempts: [],
          activeProviderThreadId: ProviderThreadId.make(`pt:${threadId}`),
        });
        expect(turn1Decision.eligible).toBe(false);
        if (!turn1Decision.eligible) {
          expect(turn1Decision.reason).toBe("no_prior_stable_run");
        }
      }),
  );

  it.effect(
    "defers in default after_turn mode, copies soft CLIProxy affinity before fork start, and auto-resumes parent with fork link",
    () =>
      Effect.gen(function* () {
        const parentThreadId = ThreadId.make("thread:parent-after-turn");
        const run1 = makeRun(parentThreadId, RunId.make("run:p1"), { status: "running" });
        const pinStore = makeCliproxyAccountPinStore();
        pinStore.recordBoundAccount(parentThreadId, "acct-warm-cache");

        const pinnedAtForkDispatch: Array<string | undefined> = [];
        const pinnedAtStartDispatch: Array<string | undefined> = [];

        const harness = makeFakeHarness({
          onDispatch: (command) => {
            if (command.type === "thread.fork") {
              pinnedAtForkDispatch.push(pinStore.getPinnedAccount(command.targetThreadId));
            }
            if (command.type === "message.dispatch" && command.threadId !== parentThreadId) {
              pinnedAtStartDispatch.push(pinStore.getPinnedAccount(command.threadId));
            }
          },
        });
        const sessionId = ProviderSessionId.make("ps:agy-1");
        harness.threads.set(parentThreadId, {
          thread: makeThread(parentThreadId),
          runs: [run1],
          attempts: [],
          messages: [],
          providerThreads: [
            makeProviderThread(parentThreadId, ANTIGRAVITY_INSTANCE, ANTIGRAVITY_DRIVER, sessionId),
          ],
          providerTurns: [],
          providerSessions: [
            makeProviderSession(
              sessionId,
              ANTIGRAVITY_INSTANCE,
              ANTIGRAVITY_DRIVER,
              ANTIGRAVITY_NEGOTIATED_CAPABILITIES,
            ),
          ],
        });

        const service = yield* SelfForkService.SelfForkService.pipe(
          Effect.provide(
            SelfForkService.layer.pipe(
              Layer.provide(Layer.succeed(Orchestrator.OrchestratorV2, harness.orchestrator)),
              Layer.provide(Layer.succeed(CliproxyAccountPinStore, pinStore)),
              Layer.provide(harness.envLayer),
            ),
          ),
        );

        const pending = yield* service.requestSelfFork({
          sourceThreadId: parentThreadId,
          activeRunId: run1.id,
          forkPrompt: "Explore alternative implementation B",
          parentContinuePrompt: "Continue with primary implementation A.",
          title: "Alternative B",
        });

        expect(pending.status).toBe("pending_turn_end");
        if (pending.status !== "pending_turn_end") return;
        expect(pending.sourceThreadId).toBe(parentThreadId);
        expect(pending.sourceRunId).toBe(run1.id);
        expect(pending.pendingCount).toBe(1);
        expect(pending.autoResumeParent).toBe(true);
        expect(pending.message).toBe(SELF_FORK_PENDING_MESSAGE);
        expect(harness.dispatched).toHaveLength(0);
        expect(yield* service.hasPendingSelfFork(parentThreadId, run1.id)).toBe(true);

        // Waiting status does not trigger prematurely.
        yield* service.handleEvent({
          id: EventId.make("evt:waiting"),
          type: "run.updated",
          threadId: parentThreadId,
          runId: run1.id,
          providerInstanceId: ANTIGRAVITY_INSTANCE,
          occurredAt: NOW,
          payload: { ...run1, status: "waiting" },
        });
        expect(harness.dispatched).toHaveLength(0);

        // Completed without checkpoint while checkpoint capture is unsettled waits for settlement.
        harness.unsettled.add(parentThreadId);
        yield* service.handleEvent({
          id: EventId.make("evt:completed-unsettled"),
          type: "run.updated",
          threadId: parentThreadId,
          runId: run1.id,
          providerInstanceId: ANTIGRAVITY_INSTANCE,
          occurredAt: NOW,
          payload: { ...run1, status: "completed", completedAt: NOW },
        });
        expect(harness.dispatched).toHaveLength(0);

        // Once checkpoint settles, self-fork executes cleanly.
        harness.unsettled.delete(parentThreadId);
        const completedRun1: OrchestrationV2Run = {
          ...run1,
          status: "completed",
          checkpointId: CheckpointId.make("cp:p1"),
          completedAt: NOW,
        };
        harness.threads.get(parentThreadId)!.runs[0] = completedRun1;
        yield* service.handleEvent({
          id: EventId.make("evt:completed-settled"),
          type: "run.updated",
          threadId: parentThreadId,
          runId: run1.id,
          providerInstanceId: ANTIGRAVITY_INSTANCE,
          occurredAt: NOW,
          payload: completedRun1,
        });

        expect(harness.dispatched.map((cmd) => cmd.type)).toEqual([
          "thread.fork",
          "message.dispatch",
          "message.dispatch",
        ]);

        const forkCmd = harness.dispatched[0]!;
        expect(forkCmd.type).toBe("thread.fork");
        if (forkCmd.type !== "thread.fork") return;
        expect(forkCmd.sourceThreadId).toBe(parentThreadId);
        expect(forkCmd.sourcePoint).toEqual({ type: "run", runId: run1.id });
        expect(forkCmd.sideChat).toBeUndefined();
        expect(forkCmd.title).toBe("Alternative B");

        // Soft CLIProxy affinity was set BEFORE both `thread.fork` and the fork's first prompt.
        expect(pinnedAtForkDispatch).toEqual(["acct-warm-cache"]);
        expect(pinnedAtStartDispatch).toEqual(["acct-warm-cache"]);
        expect(pinStore.getPinnedAccount(forkCmd.targetThreadId)).toBe("acct-warm-cache");

        const forkStartCmd = harness.dispatched[1]!;
        expect(forkStartCmd.type).toBe("message.dispatch");
        if (forkStartCmd.type !== "message.dispatch") return;
        expect(forkStartCmd.threadId).toBe(forkCmd.targetThreadId);
        expect(forkStartCmd.text).toBe("Explore alternative implementation B");

        const parentResumeCmd = harness.dispatched[2]!;
        expect(parentResumeCmd.type).toBe("message.dispatch");
        if (parentResumeCmd.type !== "message.dispatch") return;
        expect(parentResumeCmd.threadId).toBe(parentThreadId);
        expect(parentResumeCmd.text).toContain("Continue with primary implementation A.");
        expect(parentResumeCmd.text).toContain(forkCmd.targetThreadId);
        expect(parentResumeCmd.text).toContain(
          `t3-thread://v2/${ENV_ID}/${forkCmd.targetThreadId}`,
        );

        // Pending list is drained, while claimed run still suppresses TurnCompletionVerifier races.
        expect(yield* service.getPendingSelfForks(parentThreadId)).toHaveLength(0);
        expect(yield* service.hasPendingSelfFork(parentThreadId, run1.id)).toBe(true);
        expect(yield* service.hasPendingSelfFork(parentThreadId, RunId.make("run:other"))).toBe(
          false,
        );
      }),
  );

  it.effect(
    "queues multiple forks up to cap, enforces cap, preserves clientRequestId idempotency, and supports autoResumeParent=false",
    () =>
      Effect.gen(function* () {
        const parentThreadId = ThreadId.make("thread:multi-fork");
        const run1 = makeRun(parentThreadId, RunId.make("run:m1"), { status: "running" });
        const pinStore = makeCliproxyAccountPinStore();
        pinStore.recordBoundAccount(parentThreadId, "acct-batch");

        const harness = makeFakeHarness();
        harness.threads.set(parentThreadId, {
          thread: makeThread(parentThreadId),
          runs: [run1],
          attempts: [],
          messages: [],
          providerThreads: [],
          providerTurns: [],
          providerSessions: [],
        });

        const service = yield* SelfForkService.SelfForkService.pipe(
          Effect.provide(
            SelfForkService.layer.pipe(
              Layer.provide(Layer.succeed(Orchestrator.OrchestratorV2, harness.orchestrator)),
              Layer.provide(Layer.succeed(CliproxyAccountPinStore, pinStore)),
              Layer.provide(harness.envLayer),
            ),
          ),
        );

        const first = yield* service.requestSelfFork({
          sourceThreadId: parentThreadId,
          activeRunId: run1.id,
          forkPrompt: "Branch 1 work",
          title: "Branch 1",
          clientRequestId: "req-branch-1",
          parentContinuePrompt: "Resume main branch.",
        });
        expect(first.status).toBe("pending_turn_end");

        for (let i = 2; i <= SELF_FORK_MAX_PENDING_PER_RUN; i += 1) {
          const queued = yield* service.requestSelfFork({
            sourceThreadId: parentThreadId,
            activeRunId: run1.id,
            forkPrompt: `Branch ${i} work`,
            title: `Branch ${i}`,
          });
          expect(queued.status).toBe("pending_turn_end");
          if (queued.status === "pending_turn_end") {
            expect(queued.pendingCount).toBe(i);
          }
        }

        // Retrying an existing clientRequestId succeeds idempotently even at the cap.
        const replay = yield* service.requestSelfFork({
          sourceThreadId: parentThreadId,
          activeRunId: run1.id,
          forkPrompt: "Branch 1 work",
          title: "Branch 1",
          clientRequestId: "req-branch-1",
        });
        expect(replay).toEqual(first);

        // A 6th distinct self-fork on the same run is rejected.
        const overCap = yield* service
          .requestSelfFork({
            sourceThreadId: parentThreadId,
            activeRunId: run1.id,
            forkPrompt: "Branch 6 overflow",
          })
          .pipe(Effect.flip);
        expect(overCap.code).toBe("invalid_request");
        expect(overCap.message).toContain(String(SELF_FORK_MAX_PENDING_PER_RUN));

        // Completing run 1 creates all 5 forks and resumes parent once listing all 5.
        const completedRun1: OrchestrationV2Run = {
          ...run1,
          status: "completed",
          completedAt: NOW,
        };
        harness.threads.get(parentThreadId)!.runs[0] = completedRun1;
        yield* service.handleEvent({
          id: EventId.make("evt:m1-complete"),
          type: "run.updated",
          threadId: parentThreadId,
          runId: run1.id,
          providerInstanceId: ANTIGRAVITY_INSTANCE,
          occurredAt: NOW,
          payload: completedRun1,
        });

        const forkCommands = harness.dispatched.filter((cmd) => cmd.type === "thread.fork");
        expect(forkCommands).toHaveLength(SELF_FORK_MAX_PENDING_PER_RUN);
        for (const cmd of forkCommands) {
          if (cmd.type === "thread.fork") {
            expect(pinStore.getPinnedAccount(cmd.targetThreadId)).toBe("acct-batch");
          }
        }

        const parentResumes = harness.dispatched.filter(
          (cmd) => cmd.type === "message.dispatch" && cmd.threadId === parentThreadId,
        );
        expect(parentResumes).toHaveLength(1);
        const resumeCmd = parentResumes[0]!;
        if (resumeCmd.type === "message.dispatch") {
          expect(resumeCmd.text).toContain("Resume main branch.");
          expect(resumeCmd.text).toContain("5 fork branches");
          for (const cmd of forkCommands) {
            if (cmd.type === "thread.fork") {
              expect(resumeCmd.text).toContain(cmd.targetThreadId);
            }
          }
        }

        // Replaying req-branch-1 after execution returns the created forked result idempotently.
        const postReplay = yield* service.requestSelfFork({
          sourceThreadId: parentThreadId,
          forkPrompt: "Branch 1 work",
          clientRequestId: "req-branch-1",
        });
        expect(postReplay.status).toBe("forked");
        expect(harness.dispatched.filter((cmd) => cmd.type === "thread.fork")).toHaveLength(
          SELF_FORK_MAX_PENDING_PER_RUN,
        );

        // autoResumeParent: false skips resuming the parent thread after fork execution.
        const handoffThreadId = ThreadId.make("thread:handoff-only");
        const handoffRun = makeRun(handoffThreadId, RunId.make("run:h1"), { status: "running" });
        harness.threads.set(handoffThreadId, {
          thread: makeThread(handoffThreadId),
          runs: [handoffRun],
          attempts: [],
          messages: [],
          providerThreads: [],
          providerTurns: [],
          providerSessions: [],
        });

        const handoffPending = yield* service.requestSelfFork({
          sourceThreadId: handoffThreadId,
          activeRunId: handoffRun.id,
          forkPrompt: "Take over from here",
          autoResumeParent: false,
        });
        expect(handoffPending.status).toBe("pending_turn_end");
        if (handoffPending.status === "pending_turn_end") {
          expect(handoffPending.autoResumeParent).toBe(false);
          expect(handoffPending.message).toBe(SELF_FORK_PENDING_NO_RESUME_MESSAGE);
        }

        const completedHandoffRun: OrchestrationV2Run = {
          ...handoffRun,
          status: "completed",
          completedAt: NOW,
        };
        harness.threads.get(handoffThreadId)!.runs[0] = completedHandoffRun;
        yield* service.handleEvent({
          id: EventId.make("evt:h1-complete"),
          type: "run.updated",
          threadId: handoffThreadId,
          runId: handoffRun.id,
          providerInstanceId: ANTIGRAVITY_INSTANCE,
          occurredAt: NOW,
          payload: completedHandoffRun,
        });

        expect(
          harness.dispatched.filter(
            (cmd) => cmd.type === "thread.fork" && cmd.sourceThreadId === handoffThreadId,
          ),
        ).toHaveLength(1);
        expect(
          harness.dispatched.filter(
            (cmd) => cmd.type === "message.dispatch" && cmd.threadId === handoffThreadId,
          ),
        ).toHaveLength(0);
      }),
  );

  it.effect(
    "cancels and cleans up pending self-forks when the source run fails, is interrupted, or thread is deleted/archived",
    () =>
      Effect.gen(function* () {
        const harness = makeFakeHarness();
        const pinStore = makeCliproxyAccountPinStore();
        const threadId = ThreadId.make("thread:cancel-cases");

        const setupActiveRun = (runId: RunId, ordinal: number) => {
          const run = makeRun(threadId, runId, { ordinal, status: "running" });
          harness.threads.set(threadId, {
            thread: makeThread(threadId),
            runs: [run],
            attempts: [],
            messages: [],
            providerThreads: [],
            providerTurns: [],
            providerSessions: [],
          });
          return run;
        };

        const service = yield* SelfForkService.SelfForkService.pipe(
          Effect.provide(
            SelfForkService.layer.pipe(
              Layer.provide(Layer.succeed(Orchestrator.OrchestratorV2, harness.orchestrator)),
              Layer.provide(Layer.succeed(CliproxyAccountPinStore, pinStore)),
              Layer.provide(harness.envLayer),
            ),
          ),
        );

        // 1) Run failed -> cancelled and clientRequestId released for retry.
        const r1 = setupActiveRun(RunId.make("run:c1"), 1);
        const queued1 = yield* service.requestSelfFork({
          sourceThreadId: threadId,
          activeRunId: r1.id,
          forkPrompt: "Retryable branch",
          clientRequestId: "retryable-key",
        });
        expect(queued1.status).toBe("pending_turn_end");
        yield* service.handleEvent({
          id: EventId.make("evt:c1-fail"),
          type: "run.updated",
          threadId,
          runId: r1.id,
          providerInstanceId: ANTIGRAVITY_INSTANCE,
          occurredAt: NOW,
          payload: { ...r1, status: "failed", completedAt: NOW },
        });
        expect(yield* service.getPendingSelfForks(threadId)).toHaveLength(0);
        expect(yield* service.hasPendingSelfFork(threadId, r1.id)).toBe(false);
        expect(harness.dispatched).toHaveLength(0);

        // 2) Run interrupted -> cancelled; reusing retryable-key succeeds on new run.
        const r2 = setupActiveRun(RunId.make("run:c2"), 2);
        const queued2 = yield* service.requestSelfFork({
          sourceThreadId: threadId,
          activeRunId: r2.id,
          forkPrompt: "Retryable branch",
          clientRequestId: "retryable-key",
        });
        expect(queued2.status).toBe("pending_turn_end");
        if (queued2.status === "pending_turn_end") {
          expect(queued2.sourceRunId).toBe(r2.id);
        }
        yield* service.handleEvent({
          id: EventId.make("evt:c2-interrupt"),
          type: "run.updated",
          threadId,
          runId: r2.id,
          providerInstanceId: ANTIGRAVITY_INSTANCE,
          occurredAt: NOW,
          payload: { ...r2, status: "interrupted", completedAt: NOW },
        });
        expect(yield* service.getPendingSelfForks(threadId)).toHaveLength(0);
        expect(harness.dispatched).toHaveLength(0);

        // 3) Thread deleted -> cancelled.
        const r3 = setupActiveRun(RunId.make("run:c3"), 3);
        yield* service.requestSelfFork({
          sourceThreadId: threadId,
          activeRunId: r3.id,
          forkPrompt: "Branch before delete",
        });
        expect(yield* service.getPendingSelfForks(threadId)).toHaveLength(1);
        yield* service.handleEvent({
          id: EventId.make("evt:c3-delete"),
          type: "thread.deleted",
          threadId,
          providerInstanceId: ANTIGRAVITY_INSTANCE,
          occurredAt: NOW,
          payload: makeThread(threadId, { deletedAt: NOW }),
        });
        expect(yield* service.getPendingSelfForks(threadId)).toHaveLength(0);
        expect(harness.dispatched).toHaveLength(0);

        // 4) Thread archived -> cancelled.
        const r4 = setupActiveRun(RunId.make("run:c4"), 4);
        yield* service.requestSelfFork({
          sourceThreadId: threadId,
          activeRunId: r4.id,
          forkPrompt: "Branch before archive",
        });
        yield* service.handleEvent({
          id: EventId.make("evt:c4-archive"),
          type: "thread.archived",
          threadId,
          providerInstanceId: ANTIGRAVITY_INSTANCE,
          occurredAt: NOW,
          payload: makeThread(threadId, { archivedAt: NOW }),
        });
        expect(yield* service.getPendingSelfForks(threadId)).toHaveLength(0);
        expect(harness.dispatched).toHaveLength(0);
      }),
  );

  it.effect(
    "immediate_from_last_completed runs immediately on Claude/Codex with prior stable run and defers to after_turn on Antigravity or Turn 1",
    () =>
      Effect.gen(function* () {
        const harness = makeFakeHarness();
        const pinStore = makeCliproxyAccountPinStore();

        // 1) Claude Turn 2 (Turn 1 checkpointed) -> executes immediately from latest_stable.
        const claudeThreadId = ThreadId.make("thread:claude-imm");
        const claudeSessionId = ProviderSessionId.make("ps:claude-imm");
        const claudeRun1 = makeRun(claudeThreadId, RunId.make("run:claude-1"), {
          ordinal: 1,
          providerInstanceId: CLAUDE_INSTANCE,
          status: "completed",
          checkpointId: CheckpointId.make("cp:claude-1"),
          completedAt: NOW,
        });
        const claudeRun2 = makeRun(claudeThreadId, RunId.make("run:claude-2"), {
          ordinal: 2,
          providerInstanceId: CLAUDE_INSTANCE,
          status: "running",
        });
        harness.threads.set(claudeThreadId, {
          thread: makeThread(claudeThreadId, {
            providerInstanceId: CLAUDE_INSTANCE,
            modelSelection: { instanceId: CLAUDE_INSTANCE, model: "claude-sonnet-4-6" },
          }),
          runs: [claudeRun1, claudeRun2],
          attempts: [],
          messages: [],
          providerThreads: [
            makeProviderThread(claudeThreadId, CLAUDE_INSTANCE, CLAUDE_DRIVER, claudeSessionId),
          ],
          providerTurns: [],
          providerSessions: [
            makeProviderSession(
              claudeSessionId,
              CLAUDE_INSTANCE,
              CLAUDE_DRIVER,
              ClaudeProviderCapabilities,
            ),
          ],
        });
        pinStore.recordBoundAccount(claudeThreadId, "acct-claude-1");

        // 2) Antigravity Turn 2 (Turn 1 checkpointed) -> falls back to after_turn!
        const agyThreadId = ThreadId.make("thread:agy-fallback");
        const agySessionId = ProviderSessionId.make("ps:agy-fallback");
        const agyRun1 = makeRun(agyThreadId, RunId.make("run:agy-1"), {
          ordinal: 1,
          status: "completed",
          checkpointId: CheckpointId.make("cp:agy-1"),
          completedAt: NOW,
        });
        const agyRun2 = makeRun(agyThreadId, RunId.make("run:agy-2"), {
          ordinal: 2,
          status: "running",
        });
        harness.threads.set(agyThreadId, {
          thread: makeThread(agyThreadId),
          runs: [agyRun1, agyRun2],
          attempts: [],
          messages: [],
          providerThreads: [
            makeProviderThread(agyThreadId, ANTIGRAVITY_INSTANCE, ANTIGRAVITY_DRIVER, agySessionId),
          ],
          providerTurns: [],
          providerSessions: [
            makeProviderSession(
              agySessionId,
              ANTIGRAVITY_INSTANCE,
              ANTIGRAVITY_DRIVER,
              ANTIGRAVITY_NEGOTIATED_CAPABILITIES,
            ),
          ],
        });

        // 3) Claude Turn 1 (no prior completed run) -> falls back to after_turn!
        const turn1ThreadId = ThreadId.make("thread:claude-turn1");
        const turn1SessionId = ProviderSessionId.make("ps:claude-t1");
        const turn1Run = makeRun(turn1ThreadId, RunId.make("run:t1-1"), {
          ordinal: 1,
          providerInstanceId: CLAUDE_INSTANCE,
          status: "running",
        });
        harness.threads.set(turn1ThreadId, {
          thread: makeThread(turn1ThreadId, {
            providerInstanceId: CLAUDE_INSTANCE,
            modelSelection: { instanceId: CLAUDE_INSTANCE, model: "claude-sonnet-4-6" },
          }),
          runs: [turn1Run],
          attempts: [],
          messages: [],
          providerThreads: [
            makeProviderThread(turn1ThreadId, CLAUDE_INSTANCE, CLAUDE_DRIVER, turn1SessionId),
          ],
          providerTurns: [],
          providerSessions: [
            makeProviderSession(
              turn1SessionId,
              CLAUDE_INSTANCE,
              CLAUDE_DRIVER,
              ClaudeProviderCapabilities,
            ),
          ],
        });

        const service = yield* SelfForkService.SelfForkService.pipe(
          Effect.provide(
            SelfForkService.layer.pipe(
              Layer.provide(Layer.succeed(Orchestrator.OrchestratorV2, harness.orchestrator)),
              Layer.provide(Layer.succeed(CliproxyAccountPinStore, pinStore)),
              Layer.provide(harness.envLayer),
            ),
          ),
        );

        // Claude immediate execution
        const claudeResult = yield* service.requestSelfFork({
          sourceThreadId: claudeThreadId,
          activeRunId: claudeRun2.id,
          forkPrompt: "Parallel audit branch",
          title: "Parallel Audit",
          mode: "immediate_from_last_completed",
          clientRequestId: "imm-claude-1",
        });
        expect(claudeResult.status).toBe("forked");
        if (claudeResult.status !== "forked") return;
        expect(claudeResult.sourceRunId).toBe(claudeRun1.id);
        expect(claudeResult.link).toContain(
          `t3-thread://v2/${ENV_ID}/${claudeResult.targetThreadId}`,
        );
        expect(pinStore.getPinnedAccount(claudeResult.targetThreadId)).toBe("acct-claude-1");

        const claudeForkCmd = harness.dispatched.find((cmd) => cmd.type === "thread.fork");
        expect(claudeForkCmd?.type).toBe("thread.fork");
        if (claudeForkCmd?.type === "thread.fork") {
          expect(claudeForkCmd.sourcePoint).toEqual({ type: "latest_stable" });
          expect(claudeForkCmd.sideChat).toBeUndefined();
        }
        // Parent was NOT sent a resume message because it is still running Turn 2.
        expect(
          harness.dispatched.some(
            (cmd) => cmd.type === "message.dispatch" && cmd.threadId === claudeThreadId,
          ),
        ).toBe(false);

        // Idempotent replay on immediate fork returns same result without extra dispatch.
        const replayCountBefore = harness.dispatched.length;
        const claudeReplay = yield* service.requestSelfFork({
          sourceThreadId: claudeThreadId,
          activeRunId: claudeRun2.id,
          forkPrompt: "Parallel audit branch",
          mode: "immediate_from_last_completed",
          clientRequestId: "imm-claude-1",
        });
        expect(claudeReplay).toEqual(claudeResult);
        expect(harness.dispatched).toHaveLength(replayCountBefore);

        // Antigravity automatic fallback to after_turn (no immediate fork dispatched!).
        const agyResult = yield* service.requestSelfFork({
          sourceThreadId: agyThreadId,
          activeRunId: agyRun2.id,
          forkPrompt: "Antigravity parallel branch",
          mode: "immediate_from_last_completed",
        });
        expect(agyResult.status).toBe("pending_turn_end");
        if (agyResult.status !== "pending_turn_end") return;
        expect(agyResult.message).toBe(SELF_FORK_PENDING_MESSAGE);
        expect(agyResult.deferredFromMode).toBe("immediate_from_last_completed");
        expect(agyResult.deferredReason).toBe("provider_cannot_fork_while_running");
        expect(agyResult.note).toContain("after_turn");
        expect(harness.dispatched).toHaveLength(replayCountBefore);

        // Claude Turn 1 automatic fallback to after_turn.
        const turn1Result = yield* service.requestSelfFork({
          sourceThreadId: turn1ThreadId,
          activeRunId: turn1Run.id,
          forkPrompt: "Turn 1 branch",
          mode: "immediate_from_last_completed",
        });
        expect(turn1Result.status).toBe("pending_turn_end");
        if (turn1Result.status !== "pending_turn_end") return;
        expect(turn1Result.message).toBe(SELF_FORK_PENDING_MESSAGE);
        expect(turn1Result.deferredFromMode).toBe("immediate_from_last_completed");
        expect(turn1Result.deferredReason).toBe("no_prior_stable_run");
        expect(turn1Result.note).toContain("no prior completed turn");
      }),
  );

  it.effect(
    "rejects side chats, verifier forks, and empty idle threads; forks idle threads with completed turns immediately",
    () =>
      Effect.gen(function* () {
        const harness = makeFakeHarness();
        const pinStore = makeCliproxyAccountPinStore();

        const sideChatId = ThreadId.make("thread:side-chat");
        harness.threads.set(sideChatId, {
          thread: makeThread(sideChatId, {
            lineage: {
              parentThreadId: ThreadId.make("thread:root"),
              relationshipToParent: "fork",
              rootThreadId: ThreadId.make("thread:root"),
              sideChat: true,
            },
          }),
          runs: [makeRun(sideChatId, RunId.make("run:sc1"), { status: "running" })],
          attempts: [],
          messages: [],
          providerThreads: [],
          providerTurns: [],
          providerSessions: [],
        });

        const verifierId = ThreadId.make(`${TURN_COMPLETION_VERIFIER_THREAD_ID_PREFIX}root:r1`);
        harness.threads.set(verifierId, {
          thread: makeThread(verifierId),
          runs: [makeRun(verifierId, RunId.make("run:v1"), { status: "running" })],
          attempts: [],
          messages: [],
          providerThreads: [],
          providerTurns: [],
          providerSessions: [],
        });

        const emptyIdleId = ThreadId.make("thread:empty-idle");
        harness.threads.set(emptyIdleId, {
          thread: makeThread(emptyIdleId),
          runs: [],
          attempts: [],
          messages: [],
          providerThreads: [],
          providerTurns: [],
          providerSessions: [],
        });

        const completedIdleId = ThreadId.make("thread:completed-idle");
        const doneRun = makeRun(completedIdleId, RunId.make("run:idle-1"), {
          status: "completed",
          completedAt: NOW,
        });
        harness.threads.set(completedIdleId, {
          thread: makeThread(completedIdleId),
          runs: [doneRun],
          attempts: [],
          messages: [],
          providerThreads: [],
          providerTurns: [],
          providerSessions: [],
        });

        const service = yield* SelfForkService.SelfForkService.pipe(
          Effect.provide(
            SelfForkService.layer.pipe(
              Layer.provide(Layer.succeed(Orchestrator.OrchestratorV2, harness.orchestrator)),
              Layer.provide(Layer.succeed(CliproxyAccountPinStore, pinStore)),
              Layer.provide(harness.envLayer),
            ),
          ),
        );

        const sideChatErr = yield* service
          .requestSelfFork({ sourceThreadId: sideChatId, forkPrompt: "nope" })
          .pipe(Effect.flip);
        expect(sideChatErr.code).toBe("invalid_request");
        expect(sideChatErr.message).toContain("Side chats");

        const verifierErr = yield* service
          .requestSelfFork({ sourceThreadId: verifierId, forkPrompt: "nope" })
          .pipe(Effect.flip);
        expect(verifierErr.code).toBe("invalid_request");
        expect(verifierErr.message).toContain("verifier");

        const emptyIdleErr = yield* service
          .requestSelfFork({ sourceThreadId: emptyIdleId, forkPrompt: "nope" })
          .pipe(Effect.flip);
        expect(emptyIdleErr.code).toBe("invalid_request");

        const idleForked = yield* service.requestSelfFork({
          sourceThreadId: completedIdleId,
          forkPrompt: "Start from idle completed turn",
        });
        expect(idleForked.status).toBe("forked");
        if (idleForked.status === "forked") {
          expect(idleForked.sourceRunId).toBe(doneRun.id);
        }
      }),
  );
});

it.effect(
  "SelfForkService executes end-to-end on real SQLite OrchestratorV2 + EffectWorker with native fork and parent auto-resume",
  () =>
    Effect.gen(function* () {
      const turns: Array<McpToolkitSupport.ScriptedStartedTurn> = [];
      const startedTurns = yield* Queue.unbounded<McpToolkitSupport.ScriptedStartedTurn>();
      const nativeForkCalls: Array<{
        readonly sourceNativeId: string | null | undefined;
        readonly targetThreadId: ThreadId;
      }> = [];
      const pinStore = makeCliproxyAccountPinStore();
      const pinnedOnSessionOpen: Array<{
        readonly threadId: ThreadId | undefined;
        readonly pin: string | undefined;
      }> = [];

      const baseAdapter = McpToolkitSupport.makeScriptedProviderAdapter({
        instanceId: ANTIGRAVITY_INSTANCE,
        driver: ANTIGRAVITY_DRIVER,
        model: "gemini-3-pro",
        cwd: process.cwd(),
        capabilities: ANTIGRAVITY_NEGOTIATED_CAPABILITIES,
        turns,
      });

      const scriptedAdapter: ProviderAdapter.ProviderAdapter["Service"] = {
        ...baseAdapter,
        openSession: (input) =>
          Effect.gen(function* () {
            const runtime = yield* baseAdapter.openSession(input);
            const sessionNow = yield* DateTime.now;
            return {
              ...runtime,
              startTurn: (turn) =>
                runtime.startTurn(turn).pipe(
                  Effect.andThen(
                    Effect.suspend(() => {
                      const latest = turns.at(-1);
                      return latest === undefined
                        ? Effect.void
                        : Queue.offer(startedTurns, latest).pipe(Effect.asVoid);
                    }),
                  ),
                ),
              ensureThread: (ensureInput) =>
                Effect.sync(() => {
                  pinnedOnSessionOpen.push({
                    threadId: ensureInput.threadId,
                    pin: pinStore.getPinnedAccount(ensureInput.threadId),
                  });
                }).pipe(Effect.andThen(runtime.ensureThread(ensureInput))),
              forkThread: (forkInput) =>
                Effect.sync(() => {
                  nativeForkCalls.push({
                    sourceNativeId: forkInput.sourceProviderThread.nativeThreadRef?.nativeId,
                    targetThreadId: forkInput.targetThreadId,
                  });
                  pinnedOnSessionOpen.push({
                    threadId: forkInput.targetThreadId,
                    pin: pinStore.getPinnedAccount(forkInput.targetThreadId),
                  });
                  return {
                    id: ProviderThreadId.make(`provider-thread:fork:${forkInput.targetThreadId}`),
                    driver: ANTIGRAVITY_DRIVER,
                    providerInstanceId: ANTIGRAVITY_INSTANCE,
                    providerSessionId: runtime.providerSessionId,
                    appThreadId: forkInput.targetThreadId,
                    ownerNodeId: null,
                    nativeThreadRef: {
                      driver: ANTIGRAVITY_DRIVER,
                      nativeId: `native:fork:${forkInput.targetThreadId}`,
                      strength: "strong",
                    },
                    nativeConversationHeadRef: null,
                    status: "idle",
                    firstRunOrdinal: null,
                    lastRunOrdinal: null,
                    handoffIds: [],
                    forkedFrom: {
                      providerThreadId: forkInput.sourceProviderThread.id,
                    },
                    createdAt: sessionNow,
                    updatedAt: sessionNow,
                  } satisfies OrchestrationV2ProviderThread;
                }),
            };
          }),
      };

      const baseLayer = McpToolkitSupport.makeMcpTestBaseLayer({
        name: "self-fork-sqlite-e2e",
        runEffectWorker: true,
        adapterRegistry: ProviderAdapterRegistry.layerSingle(scriptedAdapter),
      });
      const workspaceStoreLayer = WorkspaceProfileStore.layer.pipe(Layer.provide(baseLayer));
      const workspaceProfilesLayer = WorkspaceProfileService.layer.pipe(
        Layer.provideMerge(workspaceStoreLayer),
        Layer.provide(baseLayer),
      );
      const fullLayer = SelfForkService.layer.pipe(
        Layer.provideMerge(workspaceProfilesLayer),
        Layer.provideMerge(baseLayer),
        Layer.provideMerge(Layer.succeed(CliproxyAccountPinStore, pinStore)),
      );

      yield* Effect.scoped(
        Effect.gen(function* () {
          const workspaceRoot = yield* checkpointWorkspace("self-fork-sqlite-e2e").pipe(
            Effect.provide(NodeServices.layer),
          );
          const projects = yield* ProjectService.ProjectService;
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const selfFork = yield* SelfForkService.SelfForkService;
          const workspaceProfiles = yield* WorkspaceProfileService.WorkspaceProfileService;
          const workspaceStore = yield* WorkspaceProfileStore.WorkspaceProfileStore;

          yield* selfFork.start();

          const work = yield* workspaceProfiles.createWorkspace({
            name: "Work",
            includeExistingThreads: false,
          });

          yield* projects.create({
            commandId: CommandId.make("cmd:create-project"),
            projectId: PROJECT_ID,
            title: "Self Fork E2E Project",
            workspaceRoot,
          });

          const parentThreadId = ThreadId.make("thread:sqlite-parent");
          yield* orchestrator.dispatch({
            type: "thread.create",
            commandId: CommandId.make("cmd:create-parent"),
            threadId: parentThreadId,
            projectId: PROJECT_ID,
            title: "SQLite Parent Thread",
            modelSelection: { instanceId: ANTIGRAVITY_INSTANCE, model: "gemini-3-pro" },
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            createdBy: "user",
            creationSource: "web",
          });
          yield* workspaceProfiles.recordThreadCreated({
            threadId: parentThreadId,
            workspaceProfileId: work.workspace.id,
          });

          pinStore.recordBoundAccount(parentThreadId, "acct-sqlite-e2e");

          const firstDispatch = yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("cmd:run-1"),
            messageId: MessageId.make("msg:run-1"),
            threadId: parentThreadId,
            text: "Analyze both approaches and fork to explore approach B.",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
          });
          const createdRunEvent = firstDispatch.storedEvents.find(
            (stored) => stored.event.type === "run.created",
          );
          expect(createdRunEvent?.event.type).toBe("run.created");
          if (createdRunEvent?.event.type !== "run.created") return;
          const run1Id = createdRunEvent.event.payload.id;

          // Wait deterministically for Run 1 to start via event queue (zero polling).
          const firstStartedTurn = yield* Queue.take(startedTurns);

          // While Run 1 is running on Antigravity, request a self-fork.
          const pending = yield* selfFork.requestSelfFork({
            sourceThreadId: parentThreadId,
            activeRunId: run1Id,
            forkPrompt: "Implement branch B with full cache preserved",
            parentContinuePrompt: "Continue branch A on parent.",
            title: "Branch B E2E",
          });
          expect(pending.status).toBe("pending_turn_end");
          if (pending.status !== "pending_turn_end") return;
          expect(pending.message).toBe(SELF_FORK_PENDING_MESSAGE);

          // End Run 1 cleanly from the scripted provider adapter.
          const completedAt = yield* DateTime.now;
          const providerTurnId = ProviderTurnId.make(
            `provider-turn:${firstStartedTurn.turn.attemptId}`,
          );
          yield* Queue.offer(firstStartedTurn.events, {
            type: "provider_turn.updated",
            driver: ANTIGRAVITY_DRIVER,
            providerTurn: {
              id: providerTurnId,
              providerThreadId: firstStartedTurn.turn.providerThread.id,
              nodeId: firstStartedTurn.turn.rootNodeId,
              runAttemptId: firstStartedTurn.turn.attemptId,
              nativeTurnRef: null,
              ordinal: firstStartedTurn.turn.providerTurnOrdinal,
              status: "completed",
              startedAt: NOW,
              completedAt,
            },
          });
          yield* Queue.offer(firstStartedTurn.events, {
            type: "turn.terminal",
            driver: ANTIGRAVITY_DRIVER,
            providerThreadId: firstStartedTurn.turn.providerThread.id,
            providerTurnId,
            runOrdinal: firstStartedTurn.turn.runOrdinal,
            status: "completed",
            failure: null,
            threadDisposition: "reusable",
          });

          // Wait deterministically for both the fork branch turn and parent resume turn to start.
          const targetThreadId = ThreadId.make(pending.forkRequestId);
          const secondStarted = yield* Queue.take(startedTurns);
          const thirdStarted = yield* Queue.take(startedTurns);
          expect([secondStarted.turn.threadId, thirdStarted.turn.threadId]).toEqual([
            targetThreadId,
            parentThreadId,
          ]);

          // Native fork was executed (NOT portable context fallback!) and CLIProxy pin was set before forkThread.
          expect(nativeForkCalls).toHaveLength(1);
          expect(nativeForkCalls[0]?.targetThreadId).toBe(targetThreadId);
          expect(
            pinnedOnSessionOpen.some(
              (entry) => entry.threadId === targetThreadId && entry.pin === "acct-sqlite-e2e",
            ),
          ).toBe(true);

          // Inspect persisted SQLite projections for both threads.
          const forkProjection = yield* orchestrator.getThreadProjection(targetThreadId);
          expect(forkProjection.thread.title).toBe("Branch B E2E");
          expect(forkProjection.thread.lineage.parentThreadId).toBe(parentThreadId);
          expect(forkProjection.thread.lineage.relationshipToParent).toBe("fork");
          expect(forkProjection.thread.lineage.sideChat).toBeUndefined();
          const forkWorkspaceRows = yield* workspaceStore.listByThreadId(targetThreadId);
          expect(forkWorkspaceRows.map((row) => row.workspaceId)).toEqual([work.workspace.id]);
          expect(forkWorkspaceRows[0]?.sentFromWorkspaceId).toBeNull();
          expect(forkWorkspaceRows[0]?.settledAt).toBeNull();
          expect(forkProjection.contextTransfers[0]?.status).toBe("consumed");
          expect(forkProjection.contextTransfers[0]?.resolution?.strategy).toBe("native_fork");
          expect(forkProjection.messages[0]?.text).toBe(
            "Implement branch B with full cache preserved",
          );

          const parentProjection = yield* orchestrator.getThreadProjection(parentThreadId);
          expect(parentProjection.messages.length).toBeGreaterThanOrEqual(2);
          const resumeMessage = parentProjection.messages.at(-1);
          expect(resumeMessage?.text).toContain("Continue branch A on parent.");
          expect(resumeMessage?.text).toContain(targetThreadId);
          expect(resumeMessage?.text).toContain("Branch B E2E");
        }),
      ).pipe(Effect.provide(fullLayer));
    }),
);
