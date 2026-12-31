import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { describe, expect, it } from "@effect/vitest";
import {
  type AgentCityError,
  MailboxMessageId,
  PostboxId,
  type PostboxThreadState,
} from "@t3tools/contracts/agentCity";
import {
  CommandId,
  ContextTransferId,
  EnvironmentId,
  IsoDateTime,
  MessageId,
  NodeId,
  NonNegativeInt,
  ProjectId,
  RunId,
  ThreadId,
  TrimmedNonEmptyString,
} from "@t3tools/contracts/baseSchemas";
import type { OrchestrationMessageContext } from "@t3tools/contracts/composerContext";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type {
  OrchestrationV2Actor,
  OrchestrationV2AppThread,
  OrchestrationV2CreationSource,
  OrchestrationV2Run,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProviderUsageWindow } from "@t3tools/contracts/providerUsageLimits";
import type { ServerProvider } from "@t3tools/contracts/server";
import { DEFAULT_SERVER_SETTINGS } from "@t3tools/contracts/settings";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Scope from "effect/Scope";
import * as TestClock from "effect/testing/TestClock";

import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import { CodexProviderCapabilities } from "../orchestration-v2/Adapters/CodexAdapterSupport.ts";
import * as CommandReceiptStore from "../orchestration-v2/CommandReceiptStore.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProviderAdapterRegistry from "../orchestration-v2/ProviderAdapterRegistry.ts";
import * as SideChatCacheForkService from "../orchestration-v2/SideChatCacheForkService.ts";
import * as ThreadForkService from "../orchestration-v2/ThreadForkService.ts";
import * as ThreadLaunch from "../orchestration-v2/ThreadLaunchService.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as ProviderRegistryMock from "../provider/testUtils/providerRegistryMock.ts";
import {
  CliproxyAccountPinStore,
  makeCliproxyAccountPinStore,
} from "../provider/antigravityAuthSupport.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as AgentCityService from "./AgentCityService.ts";
import * as AgentCityStore from "./AgentCityStore.ts";
import {
  MailboxInboxConfigOverride,
  makeMailboxInboxBroker,
  type MailboxInboxBrokerShape,
} from "./MailboxInboxBroker.ts";
import * as PostboxVanillaProjection from "./PostboxVanillaProjection.ts";
import * as ThreadCompactService from "./ThreadCompactService.ts";

interface MockThreadShell {
  id: ThreadId;
  projectId: ProjectId;
  title: string;
  providerInstanceId: ProviderInstanceId;
  modelSelection: ModelSelection;
  runtimeMode: "full-access" | "auto" | "approval-required";
  interactionMode: "default" | "plan";
  branch: string | null;
  worktreePath: string | null;
  lineage: {
    readonly parentThreadId: ThreadId | null;
    readonly relationshipToParent: "root" | "subagent" | "fork";
    readonly rootThreadId: ThreadId;
    readonly sideChat?: boolean | undefined;
  };
  latestRunId: RunId | null;
  activeRunId: RunId | null;
  activityRunStatus: "preparing" | "starting" | "running" | "waiting" | null;
  status: "idle" | "running" | "failed";
  lastError: string | null;
  lastErrorClass: string | null;
  limitRecovery: { readonly runId: RunId } | null;
  deletedAt: null;
}

interface RecordedSend {
  readonly threadId: ThreadId;
  readonly text: string;
  readonly mode: string;
  readonly runId: RunId;
  readonly context?: OrchestrationMessageContext | undefined;
}

interface RecordedDispatch {
  readonly type: string;
  readonly command: Record<string, unknown>;
}

const makeProvider = (options: {
  readonly instanceId: string;
  readonly driver: string;
  readonly models: ReadonlyArray<{ slug: string; name: string }>;
  readonly usageWindows?: ReadonlyArray<ServerProviderUsageWindow>;
}): ServerProvider =>
  ({
    instanceId: ProviderInstanceId.make(options.instanceId),
    driver: ProviderDriverKind.make(options.driver),
    status: "ready",
    enabled: true,
    installed: true,
    auth: { status: "authenticated" },
    models: options.models.map((m) => ({
      slug: m.slug,
      name: m.name,
      isCustom: false,
      capabilities: null,
    })),
    ...(options.usageWindows ? { usageLimits: { windows: options.usageWindows } } : {}),
  }) as unknown as ServerProvider;

function makeMailboxTestHarness(options?: {
  readonly providers?: ReadonlyArray<ServerProvider>;
  readonly settingsPatch?: Record<string, unknown>;
  readonly sharedInboxBroker?: MailboxInboxBrokerShape;
  readonly onCacheFork?: (
    input: SideChatCacheForkService.CachePreservingForkRequest,
  ) => Effect.Effect<SideChatCacheForkService.CachePreservingForkOutcome, never>;
  readonly onSend?: (ctx: {
    readonly threadId: ThreadId;
    readonly text: string;
    readonly mode: string;
    readonly shell: MockThreadShell;
    readonly service: () => AgentCityService.AgentCityServiceShape;
    readonly pinStore: ReturnType<typeof makeCliproxyAccountPinStore>;
  }) => Effect.Effect<
    {
      readonly status?: "completed" | "failed" | undefined;
      readonly errorClass?: string | undefined;
      readonly errorText?: string | undefined;
    } | void,
    AgentCityError
  >;
}) {
  const shells = new Map<ThreadId, MockThreadShell>();
  const sent: RecordedSend[] = [];
  const dispatched: RecordedDispatch[] = [];
  const launched: Array<Record<string, unknown>> = [];
  const runStatus = new Map<RunId, "completed" | "failed">();
  const pinStore = makeCliproxyAccountPinStore();
  let runSeq = 0;
  let capturedService: AgentCityService.AgentCityServiceShape | null = null;

  const defaultProviders: ReadonlyArray<ServerProvider> = options?.providers ?? [
    makeProvider({
      instanceId: "antigravity",
      driver: "antigravity",
      models: [
        { slug: "gemini-4-neon", name: "Gemini 4 Neon" },
        { slug: "gemini-helium", name: "Gemini Helium" },
        { slug: "gemini-4-hydrogen", name: "Gemini 4 Hydrogen" },
      ],
    }),
    makeProvider({
      instanceId: "claudeAgent",
      driver: "claudeAgent",
      models: [
        { slug: "claude-opus-5-5", name: "Claude Opus 5.5" },
        { slug: "claude-haiku-5-5", name: "Claude Haiku 5.5" },
      ],
    }),
  ];

  const registerThread = (input: {
    readonly id: ThreadId;
    readonly title: string;
    readonly instanceId?: string;
    readonly model?: string;
    readonly interactionMode?: "default" | "plan";
    readonly worktreePath?: string | null;
    readonly busy?: boolean;
  }) => {
    const providerInstanceId = ProviderInstanceId.make(input.instanceId ?? "antigravity");
    const shell: MockThreadShell = {
      id: input.id,
      projectId: ProjectId.make("project:alpha"),
      title: input.title,
      providerInstanceId,
      modelSelection: {
        instanceId: providerInstanceId,
        model: input.model ?? "gemini-4-neon",
      },
      runtimeMode: "full-access",
      interactionMode: input.interactionMode ?? "default",
      branch: input.worktreePath ? "feat/mailbox" : null,
      worktreePath: input.worktreePath ?? null,
      lineage: {
        parentThreadId: null,
        relationshipToParent: "root",
        rootThreadId: input.id,
      },
      latestRunId: RunId.make(`run:init:${input.id}`),
      activeRunId: input.busy ? RunId.make(`run:active:${input.id}`) : null,
      activityRunStatus: input.busy ? "running" : null,
      status: input.busy ? "running" : "idle",
      lastError: null,
      lastErrorClass: null,
      limitRecovery: null,
      deletedAt: null,
    };
    shells.set(input.id, shell);
    return shell;
  };

  const threadMgmt = {
    getThreadShell: (threadId: ThreadId) => Effect.succeed(shells.get(threadId) ?? null),
    dispatch: (command: Record<string, unknown>) =>
      Effect.gen(function* () {
        dispatched.push({ type: String(command.type), command });
        if (command.type === "thread.fork") {
          const source = shells.get(command.sourceThreadId as ThreadId);
          const targetId = command.targetThreadId as ThreadId;
          if (source !== undefined) {
            const nowUtc = DateTime.makeUnsafe("2026-07-24T09:10:00.000Z");
            const sourceThread: OrchestrationV2AppThread = {
              createdBy: "agent",
              creationSource: "mcp",
              id: source.id,
              projectId: source.projectId,
              title: source.title,
              providerInstanceId: source.providerInstanceId,
              modelSelection: source.modelSelection,
              runtimeMode: source.runtimeMode,
              interactionMode: source.interactionMode,
              branch: source.branch,
              worktreePath: source.worktreePath,
              activeProviderThreadId: null,
              lineage: {
                parentThreadId: source.lineage.parentThreadId,
                relationshipToParent:
                  source.lineage.relationshipToParent === "root"
                    ? null
                    : source.lineage.relationshipToParent,
                rootThreadId: source.lineage.rootThreadId,
                ...(source.lineage.sideChat ? { sideChat: true } : {}),
              },
              forkedFrom: null,
              createdAt: nowUtc,
              updatedAt: nowUtc,
              archivedAt: null,
              settledOverride: null,
              settledAt: null,
              lastVisitedAt: null,
              snoozedUntil: null,
              snoozedAt: null,
              deletedAt: null,
            };
            const sourceRunId = source.latestRunId;
            const sourceRun: OrchestrationV2Run | null =
              sourceRunId === null
                ? null
                : {
                    id: sourceRunId,
                    threadId: source.id,
                    ordinal: 1,
                    providerInstanceId: source.providerInstanceId,
                    modelSelection: source.modelSelection,
                    providerThreadId: null,
                    userMessageId: MessageId.make(`msg:${sourceRunId}`),
                    rootNodeId: null,
                    activeAttemptId: null,
                    status: "completed",
                    queuePosition: null,
                    requestedAt: nowUtc,
                    startedAt: nowUtc,
                    completedAt: nowUtc,
                    checkpointId: null,
                    contextHandoffId: null,
                  };
            const forkService = yield* ThreadForkService.ThreadForkServiceV2.pipe(
              Effect.provide(ThreadForkService.layer),
            );
            const plan = yield* forkService.plan({
              sourceProjection: { thread: sourceThread },
              sourceRun,
              sourceProviderThread: undefined,
              canonicalSourcePoint:
                sourceRun === null
                  ? { threadId: source.id }
                  : { threadId: source.id, runId: sourceRun.id },
              transferId: ContextTransferId.make(`transfer:${targetId}`),
              targetThreadId: targetId,
              ...(typeof command.title === "string" ? { title: command.title } : {}),
              ...(command.sideChat === true ? { sideChat: true } : {}),
              ...(command.asSubagent === true ? { asSubagent: true } : {}),
              createdBy: (command.createdBy as OrchestrationV2Actor | undefined) ?? "system",
              creationSource:
                (command.creationSource as OrchestrationV2CreationSource | undefined) ?? "server",
              createdAt: nowUtc,
            });
            shells.set(targetId, {
              ...source,
              id: targetId,
              title: plan.targetThread.title,
              lineage: {
                parentThreadId: plan.targetThread.lineage.parentThreadId,
                relationshipToParent: plan.targetThread.lineage.relationshipToParent ?? "root",
                rootThreadId: plan.targetThread.lineage.rootThreadId,
                ...(plan.targetThread.lineage.sideChat ? { sideChat: true } : {}),
              },
              activeRunId: null,
              activityRunStatus: null,
              status: "idle",
              lastError: null,
              lastErrorClass: null,
              limitRecovery: null,
            });
          }
        } else if (
          command.type === "thread.model-selection.set" ||
          command.type === "provider.switch"
        ) {
          const shell = shells.get(command.threadId as ThreadId);
          const sel = command.modelSelection as ModelSelection;
          if (shell !== undefined && sel !== undefined) {
            shell.modelSelection = sel;
            shell.providerInstanceId = sel.instanceId;
          }
        } else if (command.type === "thread.interaction-mode.set") {
          const shell = shells.get(command.threadId as ThreadId);
          if (shell !== undefined) {
            shell.interactionMode = command.interactionMode as "default" | "plan";
          }
        }
        return { sequence: dispatched.length, storedEvents: [] };
      }),
    sendToThread: (input: {
      readonly threadId: ThreadId;
      readonly text: string;
      readonly mode: string;
      readonly context?: OrchestrationMessageContext | undefined;
    }) =>
      Effect.gen(function* () {
        runSeq += 1;
        const id = RunId.make(`run:${runSeq}`);
        sent.push({
          threadId: input.threadId,
          text: input.text,
          mode: input.mode,
          runId: id,
          ...(input.context === undefined ? {} : { context: input.context }),
        });
        const shell = shells.get(input.threadId)!;
        shell.latestRunId = id;
        shell.lastError = null;
        shell.lastErrorClass = null;

        let status: "completed" | "failed" = "completed";
        if (options?.onSend !== undefined) {
          const outcome = yield* options
            .onSend({
              threadId: input.threadId,
              text: input.text,
              mode: input.mode,
              shell,
              service: () => capturedService!,
              pinStore,
            })
            .pipe(Effect.orDie);
          if (outcome?.status === "failed") {
            status = "failed";
            shell.lastErrorClass = outcome.errorClass ?? null;
            shell.lastError = outcome.errorText ?? null;
          }
        }
        runStatus.set(id, status);
        return {
          run: {
            id,
            status,
            activeAttemptId: null,
            rootNodeId: `node:${id}`,
          },
        };
      }),
    waitForThread: (input: { readonly runId: RunId }) =>
      Effect.succeed({
        run: {
          id: input.runId,
          status: runStatus.get(input.runId) ?? "completed",
          activeAttemptId: null,
          rootNodeId: `node:${input.runId}`,
        },
      }),
    getThreadRecords: () =>
      Effect.succeed({
        messages: [],
        turnItems: [],
        providerTurns: [],
      }),
  } as unknown as ThreadManagement.ThreadManagementService["Service"];

  const threadLaunch = {
    launch: (input: Record<string, unknown>) =>
      Effect.sync(() => {
        launched.push(input);
        const id = input.threadId as ThreadId;
        const modelSelection = input.modelSelection as ModelSelection;
        runSeq += 1;
        const initRunId = RunId.make(`run:boot:${runSeq}`);
        runStatus.set(initRunId, "completed");
        const subagentParent = input.subagentParent as
          | { readonly parentThreadId: ThreadId; readonly rootThreadId: ThreadId }
          | undefined;
        shells.set(id, {
          id,
          projectId: input.projectId as ProjectId,
          title: String(input.title),
          providerInstanceId: modelSelection.instanceId,
          modelSelection,
          runtimeMode: (input.runtimeMode as MockThreadShell["runtimeMode"]) ?? "full-access",
          interactionMode: (input.interactionMode as MockThreadShell["interactionMode"]) ?? "plan",
          branch: null,
          worktreePath: null,
          lineage: {
            parentThreadId: subagentParent?.parentThreadId ?? null,
            relationshipToParent: subagentParent ? "subagent" : "root",
            rootThreadId: subagentParent?.rootThreadId ?? id,
          },
          latestRunId: initRunId,
          activeRunId: null,
          activityRunStatus: null,
          status: "idle",
          lastError: null,
          lastErrorClass: null,
          limitRecovery: null,
          deletedAt: null,
        });
        return {
          threadId: id,
          resumed: false,
          projection: {
            runs: [
              {
                id: initRunId,
                status: "completed" as const,
                activeAttemptId: null,
                rootNodeId: `node:${initRunId}`,
              },
            ],
          },
        };
      }),
  } as unknown as ThreadLaunch.ThreadLaunchService["Service"];

  const projectService = {
    getById: () => Effect.succeedNone,
  } as unknown as ProjectService.ProjectService["Service"];

  const providerRegistry = {
    getProviders: Effect.succeed(defaultProviders),
  } as unknown as ProviderRegistry.ProviderRegistry["Service"];

  const serverSettings = {
    getSettings: Effect.succeed({
      ...DEFAULT_SERVER_SETTINGS,
      ...options?.settingsPatch,
    }),
  } as unknown as ServerSettings.ServerSettingsService["Service"];

  const compactService = {
    compactThread: () => Effect.die("unused"),
    forkWithHandoff: () => Effect.die("unused"),
    runForkLoop: () => Effect.die("unused"),
  } as unknown as ThreadCompactService.ThreadCompactService["Service"];

  const baseDeps = Layer.mergeAll(
    AgentCityStore.layer.pipe(Layer.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
    Layer.succeed(ThreadManagement.ThreadManagementService, threadMgmt),
    Layer.succeed(ThreadLaunch.ThreadLaunchService, threadLaunch),
    Layer.succeed(ProjectService.ProjectService, projectService),
    Layer.succeed(ProviderRegistry.ProviderRegistry, providerRegistry),
    Layer.succeed(ServerSettings.ServerSettingsService, serverSettings),
    Layer.succeed(ThreadCompactService.ThreadCompactService, compactService),
    Layer.succeed(CliproxyAccountPinStore, pinStore),
    ...(options?.sharedInboxBroker
      ? [Layer.succeed(MailboxInboxConfigOverride, { sharedBroker: options.sharedInboxBroker })]
      : []),
    ...(options?.onCacheFork
      ? [
          Layer.succeed(SideChatCacheForkService.SideChatCacheForkService, {
            forkPreservingCache: options.onCacheFork,
            dispatchMessage: (_cmd, inner) => inner(),
            dispatchMessageWithOutcome: () => Effect.die("unused"),
          }),
        ]
      : []),
    NodeCrypto.layer,
  );

  const layer = AgentCityService.layer.pipe(Layer.provideMerge(baseDeps));

  const setCapturedService = (svc: AgentCityService.AgentCityServiceShape) => {
    capturedService = svc;
  };

  return {
    layer,
    shells,
    sent,
    dispatched,
    launched,
    pinStore,
    registerThread,
    setCapturedService,
  };
}

describe("AgentCity Mailbox / Postbox Triage", () => {
  it.effect(
    "self-setup creates a read-only Antigravity gemini-helium postbox inheriting worktree and supports summary-only browse vs full-body search",
    () =>
      Effect.gen(function* () {
        let observedPinDuringFork: string | undefined;
        let observedPrompt = "";

        const harness = makeMailboxTestHarness({
          onSend: ({ threadId, text, shell, service, pinStore }) =>
            Effect.gen(function* () {
              if (!threadId.startsWith("postbox-triage:")) return;
              observedPrompt = text;
              observedPinDuringFork = pinStore.getPinnedAccount(threadId);
              expect(shell.interactionMode).toBe("plan");

              // First attempt an invalid summary (has numbers & abbreviations) to verify strict rejection.
              const invalidExit = yield* Effect.exit(
                service().executeMailboxTriageAction({
                  callerThreadId: threadId,
                  action: "submit_summary",
                  compactSummary: "PR #99 broke CI with 12% latency spike.",
                }),
              );
              expect(invalidExit._tag).toBe("Failure");

              // Submit a valid plain-English compact summary, then forward unmodified with steer.
              const validSummary =
                "The implementer finished updating the database schema and requested confirmation before migrating staging.";
              yield* service().executeMailboxTriageAction({
                callerThreadId: threadId,
                action: "submit_summary",
                compactSummary: validSummary,
              });
              yield* service().executeMailboxTriageAction({
                callerThreadId: threadId,
                action: "forward",
                steer: true,
                reason: "Needs quick confirmation from main agent.",
              });
            }),
        });

        const mainThread = ThreadId.make("thread:main-owner");
        const senderThread = ThreadId.make("thread:implementer-1");
        harness.registerThread({
          id: mainThread,
          title: "Main Coordinator",
          worktreePath: "/tmp/worktree-alpha",
        });
        harness.registerThread({ id: senderThread, title: "Implementer" });

        yield* Effect.gen(function* () {
          const svc = yield* AgentCityService.AgentCityService;
          harness.setCapturedService(svc);

          const setup = yield* svc.setupMailbox(
            {
              ownerThreadId: mainThread,
              instructions: "Escalate architecture questions and forward urgent blockers.",
            },
            { environmentId: EnvironmentId.make("env:local") },
          );

          expect(setup.created).toBe(true);
          expect(setup.mailbox.modelSelection).toEqual({
            instanceId: ProviderInstanceId.make("antigravity"),
            model: "gemini-helium",
          });
          expect(harness.launched).toHaveLength(1);
          expect(harness.launched[0]?.interactionMode).toBe("plan");
          expect(harness.launched[0]?.workspaceStrategy).toEqual({
            type: "existing_worktree",
            worktreePath: "/tmp/worktree-alpha",
            branch: "feat/mailbox",
          });

          // Bind a CLIProxy account to the unforked base postbox thread.
          harness.pinStore.recordBoundAccount(
            setup.mailbox.baseThreadId,
            "acct-cliproxy-1@example.com",
          );

          const sendRes = yield* svc.sendThroughPostbox(
            {
              toThreadId: mainThread,
              fromThreadId: senderThread,
              subject: "Database migration check",
              body: "Full detailed body mentioning unique-needle-quartz-token and exact migration SQL steps.",
              attemptedSteer: false,
            },
            { environmentId: EnvironmentId.make("env:local") },
          );

          // Same-account CLIProxy pin was applied to the triage fork and cleaned up afterwards.
          expect(observedPinDuringFork).toBe("acct-cliproxy-1@example.com");
          expect(
            harness.pinStore.getPinnedAccount(sendRes.message.triageForkThreadId!),
          ).toBeUndefined();

          // Prompt reminded the postbox about read-only research and unsteered hours/days delay.
          expect(observedPrompt).toContain("read-only mode");
          expect(observedPrompt).toContain("NOT steered");
          expect(observedPrompt).toContain("hours or days");

          // Base postbox thread was NOT polluted by the triage prompt.
          const baseThreadSends = harness.sent.filter(
            (entry) => entry.threadId === setup.mailbox.baseThreadId,
          );
          expect(baseThreadSends).toHaveLength(0);

          // Main thread received the exact unmodified raw body with mode "steer".
          const mainDeliveries = harness.sent.filter((entry) => entry.threadId === mainThread);
          expect(mainDeliveries).toHaveLength(1);
          expect(mainDeliveries[0]?.mode).toBe("steer");
          expect(mainDeliveries[0]?.text).toContain("unique-needle-quartz-token");

          // Browsing/listing without query returns ONLY compact summary + metadata (NO rawBody!).
          const browsed = yield* svc.browseMailboxMessages({
            postboxId: setup.mailbox.postboxId,
          });
          expect(browsed).toHaveLength(1);
          expect(browsed[0]?.compactSummary).toBe(
            "The implementer finished updating the database schema and requested confirmation before migrating staging.",
          );
          expect("rawBody" in (browsed[0] as Record<string, unknown>)).toBe(false);

          // Searching matches BOTH full body AND compact summary.
          const bodySearch = yield* svc.searchMailboxMessages({
            postboxId: setup.mailbox.postboxId,
            query: "unique-needle-quartz-token",
          });
          expect(bodySearch.matches).toHaveLength(1);
          expect(bodySearch.matches[0]?.matchedIn).toContain("body");
          expect(bodySearch.matches[0]?.bodyExcerpt).toContain("unique-needle-quartz-token");

          const summarySearch = yield* svc.searchMailboxMessages({
            postboxId: setup.mailbox.postboxId,
            query: "migrating staging",
          });
          expect(summarySearch.matches).toHaveLength(1);
          expect(summarySearch.matches[0]?.matchedIn).toContain("summary");

          // Manual read fetches the full original message.
          const full = yield* svc.readMailboxMessage(sendRes.message.id);
          expect(full?.rawBody).toContain("unique-needle-quartz-token");
        }).pipe(Effect.provide(harness.layer));
      }),
  );

  it.effect(
    "automatically switches mailbox model/harness along fallback chain when quota limit is hit",
    () =>
      Effect.gen(function* () {
        const modelsTriedOnFork: string[] = [];

        const harness = makeMailboxTestHarness({
          settingsPatch: {
            mailboxHarnessConfigs: {
              antigravity: {
                model: "gemini-helium",
                fallbacks: [
                  { providerInstanceId: "antigravity", model: "gemini-4-hydrogen" },
                  { providerInstanceId: "claudeAgent", model: "claude-haiku-5-5" },
                ],
              },
            },
          },
          onSend: ({ threadId, shell, service }) =>
            Effect.gen(function* () {
              if (!threadId.startsWith("postbox-triage:")) return;
              modelsTriedOnFork.push(`${shell.providerInstanceId}:${shell.modelSelection.model}`);
              // Simulate Antigravity helium & hydrogen both hitting quota; Claude Haiku succeeds!
              if (shell.providerInstanceId === ProviderInstanceId.make("antigravity")) {
                return {
                  status: "failed" as const,
                  errorClass: "usage_limit",
                  errorText: "Error 429: QUOTA_EXHAUSTED",
                };
              }
              yield* service().executeMailboxTriageAction({
                callerThreadId: threadId,
                action: "forward",
                compactSummary: "Another agent reported a build failure needing attention.",
                steer: false,
              });
              return { status: "completed" as const };
            }),
        });

        const mainThread = ThreadId.make("thread:main-quota");
        harness.registerThread({ id: mainThread, title: "Main Quota Test" });

        yield* Effect.gen(function* () {
          const svc = yield* AgentCityService.AgentCityService;
          harness.setCapturedService(svc);

          const setup = yield* svc.setupMailbox({ ownerThreadId: mainThread });
          expect(setup.mailbox.modelSelection.model).toBe("gemini-helium");

          const sendRes = yield* svc.sendThroughPostbox({
            toThreadId: mainThread,
            externalSource: "ci-webhook",
            body: "Build failed on linux target.",
            attemptedSteer: true,
          });

          expect(modelsTriedOnFork).toEqual([
            "antigravity:gemini-helium",
            "antigravity:gemini-4-hydrogen",
            "claudeAgent:claude-haiku-5-5",
          ]);
          expect(sendRes.delivered).toBe(true);
          expect(sendRes.switchedModel).toEqual({
            instanceId: ProviderInstanceId.make("claudeAgent"),
            model: "claude-haiku-5-5",
          });

          // Verify the base postbox thread itself switched to Claude Haiku via provider.switch!
          const switchedCommands = harness.dispatched.filter(
            (d) =>
              d.command.threadId === setup.mailbox.baseThreadId &&
              (d.type === "thread.model-selection.set" || d.type === "provider.switch"),
          );
          expect(switchedCommands.map((c) => c.type)).toEqual([
            "thread.model-selection.set",
            "provider.switch",
          ]);
          expect(harness.shells.get(setup.mailbox.baseThreadId)?.modelSelection).toEqual({
            instanceId: ProviderInstanceId.make("claudeAgent"),
            model: "claude-haiku-5-5",
          });
        }).pipe(Effect.provide(harness.layer));
      }),
  );

  it.effect(
    "supports all remaining triage actions: trim, escalate (as subagent under postbox-base via unified cache-preserving fork), redirect wrapper, and self_clarify wrapper",
    () =>
      Effect.gen(function* () {
        const cacheForkCalls: SideChatCacheForkService.CachePreservingForkRequest[] = [];
        let modeToExecute: "trim" | "escalate" | "redirect" | "self_clarify_then_withhold" = "trim";
        const redirectTarget = ThreadId.make("thread:specialist-agent");

        const harness = makeMailboxTestHarness({
          onCacheFork: (input) =>
            Effect.sync(() => {
              cacheForkCalls.push(input);
              const source = harness.shells.get(input.threadId)!;
              const targetThreadId = input.targetThreadId ?? ThreadId.make("postbox-escalation:1");
              harness.shells.set(targetThreadId, {
                ...source,
                id: targetThreadId,
                title: input.title ?? "Escalation",
                lineage: {
                  parentThreadId: input.attachParentThreadId ?? source.id,
                  relationshipToParent: input.asSubagent ? "subagent" : "fork",
                  rootThreadId: source.lineage.rootThreadId,
                },
                activeRunId: null,
                activityRunStatus: null,
                status: "idle",
              });
              return {
                sourceThreadId: input.threadId,
                targetThreadId,
                transferId: ContextTransferId.make(`tr:${targetThreadId}`),
                forkKind: input.forkKind ?? "escalate",
                driver: ProviderDriverKind.make("antigravity"),
                strategy: "busy_native_direct" as const,
                sourceWasBusy: true,
                preferredAccount: harness.pinStore.getPinnedAccount(input.threadId) ?? null,
                yieldedRunId: null,
                resumedMainThread: false,
                continueSkippedReason: "not_yielded" as const,
                initialRunId: null,
              };
            }),
          onSend: ({ threadId, service }) =>
            Effect.gen(function* () {
              if (!threadId.startsWith("postbox-triage:")) return;

              if (modeToExecute === "trim") {
                yield* service().executeMailboxTriageAction({
                  callerThreadId: threadId,
                  action: "trim",
                  compactSummary:
                    "Colleague shared deployment notes and asked about rollback policy.",
                  trimmedSummary:
                    "Staging deployment finished; colleague wants rollback policy confirmed.",
                  quotedSpans: ["Should we auto-rollback if health checks fail?"],
                  steer: false,
                });
              } else if (modeToExecute === "escalate") {
                yield* service().executeMailboxTriageAction({
                  callerThreadId: threadId,
                  action: "escalate",
                  compactSummary: "Partner agent proposed replacing the storage backend.",
                  escalationReason:
                    "Unclear whether the main agent wants a breaking storage change in this milestone.",
                  questions: ["Should we defer storage replacement to the next release?"],
                });
              } else if (modeToExecute === "redirect") {
                yield* service().executeMailboxTriageAction({
                  callerThreadId: threadId,
                  action: "redirect",
                  compactSummary: "Frontend agent asked about mobile icon layout styling.",
                  targetThreadId: redirectTarget,
                  redirectReason: "The specialist thread owns mobile layout styling.",
                  steer: false,
                });
              } else if (modeToExecute === "self_clarify_then_withhold") {
                yield* service().executeMailboxTriageAction({
                  callerThreadId: threadId,
                  action: "self_clarify",
                  unclearInstructionRef: "Previous note about deployment alerts",
                  clarification:
                    "Staging-only notices without failures should be treated as routine unless release freeze is active.",
                });
                yield* service().executeMailboxTriageAction({
                  callerThreadId: threadId,
                  action: "withhold",
                  compactSummary: "Routine staging notice archived without disturbing main.",
                  reason: "No action needed under clarified staging guidance.",
                });
              }
            }),
        });

        const mainThread = ThreadId.make("thread:main-actions");
        harness.registerThread({ id: mainThread, title: "Main Actions Thread", busy: true });
        harness.registerThread({ id: redirectTarget, title: "Mobile Specialist" });
        harness.pinStore.recordBoundAccount(mainThread, "acct-main@example.com");

        yield* Effect.gen(function* () {
          const svc = yield* AgentCityService.AgentCityService;
          harness.setCapturedService(svc);

          const setup = yield* svc.setupMailbox(
            { ownerThreadId: mainThread },
            { environmentId: EnvironmentId.make("env:prod") },
          );

          // 1. Trim
          modeToExecute = "trim";
          const trimRes = yield* svc.sendThroughPostbox(
            {
              toThreadId: mainThread,
              externalSource: "deploy-bot",
              body: "Very long log...\nShould we auto-rollback if health checks fail?\nMore logs...",
            },
            { environmentId: EnvironmentId.make("env:prod") },
          );
          expect(trimRes.message.triageAction).toBe("trim");
          expect(trimRes.message.deliveredText).toContain("sent by deploy-bot, handled by Postbox");
          expect(trimRes.message.deliveredText?.toLowerCase()).not.toContain(
            "sent by the postbox agent",
          );
          expect(trimRes.message.deliveredText).toContain(
            "> Should we auto-rollback if health checks fail?",
          );
          expect(trimRes.message.deliveredText).toContain(trimRes.message.id);

          // 2. Escalate on BUSY main thread invokes unified SideChatCacheForkService
          //    attaching as a subagent under postbox-base (NOT sideChat/fork on owner)!
          modeToExecute = "escalate";
          const escalateRes = yield* svc.sendThroughPostbox(
            {
              toThreadId: mainThread,
              externalSource: "architect",
              body: "Should we replace SQLite with Postgres right now?",
              busyForkStrategy: "last_completed_turn",
              busyForkPolicy: { maxNewTokensForDirectFork: 2_000 },
            },
            { environmentId: EnvironmentId.make("env:prod") },
          );
          expect(escalateRes.message.triageAction).toBe("escalate");
          expect(cacheForkCalls).toHaveLength(1);
          expect(cacheForkCalls[0]).toMatchObject({
            threadId: mainThread,
            forkKind: "escalate",
            asSubagent: true,
            attachParentThreadId: setup.mailbox.baseThreadId,
            busyForkStrategy: "last_completed_turn",
            busyForkPolicy: { maxNewTokensForDirectFork: 2_000 },
          });
          expect(cacheForkCalls[0]?.sideChat).toBeUndefined();
          const escalatedShell = harness.shells.get(escalateRes.message.escalatedThreadId!);
          expect(escalatedShell?.lineage).toEqual({
            parentThreadId: setup.mailbox.baseThreadId,
            relationshipToParent: "subagent",
            rootThreadId: mainThread,
          });
          const escalationMsg = harness.sent.find(
            (s) => s.threadId === escalateRes.message.escalatedThreadId,
          );
          expect(escalationMsg?.text).toContain("Own this escalation end-to-end");
          expect(escalationMsg?.text).toContain("do not punt to the main thread");
          expect(escalationMsg?.text).toContain("never send thanks or acknowledgments");
          expect(escalationMsg?.text).toContain("t3_thread_send");
          expect(escalationMsg?.text).toContain(setup.mailbox.baseThreadId);
          expect(escalationMsg?.text).not.toContain("t3_mailbox_instruct");
          expect(escalationMsg?.text).not.toContain('action: "send"');

          // 3. Redirect wrapper includes clickable original thread link & does NOT tell target to forward back
          modeToExecute = "redirect";
          const redirectRes = yield* svc.sendThroughPostbox(
            {
              toThreadId: mainThread,
              externalSource: "designer",
              body: "Please tweak the mobile tab bar padding.",
            },
            { environmentId: EnvironmentId.make("env:prod") },
          );
          expect(redirectRes.message.triageAction).toBe("redirect");
          expect(redirectRes.message.redirectedToThreadId).toBe(redirectTarget);
          const redirectedSend = harness.sent.find((s) => s.threadId === redirectTarget);
          expect(redirectedSend?.text).toContain(
            "[Main Actions Thread](t3-thread://v2/env:prod/thread:main-actions)",
          );
          expect(redirectedSend?.text).toContain("more likely to handle it");
          expect(redirectedSend?.text.toLowerCase()).not.toContain("forward it to");
          expect(redirectedSend?.text.toLowerCase()).not.toContain("forward this to");

          // 4. Self-clarify delivers wrapped non-override clarification to unforked base postbox & updates fork point!
          modeToExecute = "self_clarify_then_withhold";
          const beforeSelfClarifyStatus = yield* svc.getMailboxStatus({
            ownerThreadId: mainThread,
          });
          const oldForkRunId = beforeSelfClarifyStatus.mailbox?.baseForkRunId;

          const clarifyRes = yield* svc.sendThroughPostbox(
            {
              toThreadId: mainThread,
              externalSource: "staging-cron",
              body: "Staging deploy finished cleanly.",
            },
            { environmentId: EnvironmentId.make("env:prod") },
          );
          expect(clarifyRes.message.triageAction).toBe("withhold");

          const baseSelfClarifySend = harness.sent.find(
            (s) =>
              s.threadId === setup.mailbox.baseThreadId &&
              s.text.includes("Postbox Self-Clarification"),
          );
          expect(baseSelfClarifySend).toBeDefined();
          expect(baseSelfClarifySend?.text).toContain("forked version of you");
          expect(baseSelfClarifySend?.text).toContain("CANNOT override actual instructions");

          const afterSelfClarifyStatus = yield* svc.getMailboxStatus({ ownerThreadId: mainThread });
          expect(afterSelfClarifyStatus.mailbox?.baseForkRunId).not.toBe(oldForkRunId);
          expect(afterSelfClarifyStatus.mailbox?.baseForkRunId).toBe(baseSelfClarifySend?.runId);
        }).pipe(Effect.provide(harness.layer));
      }),
  );

  it.effect(
    "supports unforked additional_instructions becoming the new fork point and re_audit_mail re-triaging existing messages",
    () =>
      Effect.gen(function* () {
        let shouldForwardOnAudit = false;
        const forkSourcePoints: Array<unknown> = [];

        const harness = makeMailboxTestHarness({
          onSend: ({ threadId, text, service }) =>
            Effect.gen(function* () {
              if (!threadId.startsWith("postbox-triage:")) return;
              if (text.includes("[RE-AUDIT REQUEST]") && shouldForwardOnAudit) {
                yield* service().executeMailboxTriageAction({
                  callerThreadId: threadId,
                  action: "forward",
                  compactSummary: "Security notice surfaced after updated instructions.",
                  steer: true,
                });
              } else {
                yield* service().executeMailboxTriageAction({
                  callerThreadId: threadId,
                  action: "withhold",
                  compactSummary: "Security notice initially withheld by postbox.",
                  reason: "Not marked urgent under initial guidance.",
                });
              }
            }),
        });

        const mainThread = ThreadId.make("thread:main-instruct");
        harness.registerThread({ id: mainThread, title: "Main Instruct Test" });

        yield* Effect.gen(function* () {
          const svc = yield* AgentCityService.AgentCityService;
          harness.setCapturedService(svc);

          const setup = yield* svc.setupMailbox({ ownerThreadId: mainThread });

          // Initial mail gets withheld.
          const initial = yield* svc.sendThroughPostbox({
            toThreadId: mainThread,
            externalSource: "security-scanner",
            body: "Dependency advisory detected in transit package.",
          });
          expect(initial.message.triageAction).toBe("withhold");
          expect(initial.delivered).toBe(false);

          // Main agent sends `additional_instructions` directly to the UNFORKED base postbox thread.
          const instructRes = yield* svc.instructMailbox({
            ownerThreadId: mainThread,
            type: "additional_instructions",
            instructions: TrimmedNonEmptyString.make(
              "Always forward dependency security advisories immediately with steer enabled.",
            ),
          });
          expect(instructRes.type).toBe("additional_instructions");
          expect(instructRes.baseThreadId).toBe(setup.mailbox.baseThreadId);
          expect(instructRes.newForkRunId).not.toBeNull();

          const baseInstructionSend = harness.sent.find(
            (s) =>
              s.threadId === setup.mailbox.baseThreadId &&
              s.text.includes("Main Agent Instruction Update"),
          );
          expect(baseInstructionSend?.runId).toBe(instructRes.newForkRunId);

          // Trigger `re_audit_mail` and confirm the triage fork starts from the new fork point!
          shouldForwardOnAudit = true;
          const reAuditRes = yield* svc.instructMailbox({
            ownerThreadId: mainThread,
            type: "re_audit_mail",
          });

          for (const d of harness.dispatched) {
            if (
              d.type === "thread.fork" &&
              d.command.sourceThreadId === setup.mailbox.baseThreadId
            ) {
              forkSourcePoints.push(d.command.sourcePoint);
            }
          }
          expect(forkSourcePoints.at(-1)).toEqual({
            type: "run",
            runId: instructRes.newForkRunId,
          });

          expect(reAuditRes.reAuditedCount).toBe(1);
          expect(reAuditRes.reAudited[0]?.messageId).toBe(initial.message.id);
          expect(reAuditRes.reAudited[0]?.previousAction).toBe("withhold");
          expect(reAuditRes.reAudited[0]?.newAction).toBe("forward");
          expect(reAuditRes.reAudited[0]?.delivered).toBe(true);

          const reloaded = yield* svc.readMailboxMessage(initial.message.id);
          expect(reloaded?.reAuditCount).toBe(1);
          expect(reloaded?.triageAction).toBe("forward");
        }).pipe(Effect.provide(harness.layer));
      }),
  );

  it.effect(
    "delivers urgent mail through async receive without disrupting chat, and falls back to steering after 1 minute if unhandled",
    () =>
      Effect.gen(function* () {
        const brokerScope = yield* Scope.make();
        const sharedBroker = makeMailboxInboxBroker(brokerScope);
        const harness = makeMailboxTestHarness({
          sharedInboxBroker: sharedBroker,
          onSend: ({ threadId, service }) =>
            Effect.gen(function* () {
              if (!threadId.startsWith("postbox-triage:")) return;
              yield* service().executeMailboxTriageAction({
                callerThreadId: threadId,
                action: "forward",
                compactSummary: "Urgent incident notice forwarded to main agent.",
                steer: true,
              });
            }),
        });

        const mainThread = ThreadId.make("thread:main-async");
        harness.registerThread({ id: mainThread, title: "Main Async Inbox" });

        yield* Effect.gen(function* () {
          const svc = yield* AgentCityService.AgentCityService;
          harness.setCapturedService(svc);

          yield* svc.setupMailbox({ ownerThreadId: mainThread });

          // 1. Active receiver on shared broker catches urgent mail non-disruptively (zero chat steer!).
          const receiveFiber = yield* Effect.forkChild(
            sharedBroker.receive({ threadId: mainThread, waitMs: 30_000 }),
          );
          yield* Effect.yieldNow;

          const firstSend = yield* svc.sendThroughPostbox({
            toThreadId: mainThread,
            externalSource: "pager",
            body: "Incident one: database failover started.",
            attemptedSteer: true,
          });
          expect(firstSend.deliveryMethod).toBe("async_inbox");

          const pulled = yield* Fiber.join(receiveFiber);
          expect(pulled.messages).toHaveLength(1);
          expect(pulled.messages[0]?.deliveredText).toContain("Incident one");
          expect(harness.sent.filter((s) => s.threadId === mainThread)).toHaveLength(0);

          // 2. Active poller lease exists, second urgent message arrives and is NOT pulled -> 1-minute fallback steers into chat!
          const secondSend = yield* svc.sendThroughPostbox({
            toThreadId: mainThread,
            externalSource: "pager",
            body: "Incident two: unhandled urgent alert.",
            attemptedSteer: true,
          });
          expect(secondSend.deliveryMethod).toBe("async_inbox");
          expect(harness.sent.filter((s) => s.threadId === mainThread)).toHaveLength(0);

          // Advance 59s -> still not steered into chat.
          yield* TestClock.adjust(Duration.seconds(59));
          yield* Effect.yieldNow;
          expect(harness.sent.filter((s) => s.threadId === mainThread)).toHaveLength(0);

          // Advance 1 more second (total 1 minute) -> falls back to steering directly into chat!
          yield* TestClock.adjust(Duration.seconds(1));
          yield* Effect.yieldNow;
          const mainSteers = harness.sent.filter((s) => s.threadId === mainThread);
          expect(mainSteers).toHaveLength(1);
          expect(mainSteers[0]?.mode).toBe("steer");
          expect(mainSteers[0]?.text).toContain("Incident two");

          const reloadedSecond = yield* svc.readMailboxMessage(secondSend.message.id);
          expect(reloadedSecond?.deliveryMethod).toBe("steer_fallback");
          expect(reloadedSecond?.deliveredRunId).toBe(mainSteers[0]?.runId);
        }).pipe(
          Effect.provide(harness.layer),
          Effect.ensuring(Scope.close(brokerScope, { _tag: "Success", value: undefined } as never)),
        );
      }),
  );

  it.effect(
    "forks sideChat triage threads from subagent postbox-base threads cleanly, supports instruct/re_audit/self_clarify, and rejects sendThroughPostbox targeting postbox-base or postbox-triage",
    () =>
      Effect.gen(function* () {
        let triageForkShell: MockThreadShell | null = null;
        let pinnedOnFork: string | undefined;
        let runClarify = false;

        const harness = makeMailboxTestHarness({
          onSend: ({ threadId, shell, service, pinStore }) =>
            Effect.gen(function* () {
              if (!threadId.startsWith("postbox-triage:")) return;
              triageForkShell = shell;
              pinnedOnFork = pinStore.getPinnedAccount(threadId);
              if (runClarify) {
                runClarify = false;
                yield* service().executeMailboxTriageAction({
                  callerThreadId: threadId,
                  action: "self_clarify",
                  clarification: "Clarified threshold for release alerts.",
                });
              }
              yield* service().executeMailboxTriageAction({
                callerThreadId: threadId,
                action: "forward",
                compactSummary: "Release check passed and forwarded cleanly.",
                steer: false,
              });
            }),
        });

        const ownerThread = ThreadId.make("thread:owner-subagent-triage");
        const senderThread = ThreadId.make("thread:sender-subagent-triage");
        harness.registerThread({ id: ownerThread, title: "Owner Thread" });
        harness.registerThread({ id: senderThread, title: "Sender Thread" });

        yield* Effect.gen(function* () {
          const svc = yield* AgentCityService.AgentCityService;
          harness.setCapturedService(svc);

          const setup = yield* svc.setupMailbox({ ownerThreadId: ownerThread });
          const baseShell = harness.shells.get(setup.mailbox.baseThreadId);
          expect(baseShell?.lineage.relationshipToParent).toBe("subagent");
          expect(baseShell?.lineage.parentThreadId).toBe(ownerThread);

          // Bind a soft CLIProxy account to postbox-base and verify the triage fork inherits it.
          harness.pinStore.recordBoundAccount(setup.mailbox.baseThreadId, "acct-postbox-1");

          runClarify = true;
          const sendRes = yield* svc.sendThroughPostbox({
            fromThreadId: senderThread,
            toThreadId: ownerThread,
            subject: "Release ready",
            body: "All release verification checks are green.",
          });

          expect(sendRes.delivered).toBe(true);
          expect(sendRes.message.triageAction).toBe("forward");
          expect(sendRes.message.triageForkThreadId).toMatch(/^postbox-triage:/);
          expect(pinnedOnFork).toBe("acct-postbox-1");
          expect(triageForkShell?.lineage).toEqual({
            parentThreadId: setup.mailbox.baseThreadId,
            relationshipToParent: "subagent",
            rootThreadId: ownerThread,
          });

          // `instructMailbox` (`additional_instructions` and `re_audit_mail`) continue working internally.
          const instructRes = yield* svc.instructMailbox({
            ownerThreadId: ownerThread,
            type: "additional_instructions",
            instructions: "Always forward release notes.",
          });
          expect(instructRes.newForkRunId).not.toBeNull();

          const reAuditRes = yield* svc.instructMailbox({
            ownerThreadId: ownerThread,
            type: "re_audit_mail",
          });
          expect(reAuditRes.reAuditedCount).toBe(1);

          // Mistakenly calling sendThroughPostbox with postbox-base:* or postbox-triage:* is rejected cleanly.
          const sentCountBefore = harness.sent.length;
          const messagesBefore = yield* svc.listMailboxMessages({
            postboxId: setup.mailbox.postboxId,
          });

          const toBaseErr = yield* svc
            .sendThroughPostbox({
              fromThreadId: senderThread,
              toThreadId: setup.mailbox.baseThreadId,
              body: "Accidental direct send to postbox base",
            })
            .pipe(Effect.flip);
          expect(toBaseErr.code).toBe("invalid_request");
          expect(toBaseErr.message).toContain(ownerThread);
          expect(toBaseErr.message).toContain("t3_thread_send");
          expect(toBaseErr.message).not.toContain("t3_mailbox_instruct");

          const toTriageErr = yield* svc
            .sendThroughPostbox({
              fromThreadId: senderThread,
              toThreadId: sendRes.message.triageForkThreadId!,
              body: "Accidental direct send to triage fork",
            })
            .pipe(Effect.flip);
          expect(toTriageErr.code).toBe("invalid_request");
          expect(toTriageErr.message).toContain(ownerThread);
          expect(toTriageErr.message).toContain("t3_thread_send");
          expect(toTriageErr.message).not.toContain("t3_mailbox");

          // Neither rejected call polluted postbox-base or inserted new mailbox messages.
          expect(harness.sent).toHaveLength(sentCountBefore);
          const messagesAfter = yield* svc.listMailboxMessages({
            postboxId: setup.mailbox.postboxId,
          });
          expect(messagesAfter).toHaveLength(messagesBefore.length);
        }).pipe(Effect.provide(harness.layer));
      }),
  );

  it.effect(
    "enforces sub-agent postbox lineage, vanilla [postbox] projection, rich delivery metadata, and live processing state",
    () =>
      Effect.gen(function* () {
        let mode: "summary" | "quoted" | "passthrough" | "escalate" = "quoted";
        let observedProcessingState: PostboxThreadState | null = null;
        let activeForkThreadId: ThreadId | null = null;

        const harness = makeMailboxTestHarness({
          onSend: ({ threadId, text, service }) =>
            Effect.gen(function* () {
              if (!threadId.startsWith("postbox-triage:")) return;
              activeForkThreadId = threadId;
              const match = text.match(/messageId:\s*([0-9a-f-]+)/i);
              if (!match?.[1]) return;
              const messageId = MailboxMessageId.make(match[1]);
              const svc = service();

              // Simulate live triage tool call while processing.
              const nowUtc = DateTime.makeUnsafe("2026-12-24T12:00:00.000Z");
              const toolItem: OrchestrationV2TurnItem = {
                id: NodeId.make("item-tool-1"),
                threadId,
                runId: RunId.make("run:triage-live"),
                attemptId: null,
                ordinal: 1,
                type: "dynamic_tool",
                status: "running",
                startedAt: nowUtc,
                completedAt: null,
                updatedAt: nowUtc,
                toolName: "git_diff",
                title: "Inspecting changed files",
                input: null,
                output: null,
              } as unknown as OrchestrationV2TurnItem;
              yield* svc.observeTriageTurnItem(threadId, toolItem);
              observedProcessingState = yield* svc.getPostboxState({
                ownerThreadId: subAgentThread,
              });

              if (mode === "summary") {
                yield* svc.executeMailboxTriageAction({
                  callerThreadId: threadId,
                  messageId,
                  action: "trim",
                  compactSummary: "Release build green.",
                  trimmedSummary: "Build passed all checks and is ready to merge.",
                  reason: "Condensed verbose CI output.",
                  replyToSender: "Thanks, forwarded the summary.",
                });
                return;
              }
              if (mode === "quoted") {
                yield* svc.executeMailboxTriageAction({
                  callerThreadId: threadId,
                  messageId,
                  action: "trim",
                  compactSummary: "Question on retry policy.",
                  trimmedSummary: "Sender asked about retry backoff.",
                  quotedSpans: ["Should retries back off exponentially up to 30s?"],
                  reason: "Kept only the exact question quote.",
                });
                return;
              }
              if (mode === "passthrough") {
                yield* svc.executeMailboxTriageAction({
                  callerThreadId: threadId,
                  messageId,
                  action: "forward",
                  compactSummary: "Full incident handoff.",
                  reason: "Every detail matters verbatim.",
                });
                return;
              }
              yield* svc.executeMailboxTriageAction({
                callerThreadId: threadId,
                messageId,
                action: "escalate",
                compactSummary: "Needs architecture decision.",
                escalationReason: "Schema change requires owner judgment.",
              });
            }),
        });

        const rootThread = ThreadId.make("thread:main-root");
        const subAgentThread = ThreadId.make("thread:child-subagent");
        const senderThread = ThreadId.make("thread:peer-sender");
        harness.registerThread({ id: rootThread, title: "Main Root" });
        harness.registerThread({ id: subAgentThread, title: "Feature Subagent" });
        const subShell = harness.shells.get(subAgentThread)!;
        subShell.lineage = {
          parentThreadId: rootThread,
          relationshipToParent: "subagent",
          rootThreadId: rootThread,
        };
        harness.registerThread({ id: senderThread, title: "QA Agent" });

        yield* Effect.gen(function* () {
          const svc = yield* AgentCityService.AgentCityService;
          harness.setCapturedService(svc);

          // Sub-agent starts its OWN postbox.
          const setup = yield* svc.setupMailbox(
            { ownerThreadId: subAgentThread },
            { environmentId: EnvironmentId.make("env:local") },
          );
          const postboxBaseId = setup.mailbox.baseThreadId;
          const postboxBaseShell = harness.shells.get(postboxBaseId)!;

          // Lineage: postbox base is a direct child sub-agent of Feature Subagent (NOT Main Root).
          expect(postboxBaseShell.title).toBe("[postbox]");
          expect(postboxBaseShell.lineage.parentThreadId).toBe(subAgentThread);
          expect(postboxBaseShell.lineage.relationshipToParent).toBe("subagent");
          expect(postboxBaseShell.lineage.rootThreadId).toBe(rootThread);

          // 1. Quoted delivery + live processing preview observation
          mode = "quoted";
          const quotedRes = yield* svc.sendThroughPostbox(
            {
              fromThreadId: senderThread,
              toThreadId: subAgentThread,
              subject: "Retry policy",
              body: "Long logs...\nShould retries back off exponentially up to 30s?",
            },
            { environmentId: EnvironmentId.make("env:local") },
          );
          const procState = observedProcessingState as PostboxThreadState | null;
          expect(procState?.hasPostbox).toBe(true);
          expect(procState?.processingCount).toBe(1);
          expect(procState?.items[0]?.status).toBe("processing");
          expect(procState?.items[0]?.livePreview?.activeToolLabel).toBe("git_diff");
          expect(procState?.items[0]?.livePreview?.summary).toContain("Calling git_diff");

          // Triage fork is a sub-agent of [postbox] (sub-sub-agent of Feature Subagent).
          const triageForkId = activeForkThreadId!;
          const triageShell = harness.shells.get(triageForkId)!;
          expect(triageShell.lineage.parentThreadId).toBe(postboxBaseId);
          expect(triageShell.lineage.relationshipToParent).toBe("subagent");
          expect(triageShell.lineage.sideChat).toBeUndefined();

          // Vanilla projection rules:
          const postboxBaseToOwner = yield* svc.listPostboxBaseThreadMap();
          const allShells = [...harness.shells.values()] as unknown as ReadonlyArray<
            Parameters<
              typeof PostboxVanillaProjection.projectShellsForVanillaPostbox
            >[0]["shells"][number]
          >;

          // (a) Global shell snapshot hides sub-agent's [postbox] AND all triage forks!
          const globalVanilla = PostboxVanillaProjection.projectShellsForVanillaPostbox({
            shells: allShells,
            baseThreads: postboxBaseToOwner,
          });
          expect(globalVanilla.map((s) => s.id)).not.toContain(postboxBaseId);
          expect(globalVanilla.map((s) => s.id)).not.toContain(triageForkId);

          // (b) Entering Main Root family MUST NOT show Feature Subagent's [postbox] or triage forks!
          const rootFamilyVanilla = PostboxVanillaProjection.projectShellsForVanillaPostbox({
            shells: allShells,
            baseThreads: postboxBaseToOwner,
            requestedFamilyThreadId: rootThread,
          });
          expect(rootFamilyVanilla.map((s) => s.id)).not.toContain(postboxBaseId);
          expect(rootFamilyVanilla.map((s) => s.id)).not.toContain(triageForkId);

          // (c) Entering Feature Subagent family DOES show its [postbox] named strictly "[postbox]",
          //     and STILL hides triage forks until entering [postbox]!
          const subFamilyVanilla = PostboxVanillaProjection.projectShellsForVanillaPostbox({
            shells: allShells,
            baseThreads: postboxBaseToOwner,
            requestedFamilyThreadId: subAgentThread,
          });
          const projectedPostbox = subFamilyVanilla.find((s) => s.id === postboxBaseId);
          expect(projectedPostbox?.title).toBe("[postbox]");
          expect(subFamilyVanilla.map((s) => s.id)).not.toContain(triageForkId);

          // (d) Entering [postbox] family DOES show its triage forks!
          const postboxFamilyVanilla = PostboxVanillaProjection.projectShellsForVanillaPostbox({
            shells: allShells,
            baseThreads: postboxBaseToOwner,
            requestedFamilyThreadId: postboxBaseId,
          });
          expect(postboxFamilyVanilla.map((s) => s.id)).toContain(triageForkId);

          // Vanilla attribution text & structured context.postbox:
          const quotedSent = harness.sent.find(
            (entry) => entry.threadId === subAgentThread && entry.text.includes("QA Agent"),
          );
          expect(quotedSent?.text).toContain(
            `sent by [QA Agent](t3-thread://v2/env:local/${senderThread}), handled by Postbox`,
          );
          expect(quotedSent?.text.toLowerCase()).not.toContain("sent by the postbox agent");
          expect(quotedSent?.context?.postbox).toMatchObject({
            messageId: quotedRes.message.id,
            deliveryMode: "quoted",
            senderThreadId: senderThread,
            senderLabel: "QA Agent",
            triageForkThreadId: triageForkId,
            quotedSpans: ["Should retries back off exponentially up to 30s?"],
          });

          // Vanilla projection strips context.postbox while keeping vanilla text intact.
          const strippedContext = PostboxVanillaProjection.withoutPostboxMessageContext(
            quotedSent?.context,
          );
          expect(strippedContext?.postbox).toBeUndefined();

          // 2. Summary (with replyToSender) & 3. Full pass-through & 4. Escalation
          mode = "summary";
          const summaryRes = yield* svc.sendThroughPostbox(
            { fromThreadId: senderThread, toThreadId: subAgentThread, body: "CI logs..." },
            { environmentId: EnvironmentId.make("env:local") },
          );
          expect(summaryRes.message.deliveryMode).toBe("summary");
          expect(summaryRes.message.replyToSenderText).toBe("Thanks, forwarded the summary.");

          mode = "passthrough";
          const passthroughRes = yield* svc.sendThroughPostbox(
            { fromThreadId: senderThread, toThreadId: subAgentThread, body: "Verbatim handoff." },
            { environmentId: EnvironmentId.make("env:local") },
          );
          expect(passthroughRes.message.deliveryMode).toBe("passthrough");

          mode = "escalate";
          const escalateRes = yield* svc.sendThroughPostbox(
            { fromThreadId: senderThread, toThreadId: subAgentThread, body: "Migrate DB?" },
            { environmentId: EnvironmentId.make("env:local") },
          );
          expect(escalateRes.message.status).toBe("escalated");
          expect(escalateRes.message.deliveryMode).toBe("escalated");
          expect(escalateRes.message.escalatedThreadId).not.toBeNull();
          const directEscalatedShell = harness.shells.get(escalateRes.message.escalatedThreadId!);
          expect(directEscalatedShell?.lineage).toEqual({
            parentThreadId: postboxBaseId,
            relationshipToParent: "subagent",
            rootThreadId: rootThread,
          });

          // Vanilla projection also hides postbox-escalation:* and legacy fork-send:* from global snapshots
          // and live single-shell pushes, exposes postbox-escalation:* only inside [postbox]'s family,
          // and normalizes any legacy fork-send:* lineage to subagent without sideChat inside its parent family.
          const legacyForkSendId = ThreadId.make("fork-send:legacy-vanilla-1");
          const legacyForkSendShell = {
            ...subShell,
            id: legacyForkSendId,
            title: "[Fork] Legacy Job",
            lineage: {
              parentThreadId: subAgentThread,
              relationshipToParent: "fork" as const,
              rootThreadId: rootThread,
              sideChat: true,
            },
          };
          const shellsWithEscalationAndForkSend = [
            ...harness.shells.values(),
            legacyForkSendShell,
          ] as unknown as ReadonlyArray<
            Parameters<
              typeof PostboxVanillaProjection.projectShellsForVanillaPostbox
            >[0]["shells"][number]
          >;
          const escalatedId = escalateRes.message.escalatedThreadId!;

          const globalVanilla2 = PostboxVanillaProjection.projectShellsForVanillaPostbox({
            shells: shellsWithEscalationAndForkSend,
            baseThreads: postboxBaseToOwner,
          });
          expect(globalVanilla2.map((s) => s.id)).not.toContain(escalatedId);
          expect(globalVanilla2.map((s) => s.id)).not.toContain(legacyForkSendId);
          expect(
            PostboxVanillaProjection.projectSingleShellForVanillaPostbox({
              shell: directEscalatedShell as unknown as Parameters<
                typeof PostboxVanillaProjection.projectSingleShellForVanillaPostbox
              >[0]["shell"],
              baseThreads: postboxBaseToOwner,
            }),
          ).toEqual({ visible: false });
          expect(
            PostboxVanillaProjection.projectSingleShellForVanillaPostbox({
              shell: legacyForkSendShell as unknown as Parameters<
                typeof PostboxVanillaProjection.projectSingleShellForVanillaPostbox
              >[0]["shell"],
              baseThreads: postboxBaseToOwner,
            }),
          ).toEqual({ visible: false });

          const ownerFamilyVanilla2 = PostboxVanillaProjection.projectShellsForVanillaPostbox({
            shells: shellsWithEscalationAndForkSend,
            baseThreads: postboxBaseToOwner,
            requestedFamilyThreadId: subAgentThread,
          });
          expect(ownerFamilyVanilla2.map((s) => s.id)).not.toContain(escalatedId);
          const projectedLegacyForkSend = ownerFamilyVanilla2.find(
            (s) => s.id === legacyForkSendId,
          );
          expect(projectedLegacyForkSend?.lineage.relationshipToParent).toBe("subagent");
          expect(projectedLegacyForkSend?.lineage.sideChat).toBeUndefined();

          const postboxFamilyVanilla2 = PostboxVanillaProjection.projectShellsForVanillaPostbox({
            shells: shellsWithEscalationAndForkSend,
            baseThreads: postboxBaseToOwner,
            requestedFamilyThreadId: postboxBaseId,
          });
          expect(postboxFamilyVanilla2.map((s) => s.id)).toContain(escalatedId);
          expect(postboxFamilyVanilla2.map((s) => s.id)).not.toContain(legacyForkSendId);

          // Post-processing state has 0 processing items and all 4 items with actions & metadata.
          const finalState = yield* svc.getPostboxState({ ownerThreadId: subAgentThread });
          expect(finalState.hasPostbox).toBe(true);
          expect(finalState.baseThreadId).toBe(postboxBaseId);
          expect(finalState.processingCount).toBe(0);
          expect(finalState.totalCount).toBe(4);
          expect(
            finalState.items.find((item) => item.id === summaryRes.message.id)?.actions.length,
          ).toBeGreaterThan(0);
          expect(
            finalState.items.find((item) => item.id === escalateRes.message.id)?.escalationThreadId,
          ).toBe(escalateRes.message.escalatedThreadId);
        }).pipe(Effect.provide(harness.layer));
      }),
  );

  it.effect(
    "enqueueMailboxMessage and enqueueMailboxInstruction return immediately, sequence on baseThreadLock, and honor messageId idempotency",
    () =>
      Effect.gen(function* () {
        const instructionGate = yield* Deferred.make<void>();
        const instructionEntered = yield* Deferred.make<void>();
        const triageGate = yield* Deferred.make<void>();
        const triageEntered = yield* Deferred.make<void>();
        const triageCompleted = yield* Deferred.make<void>();
        const order: string[] = [];

        const harness = makeMailboxTestHarness({
          onSend: ({ threadId, text, service }) =>
            Effect.gen(function* () {
              if (
                threadId.startsWith("postbox-base:") &&
                text.includes("[Main Agent Instruction Update]")
              ) {
                order.push("instruction:start");
                yield* Deferred.succeed(instructionEntered, undefined);
                yield* Deferred.await(instructionGate);
                order.push("instruction:end");
                return;
              }
              if (threadId.startsWith("postbox-triage:")) {
                order.push("triage:start");
                yield* Deferred.succeed(triageEntered, undefined);
                yield* Deferred.await(triageGate);
                yield* service().executeMailboxTriageAction({
                  callerThreadId: threadId,
                  action: "withhold",
                  compactSummary: "Routine status update held in mailbox.",
                  reason: "Updated instructions say to hold routine updates.",
                });
                order.push("triage:end");
                yield* Deferred.succeed(triageCompleted, undefined);
              }
            }),
        });

        const ownerThread = ThreadId.make("thread:async-enqueue-owner");
        const senderThread = ThreadId.make("thread:async-enqueue-sender");
        harness.registerThread({ id: ownerThread, title: "Async Owner" });
        harness.registerThread({ id: senderThread, title: "Async Sender" });

        yield* Effect.gen(function* () {
          const svc = yield* AgentCityService.AgentCityService;
          harness.setCapturedService(svc);

          const setup = yield* svc.setupMailbox({ ownerThreadId: ownerThread });
          const initialForkRunId = setup.mailbox.baseForkRunId;

          // 1. Enqueue an instruction update: returns immediately before the base turn finishes.
          const instrEnq = yield* svc.enqueueMailboxInstruction({
            ownerThreadId: ownerThread,
            postboxId: setup.mailbox.postboxId,
            instructions: "Hold routine status updates.",
            requestId: "req-inst-1",
          });
          expect(instrEnq.replayed).toBe(false);
          expect(order).toEqual([]);

          // 2. Immediately enqueue mail (even via postbox-base): returns immediately, inserts DB row,
          //    and queues behind baseThreadLock until the instruction update finishes!
          const msgId = MailboxMessageId.make("mbx-idempotent-1");
          const mailEnq = yield* svc.enqueueMailboxMessage({
            messageId: msgId,
            toThreadId: setup.mailbox.baseThreadId,
            fromThreadId: senderThread,
            body: "Routine status ping from build bot.",
          });
          expect(mailEnq.replayed).toBe(false);
          expect(mailEnq.messageId).toBe(msgId);
          expect(mailEnq.ownerThreadId).toBe(ownerThread);

          // Row is already persisted as processing before triage runs, with no triage verdict yet.
          const pendingRow = yield* svc.readMailboxMessage(msgId);
          expect(pendingRow?.status).toBe("processing");
          expect(pendingRow?.triageAction).toBeNull();

          // Replaying the same messageId is idempotent and creates no duplicate rows or forks.
          const replayEnq = yield* svc.enqueueMailboxMessage({
            messageId: msgId,
            toThreadId: ownerThread,
            fromThreadId: senderThread,
            body: "Routine status ping from build bot.",
          });
          expect(replayEnq.replayed).toBe(true);
          expect(replayEnq.messageId).toBe(msgId);

          // Conflicting body on same messageId fails cleanly.
          const conflictErr = yield* svc
            .enqueueMailboxMessage({
              messageId: msgId,
              toThreadId: ownerThread,
              fromThreadId: senderThread,
              body: "Different payload for same id.",
            })
            .pipe(Effect.flip);
          expect(conflictErr.code).toBe("invalid_request");

          // Instruction starts first; triage MUST wait until instruction finishes and updates baseForkRunId.
          yield* Deferred.await(instructionEntered);
          expect(order).toEqual(["instruction:start"]);

          yield* Deferred.succeed(instructionGate, undefined);
          yield* Deferred.await(triageEntered);
          expect(order).toEqual(["instruction:start", "instruction:end", "triage:start"]);

          const afterInstr = yield* svc.getMailboxStatus({ ownerThreadId: ownerThread });
          expect(afterInstr.mailbox?.baseForkRunId).not.toBe(initialForkRunId);
          expect(afterInstr.mailbox?.additionalInstructions).toContain(
            "Hold routine status updates.",
          );

          // Complete triage and verify DB state.
          yield* Deferred.succeed(triageGate, undefined);
          yield* Deferred.await(triageCompleted);
          const finalRow = yield* svc.readMailboxMessage(msgId);
          expect(finalRow?.triageAction).toBe("withhold");
          expect(finalRow?.status).toBe("held");
          const allMessages = yield* svc.listMailboxMessages({
            postboxId: setup.mailbox.postboxId,
          });
          expect(allMessages).toHaveLength(1);
        }).pipe(Effect.provide(harness.layer));
      }),
  );

  it.effect(
    "t3_mailbox_triage forward/trim with steer: true and onSteerFallback succeed against real ThreadManagementService when the main thread is idle",
    () =>
      Effect.gen(function* () {
        const brokerScope = yield* Scope.make();
        const sharedBroker = makeMailboxInboxBroker(brokerScope);
        const projectId = ProjectId.make("project:postbox-idle-steer");
        const mainThread = ThreadId.make("thread:main-idle-steer");
        const baseThread = ThreadId.make("postbox-base:main-idle-steer");
        const postboxId = PostboxId.make("postbox:main-idle-steer");
        const codexId = ProviderInstanceId.make("codex");
        const driver = ProviderDriverKind.make("codex");
        const modelSelection: ModelSelection = { instanceId: codexId, model: "gpt-5.4" };
        const stubAdapter: ProviderAdapter.ProviderAdapter["Service"] = {
          instanceId: codexId,
          driver,
          getCapabilities: () => Effect.succeed(CodexProviderCapabilities),
          planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" }),
          openSession: () => Effect.die("unused"),
        };

        const dbLayer = SqlitePersistence.layerMemory;
        const settingsLayer = ServerSettings.layerTest();
        const coreLayer = ProviderReplayHarness.layerWithRegistry(
          { name: "agent-city-idle-steer" },
          ProviderAdapterRegistry.layerFromAdapters([stubAdapter]),
          { databaseLayer: dbLayer, runEffectWorker: false },
        );
        const receiptsLayer = CommandReceiptStore.layer.pipe(Layer.provide(dbLayer));
        const realThreadsLayer = Layer.fresh(ThreadManagement.layerWithLegacyImporter).pipe(
          Layer.provide(Layer.mergeAll(coreLayer, receiptsLayer, settingsLayer)),
        );
        const storeLayer = AgentCityStore.layer.pipe(
          Layer.provide(NodeSqliteClient.layer({ filename: ":memory:" })),
        );
        const providerRegistryLayer = ProviderRegistryMock.layer([
          makeProvider({
            instanceId: "codex",
            driver: "codex",
            models: [{ slug: "gpt-5.4", name: "GPT 5.4" }],
          }),
        ]);
        const projectServiceLayer = Layer.succeed(ProjectService.ProjectService, {
          getById: () => Effect.succeedNone,
        } as unknown as ProjectService.ProjectService["Service"]);
        const threadLaunchLayer = Layer.succeed(ThreadLaunch.ThreadLaunchService, {
          launch: () => Effect.die("unused"),
        } as unknown as ThreadLaunch.ThreadLaunchService["Service"]);
        const depsLayer = Layer.mergeAll(
          coreLayer,
          realThreadsLayer,
          storeLayer,
          settingsLayer,
          threadLaunchLayer,
          projectServiceLayer,
          providerRegistryLayer,
          Layer.succeed(CliproxyAccountPinStore, makeCliproxyAccountPinStore()),
          Layer.succeed(MailboxInboxConfigOverride, { sharedBroker }),
          NodeCrypto.layer,
        );
        const compactLayer = ThreadCompactService.layer.pipe(Layer.provideMerge(depsLayer));
        const agentCityLayer = AgentCityService.layer.pipe(Layer.provideMerge(compactLayer));

        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const store = yield* AgentCityStore.AgentCityStore;
          const svc = yield* AgentCityService.AgentCityService;
          const nowIso = IsoDateTime.make("2026-07-24T09:10:00.000Z");

          // Create an IDLE main thread (zero runs).
          yield* orchestrator.dispatch({
            type: "thread.create",
            commandId: CommandId.make("create:main-idle"),
            threadId: mainThread,
            projectId,
            title: "optim",
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            createdBy: "user",
            creationSource: "web",
          });
          yield* store.upsertMailbox({
            postboxId,
            ownerThreadId: mainThread,
            baseThreadId: baseThread,
            cityId: null,
            harness: null,
            modelSelection,
            fallbackChain: [],
            activeFallbackIndex: NonNegativeInt.make(0),
            baseForkRunId: null,
            additionalInstructions: [],
            enabled: true,
            now: nowIso,
          });

          const forwardMsgId = MailboxMessageId.make("mbx-idle-forward");
          yield* store.insertMailboxMessage({
            id: forwardMsgId,
            postboxId,
            cityId: null,
            fromThreadId: null,
            externalSource: "monitor",
            toThreadId: mainThread,
            subject: "Alert",
            rawBody: "GPU node lost heartbeat.",
            attemptedSteer: true,
            createdAt: nowIso,
          });

          // 1. forward with steer: true on an idle main thread starts a new run instead of failing!
          const forwardRes = yield* svc.executeMailboxTriageAction({
            callerThreadId: baseThread,
            messageId: forwardMsgId,
            action: "forward",
            compactSummary: "Compute node lost heartbeat and needs immediate check.",
            steer: true,
          });
          expect(forwardRes.delivered).toBe(true);
          expect(forwardRes.deliveryMethod).toBe("direct_steer");
          expect(forwardRes.steered).toBe(true);
          expect(forwardRes.deliveredRunId).not.toBeNull();

          const afterForward = yield* orchestrator.getThreadProjection(mainThread);
          const startedRun = afterForward.runs.find((r) => r.id === forwardRes.deliveredRunId);
          expect(startedRun?.status).toBe("starting");

          // 2. trim with steer: true on an idle thread also starts a fresh turn cleanly.
          const trimThread = ThreadId.make("thread:main-idle-trim");
          const trimBaseThread = ThreadId.make("postbox-base:main-idle-trim");
          const trimPostboxId = PostboxId.make("postbox:main-idle-trim");
          yield* orchestrator.dispatch({
            type: "thread.create",
            commandId: CommandId.make("create:main-idle-trim"),
            threadId: trimThread,
            projectId,
            title: "optim-trim",
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            createdBy: "user",
            creationSource: "web",
          });
          yield* store.upsertMailbox({
            postboxId: trimPostboxId,
            ownerThreadId: trimThread,
            baseThreadId: trimBaseThread,
            cityId: null,
            harness: null,
            modelSelection,
            fallbackChain: [],
            activeFallbackIndex: NonNegativeInt.make(0),
            baseForkRunId: null,
            additionalInstructions: [],
            enabled: true,
            now: nowIso,
          });
          const trimMsgId = MailboxMessageId.make("mbx-idle-trim");
          yield* store.insertMailboxMessage({
            id: trimMsgId,
            postboxId: trimPostboxId,
            cityId: null,
            fromThreadId: null,
            externalSource: "monitor",
            toThreadId: trimThread,
            subject: "Digest",
            rawBody: "Verbose log payload with critical disk failure at the end.",
            attemptedSteer: true,
            createdAt: nowIso,
          });
          const trimRes = yield* svc.executeMailboxTriageAction({
            callerThreadId: trimBaseThread,
            messageId: trimMsgId,
            action: "trim",
            compactSummary: "Disk failure reported and requires immediate check.",
            trimmedSummary: "Critical disk failure reported on storage node.",
            steer: true,
          });
          expect(trimRes.delivered).toBe(true);
          expect(trimRes.deliveryMethod).toBe("direct_steer");
          expect(trimRes.steered).toBe(true);
          expect(trimRes.deliveredRunId).not.toBeNull();
          const afterTrim = yield* orchestrator.getThreadProjection(trimThread);
          expect(afterTrim.runs.find((r) => r.id === trimRes.deliveredRunId)?.status).toBe(
            "starting",
          );

          // 3. onSteerFallback after 60s unacked async inbox delivery starts an idle main thread cleanly!
          const fallbackThread = ThreadId.make("thread:main-idle-fallback");
          const fallbackBaseThread = ThreadId.make("postbox-base:main-idle-fallback");
          const fallbackPostboxId = PostboxId.make("postbox:main-idle-fallback");
          yield* orchestrator.dispatch({
            type: "thread.create",
            commandId: CommandId.make("create:main-idle-fallback"),
            threadId: fallbackThread,
            projectId,
            title: "optim-fallback",
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            createdBy: "user",
            creationSource: "web",
          });
          yield* store.upsertMailbox({
            postboxId: fallbackPostboxId,
            ownerThreadId: fallbackThread,
            baseThreadId: fallbackBaseThread,
            cityId: null,
            harness: null,
            modelSelection,
            fallbackChain: [],
            activeFallbackIndex: NonNegativeInt.make(0),
            baseForkRunId: null,
            additionalInstructions: [],
            enabled: true,
            now: nowIso,
          });

          // Establish a poller lease without pulling the second message so it triggers onSteerFallback at 60s.
          const primeFiber = yield* Effect.forkChild(
            sharedBroker.receive({ threadId: fallbackThread, waitMs: 30_000 }),
          );
          yield* Effect.yieldNow;
          const primeMsgId = MailboxMessageId.make("mbx-idle-prime");
          yield* store.insertMailboxMessage({
            id: primeMsgId,
            postboxId: fallbackPostboxId,
            cityId: null,
            fromThreadId: null,
            externalSource: "pager",
            toThreadId: fallbackThread,
            subject: null,
            rawBody: "Prime listener",
            attemptedSteer: true,
            createdAt: nowIso,
          });
          yield* svc.executeMailboxTriageAction({
            callerThreadId: fallbackBaseThread,
            messageId: primeMsgId,
            action: "forward",
            compactSummary: "Prime inbox listener lease.",
            steer: true,
          });
          yield* Fiber.join(primeFiber);

          const fallbackMsgId = MailboxMessageId.make("mbx-idle-fallback");
          yield* store.insertMailboxMessage({
            id: fallbackMsgId,
            postboxId: fallbackPostboxId,
            cityId: null,
            fromThreadId: null,
            externalSource: "pager",
            toThreadId: fallbackThread,
            subject: null,
            rawBody: "Unhandled urgent alert while main thread is idle.",
            attemptedSteer: true,
            createdAt: nowIso,
          });
          const fallbackQueued = yield* svc.executeMailboxTriageAction({
            callerThreadId: fallbackBaseThread,
            messageId: fallbackMsgId,
            action: "forward",
            compactSummary: "Urgent alert awaiting fallback delivery.",
            steer: true,
          });
          expect(fallbackQueued.deliveryMethod).toBe("async_inbox");
          expect((yield* orchestrator.getThreadProjection(fallbackThread)).runs).toHaveLength(0);

          yield* TestClock.adjust(Duration.seconds(60));
          yield* Effect.yieldNow;

          const afterFallback = yield* orchestrator.getThreadProjection(fallbackThread);
          expect(afterFallback.runs).toHaveLength(1);
          expect(afterFallback.runs[0]?.status).toBe("starting");
          const reloadedFallback = yield* svc.readMailboxMessage(fallbackMsgId);
          expect(reloadedFallback?.deliveryMethod).toBe("steer_fallback");
          expect(reloadedFallback?.steered).toBe(true);
          expect(reloadedFallback?.deliveredRunId).toBe(afterFallback.runs[0]?.id);
        }).pipe(
          Effect.provide(agentCityLayer),
          Effect.ensuring(Scope.close(brokerScope, { _tag: "Success", value: undefined } as never)),
        );
      }),
  );
});
