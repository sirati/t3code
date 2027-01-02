import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  MessageId,
  ProjectId,
  ProviderTurnId,
  ScheduledTaskId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProvider } from "@t3tools/contracts/server";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";

import * as McpToolkitSupport from "../../../../testkit/McpToolkitSupport.ts";
import { CodexProviderCapabilities } from "../../../orchestration-v2/Adapters/CodexAdapterSupport.ts";
import * as EffectWorker from "../../../orchestration-v2/EffectWorker.ts";
import * as Orchestrator from "../../../orchestration-v2/Orchestrator.ts";
import * as ProviderAdapterRegistry from "../../../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ThreadManagement from "../../../orchestration-v2/ThreadManagementService.ts";
import * as ManagedProjectFolders from "../../../project/ManagedProjectFolders.ts";
import * as Project from "../../../project/ProjectService.ts";
import * as DocumentText from "../../../provider/DocumentText.ts";
import * as ProviderRegistryMock from "../../../provider/testUtils/providerRegistryMock.ts";
import * as ScheduledTaskService from "../../../scheduledTasks/ScheduledTaskService.ts";
import * as GitVcsDriver from "../../../vcs/GitVcsDriver.ts";
import * as VcsStatusBroadcaster from "../../../vcs/VcsStatusBroadcaster.ts";
import * as BackgroundPolicy from "../../../background/BackgroundPolicy.ts";
import * as HostPowerMonitor from "../../../background/HostPowerMonitor.ts";
import * as GitWorkflowService from "../../../git/GitWorkflowService.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import * as OrchestratorMcpService from "../../OrchestratorMcpService.ts";
import * as WorktreeMcpService from "../../WorktreeMcpService.ts";
import * as ProjectHandlers from "./handlers.ts";
import { ProjectToolkit } from "./tools.ts";

const environmentId = EnvironmentId.make("environment:set-project-test");
const codexInstanceId = ProviderInstanceId.make("codex");
const codexDriver = ProviderDriverKind.make("codex");
const modelSelection = { instanceId: codexInstanceId, model: "gpt-5.4" };

const providers: ReadonlyArray<ServerProvider> = [
  {
    instanceId: codexInstanceId,
    driver: codexDriver,
    enabled: true,
    installed: true,
    status: "ready",
    version: "1.0.0",
    auth: { status: "authenticated" },
    checkedAt: "2026-01-01T00:00:00Z",
    models: [
      {
        slug: "gpt-5.4",
        name: "GPT-5.4",
        isCustom: false,
        capabilities: null,
      },
    ],
    slashCommands: [],
    skills: [],
    supportedRuntimeModes: ["approval-required", "auto-accept-edits", "auto", "full-access"],
  },
];

const initGitRepo = Effect.fn("test.initGitRepo")(function* (cwd: string) {
  const git = yield* GitVcsDriver.GitVcsDriver;
  for (const args of [
    ["init", "-b", "main"],
    [
      "-c",
      "user.email=t@t",
      "-c",
      "user.name=t",
      "commit",
      "--allow-empty",
      "-m",
      "Initial commit",
    ],
  ]) {
    yield* git.execute({ operation: "test.initGitRepo", cwd, args });
  }
});

const makeHarness = Effect.fn("test.makeSetProjectHarness")(function* (options?: {
  readonly runEffectWorker?: boolean;
  readonly singleThreadSession?: boolean;
}) {
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const baseDir = yield* fileSystem.realPath(
    yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-set-project-base-" }),
  );
  const repoA = path.join(baseDir, "repo-a");
  const repoB = path.join(baseDir, "repo-b");
  yield* fileSystem.makeDirectory(repoA, { recursive: true });
  yield* fileSystem.makeDirectory(repoB, { recursive: true });

  const turns: Array<McpToolkitSupport.ScriptedStartedTurn> = [];
  const startedTurns = yield* Queue.unbounded<McpToolkitSupport.ScriptedStartedTurn>();
  type LifecycleEvent =
    | {
        readonly type: "open";
        readonly cwd: string | null;
        readonly initialNativeThreadId: string | undefined;
      }
    | { readonly type: "close"; readonly cwd: string | null }
    | {
        readonly type: "migrate";
        readonly nativeThreadId: string;
        readonly fromCwd: string;
        readonly toCwd: string;
      };
  const lifecycle: Array<LifecycleEvent> = [];
  const migratedEvents = yield* Queue.unbounded<{
    readonly nativeThreadId: string;
    readonly fromCwd: string;
    readonly toCwd: string;
  }>();
  const capabilities =
    options?.singleThreadSession === true
      ? {
          ...CodexProviderCapabilities,
          sessions: {
            ...CodexProviderCapabilities.sessions,
            supportsMultipleProviderThreadsPerSession: false,
          },
        }
      : CodexProviderCapabilities;
  const baseAdapter = McpToolkitSupport.makeScriptedProviderAdapter({
    instanceId: codexInstanceId,
    driver: codexDriver,
    model: modelSelection.model,
    cwd: baseDir,
    capabilities,
    turns,
  });
  const adapter = {
    ...baseAdapter,
    migrateSessionWorkspace: (input: {
      readonly nativeThreadId: string;
      readonly fromCwd: string;
      readonly toCwd: string;
    }) =>
      Effect.sync(() => {
        lifecycle.push({ type: "migrate", ...input });
      }).pipe(Effect.andThen(Queue.offer(migratedEvents, input)), Effect.asVoid),
    openSession: (input: Parameters<typeof baseAdapter.openSession>[0]) =>
      baseAdapter.openSession(input).pipe(
        Effect.tap(() => {
          const sessionCwd = input.runtimePolicy.cwd ?? baseDir;
          lifecycle.push({
            type: "open",
            cwd: sessionCwd,
            initialNativeThreadId: input.initialNativeThreadId,
          });
          return Effect.addFinalizer(() =>
            Effect.sync(() => {
              lifecycle.push({ type: "close", cwd: sessionCwd });
            }),
          );
        }),
        Effect.map((session) => ({
          ...session,
          providerSession: {
            ...session.providerSession,
            cwd: input.runtimePolicy.cwd ?? session.providerSession.cwd,
          },
          startTurn: (turn: Parameters<typeof session.startTurn>[0]) =>
            session.startTurn(turn).pipe(
              Effect.tap(() => {
                const latest = turns.at(-1);
                return latest === undefined ? Effect.void : Queue.offer(startedTurns, latest);
              }),
            ),
        })),
      ),
  };

  const layerBase = McpToolkitSupport.makeMcpTestBaseLayer({
    baseDir,
    prefix: "t3-set-project-",
    name: "mcp-thread-set-project",
    adapterRegistry: ProviderAdapterRegistry.layerFromAdapters([adapter]),
    providerRegistry: ProviderRegistryMock.layer(providers),
    ...(options?.runEffectWorker === undefined ? {} : { runEffectWorker: options.runEffectWorker }),
    environmentDescriptor: {
      environmentId,
      label: "Test",
      platform: { os: "linux", arch: "x64" },
      serverVersion: "0.0.0",
      capabilities: { repositoryIdentity: false },
    },
  });

  const layerVcsBroadcaster = VcsStatusBroadcaster.layer.pipe(
    Layer.provide(VcsStatusBroadcaster.layerAutoPullPolicy),
    Layer.provide(
      BackgroundPolicy.layer.pipe(
        Layer.provide(Layer.effect(HostPowerMonitor.HostPowerMonitor, HostPowerMonitor.make())),
      ),
    ),
    Layer.provide(layerBase),
  );

  const layerGitWorkflow = Layer.effect(
    GitWorkflowService.GitWorkflowService,
    Effect.map(GitWorkflowService.GitWorkflowService, (real) =>
      GitWorkflowService.GitWorkflowService.of({
        ...real,
        localStatus: (input) =>
          real.currentBranch(input.cwd).pipe(
            Effect.map((branch) => ({
              isRepo: true,
              hasPrimaryRemote: false,
              isDefaultRef: branch === "main",
              refName: branch,
              hasWorkingTreeChanges: false,
              workingTree: { files: [], insertions: 0, deletions: 0 },
            })),
          ),
      }),
    ),
  ).pipe(Layer.provide(layerBase));

  const layerExtra = Layer.mergeAll(
    layerBase,
    layerGitWorkflow,
    layerVcsBroadcaster,
    DocumentText.layer.pipe(Layer.provideMerge(NodeServices.layer)),
  );
  const layerMcpServices = Layer.mergeAll(
    OrchestratorMcpService.layer,
    WorktreeMcpService.layer,
    McpToolAccess.HandlersLayer.layer(ProjectHandlers.layer),
  ).pipe(Layer.provideMerge(layerExtra));

  const built = yield* Layer.build(layerMcpServices);
  const projects = yield* Project.ProjectService.pipe(Effect.provideContext(built));
  const managedFolders = yield* ManagedProjectFolders.ManagedProjectFolders.pipe(
    Effect.provideContext(built),
  );
  const threads = yield* ThreadManagement.ThreadManagementService.pipe(
    Effect.provideContext(built),
  );
  const orchestrator = yield* Orchestrator.OrchestratorV2.pipe(Effect.provideContext(built));
  const effectWorker = yield* EffectWorker.OrchestrationEffectWorkerV2.pipe(
    Effect.provideContext(built),
  );
  const scheduledTasks = yield* ScheduledTaskService.ScheduledTaskService.pipe(
    Effect.provideContext(built),
  );
  const orchestratorMcp = yield* OrchestratorMcpService.OrchestratorMcpService.pipe(
    Effect.provideContext(built),
  );
  const worktreeMcp = yield* WorktreeMcpService.WorktreeMcpService.pipe(
    Effect.provideContext(built),
  );
  const toolkit = yield* ProjectToolkit.pipe(Effect.provideContext(built));

  yield* initGitRepo(repoA).pipe(Effect.provideContext(built));
  yield* initGitRepo(repoB).pipe(Effect.provideContext(built));

  const projectA = yield* projects.create({
    commandId: CommandId.make("seed:project-a"),
    projectId: ProjectId.make("project:a"),
    title: "Project A",
    workspaceRoot: repoA,
  });
  const projectB = yield* projects.create({
    commandId: CommandId.make("seed:project-b"),
    projectId: ProjectId.make("project:b"),
    title: "Project B",
    workspaceRoot: repoB,
  });

  const makeScope = (
    threadId: ThreadId | undefined,
    options?: {
      readonly subagent?: boolean;
      readonly capabilities?: ReadonlyArray<McpInvocationContext.McpCapability>;
      readonly providerSessionId?: string;
    },
  ): McpInvocationContext.McpInvocationScope => ({
    environmentId,
    requestNamespace: threadId === undefined ? "client:outside" : `session:${threadId}`,
    thread:
      threadId === undefined
        ? undefined
        : {
            threadId,
            providerSessionId: options?.providerSessionId ?? `provider-session:${threadId}`,
            providerInstanceId: codexInstanceId,
            ...(options?.subagent ? { subagent: true } : {}),
          },
    client:
      threadId === undefined
        ? { sessionId: "outside-1", label: "External CLI", access: "full-access" }
        : undefined,
    issuedAt: 1,
    capabilities: new Set(options?.capabilities ?? ["orchestration", "worktree"]),
  });

  const callAs = <Name extends keyof typeof ProjectToolkit.tools>(
    scope: McpInvocationContext.McpInvocationScope,
    name: Name,
    params: Parameters<typeof toolkit.handle<Name>>[1],
  ) =>
    toolkit.handle(name, params).pipe(
      Stream.unwrap,
      Stream.runCollect,
      Effect.map((collected) => collected.at(-1)?.result),
      Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
      Effect.provideContext(built),
    );

  const createActiveThread = Effect.fn("test.createActiveThread")(function* (input: {
    readonly threadId: ThreadId;
    readonly projectId: ProjectId;
    readonly title: string;
    readonly worktreePath?: string | null;
    readonly branch?: string | null;
  }) {
    yield* orchestrator.dispatch({
      type: "thread.create",
      commandId: CommandId.make(`create:${input.threadId}`),
      threadId: input.threadId,
      projectId: input.projectId,
      title: input.title,
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: input.branch ?? null,
      worktreePath: input.worktreePath ?? null,
      createdBy: "user",
      creationSource: "web",
    });
    yield* orchestrator.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make(`start:${input.threadId}`),
      threadId: input.threadId,
      messageId: MessageId.make(`msg:start:${input.threadId}`),
      text: "Start work.",
      attachments: [],
      dispatchMode: { type: "start_immediately" },
      createdBy: "user",
      creationSource: "web",
    });
    const projection = yield* orchestrator.getThreadProjection(input.threadId);
    const activeRun = projection.runs[0]!;
    return { activeRunId: activeRun.id, projection };
  });

  return {
    baseDir,
    repoA,
    repoB,
    projectA,
    projectB,
    projects,
    managedFolders,
    threads,
    orchestrator,
    effectWorker,
    scheduledTasks,
    orchestratorMcp,
    worktreeMcp,
    makeScope,
    callAs,
    createActiveThread,
    turns,
    startedTurns,
    lifecycle,
    migratedEvents,
    built,
  };
});

it.effect(
  "moves own thread from No project (scratch) into a new or existing project without approval and immediately updates delegate_task and t3_worktree_handoff",
  () =>
    Effect.gen(function* () {
      const h = yield* makeHarness();
      const { projectId: scratchProjectId } = yield* h.managedFolders.ensureScratchProject;
      const threadId = ThreadId.make("thread:from-scratch");
      const scratchFolder = yield* h.managedFolders.folderForThread({
        projectId: scratchProjectId,
        threadId,
        text: "Build a brand new app",
      });
      expect(scratchFolder._tag).toBe("Some");
      const scratchPath = scratchFolder._tag === "Some" ? scratchFolder.value : null;

      const { activeRunId } = yield* h.createActiveThread({
        threadId,
        projectId: scratchProjectId,
        title: "Scratch thread",
        worktreePath: scratchPath,
      });

      const { task } = yield* h.scheduledTasks.upsert({
        id: ScheduledTaskId.make("task:scratch-follow"),
        projectId: scratchProjectId,
        threadId,
        title: "Follow up",
        prompt: "Check progress",
        enabled: true,
        schedule: { type: "interval", everyMs: 60_000 },
        workspaceStrategy: { type: "root" },
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
      });

      const scope = h.makeScope(threadId);
      const moved = yield* h.callAs(scope, "t3_thread_set_project", {
        projectId: h.projectA.id,
      });
      expect(moved).toMatchObject({
        status: "changed",
        threadId,
        previousProjectId: scratchProjectId,
        projectId: h.projectA.id,
        projectTitle: "Project A",
        cwd: h.repoA,
        worktreePath: null,
        changed: true,
      });

      const updatedShell = yield* h.threads.getThreadShell(threadId);
      expect(updatedShell?.projectId).toBe(h.projectA.id);
      expect(updatedShell?.worktreePath).toBeNull();
      expect(updatedShell?.branch).toBeNull();
      expect(updatedShell?.pendingRuntimeRequest).toBeNull();

      const updatedTask = (yield* h.scheduledTasks.list()).tasks.find(
        (candidate) => candidate.id === task.id,
      );
      expect(updatedTask?.projectId).toBe(h.projectA.id);

      // Subsequent worktree status immediately sees the new project's workspace root and no scratch folder.
      const worktreeStatus = yield* h.worktreeMcp.status(scope);
      expect(worktreeStatus).toMatchObject({
        attached: false,
        worktreePath: null,
        projectWorkspaceRoot: h.repoA,
      });

      // Subsequent delegate_task with isolation: "worktree" immediately targets the new project's git repo.
      const delegated = yield* h.orchestratorMcp.delegateTask(scope, {
        task: "Implement feature in new project",
        isolation: "worktree",
        mode: "async",
      });
      expect(delegated.childThreadId).not.toBeNull();
      const childShell = yield* h.threads.getThreadShell(delegated.childThreadId!);
      expect(childShell?.projectId).toBe(h.projectA.id);

      // Subsequent t3_worktree_handoff immediately succeeds in the new project's git repo.
      const handedOff = yield* h.worktreeMcp.handoff(
        scope,
        { branch: "feat/after-scratch-move", startFromOrigin: false },
        activeRunId,
      );
      expect(handedOff.branch).toBe("feat/after-scratch-move");
      expect(handedOff.worktreePath).toBeTruthy();
      const postHandoffShell = yield* h.threads.getThreadShell(threadId);
      expect(postHandoffShell?.projectId).toBe(h.projectA.id);
      expect(postHandoffShell?.worktreePath).toBe(handedOff.worktreePath);
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

it.live(
  "creates an async approval when already in a real project, applies the move and wakes the agent on Allow",
  () =>
    Effect.gen(function* () {
      const h = yield* makeHarness({ runEffectWorker: true });
      const threadId = ThreadId.make("thread:approve-move");
      yield* h.createActiveThread({
        threadId,
        projectId: h.projectA.id,
        title: "Work in Project A",
      });
      const firstTurn = yield* Queue.take(h.startedTurns);
      const { task } = yield* h.scheduledTasks.upsert({
        id: ScheduledTaskId.make("task:approve-move"),
        projectId: h.projectA.id,
        threadId,
        title: "Follow up",
        prompt: "Check status",
        enabled: true,
        schedule: { type: "interval", everyMs: 60_000 },
        workspaceStrategy: { type: "root" },
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
      });

      const scope = h.makeScope(
        threadId,
        firstTurn.turn.providerThread.providerSessionId === null
          ? undefined
          : { providerSessionId: firstTurn.turn.providerThread.providerSessionId },
      );
      const pending = yield* h.callAs(scope, "t3_thread_set_project", {
        projectId: h.projectB.id,
        reason: "Move to backend repo",
        clientRequestId: "move-to-b",
      });
      expect(pending).toMatchObject({
        status: "awaiting_user_approval",
        threadId,
        previousProjectId: h.projectA.id,
        previousProjectTitle: "Project A",
        projectId: h.projectB.id,
        projectTitle: "Project B",
      });
      if (pending === undefined || !("requestId" in pending)) {
        throw new Error("Expected awaiting_user_approval result with requestId");
      }

      // Thread has not moved yet, and pendingRuntimeRequest + approval_request item are projected for UI.
      const shellBefore = yield* h.threads.getThreadShell(threadId);
      expect(shellBefore?.projectId).toBe(h.projectA.id);
      expect(shellBefore?.pendingRuntimeRequest).toMatchObject({
        id: pending.requestId,
        kind: "mcp-elicitation",
      });

      const projectionBefore = yield* h.threads.getThreadProjection(threadId);
      const approvalItem = projectionBefore.turnItems.find(
        (item) => item.type === "approval_request" && item.requestId === pending.requestId,
      );
      expect(approvalItem).toMatchObject({
        type: "approval_request",
        status: "waiting",
        prompt: 'Move this thread from "Project A" to "Project B"?',
        reason: "Move to backend repo",
        options: [
          { decision: "decline", label: "Disallow" },
          { decision: "accept", label: "Allow" },
        ],
      });

      // Retrying with the same clientRequestId returns the same pending approval idempotently.
      const retried = yield* h.callAs(scope, "t3_thread_set_project", {
        projectId: h.projectB.id,
        clientRequestId: "move-to-b",
      });
      expect(retried).toMatchObject({
        status: "awaiting_user_approval",
        requestId: pending.requestId,
      });

      // User clicks Allow while turn 1 is still active (dispatches runtime-request.respond with decision: "accept").
      yield* h.threads.dispatch({
        type: "runtime-request.respond",
        commandId: CommandId.make("user:allow-project-move"),
        threadId,
        requestId: pending.requestId,
        decision: "accept",
        createdBy: "user",
        creationSource: "web",
      });

      const shellAfter = yield* h.threads.getThreadShell(threadId);
      expect(shellAfter?.projectId).toBe(h.projectB.id);
      expect(shellAfter?.worktreePath).toBeNull();
      expect(shellAfter?.pendingRuntimeRequest).toBeNull();

      const updatedTask = (yield* h.scheduledTasks.list()).tasks.find(
        (candidate) => candidate.id === task.id,
      );
      expect(updatedTask?.projectId).toBe(h.projectB.id);

      // Subsequent operations immediately see Project B, while the wake turn waits for turn 1 to finish.
      const statusAfter = yield* h.worktreeMcp.status(scope);
      expect(statusAfter.projectWorkspaceRoot).toBe(h.repoB);
      const projectionWhileActive = yield* h.threads.getThreadProjection(threadId);
      expect(
        projectionWhileActive.messages.find((message) =>
          message.text.includes(
            'The user allowed moving this thread from "Project A" to "Project B"',
          ),
        ),
      ).toBeUndefined();

      yield* completeScriptedTurn(firstTurn);
      const wakeTurn = yield* Queue.take(h.startedTurns);
      expect(wakeTurn.turn.appThread.projectId).toBe(h.projectB.id);
      expect(wakeTurn.turn.message.text).toContain(
        'The user allowed moving this thread from "Project A" to "Project B"',
      );

      const projectionAfter = yield* h.threads.getThreadProjection(threadId);
      const wakeMessage = projectionAfter.messages.find((message) =>
        message.text.includes(
          'The user allowed moving this thread from "Project A" to "Project B"',
        ),
      );
      expect(wakeMessage).toBeDefined();
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

it.effect(
  "keeps the original project and wakes the agent with denial when the user clicks Disallow",
  () =>
    Effect.gen(function* () {
      const h = yield* makeHarness();
      const threadId = ThreadId.make("thread:deny-move");
      yield* h.createActiveThread({
        threadId,
        projectId: h.projectA.id,
        title: "Stay in Project A",
      });

      const scope = h.makeScope(threadId);
      const pending = yield* h.callAs(scope, "t3_thread_set_project", {
        projectId: h.projectB.id,
        clientRequestId: "deny-move-1",
      });
      expect(pending).toMatchObject({ status: "awaiting_user_approval" });
      if (pending === undefined || !("requestId" in pending)) {
        throw new Error("Expected awaiting_user_approval result with requestId");
      }

      yield* h.threads.dispatch({
        type: "runtime-request.respond",
        commandId: CommandId.make("user:disallow-project-move"),
        threadId,
        requestId: pending.requestId,
        decision: "decline",
        createdBy: "user",
        creationSource: "web",
      });

      const shellAfter = yield* h.threads.getThreadShell(threadId);
      expect(shellAfter?.projectId).toBe(h.projectA.id);
      expect(shellAfter?.pendingRuntimeRequest).toBeNull();

      const projectionAfter = yield* h.threads.getThreadProjection(threadId);
      const denialMessage = projectionAfter.messages.find((message) =>
        message.text.includes(
          'The user disallowed moving this thread from "Project A" to "Project B"',
        ),
      );
      expect(denialMessage).toBeDefined();

      // Retrying with the same clientRequestId reflects the declined outcome.
      const retried = yield* h.callAs(scope, "t3_thread_set_project", {
        projectId: h.projectB.id,
        clientRequestId: "deny-move-1",
      });
      expect(retried).toMatchObject({ status: "declined", requestId: pending.requestId });

      // A second distinct response command is rejected because the request is already resolved.
      const doubleRespond = yield* h.threads
        .dispatch({
          type: "runtime-request.respond",
          commandId: CommandId.make("user:disallow-project-move-again"),
          threadId,
          requestId: pending.requestId,
          decision: "accept",
          createdBy: "user",
          creationSource: "web",
        })
        .pipe(Effect.flip);
      expect(doubleRespond._tag).toBe("OrchestratorDispatchError");
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

it.effect(
  "refuses moving another thread, outside clients, subagents, side chats, scratch targets, and nonexistent or deleted projects",
  () =>
    Effect.gen(function* () {
      const h = yield* makeHarness();
      const { projectId: scratchProjectId } = yield* h.managedFolders.ensureScratchProject;
      const ownThreadId = ThreadId.make("thread:own");
      const otherThreadId = ThreadId.make("thread:other");
      yield* h.createActiveThread({
        threadId: ownThreadId,
        projectId: scratchProjectId,
        title: "Own thread",
      });
      yield* h.createActiveThread({
        threadId: otherThreadId,
        projectId: scratchProjectId,
        title: "Other thread",
      });

      const ownScope = h.makeScope(ownThreadId);

      // Refuses moving another thread.
      const otherThreadRefused = yield* h.callAs(ownScope, "t3_thread_set_project", {
        threadId: otherThreadId,
        projectId: h.projectA.id,
      });
      expect(otherThreadRefused).toMatchObject({
        code: "invalid_request",
        message: expect.stringMatching(/own project|another thread/i),
      });

      // Refuses outside-thread MCP client.
      const outsideRefused = yield* h.callAs(h.makeScope(undefined), "t3_thread_set_project", {
        projectId: h.projectA.id,
      });
      expect(outsideRefused).toMatchObject({ code: "thread_credential_required" });

      // Refuses subagent caller.
      const subagentRefused = yield* h.callAs(
        h.makeScope(ownThreadId, { subagent: true }),
        "t3_thread_set_project",
        { projectId: h.projectA.id },
      );
      expect(subagentRefused).toMatchObject({
        code: "invalid_request",
        message: expect.stringMatching(/subagent/i),
      });

      // Refuses moving into the built-in scratch project.
      const intoScratchRefused = yield* h.callAs(ownScope, "t3_thread_set_project", {
        projectId: scratchProjectId,
      });
      expect(intoScratchRefused).toMatchObject({
        code: "invalid_request",
        message: expect.stringMatching(/scratch|no project/i),
      });

      // Refuses nonexistent target project.
      const missingRefused = yield* h.callAs(ownScope, "t3_thread_set_project", {
        projectId: ProjectId.make("project:does-not-exist"),
      });
      expect(missingRefused).toMatchObject({ code: "invalid_request" });

      // Refuses deleted target project.
      const tempDir = yield* FileSystem.FileSystem.pipe(
        Effect.flatMap((fs) => fs.makeTempDirectoryScoped({ prefix: "t3-deleted-proj-" })),
      );
      const doomed = yield* h.projects.create({
        commandId: CommandId.make("seed:doomed"),
        projectId: ProjectId.make("project:doomed"),
        title: "Doomed",
        workspaceRoot: tempDir,
      });
      yield* h.projects.delete({
        commandId: CommandId.make("delete:doomed"),
        projectId: doomed.id,
        force: true,
      });
      const deletedRefused = yield* h.callAs(ownScope, "t3_thread_set_project", {
        projectId: doomed.id,
      });
      expect(deletedRefused).toMatchObject({ code: "invalid_request" });

      // Side chat cannot change projects.
      const sideChatId = ThreadId.make("thread:side-chat");
      yield* h.orchestrator.dispatch({
        type: "thread.fork",
        commandId: CommandId.make("fork:side-chat"),
        sourceThreadId: ownThreadId,
        targetThreadId: sideChatId,
        sourcePoint: { type: "latest_stable" },
        sideChat: true,
        createdBy: "user",
        creationSource: "web",
      });
      yield* h.orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("start:side-chat"),
        threadId: sideChatId,
        messageId: MessageId.make("msg:side-chat"),
        text: "Side chat turn",
        attachments: [],
        dispatchMode: { type: "start_immediately" },
        createdBy: "user",
        creationSource: "web",
      });
      const sideChatRefused = yield* h.callAs(h.makeScope(sideChatId), "t3_thread_set_project", {
        projectId: h.projectA.id,
      });
      expect(sideChatRefused).toMatchObject({
        code: "invalid_request",
        message: expect.stringMatching(/side chat/i),
      });

      // Moving own thread to Project A (explicitly passing own threadId) succeeds, and repeating is a no-op without approval.
      const moved = yield* h.callAs(ownScope, "t3_thread_set_project", {
        threadId: ownThreadId,
        projectId: h.projectA.id,
      });
      expect(moved).toMatchObject({ status: "changed", changed: true, projectId: h.projectA.id });

      const noop = yield* h.callAs(ownScope, "t3_thread_set_project", {
        projectId: h.projectA.id,
      });
      expect(noop).toMatchObject({ status: "changed", changed: false, projectId: h.projectA.id });
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

it.effect(
  "rejects gracefully if the target project is deleted before the user approves a pending request",
  () =>
    Effect.gen(function* () {
      const h = yield* makeHarness();
      const tempDir = yield* FileSystem.FileSystem.pipe(
        Effect.flatMap((fs) => fs.makeTempDirectoryScoped({ prefix: "t3-vanish-proj-" })),
      );
      const temporary = yield* h.projects.create({
        commandId: CommandId.make("seed:vanishing"),
        projectId: ProjectId.make("project:vanishing"),
        title: "Vanishing",
        workspaceRoot: tempDir,
      });

      const threadId = ThreadId.make("thread:vanishing-target");
      yield* h.createActiveThread({
        threadId,
        projectId: h.projectA.id,
        title: "Wait for vanishing project",
      });

      const scope = h.makeScope(threadId);
      const pending = yield* h.callAs(scope, "t3_thread_set_project", {
        projectId: temporary.id,
      });
      expect(pending).toMatchObject({ status: "awaiting_user_approval" });
      if (pending === undefined || !("requestId" in pending)) {
        throw new Error("Expected awaiting_user_approval result with requestId");
      }

      // Target project is deleted before user clicks Allow.
      yield* h.projects.delete({
        commandId: CommandId.make("delete:vanishing"),
        projectId: temporary.id,
        force: true,
      });

      const failed = yield* h.threads
        .dispatch({
          type: "runtime-request.respond",
          commandId: CommandId.make("user:allow-vanished"),
          threadId,
          requestId: pending.requestId,
          decision: "accept",
          createdBy: "user",
          creationSource: "web",
        })
        .pipe(Effect.flip);
      expect(failed._tag).toBe("OrchestratorDispatchError");

      const shell = yield* h.threads.getThreadShell(threadId);
      expect(shell?.projectId).toBe(h.projectA.id);
      expect(shell?.pendingRuntimeRequest).toBeNull();
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

it.effect(
  "creates a new managed project via t3_project_create from No project and moves the current thread into it without approval",
  () =>
    Effect.gen(function* () {
      const h = yield* makeHarness();
      const { projectId: scratchProjectId } = yield* h.managedFolders.ensureScratchProject;
      const threadId = ThreadId.make("thread:create-and-move");
      yield* h.createActiveThread({
        threadId,
        projectId: scratchProjectId,
        title: "Create and move",
      });

      const scope = h.makeScope(threadId);
      const created = yield* h.callAs(scope, "t3_project_create", {
        title: "Fresh Project",
      });
      if (created === undefined || !("id" in created)) {
        throw new Error("Expected t3_project_create to return the created project");
      }
      if (created.commitError !== undefined) {
        // Test hosts without global git user.name/user.email leave the managed repo unborn.
        yield* initGitRepo(created.workspaceRoot).pipe(Effect.provideContext(h.built));
      }

      const moved = yield* h.callAs(scope, "t3_thread_set_project", {
        projectId: created.id,
      });
      expect(moved).toMatchObject({
        status: "changed",
        threadId,
        previousProjectId: scratchProjectId,
        projectId: created.id,
        projectTitle: "Fresh Project",
        cwd: created.workspaceRoot,
        worktreePath: null,
        changed: true,
      });

      const delegated = yield* h.orchestratorMcp.delegateTask(scope, {
        task: "Inspect the newly created project",
        isolation: "worktree",
        mode: "async",
      });
      expect(delegated.childThreadId).not.toBeNull();
      const childShell = yield* h.threads.getThreadShell(delegated.childThreadId!);
      expect(childShell?.projectId).toBe(created.id);
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

it.live(
  "applies an approved project change via thread.workspace.move after the requesting turn completes and starts a wake turn",
  () =>
    Effect.gen(function* () {
      const h = yield* makeHarness({ runEffectWorker: false });
      const threadId = ThreadId.make("thread:idle-approve-move");
      yield* h.createActiveThread({
        threadId,
        projectId: h.projectA.id,
        title: "Idle approval move",
      });
      yield* h.effectWorker.drain();

      // Wait for the scripted turn to start.
      const firstTurn = yield* Queue.take(h.startedTurns);
      expect(h.turns.length).toBeGreaterThanOrEqual(1);

      const scope = h.makeScope(
        threadId,
        firstTurn.turn.providerThread.providerSessionId === null
          ? undefined
          : { providerSessionId: firstTurn.turn.providerThread.providerSessionId },
      );
      const pending = yield* h.callAs(scope, "t3_thread_set_project", {
        projectId: h.projectB.id,
        continuationPrompt: "Resume work in Project B.",
      });
      expect(pending).toMatchObject({ status: "awaiting_user_approval" });
      if (pending === undefined || !("requestId" in pending)) {
        throw new Error("Expected awaiting_user_approval result with requestId");
      }

      // Finish the requesting turn so the thread is idle and checkpoint capture settles.
      const completedAt = yield* DateTime.now;
      const firstProviderTurnId = ProviderTurnId.make(`provider-turn:${firstTurn.turn.attemptId}`);
      yield* Queue.offer(firstTurn.events, {
        type: "provider_turn.updated",
        driver: codexDriver,
        providerTurn: {
          id: firstProviderTurnId,
          providerThreadId: firstTurn.turn.providerThread.id,
          nodeId: firstTurn.turn.rootNodeId,
          runAttemptId: firstTurn.turn.attemptId,
          nativeTurnRef: null,
          ordinal: firstTurn.turn.providerTurnOrdinal,
          status: "completed",
          startedAt: completedAt,
          completedAt,
        },
      });
      yield* Queue.offer(firstTurn.events, {
        type: "turn.terminal",
        driver: codexDriver,
        providerThreadId: firstTurn.turn.providerThread.id,
        providerTurnId: firstProviderTurnId,
        runOrdinal: firstTurn.turn.runOrdinal,
        status: "completed",
        failure: null,
        threadDisposition: "reusable",
      });
      yield* h.threads.waitForThread({
        projectId: h.projectA.id,
        threadId,
        runId: firstTurn.turn.runId,
        timeoutMs: 30_000,
      });
      yield* h.effectWorker.drain();
      const settledProjection = yield* h.threads.getThreadProjection(threadId);
      expect(
        settledProjection.runs.every((run) => ThreadManagement.isTerminalRunStatus(run.status)),
      ).toBe(true);

      yield* h.threads.dispatch({
        type: "runtime-request.respond",
        commandId: CommandId.make("user:allow-after-idle"),
        threadId,
        requestId: pending.requestId,
        decision: "accept",
        createdBy: "user",
        creationSource: "web",
      });

      const shellAfter = yield* h.threads.getThreadShell(threadId);
      expect(shellAfter?.projectId).toBe(h.projectB.id);
      expect(shellAfter?.worktreePath).toBeNull();
      expect(shellAfter?.pendingRuntimeRequest).toBeNull();

      // Wake message starts a new turn on the moved thread in Project B.
      yield* h.effectWorker.drain();
      const wakeTurn = yield* Queue.take(h.startedTurns);
      expect(h.turns.length).toBeGreaterThanOrEqual(2);
      expect(wakeTurn.turn.appThread.projectId).toBe(h.projectB.id);
      expect(wakeTurn.turn.message.text).toContain("Resume work in Project B.");
      expect(wakeTurn.turn.message.text).toContain('from "Project A" to "Project B"');
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

const completeScriptedTurn = Effect.fn("test.completeScriptedTurn")(function* (
  started: McpToolkitSupport.ScriptedStartedTurn,
) {
  const completedAt = yield* DateTime.now;
  const providerTurnId = ProviderTurnId.make(`provider-turn:${started.turn.attemptId}`);
  yield* Queue.offer(started.events, {
    type: "provider_turn.updated",
    driver: codexDriver,
    providerTurn: {
      id: providerTurnId,
      providerThreadId: started.turn.providerThread.id,
      nodeId: started.turn.rootNodeId,
      runAttemptId: started.turn.attemptId,
      nativeTurnRef: null,
      ordinal: started.turn.providerTurnOrdinal,
      status: "completed",
      startedAt: completedAt,
      completedAt,
    },
  });
  yield* Queue.offer(started.events, {
    type: "turn.terminal",
    driver: codexDriver,
    providerThreadId: started.turn.providerThread.id,
    providerTurnId,
    runOrdinal: started.turn.runOrdinal,
    status: "completed",
    failure: null,
    threadDisposition: "reusable",
  });
});

it.live(
  "detaches and migrates a single-thread native session on idle setThreadProject without abandoning nativeThreadRef or creating a Context Handoff",
  () =>
    Effect.gen(function* () {
      const h = yield* makeHarness({ runEffectWorker: false, singleThreadSession: true });
      const threadId = ThreadId.make("thread:idle-migrate-session");
      yield* h.createActiveThread({
        threadId,
        projectId: h.projectA.id,
        title: "Idle migrate session",
      });
      yield* h.effectWorker.drain();

      const firstTurn = yield* Queue.take(h.startedTurns);
      const nativeId = firstTurn.turn.providerThread.nativeThreadRef?.nativeId;
      expect(nativeId).toBeTruthy();

      yield* completeScriptedTurn(firstTurn);
      yield* h.threads.waitForThread({
        projectId: h.projectA.id,
        threadId,
        runId: firstTurn.turn.runId,
        timeoutMs: 30_000,
      });
      yield* h.effectWorker.drain();

      const moved = yield* h.threads.setThreadProject({
        commandId: CommandId.make("cmd:idle-migrate-move"),
        threadId,
        expectedProjectId: h.projectA.id,
        expectedWorkspaceRoot: h.repoA,
        targetProjectId: h.projectB.id,
        targetProjectTitle: "Project B",
        targetWorkspaceRoot: h.repoB,
      });
      expect(moved.changed).toBe(true);
      yield* h.effectWorker.drain();

      // Dispatch the next turn in Project B and verify the exact native session resumes.
      yield* h.orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("cmd:idle-migrate-turn-2"),
        threadId,
        messageId: MessageId.make("msg:idle-migrate-turn-2"),
        text: "Continue in Project B.",
        attachments: [],
        dispatchMode: { type: "start_immediately" },
        createdBy: "user",
        creationSource: "web",
      });
      yield* h.effectWorker.drain();
      const secondTurn = yield* Queue.take(h.startedTurns);
      const events = [...h.lifecycle];

      expect(events).toEqual([
        {
          type: "open",
          cwd: firstTurn.turn.runtimePolicy.cwd,
          initialNativeThreadId: undefined,
        },
        { type: "close", cwd: firstTurn.turn.runtimePolicy.cwd },
        { type: "migrate", nativeThreadId: nativeId, fromCwd: h.repoA, toCwd: h.repoB },
        {
          type: "open",
          cwd: secondTurn.turn.runtimePolicy.cwd,
          initialNativeThreadId: nativeId,
        },
      ]);
      expect(secondTurn.turn.appThread.projectId).toBe(h.projectB.id);
      expect(secondTurn.turn.providerThread.nativeThreadRef?.nativeId).toBe(nativeId);
      expect(secondTurn.turn.providerThread.status).not.toBe("error");
      const projection = yield* h.threads.getThreadProjection(threadId);
      expect(projection.contextHandoffs).toEqual([]);
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

it.live(
  "defers detach and migration during an active run from scratch to a project, then resumes the exact native session with no Context Handoff",
  () =>
    Effect.gen(function* () {
      const h = yield* makeHarness({ runEffectWorker: true, singleThreadSession: true });
      const { projectId: scratchProjectId } = yield* h.managedFolders.ensureScratchProject;
      const threadId = ThreadId.make("thread:deferred-migrate-session");
      const scratchFolder = yield* h.managedFolders.folderForThread({
        projectId: scratchProjectId,
        threadId,
        text: "Investigate project",
      });
      expect(scratchFolder._tag).toBe("Some");
      const scratchPath = scratchFolder._tag === "Some" ? scratchFolder.value : null;
      expect(scratchPath).toBeTruthy();

      yield* h.createActiveThread({
        threadId,
        projectId: scratchProjectId,
        title: "Deferred migrate session",
        worktreePath: scratchPath,
      });
      const firstTurn = yield* Queue.take(h.startedTurns);
      const nativeId = firstTurn.turn.providerThread.nativeThreadRef?.nativeId;
      expect(nativeId).toBeTruthy();

      const scope = h.makeScope(
        threadId,
        firstTurn.turn.providerThread.providerSessionId === null
          ? undefined
          : { providerSessionId: firstTurn.turn.providerThread.providerSessionId },
      );
      const moved = yield* h.callAs(scope, "t3_thread_set_project", {
        projectId: h.projectA.id,
      });
      expect(moved).toMatchObject({ status: "changed", projectId: h.projectA.id, changed: true });

      // While turn 1 is still active, the live session must stay open and not yet migrated.
      expect(h.lifecycle).toEqual([
        { type: "open", cwd: scratchPath, initialNativeThreadId: undefined },
      ]);

      // Completing turn 1 triggers post-run deferred detach followed by workspace migration.
      const migratedDeferred = yield* Deferred.make<{
        readonly nativeThreadId: string;
        readonly fromCwd: string;
        readonly toCwd: string;
      }>();
      const waitForMigrate = yield* Queue.take(h.migratedEvents).pipe(
        Effect.tap((event) => Deferred.succeed(migratedDeferred, event)),
        Effect.forkScoped,
      );
      yield* completeScriptedTurn(firstTurn);
      yield* h.threads.waitForThread({
        projectId: h.projectA.id,
        threadId,
        runId: firstTurn.turn.runId,
        timeoutMs: 30_000,
      });
      const migrated = yield* Deferred.await(migratedDeferred);
      expect(migrated).toEqual({
        nativeThreadId: nativeId,
        fromCwd: scratchPath,
        toCwd: h.repoA,
      });
      void waitForMigrate;

      // Next turn resumes in Project A with the exact same native session and zero Context Handoffs.
      yield* h.orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("cmd:deferred-migrate-turn-2"),
        threadId,
        messageId: MessageId.make("msg:deferred-migrate-turn-2"),
        text: "Continue after scratch move.",
        attachments: [],
        dispatchMode: { type: "start_immediately" },
        createdBy: "user",
        creationSource: "web",
      });
      const secondTurn = yield* Queue.take(h.startedTurns);
      const events = [...h.lifecycle];

      expect(events).toEqual([
        { type: "open", cwd: scratchPath, initialNativeThreadId: undefined },
        { type: "close", cwd: scratchPath },
        { type: "migrate", nativeThreadId: nativeId, fromCwd: scratchPath, toCwd: h.repoA },
        {
          type: "open",
          cwd: secondTurn.turn.runtimePolicy.cwd,
          initialNativeThreadId: nativeId,
        },
      ]);
      expect(secondTurn.turn.appThread.projectId).toBe(h.projectA.id);
      expect(secondTurn.turn.providerThread.nativeThreadRef?.nativeId).toBe(nativeId);
      expect(secondTurn.turn.providerThread.status).not.toBe("error");
      const projection = yield* h.threads.getThreadProjection(threadId);
      expect(projection.contextHandoffs).toEqual([]);
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

const failScriptedTurn = Effect.fn("test.failScriptedTurn")(function* (
  started: McpToolkitSupport.ScriptedStartedTurn,
  message = "Simulated unrelated turn failure.",
) {
  const completedAt = yield* DateTime.now;
  const providerTurnId = ProviderTurnId.make(`provider-turn:${started.turn.attemptId}`);
  yield* Queue.offer(started.events, {
    type: "provider_turn.updated",
    driver: codexDriver,
    providerTurn: {
      id: providerTurnId,
      providerThreadId: started.turn.providerThread.id,
      nodeId: started.turn.rootNodeId,
      runAttemptId: started.turn.attemptId,
      nativeTurnRef: null,
      ordinal: started.turn.providerTurnOrdinal,
      status: "failed",
      startedAt: completedAt,
      completedAt,
    },
  });
  yield* Queue.offer(started.events, {
    type: "turn.terminal",
    driver: codexDriver,
    providerThreadId: started.turn.providerThread.id,
    providerTurnId,
    runOrdinal: started.turn.runOrdinal,
    failureItemOrdinal: started.turn.runOrdinal * 100 + 99,
    status: "failed",
    failure: {
      class: "provider_error",
      message,
      code: null,
      retryable: false,
    },
    threadDisposition: "reusable",
  });
});

it.live(
  "defers detach, migration, and approved wake on mid-turn approval for a single-thread session without crashing the active turn or stranding a queued run",
  () =>
    Effect.gen(function* () {
      const h = yield* makeHarness({ runEffectWorker: true, singleThreadSession: true });
      const threadId = ThreadId.make("thread:midturn-approve-single-session");
      yield* h.createActiveThread({
        threadId,
        projectId: h.projectA.id,
        title: "Mid-turn approve single session",
      });
      const firstTurn = yield* Queue.take(h.startedTurns);
      const nativeId = firstTurn.turn.providerThread.nativeThreadRef?.nativeId;
      expect(nativeId).toBeTruthy();

      const scope = h.makeScope(
        threadId,
        firstTurn.turn.providerThread.providerSessionId === null
          ? undefined
          : { providerSessionId: firstTurn.turn.providerThread.providerSessionId },
      );
      const pending = yield* h.callAs(scope, "t3_thread_set_project", {
        projectId: h.projectB.id,
        continuationPrompt: "Continue in Project B.",
      });
      expect(pending).toMatchObject({ status: "awaiting_user_approval" });
      if (pending === undefined || !("requestId" in pending)) {
        throw new Error("Expected awaiting_user_approval result with requestId");
      }

      // User approves while turn 1 is still active.
      yield* h.threads.dispatch({
        type: "runtime-request.respond",
        commandId: CommandId.make("user:allow-midturn-single"),
        threadId,
        requestId: pending.requestId,
        decision: "accept",
        createdBy: "user",
        creationSource: "web",
      });

      // Live session must stay open and turn 1 must remain active without queuing the wake yet.
      expect(h.lifecycle).toEqual([
        {
          type: "open",
          cwd: firstTurn.turn.runtimePolicy.cwd,
          initialNativeThreadId: undefined,
        },
      ]);
      const midProjection = yield* h.threads.getThreadProjection(threadId);
      expect(midProjection.thread.projectId).toBe(h.projectB.id);
      expect(midProjection.runs.map((run) => run.status)).toEqual(["running"]);

      // Completing turn 1 triggers ordered detach -> migrate -> wake start.
      yield* completeScriptedTurn(firstTurn);
      const wakeTurn = yield* Queue.take(h.startedTurns);
      expect(h.lifecycle).toEqual([
        {
          type: "open",
          cwd: firstTurn.turn.runtimePolicy.cwd,
          initialNativeThreadId: undefined,
        },
        { type: "close", cwd: firstTurn.turn.runtimePolicy.cwd },
        { type: "migrate", nativeThreadId: nativeId, fromCwd: h.repoA, toCwd: h.repoB },
        {
          type: "open",
          cwd: wakeTurn.turn.runtimePolicy.cwd,
          initialNativeThreadId: nativeId,
        },
      ]);
      expect(wakeTurn.turn.appThread.projectId).toBe(h.projectB.id);
      expect(wakeTurn.turn.providerThread.nativeThreadRef?.nativeId).toBe(nativeId);
      expect(wakeTurn.turn.providerThread.status).not.toBe("error");
      expect(wakeTurn.turn.message.text).toContain('from "Project A" to "Project B"');
      expect(wakeTurn.turn.message.text).toContain("Continue in Project B.");

      const afterProjection = yield* h.threads.getThreadProjection(threadId);
      expect(afterProjection.contextHandoffs).toEqual([]);
      expect(afterProjection.runs.some((run) => run.status === "queued")).toBe(false);
      expect(afterProjection.runs.find((run) => run.id === firstTurn.turn.runId)?.status).toBe(
        "completed",
      );
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

it.live(
  "still detaches, migrates, and starts the approved wake turn when the active turn fails after mid-turn approval",
  () =>
    Effect.gen(function* () {
      const h = yield* makeHarness({ runEffectWorker: true, singleThreadSession: true });
      const threadId = ThreadId.make("thread:midturn-approve-active-fails");
      yield* h.createActiveThread({
        threadId,
        projectId: h.projectA.id,
        title: "Mid-turn approve active fails",
      });
      const firstTurn = yield* Queue.take(h.startedTurns);
      const nativeId = firstTurn.turn.providerThread.nativeThreadRef?.nativeId;
      expect(nativeId).toBeTruthy();

      const scope = h.makeScope(
        threadId,
        firstTurn.turn.providerThread.providerSessionId === null
          ? undefined
          : { providerSessionId: firstTurn.turn.providerThread.providerSessionId },
      );
      const pending = yield* h.callAs(scope, "t3_thread_set_project", {
        projectId: h.projectB.id,
      });
      expect(pending).toMatchObject({ status: "awaiting_user_approval" });
      if (pending === undefined || !("requestId" in pending)) {
        throw new Error("Expected awaiting_user_approval result with requestId");
      }

      yield* h.threads.dispatch({
        type: "runtime-request.respond",
        commandId: CommandId.make("user:allow-midturn-before-fail"),
        threadId,
        requestId: pending.requestId,
        decision: "accept",
        createdBy: "user",
        creationSource: "web",
      });
      expect(h.lifecycle).toEqual([
        {
          type: "open",
          cwd: firstTurn.turn.runtimePolicy.cwd,
          initialNativeThreadId: undefined,
        },
      ]);

      // Active turn fails for an unrelated reason; the approved wake must still start, not strand in queued.
      yield* failScriptedTurn(firstTurn);
      const wakeTurn = yield* Queue.take(h.startedTurns);
      expect(h.lifecycle).toEqual([
        {
          type: "open",
          cwd: firstTurn.turn.runtimePolicy.cwd,
          initialNativeThreadId: undefined,
        },
        { type: "close", cwd: firstTurn.turn.runtimePolicy.cwd },
        { type: "migrate", nativeThreadId: nativeId, fromCwd: h.repoA, toCwd: h.repoB },
        {
          type: "open",
          cwd: wakeTurn.turn.runtimePolicy.cwd,
          initialNativeThreadId: nativeId,
        },
      ]);
      expect(wakeTurn.turn.appThread.projectId).toBe(h.projectB.id);
      expect(wakeTurn.turn.providerThread.nativeThreadRef?.nativeId).toBe(nativeId);
      expect(wakeTurn.turn.message.text).toContain(
        'The user allowed moving this thread from "Project A" to "Project B"',
      );

      const afterProjection = yield* h.threads.getThreadProjection(threadId);
      expect(afterProjection.contextHandoffs).toEqual([]);
      expect(afterProjection.runs.some((run) => run.status === "queued")).toBe(false);
      expect(afterProjection.runs.find((run) => run.id === firstTurn.turn.runId)?.status).toBe(
        "failed",
      );
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

it.live(
  "defers detach, migration, and continuationPrompt during an active move out of scratch without crashing the active turn",
  () =>
    Effect.gen(function* () {
      const h = yield* makeHarness({ runEffectWorker: true, singleThreadSession: true });
      const { projectId: scratchProjectId } = yield* h.managedFolders.ensureScratchProject;
      const threadId = ThreadId.make("thread:midturn-scratch-continuation");
      const scratchFolder = yield* h.managedFolders.folderForThread({
        projectId: scratchProjectId,
        threadId,
        text: "Scratch with continuation",
      });
      const scratchPath = scratchFolder._tag === "Some" ? scratchFolder.value : null;
      expect(scratchPath).toBeTruthy();

      yield* h.createActiveThread({
        threadId,
        projectId: scratchProjectId,
        title: "Mid-turn scratch continuation",
        worktreePath: scratchPath,
      });
      const firstTurn = yield* Queue.take(h.startedTurns);
      const nativeId = firstTurn.turn.providerThread.nativeThreadRef?.nativeId;
      expect(nativeId).toBeTruthy();

      const scope = h.makeScope(
        threadId,
        firstTurn.turn.providerThread.providerSessionId === null
          ? undefined
          : { providerSessionId: firstTurn.turn.providerThread.providerSessionId },
      );
      const moved = yield* h.callAs(scope, "t3_thread_set_project", {
        projectId: h.projectA.id,
        continuationPrompt: "Continue inside Project A.",
      });
      expect(moved).toMatchObject({
        status: "changed",
        projectId: h.projectA.id,
        changed: true,
      });
      if (moved === undefined || !("note" in moved)) {
        throw new Error("Expected changed result with note");
      }
      expect(moved.note).toContain("reattach");

      // Session stays alive and continuation does not dispatch while turn 1 is still active.
      expect(h.lifecycle).toEqual([
        { type: "open", cwd: scratchPath, initialNativeThreadId: undefined },
      ]);
      const midProjection = yield* h.threads.getThreadProjection(threadId);
      expect(midProjection.runs.map((run) => run.status)).toEqual(["running"]);

      yield* completeScriptedTurn(firstTurn);
      const continuationTurn = yield* Queue.take(h.startedTurns);
      expect(h.lifecycle).toEqual([
        { type: "open", cwd: scratchPath, initialNativeThreadId: undefined },
        { type: "close", cwd: scratchPath },
        { type: "migrate", nativeThreadId: nativeId, fromCwd: scratchPath, toCwd: h.repoA },
        {
          type: "open",
          cwd: continuationTurn.turn.runtimePolicy.cwd,
          initialNativeThreadId: nativeId,
        },
      ]);
      expect(continuationTurn.turn.appThread.projectId).toBe(h.projectA.id);
      expect(continuationTurn.turn.providerThread.nativeThreadRef?.nativeId).toBe(nativeId);
      expect(continuationTurn.turn.message.text).toContain("Continue inside Project A.");

      const afterProjection = yield* h.threads.getThreadProjection(threadId);
      expect(afterProjection.contextHandoffs).toEqual([]);
      expect(afterProjection.runs.some((run) => run.status === "queued")).toBe(false);
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

it.live(
  "detaches and migrates a stale single-thread session in ProviderTurnStartService when a queued run overtakes deferred post-run detach",
  () =>
    Effect.gen(function* () {
      const h = yield* makeHarness({ runEffectWorker: true, singleThreadSession: true });
      const { projectId: scratchProjectId } = yield* h.managedFolders.ensureScratchProject;
      const threadId = ThreadId.make("thread:queued-race-migrate");
      const scratchFolder = yield* h.managedFolders.folderForThread({
        projectId: scratchProjectId,
        threadId,
        text: "Queued move race",
      });
      const scratchPath = scratchFolder._tag === "Some" ? scratchFolder.value : null;
      expect(scratchPath).toBeTruthy();

      yield* h.createActiveThread({
        threadId,
        projectId: scratchProjectId,
        title: "Queued race migrate",
        worktreePath: scratchPath,
      });
      const firstTurn = yield* Queue.take(h.startedTurns);
      const nativeId = firstTurn.turn.providerThread.nativeThreadRef?.nativeId;
      expect(nativeId).toBeTruthy();

      const scope = h.makeScope(
        threadId,
        firstTurn.turn.providerThread.providerSessionId === null
          ? undefined
          : { providerSessionId: firstTurn.turn.providerThread.providerSessionId },
      );
      yield* h.callAs(scope, "t3_thread_set_project", { projectId: h.projectA.id });

      // Queue turn 2 before turn 1 completes so turn 2 promotes immediately on completion.
      yield* h.orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("cmd:queued-race-turn-2"),
        threadId,
        messageId: MessageId.make("msg:queued-race-turn-2"),
        text: "Queued turn after mid-run move.",
        attachments: [],
        dispatchMode: { type: "queue_after_active" },
        createdBy: "user",
        creationSource: "web",
      });
      yield* completeScriptedTurn(firstTurn);

      const secondTurn = yield* Queue.take(h.startedTurns);
      const events = [...h.lifecycle];
      expect(secondTurn.turn.appThread.projectId).toBe(h.projectA.id);
      expect(secondTurn.turn.providerThread.nativeThreadRef?.nativeId).toBe(nativeId);
      expect(secondTurn.turn.providerThread.status).not.toBe("error");
      expect(secondTurn.turn.runtimePolicy.cwd).not.toBe(scratchPath);
      const closeIdx = events.findIndex(
        (event) => event.type === "close" && event.cwd === scratchPath,
      );
      const migrateIdx = events.findIndex(
        (event) =>
          event.type === "migrate" &&
          event.nativeThreadId === nativeId &&
          event.fromCwd === scratchPath &&
          (event.toCwd === h.repoA || event.toCwd === secondTurn.turn.runtimePolicy.cwd),
      );
      const reopenIdx = events.findIndex(
        (event) =>
          event.type === "open" &&
          event.cwd === secondTurn.turn.runtimePolicy.cwd &&
          event.initialNativeThreadId === nativeId,
      );
      expect(closeIdx).toBeGreaterThan(0);
      expect(migrateIdx).toBeGreaterThan(closeIdx);
      expect(reopenIdx).toBeGreaterThan(migrateIdx);
      const projection = yield* h.threads.getThreadProjection(threadId);
      expect(projection.contextHandoffs).toEqual([]);
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);
