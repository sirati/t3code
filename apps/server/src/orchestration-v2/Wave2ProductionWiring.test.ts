import { NodeHttpServer } from "@effect/platform-node";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import {
  AuthSessionId,
  CommandId,
  EventId,
  IsoDateTime,
  MailboxDeliveryId,
  MailboxMessageId,
  MessageId,
  NonNegativeInt,
  PositiveInt,
  PostboxId,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderSessionId,
  ProviderThreadId,
  RunId,
  ScheduledTaskId,
  SCHEDULED_REMINDER_TOOL_NAMES,
  ThreadId,
  TrimmedNonEmptyString,
  TURN_COMPLETION_VERIFIER_THREAD_ID_PREFIX,
  TURN_COMPLETION_VERIFIER_TOOL_NAMES,
  type ModelSelection,
  type OrchestrationV2Run,
  type ScheduledTask,
  type ServerLifecycleStreamEvent,
} from "@t3tools/contracts";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import type { ProviderInstance } from "@t3tools/provider-core/server/driver";
import { MCP_TOOL_EXPOSURE_HEADER } from "@t3tools/provider-core/server/mcpSession";
import * as SecretResolverCore from "@t3tools/secret-provider-core/server/SecretResolver";
import * as FeatureFlags from "@t3tools/shared/FeatureFlags";
import * as SourceControlRateLimit from "@t3tools/source-control-core/server/SourceControlRateLimit";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as PubSub from "effect/PubSub";
import * as Queue from "effect/Queue";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import { HttpBody, HttpClient, HttpClientResponse, HttpRouter } from "effect/http";

import * as AgentCityStore from "../agentCity/AgentCityStore.ts";
import * as AsyncInboxService from "../agentCity/AsyncInboxService.ts";
import * as ForkCacheMonitor from "../agentCity/ForkCacheMonitor.ts";
import * as AssetSigner from "../assets/AssetSigner.ts";
import * as ServerSecretStore from "../auth/ServerSecretStore.ts";
import * as BackgroundPolicy from "../background/BackgroundPolicy.ts";
import * as HostPowerMonitor from "../background/HostPowerMonitor.ts";
import * as CheckpointStore from "../checkpointing/CheckpointStore.ts";
import * as CloudManagedEndpointRuntime from "../cloud/ManagedEndpointRuntime.ts";
import * as ServerConfig from "../config.ts";
import * as DeviceService from "../device/DeviceService.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as EnvironmentThemeService from "../environmentTheme.ts";
import * as GitManager from "../git/GitManager.ts";
import * as GitWorkflowService from "../git/GitWorkflowService.ts";
import * as HomeWidgets from "../homeWidgets.ts";
import * as IssueService from "../issue/IssueService.ts";
import * as IssueTrackerConnections from "../issue/IssueTrackerConnections.ts";
import * as IssueTrackerRegistry from "../issue/IssueTrackerRegistry.ts";
import * as McpHttpServer from "../mcp/McpHttpServer.ts";
import * as McpInvocationContext from "../mcp/McpInvocationContext.ts";
import * as McpSessionRegistry from "../mcp/McpSessionRegistry.ts";
import * as McpToolAccessTestkit from "../mcp/McpToolAccess.testkit.ts";
import * as PreviewAutomationBroker from "../mcp/PreviewAutomationBroker.ts";
import * as MilestoneHub from "../milestones/MilestoneHub.ts";
import * as PeerForwarding from "../peer/PeerForwarding.ts";
import * as PeerLinkRequests from "../peer/PeerLinkRequests.ts";
import * as PeerLinks from "../peer/PeerLinks.ts";
import * as PeerMcpClient from "../peer/PeerMcpClient.ts";
import * as RemoteDelegation from "../peer/RemoteDelegation.ts";
import * as HandoffGit from "../peer/handoff/HandoffGit.ts";
import * as HandoffImport from "../peer/handoff/HandoffImport.ts";
import * as ThreadHandoff from "../peer/handoff/ThreadHandoff.ts";
import * as IssueTrackerBindings from "../persistence/IssueTrackerBindings.ts";
import * as PullRequestFilesViewed from "../persistence/PullRequestFilesViewed.ts";
import * as PullRequestReadCache from "../pullRequest/PullRequestReadCache.ts";
import * as PullRequestReviewGuides from "../persistence/PullRequestReviewGuides.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ManagedPolicy from "../policy/ManagedPolicy.ts";
import * as DesktopBrowserChannel from "../preview/DesktopBrowserChannel.ts";
import * as PreviewManager from "../preview/Manager.ts";
import * as PortScanner from "../preview/PortScanner.ts";
import * as PreviewAgentActivity from "../preview/PreviewAgentActivity.ts";
import * as PreviewBrowser from "../preview/PreviewBrowser.ts";
import * as ServerBrowser from "../preview/ServerBrowser.ts";
import * as ProcessRunner from "../processRunner.ts";
import * as ProjectCloneTracker from "../project/ProjectCloneTracker.ts";
import * as ProjectEnrichmentService from "../project/ProjectEnrichmentService.ts";
import * as ProjectFaviconResolver from "../project/ProjectFaviconResolver.ts";
import * as RepositoryIdentityResolver from "../project/RepositoryIdentityResolver.ts";
import * as T3ProjectFileLoader from "../project/T3ProjectFileLoader.ts";
import * as WorktreeSetupTracker from "../project/WorktreeSetupTracker.ts";
import {
  CliproxyAccountPinStore,
  makeCliproxyAccountPinStore,
} from "../provider/antigravityAuthSupport.ts";
import * as DocumentText from "../provider/DocumentText.ts";
import * as ModelManifest from "../provider/ModelManifest.ts";
import * as ProviderInstallationGate from "../provider/ProviderInstallationGate.ts";
import * as ProviderInstanceRegistry from "../provider/ProviderInstanceRegistry.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as PullRequestProviderRegistry from "../pullRequest/PullRequestProviderRegistry.ts";
import * as PullRequestReviewGuideService from "../pullRequest/PullRequestReviewGuideService.ts";
import * as PullRequestService from "../pullRequest/PullRequestService.ts";
import * as HostResources from "../resourceTelemetry/HostResources.ts";
import * as NativeTelemetryClient from "../resourceTelemetry/NativeTelemetryClient.ts";
import * as ScheduledReminderForkService from "../scheduledTasks/ScheduledReminderForkService.ts";
import * as ServerActivation from "../serverActivation.ts";
import * as ServerLifecycleEvents from "../serverLifecycleEvents.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as SourceControlBuiltInDrivers from "../sourceControl/builtInDrivers.ts";
import * as ServerSourceControlHost from "../sourceControl/ServerSourceControlHost.ts";
import * as SourceControlProviderRegistry from "../sourceControl/SourceControlProviderRegistry.ts";
import * as SourceControlRepositoryService from "../sourceControl/SourceControlRepositoryService.ts";
import * as AnalyticsService from "../telemetry/AnalyticsService.ts";
import * as TerminalManager from "../terminal/Manager.ts";
import * as TextGeneration from "../textGeneration/TextGeneration.ts";
import * as UserMessageService from "../userMessage/UserMessageService.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
import * as VcsDriverRegistry from "../vcs/VcsDriverRegistry.ts";
import * as VcsProcess from "../vcs/VcsProcess.ts";
import * as VcsProjectConfig from "../vcs/VcsProjectConfig.ts";
import * as VcsStatusBroadcaster from "../vcs/VcsStatusBroadcaster.ts";
import * as WorkflowForge from "../workflows/WorkflowForge.ts";
import * as LayoutCommandApprovals from "../workspace/LayoutCommandApprovals.ts";
import * as TaskFolders from "../workspace/TaskFolders.ts";
import * as TaskFolderStore from "../workspace/TaskFolderStore.ts";
import * as WorkspaceFolders from "../workspace/WorkspaceFolders.ts";
import * as WorkspacePaths from "../workspace/WorkspacePaths.ts";
import { CodexProviderCapabilities } from "./Adapters/CodexAdapterSupport.ts";
import * as EventSink from "./EventSink.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as PendingSettleScripts from "./PendingSettleScripts.ts";
import * as ProjectStore from "./ProjectStore.ts";
import * as ProjectionStoreV2 from "./ProjectionStore.ts";
import * as PullRequestSyncReactor from "./PullRequestSyncReactor.ts";
import * as RuntimeLayer from "./runtimeLayer.ts";
import * as SelfForkService from "./SelfForkService.ts";
import * as SideChatCacheForkService from "./SideChatCacheForkService.ts";
import * as ThreadIssueService from "./ThreadIssueService.ts";
import * as ThreadSearch from "./ThreadSearch.ts";
import * as ThreadViewers from "./ThreadViewers.ts";
import * as TurnCompletionVerifierService from "./TurnCompletionVerifierService.ts";

const OUTSIDE_CLIENT_TOKEN = "outside-oauth-client-token";

const layerOfflineHttpClient = Layer.succeed(
  HttpClient.HttpClient,
  HttpClient.make((request) =>
    Effect.succeed(HttpClientResponse.fromWeb(request, new Response(null, { status: 404 }))),
  ),
);

const antigravityInstanceId = ProviderInstanceId.make("antigravity");
const antigravityDriver = ProviderDriverKind.make("antigravity");
const antigravityProviderInstance = {
  instanceId: antigravityInstanceId,
  driverKind: antigravityDriver,
  continuationIdentity: {
    driverKind: antigravityDriver,
    continuationKey: "antigravity:smoke",
  },
  displayName: "Antigravity smoke",
  enabled: true,
  snapshot: { getSnapshot: Effect.succeed({}) } as unknown as ProviderInstance["snapshot"],
  orchestrationAdapter: {
    instanceId: antigravityInstanceId,
    driver: antigravityDriver,
    getCapabilities: () => Effect.succeed(CodexProviderCapabilities),
    planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" }),
    openSession: () => Effect.die("unused in wiring smoke test"),
  } as ProviderAdapter.ProviderAdapter["Service"],
  textGeneration: {} as ProviderInstance["textGeneration"],
} satisfies ProviderInstance;

const layerSmokeProviderInstanceRegistry = Layer.succeed(
  ProviderInstanceRegistry.ProviderInstanceRegistry,
  {
    getInstance: (instanceId) =>
      Effect.succeed(
        instanceId === antigravityInstanceId ? antigravityProviderInstance : undefined,
      ),
    listInstances: Effect.succeed([antigravityProviderInstance]),
    listUnavailable: Effect.succeed([]),
    streamChanges: Stream.empty,
    subscribeChanges: Effect.flatMap(PubSub.unbounded<void>(), PubSub.subscribe),
  },
);

const layerHostPowerMonitor = Layer.succeed(
  HostPowerMonitor.HostPowerMonitor,
  HostPowerMonitor.HostPowerMonitor.of({
    snapshot: Effect.succeed({
      source: "unknown",
      idle: "unknown",
      idleSeconds: null,
      locked: "unknown",
      suspended: false,
      onBattery: "unknown",
      lowPowerMode: "unknown",
      thermalState: "unknown",
      stale: true,
      updatedAt: DateTime.makeUnsafe("1970-01-01T00:00:00.000Z"),
    }),
    report: () => Effect.void,
    streamChanges: Stream.empty,
  }),
);

const layerCloudManagedEndpointRuntime = Layer.succeed(
  CloudManagedEndpointRuntime.CloudManagedEndpointRuntime,
  CloudManagedEndpointRuntime.CloudManagedEndpointRuntime.of({
    applyConfig: () => Effect.succeed({ status: "disabled" }),
    inspectConnector: Effect.succeed(null),
    readinessChanged: Stream.empty,
    recoveryRequests: Stream.empty,
    requestRecovery: () => Effect.void,
    restartConnector: () => Effect.succeed(false),
    tunnelConnected: Stream.empty,
    tunnelWanted: Stream.empty,
    withLinkStateLock: (effect) => effect,
  }),
);

const makeProductionSmokeLayer = () => {
  const sharedPinStore = makeCliproxyAccountPinStore();

  const layerRoot = Layer.mergeAll(
    NodeServices.layer,
    NodeCrypto.layer,
    FeatureFlags.layer,
    ManagedPolicy.layerTest(),
    ServerSettings.layerTest({
      turnCompletionVerifier: { enabled: true },
    }),
    ModelManifest.layerTest,
    ProviderRegistry.layerEmpty,
    layerSmokeProviderInstanceRegistry,
    ProviderInstallationGate.layer,
    ThreadViewers.layer,
    MilestoneHub.layer,
    WorktreeSetupTracker.layer,
    PortScanner.layerTest,
    McpProviderSessions.layer,
    NativeTelemetryClient.layerTest(),
    layerCloudManagedEndpointRuntime,
    ServerLifecycleEvents.layer,
    Layer.succeed(ServerActivation.ServerActivation, Effect.void),
    Layer.succeed(CliproxyAccountPinStore, sharedPinStore),
    Layer.succeed(TurnCompletionVerifierService.TurnCompletionVerifierConfigOverride, {
      enabled: true,
    }),
    Layer.succeed(WorkflowForge.WorkflowForge, WorkflowForge.unavailable),
  );

  // Real temp SQLite database via SqlitePersistence.layerConfig, with port: 0 to prove
  // AsyncInboxService resolves the bound HttpServer port instead of falling back to :0.
  const layerConfig = Layer.effect(
    ServerConfig.ServerConfig,
    Effect.map(ServerConfig.ServerConfig, (config) => ({
      ...config,
      port: 0,
    })),
  ).pipe(
    Layer.provide(
      ServerConfig.layerTest(process.cwd(), {
        prefix: "t3-wave2-prod-wiring-",
      }),
    ),
  );

  const layerBase = Layer.mergeAll(
    ProcessRunner.layer,
    SqlitePersistence.layerConfig,
    BackgroundPolicy.layer.pipe(Layer.provide(layerHostPowerMonitor)),
    SecretResolverCore.layer({ drivers: [], secretProviders: Effect.succeed({}) }),
  ).pipe(Layer.provideMerge(layerConfig), Layer.provideMerge(layerRoot));

  const layerSecrets = Layer.mergeAll(
    ServerSecretStore.layer,
    VcsProcess.layer,
    WorkspacePaths.layer,
    T3ProjectFileLoader.layer,
  ).pipe(Layer.provideMerge(layerBase));

  const layerIdentityAndStores = Layer.mergeAll(
    ServerEnvironment.layer,
    AssetSigner.layer,
    AnalyticsService.layer,
    DocumentText.layer,
    EnvironmentThemeService.layer,
    HomeWidgets.layer,
    HostResources.layer,
    ProjectStore.layer,
    ProjectionStoreV2.layer,
    PendingSettleScripts.layer,
    ThreadSearch.layer,
    PreviewManager.layer,
    PreviewBrowser.layer,
    PreviewAutomationBroker.layer,
    DesktopBrowserChannel.layer,
    PreviewAgentActivity.layer,
    VcsProjectConfig.layer,
    TaskFolderStore.layer,
    LayoutCommandApprovals.layer,
    SourceControlRateLimit.layer,
    PullRequestFilesViewed.layer,
    PullRequestReadCache.layer,
    PullRequestReviewGuides.layer,
    IssueTrackerBindings.layer,
    ProjectFaviconResolver.layer,
    RepositoryIdentityResolver.layer,
  ).pipe(Layer.provideMerge(layerSecrets));

  const layerMcpSessions = McpSessionRegistry.layer.pipe(
    Layer.provideMerge(layerIdentityAndStores),
  );

  const layerVcs = Layer.mergeAll(
    ServerBrowser.layer,
    GitVcsDriver.layer,
    VcsDriverRegistry.layer,
    Layer.effect(DeviceService.DeviceService, DeviceService.makeWithHosts(new Map())),
    Layer.effect(
      TerminalManager.TerminalManager,
      Effect.flatMap(ServerConfig.ServerConfig, (config) =>
        TerminalManager.makeWithOptions({
          logsDir: config.terminalLogsDir,
          ptyAdapter: { spawn: () => Effect.die("unused pty") },
        }),
      ),
    ),
  ).pipe(Layer.provideMerge(layerMcpSessions));

  const layerSourceControlDrivers = Layer.mergeAll(
    SourceControlBuiltInDrivers.layer,
    ServerSourceControlHost.layer,
    CheckpointStore.layer,
    WorkspaceFolders.layer,
  ).pipe(Layer.provideMerge(layerVcs));

  const layerSourceControl = Layer.mergeAll(
    SourceControlProviderRegistry.layer,
    PullRequestProviderRegistry.layer,
    IssueTrackerRegistry.layer,
    ProjectEnrichmentService.layer,
  ).pipe(Layer.provideMerge(layerSourceControlDrivers));

  const layerRepos = Layer.mergeAll(
    SourceControlRepositoryService.layer,
    IssueTrackerConnections.layer,
    TextGeneration.layer,
  ).pipe(Layer.provideMerge(layerSourceControl));

  const layerProjectsAndGit = Layer.mergeAll(
    ProjectCloneTracker.layer,
    RuntimeLayer.layerProjectSetupScriptRunner,
  ).pipe(Layer.provideMerge(layerRepos));

  const layerGitAndProjectService = RuntimeLayer.layerProjectService.pipe(
    Layer.provideMerge(layerProjectsAndGit),
  );

  const layerPullRequestsAndIssues = Layer.mergeAll(
    PullRequestService.layer,
    IssueService.layer,
  ).pipe(Layer.provideMerge(layerGitAndProjectService));

  const layerGit = Layer.mergeAll(GitManager.layer, PullRequestReviewGuideService.layer).pipe(
    Layer.provideMerge(layerPullRequestsAndIssues),
  );

  const layerGitWorkflow = GitWorkflowService.layer.pipe(Layer.provideMerge(layerGit));

  const layerVcsStatusAndTasks = Layer.mergeAll(
    VcsStatusBroadcaster.layer.pipe(Layer.provide(VcsStatusBroadcaster.layerAutoPullPolicy)),
    TaskFolders.layer,
  ).pipe(Layer.provideMerge(layerGitWorkflow));

  // Real RuntimeLayer.layerProduction with ServerLifecycleEvents provided OUTSIDE it,
  // mirroring server.ts (layerRuntimeDependencies -> layerOrchestrationV2Runtime).
  const layerRuntime = Layer.merge(RuntimeLayer.layerProduction, RuntimeLayer.layerEventSink).pipe(
    Layer.provideMerge(layerVcsStatusAndTasks),
  );

  // Start all 5 Wave 2 background reactors, mirroring apps/server/src/server.ts.
  const layerWave2Reactors = Layer.mergeAll(
    Layer.effectDiscard(
      Effect.flatMap(TurnCompletionVerifierService.TurnCompletionVerifierService, (service) =>
        service.start(),
      ),
    ),
    Layer.effectDiscard(
      Effect.flatMap(ForkCacheMonitor.ForkCacheMonitor, (service) => service.start()),
    ),
    Layer.effectDiscard(
      Effect.flatMap(ScheduledReminderForkService.ScheduledReminderForkService, (service) =>
        service.start(),
      ),
    ),
    Layer.effectDiscard(
      Effect.flatMap(SelfForkService.SelfForkService, (service) => service.start()),
    ),
    Layer.effectDiscard(
      Effect.flatMap(AsyncInboxService.AsyncInboxService, (service) => service.start()),
    ),
  ).pipe(Layer.provideMerge(layerRuntime));

  const layerPeerCore = Layer.mergeAll(PeerLinks.layer, HandoffGit.layer).pipe(
    Layer.provideMerge(layerWave2Reactors),
  );
  const layerPeerClients = PeerMcpClient.layer.pipe(
    Layer.provide(layerOfflineHttpClient),
    Layer.provideMerge(layerPeerCore),
  );
  const layerPeerForwarding = PeerForwarding.layer.pipe(Layer.provideMerge(layerPeerClients));
  const layerPeersAndHandoff = Layer.mergeAll(
    PeerLinkRequests.layer,
    RemoteDelegation.layer,
    ThreadHandoff.layer,
    HandoffImport.layer,
    ThreadIssueService.layer,
  ).pipe(Layer.provideMerge(layerPeerForwarding));

  const layerOutsideAuthenticator = Layer.effect(
    McpHttpServer.McpClientAuthenticator,
    Effect.map(ServerEnvironment.ServerEnvironment, (env) =>
      McpHttpServer.McpClientAuthenticator.of({
        authenticate: (request) =>
          Effect.gen(function* () {
            const auth = request.headers.authorization;
            if (auth !== `Bearer ${OUTSIDE_CLIENT_TOKEN}`) return undefined;
            const environmentId = yield* env.getEnvironmentId;
            return {
              environmentId,
              requestNamespace: "outside-client-smoke",
              thread: undefined,
              client: {
                sessionId: AuthSessionId.make("outside-session-smoke"),
                label: "Outside MCP Client",
                access: "full-access",
              },
              capabilities: new Set(["orchestration"] as const),
              issuedAt: 1,
            } satisfies McpInvocationContext.McpInvocationScope;
          }),
      }),
    ),
  );

  const layerRoutes = Layer.mergeAll(
    McpHttpServer.layer.pipe(
      Layer.provide(layerOutsideAuthenticator),
      Layer.provide(PullRequestSyncReactor.layer),
    ),
    AsyncInboxService.routeLayer,
  );

  const layerHttpApp = HttpRouter.serve(layerRoutes, {
    disableListenLog: true,
    disableLogger: true,
  }).pipe(Layer.provideMerge(layerPeersAndHandoff));

  return {
    sharedPinStore,
    // NodeHttpServer.layerTest sits at the base (providing HttpServer.HttpServer before
    // RuntimeLayer builds AsyncInboxService), matching server.ts's layerHttpServer placement.
    layer: layerHttpApp.pipe(
      Layer.provideMerge(NodeHttpServer.layerTest),
      Layer.provide(layerOfflineHttpClient),
    ),
  };
};

const mcpRpc = (
  httpClient: HttpClient.HttpClient,
  input: {
    readonly token: string;
    readonly method: string;
    readonly params?: Record<string, unknown>;
    readonly exposure?: "deferred-proxy" | "deferred";
  },
) =>
  httpClient
    .post("/mcp", {
      headers: {
        authorization: `Bearer ${input.token}`,
        accept: "application/json, text/event-stream",
        "mcp-method": input.method,
        ...(typeof input.params?.name === "string" ? { "mcp-name": input.params.name } : {}),
        "mcp-protocol-version": "2026-07-28",
        ...(input.exposure === undefined ? {} : { [MCP_TOOL_EXPOSURE_HEADER]: input.exposure }),
      },
      body: HttpBody.text(
        JSON.stringify({
          jsonrpc: "2.0",
          id: 1,
          method: input.method,
          params: {
            ...input.params,
            _meta: {
              "io.modelcontextprotocol/protocolVersion": "2026-07-28",
              "io.modelcontextprotocol/clientCapabilities": {},
              "io.modelcontextprotocol/clientInfo": { name: "wave2-smoke", version: "1.0.0" },
            },
          },
        }),
        "application/json",
      ),
    })
    .pipe(
      Effect.flatMap((response) =>
        Effect.map(response.json, (body) => ({
          status: response.status,
          body: body as {
            readonly result?: Record<string, unknown>;
            readonly error?: { readonly code: number; readonly message: string };
          },
        })),
      ),
    );

it.effect(
  "boots real RuntimeLayer.layerProduction + McpHttpServer.layer + AsyncInboxService.routeLayer cleanly end-to-end",
  () =>
    Effect.gen(function* () {
      const { sharedPinStore, layer } = makeProductionSmokeLayer();
      const scope = yield* Scope.make();

      const ctx = yield* Layer.buildWithScope(layer, scope);
      const httpClient = Context.get(ctx, HttpClient.HttpClient);
      const eventSink = Context.get(ctx, EventSink.EventSinkV2);
      const projectStore = Context.get(ctx, ProjectStore.ProjectStoreV2);
      const orchestrator = Context.get(ctx, Orchestrator.OrchestratorV2);
      const sessionRegistry = Context.get(ctx, McpSessionRegistry.McpSessionRegistry);
      const lifecycleEvents = Context.get(ctx, ServerLifecycleEvents.ServerLifecycleEvents);
      const pinStore = Context.get(ctx, CliproxyAccountPinStore);

      // 1. Verify all unified Wave 2 services resolve cleanly from layerProduction + shared pin store.
      const verifier = Context.get(
        ctx,
        TurnCompletionVerifierService.TurnCompletionVerifierService,
      );
      const selfFork = Context.get(ctx, SelfForkService.SelfForkService);
      const sideChatFork = Context.get(ctx, SideChatCacheForkService.SideChatCacheForkService);
      const forkCacheMonitor = Context.get(ctx, ForkCacheMonitor.ForkCacheMonitor);
      const scheduledReminderFork = Context.get(
        ctx,
        ScheduledReminderForkService.ScheduledReminderForkService,
      );
      const asyncInbox = Context.get(ctx, AsyncInboxService.AsyncInboxService);
      const userMessage = Context.get(ctx, UserMessageService.UserMessageService);

      expect(pinStore).toBe(sharedPinStore);
      expect(typeof verifier.start).toBe("function");
      expect(typeof selfFork.start).toBe("function");
      expect(typeof sideChatFork.dispatchMessage).toBe("function");
      expect(typeof sideChatFork.forkPreservingCache).toBe("function");
      expect(typeof forkCacheMonitor.evaluateForkRun).toBe("function");
      expect(typeof scheduledReminderFork.dispatchForkedReminder).toBe("function");
      expect(typeof asyncInbox.handleWaitRequest).toBe("function");
      expect(typeof userMessage.submitMessage).toBe("function");

      // Subscribe to live ServerLifecycleEvents to verify production notifier wiring.
      const observedLifecycle = yield* Queue.unbounded<ServerLifecycleStreamEvent>();
      const lifecycleSubFiber = yield* lifecycleEvents.stream.pipe(
        Stream.runForEach((event) => Queue.offer(observedLifecycle, event)),
        Effect.forkIn(scope, { startImmediately: true }),
      );

      // Seed a project + normal thread with an active run in SQLite.
      const now = DateTime.makeUnsafe("2026-12-23T12:00:00.000Z");
      const projectId = ProjectId.make("project:wave2-smoke");
      const threadId = ThreadId.make("thread:wave2-smoke-parent");
      const activeRunId = RunId.make("run:wave2-smoke-active");
      const modelSelection: ModelSelection = {
        instanceId: ProviderInstanceId.make("antigravity"),
        model: "gemini-3-pro",
      };

      yield* projectStore.apply({
        sequence: 0,
        eventId: EventId.make(`seed:${projectId}`),
        aggregateKind: "project",
        aggregateId: projectId,
        occurredAt: "2026-12-23T12:00:00.000Z",
        commandId: null,
        causationEventId: null,
        correlationId: null,
        metadata: {},
        type: "project.created",
        payload: {
          projectId,
          title: "Wave 2 Smoke Project",
          workspaceRoot: process.cwd(),
          defaultModelSelection: modelSelection,
          scripts: [],
          createdAt: "2026-12-23T12:00:00.000Z",
          updatedAt: "2026-12-23T12:00:00.000Z",
        },
      });

      const baseShell = McpToolAccessTestkit.liveThreadShell(threadId);
      const seededThread = {
        ...McpToolAccessTestkit.idleThreadProjection(baseShell).thread,
        projectId,
        title: "Wave 2 Smoke Thread",
        providerInstanceId: modelSelection.instanceId,
        modelSelection,
        createdAt: now,
        updatedAt: now,
      };
      const activeRun: OrchestrationV2Run = {
        id: activeRunId,
        threadId,
        ordinal: PositiveInt.make(1),
        providerInstanceId: modelSelection.instanceId,
        modelSelection,
        providerThreadId: null,
        userMessageId: MessageId.make("msg:smoke-user-1"),
        rootNodeId: null,
        activeAttemptId: null,
        status: "running",
        requestedAt: now,
        startedAt: now,
        completedAt: null,
        checkpointId: null,
        contextHandoffId: null,
      };

      yield* eventSink.write({
        events: [
          {
            id: EventId.make("evt:smoke-thread-created"),
            type: "thread.created",
            threadId,
            occurredAt: now,
            payload: seededThread,
          },
          {
            id: EventId.make("evt:smoke-run-created"),
            type: "run.created",
            threadId,
            runId: activeRunId,
            occurredAt: now,
            payload: activeRun,
          },
        ],
      });

      // 2. Verify UserMessageService -> ServerLifecycleEvents forwarding in layerProduction.
      const sentUserMessage = yield* userMessage.submitMessage({
        threadId,
        threadTitle: "Wave 2 Smoke Thread",
        kind: "status_update",
        executiveSummary: "Production layer wiring check passed.",
        mainAchievement: "Verified server lifecycle notification delivery.",
      });
      expect(sentUserMessage.status).toBe("sent");

      // 3. Verify ForkCacheMonitor -> ServerLifecycleEvents forwarding in layerProduction.
      const forkedThreadId = ThreadId.make("thread:wave2-smoke-fork");
      const forkedRunId = RunId.make("run:wave2-smoke-fork-1");
      yield* forkCacheMonitor.registerFork({
        forkThreadId: forkedThreadId,
        parentThreadId: threadId,
        forkKind: "side_chat",
        preferredAccount: "acct-alpha",
        parentContextTokens: 20_000,
        driver: ProviderDriverKind.make("antigravity"),
      });
      const evalRecord = yield* forkCacheMonitor.evaluateForkRun({
        forkThreadId: forkedThreadId,
        forkRunId: forkedRunId,
        parentThreadId: threadId,
        forkKind: "side_chat",
        driver: ProviderDriverKind.make("antigravity"),
        providerInstanceId: ProviderInstanceId.make("antigravity"),
        model: "gemini-3-pro",
        preferredAccount: "acct-alpha",
        servedAccount: "acct-alpha",
        resolutionStrategy: "native_fork",
        parentContextTokens: 20_000,
        usage: {
          inputTokens: 20_000,
          cachedInputTokens: 0,
          cacheCreationTokens: 0,
          localCommand: false,
          usageAvailable: true,
          usageSource: "turnTokenUsage",
        },
        runStatus: "completed",
      });
      expect(evalRecord?.outcome).toBe("cache_miss");

      const firstEvent = yield* Queue.take(observedLifecycle);
      const secondEvent = yield* Queue.take(observedLifecycle);
      const eventTypes = [firstEvent.type, secondEvent.type].toSorted();
      expect(eventTypes).toEqual(["forkCacheMiss", "userMessage"]);

      // 4. Verify live /mcp tool visibility for normal thread, outside client, verifier fork, and reminder fork.
      const normalIssued = yield* sessionRegistry.issue({
        threadId,
        providerInstanceId: ProviderInstanceId.make("antigravity"),
        capabilities: new Set(["orchestration"]),
      });
      const normalToken = normalIssued.config.authorizationHeader.slice("Bearer ".length);

      const normalListResp = yield* mcpRpc(httpClient, {
        token: normalToken,
        method: "tools/list",
      });
      expect(normalListResp.status).toBe(200);
      const normalTools = (normalListResp.body.result?.tools ?? []) as ReadonlyArray<{
        readonly name: string;
        readonly inputSchema?: {
          readonly properties?: Record<string, { readonly enum?: ReadonlyArray<string> }>;
        };
      }>;
      const normalToolNames = normalTools.map((tool) => tool.name);

      for (const expectedCallerTool of [
        "t3_thread_fork_self",
        "t3_message_user",
        "t3_message_user_edit",
        "t3_mailbox",
        "t3_city",
        "t3_mailbox_receive",
        "t3_thread_set_project",
      ]) {
        expect(normalToolNames).toContain(expectedCallerTool);
      }
      expect(normalToolNames).not.toContain("t3_mailbox_instruct");
      expect(normalToolNames).not.toContain("t3_mailbox_triage");
      const mailboxToolSchema = normalTools.find((tool) => tool.name === "t3_mailbox");
      expect(mailboxToolSchema?.inputSchema?.properties?.action?.enum).not.toContain("send");
      const cityToolSchema = normalTools.find((tool) => tool.name === "t3_city");
      expect(cityToolSchema?.inputSchema?.properties?.action?.enum).not.toContain("fork_loop");
      for (const hiddenTool of [
        ...TURN_COMPLETION_VERIFIER_TOOL_NAMES,
        ...SCHEDULED_REMINDER_TOOL_NAMES,
        "t3_mailbox_triage",
      ]) {
        expect(normalToolNames).not.toContain(hiddenTool);
      }

      // Deferred-proxy tool_search must also hide verifier, reminder, and postbox triage tools from normal threads.
      const searchResp = yield* mcpRpc(httpClient, {
        token: normalToken,
        method: "tools/call",
        exposure: "deferred-proxy",
        params: {
          name: "tool_search",
          arguments: { query: "verifier done reminder notify human mailbox triage" },
        },
      });
      expect(searchResp.status).toBe(200);
      const searchedNames = (
        (
          (searchResp.body.result?.structuredContent ?? {}) as {
            readonly tools?: ReadonlyArray<{ readonly name: string }>;
          }
        ).tools ?? []
      ).map((tool) => tool.name);
      for (const hiddenTool of [
        ...TURN_COMPLETION_VERIFIER_TOOL_NAMES,
        ...SCHEDULED_REMINDER_TOOL_NAMES,
        "t3_mailbox_triage",
      ]) {
        expect(searchedNames).not.toContain(hiddenTool);
      }

      // Outside OAuth client must NOT see verifier, reminder, triage, or thread-only Wave 2 tools.
      const outsideListResp = yield* mcpRpc(httpClient, {
        token: OUTSIDE_CLIENT_TOKEN,
        method: "tools/list",
      });
      expect(outsideListResp.status).toBe(200);
      const outsideToolNames = (
        (outsideListResp.body.result?.tools ?? []) as ReadonlyArray<{ readonly name: string }>
      ).map((tool) => tool.name);
      for (const hiddenFromOutside of [
        ...TURN_COMPLETION_VERIFIER_TOOL_NAMES,
        ...SCHEDULED_REMINDER_TOOL_NAMES,
        "t3_mailbox_triage",
        "t3_mailbox",
        "t3_city",
        "t3_thread_compact",
        "t3_thread_fork_handoff",
        "t3_thread_fork_self",
        "t3_message_user",
        "t3_message_user_edit",
        "t3_mailbox_receive",
        "t3_thread_set_project",
      ]) {
        expect(outsideToolNames).not.toContain(hiddenFromOutside);
      }

      // Trigger a real ScheduledReminderFork session via the production service and verify
      // its fork thread eagerly sees t3_reminder_* tools under deferred-proxy (and hides t3_verifier_*).
      const reminderTask: ScheduledTask = {
        id: ScheduledTaskId.make("task:wave2-smoke-reminder"),
        title: TrimmedNonEmptyString.make("Smoke reminder"),
        prompt: TrimmedNonEmptyString.make("Check deployment status"),
        projectId,
        threadId,
        threadMode: "continue",
        sendMode: "auto",
        schedule: { type: "once", runAt: IsoDateTime.make("2026-12-23T12:05:00.000Z") },
        workspaceStrategy: { type: "root" },
        runtimeMode: "full-access",
        interactionMode: "default",
        enabled: true,
        nextRunAt: IsoDateTime.make("2026-12-23T12:05:00.000Z"),
        lastRunAt: null,
        lastRunStatus: "never",
        lastRunError: null,
        runCount: 0,
        createdAt: IsoDateTime.make("2026-12-23T12:00:00.000Z"),
        updatedAt: IsoDateTime.make("2026-12-23T12:00:00.000Z"),
        createdBy: "agent",
        creationSource: "mcp",
        modelSelection,
      };
      const forkedReminder = yield* scheduledReminderFork.dispatchForkedReminder({
        task: reminderTask,
        parentThreadId: threadId,
        prompt: "Check deployment status",
        fireKey: "fire-smoke-1",
        commandId: CommandId.make("cmd:smoke-reminder-1"),
        messageId: MessageId.make("msg:smoke-reminder-1"),
      });
      expect(forkedReminder._tag).toBe("forked");
      if (forkedReminder._tag === "forked") {
        const reminderIssued = yield* sessionRegistry.issue({
          threadId: forkedReminder.forkThreadId,
          providerInstanceId: ProviderInstanceId.make("antigravity"),
          capabilities: new Set(["orchestration"]),
        });
        const reminderToken = reminderIssued.config.authorizationHeader.slice("Bearer ".length);
        const reminderListResp = yield* mcpRpc(httpClient, {
          token: reminderToken,
          method: "tools/list",
          exposure: "deferred-proxy",
        });
        expect(reminderListResp.status).toBe(200);
        const reminderToolNames = (
          (reminderListResp.body.result?.tools ?? []) as ReadonlyArray<{ readonly name: string }>
        ).map((tool) => tool.name);
        for (const reminderTool of SCHEDULED_REMINDER_TOOL_NAMES) {
          expect(reminderToolNames).toContain(reminderTool);
        }
        for (const verifierTool of TURN_COMPLETION_VERIFIER_TOOL_NAMES) {
          expect(reminderToolNames).not.toContain(verifierTool);
        }
        // Clean up reminder fork session so no pending state remains.
        yield* scheduledReminderFork.cancelForksForTask(reminderTask.id);
      }

      // Trigger a real TurnCompletionVerifier session on a completed parent thread and verify
      // its verifier fork eagerly sees t3_verifier_* under deferred-proxy (and hides t3_reminder_*).
      const completedParentThreadId = ThreadId.make("thread:wave2-smoke-verifier-parent");
      const completedRunId = RunId.make("run:wave2-smoke-completed");
      const completedProviderThreadId = ProviderThreadId.make("pt:wave2-smoke-verifier-parent");
      const completedRun: OrchestrationV2Run = {
        id: completedRunId,
        threadId: completedParentThreadId,
        ordinal: PositiveInt.make(1),
        providerInstanceId: modelSelection.instanceId,
        modelSelection,
        providerThreadId: completedProviderThreadId,
        userMessageId: MessageId.make("msg:smoke-verifier-user-1"),
        rootNodeId: null,
        activeAttemptId: null,
        status: "completed",
        requestedAt: now,
        startedAt: now,
        completedAt: now,
        checkpointId: null,
        contextHandoffId: null,
      };
      yield* eventSink.write({
        events: [
          {
            id: EventId.make("evt:smoke-verifier-parent-created"),
            type: "thread.created",
            threadId: completedParentThreadId,
            occurredAt: now,
            payload: {
              ...McpToolAccessTestkit.idleThreadProjection(
                McpToolAccessTestkit.liveThreadShell(completedParentThreadId),
              ).thread,
              projectId,
              title: "Wave 2 Verifier Parent",
              providerInstanceId: modelSelection.instanceId,
              modelSelection,
              activeProviderThreadId: completedProviderThreadId,
              createdAt: now,
              updatedAt: now,
            },
          },
          {
            id: EventId.make("evt:smoke-verifier-provider-thread"),
            type: "provider-thread.updated",
            threadId: completedParentThreadId,
            occurredAt: now,
            payload: {
              id: completedProviderThreadId,
              appThreadId: completedParentThreadId,
              ownerNodeId: null,
              providerInstanceId: modelSelection.instanceId,
              driver: antigravityDriver,
              providerSessionId: ProviderSessionId.make("ps:wave2-smoke-verifier-parent"),
              status: "idle",
              nativeThreadRef: {
                driver: antigravityDriver,
                nativeId: "native:wave2-smoke-verifier-parent",
                strength: "strong",
              },
              nativeConversationHeadRef: null,
              handoffIds: [],
              forkedFrom: null,
              firstRunOrdinal: PositiveInt.make(1),
              lastRunOrdinal: PositiveInt.make(1),
              createdAt: now,
              updatedAt: now,
            },
          },
          {
            id: EventId.make("evt:smoke-verifier-run-created"),
            type: "run.created",
            threadId: completedParentThreadId,
            runId: completedRunId,
            occurredAt: now,
            payload: completedRun,
          },
          {
            id: EventId.make("evt:smoke-verifier-user-msg"),
            type: "message.updated",
            threadId: completedParentThreadId,
            runId: completedRunId,
            occurredAt: now,
            payload: {
              id: MessageId.make("msg:smoke-verifier-user-1"),
              threadId: completedParentThreadId,
              runId: completedRunId,
              nodeId: null,
              role: "user",
              text: "Finish all steps and verify everything.",
              attachments: [],
              streaming: false,
              createdBy: "user",
              creationSource: "web",
              createdAt: now,
              updatedAt: now,
            },
          },
          {
            id: EventId.make("evt:smoke-verifier-assistant-msg"),
            type: "message.updated",
            threadId: completedParentThreadId,
            runId: completedRunId,
            occurredAt: now,
            payload: {
              id: MessageId.make("msg:smoke-verifier-assistant-1"),
              threadId: completedParentThreadId,
              runId: completedRunId,
              nodeId: null,
              role: "assistant",
              text: "Done.",
              attachments: [],
              streaming: false,
              createdBy: "agent",
              creationSource: "provider",
              createdAt: now,
              updatedAt: now,
            },
          },
        ],
      });
      yield* verifier.handleEvent({
        id: EventId.make("evt:smoke-verifier-run-updated"),
        type: "run.updated",
        threadId: completedParentThreadId,
        runId: completedRunId,
        occurredAt: now,
        payload: completedRun,
      });
      const expectedVerifierThreadId = ThreadId.make(
        `${TURN_COMPLETION_VERIFIER_THREAD_ID_PREFIX}${completedParentThreadId}:${completedRunId}`,
      );
      const verifierSession = yield* verifier.getVerifierSession(expectedVerifierThreadId);
      expect(verifierSession?.outcome).toBe("active");

      const verifierIssued = yield* sessionRegistry.issue({
        threadId: expectedVerifierThreadId,
        providerInstanceId: ProviderInstanceId.make("antigravity"),
        capabilities: new Set(["orchestration"]),
      });
      const verifierToken = verifierIssued.config.authorizationHeader.slice("Bearer ".length);
      const verifierListResp = yield* mcpRpc(httpClient, {
        token: verifierToken,
        method: "tools/list",
        exposure: "deferred-proxy",
      });
      expect(verifierListResp.status).toBe(200);
      const verifierToolNames = (
        (verifierListResp.body.result?.tools ?? []) as ReadonlyArray<{ readonly name: string }>
      ).map((tool) => tool.name);
      for (const verifierTool of TURN_COMPLETION_VERIFIER_TOOL_NAMES) {
        expect(verifierToolNames).toContain(verifierTool);
      }
      for (const reminderTool of SCHEDULED_REMINDER_TOOL_NAMES) {
        expect(verifierToolNames).not.toContain(reminderTool);
      }

      // 5. Verify GET /api/internal/async-inbox/wait + t3_mailbox_receive live port resolution.
      const missingParams = yield* httpClient.get(AsyncInboxService.ASYNC_INBOX_WAIT_PATH);
      expect(missingParams.status).toBe(400);
      expect(yield* missingParams.json).toMatchObject({
        status: "error",
        error: "missing_parameters",
      });

      const invalidToken = yield* httpClient.get(
        `${AsyncInboxService.ASYNC_INBOX_WAIT_PATH}?threadId=${encodeURIComponent(threadId)}&token=invalid-token`,
      );
      expect(invalidToken.status).toBe(401);
      expect(yield* invalidToken.json).toMatchObject({
        status: "error",
        error: "invalid_token",
      });

      // Call t3_mailbox_receive({ action: "listen" }) over live /mcp and verify waitUrl uses
      // the real bound ephemeral HTTP port (NOT :0 from ServerConfig.port).
      const receiveResp = yield* mcpRpc(httpClient, {
        token: normalToken,
        method: "tools/call",
        params: {
          name: "t3_mailbox_receive",
          arguments: { action: "listen" },
        },
      });
      expect(receiveResp.status).toBe(200);
      const receiveStructured = receiveResp.body.result?.structuredContent as {
        readonly nonBlocking: boolean;
        readonly listener: {
          readonly waitUrl: string;
          readonly listenerId: string;
          readonly runId: string;
        } | null;
      };
      expect(receiveStructured.nonBlocking).toBe(true);
      expect(receiveStructured.listener).not.toBeNull();
      const mintedUrl = new URL(receiveStructured.listener!.waitUrl);
      expect(Number(mintedUrl.port)).toBeGreaterThan(0);

      // Open the live HTTP long-poll first (so the listener is verified active), then enqueue a
      // message into the shared broker and verify the live HTTP long-poll receives it immediately.
      const waitFiber = yield* httpClient
        .get(`${mintedUrl.pathname}${mintedUrl.search}`)
        .pipe(Effect.forkChild);
      yield* asyncInbox.awaitVerifiedListenerState(threadId, true, activeRunId);

      const enqueued = yield* asyncInbox.enqueueIncomingMessage({
        deliveryId: MailboxDeliveryId.make("delivery:smoke-inbox-1"),
        messageId: MailboxMessageId.make("msg:smoke-inbox-1"),
        postboxId: PostboxId.make("postbox:smoke"),
        sourceKind: "mailbox",
        fromThreadId: null,
        fromLabel: "Smoke Sender",
        fromLink: null,
        externalSource: "smoke-test",
        toThreadId: threadId,
        subject: "Ping",
        compactSummary: "Smoke check ping.",
        message: "Hello from production wiring smoke test",
        triageAction: "forward",
        urgent: false,
        onSteerFallback: () => Effect.void,
      });
      expect(enqueued.mode).toBe("async_inbox");

      const liveWaitResp = yield* Fiber.join(waitFiber);
      expect(liveWaitResp.status).toBe(200);
      expect(yield* liveWaitResp.json).toMatchObject({
        status: "messages",
        threadId,
        runId: activeRunId,
        messages: [
          expect.objectContaining({
            subject: "Ping",
            compactSummary: "Smoke check ping.",
            body: "Hello from production wiring smoke test",
            fromLabel: "Smoke Sender",
          }),
        ],
      });

      // 5b. Verify production layer wiring gives OrchestratorMcpService live AgentCityService
      //     (NOT Option.none()): t3_thread_send to a thread with an enabled Postbox returns
      //     immediately with runId: null, delivery: "queued" and persists a mailbox message row!
      const cityStore = Context.get(ctx, AgentCityStore.AgentCityStore);
      const postboxBaseThreadId = ThreadId.make("postbox-base:wave2-smoke");
      const senderThreadId = ThreadId.make("thread:wave2-smoke-sender");
      const senderRunId = RunId.make("run:wave2-smoke-sender-active");
      yield* eventSink.write({
        events: [
          {
            id: EventId.make("evt:smoke-postbox-base-created"),
            type: "thread.created",
            threadId: postboxBaseThreadId,
            occurredAt: now,
            payload: {
              ...seededThread,
              id: postboxBaseThreadId,
              title: "[postbox]",
              interactionMode: "plan",
              lineage: {
                rootThreadId: threadId,
                parentThreadId: threadId,
                relationshipToParent: "subagent",
              },
            },
          },
          {
            id: EventId.make("evt:smoke-sender-created"),
            type: "thread.created",
            threadId: senderThreadId,
            occurredAt: now,
            payload: {
              ...seededThread,
              id: senderThreadId,
              title: "Wave 2 Smoke Sender",
              lineage: {
                rootThreadId: senderThreadId,
                parentThreadId: null,
                relationshipToParent: null,
              },
            },
          },
          {
            id: EventId.make("evt:smoke-sender-run-created"),
            type: "run.created",
            threadId: senderThreadId,
            runId: senderRunId,
            occurredAt: now,
            payload: {
              ...activeRun,
              id: senderRunId,
              threadId: senderThreadId,
            },
          },
        ],
      });
      const smokePostboxId = PostboxId.make("postbox:wave2-smoke-wiring");
      yield* cityStore.upsertMailbox({
        postboxId: smokePostboxId,
        ownerThreadId: threadId,
        baseThreadId: postboxBaseThreadId,
        cityId: null,
        harness: null,
        modelSelection,
        fallbackChain: [],
        activeFallbackIndex: NonNegativeInt.make(0),
        baseForkRunId: null,
        additionalInstructions: [],
        enabled: true,
        now: IsoDateTime.make("2026-12-23T12:00:00.000Z"),
      });
      const senderIssued = yield* sessionRegistry.issue({
        threadId: senderThreadId,
        providerInstanceId: ProviderInstanceId.make("antigravity"),
        capabilities: new Set(["orchestration"]),
      });
      const senderToken = senderIssued.config.authorizationHeader.slice("Bearer ".length);
      const sendToPostboxResp = yield* mcpRpc(httpClient, {
        token: senderToken,
        method: "tools/call",
        params: {
          name: "t3_thread_send",
          arguments: {
            threadId,
            message: "Production wiring postbox message",
            clientRequestId: "wave2-postbox-wiring-1",
          },
        },
      });
      expect(sendToPostboxResp.status).toBe(200);
      expect(sendToPostboxResp.body.result?.isError).not.toBe(true);
      const sendStructured = sendToPostboxResp.body.result?.structuredContent as {
        readonly threadId: string;
        readonly messageId: string;
        readonly runId: string | null;
        readonly status: string;
        readonly delivery: string;
      };
      expect(sendStructured.threadId).toBe(threadId);
      expect(sendStructured.runId).toBeNull();
      expect(sendStructured.status).toBe("queued");
      expect(sendStructured.delivery).toBe("queued");
      const persistedMailboxMessages = yield* cityStore.listMailboxMessages({
        postboxId: smokePostboxId,
      });
      expect(persistedMailboxMessages).toHaveLength(1);
      expect(persistedMailboxMessages[0]?.rawBody).toBe("Production wiring postbox message");

      // Active postbox triage fork threads MUST eagerly see `t3_mailbox_triage` under deferred-proxy
      // (while still hiding verifier and reminder tools). Use a dedicated row so the async triage
      // fiber spawned for `sendToPostboxResp` cannot race and flip its status before `tools/list`.
      const activeTriageForkId = ThreadId.make("postbox-triage:wave2-smoke-active-triage");
      const activeTriageMessageId = MailboxMessageId.make("mail:wave2-smoke-active-triage");
      yield* cityStore.insertMailboxMessage({
        id: activeTriageMessageId,
        postboxId: smokePostboxId,
        cityId: null,
        fromThreadId: senderThreadId,
        toThreadId: threadId,
        subject: "Active triage scope check",
        rawBody: "Verify t3_mailbox_triage visibility for active triage forks.",
        createdAt: IsoDateTime.make("2026-12-23T12:00:01.000Z"),
      });
      yield* cityStore.markMailboxProcessing({
        id: activeTriageMessageId,
        triageForkThreadId: activeTriageForkId,
        now: IsoDateTime.make("2026-12-23T12:00:01.000Z"),
      });
      const triageIssued = yield* sessionRegistry.issue({
        threadId: activeTriageForkId,
        providerInstanceId: ProviderInstanceId.make("antigravity"),
        capabilities: new Set(["orchestration"]),
      });
      const triageToken = triageIssued.config.authorizationHeader.slice("Bearer ".length);
      const triageListResp = yield* mcpRpc(httpClient, {
        token: triageToken,
        method: "tools/list",
        exposure: "deferred-proxy",
      });
      expect(triageListResp.status).toBe(200);
      const triageToolNames = (
        (triageListResp.body.result?.tools ?? []) as ReadonlyArray<{ readonly name: string }>
      ).map((tool) => tool.name);
      expect(triageToolNames).toContain("t3_mailbox_triage");
      for (const otherScopedTool of [
        ...TURN_COMPLETION_VERIFIER_TOOL_NAMES,
        ...SCHEDULED_REMINDER_TOOL_NAMES,
      ]) {
        expect(triageToolNames).not.toContain(otherScopedTool);
      }

      // Confirm orchestrator is healthy before teardown.
      const snapshot = yield* orchestrator.getThreadSnapshot(threadId);
      expect(snapshot?.projection.thread.id).toBe(threadId);

      // 6. Verify clean scoped shutdown with zero errors or leaked fibers.
      yield* Fiber.interrupt(lifecycleSubFiber);
      yield* Scope.close(scope, { _tag: "Success", value: undefined } as never);
    }),
);
