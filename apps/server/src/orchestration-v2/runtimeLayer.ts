import {
  AgentCityError,
  type BusyForkPolicyPatch,
  TrimmedNonEmptyString,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as WorktreeBranchSync from "./WorktreeBranchSync.ts";
import * as GuestShareService from "../guest/GuestShareService.ts";
import * as UsageLimitRecoveryWorker from "./UsageLimitRecoveryWorker.ts";
import * as Scheduler from "../scheduling/Scheduler.ts";
import * as ServerLifecycleEvents from "../serverLifecycleEvents.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
import * as OrchestrationCommandReceipts from "../persistence/OrchestrationCommandReceipts.ts";
import * as OrchestrationEventStore from "../persistence/OrchestrationEventStore.ts";
import * as McpAppModelContext from "../mcpApps/McpAppModelContext.ts";
import * as PreviewAgentActivity from "../preview/PreviewAgentActivity.ts";
import * as McpAppRequests from "../mcpApps/McpAppRequests.ts";
import * as McpSignInNotices from "../mcp/McpSignInNotices.ts";
import * as McpSignIn from "../mcpApps/McpSignIn.ts";
import * as ProviderSessionRuntime from "../persistence/ProviderSessionRuntime.ts";
import * as TextGeneration from "../textGeneration/TextGeneration.ts";
import * as ProviderAuthService from "../provider/ProviderAuthService.ts";
import * as ProviderInstallationGate from "../provider/ProviderInstallationGate.ts";
import * as AgentSessionImporter from "../project/AgentSessionImporter.ts";
import * as AgentSessionScanner from "../project/AgentSessionScanner.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as ProjectSetupScriptRunner from "../project/ProjectSetupScriptRunner.ts";
import * as ManagedProjectFolders from "../project/ManagedProjectFolders.ts";
import * as ThreadWorkspaceService from "../project/ThreadWorkspaceService.ts";
import * as BackgroundCompactionService from "./BackgroundCompactionService.ts";
import * as CheckpointCaptureService from "./CheckpointCaptureService.ts";
import * as CheckpointService from "./CheckpointService.ts";
import * as CheckpointRollbackService from "./CheckpointRollbackService.ts";
import * as CommandPolicy from "./CommandPolicy.ts";
import * as CommandReceiptStore from "./CommandReceiptStore.ts";
import * as ContextHandoffService from "./ContextHandoffService.ts";
import * as EffectOutbox from "./EffectOutbox.ts";
import * as DelegateLaunches from "./DelegateLaunches.ts";
import * as EffectWorker from "./EffectWorker.ts";
import * as EventSink from "./EventSink.ts";
import * as ThreadViewers from "./ThreadViewers.ts";
import * as EventStore from "./EventStore.ts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as LegacyV1ThreadImporter from "./legacy/LegacyV1ThreadImporter.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProjectionMaintenance from "./ProjectionMaintenance.ts";
import * as ProjectStore from "./ProjectStore.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";
import * as ProviderContinuationService from "./ProviderContinuationService.ts";
import * as ThreadTitleRegenerationService from "./ThreadTitleRegenerationService.ts";
import * as TurnCompletionVerifierService from "./TurnCompletionVerifierService.ts";
import * as SelfForkService from "./SelfForkService.ts";
import * as SideChatCacheForkService from "./SideChatCacheForkService.ts";
import * as ProviderEventIngestor from "./ProviderEventIngestor.ts";
import * as ThreadCommandExecutor from "./ThreadCommandExecutor.ts";
import * as ProviderSessionManager from "./ProviderSessionManager.ts";
import * as CommandOutputHub from "./CommandOutputHub.ts";
import * as ProviderRuntimeRecoveryService from "./ProviderRuntimeRecoveryService.ts";
import * as ProviderSwitchService from "./ProviderSwitchService.ts";
import * as ProviderTurnControlService from "./ProviderTurnControlService.ts";
import * as ProviderTurnStartService from "./ProviderTurnStartService.ts";
import { layerThreadWorktreeRestore } from "../workspace/restoreMissingWorktree.ts";
import * as RunExecutionService from "./RunExecutionService.ts";
import * as RunFinalizationService from "./RunFinalizationService.ts";
import * as ResourceCleanupService from "./ResourceCleanupService.ts";
import * as RuntimePolicy from "./RuntimePolicy.ts";
import * as RuntimeRequestService from "./RuntimeRequestService.ts";
import * as ThreadManagementService from "./ThreadManagementService.ts";
import * as PeerLinks from "../peer/PeerLinks.ts";
import * as ProcessRunner from "../processRunner.ts";
import * as PeerMcpClient from "../peer/PeerMcpClient.ts";
import * as WorkflowRuntime from "../workflows/WorkflowRuntime.ts";
import * as AgentCityStore from "../agentCity/AgentCityStore.ts";
import * as AsyncInboxService from "../agentCity/AsyncInboxService.ts";
import * as ThreadCompactService from "../agentCity/ThreadCompactService.ts";
import * as AgentCityService from "../agentCity/AgentCityService.ts";
import * as ForkCacheMonitor from "../agentCity/ForkCacheMonitor.ts";
import * as CachePreservingForkService from "../agentCity/CachePreservingForkService.ts";
import * as UserMessageService from "../userMessage/UserMessageService.ts";
import * as ThreadIssueService from "./ThreadIssueService.ts";
import * as ThreadImportService from "./ThreadImportService.ts";
import * as ThreadLaunchService from "./ThreadLaunchService.ts";
import * as ThreadForkService from "./ThreadForkService.ts";
import * as TurnItemPositionStore from "./TurnItemPositionStore.ts";
import * as ScheduledTaskService from "../scheduledTasks/ScheduledTaskService.ts";
import * as ScheduledReminderForkService from "../scheduledTasks/ScheduledReminderForkService.ts";
import * as SecretRequests from "../secrets/SecretRequests.ts";
import * as FeedbackStore from "../feedback/FeedbackStore.ts";
import * as WorkspaceFolders from "../workspace/WorkspaceFolders.ts";
import * as AgentSourceControlEnvironment from "../sourceControl/AgentSourceControlEnvironment.ts";
import * as TaskFolderStore from "../workspace/TaskFolderStore.ts";

export const layerEventInfrastructure = Layer.mergeAll(
  OrchestrationEventStore.layer,
  OrchestrationCommandReceipts.layer,
);

const layerWorkspaceFoldersProvided = WorkspaceFolders.layer.pipe(
  Layer.provide(Layer.mergeAll(ProjectStore.layer, TaskFolderStore.layer, GitVcsDriver.layer)),
);

const layerRuntimePolicyProvided = RuntimePolicy.layerFromProjectStore.pipe(
  Layer.provide(layerWorkspaceFoldersProvided),
  Layer.provide(AgentSourceControlEnvironment.layer),
  Layer.provide(ProjectStore.layer),
);

const layerEventStoreProvided = EventStore.layerFromOrchestrationEventStore.pipe(
  Layer.provide(layerEventInfrastructure),
);
const layerCommandReceiptStoreProvided = CommandReceiptStore.layerFromApplicationReceipts.pipe(
  Layer.provide(layerEventInfrastructure),
);

const layerStores = Layer.mergeAll(
  layerEventInfrastructure,
  layerEventStoreProvided,
  ProjectStore.layer,
  layerCommandReceiptStoreProvided,
  EffectOutbox.layer,
  TurnItemPositionStore.layer,
);

// The server provides this same layer to thread subscriptions; memoized, they share one registry.
export const layerEventSink = EventSink.layerFromStores.pipe(
  Layer.provide(Layer.mergeAll(layerStores, ProjectionStore.layer, ThreadViewers.layer)),
);
const layerProjectionMaintenanceProvided = ProjectionMaintenance.layer.pipe(
  Layer.provide(layerStores),
);
const layerLegacyV1ThreadImporterProvided = LegacyV1ThreadImporter.layer.pipe(
  Layer.provide(layerEventSink),
);

export const layerProjectService = ProjectService.layer.pipe(
  Layer.provide(
    Layer.mergeAll(
      ProjectStore.layer,
      ProjectionStore.layer,
      layerEventSink,
      IdAllocator.layer,
      layerLegacyV1ThreadImporterProvided,
    ),
  ),
);

const layerProviderEventIngestorProvided = ProviderEventIngestor.layer.pipe(
  Layer.provide(
    Layer.mergeAll(
      layerEventSink,
      IdAllocator.layer,
      ThreadCommandExecutor.layer,
      GitVcsDriver.layer,
    ),
  ),
);

const layerCheckpointServiceProvided = CheckpointService.layer.pipe(
  Layer.provide(Layer.merge(IdAllocator.layer, layerWorkspaceFoldersProvided)),
);
const layerContextHandoffServiceProvided = ContextHandoffService.layer.pipe(
  Layer.provide(IdAllocator.layer),
);

const layerProviderSessionManagerProvided = ProviderSessionManager.layer.pipe(
  Layer.provide(
    Layer.mergeAll(
      layerEventSink,
      IdAllocator.layer,
      layerProviderEventIngestorProvided,
      ProviderInstallationGate.layer,
      ThreadCommandExecutor.layer,
      ThreadViewers.layer,
    ),
  ),
);

const layerProviderAuthServiceProvided = ProviderAuthService.layer.pipe(
  Layer.provide(layerProviderSessionManagerProvided),
);

const layerRunExecutionServiceProvided = RunExecutionService.layer.pipe(
  Layer.provide(
    Layer.mergeAll(
      DelegateLaunches.layer,
      McpAppModelContext.layer,
      PreviewAgentActivity.layer,
      layerCheckpointServiceProvided,
      layerEventSink,
      ThreadViewers.layer,
      IdAllocator.layer,
      layerProviderEventIngestorProvided,
      TurnItemPositionStore.layer,
      ThreadCommandExecutor.layer,
    ),
  ),
);

const layerProviderTurnStartServiceProvided = ProviderTurnStartService.layer.pipe(
  Layer.provide(
    Layer.mergeAll(
      DelegateLaunches.layer,
      BackgroundCompactionService.layer,
      layerContextHandoffServiceProvided,
      layerEventSink,
      IdAllocator.layer,
      ProjectStore.layer,
      layerProviderSessionManagerProvided,
      layerProviderAuthServiceProvided,
      layerRunExecutionServiceProvided,
      TurnItemPositionStore.layer,
    ),
  ),
);

const layerProviderTurnControlServiceProvided = ProviderTurnControlService.layer.pipe(
  Layer.provide(
    Layer.mergeAll(layerEventSink, McpAppModelContext.layer, layerProviderSessionManagerProvided),
  ),
);
const layerRuntimeRequestServiceProvided = RuntimeRequestService.layer.pipe(
  Layer.provide(layerProviderSessionManagerProvided),
);
const layerCheckpointRollbackServiceProvided = CheckpointRollbackService.layer.pipe(
  Layer.provide(
    Layer.mergeAll(
      ProjectStore.layer,
      layerCheckpointServiceProvided,
      layerEventSink,
      IdAllocator.layer,
      layerProviderSessionManagerProvided,
      ThreadCommandExecutor.layer,
    ),
  ),
);
const layerCheckpointCaptureServiceProvided = CheckpointCaptureService.layer.pipe(
  Layer.provide(
    Layer.mergeAll(
      layerCheckpointServiceProvided,
      layerEventSink,
      IdAllocator.layer,
      ThreadCommandExecutor.layer,
    ),
  ),
);
const layerRunFinalizationServiceProvided = RunFinalizationService.layer.pipe(
  Layer.provide(layerCheckpointCaptureServiceProvided),
);

const layerOrchestratorProvided = Orchestrator.layer.pipe(
  Layer.provide(
    Layer.mergeAll(
      BackgroundCompactionService.layer,
      layerCheckpointServiceProvided,
      CommandPolicy.layer,
      layerStores,
      layerEventSink,
      layerCommandReceiptStoreProvided,
      layerContextHandoffServiceProvided,
      IdAllocator.layer,
      ProjectStore.layer,
      TaskFolderStore.layer,
      layerProviderEventIngestorProvided,
      layerProviderSessionManagerProvided,
      ProviderSwitchService.layer,
      layerRunExecutionServiceProvided,
      ThreadForkService.layer,
    ),
  ),
);

// One scanner serves the wizard's scan and imports, so imports can reuse its candidates.
const layerAgentSessionScannerProvided = AgentSessionScanner.layer.pipe(
  Layer.provide(ProviderSessionRuntime.layer),
);
const layerAgentSessionImporterProvided = AgentSessionImporter.layer.pipe(
  Layer.provide(
    Layer.mergeAll(
      layerAgentSessionScannerProvided,
      layerProjectService,
      layerOrchestratorProvided,
      layerEventSink,
      IdAllocator.layer,
      ProviderSessionRuntime.layer,
      ThreadCommandExecutor.layer,
      layerProjectionMaintenanceProvided,
    ),
  ),
);

const layerForkCacheMissNotifier = Layer.effect(
  ForkCacheMonitor.ForkCacheMissNotifier,
  Effect.map(Effect.serviceOption(ServerLifecycleEvents.ServerLifecycleEvents), (lifecycleEvents) =>
    ForkCacheMonitor.ForkCacheMissNotifier.of({
      notify: Effect.fn("ForkCacheMonitor.ForkCacheMissNotifier.notify")((payload) =>
        Option.isSome(lifecycleEvents)
          ? lifecycleEvents.value
              .publish({
                version: 1,
                type: "forkCacheMiss",
                payload,
              })
              .pipe(Effect.asVoid)
          : Effect.void,
      ),
    }),
  ),
);
const layerForkCacheMonitorProvided = ForkCacheMonitor.layer.pipe(
  Layer.provide(Layer.merge(layerOrchestratorProvided, layerForkCacheMissNotifier)),
);
const layerSideChatCacheForkProvided = SideChatCacheForkService.layer.pipe(
  Layer.provide(
    Layer.mergeAll(
      layerOrchestratorProvided,
      layerEventSink,
      IdAllocator.layer,
      layerForkCacheMonitorProvided,
    ),
  ),
);
const layerThreadManagementProvided = ThreadManagementService.layerWithLegacyImporter.pipe(
  Layer.provide(
    Layer.mergeAll(
      layerOrchestratorProvided,
      layerLegacyV1ThreadImporterProvided,
      layerCommandReceiptStoreProvided,
      layerProviderSessionManagerProvided,
      layerEventSink,
      layerSideChatCacheForkProvided,
    ).pipe(Layer.provideMerge(ProjectionStore.layer)),
  ),
);
const layerCachePreservingForkProvided = CachePreservingForkService.layer.pipe(
  Layer.provide(Layer.merge(layerThreadManagementProvided, layerForkCacheMonitorProvided)),
);
const layerMailboxBusyThreadForkHook = Layer.effect(
  AgentCityService.MailboxBusyThreadForkHook,
  Effect.map(CachePreservingForkService.CachePreservingForkService, (cacheFork) => (input) => {
    const busyForkPolicy: BusyForkPolicyPatch | undefined =
      input.busyForkPolicy === undefined
        ? undefined
        : {
            ...(input.busyForkPolicy.defaultStrategy === undefined
              ? {}
              : { defaultStrategy: input.busyForkPolicy.defaultStrategy }),
            ...(input.busyForkPolicy.maxNewTokensForDirectFork === undefined
              ? {}
              : { maxNewTokensForDirectFork: input.busyForkPolicy.maxNewTokensForDirectFork }),
            ...(input.busyForkPolicy.maxActiveTurnAgeMsForDirectFork === undefined
              ? {}
              : {
                  maxActiveTurnAgeMsForDirectFork:
                    input.busyForkPolicy.maxActiveTurnAgeMsForDirectFork,
                }),
          };
    return cacheFork
      .forkPreservingCache({
        threadId: input.sourceThreadId,
        targetThreadId: input.targetThreadId,
        forkKind: "escalate",
        title: TrimmedNonEmptyString.make(input.title),
        ...(input.sideChat === undefined ? {} : { sideChat: input.sideChat }),
        ...(input.busyForkStrategy === undefined
          ? {}
          : { busyForkStrategy: input.busyForkStrategy }),
        ...(busyForkPolicy === undefined || Object.keys(busyForkPolicy).length === 0
          ? {}
          : { busyForkPolicy }),
        createdBy: "system",
        creationSource: "server",
        fallbackOnYieldTimeout: true,
      })
      .pipe(
        Effect.map((result) => ({
          targetThreadId: result.targetThreadId,
          usedCachePreservingFork:
            result.strategy !== "antigravity_yield_timeout_fallback" &&
            result.strategy !== "yield_timeout_fallback" &&
            result.strategy !== "busy_portable_fallback",
        })),
        Effect.mapError(
          (error) =>
            new AgentCityError({
              code: "fork_failed",
              message: `Could not fork busy thread ${input.sourceThreadId} for mailbox escalation: ${error.message}`,
            }),
        ),
      );
  }),
).pipe(Layer.provide(layerCachePreservingForkProvided));
export const layerProjectSetupScriptRunner = ProjectSetupScriptRunner.layer.pipe(
  Layer.provide(layerProjectService),
  // Whether a thread came from a linked environment, which skips setup.
  Layer.provide(ProjectionStore.layer),
);
const layerManagedProjectFoldersProvided = ManagedProjectFolders.layer.pipe(
  Layer.provide(layerProjectService),
);
const layerThreadLaunchProvided = ThreadLaunchService.layer.pipe(
  Layer.provide(
    Layer.mergeAll(
      layerProjectSetupScriptRunner,
      layerManagedProjectFoldersProvided,
      layerThreadManagementProvided,
      layerCommandReceiptStoreProvided,
      layerEventSink,
      IdAllocator.layer,
    ).pipe(Layer.provideMerge(layerProjectService)),
  ),
);
const layerThreadImportProvided = ThreadImportService.layer.pipe(
  Layer.provide(Layer.merge(layerEventSink, layerThreadManagementProvided)),
);
const layerThreadCompactProvided = ThreadCompactService.layer.pipe(
  Layer.provide(Layer.merge(layerThreadManagementProvided, layerCachePreservingForkProvided)),
);
const layerAsyncInboxProvided = AsyncInboxService.layer.pipe(
  Layer.provide(Layer.mergeAll(layerOrchestratorProvided, layerThreadManagementProvided)),
);
const layerUserMessageNotifier = Layer.effect(
  UserMessageService.UserMessageNotifier,
  Effect.map(Effect.serviceOption(ServerLifecycleEvents.ServerLifecycleEvents), (lifecycleEvents) =>
    Option.isSome(lifecycleEvents)
      ? ({
          notify: (record) =>
            lifecycleEvents.value
              .publish({
                version: 1,
                type: "userMessage",
                payload: record,
              })
              .pipe(Effect.asVoid),
        } satisfies UserMessageService.UserMessageNotifierShape)
      : undefined,
  ),
);
const layerUserMessageServiceProvided = UserMessageService.layer.pipe(
  Layer.provide(
    Layer.mergeAll(layerEventSink, layerOrchestratorProvided, layerUserMessageNotifier),
  ),
);
const layerAgentCityProvided = AgentCityService.layer.pipe(
  Layer.provide(
    Layer.mergeAll(
      AgentCityStore.layer,
      layerOrchestratorProvided,
      layerThreadLaunchProvided,
      layerThreadManagementProvided,
      layerThreadCompactProvided,
      layerMailboxBusyThreadForkHook,
      AsyncInboxService.layerMailboxBrokerBridge.pipe(Layer.provide(layerAsyncInboxProvided)),
    ),
  ),
);
const layerWorkflowsProvided = WorkflowRuntime.layer.pipe(
  Layer.provide(
    Layer.mergeAll(
      layerThreadLaunchProvided,
      layerThreadManagementProvided,
      layerThreadCompactProvided,
      layerAgentCityProvided,
      ThreadIssueService.layer.pipe(Layer.provide(layerOrchestratorProvided)),
    ).pipe(Layer.provideMerge(layerProjectService)),
  ),
  // Layers memoize by reference, so these are the links Settings and agents use.
  Layer.provide(PeerMcpClient.layer.pipe(Layer.provideMerge(PeerLinks.layer))),
);
const layerSecretRequestsProvided = SecretRequests.layer.pipe(
  Layer.provide(layerThreadManagementProvided),
);
// Cards are shown from /mcp and answered over WebSocket; one instance serializes both.
const layerFeedbackStoreProvided = FeedbackStore.layer.pipe(
  Layer.provide(layerThreadManagementProvided),
);
const layerScheduledReminderForkProvided = ScheduledReminderForkService.layer.pipe(
  Layer.provide(Layer.merge(layerOrchestratorProvided, layerEventSink)),
);
const layerScheduledTaskProvided = ScheduledTaskService.layer.pipe(
  Layer.provide(
    Layer.mergeAll(
      layerThreadLaunchProvided,
      layerThreadManagementProvided,
      layerManagedProjectFoldersProvided,
      layerSecretRequestsProvided,
      layerScheduledReminderForkProvided,
      ProcessRunner.layer,
    ),
  ),
);
const layerSelfForkProvided = SelfForkService.layer.pipe(Layer.provide(layerOrchestratorProvided));
const layerTurnCompletionVerifierProvided = TurnCompletionVerifierService.layer.pipe(
  Layer.provide(
    Layer.mergeAll(layerOrchestratorProvided, layerScheduledTaskProvided, layerSelfForkProvided),
  ),
);
const layerThreadWorkspaceServiceProvided = ThreadWorkspaceService.layer.pipe(
  Layer.provide(
    Layer.mergeAll(
      layerManagedProjectFoldersProvided,
      layerThreadManagementProvided,
      layerScheduledTaskProvided,
    ).pipe(Layer.provideMerge(layerProjectService)),
  ),
);
const layerProviderContinuationWorkerProvided = ProviderContinuationService.layer.pipe(
  Layer.provide(Layer.merge(layerThreadManagementProvided, IdAllocator.layer)),
);
const layerThreadTitleRegenerationProvided = ThreadTitleRegenerationService.layer.pipe(
  Layer.provide(Layer.merge(layerThreadManagementProvided, ProjectStore.layer)),
);
const layerEffectExecutorProvided = EffectWorker.layerExecutor.pipe(
  Layer.provide(
    Layer.mergeAll(
      layerRunFinalizationServiceProvided,
      layerCheckpointRollbackServiceProvided,
      layerProviderSessionManagerProvided,
      layerProviderTurnControlServiceProvided,
      layerProviderTurnStartServiceProvided,
      layerRuntimeRequestServiceProvided,
      layerThreadTitleRegenerationProvided,
      layerThreadManagementProvided,
      layerProjectionMaintenanceProvided,
    ),
  ),
);
const layerEffectWorkerProvided = EffectWorker.layer.pipe(
  Layer.provide(Layer.merge(layerStores, layerEffectExecutorProvided)),
);
const layerProviderRuntimeRecoveryProvided = ProviderRuntimeRecoveryService.layer.pipe(
  Layer.provide(
    Layer.mergeAll(
      DelegateLaunches.layer,
      layerEffectWorkerProvided,
      layerStores,
      layerEventSink,
      IdAllocator.layer,
    ),
  ),
);

const layerMcpAppRequestsProvided = McpAppRequests.layer.pipe(
  Layer.provide(
    Layer.mergeAll(
      McpAppModelContext.layer,
      layerOrchestratorProvided,
      layerThreadManagementProvided,
      layerProviderSessionManagerProvided,
    ),
  ),
);

const layerMcpSignInProvided = McpSignIn.layer.pipe(
  Layer.provide(
    Layer.mergeAll(
      layerThreadManagementProvided,
      layerProviderSessionManagerProvided,
      McpSignInNotices.layer.pipe(Layer.provide(Layer.merge(layerEventSink, IdAllocator.layer))),
    ),
  ),
);

/**
 * The orchestration graph over the services it reads and drives but does not own: provider
 * adapters and their continuation queue, runtime policy, projections, command output, text
 * generation, and worktree restore.
 * Production provides them with `layerLeaves`; tests provide their own, so both run this graph.
 */
export const layerCore = Layer.mergeAll(
  DelegateLaunches.layer,
  BackgroundCompactionService.layer,
  layerOrchestratorProvided,
  layerMcpAppRequestsProvided,
  layerMcpSignInProvided,
  layerThreadManagementProvided,
  layerEffectWorkerProvided,
  layerProviderSessionManagerProvided,
  layerProviderTurnStartServiceProvided,
  layerProviderAuthServiceProvided,
  layerProviderRuntimeRecoveryProvided,
  layerProjectionMaintenanceProvided,
  layerLegacyV1ThreadImporterProvided,
  layerProviderContinuationWorkerProvided,
  layerThreadTitleRegenerationProvided,
);

const layerLeaves = Layer.mergeAll(
  ProviderAdapterRegistry.layerFromProviderInstanceRegistry,
  // The adapters' drivers take this same layer, so memoization shares one queue.
  ProviderContinuationRequests.layer,
  layerRuntimePolicyProvided,
  ProjectionStore.layer,
  CommandOutputHub.layer.pipe(Layer.provide(Layer.merge(layerEventSink, ProjectionStore.layer))),
  TextGeneration.layer.pipe(Layer.provide(ProviderInstallationGate.layer)),
  // Terminal launch restores through it, so turn start still runs setup.
  layerThreadWorktreeRestore,
);

export const layer = layerCore.pipe(Layer.provideMerge(layerLeaves));

export const layerScheduledTask = layerScheduledTaskProvided.pipe(Layer.provide(layerLeaves));

export const layerProduction = Layer.mergeAll(
  layerCommandReceiptStoreProvided,
  WorktreeBranchSync.layer.pipe(Layer.provide(layerThreadManagementProvided)),
  layerCore,
  layerManagedProjectFoldersProvided,
  layerThreadLaunchProvided,
  layerThreadImportProvided,
  layerForkCacheMonitorProvided,
  layerCachePreservingForkProvided,
  layerSideChatCacheForkProvided,
  layerScheduledReminderForkProvided,
  layerScheduledTaskProvided,
  layerSelfForkProvided,
  layerTurnCompletionVerifierProvided,
  layerWorkflowsProvided,
  layerThreadCompactProvided,
  layerAsyncInboxProvided,
  layerUserMessageServiceProvided,
  AgentCityStore.layer,
  layerAgentCityProvided,
  layerThreadWorkspaceServiceProvided,
  layerSecretRequestsProvided,
  layerFeedbackStoreProvided,
  GuestShareService.layer.pipe(Layer.provide(layerOrchestratorProvided)),
  UsageLimitRecoveryWorker.layer.pipe(
    Layer.provide(Layer.merge(layerThreadManagementProvided, layerOrchestratorProvided)),
  ),
  layerAgentSessionScannerProvided,
  layerAgentSessionImporterProvided,
  EffectOutbox.layerPruneWorker.pipe(Layer.provide(EffectOutbox.layer)),
).pipe(
  Layer.provide(ResourceCleanupService.layer.pipe(Layer.provide(layerScheduledTaskProvided))),
  Layer.provideMerge(layerLeaves),
  Layer.provideMerge(layerProjectService),
  Layer.provide(Scheduler.layer),
  Layer.provideMerge(layerEventInfrastructure),
);
