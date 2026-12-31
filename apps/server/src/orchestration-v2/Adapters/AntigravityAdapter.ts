import type { ProviderSessionId } from "@t3tools/contracts/baseSchemas";
import { ANTIGRAVITY_DEFAULT_MODEL } from "@t3tools/contracts/model";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type { OrchestrationV2ProviderThreadNativeMetadata } from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { ProviderSetupError } from "@t3tools/contracts/providerSetup";
import type { ServerProviderModel } from "@t3tools/contracts/server";
import { AgentScopeThreadId } from "@t3tools/shared/AgentScope";
import type { SelfInvocation } from "@t3tools/shared/nodeRuntime";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Semaphore from "effect/Semaphore";
import * as Scope from "effect/Scope";
import * as EffectAcpErrors from "effect-acp/errors";

import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import { T3_CODE_ASYNC_INBOX_INSTRUCTIONS } from "@t3tools/provider-core/server/orchestrationInstructions";
import * as ProviderHost from "@t3tools/provider-core/server/ProviderHost";
import { PULL_REQUEST_LINKING_INSTRUCTIONS } from "@t3tools/provider-core/server/runtimeInstructions";
import { acpSelectionTransition } from "@t3tools/provider-core/server/selectionTransition";
import type { AntigravityAuth } from "../../provider/AntigravityAuth.ts";
import type * as AcpSessionRuntime from "@t3tools/provider-acp/server/AcpSessionRuntime";
import {
  antigravityAppendsSystemPrompt,
  antigravityPermissionDisposition,
  antigravityPermissionMode,
  antigravityRuntimeModeForSessionMode,
  antigravitySteersWithPrompt,
  applyAntigravityAcpModelSelection,
  applyAntigravityThinkingLevel,
  buildAntigravityPrompt,
  legacyAntigravityFamily,
  type AntigravityAcpRuntimeInput,
  waitForAntigravityProfileMcpServers,
} from "../../provider/acp/AntigravityAcpSupport.ts";
import {
  ANTIGRAVITY_SUBAGENT_BATCH_TITLE,
  antigravitySubagentLaunches,
  describeAntigravitySubagentLaunches,
  makeAntigravitySubagentTranscriptBatch,
  readAntigravityBackgroundTaskToolCallId,
  readAntigravityChildrenAtWork,
  readAntigravityDetachedChildrenAtWork,
  readAntigravityExecutedModel,
  readAntigravityPendingReply,
  readAntigravityPromptBackgroundActivity,
  readAntigravitySubagentTranscript,
} from "../../provider/acp/AntigravityChildWork.ts";
import { readAntigravityClientTextFile } from "../../provider/acp/AntigravityClientFiles.ts";
import {
  antigravitySessionBelongsToOtherWorkspace,
  migrateAntigravitySessionWorkspace,
} from "../../provider/acp/AntigravitySessionFiles.ts";
import {
  antigravitySteerWasRead,
  readAntigravityFirstStepUsage,
  watchAntigravityPromptOutcome,
} from "../../provider/acp/AntigravityTurnOutcome.ts";
import {
  antigravityApprovalOptions,
  antigravityApprovalPresentation,
  antigravityChildToolSessionId,
  antigravitySwarmAddChildSessionId,
  antigravitySwarmAddModel,
  antigravityToolMayChangeOutlivingSubagents,
  antigravityToolOutlivesPrompt,
  antigravityCommandOutlivesPrompt,
  antigravitySubagentOutput,
  classifyAntigravitySubagentToolCall,
  createAntigravityPromptSteerBoundary,
  extractAntigravityElicitationForm,
  extractAntigravityUserInputQuestion,
  isAntigravityForwardedChildToolUpdate,
  makeAntigravityReadRepair,
  makeAntigravityUpdateStepsPlans,
  makeAntigravityUserInputResponse,
  normalizeAntigravityToolCall,
} from "../../provider/acp/AntigravityProtocol.ts";
import {
  antigravityPromptFailure,
  diagnoseAntigravityExit,
} from "../../provider/acp/AntigravityPromptFailure.ts";
import {
  buildAntigravityGatewayUrl,
  CliproxyAccountPinStore,
  deriveAntigravityRelayInstanceId,
  extractAntigravityRelayAccountFromLog,
  isAntigravitySignInRequiredError,
  sanitizeAntigravityRelayInstance,
  sanitizeAntigravityRelayPinAccount,
  type AntigravityLocalGatewayConfig,
  type CliproxyAccountPinStoreShape,
} from "../../provider/antigravityAuthSupport.ts";
import {
  makeAcpAdapter,
  type AcpAdapterFlavor,
  type AcpAdapterRuntimeInput,
} from "@t3tools/provider-acp/server/adapter";
import * as CliproxyLocalModels from "../../usage/CliproxyLocalModels.ts";
import { cliproxyEndpointMatchesSource } from "../../usage/cliproxyApi.ts";

import { AntigravityProviderCapabilities } from "../../provider/acp/AntigravityConfig.ts";

const ANTIGRAVITY_IDLE_TIMEOUT_MS = 30 * 60_000;
const ANTIGRAVITY_DEFAULT_LOCAL_QUEUE_WAIT_TIMEOUT_MS = 86_400_000;
const ANTIGRAVITY_PROMPT_INACTIVITY_TIMEOUT_MS = 15 * 60_000;
const ANTIGRAVITY_PROVIDER = ProviderDriverKind.make("antigravity");
const ANTIGRAVITY_SUBSCRIPTION_MODE_KEY = "subscription";
const ANTIGRAVITY_LOCAL_GATEWAY_MODE_PREFIX = "local_gateway:";
// Updates agy sends only once it works on a prompt, unlike session metadata.
const ANTIGRAVITY_PROMPT_ACTIVITY: ReadonlySet<string> = new Set([
  "user_message_chunk",
  "agent_message_chunk",
  "agent_thought_chunk",
  "tool_call",
  "tool_call_update",
  "plan",
]);

/** Thread variables reach the driver here; `makeAntigravityAcpRuntime` never reads them. */
export type AntigravityAdapterRuntimeInput = Omit<
  AntigravityAcpRuntimeInput,
  "spawn" | "childProcessSpawner" | "localGateway"
> & {
  readonly processEnvironment?: NodeJS.ProcessEnv;
  readonly profileMcpLogFile?: string;
  readonly initialModelSelection?: ModelSelection;
  readonly targetModel?: string;
  readonly session?: NonNullable<AcpAdapterRuntimeInput["session"]>;
  readonly pinAccount?: string;
  readonly relayInstance?: string;
  readonly localGateway?: AntigravityLocalGatewayConfig;
  readonly isLocalGateway?: boolean;
};

export interface ResolvedAntigravityLocalGateway {
  readonly gatewayUrl: string;
  readonly apiKey: string;
  readonly modelId: string;
  readonly disableIdleTimeout?: boolean | undefined;
  readonly queueWaitTimeoutMs?: number | undefined;
}

function readEnvCaseInsensitive(
  env: NodeJS.ProcessEnv | undefined,
  name: string,
): string | undefined {
  if (env === undefined) return undefined;
  const direct = env[name]?.trim();
  if (direct) return direct;
  const upper = name.toUpperCase();
  for (const [key, value] of Object.entries(env)) {
    if (key.toUpperCase() === upper) {
      const trimmed = value?.trim();
      if (trimmed) return trimmed;
    }
  }
  return undefined;
}

export function antigravityLocalGatewayModeKey(gatewayUrl: string): string {
  return `${ANTIGRAVITY_LOCAL_GATEWAY_MODE_PREFIX}${gatewayUrl}`;
}

export function isAntigravityLocalGatewayModeKey(modeKey: string | undefined): boolean {
  return modeKey?.startsWith(ANTIGRAVITY_LOCAL_GATEWAY_MODE_PREFIX) === true;
}

export function resolveAntigravityLocalGatewayFromLaunch(input: {
  readonly instanceId: ProviderInstanceId;
  readonly resolved: CliproxyLocalModels.ResolvedLocalModelLaunch<"antigravity">;
  readonly env?: NodeJS.ProcessEnv | undefined;
}): Effect.Effect<ResolvedAntigravityLocalGateway, ProviderSetupError> {
  const gatewayUrl = buildAntigravityGatewayUrl(
    input.resolved.hubOrigin,
    input.resolved.launch.gatewayUrlPath,
  );
  const envGatewayUrl = readEnvCaseInsensitive(input.env, "AGY_LLM_GATEWAY_URL");
  const envGatewayKey =
    envGatewayUrl === undefined ||
    cliproxyEndpointMatchesSource(envGatewayUrl, input.resolved.hubUrl)
      ? readEnvCaseInsensitive(input.env, "AGY_LLM_GATEWAY_API_KEY")
      : undefined;
  const envAnthropicUrl = readEnvCaseInsensitive(input.env, "ANTHROPIC_BASE_URL");
  const envAnthropicKey =
    envAnthropicUrl !== undefined &&
    cliproxyEndpointMatchesSource(envAnthropicUrl, input.resolved.hubUrl)
      ? (readEnvCaseInsensitive(input.env, "ANTHROPIC_AUTH_TOKEN") ??
        readEnvCaseInsensitive(input.env, "ANTHROPIC_API_KEY"))
      : undefined;
  const envOpenAiUrl = readEnvCaseInsensitive(input.env, "OPENAI_BASE_URL");
  const envOpenAiKey =
    envOpenAiUrl !== undefined && cliproxyEndpointMatchesSource(envOpenAiUrl, input.resolved.hubUrl)
      ? readEnvCaseInsensitive(input.env, "OPENAI_API_KEY")
      : undefined;
  const apiKey =
    input.resolved.launch.apiKey?.trim() ||
    input.resolved.fallbackClientApiKey?.trim() ||
    envGatewayKey ||
    envAnthropicKey ||
    envOpenAiKey;
  if (!apiKey) {
    return Effect.fail(
      new ProviderSetupError({
        instanceId: input.instanceId,
        operation: "configure",
        detail: `Local Antigravity model '${input.resolved.model.id}' requires a CLIProxyAPI gateway API key. Configure a management key on the CLIProxyAPI source or a matching-origin client API key.`,
      }),
    );
  }
  return Effect.succeed({
    gatewayUrl,
    apiKey,
    modelId: input.resolved.launch.modelId,
    ...(input.resolved.launch.disableIdleTimeout === undefined
      ? {}
      : { disableIdleTimeout: input.resolved.launch.disableIdleTimeout }),
    ...(input.resolved.launch.queueWaitTimeoutMs === undefined
      ? {}
      : { queueWaitTimeoutMs: input.resolved.launch.queueWaitTimeoutMs }),
  });
}

export interface AntigravityRelayAccountLookupInput {
  readonly threadId?: string | undefined;
  readonly relayInstance?: string | undefined;
  readonly acpSessionId?: string | undefined;
  readonly profileMcpLogFile?: string | undefined;
  readonly processEnvironment?: NodeJS.ProcessEnv | undefined;
}

// A child transcript can still encode the thinking level in the model ID.
function subagentModelSelection(
  instanceId: ProviderInstanceId,
  models: ReadonlyArray<ServerProviderModel>,
  model: string,
): ModelSelection | undefined {
  const listed = models.map(({ slug }) => slug);
  if (listed.includes(model)) return;
  const family = legacyAntigravityFamily(listed, model);
  if (!family) return;
  const level = model.slice(family.length + 1);
  const thinking = models
    .find(({ slug }) => slug === family)
    ?.capabilities?.optionDescriptors?.find(
      (option) =>
        option.type === "select" &&
        option.role === "reasoning" &&
        option.options.some(({ id }) => id === level),
    );
  if (!thinking) return;
  return { instanceId, model: family, options: [{ id: thinking.id, value: level }] };
}

export interface AntigravityAdapterOptions {
  readonly instanceId: ProviderInstanceId;
  readonly selfInvocation: SelfInvocation;
  readonly environment?: NodeJS.ProcessEnv;
  readonly makeRuntime: (input: AntigravityAdapterRuntimeInput) => Effect.Effect<
    AcpSessionRuntime.AcpSessionRuntime["Service"] & {
      /** The log agy writes, when it joined a process that was started with another one. */
      readonly profileMcpLogFile?: string | undefined;
    },
    EffectAcpErrors.AcpError | ProviderSetupError,
    Scope.Scope
  >;
  readonly withProcess: AntigravityAuth["withProcess"];
  readonly defaultModel: Effect.Effect<string | undefined>;
  readonly models?: Effect.Effect<ReadonlyArray<ServerProviderModel>>;
  readonly supportsNativeGoals?: Effect.Effect<boolean>;
  readonly onSessionStarted?: (
    started: AcpSessionRuntime.AcpSessionRuntimeStartResult,
    cwd: string,
    session?: { readonly resumed: boolean; readonly localGateway?: boolean },
  ) => Effect.Effect<void>;
  readonly onSessionEvent?: AcpAdapterFlavor["onSessionEvent"];
  readonly nativeLogging?: Parameters<typeof makeAcpAdapter>[0]["nativeLogging"];
  readonly continuationRequests?: Parameters<typeof makeAcpAdapter>[0]["continuationRequests"];
  /** The agent's GEMINI_HOME. Its session logs show turns that ended on an upstream error. */
  readonly profileDirectory?: string;
  /** Provider instance environment merged before thread overrides for local gateway key fallback. */
  readonly processEnvironment?: NodeJS.ProcessEnv | undefined;
  readonly cliproxyLocalModels?: CliproxyLocalModels.CliproxyLocalModels["Service"] | undefined;
  /** Picks up a session the session keeper held through a server restart. */
  readonly keptTurn?: AcpAdapterFlavor["keptTurn"];
  readonly isDetaching?: AcpAdapterFlavor["isDetaching"];
  readonly releaseIdleKeptSession?: AcpAdapterFlavor["releaseIdleKeptSession"];
  readonly isReattaching?: (providerSessionId: ProviderSessionId) => boolean;
  readonly isReattachingLocalGateway?: (providerSessionId: ProviderSessionId) => boolean;
  readonly keptRuntimeModeKey?: AcpAdapterFlavor["keptRuntimeModeKey"];
  readonly resolveRelayAccount?: (
    input: AntigravityRelayAccountLookupInput,
  ) => Effect.Effect<string | undefined>;
}

/**
 * Native subagent tools report no child session ids, so children stay read-only.
 * Only permission prompts carry the launch; NativeChildWorkQuery matches their ids by this text.
 */
const extractAntigravitySubagentUpdate: NonNullable<AcpAdapterFlavor["extractSubagentUpdate"]> = (
  toolCall,
) => {
  if (classifyAntigravitySubagentToolCall(toolCall) !== "subagent") {
    return undefined;
  }
  const status =
    toolCall.status === "failed" ? "failed" : toolCall.status === "pending" ? "pending" : "running";
  const launches = antigravitySubagentLaunches(toolCall.data.rawInput);
  const launch = launches === undefined ? undefined : describeAntigravitySubagentLaunches(launches);
  return {
    nativeTaskId: toolCall.toolCallId,
    prompt:
      launch?.prompt ??
      antigravitySubagentOutput(toolCall) ??
      toolCall.detail ??
      toolCall.title ??
      ANTIGRAVITY_SUBAGENT_BATCH_TITLE,
    title: launch?.title ?? ANTIGRAVITY_SUBAGENT_BATCH_TITLE,
    model: antigravitySwarmAddModel(toolCall),
    status,
    childSessionId: antigravitySwarmAddChildSessionId(toolCall),
    result: status === "failed" ? (antigravitySubagentOutput(toolCall) ?? null) : null,
  };
};

export function buildAntigravitySessionSystemPromptAppend(input?: {
  readonly asyncInboxAvailable?: boolean;
}): string {
  return input?.asyncInboxAvailable === true
    ? `${PULL_REQUEST_LINKING_INSTRUCTIONS}\n\n<async_inbox>\n${T3_CODE_ASYNC_INBOX_INSTRUCTIONS}\n</async_inbox>`
    : PULL_REQUEST_LINKING_INSTRUCTIONS;
}

interface AntigravityFlavorServices {
  readonly random: SecureRandom.SecureRandom["Service"];
  readonly fileSystem: FileSystem.FileSystem;
  readonly path: Path.Path;
  readonly host: ProviderHost.ProviderHost["Service"];
  readonly mcpSessions?: McpProviderSessions.McpProviderSessions["Service"] | undefined;
  readonly cliproxyLocalModels?: CliproxyLocalModels.CliproxyLocalModels["Service"] | undefined;
}

export function makeAntigravityAcpAdapterFlavor(
  options: AntigravityAdapterOptions & AntigravityFlavorServices,
): AcpAdapterFlavor {
  const { profileDirectory } = options;
  const cliproxyLocalModels = options.cliproxyLocalModels;
  type ActiveAntigravityRelayRuntime =
    | { readonly mode: "local_gateway" }
    | {
        readonly mode: "subscription";
        readonly relayInstance: string;
        readonly pinStore: CliproxyAccountPinStoreShape;
        readonly resolveAccount: () => Effect.Effect<string | undefined>;
        acpSessionId: string | undefined;
        ownerSessionId: string | undefined;
        lastProbedAccount: string | undefined;
        accountProbeDirty: boolean;
      };
  const relayRuntimes = new Map<ProviderSessionId, ActiveAntigravityRelayRuntime>();
  let sessionHasAsyncInboxSystemPrompt = false;
  const resolveTargetModelId = Effect.fnUntraced(function* (model: string | undefined) {
    if (model === undefined) return undefined;
    if (model === ANTIGRAVITY_DEFAULT_MODEL || model === "default") {
      return yield* options.defaultModel;
    }
    return model;
  });
  const lookupLocalLaunch = Effect.fnUntraced(function* (model: string | undefined) {
    if (cliproxyLocalModels === undefined) return undefined;
    const resolvedModel = yield* resolveTargetModelId(model);
    if (resolvedModel === undefined) return undefined;
    return yield* cliproxyLocalModels.resolveLaunchSpec("antigravity", resolvedModel);
  });
  const resolveRuntimeModeKey = Effect.fnUntraced(function* (
    selection: ModelSelection | undefined,
  ): Effect.fn.Return<string> {
    const localLaunch = yield* lookupLocalLaunch(selection?.model);
    if (localLaunch === undefined) return ANTIGRAVITY_SUBSCRIPTION_MODE_KEY;
    return antigravityLocalGatewayModeKey(
      buildAntigravityGatewayUrl(localLaunch.hubOrigin, localLaunch.launch.gatewayUrlPath),
    );
  });
  const antigravityClientFileRoots = (cwd: string | null, extraRoots: ReadonlyArray<string>) => [
    ...(cwd === null ? [] : [cwd]),
    ...extraRoots,
    options.host.paths.attachmentsDir,
  ];
  const makeRuntime = Effect.fn("AntigravityAdapter.makeRuntime")(
    function* (input: AcpAdapterRuntimeInput) {
      const scope = yield* Scope.fork(yield* Effect.scope);
      const newLogFile =
        profileDirectory === undefined
          ? undefined
          : options.path.join(
              profileDirectory,
              "antigravity-acp",
              "log",
              `acp-server-t3-${yield* options.random.uuidV4()}.log`,
            );
      let profileMcpLogFile: string | undefined = newLogFile;
      const reattaching =
        input.session !== undefined &&
        options.isReattaching?.(input.session.providerSessionId) === true;
      const reattachingLocalGateway =
        input.session !== undefined &&
        (options.isReattachingLocalGateway?.(input.session.providerSessionId) === true ||
          isAntigravityLocalGatewayModeKey(
            options.keptRuntimeModeKey?.(input.session.providerSessionId),
          ));
      // A reattached agy process already finished its initial MCP startup before the restart.
      let profileMcpChecked = profileDirectory === undefined || reattaching;
      let stopProfileMcpWait: Deferred.Deferred<void> | undefined;
      const targetModel = yield* resolveTargetModelId(input.initialModelSelection?.model);
      const localLaunch =
        targetModel === undefined || cliproxyLocalModels === undefined
          ? undefined
          : yield* cliproxyLocalModels.resolveLaunchSpec("antigravity", targetModel);
      const mergedEnv =
        options.processEnvironment === undefined
          ? input.processEnvironment
          : input.processEnvironment === undefined
            ? options.processEnvironment
            : { ...options.processEnvironment, ...input.processEnvironment };
      const resolvedLocalGateway =
        localLaunch === undefined
          ? undefined
          : yield* resolveAntigravityLocalGatewayFromLaunch({
              instanceId: options.instanceId,
              resolved: localLaunch,
              env: mergedEnv,
            });
      const isLocalGateway = resolvedLocalGateway !== undefined || reattachingLocalGateway;
      const providerSessionId = input.session?.providerSessionId;
      let runtimeState: ActiveAntigravityRelayRuntime;
      let pinAccount: string | undefined;
      let relayInstance: string | undefined;

      if (isLocalGateway) {
        runtimeState = { mode: "local_gateway" };
        if (providerSessionId !== undefined) {
          relayRuntimes.set(providerSessionId, runtimeState);
          yield* Scope.addFinalizer(
            scope,
            Effect.sync(() => {
              if (relayRuntimes.get(providerSessionId) === runtimeState) {
                relayRuntimes.delete(providerSessionId);
              }
            }),
          );
        }
      } else {
        const resumedRelayInstance =
          input.resumeSessionId === undefined
            ? undefined
            : (sanitizeAntigravityRelayInstance(
                input.resumeNativeMetadata?.cliproxyRelayInstanceId,
              ) ?? deriveAntigravityRelayInstanceId(input.resumeSessionId));
        const resolvedRelayInstance = resumedRelayInstance ?? (yield* options.random.uuidV4());
        relayInstance = resolvedRelayInstance;
        const scopedThreadId = yield* AgentScopeThreadId;
        const pinStore = yield* CliproxyAccountPinStore;
        const persistedServingAccount =
          input.resumeSessionId === undefined
            ? undefined
            : sanitizeAntigravityRelayPinAccount(
                input.resumeNativeMetadata?.cliproxyServingAccountId,
              );
        pinAccount =
          input.resumeSessionId === undefined
            ? scopedThreadId === undefined
              ? undefined
              : pinStore.getPinnedAccount(scopedThreadId)
            : ((scopedThreadId === undefined
                ? undefined
                : pinStore.getBoundAccount(scopedThreadId)) ??
              persistedServingAccount ??
              (scopedThreadId === undefined
                ? undefined
                : pinStore.getPinnedAccount(scopedThreadId)));
        if (
          pinAccount === undefined &&
          !reattaching &&
          input.resumeSessionId !== undefined &&
          options.resolveRelayAccount !== undefined
        ) {
          const discoveredAccount = sanitizeAntigravityRelayPinAccount(
            yield* options
              .resolveRelayAccount({
                threadId: scopedThreadId,
                relayInstance: resolvedRelayInstance,
                acpSessionId: input.resumeSessionId,
                processEnvironment: input.processEnvironment,
              })
              .pipe(Effect.orElseSucceed(() => undefined)),
          );
          if (discoveredAccount !== undefined) {
            pinAccount = discoveredAccount;
            if (scopedThreadId !== undefined) {
              pinStore.recordBoundAccount(scopedThreadId, discoveredAccount);
            }
          }
        }
        const readLogAccount = Effect.suspend(() =>
          profileMcpLogFile === undefined
            ? Effect.undefined
            : options.fileSystem.readFileString(profileMcpLogFile).pipe(
                Effect.map(extractAntigravityRelayAccountFromLog),
                Effect.orElseSucceed(() => undefined),
              ),
        );
        const subscriptionState: Extract<ActiveAntigravityRelayRuntime, { mode: "subscription" }> =
          {
            mode: "subscription",
            relayInstance: resolvedRelayInstance,
            pinStore,
            resolveAccount: Effect.fn("AntigravityAdapter.resolveRelayAccount")(function* () {
              const fromRelay =
                options.resolveRelayAccount === undefined
                  ? undefined
                  : yield* options
                      .resolveRelayAccount({
                        threadId: scopedThreadId,
                        relayInstance: resolvedRelayInstance,
                        acpSessionId: subscriptionState.acpSessionId,
                        profileMcpLogFile,
                        processEnvironment: input.processEnvironment,
                      })
                      .pipe(Effect.orElseSucceed(() => undefined));
              const safeFromRelay = sanitizeAntigravityRelayPinAccount(fromRelay);
              if (safeFromRelay !== undefined) return safeFromRelay;
              return yield* readLogAccount;
            }),
            acpSessionId: input.resumeSessionId,
            ownerSessionId: input.resumeSessionId,
            lastProbedAccount: undefined,
            accountProbeDirty: true,
          };
        runtimeState = subscriptionState;
        if (providerSessionId !== undefined) {
          relayRuntimes.set(providerSessionId, runtimeState);
          yield* Scope.addFinalizer(
            scope,
            Effect.sync(() => {
              if (relayRuntimes.get(providerSessionId) === runtimeState) {
                relayRuntimes.delete(providerSessionId);
              }
            }),
          );
        }
        if (scopedThreadId !== undefined) {
          const resolver = Effect.gen(function* () {
            if (
              !subscriptionState.accountProbeDirty &&
              subscriptionState.lastProbedAccount !== undefined
            ) {
              return subscriptionState.lastProbedAccount;
            }
            const resolved = yield* subscriptionState.resolveAccount();
            if (resolved !== undefined) {
              subscriptionState.lastProbedAccount = resolved;
              subscriptionState.accountProbeDirty = false;
            }
            return resolved;
          });
          pinStore.registerAccountResolver(scopedThreadId, resolver);
          yield* Scope.addFinalizer(
            scope,
            Effect.gen(function* () {
              if (pinStore.getBoundAccount(scopedThreadId) === undefined) {
                const fromLog = yield* readLogAccount;
                if (fromLog !== undefined) {
                  pinStore.recordBoundAccount(scopedThreadId, fromLog);
                }
              }
              pinStore.unregisterAccountResolver(scopedThreadId, resolver);
            }),
          );
        }
      }
      const asyncInboxAvailable =
        options.mcpSessions === undefined ? false : yield* options.mcpSessions.isAsyncInboxActive;
      sessionHasAsyncInboxSystemPrompt = asyncInboxAvailable;
      const runtime = yield* options
        .withProcess(
          Scope.close(scope, Exit.void),
          options.makeRuntime({
            ...input,
            ...(newLogFile === undefined ? {} : { profileMcpLogFile: newLogFile }),
            ...(targetModel === undefined ? {} : { targetModel }),
            ...(isLocalGateway
              ? {
                  isLocalGateway: true,
                  ...(resolvedLocalGateway === undefined
                    ? {}
                    : {
                        localGateway: {
                          gatewayUrl: resolvedLocalGateway.gatewayUrl,
                          apiKey: resolvedLocalGateway.apiKey,
                        },
                      }),
                }
              : {
                  ...(pinAccount === undefined ? {} : { pinAccount }),
                  ...(relayInstance === undefined ? {} : { relayInstance }),
                }),
            clientFileReads: true,
            sessionSystemPromptAppend: buildAntigravitySessionSystemPromptAppend({
              asyncInboxAvailable,
            }),
            eagerMcpServers: ["t3-code"],
          }),
        )
        .pipe(Effect.provideService(Scope.Scope, scope));
      profileMcpLogFile = runtime.profileMcpLogFile ?? newLogFile;
      const prompt: typeof runtime.prompt = (...args) =>
        runtime.prompt(...args).pipe(
          Effect.catchTags({
            AcpProcessExitedError: (error) =>
              diagnoseAntigravityExit(error, profileMcpLogFile).pipe(
                Effect.provideService(FileSystem.FileSystem, options.fileSystem),
              ),
          }),
        );
      // Repair keeps state across updates, so each runtime must have one session-update handler.
      const reads = makeAntigravityReadRepair();
      const plans = makeAntigravityUpdateStepsPlans();
      // Served reads are reported from the read handler, so they take turns with agent updates.
      const updates = yield* Semaphore.make(1);
      const startOrder = yield* Semaphore.make(1);
      let startupActivity: Deferred.Deferred<void> | undefined;
      // A reattached agy process is already past initial prompt startup; gating its prompts
      // behind startOrder would deadlock steers whenever an adopted turn is quiet.
      let startupDone = reattaching;
      let cancels = 0;
      let projectUpdate: Parameters<typeof runtime.handleSessionUpdate>[0] | undefined;
      return {
        ...runtime,
        handleReadTextFile: (handler) =>
          runtime.handleReadTextFile((request, context) =>
            handler(request, context).pipe(
              Effect.onExit((exit) => {
                const served = reads.attempted(request.path, Exit.isSuccess(exit));
                if (
                  served === undefined ||
                  projectUpdate === undefined ||
                  antigravityChildToolSessionId(served.toolCallId, served.sessionId) !== undefined
                ) {
                  return Effect.void;
                }
                return updates
                  .withPermit(
                    projectUpdate({
                      sessionId: served.sessionId,
                      update: {
                        sessionUpdate: "tool_call_update",
                        toolCallId: served.toolCallId,
                        status: "completed",
                      },
                    }),
                  )
                  .pipe(Effect.ignore);
              }),
            ),
          ),
        prompt: Effect.fn("AntigravityAdapter.prompt")(function* (
          payload: Parameters<typeof runtime.prompt>[0],
          promptOptions?: Parameters<typeof runtime.prompt>[1],
        ) {
          if (startupDone || profileDirectory === undefined || profileMcpLogFile === undefined) {
            if (runtimeState.mode === "subscription") {
              runtimeState.accountProbeDirty = true;
            }
            reads.reset();
            return yield* prompt(payload, promptOptions);
          }
          // A steer sent while the first prompt starts up must reach agy after that prompt.
          const dispatched = promptOptions?.dispatched ?? (yield* Deferred.make<void>());
          const cancelsBefore = cancels;
          const sending = yield* startOrder.withPermit(
            Effect.gen(function* () {
              // Stop cancels a prompt that waited for its turn as well as the one ahead of it.
              if (cancels !== cancelsBefore) {
                yield* Deferred.succeed(dispatched, undefined);
                return undefined;
              }
              if (!profileMcpChecked) {
                const stopped = yield* Deferred.make<void>();
                stopProfileMcpWait = stopped;
                const ready = yield* waitForAntigravityProfileMcpServers(
                  profileDirectory,
                  profileMcpLogFile,
                ).pipe(
                  Effect.provideService(FileSystem.FileSystem, options.fileSystem),
                  Effect.provideService(Path.Path, options.path),
                  Effect.as(true),
                  Effect.raceFirst(Deferred.await(stopped).pipe(Effect.as(false))),
                  Effect.ensuring(Effect.sync(() => (stopProfileMcpWait = undefined))),
                );
                if (!ready) {
                  // Stop came before the prompt reached agy, so its cancel had nothing to target.
                  yield* Deferred.succeed(dispatched, undefined);
                  return undefined;
                }
                profileMcpChecked = true;
              }
              if (runtimeState.mode === "subscription") {
                runtimeState.accountProbeDirty = true;
              }
              reads.reset();
              const first = startupDone ? undefined : yield* Deferred.make<void>();
              startupActivity = first;
              const sending = yield* prompt(payload, { ...promptOptions, dispatched }).pipe(
                Effect.forkChild({ startImmediately: true }),
              );
              // agy takes concurrent prompts in any order, so a steer behind the first prompt
              // waits until agy works on it. Later prompts bypass the gate entirely.
              yield* Effect.raceFirst(
                Deferred.await(dispatched).pipe(
                  Effect.andThen(first === undefined ? Effect.void : Deferred.await(first)),
                ),
                Fiber.await(sending),
              );
              startupActivity = undefined;
              startupDone = true;
              return sending;
            }),
          );
          if (sending === undefined) return { stopReason: "cancelled" as const };
          return yield* Fiber.join(sending);
        }),
        cancel: Effect.suspend(() => {
          cancels += 1;
          return stopProfileMcpWait === undefined
            ? Effect.void
            : Deferred.succeed(stopProfileMcpWait, undefined);
        }).pipe(Effect.andThen(runtime.cancel)),
        handleSessionUpdate: (handler) => {
          projectUpdate = handler;
          return runtime.handleSessionUpdate((notification) => {
            const started =
              startupActivity !== undefined &&
              ANTIGRAVITY_PROMPT_ACTIVITY.has(notification.update.sessionUpdate)
                ? Deferred.succeed(startupActivity, undefined)
                : Effect.void;
            // Read repair still tracks child file reads so their fs/read_text_file RPCs stay paired.
            const repaired = reads.repair(notification);
            if (isAntigravityForwardedChildToolUpdate(repaired)) return started;
            const update = plans(repaired);
            return started.pipe(
              Effect.andThen(
                update === undefined ? Effect.void : updates.withPermit(handler(update)),
              ),
            );
          });
        },
        start: Effect.fn("AntigravityAdapter.start")(
          function* () {
            const { resumeSessionId } = input;
            if (
              !reattaching &&
              resumeSessionId !== undefined &&
              profileDirectory !== undefined &&
              (yield* antigravitySessionBelongsToOtherWorkspace({
                profileDirectory,
                sessionId: resumeSessionId,
                cwd: input.cwd,
              }).pipe(
                Effect.provideService(FileSystem.FileSystem, options.fileSystem),
                Effect.provideService(Path.Path, options.path),
              ))
            ) {
              // A failed resume makes the adapter start a fresh session with the thread's history.
              return yield* new EffectAcpErrors.AcpRequestError({
                code: -32602,
                method: "session/resume",
                errorMessage: "The Antigravity session belongs to another workspace.",
              });
            }
            return yield* runtime.start().pipe(
              Effect.catchTags({
                AcpProcessExitedError: (error) =>
                  diagnoseAntigravityExit(error, profileMcpLogFile).pipe(
                    Effect.provideService(FileSystem.FileSystem, options.fileSystem),
                  ),
              }),
            );
          },
          Effect.tap((started) =>
            Effect.sync(() => {
              if (runtimeState.mode === "subscription") {
                runtimeState.acpSessionId = started.sessionId;
                if (runtimeState.ownerSessionId === undefined) {
                  runtimeState.ownerSessionId = started.sessionId;
                }
              }
            }).pipe(
              Effect.andThen(
                options.onSessionStarted?.(started, input.cwd, {
                  resumed:
                    input.resumeSessionId !== undefined &&
                    started.sessionId === input.resumeSessionId,
                  ...(isLocalGateway ? { localGateway: true } : {}),
                }) ?? Effect.void,
              ),
            ),
          ),
        ),
        resumeSession: Effect.fn("AntigravityAdapter.resumeSession")(function* (
          sessionId: Parameters<typeof runtime.resumeSession>[0],
          activationOptions?: Parameters<typeof runtime.resumeSession>[1],
        ) {
          if (
            profileDirectory !== undefined &&
            (yield* antigravitySessionBelongsToOtherWorkspace({
              profileDirectory,
              sessionId,
              cwd: input.cwd,
            }).pipe(
              Effect.provideService(FileSystem.FileSystem, options.fileSystem),
              Effect.provideService(Path.Path, options.path),
            ))
          ) {
            return yield* new EffectAcpErrors.AcpRequestError({
              code: -32602,
              method: "session/resume",
              errorMessage: "The Antigravity session belongs to another workspace.",
            });
          }
          return yield* runtime.resumeSession(sessionId, activationOptions).pipe(
            Effect.catchTags({
              AcpProcessExitedError: (error) =>
                diagnoseAntigravityExit(error, profileMcpLogFile).pipe(
                  Effect.provideService(FileSystem.FileSystem, options.fileSystem),
                ),
            }),
          );
        }),
        loadSession: Effect.fn("AntigravityAdapter.loadSession")(function* (
          sessionId: Parameters<typeof runtime.loadSession>[0],
          activationOptions?: Parameters<typeof runtime.loadSession>[1],
        ) {
          return yield* runtime.loadSession(sessionId, activationOptions).pipe(
            Effect.catchTags({
              AcpProcessExitedError: (error) =>
                diagnoseAntigravityExit(error, profileMcpLogFile).pipe(
                  Effect.provideService(FileSystem.FileSystem, options.fileSystem),
                ),
            }),
          );
        }),
      } satisfies typeof runtime;
    },
    Effect.mapError((cause): EffectAcpErrors.AcpError =>
      cause._tag === "ProviderSetupError"
        ? new EffectAcpErrors.AcpTransportError({ detail: cause.detail, cause })
        : cause,
    ),
  );

  const wrapSubagentTranscriptReader = (
    profileDir: string,
    reader: typeof readAntigravitySubagentTranscript,
  ): NonNullable<AcpAdapterFlavor["readSubagentTranscript"]> =>
    Effect.fn("AntigravityAdapter.readSubagentTranscript")(function* ({ sessionId, ...input }) {
      const transcript = yield* reader({
        ...input,
        profileDirectory: profileDir,
        rootSessionId: sessionId,
      });
      if (!transcript.model || !options.models) return transcript;
      return {
        ...transcript,
        modelSelection: subagentModelSelection(
          options.instanceId,
          yield* options.models,
          transcript.model,
        ),
      };
    });

  return {
    driver: ANTIGRAVITY_PROVIDER,
    runtimeHarness: "Antigravity",
    capabilities: AntigravityProviderCapabilities,
    supportsNativeGoals: options.supportsNativeGoals ?? Effect.succeed(false),
    // Agents that advertise HTTP MCP skip the stdio bridge process; others keep stdio.
    mcpOverHttp: true,
    // Antigravity freezes its toolbox per turn, so optional T3 tools run through `tool_call`.
    deferMcpTools: "proxy",
    sessionCarriesPullRequestLinking: antigravityAppendsSystemPrompt,
    sessionCarriesAsyncInbox: (initializeResult) =>
      sessionHasAsyncInboxSystemPrompt && antigravityAppendsSystemPrompt(initializeResult),
    makeRuntime,
    resolveSessionNativeMetadata: Effect.fn("AntigravityAdapter.resolveSessionNativeMetadata")(
      function* ({
        providerSessionId,
        sessionId,
        threadId,
        current,
        afterTurn,
        sourceSessionId,
        sourceNativeMetadata,
      }) {
        const runtimeState = relayRuntimes.get(providerSessionId);
        if (runtimeState?.mode === "local_gateway") {
          return undefined;
        }
        const subscriptionState = runtimeState?.mode === "subscription" ? runtimeState : undefined;
        if (subscriptionState !== undefined) {
          subscriptionState.acpSessionId = sessionId;
        }
        const pinStore = subscriptionState?.pinStore ?? (yield* CliproxyAccountPinStore);
        if (
          afterTurn === true &&
          subscriptionState !== undefined &&
          (subscriptionState.accountProbeDirty || subscriptionState.lastProbedAccount === undefined)
        ) {
          const probed = yield* subscriptionState
            .resolveAccount()
            .pipe(Effect.orElseSucceed(() => undefined));
          if (probed !== undefined) {
            subscriptionState.lastProbedAccount = probed;
            subscriptionState.accountProbeDirty = false;
            if (threadId !== null) {
              pinStore.recordBoundAccount(threadId, probed);
            }
          }
        }
        const sourceRelayInstanceId = sanitizeAntigravityRelayInstance(
          sourceNativeMetadata?.cliproxyRelayInstanceId,
        );
        let cliproxyRelayInstanceId: string | undefined;
        if (sourceSessionId !== undefined) {
          const runtimeRelay =
            subscriptionState !== undefined &&
            subscriptionState.ownerSessionId !== sourceSessionId &&
            subscriptionState.relayInstance !== sourceRelayInstanceId
              ? subscriptionState.relayInstance
              : undefined;
          if (runtimeRelay !== undefined && subscriptionState !== undefined) {
            subscriptionState.ownerSessionId = sessionId;
          }
          cliproxyRelayInstanceId = runtimeRelay ?? deriveAntigravityRelayInstanceId(sessionId);
        } else {
          if (subscriptionState !== undefined && subscriptionState.ownerSessionId === undefined) {
            subscriptionState.ownerSessionId = sessionId;
          }
          cliproxyRelayInstanceId =
            subscriptionState?.relayInstance ??
            sanitizeAntigravityRelayInstance(current?.cliproxyRelayInstanceId) ??
            deriveAntigravityRelayInstanceId(sessionId);
        }
        const cliproxyServingAccountId =
          subscriptionState?.lastProbedAccount ??
          (threadId === null ? undefined : pinStore.getBoundAccount(threadId)) ??
          sanitizeAntigravityRelayPinAccount(current?.cliproxyServingAccountId) ??
          (threadId === null ? undefined : pinStore.getPinnedAccount(threadId)) ??
          (sourceSessionId !== undefined
            ? sanitizeAntigravityRelayPinAccount(sourceNativeMetadata?.cliproxyServingAccountId)
            : undefined);
        if (
          sourceSessionId !== undefined &&
          threadId !== null &&
          cliproxyServingAccountId !== undefined &&
          pinStore.getPinnedAccount(threadId) === undefined
        ) {
          pinStore.pinThreadAccount(threadId, cliproxyServingAccountId);
        }
        if (cliproxyRelayInstanceId === undefined && cliproxyServingAccountId === undefined) {
          return undefined;
        }
        return {
          ...(cliproxyRelayInstanceId === undefined ? {} : { cliproxyRelayInstanceId }),
          ...(cliproxyServingAccountId === undefined ? {} : { cliproxyServingAccountId }),
        } satisfies Partial<OrchestrationV2ProviderThreadNativeMetadata>;
      },
    ),
    ...(options.keptTurn === undefined ? {} : { keptTurn: options.keptTurn }),
    ...(options.isDetaching === undefined ? {} : { isDetaching: options.isDetaching }),
    ...(options.isReattaching === undefined ? {} : { isReattaching: options.isReattaching }),
    ...(options.keptRuntimeModeKey === undefined
      ? {}
      : { keptRuntimeModeKey: options.keptRuntimeModeKey }),
    ...(options.releaseIdleKeptSession === undefined
      ? {}
      : { releaseIdleKeptSession: options.releaseIdleKeptSession }),
    buildAttachmentPrompt: ({ text, attachments, resolveAttachmentPath, promptCapabilities }) =>
      buildAntigravityPrompt({
        input: text,
        attachments,
        resolveAttachmentPath,
        promptCapabilities,
      }).pipe(
        Effect.map((blocks) => (text.trim() ? blocks.slice(1) : blocks)),
        Effect.provideService(FileSystem.FileSystem, options.fileSystem),
        Effect.provideService(Path.Path, options.path),
      ),
    // Loading history replays tool calls; resume avoids replay.
    preferResumeSession: true,
    idleTimeoutMs: ANTIGRAVITY_IDLE_TIMEOUT_MS,
    runtimeSessionModeKey: resolveRuntimeModeKey,
    planSelectionTransition: Effect.fn("AntigravityAdapter.planSelectionTransition")(
      function* (transition) {
        const [currentMode, targetMode] = yield* Effect.all([
          resolveRuntimeModeKey(transition.current),
          resolveRuntimeModeKey(transition.target),
        ]);
        if (currentMode !== targetMode) {
          return { type: "create_with_handoff" } as const;
        }
        return acpSelectionTransition(transition);
      },
    ),
    resolveIdleTimeoutMs: Effect.fn("AntigravityAdapter.resolveIdleTimeoutMs")(
      function* (selection) {
        const localLaunch = yield* lookupLocalLaunch(selection?.model);
        if (
          localLaunch !== undefined &&
          (localLaunch.launch.disableIdleTimeout === true ||
            localLaunch.launch.queueWaitTimeoutMs !== undefined)
        ) {
          return Math.max(
            ANTIGRAVITY_IDLE_TIMEOUT_MS,
            localLaunch.launch.queueWaitTimeoutMs ??
              ANTIGRAVITY_DEFAULT_LOCAL_QUEUE_WAIT_TIMEOUT_MS,
          );
        }
        return ANTIGRAVITY_IDLE_TIMEOUT_MS;
      },
    ),
    resolvePromptInactivityTimeoutMs: Effect.fn(
      "AntigravityAdapter.resolvePromptInactivityTimeoutMs",
    )(function* (selection) {
      const localLaunch = yield* lookupLocalLaunch(selection?.model);
      if (localLaunch === undefined) return undefined;
      if (localLaunch.launch.disableIdleTimeout === true) return null;
      if (localLaunch.launch.queueWaitTimeoutMs !== undefined) {
        return Math.max(
          ANTIGRAVITY_PROMPT_INACTIVITY_TIMEOUT_MS,
          localLaunch.launch.queueWaitTimeoutMs,
        );
      }
      return undefined;
    }),
    // agy auto-resumes interrupted sessions during startup before session/resume attaches T3 MCP;
    // cancelling before the restart continuation keeps MCP tools bound to the resumed turn.
    cancelResumedSessionBeforeRestartContinuation: true,
    subagentsIdleOnTurnCompletion: true,
    // A finished background command or timer wakes the agent with no prompt open: it streams a
    // reply and asks for permissions, and no prompt response ever ends that reply.
    enablePostSettleContinuation: true,
    backgroundTasksEndWithProcess: true,
    deferFinalizeForBackgroundWork: true,
    wakeOnDetachedRequest: true,
    replyEndsWithUsageUpdate: true,
    toolOutlivesPrompt: antigravityToolOutlivesPrompt,
    // agy sometimes loses the terminal update or wake for a background command, which would
    // hold the turn in Working forever. 30 minutes still leaves long commands room.
    postSettleCommandHold: {
      timeout: "30 minutes",
      isCommand: antigravityCommandOutlivesPrompt,
    },
    // session/cancel ends the agent's running commands, so only Stop sends it once the prompt
    // has ended. A message sent while a command runs leaves the command alone.
    preserveRuntimeOnSettledInterrupt: true,
    // Recycle agy on explicit Stop so an off-by-one/wedged prompt cannot poison later turns.
    restartRuntimeAfterInterrupt: true,
    // `agy acp` reads a prompt sent mid-turn as a steer; cancel-and-restart killed its subagents.
    steersWithPrompt: antigravitySteersWithPrompt,
    promptSteerBoundary: createAntigravityPromptSteerBoundary,
    ...(options.onSessionEvent === undefined
      ? {}
      : {
          onSessionEvent: (event, cwd, context) => {
            const isLocalSession =
              isAntigravityLocalGatewayModeKey(context?.runtimeModeKey) ||
              (context?.providerSessionId !== undefined &&
                relayRuntimes.get(context.providerSessionId)?.mode === "local_gateway");
            if (isLocalSession && event._tag === "ConfigOptionsUpdated") {
              return Effect.void;
            }
            return options.onSessionEvent!(event, cwd, context);
          },
        }),
    applyModelSelection: Effect.fn("AntigravityAdapter.applyModelSelection")(function* ({
      runtime,
      modelSelection,
    }) {
      const defaultModel = yield* options.defaultModel;
      const requestedModel =
        modelSelection.model === ANTIGRAVITY_DEFAULT_MODEL ? undefined : modelSelection.model;
      const localLaunch =
        requestedModel === undefined ? undefined : yield* lookupLocalLaunch(requestedModel);
      const appliedModel = yield* applyAntigravityAcpModelSelection({
        runtime,
        model: localLaunch?.launch.modelId ?? requestedModel,
        defaultModel,
        ...(localLaunch === undefined ? {} : { localGateway: true }),
        mapError: (cause) => cause,
      });
      yield* applyAntigravityThinkingLevel({
        runtime,
        modelSelection,
        appliedModel,
        models: yield* options.models ?? Effect.succeed([]),
      });
      return appliedModel;
    }),
    sessionModeForPolicy: (policy) => antigravityPermissionMode(policy.runtimeMode),
    runtimeModeForSessionMode: antigravityRuntimeModeForSessionMode,
    clientFileSystem: {
      readTextFile: (request, cwd, extraRoots) =>
        readAntigravityClientTextFile({
          fileSystem: options.fileSystem,
          path: options.path,
          cwd,
          allowedRoots: antigravityClientFileRoots(cwd, extraRoots),
          request,
        }),
    },
    permissionDisposition: antigravityPermissionDisposition,
    approvalOptions: antigravityApprovalOptions,
    approvalPresentation: antigravityApprovalPresentation,
    extractPermissionQuestion: (request) => {
      const question = extractAntigravityUserInputQuestion(request);
      if (question === undefined) return undefined;
      return {
        question,
        respond: (answers) => makeAntigravityUserInputResponse(request, answers),
      };
    },
    extractElicitationForm: extractAntigravityElicitationForm,
    normalizeToolCall: normalizeAntigravityToolCall,
    extractSubagentUpdate: extractAntigravitySubagentUpdate,
    supportsImagePrompts: true,
    compactViaAdvertisedCommand: true,
    requiresSignIn: isAntigravitySignInRequiredError,
    promptFailure: antigravityPromptFailure,
    checksVersionAtHandshake: true,
    // Antigravity can leave a prompt open without updates; long tools and approvals pause this.
    promptInactivityTimeout: "15 minutes",
    geminiPromptUsage: true,
    ...(profileDirectory === undefined
      ? {}
      : {
          // Verify silent prompts shortly after usage_update closes a reply instead of waiting 15m.
          unsettledReplyVerifyGrace: "10 seconds",
          watchPromptOutcome: (sessionId, turnStart) =>
            watchAntigravityPromptOutcome(profileDirectory, sessionId, turnStart),
          steerWasRead: antigravitySteerWasRead,
          subagentsOutlivingPrompt: Effect.fn("AntigravityAdapter.subagentsOutlivingPrompt")(
            function* ({
              sessionId,
              nativeTaskIds,
              childSessionIds,
              parkedChildrenOnly,
              parkedTaskIds,
            }) {
              const { models, ...report } = yield* readAntigravityChildrenAtWork({
                profileDirectory,
                rootSessionId: sessionId,
                toolCallIds: nativeTaskIds,
                ...(childSessionIds === undefined ? {} : { childSessionIds }),
                ...(parkedChildrenOnly === undefined ? {} : { parkedChildrenOnly }),
                ...(parkedTaskIds === undefined ? {} : { parkedTaskIds }),
              });
              if (models === undefined) return report;
              const catalog = options.models === undefined ? [] : yield* options.models;
              return {
                ...report,
                models: new Map(
                  [...models].map(([taskId, model]) => [
                    taskId,
                    {
                      model,
                      modelSelection: subagentModelSelection(options.instanceId, catalog, model),
                    },
                  ]),
                ),
              };
            },
          ),
          toolMayChangeOutlivingSubagents: antigravityToolMayChangeOutlivingSubagents,
          outlivingSubagentsAtWork: ({ sessionId }) =>
            readAntigravityDetachedChildrenAtWork({ profileDirectory, rootSessionId: sessionId }),
          readSubagentTranscript: wrapSubagentTranscriptReader(
            profileDirectory,
            readAntigravitySubagentTranscript,
          ),
          makeSubagentTranscriptBatch: () =>
            wrapSubagentTranscriptReader(
              profileDirectory,
              makeAntigravitySubagentTranscriptBatch(),
            ),
          hasPendingReply: (sessionId, promptSentAt) =>
            readAntigravityPendingReply({
              profileDirectory,
              sessionId,
              promptSentAt,
            }),
          backgroundTaskToolCallId: (sessionId, taskId) =>
            readAntigravityBackgroundTaskToolCallId({ profileDirectory, sessionId, taskId }),
          readPromptBackgroundActivity: (sessionId: string, agentStartedAt: number) =>
            readAntigravityPromptBackgroundActivity({
              profileDirectory,
              rootSessionId: sessionId,
              agentStartedAt,
            }),
          executedModel: (sessionId: string) =>
            readAntigravityExecutedModel({ profileDirectory, sessionId }),
          readFirstStepUsage: (sessionId, turnStart) =>
            readAntigravityFirstStepUsage(profileDirectory, sessionId, turnStart),
          migrateSessionWorkspace: ({ nativeThreadId, fromCwd, toCwd }) =>
            migrateAntigravitySessionWorkspace({
              profileDirectory,
              sessionId: nativeThreadId,
              fromCwd,
              toCwd,
            }).pipe(
              Effect.provideService(FileSystem.FileSystem, options.fileSystem),
              Effect.provideService(Path.Path, options.path),
              Effect.asVoid,
            ),
        }),
  };
}

export const makeAntigravityAdapter = Effect.fn("makeAntigravityAdapter")(function* (
  options: AntigravityAdapterOptions,
) {
  const services: AntigravityFlavorServices = {
    random: yield* SecureRandom.SecureRandom,
    fileSystem: yield* FileSystem.FileSystem,
    path: yield* Path.Path,
    host: yield* ProviderHost.ProviderHost,
    mcpSessions: Option.getOrUndefined(
      yield* Effect.serviceOption(McpProviderSessions.McpProviderSessions),
    ),
    cliproxyLocalModels:
      options.cliproxyLocalModels ??
      Option.getOrUndefined(yield* Effect.serviceOption(CliproxyLocalModels.CliproxyLocalModels)),
  };
  return yield* makeAcpAdapter({
    instanceId: options.instanceId,
    flavor: makeAntigravityAcpAdapterFlavor({ ...options, ...services }),
    selfInvocation: options.selfInvocation,
    ...(options.environment === undefined ? {} : { environment: options.environment }),
    ...(options.nativeLogging === undefined ? {} : { nativeLogging: options.nativeLogging }),
    ...(options.continuationRequests === undefined
      ? {}
      : { continuationRequests: options.continuationRequests }),
  });
});
