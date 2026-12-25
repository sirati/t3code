import {
  ANTIGRAVITY_DEFAULT_MODEL,
  ProviderDriverKind,
  ProviderInstanceId,
  type ModelSelection,
  type OrchestrationV2ProviderThreadNativeMetadata,
  type ProviderSessionId,
  type ProviderSetupError,
  type ServerProviderModel,
} from "@t3tools/contracts";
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
import type { AntigravityAuth } from "../../provider/AntigravityAuth.ts";
import type * as AcpSessionRuntime from "@t3tools/provider-acp/server/AcpSessionRuntime";
import {
  antigravityAppendsSystemPrompt,
  antigravityPermissionDisposition,
  antigravityPermissionMode,
  antigravityRuntimeModeForSessionMode,
  antigravitySteersWithPrompt,
  applyAntigravityAcpModelSelection,
  buildAntigravityPrompt,
  legacyAntigravityFamily,
  type AntigravityAcpRuntimeInput,
  waitForAntigravityProfileMcpServers,
} from "../../provider/acp/AntigravityAcpSupport.ts";
import {
  ANTIGRAVITY_SUBAGENT_BATCH_TITLE,
  antigravitySubagentLaunches,
  describeAntigravitySubagentLaunches,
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
  CliproxyAccountPinStore,
  deriveAntigravityRelayInstanceId,
  extractAntigravityRelayAccountFromLog,
  isAntigravitySignInRequiredError,
  sanitizeAntigravityRelayInstance,
  sanitizeAntigravityRelayPinAccount,
  type CliproxyAccountPinStoreShape,
} from "../../provider/antigravityAuthSupport.ts";
import {
  makeAcpAdapter,
  type AcpAdapterFlavor,
  type AcpAdapterRuntimeInput,
} from "@t3tools/provider-acp/server/adapter";

import { AntigravityProviderCapabilities } from "../../provider/acp/AntigravityConfig.ts";

const ANTIGRAVITY_IDLE_TIMEOUT_MS = 30 * 60_000;
const ANTIGRAVITY_PROVIDER = ProviderDriverKind.make("antigravity");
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
  "spawn" | "childProcessSpawner"
> & {
  readonly processEnvironment?: NodeJS.ProcessEnv;
  readonly profileMcpLogFile?: string;
  readonly session?: NonNullable<AcpAdapterRuntimeInput["session"]>;
  readonly initialModelSelection?: ModelSelection;
  readonly targetModel?: string;
  readonly pinAccount?: string;
  readonly relayInstance?: string;
};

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
  readonly makeRuntime: (
    input: AntigravityAdapterRuntimeInput,
  ) => Effect.Effect<
    AcpSessionRuntime.AcpSessionRuntime["Service"],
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
    session?: { readonly resumed: boolean },
  ) => Effect.Effect<void>;
  readonly onSessionEvent?: AcpAdapterFlavor["onSessionEvent"];
  readonly nativeLogging?: Parameters<typeof makeAcpAdapter>[0]["nativeLogging"];
  readonly continuationRequests?: Parameters<typeof makeAcpAdapter>[0]["continuationRequests"];
  /** The agent's GEMINI_HOME. Its session logs show turns that ended on an upstream error. */
  readonly profileDirectory?: string;
  /** Picks up a session the session keeper held through a server restart. */
  readonly keptTurn?: AcpAdapterFlavor["keptTurn"];
  readonly isDetaching?: AcpAdapterFlavor["isDetaching"];
  readonly releaseIdleKeptSession?: AcpAdapterFlavor["releaseIdleKeptSession"];
  readonly isReattaching?: (providerSessionId: ProviderSessionId) => boolean;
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

function formatAntigravityFirstForkPromptNotice(input: {
  readonly appDataDir: string;
  readonly forkSessionId: string;
  readonly path: Pick<Path.Path, "join">;
}): string | undefined {
  const forkSessionId = input.forkSessionId.trim();
  const appDataDir = input.appDataDir.trim();
  if (forkSessionId.length === 0 || appDataDir.length === 0) return undefined;
  const artifactDirectoryPath = input.path.join(appDataDir, "brain", forkSessionId);
  return `[Fork session info: your real Conversation ID is \`${forkSessionId}\` and your Artifact Directory Path is \`${artifactDirectoryPath}\` (use this path for artifacts, scratch files, and transcripts instead of the parent ID in \`<user_information>\`).]`;
}

interface AntigravityFlavorServices {
  readonly random: SecureRandom.SecureRandom["Service"];
  readonly fileSystem: FileSystem.FileSystem;
  readonly path: Path.Path;
  readonly host: ProviderHost.ProviderHost["Service"];
  readonly mcpSessions?: McpProviderSessions.McpProviderSessions["Service"] | undefined;
}

export function makeAntigravityAcpAdapterFlavor(
  options: AntigravityAdapterOptions & AntigravityFlavorServices,
): AcpAdapterFlavor {
  const { profileDirectory } = options;
  let sessionHasAsyncInboxSystemPrompt = false;
  interface ActiveAntigravityRelayRuntime {
    readonly relayInstance: string;
    readonly pinStore: CliproxyAccountPinStoreShape;
    readonly resolveAccount: () => Effect.Effect<string | undefined>;
    acpSessionId: string | undefined;
    ownerSessionId: string | undefined;
    lastProbedAccount: string | undefined;
    accountProbeDirty: boolean;
  }
  const relayRuntimes = new Map<ProviderSessionId, ActiveAntigravityRelayRuntime>();
  const antigravityClientFileRoots = (cwd: string | null, extraRoots: ReadonlyArray<string>) => [
    ...(cwd === null ? [] : [cwd]),
    ...extraRoots,
    options.host.paths.attachmentsDir,
  ];
  const makeRuntime = Effect.fn("AntigravityAdapter.makeRuntime")(
    function* (input: AcpAdapterRuntimeInput) {
      const scope = yield* Scope.fork(yield* Effect.scope);
      const profileMcpLogFile =
        profileDirectory === undefined
          ? undefined
          : options.path.join(
              profileDirectory,
              "antigravity-acp",
              "log",
              `acp-server-t3-${yield* options.random.uuidV4()}.log`,
            );
      const reattaching =
        input.session !== undefined &&
        options.isReattaching?.(input.session.providerSessionId) === true;
      // A reattached agy process already finished its initial MCP startup before the restart.
      let profileMcpChecked = profileDirectory === undefined || reattaching;
      let stopProfileMcpWait: Deferred.Deferred<void> | undefined;
      const requestedModel = input.initialModelSelection?.model;
      const targetModel =
        requestedModel === undefined
          ? undefined
          : requestedModel === ANTIGRAVITY_DEFAULT_MODEL || requestedModel === "default"
            ? yield* options.defaultModel
            : requestedModel;
      const resumedRelayInstance =
        input.resumeSessionId === undefined
          ? undefined
          : (sanitizeAntigravityRelayInstance(
              input.resumeNativeMetadata?.cliproxyRelayInstanceId,
            ) ?? deriveAntigravityRelayInstanceId(input.resumeSessionId));
      const relayInstance = resumedRelayInstance ?? (yield* options.random.uuidV4());
      const scopedThreadId = yield* AgentScopeThreadId;
      const pinStore = yield* CliproxyAccountPinStore;
      const persistedServingAccount =
        input.resumeSessionId === undefined
          ? undefined
          : sanitizeAntigravityRelayPinAccount(
              input.resumeNativeMetadata?.cliproxyServingAccountId,
            );
      let pinAccount =
        input.resumeSessionId === undefined
          ? scopedThreadId === undefined
            ? undefined
            : pinStore.getPinnedAccount(scopedThreadId)
          : ((scopedThreadId === undefined
              ? undefined
              : pinStore.getBoundAccount(scopedThreadId)) ??
            persistedServingAccount ??
            (scopedThreadId === undefined ? undefined : pinStore.getPinnedAccount(scopedThreadId)));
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
              relayInstance,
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
      const resolveAccount = Effect.fn("AntigravityAdapter.resolveRelayAccount")(function* () {
        const fromRelay =
          options.resolveRelayAccount === undefined
            ? undefined
            : yield* options
                .resolveRelayAccount({
                  threadId: scopedThreadId,
                  relayInstance,
                  acpSessionId: runtimeState.acpSessionId,
                  profileMcpLogFile,
                  processEnvironment: input.processEnvironment,
                })
                .pipe(Effect.orElseSucceed(() => undefined));
        const safeFromRelay = sanitizeAntigravityRelayPinAccount(fromRelay);
        if (safeFromRelay !== undefined) return safeFromRelay;
        return yield* readLogAccount;
      });
      const runtimeState: ActiveAntigravityRelayRuntime = {
        relayInstance,
        pinStore,
        resolveAccount,
        acpSessionId: input.resumeSessionId,
        ownerSessionId: input.resumeSessionId,
        lastProbedAccount: undefined,
        accountProbeDirty: true,
      };
      const providerSessionId = input.session?.providerSessionId;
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
          if (!runtimeState.accountProbeDirty && runtimeState.lastProbedAccount !== undefined) {
            return runtimeState.lastProbedAccount;
          }
          const resolved = yield* runtimeState.resolveAccount();
          if (resolved !== undefined) {
            runtimeState.lastProbedAccount = resolved;
            runtimeState.accountProbeDirty = false;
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
      const asyncInboxAvailable =
        options.mcpSessions === undefined ? false : yield* options.mcpSessions.isAsyncInboxActive;
      sessionHasAsyncInboxSystemPrompt = asyncInboxAvailable;
      const runtime = yield* options
        .withProcess(
          Scope.close(scope, Exit.void),
          options.makeRuntime({
            ...input,
            ...(profileMcpLogFile === undefined ? {} : { profileMcpLogFile }),
            ...(targetModel === undefined ? {} : { targetModel }),
            ...(pinAccount === undefined ? {} : { pinAccount }),
            relayInstance,
            clientFileReads: true,
            sessionSystemPromptAppend: buildAntigravitySessionSystemPromptAppend({
              asyncInboxAvailable,
            }),
            eagerMcpServers: ["t3-code"],
          }),
        )
        .pipe(Effect.provideService(Scope.Scope, scope));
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
            runtimeState.accountProbeDirty = true;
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
              runtimeState.accountProbeDirty = true;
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
              runtimeState.acpSessionId = started.sessionId;
              if (runtimeState.ownerSessionId === undefined) {
                runtimeState.ownerSessionId = started.sessionId;
              }
            }).pipe(
              Effect.andThen(
                options.onSessionStarted?.(started, input.cwd, {
                  resumed:
                    input.resumeSessionId !== undefined &&
                    started.sessionId === input.resumeSessionId,
                }) ?? Effect.void,
              ),
            ),
          ),
        ),
        resumeSession: Effect.fn("AntigravityAdapter.resumeSession")(
          function* (
            sessionId: Parameters<typeof runtime.resumeSession>[0],
            activationOptions?: Parameters<typeof runtime.resumeSession>[1],
          ) {
            if (
              !reattaching &&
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
          },
          Effect.tap((started) =>
            Effect.sync(() => {
              runtimeState.acpSessionId = started.sessionId;
              if (runtimeState.ownerSessionId === undefined) {
                runtimeState.ownerSessionId = started.sessionId;
              }
            }),
          ),
        ),
        loadSession: Effect.fn("AntigravityAdapter.loadSession")(
          function* (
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
          },
          Effect.tap((started) =>
            Effect.sync(() => {
              runtimeState.acpSessionId = started.sessionId;
              if (runtimeState.ownerSessionId === undefined) {
                runtimeState.ownerSessionId = started.sessionId;
              }
            }),
          ),
        ),
      } satisfies typeof runtime;
    },
    Effect.provideService(SecureRandom.SecureRandom, options.random),
    Effect.mapError((cause): EffectAcpErrors.AcpError =>
      cause._tag === "ProviderSetupError"
        ? new EffectAcpErrors.AcpTransportError({ detail: cause.detail, cause })
        : cause,
    ),
  );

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
        if (runtimeState !== undefined) {
          runtimeState.acpSessionId = sessionId;
        }
        const pinStore = runtimeState?.pinStore ?? (yield* CliproxyAccountPinStore);
        if (
          afterTurn === true &&
          runtimeState !== undefined &&
          (runtimeState.accountProbeDirty || runtimeState.lastProbedAccount === undefined)
        ) {
          const probed = yield* runtimeState
            .resolveAccount()
            .pipe(Effect.orElseSucceed(() => undefined));
          if (probed !== undefined) {
            runtimeState.lastProbedAccount = probed;
            runtimeState.accountProbeDirty = false;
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
            runtimeState !== undefined &&
            runtimeState.ownerSessionId !== sourceSessionId &&
            runtimeState.relayInstance !== sourceRelayInstanceId
              ? runtimeState.relayInstance
              : undefined;
          if (runtimeRelay !== undefined && runtimeState !== undefined) {
            runtimeState.ownerSessionId = sessionId;
          }
          cliproxyRelayInstanceId = runtimeRelay ?? deriveAntigravityRelayInstanceId(sessionId);
        } else {
          if (runtimeState !== undefined && runtimeState.ownerSessionId === undefined) {
            runtimeState.ownerSessionId = sessionId;
          }
          cliproxyRelayInstanceId =
            runtimeState?.relayInstance ??
            sanitizeAntigravityRelayInstance(current?.cliproxyRelayInstanceId) ??
            deriveAntigravityRelayInstanceId(sessionId);
        }
        const cliproxyServingAccountId =
          runtimeState?.lastProbedAccount ??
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
    ...(options.onSessionEvent === undefined ? {} : { onSessionEvent: options.onSessionEvent }),
    applyModelSelection: Effect.fn("AntigravityAdapter.applyModelSelection")(function* ({
      runtime,
      modelSelection,
    }) {
      const defaultModel = yield* options.defaultModel;
      return yield* applyAntigravityAcpModelSelection({
        runtime,
        model:
          modelSelection.model === ANTIGRAVITY_DEFAULT_MODEL ? undefined : modelSelection.model,
        defaultModel,
        mapError: (cause) => cause,
      });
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
          subagentsOutlivingPrompt: ({
            sessionId,
            nativeTaskIds,
            childSessionIds,
            parkedChildrenOnly,
            parkedTaskIds,
          }) =>
            readAntigravityChildrenAtWork({
              profileDirectory,
              rootSessionId: sessionId,
              toolCallIds: nativeTaskIds,
              ...(childSessionIds === undefined ? {} : { childSessionIds }),
              ...(parkedChildrenOnly === undefined ? {} : { parkedChildrenOnly }),
              ...(parkedTaskIds === undefined ? {} : { parkedTaskIds }),
            }),
          toolMayChangeOutlivingSubagents: antigravityToolMayChangeOutlivingSubagents,
          outlivingSubagentsAtWork: ({ sessionId }) =>
            readAntigravityDetachedChildrenAtWork({ profileDirectory, rootSessionId: sessionId }),
          readSubagentTranscript: Effect.fn("AntigravityAdapter.readSubagentTranscript")(
            function* ({ sessionId, ...input }) {
              const transcript = yield* readAntigravitySubagentTranscript({
                ...input,
                profileDirectory,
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
            },
          ),
          hasPendingReply: (sessionId: string) =>
            readAntigravityPendingReply({
              profileDirectory,
              sessionId,
            }),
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
          formatFirstForkPromptNotice: (nativeSessionId) =>
            formatAntigravityFirstForkPromptNotice({
              appDataDir: options.path.join(
                options.path.resolve(profileDirectory),
                "antigravity-acp",
              ),
              forkSessionId: nativeSessionId,
              path: options.path,
            }),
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
  };
  return yield* makeAcpAdapter({
    instanceId: options.instanceId,
    flavor: makeAntigravityAcpAdapterFlavor({ ...options, ...services }),
    selfInvocation: options.selfInvocation,
    ...(options.nativeLogging === undefined ? {} : { nativeLogging: options.nativeLogging }),
    ...(options.continuationRequests === undefined
      ? {}
      : { continuationRequests: options.continuationRequests }),
  });
});
