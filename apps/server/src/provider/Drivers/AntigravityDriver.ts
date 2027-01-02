import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import { ANTIGRAVITY_DEFAULT_MODEL } from "@t3tools/contracts/model";
import { ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import { RuntimeMode } from "@t3tools/contracts/providerPolicy";
import { type ProviderInstallState, ProviderSetupError } from "@t3tools/contracts/providerSetup";
import type { ServerProvider } from "@t3tools/contracts/server";
import { AntigravitySettings } from "@t3tools/contracts/settings";
import { settingsSecretLiteral } from "@t3tools/contracts/settingsSecretValue";
import {
  createProviderVersionAdvisory,
  homebrewOwnershipFromCommandPath,
  isNixStoreCommandPath,
  makeManualOnlyProviderMaintenanceCapabilities,
  makeProviderMaintenanceCapabilities,
  normalizeCommandPath,
  type ProviderMaintenanceCapabilities,
} from "@t3tools/provider-core/server/maintenanceResolver";
import type { ProviderMaintenanceManagedAction } from "@t3tools/provider-core/server/maintenance";
import { writeFileStringAtomically } from "@t3tools/shared/atomicWrite";
import { AgentScope, AgentScopeThreadId } from "@t3tools/shared/AgentScope";
import * as HostProcess from "@t3tools/shared/HostProcess";
import {
  NodeRuntimeUnavailableError,
  nodeRuntimeUnavailableMessage,
  resolveNodeExecutable,
  resolveSelfInvocation,
} from "@t3tools/shared/nodeRuntime";
import { resolveSpawnCommand } from "@t3tools/shared/shell";
import * as Digest from "effect/crypto/Digest";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Equal from "effect/Equal";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Option from "effect/Option";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import type { McpServer } from "effect-acp/compat";
import * as AcpErrors from "effect-acp/errors";

import {
  makeLazyProviderAdapter,
  makeLazyProviderTextGeneration,
} from "@t3tools/provider-core/server/lazyAdapter";
import { acpSelectionTransition } from "@t3tools/provider-core/server/selectionTransition";
import * as ProviderHost from "@t3tools/provider-core/server/ProviderHost";
import {
  antigravityExpandsSkillsConfigHome,
  antigravityModelOptions,
  AntigravityProviderCapabilities,
  antigravityServesT3Code,
  antigravitySessionMode,
  antigravitySharesProcess,
  isAntigravityTextGenerationAvailable,
  legacyAntigravityFamily,
  OPEN_MODEL_ACCESS_RELEASE,
} from "../acp/AntigravityConfig.ts";
import { AGENT_SHELL_HISTORY_ENVIRONMENT } from "../agentShellHistory.ts";
import { makeAntigravityAuth, type AntigravityAuth } from "../AntigravityAuth.ts";
import * as AntigravityInstallation from "../AntigravityInstallation.ts";
import { isLauncherExecutable } from "../localBinaryProbe.ts";
import { brokenRuntimeError } from "../providerCompatibility.ts";
import * as AntigravityUsage from "./AntigravityUsage.ts";
import {
  ANTIGRAVITY_HELPER_RESOURCE_MESSAGE,
  AntigravityHelperResourceError,
  antigravityAuthConfigIssue,
  antigravityAuthLabel,
  antigravityAuthUsesBrowser,
  antigravityRelayTargetFromEnv,
  buildAntigravityAcpSpawnInput,
  buildAntigravityGatewayUrl,
  CliproxyAccountPinStore,
  discoverAntigravityRelayTargetFromProfileLogs,
  hasAntigravityRelayUrl,
  isAntigravitySignInRequiredError,
  isDirectGoogleAntigravityEnv,
  prepareAntigravityProfile,
  probeAntigravityRelayStatusAccount,
  resolveAntigravityInstanceDirectories,
  sanitizeAntigravityRelayPinAccount,
  splitSessionEnvironment,
  type AntigravityAuthConfig,
  type AntigravityLocalGatewayConfig,
} from "../antigravityAuthSupport.ts";
import * as SecretResolver from "@t3tools/secret-provider-core/server/SecretResolver";
import {
  CliproxyProviderModelsFetch,
  CliproxyProviderModelsLookup,
  fetchCliproxyProviderModelsFromSettings,
  makeCliproxyAffinityLookup,
  mergeLocalModelsIntoProviderModels,
} from "../../usage/cliproxyApi.ts";
import * as CliproxyLocalModels from "../../usage/CliproxyLocalModels.ts";
import type { AntigravityAcpRuntimeInput } from "../acp/AntigravityAcpSupport.ts";
import { makeAntigravitySessionShell } from "../acp/AntigravitySessionShell.ts";
import type * as AcpSessionRuntime from "@t3tools/provider-acp/server/AcpSessionRuntime";
import { makeSharedAcpProcesses } from "@t3tools/provider-acp/server/SharedAcpProcess";
import type { ServerProviderDraft } from "@t3tools/provider-core/server/snapshotProbe";
import {
  removeAntigravitySessionFiles,
  retireAntigravityRuntimeTempDirs,
} from "../acp/AntigravitySessionFiles.ts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";
import {
  antigravityLocalGatewayModeKey,
  isAntigravityLocalGatewayModeKey,
  resolveAntigravityLocalGatewayFromLaunch,
  type AntigravityAdapterOptions,
  type AntigravityAdapterRuntimeInput,
} from "../../orchestration-v2/Adapters/AntigravityAdapter.ts";
import { ProviderDriverError } from "../Errors.ts";
import { makeAcpKeeperSpawner, unscopedAgentScope } from "../acpKeeper.ts";
import { DevShellEnvironment, mergeDevShellEnvironment } from "../DevShellEnvironment.ts";
import { SessionKeeper } from "../SessionKeeper.ts";
import {
  AntigravityProbeIncompatibility,
  extractAntigravityThinkingConfigFromModel,
  makeAntigravityProvider,
  type AntigravityCliproxyCatalogResult,
  type AntigravityThinkingLevels,
} from "../AntigravityProvider.ts";
import { makeAntigravityUsageProbe } from "../antigravityUsageLimits.ts";
import * as ProviderEventLoggers from "@t3tools/provider-core/server/ProviderEventLoggers";
import * as ModelCatalog from "@t3tools/provider-core/server/ModelCatalog";
import {
  defaultProviderContinuationIdentity,
  type ProviderDriver,
  type ProviderInstance,
} from "@t3tools/provider-core/server/driver";
import {
  mergeProviderInstanceEnvironment,
  withVendorCliInstallPath,
} from "@t3tools/provider-core/server/instanceEnvironment";
import { expandHomePath } from "@t3tools/provider-core/server/pathExpansion";
import { DeferringFailedCheck } from "@t3tools/provider-core/server/managedProvider";
import { withInstanceIdentity } from "@t3tools/provider-core/server/instanceIdentity";
import { readProviderStatusCache, resolveProviderStatusCachePath } from "../providerStatusCache.ts";
import { discoverAntigravitySkills, resolveAntigravityUserHome } from "./AntigravitySkills.ts";

const DRIVER = ProviderDriverKind.make("antigravity");
const decodeSettings = Schema.decodeSync(AntigravitySettings);
const isNodeRuntimeUnavailableError = Schema.is(NodeRuntimeUnavailableError);
const isAntigravityHelperResourceError = Schema.is(AntigravityHelperResourceError);
const isAcpRequestError = Schema.is(AcpErrors.AcpRequestError);
const isProviderSetupError = Schema.is(ProviderSetupError);
const isAcpErrorDetails = Schema.is(Schema.Struct({ details: Schema.String }));
/**
 * Threads that agree on this share a process. While agy connects a session's HTTP MCP servers it
 * starts no turn in any session, for up to 10 seconds, so a dead server only slows its own users.
 * T3's own address for a server differs per worktree, so its name counts there.
 */
const sharedProcessKey = (
  executable: AntigravityInstallation.AntigravityExecutable,
  { process, session }: ReturnType<typeof splitSessionEnvironment>,
  mcpServers: ReadonlyArray<McpServer>,
) =>
  JSON.stringify([
    executable.executablePath,
    executable.version,
    process,
    mcpServers
      .map((server) => {
        const url = "url" in server ? String(server.url) : "";
        return url.startsWith(`${session.T3_ACP_MCP_ENDPOINT}/`) ? String(server.name) : url;
      })
      .toSorted(),
  ]);

const RememberedRuntimeModes = Schema.fromJsonString(
  Schema.Struct({ authMethod: Schema.String, modes: Schema.Array(RuntimeMode) }),
);
const decodeRememberedRuntimeModes = Schema.decodeUnknownOption(RememberedRuntimeModes);
const encodeRememberedRuntimeModes = Schema.encodeSync(RememberedRuntimeModes);
const REFRESH_FAILED =
  "Could not refresh Antigravity models. The previous model list is unchanged.";
const PYTHON_SOCKS_REQUIRED = "python-socks is required to use a SOCKS proxy";

const INSTALLING_PHASES: ReadonlySet<ProviderInstallState["phase"]> = new Set([
  "downloading",
  "extracting",
  "verifying",
]);

const manualAntigravityMaintenance = makeManualOnlyProviderMaintenanceCapabilities({
  provider: DRIVER,
  packageName: null,
});

// The runner extends the host env, so the key must be present as undefined to be removed.
function antigravityPathUpdateEnv(env: NodeJS.ProcessEnv): NodeJS.ProcessEnv {
  const next: NodeJS.ProcessEnv = { ...env, AGY_CLI_DISABLE_AUTO_UPDATE: undefined };
  for (const key of [...Object.keys(env), ...Object.keys(process.env)]) {
    if (key.toUpperCase() === "AGY_CLI_DISABLE_AUTO_UPDATE") next[key] = undefined;
  }
  return next;
}

function antigravityPathMaintenanceCapabilities(input: {
  readonly executablePath: string;
  readonly latestVersion: string | null;
  readonly lookupLatestVersion: Effect.Effect<string | null>;
  readonly env: NodeJS.ProcessEnv;
  readonly platform: NodeJS.Platform;
}): ProviderMaintenanceCapabilities {
  return {
    ...makeProviderMaintenanceCapabilities({
      provider: DRIVER,
      packageName: null,
      updateExecutable: input.executablePath,
      updateArgs: ["update"],
      updateLockKey: `${DRIVER}-path:${normalizeCommandPath(input.executablePath)}`,
      updateCommand: "agy update",
      platform: input.platform,
      env: antigravityPathUpdateEnv(input.env),
      latestVersion: input.latestVersion,
      lookupLatestVersion: input.lookupLatestVersion,
    }),
    latestVersionCacheKey: `${DRIVER}-cli-manifest`,
    requireVerifiedLatestVersion: true,
  };
}

function isAntigravityOfficialStandalonePath(input: {
  readonly realCommandPath: string;
  readonly platform: NodeJS.Platform;
  readonly userHome: string;
  readonly realUserHome: string;
  readonly localAppData: string | null;
  readonly realLocalAppData: string | null;
  readonly path: Pick<Path.Path, "join">;
}): boolean {
  if (input.platform === "win32") {
    const normalizedReal = normalizeCommandPath(input.realCommandPath);
    const roots = [
      input.localAppData,
      input.realLocalAppData,
      ...(input.localAppData === null
        ? [
            input.path.join(input.userHome, "AppData", "Local"),
            input.path.join(input.realUserHome, "AppData", "Local"),
          ]
        : []),
    ].filter((root): root is string => root !== null);
    return roots.some(
      (root) =>
        normalizedReal === normalizeCommandPath(input.path.join(root, "agy", "bin", "agy.exe")),
    );
  }
  return [
    input.path.join(input.userHome, ".local", "bin", "agy"),
    input.path.join(input.realUserHome, ".local", "bin", "agy"),
  ].some((candidate) => input.realCommandPath === candidate);
}

// Prove standalone ownership before offering `agy update`; leave package-managed, wrapped,
// read-only, or non-standard PATH installs manual-only.
const resolveAntigravityPathMaintenance = Effect.fn(
  "AntigravityDriver.resolveAntigravityPathMaintenance",
)(function* (input: {
  readonly executablePath: string;
  readonly latestVersion: string | null;
  readonly lookupLatestVersion: Effect.Effect<string | null>;
  readonly env: NodeJS.ProcessEnv;
  readonly platform: NodeJS.Platform;
  readonly userHome: string;
  readonly fileSystem: FileSystem.FileSystem;
  readonly path: Path.Path;
}): Effect.fn.Return<ProviderMaintenanceCapabilities> {
  const manual = (installPath?: string) =>
    makeManualOnlyProviderMaintenanceCapabilities({
      provider: DRIVER,
      packageName: null,
      ...(installPath ? { installPath } : {}),
    });
  const realCommandPath = yield* input.fileSystem
    .realPath(input.executablePath)
    .pipe(Effect.orElseSucceed(() => null));
  if (realCommandPath === null) {
    return manual(input.executablePath);
  }
  const commandPaths = [input.executablePath, realCommandPath];
  if (
    commandPaths.some(isNixStoreCommandPath) ||
    homebrewOwnershipFromCommandPath(realCommandPath) !== null
  ) {
    return manual(realCommandPath);
  }
  const launcher = yield* isLauncherExecutable({
    realExecutablePath: realCommandPath,
    platform: input.platform,
    fs: input.fileSystem,
    path: input.path,
  });
  if (launcher) {
    return manual(realCommandPath);
  }
  const realUserHome = yield* input.fileSystem
    .realPath(input.userHome)
    .pipe(Effect.orElseSucceed(() => input.userHome));
  const localAppData =
    input.platform === "win32"
      ? Object.entries(input.env)
          .findLast(([key]) => key.toUpperCase() === "LOCALAPPDATA")?.[1]
          ?.trim() || null
      : null;
  const realLocalAppData =
    localAppData === null
      ? null
      : yield* input.fileSystem
          .realPath(localAppData)
          .pipe(Effect.orElseSucceed(() => localAppData));
  if (
    !isAntigravityOfficialStandalonePath({
      realCommandPath,
      platform: input.platform,
      userHome: input.userHome,
      realUserHome,
      localAppData,
      realLocalAppData,
      path: input.path,
    })
  ) {
    return manual(realCommandPath);
  }
  const writable = yield* input.fileSystem.access(realCommandPath, { writable: true }).pipe(
    Effect.andThen(
      input.fileSystem.access(input.path.dirname(realCommandPath), { writable: true }),
    ),
    Effect.as(true),
    Effect.orElseSucceed(() => false),
  );
  if (!writable) {
    return manual(realCommandPath);
  }
  return antigravityPathMaintenanceCapabilities({
    executablePath: realCommandPath,
    latestVersion: input.latestVersion,
    lookupLatestVersion: input.lookupLatestVersion,
    env: input.env,
    platform: input.platform,
  });
});

interface AntigravityActiveObservation {
  readonly executable: AntigravityInstallation.AntigravityExecutable;
  readonly pathCompatible: boolean;
  readonly pathMaintenance: ProviderMaintenanceCapabilities | undefined;
}

/**
 * The managed runtime can only move to the release the installation offers, so any other
 * version is behind it, the same rule as the setup section's update button.
 */
function antigravityManagedMaintenanceCapabilities(
  state: ProviderInstallState | undefined,
  run: ProviderMaintenanceManagedAction["run"],
): ProviderMaintenanceCapabilities {
  if (state?.installedVersion == null) return manualAntigravityMaintenance;
  return {
    ...manualAntigravityMaintenance,
    latestVersion: state.version,
    compareVersions: (current, latest) => (current === latest ? 0 : -1),
    managedUpdate: { lockKey: `${DRIVER}-managed`, run },
  };
}

// Route advisories by whichever runtime T3 resolves: standalone PATH `agy` updates via
// `agy update`, other PATH installs stay manual-only, and managed installs use the installer.
function withVersionAdvisory(input: {
  readonly snapshot: ServerProvider;
  readonly state: ProviderInstallState | undefined;
  readonly manifestLatestVersion: string | null;
  readonly activeObservation: AntigravityActiveObservation | undefined;
  readonly runManagedUpdate: ProviderMaintenanceManagedAction["run"];
}): ServerProvider {
  const { snapshot, state, manifestLatestVersion, activeObservation } = input;
  if (state === undefined) return snapshot;
  if (activeObservation?.executable.source === "path") {
    const currentVersion = activeObservation.executable.version ?? snapshot.version;
    if (!currentVersion || manifestLatestVersion === null) return snapshot;
    return {
      ...snapshot,
      versionAdvisory: createProviderVersionAdvisory({
        driver: DRIVER,
        currentVersion,
        latestVersion: manifestLatestVersion,
        checkedAt: snapshot.checkedAt,
        maintenanceCapabilities: activeObservation.pathMaintenance ?? manualAntigravityMaintenance,
      }),
    };
  }
  if (state.installedVersion == null || state.version === null) return snapshot;
  // Without an observed runtime (a disabled instance), the version shown is the one last saved,
  // which can be a PATH agy; the managed update then belongs only in the setup section.
  if (
    activeObservation === undefined &&
    snapshot.version !== null &&
    snapshot.version !== state.installedVersion
  ) {
    return snapshot;
  }
  return {
    ...snapshot,
    versionAdvisory: createProviderVersionAdvisory({
      driver: DRIVER,
      currentVersion: state.installedVersion,
      latestVersion: state.version,
      checkedAt: snapshot.checkedAt,
      maintenanceCapabilities: antigravityManagedMaintenanceCapabilities(
        state,
        input.runManagedUpdate,
      ),
    }),
  };
}

// Keep upstream diagnostics in cause; only recognized, fixed text reaches clients.
function refreshFailureDetail(cause: unknown) {
  return isAcpRequestError(cause) &&
    cause.operation === "receive-response" &&
    isAcpErrorDetails(cause.data) &&
    cause.data.details.includes(PYTHON_SOCKS_REQUIRED)
    ? `${REFRESH_FAILED} Antigravity reported: ${PYTHON_SOCKS_REQUIRED}`
    : REFRESH_FAILED;
}

export type AntigravityDriverEnv =
  | AntigravityInstallation.AntigravityInstallation
  | ProviderHost.ProviderHost
  | ChildProcessSpawner.ChildProcessSpawner
  | Digest.Digest
  | SecureRandom.SecureRandom
  | FileSystem.FileSystem
  | IdAllocator.IdAllocatorV2
  | McpProviderSessions.McpProviderSessions
  | ModelCatalog.ModelCatalog
  | Path.Path
  | ProviderEventLoggers.ProviderEventLoggers;

export const AntigravityDriver: ProviderDriver<
  AntigravitySettings,
  AntigravityDriverEnv,
  AntigravityUsage.AntigravityUsage
> = {
  driverKind: DRIVER,
  metadata: { displayName: "Antigravity", supportsMultipleInstances: true },
  configSchema: AntigravitySettings,
  defaultConfig: () => decodeSettings({}),
  usage: AntigravityUsage.antigravityUsageReader,
  create: Effect.fn("AntigravityDriver.create")(function* ({
    instanceId,
    displayName,
    accentColor,
    environment,
    enabled,
    usageAccess = Effect.succeed(false),
    config,
  }) {
    const digest = yield* Digest.Digest;
    const random = yield* SecureRandom.SecureRandom;
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
    const host = yield* ProviderHost.ProviderHost;
    const selfInvocation = yield* resolveSelfInvocation();
    const driverScope = yield* Effect.scope;
    const installation = yield* AntigravityInstallation.AntigravityInstallation;
    const loggers = yield* ProviderEventLoggers.ProviderEventLoggers;
    const modelCatalog = yield* ModelCatalog.ModelCatalog;
    const currentCatalog = modelCatalog.current(DRIVER);
    const continuationRequests = yield* ProviderContinuationRequests.ProviderContinuationRequests;
    const homeDirectory = yield* HostProcess.HomeDirectory;
    const credentialsPath = environment?.findLast(
      (entry) => entry.name.toUpperCase() === "GOOGLE_APPLICATION_CREDENTIALS",
    )?.value;
    const hostEnvironment = yield* HostProcess.Environment;
    const devShells = Option.getOrUndefined(yield* Effect.serviceOption(DevShellEnvironment));
    // With the session keeper on, agents outlive a server restart while they work.
    const sessionKeeper = Option.getOrUndefined(yield* Effect.serviceOption(SessionKeeper));
    const keeperPath = sessionKeeper?.keeperPath;
    const secretResolver = Option.getOrUndefined(
      yield* Effect.serviceOption(SecretResolver.SecretResolver),
    );
    const cliproxyAffinity = yield* makeCliproxyAffinityLookup({
      getSettings: host.settings.get.pipe(Effect.orElseSucceed(() => undefined)),
      secretResolver,
    });
    const cliproxyLocalModels = Option.getOrUndefined(
      yield* Effect.serviceOption(CliproxyLocalModels.CliproxyLocalModels),
    );
    const capturedCliproxyModelsLookup = yield* CliproxyProviderModelsLookup;
    const capturedCliproxyModelsFetch = yield* CliproxyProviderModelsFetch;
    const settings = { ...config, enabled } satisfies AntigravitySettings;
    const auth: AntigravityAuthConfig = {
      authMethod: settings.authMethod,
      // The instance registry has already read a referenced key from its secret provider.
      apiKey: settingsSecretLiteral(settings.apiKey),
      gcpProject: settings.gcpProject,
      gcpLocation: settings.gcpLocation,
      googleApplicationCredentials:
        typeof credentialsPath === "string"
          ? expandHomePath(credentialsPath.trim(), homeDirectory)
          : undefined,
    };
    const authConfigIssue = antigravityAuthConfigIssue(auth);
    const processEnvironment = yield* withVendorCliInstallPath(
      yield* mergeProviderInstanceEnvironment(environment, hostEnvironment),
    );
    const hostPlatform = yield* HostProcess.Platform;
    const userHome = resolveAntigravityUserHome(hostPlatform, processEnvironment, homeDirectory);
    const directories = yield* resolveAntigravityInstanceDirectories(
      host.paths.stateDir,
      instanceId,
    ).pipe(
      Effect.provideService(Digest.Digest, digest),
      Effect.provideService(Path.Path, path),
      Effect.mapError(
        (cause) =>
          new ProviderDriverError({
            driver: DRIVER,
            instanceId,
            detail: "Could not resolve the Antigravity profile directory.",
            cause,
          }),
      ),
    );
    const profileDirectory = directories.profile;
    // Only a session reports whether agy offers Auto, so keep the last answer across restarts.
    const runtimeModesPath = path.join(profileDirectory, "t3-runtime-modes.json");
    const rememberedRuntimeModes = yield* fileSystem.readFileString(runtimeModesPath).pipe(
      Effect.map((contents) =>
        decodeRememberedRuntimeModes(contents).pipe(
          Option.filter((saved) => saved.authMethod === auth.authMethod),
          Option.map((saved) => saved.modes),
          Option.getOrUndefined,
        ),
      ),
      Effect.orElseSucceed(() => undefined),
    );
    // The health check does not run a PATH agy, so start from the metadata last saved.
    const cachedStatus = yield* resolveProviderStatusCachePath({
      cacheDir: host.paths.providerStatusCacheDir,
      instanceId,
    }).pipe(
      Effect.flatMap(readProviderStatusCache),
      Effect.provideService(FileSystem.FileSystem, fileSystem),
      Effect.provideService(Path.Path, path),
    );
    const rememberedMetadata =
      cachedStatus?.instanceId === instanceId &&
      cachedStatus.driver === DRIVER &&
      cachedStatus.auth.type === auth.authMethod
        ? {
            version: cachedStatus.version,
            slashCommands: cachedStatus.slashCommands,
            models: cachedStatus.models,
          }
        : undefined;
    const rememberedThinkingLevels: AntigravityThinkingLevels | undefined =
      cachedStatus?.instanceId === instanceId &&
      cachedStatus.driver === DRIVER &&
      cachedStatus.auth.type === auth.authMethod
        ? new Map(
            cachedStatus.models.flatMap((model) => {
              const thinking = extractAntigravityThinkingConfigFromModel(model);
              return thinking === undefined ? [] : ([[model.slug, thinking]] as const);
            }),
          )
        : undefined;
    for (const directory of [
      directories.runtimeTemp,
      path.join(profileDirectory, "antigravity-acp", "tmp"),
    ]) {
      const removeRetired = yield* retireAntigravityRuntimeTempDirs(directory).pipe(
        Effect.provideService(FileSystem.FileSystem, fileSystem),
        Effect.provideService(Path.Path, path),
      );
      yield* Effect.forkScoped(removeRetired);
    }
    const continuationIdentity = defaultProviderContinuationIdentity({
      driverKind: DRIVER,
      instanceId,
    });
    const stampIdentity = withInstanceIdentity({
      instanceId,
      driverKind: DRIVER,
      displayName,
      accentColor,
      continuationGroupKey: continuationIdentity.continuationKey,
    });
    // A custom executable path takes precedence over the managed runtime.
    const managedRuntimeState = installation.state.pipe(
      Effect.map((state) => (settings.binaryPath.trim() === "" ? state : undefined)),
    );
    const updateChecksEnabled = host.settings.get.pipe(
      Effect.map((current) => current.enableProviderUpdateChecks),
      Effect.orElseSucceed(() => true),
    );
    const updateManagedRuntime: ProviderMaintenanceManagedAction["run"] = Effect.fn(
      "AntigravityDriver.updateManagedRuntime",
    )(function* (onProgress) {
      const started = yield* installation.start;
      // Download progress repeats one state many times, so each phase reports once.
      const finished = yield* installation.changes.pipe(
        Stream.takeUntil(
          (state) =>
            state.operationId !== started.operationId || !INSTALLING_PHASES.has(state.phase),
        ),
        Stream.changesWith(
          (previous, next) => previous.phase === next.phase && previous.message === next.message,
        ),
        Stream.tap((state) =>
          state.message !== null && INSTALLING_PHASES.has(state.phase)
            ? onProgress(state.message)
            : Effect.void,
        ),
        Stream.runLast,
        Effect.map(Option.getOrElse(() => started)),
      );
      if (finished.phase !== "succeeded") {
        return yield* new AntigravityInstallation.AntigravityInstallationError({
          operation: "update",
          detail: finished.message ?? "Could not update the Antigravity runtime.",
        });
      }
    });
    let activeObservation: AntigravityActiveObservation | undefined;
    const resolveMaintenance = Effect.gen(function* () {
      const initial = yield* managedRuntimeState;
      if (initial === undefined) return manualAntigravityMaintenance;
      // Resolving can spawn PATH probes; a disabled instance must not launch `agy`.
      if (!settings.enabled) {
        return antigravityManagedMaintenanceCapabilities(initial, updateManagedRuntime);
      }
      const resolved = yield* installation
        .resolve(settings.binaryPath, processEnvironment)
        .pipe(Effect.option);
      // Resolving re-reads active.json and can refresh the managed installation state.
      const state = (yield* managedRuntimeState) ?? initial;
      if (Option.isSome(resolved)) {
        if (resolved.value.source === "path") {
          return yield* resolveAntigravityPathMaintenance({
            executablePath: resolved.value.executablePath,
            // Defer to the live channel lookup so a withdrawn or unreachable manifest cannot
            // fall back to a stale cached version during one-click `agy update`.
            latestVersion: null,
            lookupLatestVersion: installation.fetchChannelVersion,
            env: processEnvironment,
            platform: hostPlatform,
            userHome,
            fileSystem,
            path,
          });
        }
        if (resolved.value.source === "managed") {
          return antigravityManagedMaintenanceCapabilities(state, updateManagedRuntime);
        }
        return manualAntigravityMaintenance;
      }
      return antigravityManagedMaintenanceCapabilities(state, updateManagedRuntime);
    });
    const classifyModels = (draft: ServerProviderDraft) =>
      Effect.all([
        currentCatalog,
        managedRuntimeState,
        installation.latestVersion,
        updateChecksEnabled,
        draft.installed && settings.enabled && cliproxyLocalModels !== undefined
          ? cliproxyLocalModels.getModelsForHarness("antigravity")
          : Effect.succeed([]),
      ]).pipe(
        Effect.map(([catalog, state, manifestLatestVersion, checksEnabled, localModels]) => {
          const listed = draft.models.map((model) => model.slug);
          const stamped = stampIdentity(
            // The manifest default can be a runtime 1.3 ID; it marks the listed model it belongs to.
            ModelCatalog.applyModelCatalog(draft, catalog, {
              family: (slug) =>
                listed.includes(slug) ? slug : (legacyAntigravityFamily(listed, slug) ?? slug),
            }),
          );
          const snapshot =
            draft.installed && settings.enabled
              ? {
                  ...stamped,
                  models: mergeLocalModelsIntoProviderModels(
                    "antigravity",
                    stamped.models,
                    localModels,
                  ),
                }
              : stamped;
          // A discarded failed check keeps the ready draft, so keep the observation that produced
          // it; an accepted missing-runtime result marks the draft not installed.
          const observation = draft.installed ? activeObservation : undefined;
          const canInstall =
            installation.supported &&
            settings.binaryPath.trim() === "" &&
            !(observation?.pathCompatible ?? false);
          return withVersionAdvisory({
            snapshot: {
              ...snapshot,
              setup: {
                ...snapshot.setup,
                canAuthenticate: snapshot.setup?.canAuthenticate ?? true,
                canInstall,
              },
            },
            state: checksEnabled ? state : undefined,
            manifestLatestVersion: checksEnabled ? manifestLatestVersion : null,
            activeObservation: observation,
            runManagedUpdate: updateManagedRuntime,
          });
        }),
      );

    const loadAcpSupport = Effect.tryPromise({
      try: () => import("../acp/AntigravityAcpSupport.ts"),
      catch: (cause) =>
        new ProviderSetupError({
          instanceId,
          operation: "start",
          detail: "Could not load Antigravity's ACP support.",
          cause,
        }),
    });

    const prepareSpawn = Effect.fn("AntigravityDriver.prepareSpawn")(function* (input: {
      readonly cwd: string;
      readonly baseEnv: NodeJS.ProcessEnv;
      readonly profileMcpLogFile?: string | undefined;
      readonly includeDevShell?: boolean | undefined;
      readonly targetModel?: string | undefined;
      readonly pinAccount?: string | undefined;
      readonly relayInstance?: string | undefined;
      readonly localGateway?: AntigravityLocalGatewayConfig | undefined;
      readonly isLocalGateway?: boolean | undefined;
    }): Effect.fn.Return<
      {
        readonly executable: AntigravityInstallation.AntigravityExecutable;
        readonly spawn: AcpSessionRuntime.AcpSpawnInput;
        readonly profileMcpNames: ReadonlyArray<string>;
      },
      AcpErrors.AcpError | ProviderSetupError,
      Scope.Scope
    > {
      const { targetModel, pinAccount, relayInstance, localGateway, isLocalGateway } = input;
      const localGatewayMode = localGateway !== undefined || isLocalGateway === true;
      if (!localGatewayMode && authConfigIssue !== null) {
        return yield* new ProviderSetupError({
          instanceId,
          operation: "configure",
          detail: authConfigIssue,
        });
      }
      // Thread variables affect the child environment, while health and startup select the same provider executable.
      const executable = yield* installation.acquire(settings.binaryPath, processEnvironment).pipe(
        Effect.mapError(
          (cause) =>
            new ProviderSetupError({
              instanceId,
              operation: "resolve",
              detail: cause.detail,
              cause,
            }),
        ),
      );
      const devShellsDirectory =
        devShells?.environment.BASH_ENV !== undefined &&
        path.isAbsolute(devShells.environment.BASH_ENV)
          ? path.dirname(devShells.environment.BASH_ENV)
          : undefined;
      const profile = yield* prepareAntigravityProfile({
        profileDirectory,
        baseEnv: processEnvironment,
        auth,
        userHome,
        ...(devShellsDirectory !== undefined ? { sandboxReadOnlyPaths: [devShellsDirectory] } : {}),
      }).pipe(
        Effect.provideService(FileSystem.FileSystem, fileSystem),
        Effect.provideService(Path.Path, path),
        Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner),
        Effect.mapError((cause) =>
          isNodeRuntimeUnavailableError(cause.cause)
            ? new ProviderSetupError({
                instanceId,
                operation: "start",
                detail: nodeRuntimeUnavailableMessage("Antigravity sign-in"),
                cause,
              })
            : isAntigravityHelperResourceError(cause.cause)
              ? new ProviderSetupError({
                  instanceId,
                  operation: "start",
                  detail: ANTIGRAVITY_HELPER_RESOURCE_MESSAGE,
                  cause,
                })
              : cause,
        ),
      );
      // Read after the profile is prepared: on Windows that copies the user's current mcp_config.json.
      const { readAntigravityProfileMcpNames } = yield* loadAcpSupport;
      const profileMcpNames = yield* readAntigravityProfileMcpNames(profileDirectory).pipe(
        Effect.provideService(FileSystem.FileSystem, fileSystem),
        Effect.provideService(Path.Path, path),
        Effect.orElseSucceed((): ReadonlyArray<string> => []),
      );
      const logFile =
        input.profileMcpLogFile === undefined
          ? undefined
          : yield* fileSystem
              .makeDirectory(path.dirname(input.profileMcpLogFile), { recursive: true })
              .pipe(
                Effect.as(input.profileMcpLogFile),
                Effect.orElseSucceed(() => undefined),
              );
      const spawnBaseEnv =
        input.includeDevShell === true
          ? mergeDevShellEnvironment(input.baseEnv, devShells?.environment, hostEnvironment, {
              skipExecutable: executable.executablePath,
            })
          : input.baseEnv;
      return {
        executable,
        profileMcpNames,
        spawn: buildAntigravityAcpSpawnInput({
          installation: executable,
          profile,
          cwd: input.cwd,
          baseEnv: { ...spawnBaseEnv, ...AGENT_SHELL_HISTORY_ENVIRONMENT },
          auth,
          logFile,
          ...(localGatewayMode
            ? localGateway === undefined
              ? {}
              : { localGateway }
            : {
                targetModel,
                pinAccount,
                relayInstance,
              }),
        }),
      };
    });

    const runtimeIncompatibility = Effect.fn("AntigravityDriver.runtimeIncompatibility")(function* (
      executable: AntigravityInstallation.AntigravityExecutable,
      version: string | null | undefined,
    ) {
      if (!version) return;
      const advisory = yield* installation.compatibility(version);
      const action =
        executable.source === "managed"
          ? "Update it in Antigravity setup"
          : `Update the Antigravity executable at ${executable.executablePath}`;
      const refused = brokenRuntimeError({
        instanceId,
        name: "Antigravity",
        version,
        advisory,
        action,
      });
      if (refused) return refused;
      if (!antigravityServesT3Code(version)) {
        return new ProviderSetupError({
          instanceId,
          operation: "runtime",
          detail: `Antigravity ${version} only serves allowlisted editors, not T3 Code. ${action} to ${OPEN_MODEL_ACCESS_RELEASE.join(".")} or newer, then retry.`,
        });
      }
    });

    const externalExecutableIdentity = Effect.fn("AntigravityDriver.externalExecutableIdentity")(
      function* (executablePath: string) {
        const target = yield* fileSystem.realPath(executablePath);
        const info = yield* fileSystem.stat(target);
        return {
          executablePath,
          target,
          device: info.dev,
          inode: info.ino.valueOrUndefined,
          size: info.size,
          modifiedAt: info.mtime.valueOrUndefined?.getTime(),
        };
      },
      Effect.orElseSucceed(() => undefined),
    );
    let nextExternalAttempt = 0;
    let completedExternalAttempt = 0;
    type ExternalExecutableIdentity = NonNullable<
      Effect.Success<ReturnType<typeof externalExecutableIdentity>>
    >;
    let rejectedExternalRuntime:
      | { readonly identity: ExternalExecutableIdentity; readonly version: string }
      | undefined;

    const sharedProcesses = yield* makeSharedAcpProcesses<{
      readonly shell: Effect.Success<ReturnType<typeof makeAntigravitySessionShell>>;
      readonly logFile: string | undefined;
      readonly csrfToken: string | undefined;
    }>();

    const startSharedProcess = Effect.fn("AntigravityDriver.startSharedProcess")(function* (
      spawnAcpAgent: (typeof AcpSessionRuntime)["spawnAcpAgent"],
      spawn: AcpSessionRuntime.AcpSpawnInput & { readonly env: NodeJS.ProcessEnv },
      logFile: string | undefined,
      csrfToken: string | undefined,
    ) {
      const shell = yield* makeAntigravitySessionShell({
        directory: directories.shells,
        environment: spawn.env,
      }).pipe(
        Effect.provideService(FileSystem.FileSystem, fileSystem),
        Effect.provideService(Path.Path, path),
        Effect.provideService(HostProcess.Platform, hostPlatform),
        Effect.mapError(
          (cause) =>
            new AcpErrors.AcpTransportError({
              detail: "Could not prepare the shell for Antigravity's commands.",
              cause,
            }),
        ),
      );
      const agent = yield* spawnAcpAgent(
        { ...spawn, env: { ...spawn.env, ...shell.environment } },
        { shared: true },
      ).pipe(Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner));
      return { launch: { shell, logFile, csrfToken }, agent };
    });

    const makeRuntime = Effect.fn("AntigravityDriver.makeRuntime")(function* (
      input: AntigravityAdapterRuntimeInput,
      options?: { readonly shareProcess: boolean },
    ): Effect.fn.Return<
      Effect.Success<ReturnType<AntigravityAdapterOptions["makeRuntime"]>>,
      AcpErrors.AcpError | ProviderSetupError,
      Scope.Scope
    > {
      // `buildAntigravityAcpSpawnInput` sets `extendEnv: false`, so thread variables and project
      // dev-shell hooks only reach the agent's shell through `baseEnv`.
      const {
        processEnvironment: threadEnvironment,
        profileMcpLogFile,
        profileMcpCsrfToken,
        targetModel,
        pinAccount,
        relayInstance,
        initialModelSelection,
        session,
        localGateway: explicitLocalGateway,
        isLocalGateway: explicitIsLocalGateway,
        ...runtimeInput
      } = input;
      if (devShells !== undefined) {
        yield* devShells.prepare(runtimeInput.cwd);
      }
      const mergedBaseEnv =
        threadEnvironment === undefined
          ? processEnvironment
          : { ...processEnvironment, ...threadEnvironment };
      const requestedModel = targetModel ?? initialModelSelection?.model;
      let resolvedLocalGateway = explicitLocalGateway;
      if (
        resolvedLocalGateway === undefined &&
        explicitIsLocalGateway !== true &&
        requestedModel !== undefined &&
        cliproxyLocalModels !== undefined
      ) {
        const localLaunch = yield* cliproxyLocalModels.resolveLaunchSpec(
          "antigravity",
          requestedModel,
        );
        if (localLaunch !== undefined) {
          const resolved = yield* resolveAntigravityLocalGatewayFromLaunch({
            instanceId,
            resolved: localLaunch,
            env: mergedBaseEnv,
          });
          resolvedLocalGateway = { gatewayUrl: resolved.gatewayUrl, apiKey: resolved.apiKey };
        }
      }
      const localGatewayMode =
        resolvedLocalGateway !== undefined || explicitIsLocalGateway === true;
      const relayConfigured =
        !localGatewayMode &&
        auth.authMethod === "oauth-personal" &&
        hasAntigravityRelayUrl(mergedBaseEnv);
      const scopedThreadId = yield* AgentScopeThreadId;
      let resolvedPinAccount: string | undefined;
      let resolvedRelayInstance: string | undefined;
      if (relayConfigured) {
        const pinStore = yield* CliproxyAccountPinStore;
        resolvedPinAccount =
          pinAccount ??
          (scopedThreadId === undefined ? undefined : pinStore.getPinnedAccount(scopedThreadId));
        resolvedRelayInstance = relayInstance ?? (yield* random.uuidV4());
      }
      const { executable, spawn, profileMcpNames } = yield* prepareSpawn({
        cwd: runtimeInput.cwd,
        baseEnv: mergedBaseEnv,
        profileMcpLogFile,
        includeDevShell: true,
        targetModel: localGatewayMode ? undefined : requestedModel,
        pinAccount: resolvedPinAccount,
        relayInstance: resolvedRelayInstance,
        localGateway: resolvedLocalGateway,
        isLocalGateway: localGatewayMode,
      });
      // Kept out of `spawn`: a token of its own in the shared process key would stop all sharing.
      const csrfEnvironment =
        profileMcpCsrfToken === undefined
          ? {}
          : { ANTIGRAVITY_SERVER_CSRF_TOKEN: profileMcpCsrfToken };
      const agentScope = yield* AgentScope;
      const kept =
        sessionKeeper === undefined || keeperPath === undefined || session === undefined
          ? undefined
          : makeAcpKeeperSpawner({
              spawner,
              keeper: sessionKeeper,
              keeperPath,
              agentScope,
              threadId: scopedThreadId,
              providerSessionId: session.providerSessionId,
              driver: DRIVER,
              activity: session.activity,
              ...(session.onDetach === undefined ? {} : { onDetach: session.onDetach }),
            });
      const { makeAntigravityAcpRuntime, spawnAcpAgent } = yield* loadAcpSupport;
      let sharedLogFile: string | undefined;
      let sharedCsrfToken: string | undefined;
      const mcpServers = (runtimeInput.httpMcpServers ?? []).filter(
        (server) => !profileMcpNames.includes(String(server.name)),
      );
      const canShareProcess =
        options?.shareProcess === true && !localGatewayMode && kept === undefined;
      const shared =
        canShareProcess &&
        antigravitySharesProcess({
          platform: hostPlatform,
          authMethod: auth.authMethod,
          version: executable.version,
          environment: processEnvironment,
          mcpServers,
        })
          ? splitSessionEnvironment(spawn.env ?? {}, processEnvironment)
          : undefined;
      const isSharedProcess = shared !== undefined && !relayConfigured;
      const runtime = yield* makeAntigravityAcpRuntime({
        ...runtimeInput,
        authMethod: auth.authMethod,
        ...(localGatewayMode ? { localGateway: true } : {}),
        childProcessSpawner: kept ?? spawner,
        spawn: { ...spawn, env: { ...spawn.env, ...csrfEnvironment } },
        profileMcpNames,
        ...(shared === undefined
          ? {}
          : {
              threadId: shared.session.T3CODE_THREAD_ID,
              connect: sharedProcesses
                .connect({
                  key: sharedProcessKey(executable, shared, mcpServers),
                  start: startSharedProcess(
                    spawnAcpAgent,
                    // The process outlives this thread, so it must not hold on to its worktree.
                    {
                      ...spawn,
                      cwd: profileDirectory,
                      env: { ...shared.process, ...csrfEnvironment },
                    },
                    profileMcpLogFile,
                    profileMcpCsrfToken,
                  ),
                  onSession: ({ shell }, sessionId) =>
                    shell.setSessionEnvironment(sessionId, shared.session).pipe(
                      Effect.catch((cause) =>
                        Effect.logWarning("Antigravity commands will lack their thread variables", {
                          cause,
                        }),
                      ),
                    ),
                })
                .pipe(
                  Effect.map(({ launch, agent }) => {
                    sharedLogFile = launch.logFile;
                    sharedCsrfToken = launch.csrfToken;
                    return agent;
                  }),
                ),
            }),
      }).pipe(
        // The keeper spawner scoped the agent already, in a scope that outlives the server.
        Effect.provideService(
          AgentScope,
          kept === undefined ? agentScope : unscopedAgentScope(agentScope),
        ),
      );
      const startCompatible = Effect.fn("AntigravityDriver.startCompatible")(function* () {
        // A launcher can select a different runtime based on the thread's environment.
        const observeVersion = executable.version === null && threadEnvironment === undefined;
        const attempt = observeVersion ? ++nextExternalAttempt : 0;
        const identity = observeVersion
          ? yield* externalExecutableIdentity(executable.executablePath)
          : undefined;
        const version = (yield* runtime.initialize()).agentInfo?.version;
        const refused = yield* runtimeIncompatibility(executable, version);
        // An unversioned or late handshake cannot supersede a known version.
        if (version && identity && attempt > completedExternalAttempt) {
          completedExternalAttempt = attempt;
          rejectedExternalRuntime = refused ? { identity, version } : undefined;
        }
        if (refused) {
          return yield* new AcpErrors.AcpTransportError({ detail: refused.detail, cause: refused });
        }
        return yield* runtime.start();
      });
      return {
        ...runtime,
        profileMcpLogFile: sharedLogFile,
        profileMcpCsrfToken: sharedCsrfToken,
        isSharedProcess,
        prompt: (payload, promptOptions) =>
          devShells === undefined
            ? runtime.prompt(payload, promptOptions)
            : devShells
                .prepare(runtimeInput.cwd)
                .pipe(Effect.andThen(runtime.prompt(payload, promptOptions))),
        setMode: (modeId: string) =>
          runtime.getModeState.pipe(
            Effect.flatMap((modeState) =>
              runtime.setMode(antigravitySessionMode(modeId, modeState)),
            ),
          ),
        start: () =>
          startCompatible().pipe(
            Effect.tapError((cause): Effect.Effect<void> =>
              !localGatewayMode &&
              runtimeInput.onAuthorizationUrl === undefined &&
              isAntigravitySignInRequiredError(cause)
                ? provider.onAuthRequired
                : Effect.void,
            ),
          ),
      };
    });

    const makeDisposableRuntime = Effect.fn("AntigravityDriver.makeDisposableRuntime")(function* (
      input: Pick<AntigravityAcpRuntimeInput, "onAuthorizationUrl">,
    ) {
      const cwd = yield* fileSystem
        .makeTempDirectoryScoped({ prefix: "t3-antigravity-setup-" })
        .pipe(
          Effect.mapError(
            (cause) =>
              new ProviderSetupError({
                instanceId,
                operation: "start",
                detail: "Could not create an Antigravity setup workspace.",
                cause,
              }),
          ),
        );
      let sessionId: string | undefined;
      yield* Effect.addFinalizer(() =>
        removeAntigravitySessionFiles({
          profileDirectory,
          sessionId,
          cwd,
        }).pipe(
          Effect.provideService(FileSystem.FileSystem, fileSystem),
          Effect.provideService(Path.Path, path),
        ),
      );
      const runtime = yield* makeRuntime({
        cwd,
        mcpServers: [],
        ...(input.onAuthorizationUrl ? { onAuthorizationUrl: input.onAuthorizationUrl } : {}),
      });
      return {
        ...runtime,
        start: () =>
          runtime.start().pipe(
            Effect.tap((started) =>
              Effect.sync(() => {
                sessionId = started.sessionId;
              }),
            ),
          ),
      };
    });

    // The agy CLI ignores T3's browser helper during ACP `authenticate`, so Google sign-in runs its
    // remote-friendly `--login`, which stores the sign-in where the ACP process reads it.
    const codeLogin = Effect.fn("AntigravityDriver.codeLogin")(function* (input: {
      readonly onAuthorizationUrl: (url: string) => Effect.Effect<void, AcpErrors.AcpError>;
    }) {
      if (auth.authMethod !== "oauth-personal") return undefined;
      const cwd = yield* fileSystem
        .makeTempDirectoryScoped({ prefix: "t3-antigravity-login-" })
        .pipe(
          Effect.mapError(
            (cause) =>
              new ProviderSetupError({
                instanceId,
                operation: "start",
                detail: "Could not create an Antigravity setup workspace.",
                cause,
              }),
          ),
        );
      const { spawn } = yield* prepareSpawn({ cwd, baseEnv: processEnvironment });
      const failed = (detail: string, cause?: unknown) =>
        new ProviderSetupError({ instanceId, operation: "start", detail, cause });
      // Without a display it prints the link only, instead of opening a browser on this machine.
      const { DISPLAY: _display, WAYLAND_DISPLAY: _wayland, ...env } = spawn.env ?? {};
      const resolvedLogin = yield* resolveSpawnCommand(spawn.command, [...spawn.args, "--login"], {
        env,
      }).pipe(Effect.provideService(HostProcess.Platform, hostPlatform));
      const child = yield* spawner
        .spawn(
          ChildProcess.make(resolvedLogin.command, resolvedLogin.args, {
            cwd,
            env,
            extendEnv: false,
            shell: resolvedLogin.shell,
          }),
        )
        .pipe(Effect.mapError((cause) => failed("Could not start Antigravity sign-in.", cause)));
      const code = yield* Deferred.make<string>();
      yield* Stream.fromEffect(Deferred.await(code)).pipe(
        Stream.map((response) => `${response}\n`),
        Stream.encodeText,
        Stream.run(child.stdin),
        Effect.ignore,
        Effect.forkScoped,
      );
      let blockedByConfiguration = false;
      const output = yield* child.stdout.pipe(
        Stream.decodeText(),
        Stream.splitLines,
        Stream.map((line) => line.trim()),
        Stream.runForEach((line) => {
          if (line.includes("sign-in isn't available in this configuration")) {
            blockedByConfiguration = true;
          }
          return line.startsWith("https://accounts.google.com/")
            ? input.onAuthorizationUrl(line)
            : Effect.void;
        }),
        Effect.forkScoped,
      );
      yield* Stream.runDrain(child.stderr).pipe(Effect.ignore, Effect.forkScoped);
      return {
        submit: (response: string) => Deferred.succeed(code, response).pipe(Effect.asVoid),
        completed: Effect.gen(function* () {
          // Stdout closes when the process exits, or this fails first on an unusable link.
          yield* Fiber.join(output).pipe(
            Effect.mapError((cause) =>
              failed("Antigravity returned an invalid Google sign-in link.", cause),
            ),
          );
          const exitCode = yield* child.exitCode.pipe(
            Effect.mapError((cause) => failed("Antigravity sign-in stopped unexpectedly.", cause)),
          );
          if (Number(exitCode) !== 0) {
            return yield* failed(
              blockedByConfiguration
                ? "Antigravity's configuration does not allow Google sign-in. A custom gateway (AGY_LLM_GATEWAY_URL) is a common cause."
                : "Antigravity could not finish Google sign-in. Start sign-in again.",
            );
          }
        }),
      };
    });

    const publishCatalog = Effect.fn("AntigravityDriver.publishCatalog")(function* (
      started: AcpSessionRuntime.AcpSessionRuntimeStartResult,
      runtime: Pick<
        AcpSessionRuntime.AcpSessionRuntime["Service"],
        "getEvents" | "drainEvents" | "setModel"
      >,
    ) {
      yield* provider.onSessionStarted(started);
      yield* authFlow.onSignedInElsewhere;
      yield* Stream.runForEach(runtime.getEvents(), (event) => {
        if (event._tag === "EventStreamBarrier") {
          return Deferred.succeed(event.acknowledge, undefined).pipe(Effect.asVoid);
        }
        if (event._tag === "ConfigOptionsUpdated") {
          return provider.onConfigOptionsUpdated(event.configOptions, { fromCatalogProbe: true });
        }
        return event._tag === "AvailableCommandsUpdated"
          ? provider.onAvailableCommands(event.availableCommands)
          : Effect.void;
      }).pipe(Effect.forkScoped);
      // Thinking levels differ per model and are reported only for the selected one.
      const configOptions = started.sessionSetupResult.configOptions ?? [];
      const current = configOptions.find((option) => option.id === "model")?.currentValue;
      const otherModels = antigravityModelOptions(configOptions).filter(
        (model) => model.value !== current,
      );
      if (typeof current === "string" && otherModels.length > 0) {
        for (const model of otherModels) {
          yield* runtime.setModel(model.value).pipe(Effect.ignore);
        }
        yield* runtime.setModel(current).pipe(Effect.ignore);
      }
      yield* runtime.drainEvents;
    }, Effect.scoped);

    const authFlow: AntigravityAuth = yield* makeAntigravityAuth({
      instanceId,
      makeRuntime: makeDisposableRuntime,
      // A new sign-in may be another account; drop any in-flight quota read first.
      onAuthenticated: (started, runtime) =>
        Effect.suspend(() => provider.onSignedIn).pipe(
          Effect.andThen(publishCatalog(started, runtime)),
        ),
      onSignedOut: Effect.suspend(() => provider.onSignedOut),
      usesBrowser: antigravityAuthUsesBrowser(auth.authMethod),
      codeLogin,
    });

    // Health checks must not open an ACP session; PATH agy only runs a cached --version / acp --help probe.
    const probe = Effect.gen(function* () {
      yield* modelCatalog.refreshInBackground;
      if (authConfigIssue !== null) {
        return yield* new ProviderSetupError({
          instanceId,
          operation: "configure",
          detail: authConfigIssue,
        });
      }
      // Rate-limited and gated on the update-checks setting inside the installation. Runs before
      // resolution, so a managed runtime this release refuses is still offered its update.
      const managedState = yield* managedRuntimeState;
      const checkedBeforeResolve = managedState?.installedVersion != null;
      if (checkedBeforeResolve) {
        yield* Effect.forkIn(installation.checkForUpdate, driverScope);
      }
      // A deferred periodic failure may be discarded with the ready draft kept, so it keeps the
      // observation that produced that draft. Accepted failures replace it.
      const deferringFailure = yield* DeferringFailedCheck;
      const executable = yield* installation.resolve(settings.binaryPath, processEnvironment).pipe(
        Effect.tapError(() =>
          Effect.sync(() => {
            if (!deferringFailure) activeObservation = undefined;
          }),
        ),
        Effect.mapError(
          (cause) =>
            new ProviderSetupError({
              instanceId,
              operation: "resolve",
              detail: cause.detail,
              cause,
            }),
        ),
      );
      const pathMaintenance =
        executable.source === "path"
          ? yield* resolveAntigravityPathMaintenance({
              executablePath: executable.executablePath,
              latestVersion: null,
              lookupLatestVersion: installation.fetchChannelVersion,
              env: processEnvironment,
              platform: hostPlatform,
              userHome,
              fileSystem,
              path,
            })
          : undefined;
      if (managedState !== undefined && executable.source === "path" && !checkedBeforeResolve) {
        yield* Effect.forkIn(installation.checkForUpdate, driverScope);
      }
      const previousRejection = rejectedExternalRuntime;
      const identity =
        executable.version === null && previousRejection
          ? yield* externalExecutableIdentity(executable.executablePath)
          : undefined;
      const rememberedVersion =
        rejectedExternalRuntime && Equal.equals(rejectedExternalRuntime.identity, identity)
          ? rejectedExternalRuntime.version
          : undefined;
      const invalidatedVersion =
        previousRejection &&
        previousRejection === rejectedExternalRuntime &&
        identity &&
        rememberedVersion === undefined
          ? previousRejection.version
          : undefined;
      if (invalidatedVersion !== undefined || executable.version !== null) {
        rejectedExternalRuntime = undefined;
      }
      const version = executable.version ?? rememberedVersion;
      if (version) {
        const refused = yield* runtimeIncompatibility(executable, version);
        if (refused) {
          if (!deferringFailure) {
            activeObservation = { executable, pathCompatible: false, pathMaintenance };
          }
          return yield* new AntigravityProbeIncompatibility({ version, detail: refused.detail });
        }
      }
      activeObservation = {
        executable,
        pathCompatible: executable.source === "path" && executable.version !== null,
        pathMaintenance,
      };
      // Every session's profile needs Node.js for its browser helper; see prepareAntigravityProfile.
      yield* resolveNodeExecutable("Antigravity sign-in", processEnvironment).pipe(
        Effect.provideService(FileSystem.FileSystem, fileSystem),
        Effect.provideService(Path.Path, path),
        Effect.mapError(
          (cause) =>
            new ProviderSetupError({
              instanceId,
              operation: "start",
              detail: nodeRuntimeUnavailableMessage("Antigravity sign-in"),
              cause,
            }),
        ),
      );
      return {
        protocolVersion: 1,
        ...(invalidatedVersion === undefined ? {} : { invalidatedVersion }),
        agentCapabilities: {
          loadSession: true,
          promptCapabilities: { image: true, audio: true, embeddedContext: true },
          sessionCapabilities: { list: {}, resume: {} },
        },
        authMethods: [{ id: "oauth-personal", name: "Log in with Google" }],
        agentInfo: {
          name: "antigravity-acp",
          title: "Google Antigravity",
          version: version ?? "unknown",
        },
      };
    });

    const fetchCliproxyModels = Effect.fn("AntigravityDriver.fetchCliproxyModels")(function* () {
      if (
        auth.authMethod !== "oauth-personal" ||
        isDirectGoogleAntigravityEnv(processEnvironment)
      ) {
        return { active: false, catalog: null } satisfies AntigravityCliproxyCatalogResult;
      }
      const currentModelsLookup =
        (yield* CliproxyProviderModelsLookup) ?? capturedCliproxyModelsLookup;
      const currentModelsFetch = yield* CliproxyProviderModelsFetch;
      const fetchFn =
        currentModelsFetch === globalThis.fetch ? capturedCliproxyModelsFetch : currentModelsFetch;
      const relayTarget =
        antigravityRelayTargetFromEnv(processEnvironment) ??
        (yield* discoverAntigravityRelayTargetFromProfileLogs({
          acpDir: path.join(profileDirectory, "antigravity-acp"),
          allowLatestLogFallback: true,
        }).pipe(
          Effect.provideService(FileSystem.FileSystem, fileSystem),
          Effect.provideService(Path.Path, path),
        ));
      const serverSettings = yield* host.settings.get.pipe(Effect.orElseSucceed(() => undefined));
      const hasEnabledCliproxySource = Object.values(serverSettings?.usageLimitSources ?? {}).some(
        (source) => source.enabled && source.kind === "cliproxy",
      );
      if (currentModelsLookup === undefined && !hasEnabledCliproxySource) {
        return { active: false, catalog: null } satisfies AntigravityCliproxyCatalogResult;
      }
      const catalog = yield* fetchCliproxyProviderModelsFromSettings({
        getSettings: Effect.succeed(serverSettings),
        secretResolver,
        provider: "antigravity",
        ...(relayTarget === undefined ? {} : { endpointUrl: relayTarget.origin }),
        fetchFn,
      }).pipe(Effect.provideService(CliproxyProviderModelsLookup, currentModelsLookup));
      if (catalog !== null && catalog.models.length > 0) {
        return { active: true, catalog } satisfies AntigravityCliproxyCatalogResult;
      }
      if (relayTarget !== undefined) {
        return {
          active: true,
          catalog: null,
          transientFailure: true,
        } satisfies AntigravityCliproxyCatalogResult;
      }
      if (catalog !== null && catalog.credentialsEnabled === 0) {
        return { active: false, catalog: null } satisfies AntigravityCliproxyCatalogResult;
      }
      return {
        active: false,
        catalog: null,
        transientFailure: true,
      } satisfies AntigravityCliproxyCatalogResult;
    });

    const usage = yield* makeAntigravityUsageProbe({
      profileDirectory,
      authMethod: auth.authMethod,
      environment: processEnvironment,
      executable: installation.acquire(settings.binaryPath, processEnvironment),
    }).pipe(
      Effect.provideService(FileSystem.FileSystem, fileSystem),
      Effect.provideService(Path.Path, path),
      Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner),
    );
    const provider = yield* makeAntigravityProvider(settings, {
      environment: processEnvironment,
      stampIdentity: classifyModels,
      resolveMaintenance,
      canInstall: installation.supported && settings.binaryPath.trim() === "",
      snapshotInputChanges: Stream.merge(
        Stream.merge(
          Stream.merge(
            installation.changes.pipe(
              Stream.changesWith(
                (previous, next) =>
                  previous.version === next.version &&
                  previous.installedVersion === next.installedVersion,
              ),
            ),
            installation.latestVersionChanges.pipe(Stream.changes),
          ),
          cliproxyLocalModels?.streamChanges ?? Stream.empty,
        ),
        host.settings.changes.pipe(
          Stream.map((current) => current.enableProviderUpdateChecks),
          Stream.changes,
          Stream.tap((checksEnabled) =>
            checksEnabled
              ? managedRuntimeState.pipe(
                  Effect.flatMap((state) =>
                    state !== undefined &&
                    (state.installedVersion != null ||
                      activeObservation?.executable.source === "path")
                      ? Effect.forkIn(installation.checkForUpdate, driverScope)
                      : Effect.void,
                  ),
                )
              : Effect.void,
          ),
        ),
      ),
      probe,
      probeUsage: usage.probe,
      usageAccess,
      clearUsage: usage.clear,
      readAccountEmail: usage.accountEmail,
      auth: { type: auth.authMethod, label: antigravityAuthLabel(auth.authMethod) },
      ...(rememberedRuntimeModes ? { rememberedRuntimeModes } : {}),
      rememberRuntimeModes: (modes) =>
        writeFileStringAtomically({
          filePath: runtimeModesPath,
          contents: encodeRememberedRuntimeModes({ authMethod: auth.authMethod, modes }),
        }).pipe(
          Effect.provideService(FileSystem.FileSystem, fileSystem),
          Effect.provideService(Path.Path, path),
          Effect.catch(() => Effect.logWarning("Could not save Antigravity permission modes.")),
        ),
      ...(rememberedMetadata ? { rememberedMetadata } : {}),
      ...(rememberedThinkingLevels && rememberedThinkingLevels.size > 0
        ? { rememberedThinkingLevels }
        : {}),
      fetchCliproxyModels: fetchCliproxyModels(),
      supportsTextGeneration: isAntigravityTextGenerationAvailable(profileDirectory).pipe(
        Effect.provideService(FileSystem.FileSystem, fileSystem),
        Effect.provideService(Path.Path, path),
        Effect.orElseSucceed(() => false),
      ),
    }).pipe(
      Effect.mapError(
        (cause) =>
          new ProviderDriverError({
            driver: DRIVER,
            instanceId,
            detail: "Could not prepare the Antigravity provider status.",
            cause,
          }),
      ),
    );
    // The alias requests the model the picker shows as the default. The manifest default covers a
    // snapshot that has no default yet.
    const defaultModel = Effect.all([provider.snapshot.getSnapshot, currentCatalog]).pipe(
      Effect.map(
        ([snapshot, catalog]) =>
          snapshot.models.find((model) => model.aliases?.includes(ANTIGRAVITY_DEFAULT_MODEL))
            ?.slug ?? catalog?.defaultChatModel,
      ),
    );
    // Until a session reports models, the picker shows the ones last saved.
    const models = Effect.map(provider.snapshot.getSnapshot, (snapshot) =>
      snapshot.models.length > 0 ? snapshot.models : (rememberedMetadata?.models ?? []),
    );
    const supportsNativeGoals = provider.snapshot.getSnapshot.pipe(
      Effect.map(
        (snapshot) => snapshot.slashCommands?.some((command) => command.name === "goal") === true,
      ),
    );
    const orchestrationAdapter = yield* makeLazyProviderAdapter({
      instanceId,
      driver: DRIVER,
      checksVersionAtHandshake: true,
      getCapabilities: () =>
        supportsNativeGoals.pipe(
          Effect.map((nativeGoals) => ({
            ...AntigravityProviderCapabilities,
            turns: {
              ...AntigravityProviderCapabilities.turns,
              supportsNativeGoals: nativeGoals,
            },
          })),
        ),
      planSelectionTransition: Effect.fn("AntigravityDriver.planSelectionTransition")(
        function* (transition) {
          if (cliproxyLocalModels !== undefined) {
            const resolveModeKey = Effect.fnUntraced(function* (model: string) {
              const target =
                model === ANTIGRAVITY_DEFAULT_MODEL || model === "default"
                  ? yield* defaultModel
                  : model;
              if (target === undefined) return "subscription";
              const launch = yield* cliproxyLocalModels.resolveLaunchSpec("antigravity", target);
              if (launch === undefined) return "subscription";
              return antigravityLocalGatewayModeKey(
                buildAntigravityGatewayUrl(launch.hubOrigin, launch.launch.gatewayUrlPath),
              );
            });
            const [currentMode, targetMode] = yield* Effect.all([
              resolveModeKey(transition.current.model),
              resolveModeKey(transition.target.model),
            ]);
            if (currentMode !== targetMode) {
              return { type: "create_with_handoff" } as const;
            }
          }
          return acpSelectionTransition(transition);
        },
      ),
      loadModule: () =>
        Promise.all([
          import("../../orchestration-v2/Adapters/AntigravityAdapter.ts"),
          import("@t3tools/provider-acp/server/nativeLogging"),
        ]),
      create: Effect.fn("AntigravityDriver.createAdapter")(function* ([
        { makeAntigravityAdapter },
        { makeAcpNativeLoggerFactory },
      ]) {
        const makeNativeLogger = yield* makeAcpNativeLoggerFactory();
        return yield* makeAntigravityAdapter({
          instanceId,
          selfInvocation,
          environment: processEnvironment,
          makeRuntime: (input) => makeRuntime(input, { shareProcess: true }),
          withProcess: authFlow.withProcess,
          defaultModel,
          models,
          supportsNativeGoals,
          profileDirectory,
          processEnvironment,
          ...(cliproxyLocalModels === undefined ? {} : { cliproxyLocalModels }),
          resolveRelayAccount: (lookup) => {
            const mergedEnv =
              lookup.processEnvironment === undefined
                ? processEnvironment
                : { ...processEnvironment, ...lookup.processEnvironment };
            return Effect.gen(function* () {
              const fetchFn = yield* cliproxyAffinity.resolveFetch();
              return yield* probeAntigravityRelayStatusAccount({
                env: mergedEnv,
                profileDirectory,
                profileMcpLogFile: lookup.profileMcpLogFile,
                relayInstance: lookup.relayInstance,
                acpSessionId: lookup.acpSessionId,
                userHome,
                fetchFn,
                lookupSessionAffinity: ({ sessionId, endpointUrl }) =>
                  cliproxyAffinity.lookup({ sessionId, provider: "antigravity", endpointUrl }),
              }).pipe(
                Effect.provideService(FileSystem.FileSystem, fileSystem),
                Effect.provideService(Path.Path, path),
                Effect.filterOrElse(
                  (probed): probed is string => probed !== undefined,
                  () => usage.accountEmail.pipe(Effect.map(sanitizeAntigravityRelayPinAccount)),
                ),
              );
            });
          },
          onSessionStarted: (started, cwd, session) =>
            provider
              .onSessionStarted(started, cwd, session)
              .pipe(
                Effect.andThen(
                  session?.localGateway === true ? Effect.void : authFlow.onSignedInElsewhere,
                ),
              ),
          onSessionEvent: (event, cwd, context) => {
            if (event._tag === "ConfigOptionsUpdated") {
              return provider.onConfigOptionsUpdated(
                event.configOptions,
                isAntigravityLocalGatewayModeKey(context?.runtimeModeKey)
                  ? { localGateway: true }
                  : {},
              );
            }
            return event._tag === "AvailableCommandsUpdated"
              ? provider.onAvailableCommands(event.availableCommands, cwd)
              : Effect.void;
          },
          continuationRequests,
          ...(sessionKeeper === undefined || keeperPath === undefined
            ? {}
            : {
                keptTurn: ({ providerSessionId, providerThreadId }) =>
                  Effect.sync(() => {
                    const turns = sessionKeeper.reattachedTurns(
                      providerSessionId,
                      providerThreadId,
                    );
                    return turns === undefined
                      ? undefined
                      : {
                          promptInFlight: turns.nativeTurnIds.length > 0,
                          release: turns.release,
                          isAlive: sessionKeeper.isSessionAlive(providerSessionId),
                          ...(turns.consumer?.acpTurn === undefined
                            ? {}
                            : { acpTurn: turns.consumer.acpTurn }),
                          ...(turns.acpBackground === undefined
                            ? {}
                            : { acpBackground: turns.acpBackground }),
                        };
                  }),
                isDetaching: (providerSessionId) =>
                  sessionKeeper.isDetaching?.(providerSessionId) === true,
                releaseIdleKeptSession: (providerSessionId) =>
                  sessionKeeper.takeIdleReattach?.(providerSessionId) ??
                  sessionKeeper.releaseIdleReattach?.(providerSessionId),
                isReattaching: (providerSessionId) =>
                  sessionKeeper.peekReattach?.(providerSessionId) !== undefined ||
                  sessionKeeper.whenReattached(providerSessionId) !== undefined,
                isReattachingLocalGateway: (providerSessionId) =>
                  isAntigravityLocalGatewayModeKey(
                    sessionKeeper.peekReattach?.(providerSessionId)?.acpRuntimeModeKey,
                  ),
                keptRuntimeModeKey: (providerSessionId) =>
                  sessionKeeper.peekReattach?.(providerSessionId)?.acpRuntimeModeKey,
              }),
          nativeLogging: (threadId) =>
            makeNativeLogger({
              nativeEventLogger: loggers.native,
              provider: DRIVER,
              threadId,
            }),
        });
      }),
    });
    const textGeneration = yield* makeLazyProviderTextGeneration({
      driver: DRIVER,
      load: Effect.promise(() => import("../../textGeneration/AntigravityTextGeneration.ts")).pipe(
        Effect.flatMap(({ makeAntigravityTextGeneration }) =>
          makeAntigravityTextGeneration({
            profileDirectory,
            defaultModel,
            models,
            withProcess: authFlow.withProcess,
            makeRuntime: (cwd, targetModel) =>
              makeRuntime({
                cwd,
                mcpServers: [],
                ...(targetModel === undefined ? {} : { targetModel }),
              }),
          }),
        ),
      ),
    });

    const refreshModels = Effect.fn("AntigravityDriver.refreshModels")(
      function* () {
        const processScope = yield* Scope.make();
        yield* Effect.addFinalizer((exit) => Scope.close(processScope, exit));
        yield* authFlow
          .withProcess(
            Scope.close(processScope, Exit.void),
            Effect.gen(function* () {
              const runtime = yield* makeDisposableRuntime({});
              const started = yield* runtime.start();
              yield* publishCatalog(started, runtime);
            }),
          )
          .pipe(Effect.provideService(Scope.Scope, processScope));
      },
      Effect.scoped,
      Effect.timeoutOrElse({
        duration: "90 seconds",
        orElse: () =>
          Effect.fail(
            new ProviderDriverError({
              driver: DRIVER,
              instanceId,
              detail: "Antigravity model refresh timed out. Try again or check Google sign-in.",
            }),
          ),
      }),
      Effect.tapError((cause) =>
        isAntigravitySignInRequiredError(cause)
          ? provider.onAuthRequired
          : // The health check reports setup failures too, so re-run it to put this one on the card.
            cause._tag === "ProviderSetupError"
            ? provider.snapshot.refresh
            : Effect.void,
      ),
      Effect.mapError((cause) =>
        cause._tag === "ProviderDriverError"
          ? cause
          : new ProviderDriverError({
              driver: DRIVER,
              instanceId,
              detail: isAntigravitySignInRequiredError(cause)
                ? "Sign in to Antigravity in provider settings before refreshing models."
                : cause._tag === "ProviderSetupError" &&
                    (cause.operation === "configure" ||
                      cause.operation === "resolve" ||
                      cause.operation === "start")
                  ? cause.detail
                  : cause._tag === "AcpTransportError" &&
                      isProviderSetupError(cause.cause) &&
                      cause.cause.operation === "runtime"
                    ? cause.cause.detail
                    : refreshFailureDetail(cause),
              cause,
            }),
      ),
    );

    return {
      instanceId,
      driverKind: DRIVER,
      continuationIdentity,
      displayName,
      accentColor,
      enabled,
      snapshot: provider.snapshot,
      snapshotForCwd: (cwd) =>
        !enabled
          ? provider.snapshot.getSnapshot
          : discoverAntigravitySkills({
              cwd,
              userHome,
              profileDirectory,
              // Only the version the last health check read from this executable counts: the
              // cached status may describe a binary that has since been replaced.
              expandsHome: antigravityExpandsSkillsConfigHome(
                activeObservation?.executable.version,
              ),
            }).pipe(
              Effect.provideService(FileSystem.FileSystem, fileSystem),
              Effect.provideService(Path.Path, path),
              Effect.flatMap((skills) => provider.snapshotForCwd(cwd, skills)),
              Effect.mapError(
                (cause) =>
                  new ProviderDriverError({
                    driver: DRIVER,
                    instanceId,
                    detail: "Could not read Antigravity workspace skills.",
                    cause,
                  }),
              ),
            ),
      orchestrationAdapter,
      textGeneration,
      auth: authFlow.controller,
      invalidateCaches: installation.invalidateUpdateCheck,
      refreshModels,
    } satisfies ProviderInstance;
  }),
};
