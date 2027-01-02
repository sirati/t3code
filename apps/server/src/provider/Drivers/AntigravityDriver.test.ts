import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import {
  EnvironmentId,
  MessageId,
  NodeId,
  ProjectId,
  ProviderSessionId,
  RunAttemptId,
  RunId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import { ANTIGRAVITY_DEFAULT_MODEL } from "@t3tools/contracts/model";
import {
  ProviderDriverKind,
  ProviderInstanceId,
  type ProviderUsageAccess,
} from "@t3tools/contracts/providerInstance";
import type { ProviderInstallState } from "@t3tools/contracts/providerSetup";
import type { ServerProvider } from "@t3tools/contracts/server";
import type { AntigravitySettings } from "@t3tools/contracts/settings";
import { UsageLimitSourceId } from "@t3tools/contracts/usageLimitSourceId";
import * as SecretResolver from "@t3tools/secret-provider-core/server/SecretResolver";
import * as HostProcess from "@t3tools/shared/HostProcess";
import { collectLimitNotices } from "@t3tools/shared/usageLimits";
import * as Cause from "effect/Cause";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as PlatformError from "effect/PlatformError";
import * as Redacted from "effect/Redacted";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as SubscriptionRef from "effect/SubscriptionRef";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import * as BackgroundPolicy from "../../background/BackgroundPolicy.ts";
import * as HostPowerMonitor from "../../background/HostPowerMonitor.ts";
import * as ServerConfig from "../../config.ts";
import * as ServerSettings from "../../serverSettings.ts";
import * as AntigravityInstallation from "../AntigravityInstallation.ts";
import {
  ANTIGRAVITY_AUTH_STDOUT_PREFIX,
  CliproxyAccountPinStore,
  makeCliproxyAccountPinStore,
  resolveAntigravityInstanceDirectories,
} from "../antigravityAuthSupport.ts";
import {
  resolveProviderStatusCachePath,
  writeProviderStatusCache,
} from "../providerStatusCache.ts";
import * as ProviderEventLoggers from "@t3tools/provider-core/server/ProviderEventLoggers";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import * as ModelCatalog from "@t3tools/provider-core/server/ModelCatalog";
import * as ModelManifest from "../ModelManifest.ts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import { knownProviderFailureMessage } from "@t3tools/provider-core/server/failure";
import { resolveProviderCompatibility } from "../providerCompatibility.ts";
import { AntigravityDriver } from "./AntigravityDriver.ts";
import { DevShellEnvironment } from "../DevShellEnvironment.ts";
import * as ProviderHostLive from "../ProviderHostLive.ts";
import { makeProviderInstanceRegistry } from "../ProviderInstanceRegistry.ts";
import * as ServerSecretStore from "../../auth/ServerSecretStore.ts";
import {
  CliproxyProviderModelsFetch,
  CliproxySessionAffinityLookup,
  type CliproxyLocalModelEntry,
} from "../../usage/cliproxyApi.ts";
import * as CliproxyLocalModels from "../../usage/CliproxyLocalModels.ts";

const hostPlatform = HostProcess.Platform.defaultValue();
const windowsHost = hostPlatform === "win32";
const decodeRequest = Schema.decodeEffect(
  Schema.fromJsonString(
    Schema.Struct({
      method: Schema.optional(Schema.String),
      params: Schema.optional(Schema.Record(Schema.String, Schema.Unknown)),
    }),
  ),
);
const blockedCredentialKeys = new Set([
  "GEMINI_API_KEY",
  "GOOGLE_API_KEY",
  "GOOGLE_APPLICATION_CREDENTIALS",
  "GOOGLE_GENAI_USE_VERTEXAI",
]);

function shellQuote(value: string): string {
  return `'${value.replaceAll("'", `'"'"'`)}'`;
}

const noManagedRuntime: ProviderInstallState = {
  driver: ProviderDriverKind.make("antigravity"),
  operationId: null,
  phase: "idle",
  downloadedBytes: 0,
  totalBytes: null,
  version: null,
  installedVersion: null,
  canRemove: false,
  message: null,
};

const outdatedManagedRuntime: ProviderInstallState = {
  ...noManagedRuntime,
  version: "1.5.18",
  installedVersion: "1.5.17",
  canRemove: true,
};

const makeTestInstallation = (
  managedDirectory: string,
  overrides: Partial<AntigravityInstallation.AntigravityInstallation["Service"]> = {},
): AntigravityInstallation.AntigravityInstallation["Service"] =>
  AntigravityInstallation.AntigravityInstallation.of({
    managedDirectory,
    supported: true,
    resolve: () => Effect.die("unused"),
    acquire: () => Effect.die("unused"),
    compatibility: (version) =>
      Effect.succeed(
        resolveProviderCompatibility(
          ModelManifest.BUNDLED_MODEL_MANIFEST.compatibility,
          ProviderDriverKind.make("antigravity"),
          version,
        ),
      ),
    resolveCompatiblePath: () => Effect.succeed(null),
    start: Effect.succeed(noManagedRuntime),
    cancel: () => Effect.succeed(noManagedRuntime),
    state: Effect.succeed(noManagedRuntime),
    changes: Stream.make(noManagedRuntime),
    latestVersion: Effect.succeed(null),
    latestVersionChanges: Stream.make(null),
    checkForUpdate: Effect.void,
    fetchChannelVersion: Effect.succeed(null),
    invalidateUpdateCheck: Effect.void,
    remove: () => Effect.void,
    ...overrides,
  });

const makeHarness = Effect.fn("makeAntigravityDriverHarness")(function* (
  options: {
    readonly config?: Partial<AntigravitySettings>;
    /** Extra instance variables, such as ones a parent T3 turn already exported. */
    readonly environment?: ReadonlyArray<{ readonly name: string; readonly value: string }>;
    readonly installState?: ProviderInstallState;
    /** The states an install started by `start` passes through, the first one included. */
    readonly installSteps?: ReadonlyArray<ProviderInstallState>;
    /** Replaces the chat default that the bundled manifest names. */
    readonly defaultChatModel?: string;
    /** Whether the user allows usage reads. Absent leaves the driver default. */
    readonly usageAccess?: Effect.Effect<boolean>;
    /** Creates the instance through the registry with this saved answer. */
    readonly savedUsageAccess?: ProviderUsageAccess;
    /** Write a Google token so `agy usage` would run if the driver probed. */
    readonly signedIn?: boolean;
    /** Version reported by the acquired executable for usage-probe tests. */
    readonly usageVersion?: string;
    /** stdout for `agy usage --json`; omitted, the stub rejects the subcommand. */
    readonly usageStdout?: string;
  } = {},
) {
  const { usageStdout } = options;
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const config = yield* ServerConfig.ServerConfig;
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const nodePath = yield* HostProcess.ExecutablePath;
  const baseEnv = yield* HostProcess.Environment;
  const bundledCatalog = yield* ModelCatalog.ModelCatalog;
  const root = yield* fs.makeTempDirectoryScoped({ prefix: "t3-antigravity-driver-" });
  const instanceId = ProviderInstanceId.make(path.basename(root));
  const mockAgentPath = yield* path.fromFileUrl(
    new URL("../../../scripts/acp-mock-agent.ts", import.meta.url),
  );
  const requestLog = path.join(root, "requests.jsonl");
  const directories = yield* resolveAntigravityInstanceDirectories(config.stateDir, instanceId);
  const profileDirectory = directories.profile;
  // Ends with the vendor CLI folder, so the driver appends nothing whatever the host PATH holds.
  const instancePath = `${path.join(root, "instance-bin")}:${baseEnv.PATH ?? ""}:${baseEnv.HOME?.trim() || (yield* HostProcess.HomeDirectory)}/.local/bin`;

  const agentExecutables = new Set<string>();
  const makeExecutable = Effect.fn("AntigravityDriverTest.makeExecutable")(function* (
    name: string,
    options: {
      readonly loginRequired?: boolean;
      /** `data` of the agent's "Internal error" response to `session/new`. */
      readonly newSessionErrorData?: unknown;
      readonly initialMode?: string;
      readonly agentVersion?: string;
    } = {},
  ) {
    const directory = path.join(root, name);
    const executablePath = path.join(directory, "agy");
    yield* fs.makeDirectory(directory, { recursive: true });
    const authorizationUrl =
      "https://accounts.google.com/o/oauth2/v2/auth?response_type=code&redirect_uri=http%3A%2F%2F127.0.0.1%3A51234%2F&state=fixture-state";
    yield* fs.writeFileString(
      executablePath,
      [
        "#!/bin/sh",
        usageStdout === undefined
          ? `if [ "$3" = "usage" ]; then echo 'Error: unexpected argument "usage".' >&2; exit 1; fi`
          : `if [ "$3" = "usage" ]; then printf '%s\\n' ${shellQuote(usageStdout)}; exit 0; fi`,
        ...(options.loginRequired
          ? [`printf '%s\\n' ${shellQuote(ANTIGRAVITY_AUTH_STDOUT_PREFIX + authorizationUrl)}`]
          : []),
        ...(options.newSessionErrorData === undefined
          ? []
          : [
              `export T3_ACP_NEW_SESSION_ERROR_DATA=${shellQuote(JSON.stringify(options.newSessionErrorData))}`,
            ]),
        ...(options.initialMode === undefined
          ? []
          : [`export T3_ACP_INITIAL_MODE=${shellQuote(options.initialMode)}`]),
        `export T3_ACP_AGENT_VERSION=${shellQuote(options.agentVersion ?? "1.5.12")}`,
        `exec ${shellQuote(nodePath)} ${shellQuote(mockAgentPath)} "$@"`,
        "",
      ].join("\n"),
    );
    yield* fs.chmod(executablePath, 0o755);
    agentExecutables.add(executablePath);
    return {
      executablePath,
      source: "managed",
      version: name,
      managedVersionDirectory: directory,
    } satisfies AntigravityInstallation.AntigravityExecutable;
  });

  const first = yield* makeExecutable("runtime 'one");
  const second = yield* makeExecutable("runtime two");
  const signedOut = yield* makeExecutable("runtime signed-out", { loginRequired: true });
  const controls: {
    selected: AntigravityInstallation.AntigravityExecutable;
    failResolution: boolean;
    spawnErrorCode: string | undefined;
  } = {
    selected: first,
    failResolution: false,
    spawnErrorCode: undefined,
  };
  if (options.usageVersion !== undefined) {
    controls.selected = { ...controls.selected, version: options.usageVersion };
  }
  const acquisitions: Array<{ binaryPath: string | undefined; path: string | undefined }> = [];
  const releases: Array<string | null> = [];
  const launches: Array<{
    command: string;
    args: ReadonlyArray<string>;
    cwd: string | undefined;
    extendEnv: boolean | undefined;
    environment: Record<string, string | undefined>;
    profileDirectory: string | undefined;
    forceFileStorage: string | undefined;
    credentialKeys: ReadonlyArray<string>;
    agent: boolean;
    handle: ChildProcessSpawner.ChildProcessHandle;
  }> = [];

  const installState = yield* SubscriptionRef.make(options.installState ?? noManagedRuntime);
  const manifestVersion = yield* SubscriptionRef.make<string | null>(
    options.installState?.version ?? null,
  );
  const updateChecked = yield* Deferred.make<void>();
  let updateCheckInvalidations = 0;
  const installSteps = options.installSteps ?? [];
  const installation = makeTestInstallation(root, {
    state: SubscriptionRef.get(installState),
    changes:
      installSteps.length > 0
        ? Stream.fromIterable(installSteps)
        : SubscriptionRef.changes(installState),
    latestVersion: SubscriptionRef.get(manifestVersion),
    latestVersionChanges: SubscriptionRef.changes(manifestVersion),
    start: Effect.succeed(installSteps[0] ?? noManagedRuntime),
    checkForUpdate: Deferred.succeed(updateChecked, undefined).pipe(Effect.asVoid),
    fetchChannelVersion: SubscriptionRef.get(manifestVersion),
    invalidateUpdateCheck: Effect.sync(() => {
      updateCheckInvalidations += 1;
    }),
    resolve: () =>
      Effect.gen(function* () {
        if (controls.failResolution) {
          return yield* new AntigravityInstallation.AntigravityInstallationError({
            operation: "resolve",
            detail: "Fixture resolution failed.",
          });
        }
        return controls.selected;
      }),
    acquire: (binaryPath, environment) =>
      Effect.gen(function* () {
        acquisitions.push({ binaryPath, path: environment?.PATH });
        if (controls.failResolution) {
          return yield* new AntigravityInstallation.AntigravityInstallationError({
            operation: "resolve",
            detail: "Fixture resolution failed.",
          });
        }
        const selected = controls.selected;
        yield* Effect.addFinalizer(() =>
          Effect.sync(() => {
            releases.push(selected.version);
          }),
        );
        return selected;
      }),
  });
  const observedSpawner = ChildProcessSpawner.make((command) =>
    Effect.gen(function* () {
      if (command._tag !== "StandardCommand")
        return yield* Effect.die("Unexpected process pipeline.");
      if (controls.spawnErrorCode !== undefined) {
        return yield* PlatformError.systemError({
          _tag: "Unknown",
          module: "ChildProcess",
          method: "spawn",
          cause: Object.assign(new Error(`spawn node ${controls.spawnErrorCode}`), {
            code: controls.spawnErrorCode,
          }),
        });
      }
      const handle = yield* spawner.spawn(command);
      const environment = command.options.env ?? {};
      const env = (name: string) => {
        const value = environment[name];
        return Redacted.isRedacted(value) ? Redacted.value(value) : value;
      };
      launches.push({
        command: command.command,
        args: command.args.map(String),
        cwd: command.options.cwd,
        extendEnv: command.options.extendEnv,
        environment: Object.fromEntries(Object.keys(environment).map((name) => [name, env(name)])),
        profileDirectory: env("GEMINI_HOME"),
        forceFileStorage: env("AGY_ACP_FORCE_FILE_STORAGE"),
        credentialKeys: Object.keys(environment).filter((key) =>
          blockedCredentialKeys.has(key.toUpperCase()),
        ),
        agent: agentExecutables.has(command.command),
        handle,
      });
      return handle;
    }),
  );
  if (options.signedIn) {
    const tokenPath = path.join(profileDirectory, "antigravity-acp", "antigravity-oauth-token");
    yield* fs.makeDirectory(path.dirname(tokenPath), { recursive: true });
    yield* fs.writeFileString(
      tokenPath,
      JSON.stringify({
        token: { access_token: "fixture-token", refresh_token: "fixture-refresh" },
        auth_method: "oauth-personal",
        id_token_email: "person@example.com",
      }),
    );
  }
  const createInput = {
    instanceId,
    displayName: "Google test account",
    enabled: true,
    config: { ...AntigravityDriver.defaultConfig(), ...options.config },
    environment: [
      { name: "PATH", value: instancePath },
      { name: "T3_ACP_ANTIGRAVITY", value: "1" },
      { name: "T3_ACP_REQUEST_LOG_PATH", value: requestLog },
      { name: "GEMINI_API_KEY", value: "must-not-be-used" },
      { name: "google_api_key", value: "must-not-be-used" },
      { name: "GOOGLE_APPLICATION_CREDENTIALS", value: "/must-not-be-used.json" },
      { name: "GOOGLE_GENAI_USE_VERTEXAI", value: "true" },
      { name: "GEMINI_HOME", value: "/must-not-be-used" },
      { name: "BROWSER", value: "must-not-run" },
      ...(options.environment ?? []),
    ].map((variable) => ({ ...variable, sensitive: false })),
  };
  const { savedUsageAccess } = options;
  const create =
    savedUsageAccess === undefined
      ? AntigravityDriver.create({
          ...createInput,
          ...(options.usageAccess !== undefined ? { usageAccess: options.usageAccess } : {}),
        })
      : Effect.gen(function* () {
          const { instanceId: _instanceId, ...entry } = createInput;
          const { registry } = yield* makeProviderInstanceRegistry({
            drivers: [AntigravityDriver],
            configMap: {
              [instanceId]: {
                ...entry,
                driver: AntigravityDriver.driverKind,
                config: { ...entry.config, enabled: true },
                usageAccess: savedUsageAccess,
              },
            },
          });
          const created = yield* registry.getInstance(instanceId);
          return created ?? (yield* Effect.die("The registry did not create Antigravity."));
        });
  const instance = yield* create.pipe(
    Effect.provideService(AntigravityInstallation.AntigravityInstallation, installation),
    Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, observedSpawner),
    Effect.provideService(
      ModelCatalog.ModelCatalog,
      options.defaultChatModel === undefined
        ? bundledCatalog
        : ModelCatalog.ModelCatalog.of({
            ...bundledCatalog,
            current: () =>
              Effect.succeed({ models: [], defaultChatModel: options.defaultChatModel }),
          }),
    ),
  );
  const refresh = instance.refreshModels;
  if (!refresh) return yield* Effect.die("Antigravity does not expose model refresh.");
  const readRequests = Effect.gen(function* () {
    if (!(yield* fs.exists(requestLog))) return [];
    const text = yield* fs.readFileString(requestLog);
    return yield* Effect.forEach(text.split(/\r?\n/u).filter(Boolean), (line) =>
      decodeRequest(line),
    );
  });
  const assertClosed = Effect.gen(function* () {
    for (const launch of launches) {
      yield* launch.handle.exitCode.pipe(Effect.ignore);
      expect(yield* launch.handle.isRunning).toBe(false);
      if (launch.cwd) expect(yield* fs.exists(launch.cwd)).toBe(false);
    }
  });
  return {
    instance,
    refresh,
    makeExecutable,
    fs,
    path,
    profileDirectory,
    instancePath,
    first,
    second,
    signedOut,
    controls,
    installState,
    updateChecked,
    updateCheckInvalidations: () => updateCheckInvalidations,
    acquisitions,
    releases,
    launches,
    readRequests,
    assertClosed,
  };
});

const layerDeps = ServerConfig.layerTest(process.cwd(), {
  prefix: "t3-antigravity-driver-config-",
}).pipe(
  Layer.provideMerge(
    BackgroundPolicy.layer.pipe(
      Layer.provide(Layer.effect(HostPowerMonitor.HostPowerMonitor, HostPowerMonitor.make())),
    ),
  ),
  Layer.provideMerge(ServerSettings.layerTest()),
  Layer.provideMerge(
    Layer.succeed(
      ProviderEventLoggers.ProviderEventLoggers,
      ProviderEventLoggers.NoOpProviderEventLoggers,
    ),
  ),
  Layer.provideMerge(ModelManifest.layerTest),
  Layer.provideMerge(IdAllocator.layer),
  Layer.provideMerge(McpProviderSessions.layer),
  Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
);
const layerTest = ProviderHostLive.layer.pipe(
  Layer.provideMerge(SecretResolver.layer({ drivers: [], secretProviders: Effect.succeed({}) })),
  Layer.provideMerge(ServerSecretStore.layer),
  Layer.provideMerge(layerDeps),
);

it.layer(layerTest)("AntigravityDriver", (it) => {
  it.effect.skipIf(windowsHost)(
    "refreshes the selected executable and limits form capabilities to chat",
    () =>
      Effect.gen(function* () {
        const h = yield* makeHarness();
        yield* h.refresh();
        const snapshot = yield* h.instance.snapshot.getSnapshot;
        expect(snapshot.status).toBe("ready");
        expect(snapshot.auth.status).toBe("authenticated");
        expect(snapshot.models.map((model) => model.slug)).toEqual([
          "gemini-test-low",
          "gemini-test-high",
        ]);
        expect(snapshot.models[0]?.aliases).toContain(ANTIGRAVITY_DEFAULT_MODEL);
        expect(snapshot.models.every((model) => model.isLegacy !== true)).toBe(true);
        expect(snapshot.slashCommands.map((command) => command.name)).toEqual(["plan", "logout"]);
        expect(snapshot.supportsTextGeneration).toBe(true);
        h.controls.selected = h.second;
        yield* h.refresh();

        expect(h.acquisitions).toEqual([
          { binaryPath: "", path: h.instancePath },
          { binaryPath: "", path: h.instancePath },
        ]);
        const agentLaunches = h.launches.filter((launch) => launch.agent);
        expect(agentLaunches.map((launch) => launch.command)).toEqual([
          h.first.executablePath,
          h.second.executablePath,
        ]);
        for (const launch of agentLaunches) {
          expect(launch.args).toEqual([
            "acp",
            "--gemini-dir",
            h.profileDirectory,
            "--app-data-dir",
            "antigravity-acp",
          ]);
          expect(launch.profileDirectory).toBe(h.profileDirectory);
          expect(launch.forceFileStorage).toBe("1");
          expect(launch.extendEnv).toBe(false);
        }
        for (const launch of h.launches) expect(launch.credentialKeys).toEqual([]);
        expect(h.releases).toEqual([h.first.version, h.second.version]);
        const requests = yield* h.readRequests;
        const refreshMethods = [
          "initialize",
          "auth/login",
          "session/new",
          "session/set_config_option",
          "session/set_config_option",
        ];
        expect(requests.map((request) => request.method)).toEqual([
          ...refreshMethods,
          ...refreshMethods,
        ]);
        // Each refresh reads the other model's levels, then restores the model it started on.
        expect(
          requests
            .filter((request) => request.method === "session/set_config_option")
            .map((request) => [request.params?.configId, request.params?.value]),
        ).toEqual([
          ["model", "gemini-test-high"],
          ["model", "gemini-test-low"],
          ["model", "gemini-test-high"],
          ["model", "gemini-test-low"],
        ]);
        expect(
          requests
            .filter((request) => request.method === "auth/login")
            .map((request) => request.params?.methodId),
        ).toEqual(["oauth-personal", "oauth-personal"]);
        expect(
          requests
            .filter((request) => request.method === "session/new")
            .map((request) => request.params?.mcpServers),
        ).toEqual([[], []]);
        yield* h.assertClosed;
        yield* h.instance.textGeneration
          .generateThreadTitle({
            cwd: h.profileDirectory,
            message: "Name this thread",
            modelSelection: { instanceId: h.instance.instanceId, model: "gemini-test-low" },
          })
          .pipe(Effect.ignore);
        const workspace = yield* h.fs.makeTempDirectoryScoped({ prefix: "t3-ag-chat-" });
        const threadId = ThreadId.make("thread-antigravity-capabilities");
        const runtimePolicy = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
          runtimeMode: "approval-required",
          interactionMode: "default",
          cwd: workspace,
        });
        const modelSelection = { instanceId: h.instance.instanceId, model: "gemini-test-low" };
        const session = yield* h.instance.orchestrationAdapter.openSession({
          threadId,
          providerSessionId: ProviderSessionId.make("provider-session-antigravity-capabilities"),
          modelSelection,
          runtimePolicy,
        });
        yield* session.ensureThread({ threadId, modelSelection, runtimePolicy });

        const helper = {
          fs: { readTextFile: false, writeTextFile: false },
          terminal: false,
          session: { notices: {}, compaction: {} },
        };
        expect(
          (yield* h.readRequests)
            .filter((request) => request.method === "initialize")
            .map((request) => request.params?.clientCapabilities),
        ).toEqual([
          // Two model refreshes, then thread title generation.
          helper,
          helper,
          helper,
          {
            fs: { readTextFile: true, writeTextFile: false },
            terminal: false,
            session: { notices: {}, compaction: {} },
            elicitation: { form: {} },
          },
        ]);
      }),
  );

  it.effect.skipIf(windowsHost)(
    "references linked global skills without widening permissions in any runtime mode",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const userHome = yield* fs.makeTempDirectoryScoped();
        const skillSource = path.join(userHome, "dotfiles", "skills", "review");
        const configSkills = path.join(userHome, ".gemini", "config", "skills");
        yield* fs.makeDirectory(skillSource, { recursive: true });
        yield* fs.writeFileString(path.join(skillSource, "SKILL.md"), "---\nname: review\n---\n");
        yield* fs.makeDirectory(configSkills, { recursive: true });
        yield* fs.symlink(skillSource, path.join(configSkills, "review"));
        const h = yield* makeHarness({ environment: [{ name: "HOME", value: userHome }] });
        const workspace = yield* fs.makeTempDirectoryScoped();
        const modelSelection = { instanceId: h.instance.instanceId, model: "gemini-test-low" };
        const decodeJson = Schema.decodeUnknownEffect(Schema.fromJsonString(Schema.Unknown));
        // The agy CLI rejects `yolo` and `auto_edit`; it stays in `default` and T3 answers its requests.
        h.controls.selected = yield* h.makeExecutable("runtime cli", { initialMode: "auto_edit" });
        for (const runtimeMode of [
          "full-access",
          "auto-accept-edits",
          "auto",
          "approval-required",
        ] as const) {
          const requestsBefore = (yield* h.readRequests).length;
          const cliThreadId = ThreadId.make(`thread-antigravity-cli-${runtimeMode}`);
          const cliPolicy = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
            runtimeMode,
            interactionMode: "default",
            cwd: workspace,
          });
          const cliSession = yield* h.instance.orchestrationAdapter.openSession({
            threadId: cliThreadId,
            providerSessionId: ProviderSessionId.make(`provider-session-cli-${runtimeMode}`),
            modelSelection,
            runtimePolicy: cliPolicy,
          });
          yield* cliSession.ensureThread({
            threadId: cliThreadId,
            modelSelection,
            runtimePolicy: cliPolicy,
          });
          // agy denies skill reads through profile config links that point outside --gemini-dir.
          expect(
            yield* decodeJson(
              yield* fs.readFileString(path.join(h.profileDirectory, "config", "skills.json")),
            ),
          ).toEqual({
            entries: [{ path: configSkills }],
          });
          expect(
            yield* decodeJson(
              yield* fs.readFileString(
                path.join(h.profileDirectory, "antigravity-acp", "settings.json"),
              ),
            ),
          ).not.toHaveProperty("permissions");
          expect(h.launches.at(-1)?.args).toEqual([
            "acp",
            "--gemini-dir",
            h.profileDirectory,
            "--app-data-dir",
            "antigravity-acp",
            "--log-file",
            expect.stringMatching(/[/\\]antigravity-acp[/\\]log[/\\]acp-server-t3-[^/\\]+\.log$/),
          ]);
          expect(
            (yield* h.readRequests)
              .slice(requestsBefore)
              .filter(
                (request) =>
                  request.method === "session/set_config_option" &&
                  request.params?.configId === "mode",
              )
              .map((request) => request.params?.value),
          ).toEqual(["default"]);
        }
      }),
  );

  it.effect.skipIf(windowsHost)(
    "gives a thread session its own T3 thread and MCP fallback environment",
    () =>
      Effect.gen(function* () {
        const h = yield* makeHarness({
          environment: [
            { name: "T3CODE_THREAD_ID", value: "thread-antigravity-ambient" },
            { name: "T3_ACP_MCP_ENDPOINT", value: "http://127.0.0.1:9/ambient" },
            { name: "T3_ACP_MCP_AUTHORIZATION", value: "Bearer ambient-token" },
            { name: "T3_ACP_MCP_NODE", value: "/ambient/node" },
            { name: "T3_ACP_MCP_ENTRYPOINT", value: "/ambient/entrypoint.mjs" },
          ],
        });
        yield* h.refresh();
        const endpoint = "http://127.0.0.1:43126/mcp";
        const threadId = ThreadId.make("thread-antigravity-process-environment");
        yield* (yield* McpProviderSessions.McpProviderSessions).set({
          environmentId: EnvironmentId.make("environment-antigravity-process-environment"),
          threadId,
          providerSessionId: "mcp-session-antigravity-process-environment",
          providerInstanceId: h.instance.instanceId,
          endpoint,
          authorizationHeader: "Bearer antigravity-thread-token",
          browserToolsAvailable: false,
        });
        // Running from source, the fallback entrypoint is this process's script.
        const entrypoint = h.path.resolve(process.argv[1]!);
        yield* Effect.scoped(
          Effect.gen(function* () {
            const workspace = yield* h.fs.makeTempDirectoryScoped({ prefix: "t3-ag-environment-" });
            const runtimePolicy = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
              runtimeMode: "approval-required",
              interactionMode: "default",
              cwd: workspace,
            });
            const modelSelection = { instanceId: h.instance.instanceId, model: "gemini-test-low" };
            const session = yield* h.instance.orchestrationAdapter.openSession({
              threadId,
              providerSessionId: ProviderSessionId.make(
                "provider-session-antigravity-process-environment",
              ),
              modelSelection,
              runtimePolicy,
            });
            yield* session.ensureThread({ threadId, modelSelection, runtimePolicy });
          }),
        );

        // Gemini Enterprise can strip the native MCP servers, and the documented `acp-mcp-call`
        // fallback reads these from the shell.
        const agentLaunches = h.launches.filter(
          (launch) => launch.command === h.first.executablePath,
        );
        expect(agentLaunches).toHaveLength(2);
        expect(agentLaunches[1]?.environment).toMatchObject({
          T3CODE_THREAD_ID: threadId,
          T3_ACP_MCP_ENDPOINT: endpoint,
          T3_ACP_MCP_AUTHORIZATION: "Bearer antigravity-thread-token",
          T3_ACP_MCP_NODE: process.execPath,
          T3_ACP_MCP_ENTRYPOINT: entrypoint,
        });
        // Without a configured relay URL, AGY_RELAY_TARGET_MODEL stays absent so non-relay
        // threads remain eligible for shared-process pooling.
        expect(agentLaunches[1]?.environment.AGY_RELAY_TARGET_MODEL).toBeUndefined();
        // Model refresh and sign-in launches are not part of a thread.
        expect(agentLaunches[0]?.environment).toMatchObject({
          T3CODE_THREAD_ID: "thread-antigravity-ambient",
          T3_ACP_MCP_ENDPOINT: "http://127.0.0.1:9/ambient",
          T3_ACP_MCP_AUTHORIZATION: "Bearer ambient-token",
          T3_ACP_MCP_NODE: "/ambient/node",
          T3_ACP_MCP_ENTRYPOINT: "/ambient/entrypoint.mjs",
        });
        expect(agentLaunches[0]?.environment.AGY_RELAY_TARGET_MODEL).toBeUndefined();
        yield* h.assertClosed;
      }),
  );

  it.effect.skipIf(windowsHost)(
    "resolves default model selections into AGY_RELAY_TARGET_MODEL and rewrites direct relay URLs",
    () =>
      Effect.gen(function* () {
        const h = yield* makeHarness({
          environment: [
            { name: "CLOUD_CODE_URL", value: "http://127.0.0.1:8317/agy/test-inst" },
            {
              name: "USER_INFO_OVERRIDE_URL",
              value: "http://127.0.0.1:8317/agy/test-inst/oauth2/v2/userinfo",
            },
          ],
        });
        yield* h.refresh();
        const threadId = ThreadId.make("thread-antigravity-relay-default-model");
        yield* Effect.scoped(
          Effect.gen(function* () {
            const workspace = yield* h.fs.makeTempDirectoryScoped({ prefix: "t3-ag-relay-" });
            const runtimePolicy = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
              runtimeMode: "approval-required",
              interactionMode: "default",
              cwd: workspace,
            });
            const modelSelection = {
              instanceId: h.instance.instanceId,
              model: ANTIGRAVITY_DEFAULT_MODEL,
            };
            const session = yield* h.instance.orchestrationAdapter.openSession({
              threadId,
              providerSessionId: ProviderSessionId.make(
                "provider-session-antigravity-relay-default-model",
              ),
              modelSelection,
              runtimePolicy,
            });
            yield* session.ensureThread({ threadId, modelSelection, runtimePolicy });
          }),
        );

        const agentLaunches = h.launches.filter(
          (launch) => launch.command === h.first.executablePath,
        );
        expect(agentLaunches).toHaveLength(2);
        // Refresh has no target model, so relay URLs stay model-less.
        expect(agentLaunches[0]?.environment.AGY_RELAY_TARGET_MODEL).toBeUndefined();
        expect(agentLaunches[0]?.environment.CLOUD_CODE_URL).toBe(
          "http://127.0.0.1:8317/agy/test-inst",
        );
        // Opening a session resolves the default alias to the concrete model slug.
        expect(agentLaunches[1]?.environment.AGY_RELAY_TARGET_MODEL).toBe("gemini-test-low");
        expect(agentLaunches[1]?.environment.CLOUD_CODE_URL).toBe(
          "http://127.0.0.1:8317/agy/test-inst/model/gemini-test-low",
        );
        expect(agentLaunches[1]?.environment.USER_INFO_OVERRIDE_URL).toBe(
          "http://127.0.0.1:8317/agy/test-inst/model/gemini-test-low/oauth2/v2/userinfo",
        );
        yield* h.assertClosed;
      }),
  );

  it.effect.skipIf(windowsHost)(
    "says system resources are unavailable when the OS refuses to launch the browser helper",
    () =>
      Effect.gen(function* () {
        const h = yield* makeHarness();
        h.controls.spawnErrorCode = "EAGAIN";
        const modelSelection = { instanceId: h.instance.instanceId, model: "gemini-test-low" };
        const error = yield* h.instance.orchestrationAdapter
          .openSession({
            threadId: ThreadId.make("thread-antigravity-no-resources"),
            providerSessionId: ProviderSessionId.make("provider-session-antigravity-no-resources"),
            modelSelection,
            runtimePolicy: ProviderAdapter.ProviderAdapterRuntimePolicy.make({
              runtimeMode: "approval-required",
              interactionMode: "default",
              cwd: h.profileDirectory,
            }),
          })
          .pipe(Effect.scoped, Effect.flip);
        expect(knownProviderFailureMessage(error)).toBe(
          "Antigravity's helper process could not start because system resources are temporarily unavailable. Try again shortly.",
        );
        expect(Cause.pretty(Cause.fail(error))).toContain("spawn node EAGAIN");
      }),
  );

  // 1.5.0 offers Claude and GPT only to allowlisted editors such as Zed, so the manifest rates it broken.
  for (const agentVersion of ["1.4.5", "1.5.0"] as const) {
    it.effect.skipIf(windowsHost)(
      `refuses to open a session on a PATH executable at ${agentVersion}`,
      () =>
        Effect.gen(function* () {
          const h = yield* makeHarness();
          const old = yield* h.makeExecutable("runtime old", { agentVersion });
          h.controls.selected = { ...old, source: "path", version: null };
          const threadId = ThreadId.make("thread-antigravity-old-runtime");
          const modelSelection = { instanceId: h.instance.instanceId, model: "gemini-test-low" };
          const error = yield* Effect.scoped(
            Effect.gen(function* () {
              const workspace = yield* h.fs.makeTempDirectoryScoped({
                prefix: "t3-ag-old-runtime-",
              });
              const runtimePolicy = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
                runtimeMode: "approval-required",
                interactionMode: "default",
                cwd: workspace,
              });
              const session = yield* h.instance.orchestrationAdapter.openSession({
                threadId,
                providerSessionId: ProviderSessionId.make(
                  "provider-session-antigravity-old-runtime",
                ),
                modelSelection,
                runtimePolicy,
              });
              yield* session.ensureThread({ threadId, modelSelection, runtimePolicy });
            }),
          ).pipe(Effect.flip);
          const message = `Antigravity ${agentVersion} does not work with this T3 Code release. Update the Antigravity executable at ${old.executablePath} to >=1.5.22 <2, then retry.`;
          expect(knownProviderFailureMessage(error)).toBe(message);
          expect((yield* h.refresh().pipe(Effect.flip)).detail).toBe(message);
          const methods = (yield* h.readRequests).map((request) => request.method);
          expect(methods).toContain("initialize");
          expect(methods).not.toContain("session/new");
          yield* h.assertClosed;
        }),
    );
  }

  it.effect.skipIf(windowsHost)(
    "says the configuration blocks Google sign-in instead of asking to retry (#69771)",
    () =>
      Effect.gen(function* () {
        const h = yield* makeHarness();
        const gateway = yield* h.makeExecutable("runtime gateway");
        // Output and exit code of `agy acp --login` 1.6.6 with AGY_LLM_GATEWAY_URL set.
        yield* h.fs.writeFileString(
          gateway.executablePath,
          [
            "#!/bin/sh",
            `printf '\\n%s\\n\\n' "interactive Google sign-in isn't available in this configuration"`,
            "exit 1",
            "",
          ].join("\n"),
        );
        h.controls.selected = gateway;
        const auth = h.instance.auth;
        if (!auth) return yield* Effect.die("Antigravity does not expose sign-in.");
        yield* auth.start("owner");
        const failed = yield* auth.subscribe("owner").pipe(
          Stream.filter((state) => state.phase === "failed"),
          Stream.runHead,
          Effect.map(Option.getOrThrow),
        );
        expect(failed.message).toMatch(/configuration/i);
        expect(failed.message).not.toContain("Start sign-in again");
        yield* h.assertClosed;
      }),
  );

  it.effect.skipIf(windowsHost)(
    "closes refresh processes and clears account metadata when Google sign-in is required",
    () =>
      Effect.gen(function* () {
        const h = yield* makeHarness();
        yield* h.refresh();
        h.controls.selected = h.signedOut;
        const error = yield* h.refresh().pipe(Effect.flip);
        expect(error.detail).toContain("Sign in to Antigravity");
        const snapshot = yield* h.instance.snapshot.getSnapshot;
        expect(snapshot.auth.status).toBe("unauthenticated");
        expect(snapshot.models).toEqual([]);
        expect(snapshot.slashCommands).toEqual([]);
        expect(snapshot.supportsTextGeneration).toBe(false);
        expect(h.acquisitions).toHaveLength(2);
        expect(h.releases).toEqual([h.first.version, h.signedOut.version]);
        yield* h.assertClosed;
      }),
  );

  it.effect.skipIf(windowsHost)(
    "reports an outdated managed runtime as a provider update (#43402)",
    () =>
      Effect.gen(function* () {
        const h = yield* makeHarness({ installState: outdatedManagedRuntime });
        h.controls.selected = yield* h.makeExecutable("1.5.17", { agentVersion: "1.5.17" });
        yield* h.refresh();
        const snapshot = yield* h.instance.snapshot.getSnapshot;
        expect(snapshot.versionAdvisory?.status).toBe("behind_latest");
        expect(snapshot.versionAdvisory?.latestVersion).toBe("1.5.18");
        expect(snapshot.versionAdvisory?.canUpdate).toBe(true);
        // An install replaces the runtime before the next probe reads its version.
        yield* SubscriptionRef.set(h.installState, {
          ...outdatedManagedRuntime,
          installedVersion: "1.5.18",
        });
        expect((yield* h.instance.snapshot.getSnapshot).versionAdvisory?.status).toBe("current");
        yield* h.instance.invalidateCaches ?? Effect.void;
        expect(h.updateCheckInvalidations()).toBe(1);
        yield* h.assertClosed;
      }),
  );

  it.effect.skipIf(windowsHost)(
    "routes outdated standalone PATH agy updates through agy update even when an older managed runtime exists",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const fakeHome = yield* fs.makeTempDirectoryScoped({ prefix: "t3-agy-home-" });
        const standalonePath = path.join(fakeHome, ".local", "bin", "agy");
        yield* fs.makeDirectory(path.dirname(standalonePath), { recursive: true });
        yield* fs.writeFileString(standalonePath, "\x7fELF-fake-agy", { mode: 0o755 });
        const realStandalonePath = yield* fs.realPath(standalonePath);

        const h = yield* makeHarness({
          environment: [{ name: "HOME", value: fakeHome }],
          installState: {
            ...outdatedManagedRuntime,
            installedVersion: "1.5.10",
            version: "1.5.18",
          },
        });
        h.controls.selected = {
          executablePath: standalonePath,
          source: "path",
          version: "1.5.11",
          managedVersionDirectory: null,
        };
        yield* h.instance.snapshot.refresh;
        yield* Deferred.await(h.updateChecked);
        const snapshot = yield* h.instance.snapshot.getSnapshot;
        expect(snapshot.version).toBe("1.5.11");
        expect(snapshot.setup?.canInstall).toBe(false);
        expect(snapshot.versionAdvisory).toMatchObject({
          status: "behind_latest",
          currentVersion: "1.5.11",
          latestVersion: "1.5.18",
          canUpdate: true,
          updateCommand: "agy update",
        });
        const maintenance = yield* h.instance.snapshot.resolveMaintenance();
        expect(maintenance.managedUpdate).toBeUndefined();
        expect(maintenance.latestVersion).toBeNull();
        expect(maintenance.requireVerifiedLatestVersion).toBe(true);
        expect(yield* maintenance.lookupLatestVersion ?? Effect.succeed(null)).toBe("1.5.18");
        expect(maintenance.update).toMatchObject({
          executable: realStandalonePath,
          args: ["update"],
          command: "agy update",
        });
        // Present as undefined so the runner's extendEnv spawn removes a host value.
        expect(Object.hasOwn(maintenance.update?.env ?? {}, "AGY_CLI_DISABLE_AUTO_UPDATE")).toBe(
          true,
        );
        expect(maintenance.update?.env?.AGY_CLI_DISABLE_AUTO_UPDATE).toBeUndefined();

        // A PATH agy at the manifest version stays current even if a newer managed build pins
        // installer state.version above the manifest.
        yield* SubscriptionRef.set(h.installState, {
          ...outdatedManagedRuntime,
          installedVersion: "1.5.20",
          version: "1.5.20",
        });
        h.controls.selected = {
          executablePath: standalonePath,
          source: "path",
          version: "1.5.18",
          managedVersionDirectory: null,
        };
        yield* h.instance.snapshot.refresh;
        expect((yield* h.instance.snapshot.getSnapshot).versionAdvisory).toMatchObject({
          status: "current",
          latestVersion: "1.5.18",
        });
      }),
  );

  it.effect.skipIf(windowsHost)(
    "a disabled instance does not pair the remembered PATH version with the managed runtime's update (#59214)",
    () =>
      Effect.gen(function* () {
        const config = yield* ServerConfig.ServerConfig;
        const managedBehind: ProviderInstallState = {
          ...outdatedManagedRuntime,
          installedVersion: "1.5.26",
          version: "1.6.0",
        };
        const h = yield* makeHarness({ installState: managedBehind });
        h.controls.selected = {
          ...(yield* h.makeExecutable("path-agy", { agentVersion: "1.6.0" })),
          source: "path",
          version: "1.6.0",
          managedVersionDirectory: null,
        };
        yield* h.instance.snapshot.refresh;
        const enabled = yield* h.instance.snapshot.getSnapshot;
        expect(enabled.version).toBe("1.6.0");
        expect(enabled.versionAdvisory?.status).not.toBe("behind_latest");
        yield* writeProviderStatusCache({
          filePath: yield* resolveProviderStatusCachePath({
            cacheDir: config.providerStatusCacheDir,
            instanceId: h.instance.instanceId,
          }),
          provider: enabled,
        });

        const disabled = yield* AntigravityDriver.create({
          instanceId: h.instance.instanceId,
          displayName: "Google test account",
          enabled: false,
          config: AntigravityDriver.defaultConfig(),
          environment: [],
        }).pipe(
          Effect.provideService(
            AntigravityInstallation.AntigravityInstallation,
            makeTestInstallation(config.stateDir, {
              state: Effect.succeed(managedBehind),
              latestVersion: Effect.succeed("1.6.0"),
            }),
          ),
        );
        const snapshot = yield* disabled.snapshot.getSnapshot;
        // The provider card draws the update arrow beside `snapshot.version`, so both must
        // describe the same installation.
        expect(snapshot.versionAdvisory?.currentVersion ?? snapshot.version).toBe(snapshot.version);
        yield* h.assertClosed;
      }),
  );

  it.effect.skipIf(windowsHost)(
    "expands ~ in the user's skills.json only for a checked agy that does so",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const fakeHome = yield* fs.makeTempDirectoryScoped({ prefix: "t3-agy-home-" });
        const skillDirectory = path.join(fakeHome, ".agents", "skills", "yagni");
        const configDirectory = path.join(fakeHome, ".gemini", "config");
        yield* fs.makeDirectory(skillDirectory, { recursive: true });
        yield* fs.makeDirectory(configDirectory, { recursive: true });
        yield* fs.writeFileString(path.join(skillDirectory, "SKILL.md"), "---\nname: yagni\n---\n");
        yield* fs.writeFileString(
          path.join(configDirectory, "skills.json"),
          JSON.stringify({ entries: [{ path: "~/.agents/skills" }] }),
        );
        const h = yield* makeHarness({ environment: [{ name: "HOME", value: fakeHome }] });
        const listsHomeSkill = Effect.gen(function* () {
          yield* h.instance.snapshot.refresh;
          const snapshot = yield* h.instance.snapshotForCwd!(configDirectory);
          return snapshot.skills.some((skill) => skill.name === "yagni");
        });

        h.controls.selected = { ...h.first, version: "1.5.29" };
        expect(yield* listsHomeSkill).toBe(false);
        h.controls.selected = { ...h.first, version: "1.5.30" };
        expect(yield* listsHomeSkill).toBe(true);
        // A replacement that reports no version is not the 1.5.30 the status still shows.
        h.controls.selected = { ...h.second, source: "override", version: null };
        expect(yield* listsHomeSkill).toBe(false);
        expect((yield* h.instance.snapshot.getSnapshot).version).toBe("1.5.30");
      }),
  );

  it.effect.skipIf(windowsHost)(
    "keeps package-managed, wrapped, read-only, and non-standard PATH agy installs manual-only",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const fakeHome = yield* fs.makeTempDirectoryScoped({ prefix: "t3-agy-manual-home-" });
        const localBin = path.join(fakeHome, ".local", "bin");
        yield* fs.makeDirectory(localBin, { recursive: true });

        // 1. A wrapper script at ~/.local/bin/agy must stay manual-only.
        const wrapperPath = path.join(localBin, "agy");
        yield* fs.writeFileString(wrapperPath, '#!/bin/sh\nexec /opt/agy "$@"\n', { mode: 0o755 });
        const realWrapperPath = yield* fs.realPath(wrapperPath);

        // 2. A Homebrew Cellar binary symlinked from PATH must stay manual-only.
        const brewTarget = path.join(
          fakeHome,
          "opt",
          "homebrew",
          "Cellar",
          "agy",
          "1.5.11",
          "bin",
          "agy",
        );
        yield* fs.makeDirectory(path.dirname(brewTarget), { recursive: true });
        yield* fs.writeFileString(brewTarget, "\x7fELF-brew-agy", { mode: 0o755 });
        const brewLink = path.join(fakeHome, "brew-bin", "agy");
        yield* fs.makeDirectory(path.dirname(brewLink), { recursive: true });
        yield* fs.symlink(brewTarget, brewLink);
        const realBrewTarget = yield* fs.realPath(brewTarget);

        // 3. A native binary outside ~/.local/bin must stay manual-only.
        const customDirBinary = path.join(fakeHome, "custom-bin", "agy");
        yield* fs.makeDirectory(path.dirname(customDirBinary), { recursive: true });
        yield* fs.writeFileString(customDirBinary, "\x7fELF-custom-agy", { mode: 0o755 });
        const realCustomBinary = yield* fs.realPath(customDirBinary);

        const h = yield* makeHarness({
          environment: [{ name: "HOME", value: fakeHome }],
          installState: {
            ...noManagedRuntime,
            version: "1.5.18",
          },
        });

        for (const [candidate, expectedInstallPath] of [
          [wrapperPath, realWrapperPath],
          [brewLink, realBrewTarget],
          [customDirBinary, realCustomBinary],
        ] as const) {
          h.controls.selected = {
            executablePath: candidate,
            source: "path",
            version: "1.5.11",
            managedVersionDirectory: null,
          };
          yield* h.instance.snapshot.refresh;
          const snapshot = yield* h.instance.snapshot.getSnapshot;
          expect(snapshot.setup?.canInstall).toBe(false);
          expect(snapshot.versionAdvisory).toMatchObject({
            status: "behind_latest",
            currentVersion: "1.5.11",
            latestVersion: "1.5.18",
            canUpdate: false,
            updateCommand: null,
          });
          expect(snapshot.versionAdvisory?.message).toContain(expectedInstallPath);
          const maintenance = yield* h.instance.snapshot.resolveMaintenance();
          expect(maintenance.update).toBeNull();
          expect(maintenance.managedUpdate).toBeUndefined();
          expect(maintenance.installPath).toBe(expectedInstallPath);
        }

        // 4. A read-only ~/.local/bin/agy native binary must stay manual-only.
        yield* fs.writeFileString(wrapperPath, "\x7fELF-readonly-agy", { mode: 0o555 });
        yield* fs.chmod(wrapperPath, 0o555);
        h.controls.selected = {
          executablePath: wrapperPath,
          source: "path",
          version: "1.5.11",
          managedVersionDirectory: null,
        };
        yield* h.instance.snapshot.refresh;
        expect((yield* h.instance.snapshot.getSnapshot).versionAdvisory).toMatchObject({
          status: "behind_latest",
          canUpdate: false,
          updateCommand: null,
        });
        expect((yield* h.instance.snapshot.resolveMaintenance()).update).toBeNull();
        yield* fs.chmod(wrapperPath, 0o755);
      }),
  );

  it.effect.skipIf(windowsHost)(
    "disables managed install and automatic updates when a custom binaryPath is configured",
    () =>
      Effect.gen(function* () {
        const h = yield* makeHarness({
          config: { binaryPath: "/custom/agy" },
          installState: outdatedManagedRuntime,
        });
        yield* h.instance.snapshot.refresh;
        const snapshot = yield* h.instance.snapshot.getSnapshot;
        expect(snapshot.setup?.canInstall).toBe(false);
        expect(snapshot.versionAdvisory).toBeUndefined();
        const maintenance = yield* h.instance.snapshot.resolveMaintenance();
        expect(maintenance.update).toBeNull();
        expect(maintenance.managedUpdate).toBeUndefined();
      }),
  );

  for (const finished of [
    { phase: "succeeded", message: null },
    { phase: "failed", message: "The download failed its checksum check." },
  ] as const) {
    it.effect.skipIf(windowsHost)(
      `updates the managed runtime through its installer and reports each phase: ${finished.phase}`,
      () =>
        Effect.gen(function* () {
          const step = (
            phase: ProviderInstallState["phase"],
            message: string | null,
            downloadedBytes = 0,
          ) => ({
            ...outdatedManagedRuntime,
            operationId: "install-1",
            phase,
            message,
            downloadedBytes,
          });
          const h = yield* makeHarness({
            installState: outdatedManagedRuntime,
            installSteps: [
              step("downloading", "Downloading.", 1),
              step("downloading", "Downloading.", 2),
              step("verifying", "Checking."),
              step(finished.phase, finished.message),
            ],
          });
          const update = (yield* h.instance.snapshot.resolveMaintenance()).managedUpdate;
          if (!update) return yield* Effect.die("The managed runtime has no update action.");
          const progress: Array<string> = [];
          const exit = yield* update
            .run((message) => Effect.sync(() => void progress.push(message)))
            .pipe(Effect.exit);
          expect(progress).toEqual(["Downloading.", "Checking."]);
          expect(Exit.isSuccess(exit)).toBe(finished.phase === "succeeded");
          if (Exit.isFailure(exit)) {
            expect(Cause.squash(exit.cause)).toMatchObject({ message: finished.message });
          }
        }),
    );
  }

  it.effect.skipIf(windowsHost)("keeps the previous catalog when executable resolution fails", () =>
    Effect.gen(function* () {
      const h = yield* makeHarness();
      yield* h.refresh();
      const before = yield* h.instance.snapshot.getSnapshot;
      h.controls.failResolution = true;
      const error = yield* h.refresh().pipe(Effect.flip);
      expect(error.detail).toBe("Fixture resolution failed.");
      const after = yield* h.instance.snapshot.getSnapshot;
      expect(after.models).toEqual(before.models);
      expect(after.auth).toEqual(before.auth);
      expect(h.acquisitions).toHaveLength(2);
      expect(h.releases).toEqual([h.first.version]);
      yield* h.assertClosed;
    }),
  );

  it.effect.skipIf(windowsHost)(
    "shows a missing Node.js runtime on the provider instead of asking for the API key",
    () =>
      Effect.gen(function* () {
        const h = yield* makeHarness({
          config: { authMethod: "gemini-api-key", apiKey: "test-key" },
          environment: [{ name: "PATH", value: "/nonexistent-t3-node-free-bin" }],
        });
        yield* h.instance.snapshot.refresh;
        const error = yield* h
          .refresh()
          .pipe(Effect.provideService(HostProcess.IsExecutable, true), Effect.flip);
        expect(error.detail).toContain("requires Node.js");
        const snapshot = yield* h.instance.snapshot.getSnapshot;
        expect(snapshot.message).toContain("requires Node.js");
        expect(snapshot.status).toBe("error");
      }),
  );

  it.effect.skipIf(windowsHost)(
    "never copies unrecognized agent error details into the refresh error",
    () =>
      Effect.gen(function* () {
        const h = yield* makeHarness();
        yield* h.refresh();
        const before = yield* h.instance.snapshot.getSnapshot;
        const generic =
          "Could not refresh Antigravity models. The previous model list is unchanged.";
        const secret = "https://accounts.example.test/o/oauth2?code=sk-secret-123";
        h.controls.selected = yield* h.makeExecutable("runtime socks with extra", {
          newSessionErrorData: {
            details: `Traceback (most recent call last):\n  proxy ${secret}\npython-socks is required to use a SOCKS proxy`,
          },
        });
        const known = yield* h.refresh().pipe(Effect.flip);
        expect(known.detail).toBe(
          `${generic} Antigravity reported: python-socks is required to use a SOCKS proxy`,
        );

        h.controls.selected = yield* h.makeExecutable("runtime unknown details", {
          newSessionErrorData: { details: `Token refresh failed for ${secret}` },
        });
        const error = yield* h.refresh().pipe(Effect.flip);
        expect(error.detail).toBe(generic);
        const after = yield* h.instance.snapshot.getSnapshot;
        expect(after.models).toEqual(before.models);
        expect(after.auth).toEqual(before.auth);
        expect(JSON.stringify(after)).not.toContain("sk-secret-123");
        yield* h.assertClosed;
      }),
  );

  it.effect.skipIf(windowsHost)(
    "removes runtime temp directories left by a previous server on create",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const config = yield* ServerConfig.ServerConfig;
        const instanceId = ProviderInstanceId.make("antigravity-orphan-sweep");
        const directories = yield* resolveAntigravityInstanceDirectories(
          config.stateDir,
          instanceId,
        );
        const legacyRoot = path.join(directories.profile, "antigravity-acp", "tmp");
        for (const root of [directories.runtimeTemp, legacyRoot]) {
          const orphan = path.join(root, "run-orphan", "_MEI123", "google3");
          yield* fs.makeDirectory(orphan, { recursive: true });
          yield* fs.writeFileString(path.join(orphan, "payload.bin"), "stale");
        }
        yield* AntigravityDriver.create({
          instanceId,
          displayName: "Sweep",
          enabled: false,
          config: AntigravityDriver.defaultConfig(),
          environment: [],
        }).pipe(
          Effect.provideService(
            AntigravityInstallation.AntigravityInstallation,
            makeTestInstallation(config.stateDir),
          ),
        );
        expect(yield* fs.exists(directories.runtimeTemp)).toBe(false);
        expect(yield* fs.exists(legacyRoot)).toBe(false);
      }),
  );

  it.effect.skipIf(windowsHost)(
    "discovers thinking levels when the default model has no effort selector",
    () =>
      Effect.gen(function* () {
        const h = yield* makeHarness({
          environment: [
            { name: "T3_ACP_ANTIGRAVITY_THOUGHT_LEVEL", value: "1" },
            { name: "T3_ACP_ANTIGRAVITY_DEFAULT_WITHOUT_THOUGHT_LEVEL", value: "1" },
          ],
        });
        yield* h.refresh();

        const { models } = yield* h.instance.snapshot.getSnapshot;
        expect(models.find((model) => model.slug === "gemini-test-low")).toMatchObject({
          isDefault: true,
          aliases: [ANTIGRAVITY_DEFAULT_MODEL],
          capabilities: { optionDescriptors: [] },
        });
        expect(models.find((model) => model.slug === "gemini-test-high")).toMatchObject({
          capabilities: {
            optionDescriptors: [
              {
                id: "thought_level",
                currentValue: "medium",
                options: [{ id: "low" }, { id: "medium" }, { id: "high" }],
              },
            ],
          },
        });
        expect(
          (yield* h.readRequests)
            .filter((request) => request.method === "session/set_config_option")
            .map((request) => [request.params?.configId, request.params?.value]),
        ).toEqual([
          ["model", "gemini-test-high"],
          ["model", "gemini-test-low"],
        ]);
        yield* h.assertClosed;
      }),
  );

  it.effect.skipIf(windowsHost)(
    "shows and requests the listed family of a runtime 1.3 manifest default for the default alias",
    () =>
      Effect.gen(function* () {
        // The mock agent starts on `gemini-test-low` and also lists `gemini-test-high`.
        const h = yield* makeHarness({ defaultChatModel: "gemini-test-high-high" });
        yield* h.refresh();
        const snapshot = yield* h.instance.snapshot.getSnapshot;
        expect(
          snapshot.models
            .filter((model) => model.isDefault || model.aliases !== undefined)
            .map((model) => [model.slug, model.aliases]),
        ).toEqual([["gemini-test-high", [ANTIGRAVITY_DEFAULT_MODEL]]]);

        const threadId = ThreadId.make("thread-antigravity-default-alias");
        const modelSelection = {
          instanceId: h.instance.instanceId,
          model: ANTIGRAVITY_DEFAULT_MODEL,
        };
        const runtimePolicy = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
          runtimeMode: "approval-required",
          interactionMode: "default",
          cwd: yield* h.fs.makeTempDirectoryScoped({ prefix: "t3-ag-default-" }),
        });
        const refreshRequestCount = (yield* h.readRequests).length;
        const session = yield* h.instance.orchestrationAdapter.openSession({
          threadId,
          providerSessionId: ProviderSessionId.make("provider-session-default-alias"),
          modelSelection,
          runtimePolicy,
        });
        yield* session.ensureThread({ threadId, modelSelection, runtimePolicy });
        const requests = yield* h.readRequests;
        const modelRequests = (from: number, to?: number) =>
          requests
            .slice(from, to)
            .filter(
              (request) =>
                request.method === "session/set_config_option" &&
                request.params?.configId === "model",
            )
            .map((request) => request.params?.value);
        // The refresh probe returns to the model the agent started on.
        expect(modelRequests(0, refreshRequestCount)).toEqual([
          "gemini-test-high",
          "gemini-test-low",
        ]);
        expect(modelRequests(refreshRequestCount)).toEqual(["gemini-test-high"]);
      }),
  );

  it.effect.skipIf(windowsHost)(
    "keeps catalog default thinking levels when a chat session selects another level",
    () =>
      Effect.gen(function* () {
        const h = yield* makeHarness({
          environment: [
            { name: "T3_ACP_ANTIGRAVITY_THOUGHT_LEVEL", value: "1" },
            { name: "T3_ACP_RESUME_THOUGHT_LEVEL", value: "xhigh" },
          ],
        });
        yield* h.refresh();
        const levelOf = (snapshot: ServerProvider, slug: string) => {
          const option = snapshot.models
            .find((model) => model.slug === slug)
            ?.capabilities?.optionDescriptors?.find(
              (descriptor) => descriptor.id === "thought_level",
            );
          return option?.type === "select" ? option.currentValue : undefined;
        };

        const refreshed = yield* h.instance.snapshot.getSnapshot;
        expect(levelOf(refreshed, "gemini-test-low")).toBe("high");
        expect(levelOf(refreshed, "gemini-test-high")).toBe("medium");

        const threadId = ThreadId.make("thread-antigravity-thought-level");
        const xhighSelection = {
          instanceId: h.instance.instanceId,
          model: "gemini-test-low",
          options: [{ id: "thought_level", value: "xhigh" }],
        };
        const nativeSessionId = yield* Effect.scoped(
          Effect.gen(function* () {
            const workspace = yield* h.fs.makeTempDirectoryScoped({ prefix: "t3-ag-thought-" });
            const runtimePolicy = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
              runtimeMode: "approval-required",
              interactionMode: "default",
              cwd: workspace,
            });
            const session = yield* h.instance.orchestrationAdapter.openSession({
              threadId,
              providerSessionId: ProviderSessionId.make(
                "provider-session-antigravity-thought-level",
              ),
              modelSelection: xhighSelection,
              runtimePolicy,
            });
            const providerThread = yield* session.ensureThread({
              threadId,
              modelSelection: xhighSelection,
              runtimePolicy,
            });
            const now = yield* DateTime.now;
            yield* session.startTurn({
              appThread: {
                createdBy: "user",
                creationSource: "web",
                id: threadId,
                projectId: ProjectId.make("project-antigravity-thought-level"),
                title: "Antigravity thought level",
                providerInstanceId: h.instance.instanceId,
                modelSelection: xhighSelection,
                runtimeMode: "approval-required",
                interactionMode: "default",
                branch: null,
                worktreePath: null,
                activeProviderThreadId: providerThread.id,
                lineage: {
                  parentThreadId: null,
                  relationshipToParent: null,
                  rootThreadId: threadId,
                },
                forkedFrom: null,
                createdAt: now,
                updatedAt: now,
                archivedAt: null,
                settledOverride: null,
                settledAt: null,
                lastVisitedAt: null,
                deletedAt: null,
              },
              threadId,
              runId: RunId.make("run-antigravity-thought-level"),
              runOrdinal: 1,
              providerTurnOrdinal: 1,
              attemptId: RunAttemptId.make("attempt-antigravity-thought-level"),
              rootNodeId: NodeId.make("node-antigravity-thought-level"),
              providerThread,
              message: {
                createdBy: "user",
                creationSource: "web",
                messageId: MessageId.make("message-antigravity-thought-level"),
                text: "Say ok.",
                attachments: [],
              },
              modelSelection: xhighSelection,
              runtimePolicy,
            });
            yield* session.events.pipe(
              Stream.takeUntil((event) => event.type === "turn.terminal"),
              Stream.runDrain,
            );
            const nativeId = providerThread.nativeThreadRef?.nativeId;
            if (!nativeId) {
              return yield* Effect.die("Expected Antigravity session to have a native thread id");
            }
            return nativeId;
          }),
        );

        const afterLiveSession = yield* h.instance.snapshot.getSnapshot;
        expect(levelOf(afterLiveSession, "gemini-test-low")).toBe("high");
        expect(levelOf(afterLiveSession, "gemini-test-high")).toBe("medium");
        expect(
          afterLiveSession.models.find((model) => model.slug === "gemini-test-low")?.isDefault,
        ).toBe(true);
        expect(
          (yield* h.readRequests)
            .filter(
              (request) =>
                request.method === "session/set_config_option" &&
                request.params?.configId === "thought_level",
            )
            .map((request) => request.params?.value),
        ).toEqual(["xhigh"]);

        // Resuming a session whose saved level is xhigh must also keep the catalog default.
        yield* Effect.scoped(
          Effect.gen(function* () {
            const workspace = yield* h.fs.makeTempDirectoryScoped({
              prefix: "t3-ag-thought-resume-",
            });
            const runtimePolicy = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
              runtimeMode: "approval-required",
              interactionMode: "default",
              cwd: workspace,
            });
            const resumed = yield* h.instance.orchestrationAdapter.openSession({
              threadId,
              providerSessionId: ProviderSessionId.make(
                "provider-session-antigravity-thought-level-resumed",
              ),
              modelSelection: xhighSelection,
              runtimePolicy,
              initialNativeThreadId: nativeSessionId,
            });
            yield* resumed.ensureThread({
              threadId,
              modelSelection: xhighSelection,
              runtimePolicy,
            });
          }),
        );
        expect(levelOf(yield* h.instance.snapshot.getSnapshot, "gemini-test-low")).toBe("high");
        yield* h.assertClosed;
      }),
  );

  const usageLimitsMatching = Effect.fn("usageLimitsMatching")(function* (
    h: {
      readonly instance: {
        readonly snapshot: {
          readonly getSnapshot: Effect.Effect<ServerProvider>;
          readonly streamChanges: Stream.Stream<ServerProvider>;
        };
      };
    },
    matches: (limits: NonNullable<ServerProvider["usageLimits"]>) => boolean = () => true,
  ) {
    const published = (snapshot: ServerProvider) =>
      snapshot.usageLimits !== undefined && matches(snapshot.usageLimits);
    // Subscribe before reading so a publish between the two is not missed.
    const pull = yield* Stream.toPull(
      h.instance.snapshot.streamChanges.pipe(Stream.filter(published)),
    );
    const current = yield* h.instance.snapshot.getSnapshot;
    if (published(current)) return current;
    const [next] = yield* pull;
    if (!next) return yield* Effect.die("Antigravity did not publish usage limits.");
    return next;
  });

  it.effect.skipIf(windowsHost)("does not run agy usage when usage access is denied", () =>
    Effect.gen(function* () {
      const h = yield* makeHarness({
        usageAccess: Effect.succeed(false),
        signedIn: true,
        usageVersion: "1.5.22",
      });
      const snapshot = yield* usageLimitsMatching(h);
      expect(snapshot.usageLimits?.needsUsageAccess).toBe(true);
      expect(snapshot.auth.email).toBeUndefined();
      expect(h.launches.filter((launch) => launch.args.includes("usage"))).toEqual([]);
      yield* h.assertClosed;
    }),
  );

  it.effect.skipIf(windowsHost)("shows no limits notice after the user turns usage off", () =>
    Effect.gen(function* () {
      const h = yield* makeHarness({ savedUsageAccess: "denied" });
      const provider = yield* h.instance.snapshot.refresh;
      expect(provider).toMatchObject({ enabled: true, installed: true });
      expect(
        collectLimitNotices(
          new Map([
            [
              EnvironmentId.make("env-a"),
              {
                entry: { target: { label: "Laptop" } },
                serverConfig: { providers: [provider] },
              },
            ],
          ]),
        ),
      ).toEqual([]);
      yield* h.assertClosed;
    }),
  );

  it.effect.skipIf(windowsHost)("keeps API-key limits unsupported without asking for access", () =>
    Effect.gen(function* () {
      const h = yield* makeHarness({
        config: { authMethod: "gemini-api-key", apiKey: "test-key" },
        usageAccess: Effect.succeed(false),
        signedIn: true,
        usageVersion: "1.5.22",
      });
      const snapshot = yield* usageLimitsMatching(h);
      expect(snapshot.usageLimits?.unavailable?.reason).toBe("unsupported");
      expect(snapshot.usageLimits?.needsUsageAccess).toBeUndefined();
      expect(snapshot.auth.email).toBeUndefined();
      expect(h.launches.filter((launch) => launch.args.includes("usage"))).toEqual([]);
      yield* h.assertClosed;
    }),
  );

  it.effect.skipIf(windowsHost)("stops reading usage as soon as usage access is denied", () =>
    Effect.gen(function* () {
      let allowed = true;
      const h = yield* makeHarness({
        usageAccess: Effect.sync(() => allowed),
        signedIn: true,
        usageVersion: "1.5.22",
        usageStdout: JSON.stringify({
          status: "SUCCESS",
          command: {
            name: "usage",
            data: {
              groups: [
                {
                  name: "Gemini Models",
                  buckets: [{ id: "gemini-weekly", window: "weekly", remaining_fraction: 0.5 }],
                },
              ],
            },
          },
        }),
      });
      const usageArgs = () =>
        h.launches
          .filter((launch) => launch.args.includes("usage"))
          .map((launch) => launch.args.slice(-2));
      const before = yield* usageLimitsMatching(h);
      expect(before.usageLimits?.windows.map((window) => window.id)).toEqual(["gemini-weekly"]);
      expect(before.auth.email).toBe("person@example.com");
      expect(usageArgs()).toEqual([["usage", "--json"]]);

      allowed = false;
      // A failed health check cannot publish limits, so it must not be what clears them.
      h.controls.failResolution = true;
      // What the registry runs when the permission changes; the clock stays inside the throttle.
      yield* h.instance.snapshot.refreshUsage!({ fresh: true });
      const after = yield* usageLimitsMatching(h, (limits) => limits.needsUsageAccess === true);
      expect(after.usageLimits?.windows).toEqual([]);
      expect(after.auth.email).toBeUndefined();
      expect(usageArgs()).toEqual([["usage", "--json"]]);
      yield* h.assertClosed;
    }),
  );

  it.effect.skipIf(windowsHost)(
    "assigns a fresh per-runtime AGY_RELAY_INSTANCE, strips ambient relay env, and resolves bound accounts via per-session affinity",
    () =>
      Effect.gen(function* () {
        const pinStore = makeCliproxyAccountPinStore();
        const affinityCalls: Array<{
          readonly sessionId: string;
          readonly provider: string | undefined;
        }> = [];
        const affinityLayer = Layer.mergeAll(
          Layer.succeed(CliproxyAccountPinStore, pinStore),
          Layer.succeed(CliproxySessionAffinityLookup, {
            lookupSessionAffinity: (input) =>
              Effect.sync(() => {
                affinityCalls.push({ sessionId: input.sessionId, provider: input.provider });
                return `auth-for-${input.sessionId}`;
              }),
          }),
        );
        return yield* Effect.gen(function* () {
          const h = yield* makeHarness({
            environment: [
              { name: "XDG_CONFIG_HOME", value: "/nonexistent-t3-test-xdg" },
              { name: "CLOUD_CODE_URL", value: "http://127.0.0.1:1/agy/test-inst" },
              { name: "AGY_RELAY_INSTANCE", value: "stale-ambient-instance" },
              { name: "AGY_RELAY_ACCOUNT", value: "stale-ambient-account" },
              { name: "AGY_RELAY_PREFERRED_ACCOUNT", value: "stale-ambient-preferred" },
              { name: "AGY_RELAY_PIN_ACCOUNT", value: "stale-ambient-pin" },
            ],
          });
          const modelSelection = {
            instanceId: h.instance.instanceId,
            model: ANTIGRAVITY_DEFAULT_MODEL,
          };
          const thread1 = ThreadId.make("thread-antigravity-relay-1");
          const thread2 = ThreadId.make("thread-antigravity-relay-2");

          const [workspace1, workspace2] = yield* Effect.scoped(
            Effect.gen(function* () {
              const ws1 = yield* h.fs.makeTempDirectoryScoped({ prefix: "t3-ag-relay-1-" });
              const policy1 = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
                runtimeMode: "approval-required",
                interactionMode: "default",
                cwd: ws1,
              });
              const session1 = yield* h.instance.orchestrationAdapter.openSession({
                threadId: thread1,
                providerSessionId: ProviderSessionId.make("provider-session-ag-relay-1"),
                modelSelection,
                runtimePolicy: policy1,
              });
              yield* session1.ensureThread({
                threadId: thread1,
                modelSelection,
                runtimePolicy: policy1,
              });
              const bound1 = yield* pinStore.resolveBoundAccount(thread1);
              expect(bound1).toMatch(/^auth-for-/);

              // Pin thread2 to the account resolved from thread1.
              pinStore.pinThreadAccount(thread2, bound1!);
              const ws2 = yield* h.fs.makeTempDirectoryScoped({ prefix: "t3-ag-relay-2-" });
              const policy2 = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
                runtimeMode: "approval-required",
                interactionMode: "default",
                cwd: ws2,
              });
              const session2 = yield* h.instance.orchestrationAdapter.openSession({
                threadId: thread2,
                providerSessionId: ProviderSessionId.make("provider-session-ag-relay-2"),
                modelSelection,
                runtimePolicy: policy2,
              });
              yield* session2.ensureThread({
                threadId: thread2,
                modelSelection,
                runtimePolicy: policy2,
              });
              return [ws1, ws2] as const;
            }),
          );

          const launch1 = h.launches.find((launch) => launch.agent && launch.cwd === workspace1);
          const launch2 = h.launches.find((launch) => launch.agent && launch.cwd === workspace2);
          expect(launch1).toBeDefined();
          expect(launch2).toBeDefined();

          const instance1 = launch1?.environment.AGY_RELAY_INSTANCE;
          const instance2 = launch2?.environment.AGY_RELAY_INSTANCE;
          expect(instance1).toMatch(/^[A-Za-z0-9._-]{1,128}$/);
          expect(instance2).toMatch(/^[A-Za-z0-9._-]{1,128}$/);
          expect(instance1).not.toBe("stale-ambient-instance");
          expect(instance2).not.toBe("stale-ambient-instance");
          expect(instance1).not.toBe(instance2);

          // Ambient relay account env vars must be stripped for unpinned thread1.
          expect(launch1?.environment.AGY_RELAY_ACCOUNT).toBeUndefined();
          expect(launch1?.environment.AGY_RELAY_PREFERRED_ACCOUNT).toBeUndefined();
          expect(launch1?.environment.AGY_RELAY_PIN_ACCOUNT).toBeUndefined();

          // Pinned thread2 gets the account resolved from thread1 via management lookup.
          expect(affinityCalls.some((c) => c.provider === "antigravity")).toBe(true);
          const expectedPinnedAccount = `auth-for-${affinityCalls[0]?.sessionId}`;
          expect(launch2?.environment.AGY_RELAY_PREFERRED_ACCOUNT).toBe(expectedPinnedAccount);
          expect(launch2?.environment.AGY_RELAY_PIN_ACCOUNT).toBe(expectedPinnedAccount);
          expect(launch2?.environment.AGY_RELAY_ACCOUNT).toBeUndefined();

          // Closing the scopes unregisters the live bound-account resolvers (no new lookup calls).
          const countAfterDispose = affinityCalls.length;
          expect(yield* pinStore.resolveBoundAccount(thread1)).toBe(expectedPinnedAccount);
          expect(yield* pinStore.resolveBoundAccount(thread2)).toBeUndefined();
          expect(affinityCalls.length).toBe(countAfterDispose);

          yield* h.assertClosed;
        }).pipe(Effect.provide(affinityLayer));
      }),
  );

  it.effect.skipIf(windowsHost)(
    "omits AGY_RELAY_INSTANCE on non-relay spawns so SharedAcpProcess pools them, while isolating relay-configured sessions",
    () =>
      Effect.gen(function* () {
        const pinStore = makeCliproxyAccountPinStore();
        const pinLayer = Layer.succeed(CliproxyAccountPinStore, pinStore);
        return yield* Effect.gen(function* () {
          // Non-relay: two concurrent sessions on 1.6.1+ must omit AGY_RELAY_INSTANCE / pin vars
          // and share a single agy process.
          const nonRelayResult = yield* Effect.scoped(
            Effect.gen(function* () {
              const nonRelay = yield* makeHarness({
                environment: [
                  { name: "T3CODE_ANTIGRAVITY_SHARED_PROCESS", value: "1" },
                  { name: "AGY_RELAY_INSTANCE", value: "stale-ambient-instance" },
                  { name: "AGY_RELAY_PIN_ACCOUNT", value: "stale-ambient-pin" },
                  { name: "AGY_RELAY_PREFERRED_ACCOUNT", value: "stale-ambient-preferred" },
                ],
              });
              nonRelay.controls.selected = { ...nonRelay.first, version: "1.6.1" };
              const nonRelayModel = {
                instanceId: nonRelay.instance.instanceId,
                model: ANTIGRAVITY_DEFAULT_MODEL,
              };
              const nonRelayThread1 = ThreadId.make("thread-ag-non-relay-shared-1");
              const nonRelayThread2 = ThreadId.make("thread-ag-non-relay-shared-2");
              pinStore.pinThreadAccount(nonRelayThread2, "auth-ignored-without-relay");
              yield* Effect.scoped(
                Effect.gen(function* () {
                  const ws1 = yield* nonRelay.fs.makeTempDirectoryScoped({ prefix: "t3-ag-nr-1-" });
                  const ws2 = yield* nonRelay.fs.makeTempDirectoryScoped({ prefix: "t3-ag-nr-2-" });
                  const policy1 = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
                    runtimeMode: "approval-required",
                    interactionMode: "default",
                    cwd: ws1,
                  });
                  const policy2 = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
                    runtimeMode: "approval-required",
                    interactionMode: "default",
                    cwd: ws2,
                  });
                  const s1 = yield* nonRelay.instance.orchestrationAdapter.openSession({
                    threadId: nonRelayThread1,
                    providerSessionId: ProviderSessionId.make("provider-session-ag-nr-1"),
                    modelSelection: nonRelayModel,
                    runtimePolicy: policy1,
                  });
                  expect(s1.isSharedProcess).toBe(true);
                  yield* s1.ensureThread({
                    threadId: nonRelayThread1,
                    modelSelection: nonRelayModel,
                    runtimePolicy: policy1,
                  });
                  const s2 = yield* nonRelay.instance.orchestrationAdapter.openSession({
                    threadId: nonRelayThread2,
                    providerSessionId: ProviderSessionId.make("provider-session-ag-nr-2"),
                    modelSelection: nonRelayModel,
                    runtimePolicy: policy2,
                  });
                  expect(s2.isSharedProcess).toBe(true);
                  yield* s2.ensureThread({
                    threadId: nonRelayThread2,
                    modelSelection: nonRelayModel,
                    runtimePolicy: policy2,
                  });
                }),
              );
              return { launches: nonRelay.launches, profileDirectory: nonRelay.profileDirectory };
            }),
          );
          const nonRelayAgentLaunches = nonRelayResult.launches.filter((launch) => launch.agent);
          expect(nonRelayAgentLaunches).toHaveLength(1);
          expect(nonRelayAgentLaunches[0]?.cwd).toBe(nonRelayResult.profileDirectory);
          expect(nonRelayAgentLaunches[0]?.environment.AGY_RELAY_INSTANCE).toBeUndefined();
          expect(nonRelayAgentLaunches[0]?.environment.AGY_RELAY_PIN_ACCOUNT).toBeUndefined();
          expect(nonRelayAgentLaunches[0]?.environment.AGY_RELAY_PREFERRED_ACCOUNT).toBeUndefined();
          for (const launch of nonRelayResult.launches) {
            yield* launch.handle.exitCode.pipe(Effect.ignore);
            expect(yield* launch.handle.isRunning).toBe(false);
          }

          // Relay-configured: two concurrent sessions on 1.6.1+ get distinct AGY_RELAY_INSTANCE
          // values in shared.process env and therefore never share a process.
          const relayResult = yield* Effect.scoped(
            Effect.gen(function* () {
              const relay = yield* makeHarness({
                environment: [
                  { name: "T3CODE_ANTIGRAVITY_SHARED_PROCESS", value: "1" },
                  { name: "XDG_CONFIG_HOME", value: "/nonexistent-t3-test-xdg" },
                  { name: "CLOUD_CODE_URL", value: "http://127.0.0.1:1/agy/test-inst" },
                ],
              });
              relay.controls.selected = { ...relay.first, version: "1.6.1" };
              const relayModel = {
                instanceId: relay.instance.instanceId,
                model: ANTIGRAVITY_DEFAULT_MODEL,
              };
              const relayThread1 = ThreadId.make("thread-ag-relay-isolated-1");
              const relayThread2 = ThreadId.make("thread-ag-relay-isolated-2");
              pinStore.pinThreadAccount(relayThread2, "auth-isolated-2");
              yield* Effect.scoped(
                Effect.gen(function* () {
                  const ws1 = yield* relay.fs.makeTempDirectoryScoped({ prefix: "t3-ag-ri-1-" });
                  const ws2 = yield* relay.fs.makeTempDirectoryScoped({ prefix: "t3-ag-ri-2-" });
                  const policy1 = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
                    runtimeMode: "approval-required",
                    interactionMode: "default",
                    cwd: ws1,
                  });
                  const policy2 = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
                    runtimeMode: "approval-required",
                    interactionMode: "default",
                    cwd: ws2,
                  });
                  const s1 = yield* relay.instance.orchestrationAdapter.openSession({
                    threadId: relayThread1,
                    providerSessionId: ProviderSessionId.make("provider-session-ag-ri-1"),
                    modelSelection: relayModel,
                    runtimePolicy: policy1,
                  });
                  expect(s1.isSharedProcess).toBe(false);
                  yield* s1.ensureThread({
                    threadId: relayThread1,
                    modelSelection: relayModel,
                    runtimePolicy: policy1,
                  });
                  const s2 = yield* relay.instance.orchestrationAdapter.openSession({
                    threadId: relayThread2,
                    providerSessionId: ProviderSessionId.make("provider-session-ag-ri-2"),
                    modelSelection: relayModel,
                    runtimePolicy: policy2,
                  });
                  expect(s2.isSharedProcess).toBe(false);
                  yield* s2.ensureThread({
                    threadId: relayThread2,
                    modelSelection: relayModel,
                    runtimePolicy: policy2,
                  });
                }),
              );
              return { launches: relay.launches, profileDirectory: relay.profileDirectory };
            }),
          );
          const relayAgentLaunches = relayResult.launches.filter((launch) => launch.agent);
          expect(relayAgentLaunches).toHaveLength(2);
          expect(relayAgentLaunches[0]?.cwd).toBe(relayResult.profileDirectory);
          expect(relayAgentLaunches[1]?.cwd).toBe(relayResult.profileDirectory);
          expect(relayAgentLaunches[0]?.environment.AGY_RELAY_INSTANCE).toMatch(
            /^[A-Za-z0-9._-]{1,128}$/,
          );
          expect(relayAgentLaunches[1]?.environment.AGY_RELAY_INSTANCE).toMatch(
            /^[A-Za-z0-9._-]{1,128}$/,
          );
          expect(relayAgentLaunches[0]?.environment.AGY_RELAY_INSTANCE).not.toBe(
            relayAgentLaunches[1]?.environment.AGY_RELAY_INSTANCE,
          );
          expect(relayAgentLaunches[0]?.environment.AGY_RELAY_PIN_ACCOUNT).toBeUndefined();
          expect(relayAgentLaunches[1]?.environment.AGY_RELAY_PIN_ACCOUNT).toBe("auth-isolated-2");
          expect(relayAgentLaunches[1]?.environment.AGY_RELAY_PREFERRED_ACCOUNT).toBe(
            "auth-isolated-2",
          );
          for (const launch of relayResult.launches) {
            yield* launch.handle.exitCode.pipe(Effect.ignore);
            expect(yield* launch.handle.isRunning).toBe(false);
          }
        }).pipe(Effect.provide(pinLayer));
      }),
  );

  it.effect.skipIf(windowsHost)(
    "merges CLIProxyAPI aggregated antigravity models on refresh and skips CLIProxyAPI for direct Google or API-key auth",
    () =>
      Effect.gen(function* () {
        const fetchedUrls: Array<string> = [];
        const mockFetch: typeof fetch = async (input, init) => {
          const url = String(input);
          fetchedUrls.push(url);
          expect((init?.headers as Record<string, string> | undefined)?.Authorization).toBe(
            "Bearer test-cliproxy-key",
          );
          return Response.json({
            provider: "antigravity",
            observed_at: "2026-12-23T16:10:00Z",
            credentials_total: 4,
            credentials_enabled: 4,
            tiers: ["free-tier", "g1-pro-tier"],
            models: [
              {
                id: "gemini-4-neon-high",
                display_name: "Gemini 4 Neon (High)",
                bucket: "gemini-weekly",
                available: true,
                supporting_credentials: 3,
                available_credentials: 2,
                tiers: ["g1-pro-tier"],
                free_tier_supported: false,
              },
              {
                id: "gemini-4-neon-xhigh",
                display_name: "Gemini 4 Neon (Extra High)",
                bucket: "gemini-weekly",
                available: true,
                supporting_credentials: 3,
                available_credentials: 2,
                tiers: ["g1-pro-tier"],
                free_tier_supported: false,
              },
              {
                id: "claude-opus-5-5-high",
                display_name: "Claude Opus 5.5 (High)",
                bucket: "3p-weekly",
                available: true,
                supporting_credentials: 3,
                available_credentials: 3,
                tiers: ["g1-pro-tier"],
                free_tier_supported: false,
              },
            ],
          });
        };

        const sourceId = UsageLimitSourceId.make("cliproxy-local");
        const settingsService = yield* ServerSettings.ServerSettingsService;
        yield* settingsService.updateSettings({
          usageLimitSources: {
            [sourceId]: {
              kind: "cliproxy",
              url: "http://127.0.0.1:8317",
              managementKey: "test-cliproxy-key",
              enabled: true,
            },
          },
        });

        const h = yield* makeHarness({
          environment: [{ name: "CLOUD_CODE_URL", value: "http://127.0.0.1:8317/agy/test-inst" }],
        }).pipe(Effect.provideService(CliproxyProviderModelsFetch, mockFetch));

        yield* h.refresh();
        const snapshot = yield* h.instance.snapshot.getSnapshot;
        expect(fetchedUrls.length).toBeGreaterThan(0);
        expect(
          fetchedUrls.every(
            (url) =>
              url === "http://127.0.0.1:8317/v8/management/routing/providers/antigravity/models",
          ),
        ).toBe(true);
        const slugs = snapshot.models.map((m) => m.slug);
        expect(slugs).toContain("gemini-4-neon");
        expect(slugs).toContain("claude-opus-5-5");
        expect(slugs).not.toContain("gemini-4-neon-high");
        expect(slugs).not.toContain("gemini-4-neon-xhigh");
        expect(
          snapshot.models.find((m) => m.slug === "gemini-4-neon")?.capabilities
            ?.optionDescriptors?.[0],
        ).toMatchObject({
          id: "thought_level",
          role: "reasoning",
          currentValue: "high",
          options: [
            { id: "high", label: "High" },
            { id: "xhigh", label: "Extra High" },
          ],
        });
        yield* h.assertClosed;

        // Direct Google CLOUD_CODE_URL and gemini-api-key instances must never query CLIProxyAPI models.
        const countAfterRelay = fetchedUrls.length;
        const directGoogle = yield* makeHarness({
          environment: [{ name: "CLOUD_CODE_URL", value: "https://cloudcode-pa.googleapis.com" }],
        }).pipe(Effect.provideService(CliproxyProviderModelsFetch, mockFetch));
        yield* directGoogle.refresh();
        expect(fetchedUrls.length).toBe(countAfterRelay);
        yield* directGoogle.assertClosed;

        const apiKeyInstance = yield* makeHarness({
          config: { authMethod: "gemini-api-key", apiKey: "test-api-key" },
        }).pipe(Effect.provideService(CliproxyProviderModelsFetch, mockFetch));
        yield* apiKeyInstance.refresh();
        expect(fetchedUrls.length).toBe(countAfterRelay);
        yield* apiKeyInstance.assertClosed;

        yield* settingsService.updateSettings({
          usageLimitSources: { [sourceId]: null },
        });
      }),
  );

  it.effect.skipIf(windowsHost)(
    "merges CLIProxyAPI local models and spawns gateway-mode agy without OAuth/relay env or credentials",
    () =>
      Effect.gen(function* () {
        const pinStore = makeCliproxyAccountPinStore();
        const hostBaseEnv = yield* HostProcess.Environment;
        const localModelId = "qwen3.8-27b-quasar";
        const gatewaySecret = "scoped-agy-local-gateway-key-xyz";
        const localEntry: CliproxyLocalModelEntry = {
          id: localModelId,
          displayName: "Qwen 3.8 27B Quasar",
          provider: "ninfer",
          isLocal: true,
          harnesses: ["antigravity", "claude-code"],
          contextLength: 262_144,
          maxOutputTokens: 32_768,
          capabilities: {
            thinking: true,
            toolSearch: false,
            vision: false,
            reasoningEfforts: ["low", "medium", "high"],
          },
          servingState: "queued",
          servingDetail: {
            phase: "STARTING",
            reason: "Model loading onto GPU",
            queuePosition: 1,
            inFlightRequests: 0,
            heldRequests: 1,
            estimatedStartAt: null,
          },
          launch: {
            antigravity: {
              mode: "gateway",
              gatewayUrlPath: "/local/agy",
              wireProtocol: "gemini",
              modelId: localModelId,
              apiKey: gatewaySecret,
              disableIdleTimeout: true,
              queueWaitTimeoutMs: 86_400_000,
            },
          },
        };
        const localModelsLayer = Layer.succeed(
          CliproxyLocalModels.CliproxyLocalModels,
          CliproxyLocalModels.CliproxyLocalModels.of({
            getModelsForHarness: (harness) =>
              Effect.succeed(harness === "antigravity" ? [localEntry] : []),
            resolveLaunchSpec: (harness, modelId) =>
              Effect.succeed(
                harness === "antigravity" && modelId === localModelId
                  ? ({
                      sourceId: UsageLimitSourceId.make("cliproxy-local"),
                      hubUrl: "http://127.0.0.1:8317",
                      hubOrigin: "http://127.0.0.1:8317",
                      model: localEntry,
                      launch: localEntry.launch.antigravity!,
                    } as never)
                  : undefined,
              ),
            streamChanges: Stream.empty,
          }),
        );

        yield* Effect.gen(function* () {
          const h = yield* makeHarness().pipe(
            Effect.provideService(HostProcess.Environment, {
              ...hostBaseEnv,
              CLOUD_CODE_URL: "http://127.0.0.1:8317/agy/ambient",
              AICODE_ENDPOINT_URL: "http://127.0.0.1:8317/aicode",
              GEMINI_API_KEY: "ambient-gemini-secret",
              AGY_RELAY_URL: "http://127.0.0.1:8317/relay",
              AGY_RELAY_INSTANCE: "ambient-relay-inst",
              AGY_RELAY_PIN_ACCOUNT: "paid-google@example.com",
              AGY_RELAY_TOKEN: "ambient-relay-token",
            }),
          );
          yield* h.refresh();
          const snapshot = yield* h.instance.snapshot.getSnapshot;
          const discovered = snapshot.models.find((model) => model.slug === localModelId);
          expect(discovered).toBeDefined();
          expect(discovered?.subProvider).toBe("ninfer");
          expect(discovered?.isCustom).toBe(false);
          expect(discovered?.localModel).toMatchObject({
            provider: "ninfer",
            servingState: "queued",
            contextLength: 262_144,
            maxOutputTokens: 32_768,
          });
          // Gateway secret must never leak into the client-facing snapshot.
          expect(JSON.stringify(snapshot)).not.toContain(gatewaySecret);

          // Switching between subscription and local gateway requires a fresh process handoff.
          const sessionCapabilities = yield* h.instance.orchestrationAdapter.getCapabilities();
          const toLocal = yield* h.instance.orchestrationAdapter.planSelectionTransition({
            current: { instanceId: h.instance.instanceId, model: "gemini-4-neon" },
            target: { instanceId: h.instance.instanceId, model: localModelId },
            sessionCapabilities,
          });
          expect(toLocal).toEqual({ type: "create_with_handoff" });
          const toSubscription = yield* h.instance.orchestrationAdapter.planSelectionTransition({
            current: { instanceId: h.instance.instanceId, model: localModelId },
            target: { instanceId: h.instance.instanceId, model: "gemini-4-neon" },
            sessionCapabilities,
          });
          expect(toSubscription).toEqual({ type: "create_with_handoff" });

          const threadId = ThreadId.make("thread-antigravity-local-gateway");
          pinStore.pinThreadAccount(threadId, "paid-google@example.com");
          const localSelection = {
            instanceId: h.instance.instanceId,
            model: localModelId,
          };

          const [workspace, ensuredThread] = yield* Effect.scoped(
            Effect.gen(function* () {
              const ws = yield* h.fs.makeTempDirectoryScoped({ prefix: "t3-ag-local-gw-" });
              const policy = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
                runtimeMode: "approval-required",
                interactionMode: "default",
                cwd: ws,
              });
              const session = yield* h.instance.orchestrationAdapter.openSession({
                threadId,
                providerSessionId: ProviderSessionId.make("provider-session-ag-local-gw"),
                modelSelection: localSelection,
                runtimePolicy: policy,
              });
              const ensured = yield* session.ensureThread({
                threadId,
                modelSelection: localSelection,
                runtimePolicy: policy,
              });
              return [ws, ensured] as const;
            }),
          );

          const launch = h.launches.find((item) => item.agent && item.cwd === workspace);
          expect(launch).toBeDefined();
          expect(launch?.environment.AGY_LLM_GATEWAY_URL).toBe("http://127.0.0.1:8317/local/agy");
          expect(launch?.environment.AGY_LLM_GATEWAY_API_KEY).toBe(gatewaySecret);
          expect(launch?.environment.CLOUD_CODE_URL).toBeUndefined();
          expect(launch?.environment.AICODE_ENDPOINT_URL).toBeUndefined();
          expect(launch?.environment.GEMINI_API_KEY).toBeUndefined();
          expect(launch?.environment.AGY_RELAY_URL).toBeUndefined();
          expect(launch?.environment.AGY_RELAY_INSTANCE).toBeUndefined();
          expect(launch?.environment.AGY_RELAY_PIN_ACCOUNT).toBeUndefined();
          expect(launch?.environment.AGY_RELAY_PREFERRED_ACCOUNT).toBeUndefined();
          expect(launch?.environment.AGY_RELAY_TOKEN).toBeUndefined();
          expect(ensuredThread.nativeMetadata?.cliproxyRelayInstanceId).toBeUndefined();
          expect(ensuredThread.nativeMetadata?.cliproxyServingAccountId).toBeUndefined();

          yield* h.assertClosed;
        }).pipe(
          Effect.provide(
            Layer.mergeAll(Layer.succeed(CliproxyAccountPinStore, pinStore), localModelsLayer),
          ),
        );
      }),
  );

  it.effect.skipIf(windowsHost)(
    "never joins sharedProcesses for localGatewayMode sessions even when shareProcess is true, kept is undefined, and relay env is unset",
    () =>
      Effect.gen(function* () {
        const localModelId = "qwen3.8-27b-quasar";
        const gatewaySecret = "scoped-agy-local-gateway-key-isolated";
        const localEntry: CliproxyLocalModelEntry = {
          id: localModelId,
          displayName: "Qwen 3.8 27B Quasar",
          provider: "ninfer",
          isLocal: true,
          harnesses: ["antigravity"],
          contextLength: 262_144,
          maxOutputTokens: 32_768,
          capabilities: {
            thinking: true,
            toolSearch: false,
            vision: false,
            reasoningEfforts: ["low", "medium", "high"],
          },
          servingState: "serving",
          launch: {
            antigravity: {
              mode: "gateway",
              gatewayUrlPath: "/local/agy",
              wireProtocol: "gemini",
              modelId: localModelId,
              apiKey: gatewaySecret,
              disableIdleTimeout: true,
              queueWaitTimeoutMs: 86_400_000,
            },
          },
        };
        const localModelsLayer = Layer.succeed(
          CliproxyLocalModels.CliproxyLocalModels,
          CliproxyLocalModels.CliproxyLocalModels.of({
            getModelsForHarness: (harness) =>
              Effect.succeed(harness === "antigravity" ? [localEntry] : []),
            resolveLaunchSpec: (harness, modelId) =>
              Effect.succeed(
                harness === "antigravity" && modelId === localModelId
                  ? ({
                      sourceId: UsageLimitSourceId.make("cliproxy-local"),
                      hubUrl: "http://127.0.0.1:8317",
                      hubOrigin: "http://127.0.0.1:8317",
                      model: localEntry,
                      launch: localEntry.launch.antigravity!,
                    } as never)
                  : undefined,
              ),
            streamChanges: Stream.empty,
          }),
        );

        const result = yield* Effect.scoped(
          Effect.gen(function* () {
            // Clear ambient relay URL vars and opt into shared processes so non-relay Google
            // sessions stay eligible for pooling while localGatewayMode still never joins it.
            const h = yield* makeHarness({
              environment: [
                { name: "T3CODE_ANTIGRAVITY_SHARED_PROCESS", value: "1" },
                { name: "CLOUD_CODE_URL", value: "" },
                { name: "AICODE_ENDPOINT_URL", value: "" },
                { name: "BAICODE_ENDPOINT_URL", value: "" },
                { name: "USER_INFO_OVERRIDE_URL", value: "" },
              ],
            });
            // 1.6.1+ enables sharedProcesses pooling when shareProcess: true && kept === undefined.
            h.controls.selected = { ...h.first, version: "1.6.1" };
            const googleModel = {
              instanceId: h.instance.instanceId,
              model: ANTIGRAVITY_DEFAULT_MODEL,
            };
            const localModel = {
              instanceId: h.instance.instanceId,
              model: localModelId,
            };
            const workspaces = yield* Effect.scoped(
              Effect.gen(function* () {
                const wsGoogle1 = yield* h.fs.makeTempDirectoryScoped({ prefix: "t3-ag-g1-" });
                const wsGoogle2 = yield* h.fs.makeTempDirectoryScoped({ prefix: "t3-ag-g2-" });
                const wsLocal1 = yield* h.fs.makeTempDirectoryScoped({ prefix: "t3-ag-l1-" });
                const wsLocal2 = yield* h.fs.makeTempDirectoryScoped({ prefix: "t3-ag-l2-" });
                const policyFor = (cwd: string) =>
                  ProviderAdapter.ProviderAdapterRuntimePolicy.make({
                    runtimeMode: "approval-required",
                    interactionMode: "default",
                    cwd,
                  });

                const tGoogle1 = ThreadId.make("thread-ag-tos-google-1");
                const tGoogle2 = ThreadId.make("thread-ag-tos-google-2");
                const tLocal1 = ThreadId.make("thread-ag-tos-local-1");
                const tLocal2 = ThreadId.make("thread-ag-tos-local-2");

                const sGoogle1 = yield* h.instance.orchestrationAdapter.openSession({
                  threadId: tGoogle1,
                  providerSessionId: ProviderSessionId.make("provider-session-ag-tos-google-1"),
                  modelSelection: googleModel,
                  runtimePolicy: policyFor(wsGoogle1),
                });
                yield* sGoogle1.ensureThread({
                  threadId: tGoogle1,
                  modelSelection: googleModel,
                  runtimePolicy: policyFor(wsGoogle1),
                });

                const sLocal1 = yield* h.instance.orchestrationAdapter.openSession({
                  threadId: tLocal1,
                  providerSessionId: ProviderSessionId.make("provider-session-ag-tos-local-1"),
                  modelSelection: localModel,
                  runtimePolicy: policyFor(wsLocal1),
                });
                yield* sLocal1.ensureThread({
                  threadId: tLocal1,
                  modelSelection: localModel,
                  runtimePolicy: policyFor(wsLocal1),
                });

                const sGoogle2 = yield* h.instance.orchestrationAdapter.openSession({
                  threadId: tGoogle2,
                  providerSessionId: ProviderSessionId.make("provider-session-ag-tos-google-2"),
                  modelSelection: googleModel,
                  runtimePolicy: policyFor(wsGoogle2),
                });
                yield* sGoogle2.ensureThread({
                  threadId: tGoogle2,
                  modelSelection: googleModel,
                  runtimePolicy: policyFor(wsGoogle2),
                });

                const sLocal2 = yield* h.instance.orchestrationAdapter.openSession({
                  threadId: tLocal2,
                  providerSessionId: ProviderSessionId.make("provider-session-ag-tos-local-2"),
                  modelSelection: localModel,
                  runtimePolicy: policyFor(wsLocal2),
                });
                yield* sLocal2.ensureThread({
                  threadId: tLocal2,
                  modelSelection: localModel,
                  runtimePolicy: policyFor(wsLocal2),
                });

                return { wsLocal1, wsLocal2 };
              }),
            );
            return {
              launches: h.launches,
              profileDirectory: h.profileDirectory,
              wsLocal1: workspaces.wsLocal1,
              wsLocal2: workspaces.wsLocal2,
            };
          }),
        ).pipe(Effect.provide(localModelsLayer));

        const agentLaunches = result.launches.filter((launch) => launch.agent);
        // Two Google-hosted non-relay sessions share 1 pooled process; two localGatewayMode
        // sessions each spawn their own dedicated process and never join sharedProcesses.
        expect(agentLaunches).toHaveLength(3);
        const sharedGoogleLaunches = agentLaunches.filter(
          (launch) => launch.cwd === result.profileDirectory,
        );
        expect(sharedGoogleLaunches).toHaveLength(1);
        expect(sharedGoogleLaunches[0]?.environment.AGY_LLM_GATEWAY_URL).toBeUndefined();
        expect(sharedGoogleLaunches[0]?.environment.AGY_LLM_GATEWAY_API_KEY).toBeUndefined();

        const localLaunch1 = agentLaunches.find((launch) => launch.cwd === result.wsLocal1);
        const localLaunch2 = agentLaunches.find((launch) => launch.cwd === result.wsLocal2);
        expect(localLaunch1).toBeDefined();
        expect(localLaunch2).toBeDefined();
        expect(localLaunch1?.environment.AGY_LLM_GATEWAY_URL).toBe(
          "http://127.0.0.1:8317/local/agy",
        );
        expect(localLaunch1?.environment.AGY_LLM_GATEWAY_API_KEY).toBe(gatewaySecret);
        expect(localLaunch2?.environment.AGY_LLM_GATEWAY_URL).toBe(
          "http://127.0.0.1:8317/local/agy",
        );
        expect(localLaunch2?.environment.AGY_LLM_GATEWAY_API_KEY).toBe(gatewaySecret);

        for (const launch of result.launches) {
          yield* launch.handle.exitCode.pipe(Effect.ignore);
          expect(yield* launch.handle.isRunning).toBe(false);
        }
      }),
  );

  it.effect.skipIf(windowsHost)(
    "prepares the project dev shell and injects BASH_ENV and PROMPT_COMMAND into Antigravity sessions",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const devShellsDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-ag-devshell-dir-" });
        const bashEnvPath = path.join(devShellsDir, "agent-shell.sh");
        const promptCommand = `. '${bashEnvPath}'`;
        const prepared: Array<string> = [];
        const devShellLayer = Layer.succeed(
          DevShellEnvironment,
          DevShellEnvironment.of({
            environment: {
              BASH_ENV: bashEnvPath,
              PROMPT_COMMAND: promptCommand,
            },
            claudeEnvironment: {},
            prepare: (cwd) =>
              Effect.sync(() => {
                prepared.push(cwd);
              }),
            drain: Effect.void,
          }),
        );
        const hostBaseEnv = yield* HostProcess.Environment;
        const h = yield* makeHarness().pipe(
          Effect.provide(devShellLayer),
          Effect.provideService(HostProcess.Environment, {
            ...hostBaseEnv,
            BASH_ENV: "/host/inherited-bash-env.sh",
            PROMPT_COMMAND: "host_prompt",
          }),
        );
        const modelSelection = {
          instanceId: h.instance.instanceId,
          model: ANTIGRAVITY_DEFAULT_MODEL,
        };
        const threadId = ThreadId.make("thread-antigravity-devshell");
        const workspace = yield* Effect.scoped(
          Effect.gen(function* () {
            const scopedWorkspace = yield* h.fs.makeTempDirectoryScoped({
              prefix: "t3-ag-devshell-",
            });
            const runtimePolicy = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
              runtimeMode: "approval-required",
              interactionMode: "default",
              cwd: scopedWorkspace,
            });
            const session = yield* h.instance.orchestrationAdapter.openSession({
              threadId,
              providerSessionId: ProviderSessionId.make("provider-session-antigravity-devshell"),
              modelSelection,
              runtimePolicy,
            });
            const providerThread = yield* session.ensureThread({
              threadId,
              modelSelection,
              runtimePolicy,
            });
            const now = yield* DateTime.now;
            yield* session.startTurn({
              appThread: {
                createdBy: "user",
                creationSource: "web",
                id: threadId,
                projectId: ProjectId.make("project-antigravity-devshell"),
                title: "Antigravity dev shell",
                providerInstanceId: h.instance.instanceId,
                modelSelection,
                runtimeMode: "approval-required",
                interactionMode: "default",
                branch: null,
                worktreePath: null,
                activeProviderThreadId: providerThread.id,
                lineage: {
                  parentThreadId: null,
                  relationshipToParent: null,
                  rootThreadId: threadId,
                },
                forkedFrom: null,
                createdAt: now,
                updatedAt: now,
                archivedAt: null,
                settledOverride: null,
                settledAt: null,
                lastVisitedAt: null,
                deletedAt: null,
              },
              threadId,
              runId: RunId.make("run-antigravity-devshell"),
              runOrdinal: 1,
              providerTurnOrdinal: 1,
              attemptId: RunAttemptId.make("attempt-antigravity-devshell"),
              rootNodeId: NodeId.make("node-antigravity-devshell"),
              providerThread,
              message: {
                createdBy: "user",
                creationSource: "web",
                messageId: MessageId.make("message-antigravity-devshell"),
                text: "Say ok.",
                attachments: [],
              },
              modelSelection,
              runtimePolicy,
            });
            yield* session.events.pipe(
              Stream.takeUntil((event) => event.type === "turn.terminal"),
              Stream.runDrain,
            );
            return scopedWorkspace;
          }),
        );

        const agentLaunch = h.launches.find((launch) => launch.agent && launch.cwd === workspace);
        expect(agentLaunch).toBeDefined();
        expect(agentLaunch?.environment.BASH_ENV).toBe(bashEnvPath);
        expect(agentLaunch?.environment.PROMPT_COMMAND).toBe(promptCommand);
        expect(agentLaunch?.environment.__T3_DEVSHELL_SKIP_EXEC).toBe(agentLaunch?.command);
        const profileDirectory = agentLaunch?.profileDirectory;
        expect(profileDirectory).toBeDefined();
        const projectConfigPath = path.join(
          profileDirectory!,
          "config",
          "projects",
          "default-cli-project.json",
        );
        const projectConfig = yield* fs.readFileString(projectConfigPath);
        expect(projectConfig).toContain(`read_file(${devShellsDir})`);
        // Prepared once on runtime startup and again on turn prompt so flake edits refresh on demand.
        expect(prepared).toEqual([workspace, workspace]);
        yield* h.assertClosed;
      }),
  );
});
