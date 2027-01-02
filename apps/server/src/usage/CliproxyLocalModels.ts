import { type ServerSettings, UsageLimitSourceConfig } from "@t3tools/contracts/settings";
import { isSecretReference, settingsSecretLiteral } from "@t3tools/contracts/settingsSecretValue";
import type { UsageLimitSourceId } from "@t3tools/contracts/usageLimitSourceId";
import * as SecretResolver from "@t3tools/secret-provider-core/server/SecretResolver";
import * as Context from "effect/Context";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as PubSub from "effect/PubSub";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";

import * as SecretResolverLayer from "../secrets/SecretResolver.ts";
import { resolveSettingsSecrets } from "../secrets/settingsSecretValue.ts";
import * as Settings from "../serverSettings.ts";
import {
  cliproxyEndpointMatchesSource,
  cliproxyHubOrigin,
  cliproxyLocalModelsEndpointUrl,
  parseCliproxyLocalModelsPayload,
  parseCliproxyLocalModelsRevision,
  type CliproxyLocalModelAntigravityLaunch,
  type CliproxyLocalModelClaudeCodeLaunch,
  type CliproxyLocalModelCodexLaunch,
  type CliproxyLocalModelEntry,
  type CliproxyLocalModelHarness,
  type CliproxyLocalModelsSnapshot,
} from "./cliproxyApi.ts";

export type CliproxyLocalModelLaunchForHarness<H extends CliproxyLocalModelHarness> =
  H extends "antigravity"
    ? CliproxyLocalModelAntigravityLaunch
    : H extends "claude-code"
      ? CliproxyLocalModelClaudeCodeLaunch
      : CliproxyLocalModelCodexLaunch;

export interface ResolvedLocalModelLaunch<
  H extends CliproxyLocalModelHarness = CliproxyLocalModelHarness,
> {
  readonly sourceId: UsageLimitSourceId;
  readonly hubUrl: string;
  readonly hubOrigin: string;
  readonly model: CliproxyLocalModelEntry;
  readonly launch: CliproxyLocalModelLaunchForHarness<H>;
  /** Optional matching-origin client API key from configured provider instances when launch omits api_key. */
  readonly fallbackClientApiKey?: string | undefined;
}

export const LocalModelsFetch = Context.Reference<typeof fetch>("t3/usage/LocalModelsFetch", {
  defaultValue: () => globalThis.fetch,
});

export class CliproxyLocalModels extends Context.Service<
  CliproxyLocalModels,
  {
    readonly getModelsForHarness: (
      harness: CliproxyLocalModelHarness,
      endpointUrl?: string,
    ) => Effect.Effect<ReadonlyArray<CliproxyLocalModelEntry>>;
    readonly resolveLaunchSpec: <H extends CliproxyLocalModelHarness>(
      harness: H,
      modelId: string,
      endpointUrl?: string,
    ) => Effect.Effect<ResolvedLocalModelLaunch<H> | undefined>;
    readonly streamChanges: Stream.Stream<void>;
  }
>()("t3/usage/CliproxyLocalModels") {}

const SNAPSHOT_FETCH_TIMEOUT = Duration.seconds(10);
const INITIAL_RECONNECT_BACKOFF_MS = 1_000;
const MAX_RECONNECT_BACKOFF_MS = 60_000;
const UNSUPPORTED_RETRY_BACKOFF = Duration.minutes(5);
const NON_SSE_POLL_BACKOFF = Duration.seconds(30);
const MAX_SSE_FRAME_BYTES = 2 * 1024 * 1024;

const CLIENT_BASE_URL_ENV_KEYS = [
  "ANTHROPIC_BASE_URL",
  "OPENAI_BASE_URL",
  "AGY_LLM_GATEWAY_URL",
  "CLOUD_CODE_URL",
] as const;

const CLIENT_API_KEY_ENV_KEYS = [
  "AGY_LLM_GATEWAY_API_KEY",
  "ANTHROPIC_AUTH_TOKEN",
  "ANTHROPIC_API_KEY",
  "OPENAI_API_KEY",
] as const;

const decodeUnknownJson = Schema.decodeUnknownOption(Schema.fromJsonString(Schema.Unknown));

interface HubCatalogState {
  readonly sourceId: UsageLimitSourceId;
  readonly hubUrl: string;
  readonly hubOrigin: string;
  readonly fallbackClientApiKey?: string | undefined;
  readonly lastRevision: bigint | undefined;
  readonly models: ReadonlyArray<CliproxyLocalModelEntry>;
  readonly digest: string;
}

interface ActiveHubWatcher {
  readonly signature: string;
  readonly scope: Scope.Closeable;
}

interface ResolvedHubTarget {
  readonly sourceId: UsageLimitSourceId;
  readonly hubUrl: string;
  readonly hubOrigin: string;
  readonly managementKey: string;
  readonly clientApiKey: string | undefined;
  readonly signature: string;
}

type SnapshotFetchResult =
  | {
      readonly kind: "ok";
      readonly endpoint: "management" | "client";
      readonly apiKey: string;
      readonly snapshot: CliproxyLocalModelsSnapshot;
    }
  | { readonly kind: "unsupported" }
  | { readonly kind: "error" };

function computeModelsDigest(models: ReadonlyArray<CliproxyLocalModelEntry>): string {
  return JSON.stringify(models);
}

function defaultLaunchForHarness<H extends CliproxyLocalModelHarness>(
  harness: H,
  model: CliproxyLocalModelEntry,
): CliproxyLocalModelLaunchForHarness<H> | undefined {
  if (harness === "antigravity") {
    return model.launch.antigravity as CliproxyLocalModelLaunchForHarness<H> | undefined;
  }
  if (harness === "claude-code") {
    const existing = model.launch["claude-code"];
    if (existing !== undefined) {
      return existing as CliproxyLocalModelLaunchForHarness<H>;
    }
    if (!model.harnesses.includes("claude-code")) return undefined;
    return {
      baseUrlPath: "",
      modelId: model.id,
      proxyProvider: "local",
    } as CliproxyLocalModelLaunchForHarness<H>;
  }
  const existing = model.launch.codex;
  if (existing !== undefined) {
    return existing as CliproxyLocalModelLaunchForHarness<H>;
  }
  if (!model.harnesses.includes("codex")) return undefined;
  return {
    baseUrlPath: "/v1",
    modelId: model.id,
    proxyProvider: "local",
  } as CliproxyLocalModelLaunchForHarness<H>;
}

function modelMatchesHarness(
  model: CliproxyLocalModelEntry,
  harness: CliproxyLocalModelHarness,
): boolean {
  if (model.harnesses.includes(harness)) return true;
  if (harness === "antigravity") return model.launch.antigravity !== undefined;
  if (harness === "claude-code") return model.launch["claude-code"] !== undefined;
  return model.launch.codex !== undefined;
}

function modelMatchesId(
  model: CliproxyLocalModelEntry,
  harness: CliproxyLocalModelHarness,
  targetLower: string,
): boolean {
  if (model.id.toLowerCase() === targetLower) return true;
  const launchModelId =
    harness === "antigravity"
      ? model.launch.antigravity?.modelId
      : harness === "claude-code"
        ? model.launch["claude-code"]?.modelId
        : model.launch.codex?.modelId;
  return launchModelId?.toLowerCase() === targetLower;
}

type StreamChunkResult = Awaited<ReturnType<ReadableStreamDefaultReader<Uint8Array>["read"]>>;

const readNextStreamChunk = (reader: ReadableStreamDefaultReader<Uint8Array>) =>
  Effect.tryPromise({
    try: (signal) =>
      new Promise<StreamChunkResult>((resolve, reject) => {
        if (signal.aborted) {
          void reader.cancel().catch(() => {});
          reject(signal.reason ?? new Error("Aborted"));
          return;
        }
        const onAbort = () => {
          void reader.cancel().catch(() => {});
          reject(signal.reason ?? new Error("Aborted"));
        };
        signal.addEventListener("abort", onAbort, { once: true });
        reader.read().then(
          (result) => {
            signal.removeEventListener("abort", onAbort);
            resolve(result);
          },
          (error) => {
            signal.removeEventListener("abort", onAbort);
            reject(error);
          },
        );
      }),
    catch: () => "disconnected" as const,
  });

const make = Effect.gen(function* () {
  const fetchImpl = yield* LocalModelsFetch;
  const settingsService = yield* Settings.ServerSettingsService;
  const secrets = yield* SecretResolver.SecretResolver;
  const serviceScope = yield* Effect.scope;

  const hubsRef = yield* Ref.make<ReadonlyMap<UsageLimitSourceId, HubCatalogState>>(new Map());
  const changesPubSub = yield* Effect.acquireRelease(PubSub.unbounded<void>(), PubSub.shutdown);
  const activeWatchers = new Map<UsageLimitSourceId, ActiveHubWatcher>();

  const resolveEnvValue = Effect.fnUntraced(function* (
    value: string | Parameters<SecretResolver.SecretResolver["Service"]["read"]>[0][number],
  ) {
    if (!isSecretReference(value)) {
      const trimmed = value.trim();
      return trimmed.length > 0 ? trimmed : undefined;
    }
    const [resolved] = yield* secrets
      .read([value])
      .pipe(Effect.orElseSucceed((): ReadonlyArray<string | undefined> => []));
    const trimmed = resolved?.trim();
    return trimmed && trimmed.length > 0 ? trimmed : undefined;
  });

  const resolveMatchingOriginClientApiKey = Effect.fn(
    "CliproxyLocalModels.resolveMatchingOriginClientApiKey",
  )(function* (hubUrl: string, settings: ServerSettings): Effect.fn.Return<string | undefined> {
    const entries = Object.entries(settings.providerInstances).toSorted(([left], [right]) =>
      left.localeCompare(right),
    );
    for (const [, instance] of entries) {
      const environment = instance.environment;
      if (!environment || environment.length === 0) continue;
      let matchesHub = false;
      for (const variable of environment) {
        if (
          CLIENT_BASE_URL_ENV_KEYS.includes(
            variable.name.toUpperCase() as (typeof CLIENT_BASE_URL_ENV_KEYS)[number],
          )
        ) {
          const urlValue = yield* resolveEnvValue(variable.value);
          if (urlValue !== undefined && cliproxyEndpointMatchesSource(urlValue, hubUrl)) {
            matchesHub = true;
            break;
          }
        }
      }
      if (!matchesHub) continue;
      for (const keyName of CLIENT_API_KEY_ENV_KEYS) {
        const variable = environment.find((entry) => entry.name.toUpperCase() === keyName);
        if (variable === undefined) continue;
        const resolved = yield* resolveEnvValue(variable.value);
        if (resolved !== undefined) return resolved;
      }
    }
    return undefined;
  });

  const resolveManagementKey = Effect.fn("CliproxyLocalModels.resolveManagementKey")(function* (
    config: UsageLimitSourceConfig,
  ) {
    if (typeof config.managementKey === "string") {
      return config.managementKey.trim();
    }
    return yield* resolveSettingsSecrets(secrets, UsageLimitSourceConfig, config).pipe(
      Effect.map((resolved) => settingsSecretLiteral(resolved.managementKey).trim()),
      Effect.orElseSucceed(() => ""),
    );
  });

  const updateHubModels = Effect.fnUntraced(function* (
    target: ResolvedHubTarget,
    snapshot: CliproxyLocalModelsSnapshot,
    options: { readonly allowRevisionReset: boolean },
  ) {
    const nextDigest = computeModelsDigest(snapshot.models);
    const changed = yield* Ref.modify(hubsRef, (current) => {
      const existing = current.get(target.sourceId);
      if (
        !options.allowRevisionReset &&
        existing?.lastRevision !== undefined &&
        snapshot.revision <= existing.lastRevision
      ) {
        return [false, current] as const;
      }
      const nextEntry: HubCatalogState = {
        sourceId: target.sourceId,
        hubUrl: target.hubUrl,
        hubOrigin: target.hubOrigin,
        ...(target.clientApiKey === undefined ? {} : { fallbackClientApiKey: target.clientApiKey }),
        lastRevision: snapshot.revision,
        models: snapshot.models,
        digest: nextDigest,
      };
      const next = new Map(current);
      next.set(target.sourceId, nextEntry);
      const modelsChanged =
        existing === undefined
          ? snapshot.models.length > 0
          : existing.digest !== nextDigest ||
            existing.hubOrigin !== target.hubOrigin ||
            existing.fallbackClientApiKey !== target.clientApiKey;
      return [modelsChanged, next] as const;
    });
    if (changed) {
      yield* PubSub.publish(changesPubSub, undefined);
    }
  });

  const clearHubModels = Effect.fnUntraced(function* (sourceId: UsageLimitSourceId) {
    const changed = yield* Ref.modify(hubsRef, (current) => {
      const existing = current.get(sourceId);
      if (existing === undefined) return [false, current] as const;
      const next = new Map(current);
      next.delete(sourceId);
      return [existing.models.length > 0, next] as const;
    });
    if (changed) {
      yield* PubSub.publish(changesPubSub, undefined);
    }
  });

  const fetchSnapshotFromEndpoint = Effect.fn("CliproxyLocalModels.fetchSnapshotFromEndpoint")(
    function* (
      hubUrl: string,
      endpoint: "management" | "client",
      apiKey: string,
    ): Effect.fn.Return<
      | { readonly kind: "ok"; readonly snapshot: CliproxyLocalModelsSnapshot }
      | { readonly kind: "status"; readonly status: number }
      | { readonly kind: "error" }
    > {
      const url = cliproxyLocalModelsEndpointUrl(hubUrl, { endpoint });
      if (url === undefined) return { kind: "error" };
      const fetched = yield* Effect.tryPromise({
        try: async (signal) => {
          const response = await fetchImpl(url, {
            method: "GET",
            headers: {
              Authorization: `Bearer ${apiKey}`,
              Accept: "application/json",
            },
            signal,
            redirect: "error",
          });
          if (!response.ok) {
            await response.body?.cancel().catch(() => {});
            return { kind: "status" as const, status: response.status };
          }
          const body: unknown = await response.json().catch(() => undefined);
          const snapshot = parseCliproxyLocalModelsPayload(body);
          return snapshot === null ? { kind: "error" as const } : { kind: "ok" as const, snapshot };
        },
        catch: () => ({ kind: "error" as const }),
      }).pipe(
        Effect.timeoutOption(SNAPSHOT_FETCH_TIMEOUT),
        Effect.map(Option.getOrElse(() => ({ kind: "error" as const }))),
        Effect.orElseSucceed(() => ({ kind: "error" as const })),
      );
      return fetched;
    },
  );

  const fetchInitialSnapshot = Effect.fn("CliproxyLocalModels.fetchInitialSnapshot")(function* (
    target: ResolvedHubTarget,
  ): Effect.fn.Return<SnapshotFetchResult> {
    let sawManagement404 = false;
    if (target.managementKey.length > 0) {
      const mgmt = yield* fetchSnapshotFromEndpoint(
        target.hubUrl,
        "management",
        target.managementKey,
      );
      if (mgmt.kind === "ok") {
        return {
          kind: "ok",
          endpoint: "management",
          apiKey: target.managementKey,
          snapshot: mgmt.snapshot,
        };
      }
      if (mgmt.kind === "status" && mgmt.status === 404) {
        sawManagement404 = true;
      } else if (mgmt.kind !== "status" || (mgmt.status !== 401 && mgmt.status !== 403)) {
        return { kind: "error" };
      }
    }

    if (target.clientApiKey !== undefined && target.clientApiKey.length > 0) {
      const client = yield* fetchSnapshotFromEndpoint(target.hubUrl, "client", target.clientApiKey);
      if (client.kind === "ok") {
        return {
          kind: "ok",
          endpoint: "client",
          apiKey: target.clientApiKey,
          snapshot: client.snapshot,
        };
      }
      if (client.kind === "status" && client.status === 404) {
        return { kind: "unsupported" };
      }
      return { kind: "error" };
    }

    return sawManagement404 ? { kind: "unsupported" } : { kind: "error" };
  });

  const watchHubStream = Effect.fn("CliproxyLocalModels.watchHubStream")(function* (
    target: ResolvedHubTarget,
    endpoint: "management" | "client",
    apiKey: string,
    onActivity: () => void,
  ): Effect.fn.Return<"unsupported" | "non-sse" | "disconnected"> {
    const url = cliproxyLocalModelsEndpointUrl(target.hubUrl, { endpoint, watch: true });
    if (url === undefined) return "disconnected";

    const response = yield* Effect.tryPromise({
      try: (signal) =>
        fetchImpl(url, {
          method: "GET",
          headers: {
            Authorization: `Bearer ${apiKey}`,
            Accept: "text/event-stream",
          },
          signal,
          redirect: "error",
        }),
      catch: () => undefined,
    }).pipe(Effect.orElseSucceed(() => undefined));

    if (response === undefined) return "disconnected";
    if (response.status === 404) {
      yield* Effect.promise(() => response.body?.cancel().catch(() => {}) ?? Promise.resolve());
      return "unsupported";
    }
    const contentType = response.headers.get("content-type")?.toLowerCase() ?? "";
    if (!response.ok || !response.body || !contentType.startsWith("text/event-stream")) {
      yield* Effect.promise(() => response.body?.cancel().catch(() => {}) ?? Promise.resolve());
      return response.ok ? "non-sse" : "disconnected";
    }

    return yield* Effect.acquireUseRelease(
      Effect.sync(() => response.body!.getReader()),
      (reader) =>
        Effect.gen(function* () {
          const decoder = new TextDecoder();
          let buffer = "";
          let frameEvent = "";
          let frameId: string | undefined;
          let frameData = "";

          const dispatchFrame = Effect.fnUntraced(function* () {
            const eventName = frameEvent;
            const idHeader = frameId;
            const dataPayload = frameData.trimEnd();
            frameEvent = "";
            frameId = undefined;
            frameData = "";
            if (!dataPayload) return;
            if (eventName !== "" && eventName !== "snapshot" && eventName !== "update") {
              return;
            }
            const parsedJson = Option.getOrUndefined(decodeUnknownJson(dataPayload));
            if (parsedJson === undefined) return;
            const snapshot = parseCliproxyLocalModelsPayload(
              parsedJson,
              parseCliproxyLocalModelsRevision(idHeader),
            );
            if (snapshot === null) return;
            onActivity();
            yield* updateHubModels(target, snapshot, { allowRevisionReset: false });
          });

          while (true) {
            const chunkResult = yield* readNextStreamChunk(reader).pipe(Effect.result);
            if (chunkResult._tag === "Failure") return "disconnected" as const;
            const chunk = chunkResult.success;
            if (chunk.done) return "disconnected" as const;
            buffer += decoder.decode(chunk.value, { stream: true });
            if (buffer.length + frameData.length > MAX_SSE_FRAME_BYTES) {
              return "disconnected" as const;
            }
            let newlineIndex: number;
            while ((newlineIndex = buffer.indexOf("\n")) !== -1) {
              const line = buffer.slice(0, newlineIndex).replace(/\r$/, "");
              buffer = buffer.slice(newlineIndex + 1);
              if (line === "") {
                yield* dispatchFrame();
              } else if (line.startsWith(":")) {
                // Keep-alive comments reset connection liveness without touching state.
                onActivity();
              } else if (line.startsWith("event:")) {
                frameEvent = line.slice(6).trim();
              } else if (line.startsWith("id:")) {
                frameId = line.slice(3).trim();
              } else if (line.startsWith("data:")) {
                const value = line.slice(5);
                frameData += `${value.startsWith(" ") ? value.slice(1) : value}\n`;
              }
            }
          }
        }),
      (reader) =>
        Effect.promise(async () => {
          await reader.cancel().catch(() => {});
          try {
            reader.releaseLock();
          } catch {}
        }),
    );
  });

  const runHubWatcher = Effect.fn("CliproxyLocalModels.runHubWatcher")(function* (
    target: ResolvedHubTarget,
  ) {
    let backoffMs = INITIAL_RECONNECT_BACKOFF_MS;
    while (true) {
      const initial = yield* fetchInitialSnapshot(target);
      if (initial.kind === "unsupported") {
        yield* clearHubModels(target.sourceId);
        yield* Effect.logDebug(
          "CLIProxyAPI local models endpoint returned 404; pausing discovery",
          {
            sourceId: target.sourceId,
            hubOrigin: target.hubOrigin,
          },
        );
        yield* Effect.sleep(UNSUPPORTED_RETRY_BACKOFF);
        continue;
      }
      if (initial.kind === "error") {
        const delayMs = backoffMs;
        backoffMs = Math.min(MAX_RECONNECT_BACKOFF_MS, backoffMs * 2);
        yield* Effect.sleep(Duration.millis(delayMs));
        continue;
      }

      backoffMs = INITIAL_RECONNECT_BACKOFF_MS;
      yield* updateHubModels(target, initial.snapshot, { allowRevisionReset: true });

      const streamOutcome = yield* watchHubStream(target, initial.endpoint, initial.apiKey, () => {
        backoffMs = INITIAL_RECONNECT_BACKOFF_MS;
      });
      if (streamOutcome === "unsupported") {
        yield* Effect.sleep(UNSUPPORTED_RETRY_BACKOFF);
      } else if (streamOutcome === "non-sse") {
        yield* Effect.sleep(NON_SSE_POLL_BACKOFF);
      } else {
        const delayMs = backoffMs;
        backoffMs = Math.min(MAX_RECONNECT_BACKOFF_MS, backoffMs * 2);
        yield* Effect.sleep(Duration.millis(delayMs));
      }
    }
  });

  const reconcileSettings = Effect.fn("CliproxyLocalModels.reconcileSettings")(function* (
    settings: ServerSettings | undefined,
  ) {
    const desired = new Map<UsageLimitSourceId, ResolvedHubTarget>();
    const entries = Object.entries(settings?.usageLimitSources ?? {})
      .filter(([, config]) => config.enabled && config.kind === "cliproxy")
      .toSorted(([left], [right]) => left.localeCompare(right));

    for (const [rawId, config] of entries) {
      const sourceId = rawId as UsageLimitSourceId;
      const hubOrigin = cliproxyHubOrigin(config.url);
      if (hubOrigin === undefined) continue;
      const managementKey = yield* resolveManagementKey(config);
      const clientApiKey =
        settings === undefined
          ? undefined
          : yield* resolveMatchingOriginClientApiKey(config.url, settings);
      if (managementKey.length === 0 && (clientApiKey === undefined || clientApiKey.length === 0)) {
        continue;
      }
      const signature = `${config.url}\0${managementKey}\0${clientApiKey ?? ""}`;
      desired.set(sourceId, {
        sourceId,
        hubUrl: config.url,
        hubOrigin,
        managementKey,
        clientApiKey,
        signature,
      });
    }

    for (const [sourceId, existing] of activeWatchers.entries()) {
      const next = desired.get(sourceId);
      if (next === undefined || next.signature !== existing.signature) {
        activeWatchers.delete(sourceId);
        yield* Scope.close(existing.scope, Exit.void).pipe(Effect.ignore);
        if (next === undefined) {
          yield* clearHubModels(sourceId);
        }
      }
    }

    for (const [sourceId, target] of desired) {
      if (activeWatchers.has(sourceId)) continue;
      const hubScope = yield* Scope.fork(serviceScope);
      activeWatchers.set(sourceId, { signature: target.signature, scope: hubScope });
      yield* runHubWatcher(target).pipe(
        Effect.ignoreCause({ log: true }),
        Effect.forkIn(hubScope, { startImmediately: true }),
      );
    }
  });

  // Subscribe before reading initial settings so updates saved during startup are never missed.
  const settingsChanges = yield* settingsService.subscribeChanges;
  const initialSettings = yield* settingsService.getSettings.pipe(
    Effect.orElseSucceed((): ServerSettings | undefined => undefined),
  );
  yield* reconcileSettings(initialSettings);
  yield* settingsChanges.pipe(
    Stream.runForEach((nextSettings) => reconcileSettings(nextSettings)),
    Effect.ignoreCause({ log: true }),
    Effect.forkIn(serviceScope),
  );

  const matchingHubStates = (
    hubs: ReadonlyMap<UsageLimitSourceId, HubCatalogState>,
    endpointUrl?: string,
  ): ReadonlyArray<HubCatalogState> => {
    const ordered = [...hubs.values()].toSorted((left, right) =>
      left.sourceId.localeCompare(right.sourceId),
    );
    const trimmed = endpointUrl?.trim();
    if (!trimmed) return ordered;
    return ordered.filter((hub) => cliproxyEndpointMatchesSource(trimmed, hub.hubUrl));
  };

  const getModelsForHarness = Effect.fn("CliproxyLocalModels.getModelsForHarness")(function* (
    harness: CliproxyLocalModelHarness,
    endpointUrl?: string,
  ): Effect.fn.Return<ReadonlyArray<CliproxyLocalModelEntry>> {
    const hubs = matchingHubStates(yield* Ref.get(hubsRef), endpointUrl);
    const seen = new Set<string>();
    const models: Array<CliproxyLocalModelEntry> = [];
    for (const hub of hubs) {
      for (const model of hub.models) {
        if (!modelMatchesHarness(model, harness)) continue;
        const key = model.id.toLowerCase();
        if (seen.has(key)) continue;
        seen.add(key);
        models.push(model);
      }
    }
    return models;
  });

  const resolveLaunchSpec = Effect.fn("CliproxyLocalModels.resolveLaunchSpec")(function* <
    H extends CliproxyLocalModelHarness,
  >(
    harness: H,
    modelId: string,
    endpointUrl?: string,
  ): Effect.fn.Return<ResolvedLocalModelLaunch<H> | undefined> {
    const trimmed = modelId.trim();
    if (!trimmed) return undefined;
    const targetLower = trimmed.toLowerCase();
    const hubs = matchingHubStates(yield* Ref.get(hubsRef), endpointUrl);
    for (const hub of hubs) {
      for (const model of hub.models) {
        if (!modelMatchesHarness(model, harness)) continue;
        if (!modelMatchesId(model, harness, targetLower)) continue;
        const launch = defaultLaunchForHarness(harness, model);
        if (launch === undefined) continue;
        return {
          sourceId: hub.sourceId,
          hubUrl: hub.hubUrl,
          hubOrigin: hub.hubOrigin,
          model,
          launch,
          ...(hub.fallbackClientApiKey === undefined
            ? {}
            : { fallbackClientApiKey: hub.fallbackClientApiKey }),
        };
      }
    }
    return undefined;
  });

  return CliproxyLocalModels.of({
    getModelsForHarness,
    resolveLaunchSpec,
    get streamChanges() {
      return Stream.fromPubSub(changesPubSub);
    },
  });
});

export const layer = Layer.effect(CliproxyLocalModels, make).pipe(
  Layer.provide(SecretResolverLayer.layer),
);
