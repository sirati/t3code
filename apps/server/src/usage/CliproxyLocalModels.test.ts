import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { RunAttemptId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { type ServerProvider, ServerProviderModel } from "@t3tools/contracts/server";
import { UsageLimitSourceId } from "@t3tools/contracts/usageLimitSourceId";
import type { ProviderInstance } from "@t3tools/provider-core/server/driver";
import { makeManualOnlyProviderMaintenanceCapabilities } from "@t3tools/provider-core/server/maintenanceResolver";
import * as ProviderLatestVersions from "@t3tools/provider-core/server/ProviderLatestVersions";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as PubSub from "effect/PubSub";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import * as ServerConfig from "../config.ts";
import * as DelegateLaunches from "../orchestration-v2/DelegateLaunches.ts";
import * as ModelManifest from "../provider/ModelManifest.ts";
import * as ProviderInstanceRegistry from "../provider/ProviderInstanceRegistry.ts";
import * as ProviderInstanceRegistryMutator from "../provider/ProviderInstanceRegistryMutator.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ServerSettings from "../serverSettings.ts";
import { localModelToServerProviderModel } from "./cliproxyApi.ts";
import * as CliproxyLocalModels from "./CliproxyLocalModels.ts";

const HUB_URL = "http://127.0.0.1:8317";
const SOURCE_ID = UsageLimitSourceId.make("cliproxy-local-hub");
const GATEWAY_SECRET = "agy-local-gateway-secret-do-not-leak-987654";

const encodeModel = Schema.encodeSync(ServerProviderModel);
const decodeModel = Schema.decodeUnknownSync(ServerProviderModel);

function makeSampleLocalModelPayload(overrides?: {
  readonly revision?: number;
  readonly servingState?: "serving" | "queued" | "inactive";
  readonly phase?: string;
  readonly queuePosition?: number | null;
  readonly inFlightRequests?: number;
  readonly heldRequests?: number;
  readonly estimatedStartAt?: string | null;
  readonly omitApiKey?: boolean;
}) {
  return {
    revision: overrides?.revision ?? 10,
    observed_at: "2026-12-28T10:00:00Z",
    providers: [{ name: "ninfer", status: "ready" }],
    models: [
      {
        id: "qwen3.8-27b-quasar",
        display_name: "Qwen 3.8 27B Quasar",
        provider: "ninfer",
        is_local: true,
        harnesses: ["antigravity", "claude-code", "codex"],
        context_length: 262144,
        max_output_tokens: 32768,
        capabilities: {
          thinking: true,
          tool_search: false,
          vision: false,
          reasoning_efforts: ["low", "medium", "high"],
        },
        serving_state: overrides?.servingState ?? "inactive",
        serving_detail: {
          phase: overrides?.phase ?? "OFF",
          reason: "No active requests; model will queue on demand",
          queue_position: overrides?.queuePosition ?? null,
          in_flight_requests: overrides?.inFlightRequests ?? 0,
          held_requests: overrides?.heldRequests ?? 0,
          estimated_start_at: overrides?.estimatedStartAt ?? null,
        },
        launch: {
          antigravity: {
            mode: "gateway",
            gateway_url_path: "/local/agy",
            wire_protocol: "gemini",
            model_id: "qwen3.8-27b-quasar",
            ...(overrides?.omitApiKey === true ? {} : { api_key: GATEWAY_SECRET }),
            disable_idle_timeout: true,
            queue_wait_timeout_ms: 86_400_000,
          },
          "claude-code": {
            base_url_path: "",
            model_id: "qwen3.8-27b-quasar",
            proxy_provider: "local",
            disable_tool_search: true,
            max_context_tokens: 262144,
            disable_idle_timeout: true,
            queue_wait_timeout_ms: 86_400_000,
          },
          codex: {
            base_url_path: "/v1",
            model_id: "qwen3.8-27b-quasar",
            proxy_provider: "local",
            disable_idle_timeout: true,
            queue_wait_timeout_ms: 86_400_000,
          },
        },
      },
    ],
  };
}

function makeControlledSseStream() {
  const encoder = new TextEncoder();
  let controller: ReadableStreamDefaultController<Uint8Array> | undefined;
  const stream = new ReadableStream<Uint8Array>({
    start(ctrl) {
      controller = ctrl;
    },
  });
  return {
    stream,
    push: (chunk: string) => {
      controller?.enqueue(encoder.encode(chunk));
    },
    close: () => {
      try {
        controller?.close();
      } catch {}
    },
  };
}

const layerNodeBase = Layer.mergeAll(NodeServices.layer, NodeCrypto.layer);

function makeSettingsLayer(overrides?: Parameters<typeof ServerSettings.layerTest>[0]) {
  return ServerSettings.layerTest({
    usageLimitSources: {
      [SOURCE_ID]: {
        kind: "cliproxy",
        url: HUB_URL,
        managementKey: "mgmt-secret-key",
        enabled: true,
      },
    },
    ...overrides,
  });
}

function makeLocalLayer(overrides?: Parameters<typeof ServerSettings.layerTest>[0]) {
  return CliproxyLocalModels.layer.pipe(
    Layer.provideMerge(makeSettingsLayer(overrides)),
    Layer.provide(layerNodeBase),
  );
}

it.effect(
  "fetches initial snapshot, streams SSE snapshot/update/keep-alive, deduplicates stale revisions, and never leaks api_key into ServerProviderModel",
  () =>
    Effect.gen(function* () {
      const sse = makeControlledSseStream();
      const sseOpened = yield* Deferred.make<void>();
      const requests: Array<{ readonly url: string; readonly auth: string | null }> = [];

      const fakeFetch: typeof fetch = async (input, init) => {
        const url = String(input);
        const headers = new Headers(init?.headers);
        requests.push({ url, auth: headers.get("Authorization") });
        if (url === `${HUB_URL}/v8/management/local/models`) {
          return Response.json(
            makeSampleLocalModelPayload({ revision: 10, servingState: "inactive" }),
          );
        }
        if (url === `${HUB_URL}/v8/management/local/models?watch=true`) {
          Deferred.doneUnsafe(sseOpened, Exit.void);
          return new Response(sse.stream, {
            status: 200,
            headers: { "Content-Type": "text/event-stream" },
          });
        }
        return new Response("not found", { status: 404 });
      };

      const localLayer = makeLocalLayer();

      yield* Effect.scoped(
        Effect.gen(function* () {
          const service = yield* CliproxyLocalModels.CliproxyLocalModels;
          const changeQueue = yield* Queue.unbounded<void>();
          yield* service.streamChanges.pipe(
            Stream.runForEach(() => Queue.offer(changeQueue, undefined).pipe(Effect.asVoid)),
            Effect.forkScoped({ startImmediately: true }),
          );

          // Wait until initial snapshot has populated and SSE stream has opened.
          yield* Deferred.await(sseOpened);

          const agyModels = yield* service.getModelsForHarness("antigravity");
          expect(agyModels).toHaveLength(1);
          expect(agyModels[0]?.id).toBe("qwen3.8-27b-quasar");
          expect(agyModels[0]?.servingState).toBe("inactive");

          // Origin filtering for claude-code and codex matches the hub origin and rejects unrelated hosts.
          expect(
            yield* service.getModelsForHarness("claude-code", "http://127.0.0.1:8317/v1"),
          ).toHaveLength(1);
          expect(
            yield* service.getModelsForHarness("codex", "http://127.0.0.1:8317/v1"),
          ).toHaveLength(1);
          expect(
            yield* service.getModelsForHarness("claude-code", "https://other.example.test"),
          ).toHaveLength(0);

          // resolveLaunchSpec keeps server-only apiKey available to server adapters.
          const resolved = yield* service.resolveLaunchSpec("antigravity", "qwen3.8-27b-quasar");
          expect(resolved?.hubOrigin).toBe(HUB_URL);
          expect(resolved?.launch.apiKey).toBe(GATEWAY_SECRET);
          expect(resolved?.launch.gatewayUrlPath).toBe("/local/agy");
          expect(resolved?.launch.disableIdleTimeout).toBe(true);
          expect(resolved?.launch.queueWaitTimeoutMs).toBe(86_400_000);

          // Client-facing ServerProviderModel strictly strips api_key and launch metadata.
          const clientModel = localModelToServerProviderModel("antigravity", agyModels[0]!);
          const encoded = encodeModel(clientModel);
          const serialized = JSON.stringify(encoded);
          expect(serialized).not.toContain(GATEWAY_SECRET);
          expect(serialized).not.toContain("api_key");
          expect(serialized).not.toContain("apiKey");
          expect(serialized).not.toContain("gateway_url_path");
          const roundTripped = decodeModel(JSON.parse(serialized));
          expect(roundTripped.localModel).toMatchObject({
            provider: "ninfer",
            servingState: "inactive",
            contextLength: 262144,
            maxOutputTokens: 32768,
          });
          expect(roundTripped.subProvider).toBe("ninfer");
          expect(roundTripped.isCustom).toBe(false);

          // Backward compatibility: legacy model JSON without localModel decodes cleanly.
          const legacyDecoded = decodeModel({
            slug: "claude-sonnet-4-6",
            name: "Claude Sonnet 4.6",
            isCustom: false,
            capabilities: null,
          });
          expect(legacyDecoded.localModel).toBeUndefined();

          // Clear any initial change before exercising SSE frames.
          yield* Queue.clear(changeQueue);

          // Stale revision (id: 10 <= lastRevision 10) and keep-alive comments are ignored.
          sse.push(": keep-alive\n\n");
          sse.push(
            `id: 10\nevent: snapshot\ndata: ${JSON.stringify(makeSampleLocalModelPayload({ revision: 10, servingState: "serving", phase: "STALE" }))}\n\n`,
          );
          sse.push(
            `id: 9\nevent: update\ndata: ${JSON.stringify(makeSampleLocalModelPayload({ revision: 9, servingState: "queued", phase: "OLD" }))}\n\n`,
          );

          // Monotonic revision 11 updates serving_state and emits on streamChanges.
          sse.push(
            `id: 11\nevent: update\ndata: ${JSON.stringify(
              makeSampleLocalModelPayload({
                revision: 11,
                servingState: "queued",
                phase: "STARTING",
                queuePosition: 1,
                heldRequests: 2,
                estimatedStartAt: "2026-12-28T10:01:30Z",
              }),
            )}\n\n`,
          );
          yield* Queue.take(changeQueue);
          const queuedModels = yield* service.getModelsForHarness("antigravity");
          expect(queuedModels[0]?.servingState).toBe("queued");
          expect(queuedModels[0]?.servingDetail?.phase).toBe("STARTING");
          expect(queuedModels[0]?.servingDetail?.queuePosition).toBe(1);
          expect(queuedModels[0]?.servingDetail?.heldRequests).toBe(2);

          // Revision 12 transitions to serving.
          sse.push(
            `id: 12\nevent: update\ndata: ${JSON.stringify(
              makeSampleLocalModelPayload({
                revision: 12,
                servingState: "serving",
                phase: "READY",
                inFlightRequests: 1,
                heldRequests: 0,
              }),
            )}\n\n`,
          );
          yield* Queue.take(changeQueue);
          const servingModels = yield* service.getModelsForHarness("antigravity");
          expect(servingModels[0]?.servingState).toBe("serving");
          expect(servingModels[0]?.servingDetail?.phase).toBe("READY");
          expect(servingModels[0]?.servingDetail?.inFlightRequests).toBe(1);

          // Disabling the source in ServerSettings clears discovered models immediately.
          const settings = yield* ServerSettings.ServerSettingsService;
          yield* settings.updateSettings({
            usageLimitSources: {
              [SOURCE_ID]: {
                kind: "cliproxy",
                url: HUB_URL,
                managementKey: "mgmt-secret-key",
                enabled: false,
              },
            },
          });
          yield* Queue.take(changeQueue);
          expect(yield* service.getModelsForHarness("antigravity")).toHaveLength(0);

          sse.close();
          expect(requests[0]).toEqual({
            url: `${HUB_URL}/v8/management/local/models`,
            auth: "Bearer mgmt-secret-key",
          });
        }).pipe(
          Effect.provide(localLayer),
          Effect.provideService(CliproxyLocalModels.LocalModelsFetch, fakeFetch),
        ),
      );
    }),
);

it.effect("degrades gracefully on 404 without tight-looping", () =>
  Effect.gen(function* () {
    let fetchCount = 0;
    const firstFetchDone = yield* Deferred.make<void>();
    const secondFetchDone = yield* Deferred.make<void>();

    const fakeFetch: typeof fetch = async () => {
      fetchCount += 1;
      const attempt = fetchCount;
      const body = new ReadableStream<Uint8Array>({
        cancel() {
          if (attempt === 1) Deferred.doneUnsafe(firstFetchDone, Exit.void);
          if (attempt === 2) Deferred.doneUnsafe(secondFetchDone, Exit.void);
        },
      });
      return new Response(body, { status: 404 });
    };

    const localLayer = makeLocalLayer();

    yield* Effect.scoped(
      Effect.gen(function* () {
        const service = yield* CliproxyLocalModels.CliproxyLocalModels;
        yield* Deferred.await(firstFetchDone);
        for (let i = 0; i < 10; i += 1) {
          yield* Effect.yieldNow;
        }
        expect(yield* service.getModelsForHarness("antigravity")).toEqual([]);
        expect(fetchCount).toBe(1);

        // Advancing 1 minute must not retry (5-minute unsupported pause prevents tight-looping).
        yield* TestClock.adjust("1 minute");
        for (let i = 0; i < 5; i += 1) {
          yield* Effect.yieldNow;
        }
        expect(fetchCount).toBe(1);

        // Advancing past 5 minutes retries cleanly once.
        yield* TestClock.adjust("4 minutes");
        yield* Deferred.await(secondFetchDone);
        expect(fetchCount).toBe(2);
      }).pipe(
        Effect.provide(localLayer),
        Effect.provideService(CliproxyLocalModels.LocalModelsFetch, fakeFetch),
      ),
    );
  }),
);

it.effect("falls back to /v1/local/models with matching-origin client API key", () =>
  Effect.gen(function* () {
    const sse = makeControlledSseStream();
    const sseOpened = yield* Deferred.make<void>();
    const seen: Array<{ readonly url: string; readonly auth: string | null }> = [];

    const fakeFetch: typeof fetch = async (input, init) => {
      const url = String(input);
      const auth = new Headers(init?.headers).get("Authorization");
      seen.push({ url, auth });
      if (url === `${HUB_URL}/v8/management/local/models`) {
        return new Response("forbidden", { status: 403 });
      }
      if (url === `${HUB_URL}/v1/local/models`) {
        return Response.json(
          makeSampleLocalModelPayload({ revision: 5, servingState: "serving", omitApiKey: true }),
        );
      }
      if (url === `${HUB_URL}/v1/local/models?watch=true`) {
        Deferred.doneUnsafe(sseOpened, Exit.void);
        return new Response(sse.stream, {
          status: 200,
          headers: { "Content-Type": "text/event-stream" },
        });
      }
      return new Response("not found", { status: 404 });
    };

    const localLayer = makeLocalLayer({
      providerInstances: {
        [ProviderInstanceId.make("claude-proxied")]: {
          driver: ProviderDriverKind.make("claudeAgent"),
          displayName: "Claude Proxied",
          enabled: true,
          environment: [
            { name: "ANTHROPIC_BASE_URL", value: HUB_URL, sensitive: false },
            { name: "ANTHROPIC_AUTH_TOKEN", value: "client-hub-token-42", sensitive: true },
          ],
          config: {},
        },
      },
    });

    yield* Effect.scoped(
      Effect.gen(function* () {
        const service = yield* CliproxyLocalModels.CliproxyLocalModels;
        yield* Deferred.await(sseOpened);

        const resolved = yield* service.resolveLaunchSpec("antigravity", "qwen3.8-27b-quasar");
        expect(resolved).toBeDefined();
        expect(resolved?.launch.apiKey).toBeUndefined();
        expect(resolved?.fallbackClientApiKey).toBe("client-hub-token-42");
        expect(seen).toEqual([
          { url: `${HUB_URL}/v8/management/local/models`, auth: "Bearer mgmt-secret-key" },
          { url: `${HUB_URL}/v1/local/models`, auth: "Bearer client-hub-token-42" },
          { url: `${HUB_URL}/v1/local/models?watch=true`, auth: "Bearer client-hub-token-42" },
        ]);
        sse.close();
      }).pipe(
        Effect.provide(localLayer),
        Effect.provideService(CliproxyLocalModels.LocalModelsFetch, fakeFetch),
      ),
    );
  }),
);

it.effect("publishes live serving_state updates through ProviderRegistry without polling", () =>
  Effect.gen(function* () {
    const sse = makeControlledSseStream();
    const sseOpened = yield* Deferred.make<void>();

    const fakeFetch: typeof fetch = async (input) => {
      const url = String(input);
      if (url === `${HUB_URL}/v8/management/local/models`) {
        return Response.json(
          makeSampleLocalModelPayload({ revision: 1, servingState: "inactive" }),
        );
      }
      if (url === `${HUB_URL}/v8/management/local/models?watch=true`) {
        Deferred.doneUnsafe(sseOpened, Exit.void);
        return new Response(sse.stream, {
          status: 200,
          headers: { "Content-Type": "text/event-stream" },
        });
      }
      return new Response("not found", { status: 404 });
    };

    const instanceId = ProviderInstanceId.make("antigravity-local-test");
    const driver = ProviderDriverKind.make("antigravity");
    const baseProvider: ServerProvider = {
      instanceId,
      driver,
      displayName: "Antigravity",
      enabled: true,
      installed: true,
      version: "1.5.29",
      status: "ready",
      auth: { status: "authenticated" },
      checkedAt: "2026-12-28T10:00:00Z",
      models: [
        {
          slug: "gemini-4-neon",
          name: "Gemini 4 Neon",
          isCustom: false,
          capabilities: null,
        },
      ],
      slashCommands: [],
      skills: [],
    };
    const instanceChanges = yield* PubSub.unbounded<void>();
    const fakeInstance: ProviderInstance = {
      instanceId,
      driverKind: driver,
      continuationIdentity: { driverKind: driver, continuationKey: "antigravity:local-test" },
      displayName: "Antigravity",
      enabled: true,
      snapshot: {
        resolveMaintenance: () =>
          Effect.succeed(
            makeManualOnlyProviderMaintenanceCapabilities({
              provider: driver,
              packageName: null,
            }),
          ),
        getSnapshot: Effect.succeed(baseProvider),
        refresh: Effect.succeed(baseProvider),
        streamChanges: Stream.empty,
        applyUsageLimits: () => Effect.void,
      },
      snapshotForCwd: () => Effect.succeed(baseProvider),
      orchestrationAdapter: {} as never,
      textGeneration: {} as never,
    };

    const localLayer = makeLocalLayer();
    const mutatorLayer = Layer.succeed(
      ProviderInstanceRegistryMutator.ProviderInstanceRegistryMutator,
      {
        reconcile: () => Effect.void,
      } as never,
    );
    const registryLayer = ProviderRegistry.layer.pipe(
      Layer.provide(
        Layer.mergeAll(
          mutatorLayer,
          Layer.succeed(ProviderInstanceRegistry.ProviderInstanceRegistry, {
            getInstance: (id) => Effect.succeed(id === instanceId ? fakeInstance : undefined),
            listInstances: Effect.succeed([fakeInstance]),
            listUnavailable: Effect.succeed([]),
            streamChanges: Stream.fromPubSub(instanceChanges),
            subscribeChanges: PubSub.subscribe(instanceChanges),
          }),
          localLayer,
          ModelManifest.layerTest,
          ProviderLatestVersions.layer,
          ServerConfig.layerTest(process.cwd(), { prefix: "t3-local-models-reg-" }),
        ).pipe(Layer.provideMerge(layerNodeBase)),
      ),
    );

    yield* Effect.scoped(
      Effect.gen(function* () {
        const registry = yield* ProviderRegistry.ProviderRegistry;
        const updates = yield* Queue.unbounded<ReadonlyArray<ServerProvider>>();
        yield* registry.streamChanges.pipe(
          Stream.runForEach((providers) => Queue.offer(updates, providers).pipe(Effect.asVoid)),
          Effect.forkScoped({ startImmediately: true }),
        );
        yield* Deferred.await(sseOpened);

        // Wait until the initial SSE snapshot has been overlaid onto ProviderRegistry.
        let initial = (yield* registry.getProviders)[0]!;
        while (initial.models.find((model) => model.slug === "qwen3.8-27b-quasar") === undefined) {
          initial = (yield* Queue.take(updates))[0]!;
        }
        expect(
          initial.models.find((model) => model.slug === "qwen3.8-27b-quasar")?.localModel
            ?.servingState,
        ).toBe("inactive");

        yield* Queue.clear(updates);
        sse.push(
          `id: 2\nevent: update\ndata: ${JSON.stringify(makeSampleLocalModelPayload({ revision: 2, servingState: "serving", phase: "READY" }))}\n\n`,
        );
        const nextSnapshot = (yield* Queue.take(updates))[0]!;
        expect(
          nextSnapshot.models.find((model) => model.slug === "qwen3.8-27b-quasar")?.localModel
            ?.servingState,
        ).toBe("serving");
        sse.close();
      }).pipe(
        Effect.provide(registryLayer),
        Effect.provideService(CliproxyLocalModels.LocalModelsFetch, fakeFetch),
      ),
    );
  }),
);

it.effect("isolates local models from paid-account quota holds in DelegateLaunches", () =>
  Effect.gen(function* () {
    const instanceId = ProviderInstanceId.make("claude-proxied-quota-test");
    const paidSnapshot: ServerProvider = {
      instanceId,
      driver: ProviderDriverKind.make("claudeAgent"),
      displayName: "Claude Proxied",
      enabled: true,
      installed: true,
      version: "2.1.0",
      status: "ready",
      auth: { status: "authenticated", type: "customEndpoint", endpoint: HUB_URL },
      checkedAt: "2026-12-28T10:00:00Z",
      models: [
        {
          slug: "claude-sonnet-4-6",
          name: "Claude Sonnet 4.6",
          isCustom: false,
          capabilities: null,
        },
        {
          slug: "qwen3.8-27b-quasar",
          name: "Qwen 3.8 27B Quasar",
          subProvider: "ninfer",
          isCustom: false,
          capabilities: null,
          localModel: {
            provider: "ninfer",
            servingState: "serving",
          },
        },
      ],
      slashCommands: [],
      skills: [],
    };
    const fakeInstance = {
      instanceId,
      driverKind: ProviderDriverKind.make("claudeAgent"),
      snapshot: {
        getSnapshot: Effect.succeed(paidSnapshot),
        isAwaitingFirstCheck: Effect.succeed(false),
      },
    };
    const instancesLayer = Layer.succeed(
      ProviderInstanceRegistry.ProviderInstanceRegistry,
      ProviderInstanceRegistry.ProviderInstanceRegistry.of({
        listInstances: Effect.succeed([fakeInstance as never]),
        getInstance: (id: ProviderInstanceId) =>
          Effect.succeed(id === instanceId ? (fakeInstance as never) : undefined),
      } as never),
    );
    const localModelsLayer = Layer.succeed(
      CliproxyLocalModels.CliproxyLocalModels,
      CliproxyLocalModels.CliproxyLocalModels.of({
        getModelsForHarness: () => Effect.succeed([]),
        resolveLaunchSpec: (harness, modelId) =>
          Effect.succeed(
            harness === "claude-code" && modelId === "qwen3.8-27b-quasar"
              ? ({
                  sourceId: SOURCE_ID,
                  hubUrl: HUB_URL,
                  hubOrigin: HUB_URL,
                  model: {
                    id: "qwen3.8-27b-quasar",
                    displayName: "Qwen 3.8 27B Quasar",
                    provider: "ninfer",
                    isLocal: true,
                    harnesses: ["claude-code"],
                    capabilities: { reasoningEfforts: [] },
                    servingState: "serving",
                    launch: {
                      "claude-code": {
                        baseUrlPath: "",
                        modelId: "qwen3.8-27b-quasar",
                        proxyProvider: "local",
                      },
                    },
                  },
                  launch: {
                    baseUrlPath: "",
                    modelId: "qwen3.8-27b-quasar",
                    proxyProvider: "local",
                  },
                } as never)
              : undefined,
          ),
        streamChanges: Stream.empty,
      }),
    );

    const delegateLayer = DelegateLaunches.layer.pipe(
      Layer.provide(Layer.mergeAll(instancesLayer, localModelsLayer)),
    );

    yield* Effect.scoped(
      Effect.gen(function* () {
        const launches = yield* DelegateLaunches.DelegateLaunches;
        const now = yield* DateTime.now;
        // Stay within DelegateLaunches' MAX_QUOTA_WAIT_MS parking window so quotaBlocks reports the hold.
        const resetAt = DateTime.formatIso(DateTime.add(now, { minutes: 2 }));

        // Paid account hits a usage_limit hold.
        yield* launches.observe(
          instanceId,
          {
            id: "err-paid-quota" as never,
            providerThreadId: "pt-paid" as never,
            startedAt: now,
            updatedAt: now,
            status: "failed",
            failure: {
              class: "usage_limit",
              code: "rate_limit",
              retryable: true,
              message: "Rate limit exceeded",
              resetAt,
            },
          },
          { timedRetries: new Map() },
        );

        // quotaBlocks blocks only the paid model, never the local model.
        const blocks = yield* launches.quotaBlocks;
        expect(blocks).toContainEqual([instanceId, "claude-sonnet-4-6"]);
        expect(blocks).not.toContainEqual([instanceId, null]);
        expect(blocks).not.toContainEqual([instanceId, "qwen3.8-27b-quasar"]);

        // Acquiring a launch slot for the local model proceeds immediately instead of parking.
        const acquired = yield* launches
          .acquire(
            instanceId,
            ThreadId.make("parent-thread"),
            RunAttemptId.make("attempt-local-1"),
            { release: Effect.void, capacity: 4 },
            "qwen3.8-27b-quasar",
          )
          .pipe(Effect.forkScoped);
        yield* Fiber.join(acquired);
      }).pipe(Effect.provide(delegateLayer)),
    );
  }),
);
