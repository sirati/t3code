import { fetchRemoteEnvironmentDescriptor } from "@t3tools/client-runtime/environment";
import type { QuicTransportCapability } from "@t3tools/contracts";
import { isLocalLoopbackHost } from "@t3tools/shared/hostClassification";
import { ClientCapabilities, PlatformConnectionSource } from "@t3tools/client-runtime/platform";
import { FetchHttpClient } from "effect/http";
import {
  ConnectionBlockedError,
  ConnectionTransientError,
  Wakeups,
} from "@t3tools/client-runtime/connection";
import { managedRelayAccountChanges, managedRelaySessionAtom } from "@t3tools/client-runtime/relay";
import * as Clock from "effect/Clock";
import { translatableDetail } from "@t3tools/client-runtime/errors";
import { msg } from "gt-react-native";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import Constants from "expo-constants";
import * as Network from "expo-network";
import { AppState, Platform } from "react-native";

import { authClientMetadata } from "../lib/authClientMetadata";
import * as Runtime from "../lib/runtime";
import * as MobilePreferences from "../persistence/mobile-preferences";
import * as MobileStorage from "../persistence/mobile-storage";
import { appAtomRegistry } from "../state/atom-registry";
import { mobileApplicationActiveWakeup } from "./app-state-wakeups";
import {
  ensureMobileQuicTunnel,
  isMobileQuicAvailable,
  migrateMobileQuicTunnels,
} from "../native/quicTunnel";
import * as EnvironmentOwnedDataCleanup from "./environment-owned-data-cleanup";
import { createMobileNetworkState } from "./network-state";
import * as ConnectionStorage from "./storage";

const mobileNetworkState = createMobileNetworkState({
  getNetworkState: () => Network.getNetworkStateAsync(),
  addNetworkStateListener: (listener) => Network.addNetworkStateListener(listener),
  addAppStateListener: (listener) => AppState.addEventListener("change", listener),
});

const layerConnectivity = mobileNetworkState.layerConnectivity;
const networkPathChanges = mobileNetworkState.networkPathChanges;

const layerWakeups = Wakeups.layer({
  changes: Stream.mergeAll(
    [
      Stream.callback<"application-active-probe" | "application-active-long">((queue) =>
        Effect.acquireRelease(
          Effect.gen(function* () {
            const nowMs = yield* Clock.currentTimeMillis;
            let backgroundedAtMs = AppState.currentState === "background" ? nowMs : null;
            return AppState.addEventListener("change", (state) => {
              if (state === "background") {
                backgroundedAtMs = Date.now();
                return;
              }
              if (state === "active") {
                migrateMobileQuicTunnels();
                const wakeup = mobileApplicationActiveWakeup(backgroundedAtMs, Date.now());
                if (wakeup !== null) Queue.offerUnsafe(queue, wakeup);
                backgroundedAtMs = null;
              }
            });
          }),
          (subscription) => Effect.sync(() => subscription.remove()),
        ).pipe(Effect.asVoid),
      ),
      managedRelayAccountChanges(appAtomRegistry).pipe(
        Stream.map(() => "credentials-changed" as const),
      ),
      networkPathChanges.pipe(Stream.tap(() => Effect.sync(migrateMobileQuicTunnels))),
    ],
    { concurrency: "unbounded" },
  ),
});

const layerCapabilities = Layer.effectContext(
  Effect.gen(function* () {
    const storage = yield* MobileStorage.MobileStorage;
    const preferencesStore = yield* MobilePreferences.MobilePreferencesStore;
    return Context.make(
      ClientCapabilities.CloudSession,
      ClientCapabilities.CloudSession.of({
        identity: Effect.sync(() =>
          Option.fromNullishOr(appAtomRegistry.get(managedRelaySessionAtom)),
        ),
        clerkToken: Effect.gen(function* () {
          const session = appAtomRegistry.get(managedRelaySessionAtom);
          if (session === null) {
            return yield* new ConnectionBlockedError({
              reason: "authentication",
              ...translatableDetail(
                msg`Sign in to ${{ product: "T3 Connect" }} to connect this environment.`,
              ),
            });
          }
          const token = yield* session.readClerkToken().pipe(
            Effect.mapError(
              (error) =>
                new ConnectionTransientError({
                  reason: "network",
                  detail: error.message,
                }),
            ),
          );
          if (token === null) {
            return yield* new ConnectionBlockedError({
              reason: "authentication",
              ...translatableDetail(msg`The ${{ product: "T3 Connect" }} session is unavailable.`),
            });
          }
          return token;
        }),
      }),
    ).pipe(
      Context.add(
        ClientCapabilities.PrimaryEnvironmentAuth,
        ClientCapabilities.PrimaryEnvironmentAuth.of({
          bearerToken: Effect.succeedNone,
        }),
      ),
      Context.add(ClientCapabilities.AnalyticsDevice, {
        id: storage.loadOrCreateAnalyticsDeviceId.pipe(Effect.option),
      }),
      Context.add(
        ClientCapabilities.RelayDeviceIdentity,
        ClientCapabilities.RelayDeviceIdentity.of({
          deviceId: storage.loadOrCreateAgentAwarenessDeviceId.pipe(
            Effect.mapError(
              (cause) =>
                new ConnectionTransientError({
                  reason: "remote-unavailable",
                  ...translatableDetail(
                    msg`Could not load the mobile device identity: ${{ cause: String(cause) }}`,
                  ),
                }),
            ),
            Effect.asSome,
          ),
        }),
      ),
      Context.add(
        ClientCapabilities.ClientPresentation,
        ClientCapabilities.ClientPresentation.of({
          metadata: authClientMetadata(Constants.expoConfig?.version),
        }),
      ),
      Context.add(
        ClientCapabilities.SshEnvironmentGateway,
        ClientCapabilities.SshEnvironmentGateway.of({
          provision: Effect.fn("ClientCapabilities.SshEnvironmentGateway.provision")(() =>
            Effect.fail(
              new ConnectionBlockedError({
                reason: "unsupported",
                ...translatableDetail(
                  msg`${{ feature: "SSH" }} environments are only available in the desktop app.`,
                ),
              }),
            ),
          ),
          prepare: Effect.fn("ClientCapabilities.SshEnvironmentGateway.prepare")(() =>
            Effect.fail(
              new ConnectionBlockedError({
                reason: "unsupported",
                ...translatableDetail(
                  msg`${{ feature: "SSH" }} environments are only available in the desktop app.`,
                ),
              }),
            ),
          ),
          disconnect: Effect.fn("ClientCapabilities.SshEnvironmentGateway.disconnect")(
            () => Effect.void,
          ),
        }),
      ),
      Context.add(
        ClientCapabilities.QuicTunnelGateway,
        (() => {
          const savedPins = new Map<string, QuicTransportCapability>();
          let hydrated = false;
          const mobilePrefetchPaths =
            Platform.OS === "android"
              ? ["/.well-known/t3/environment", "/api/mobile/android/update"]
              : ["/.well-known/t3/environment"];
          const hydratePins = Effect.gen(function* () {
            if (hydrated) return;
            hydrated = true;
            const loaded = yield* storage.loadQuicCertificatePins.pipe(
              Effect.orElseSucceed(() => ({}) as Readonly<Record<string, QuicTransportCapability>>),
            );
            for (const [key, value] of Object.entries(loaded)) {
              savedPins.set(key, value);
            }
          });
          const persistPins = () =>
            storage
              .saveQuicCertificatePins(Object.fromEntries(savedPins.entries()))
              .pipe(Effect.ignore);
          const loadDialContext = Effect.fn("mobile.connectionPlatform.quic.loadDialContext")(
            function* (httpBaseUrl: string) {
              if (!isMobileQuicAvailable()) {
                return null;
              }
              const parsed = URL.parse(httpBaseUrl);
              const remoteHost = parsed?.hostname ?? "";
              if (!remoteHost || isLocalLoopbackHost(remoteHost)) {
                return null;
              }
              const prefs = yield* preferencesStore.load.pipe(
                Effect.orElseSucceed(() => ({}) as MobilePreferences.Preferences),
              );
              if (prefs.quicTransportEnabled === false) {
                return null;
              }
              const redundancyMode = prefs.quicTransportRedundancy ?? "auto";
              const disabledClasses = prefs.quicTransportDisabledClasses ?? [];
              const dial = (cap: QuicTransportCapability) =>
                Effect.tryPromise({
                  try: () =>
                    ensureMobileQuicTunnel({
                      remoteHost,
                      quicPort: cap.port,
                      fingerprintSha256: cap.fingerprintSha256,
                      alpn: cap.alpn,
                      redundancyMode,
                      disabledClasses,
                      prefetchPaths: mobilePrefetchPaths,
                    }),
                  catch: () => null,
                }).pipe(Effect.orElseSucceed(() => null));
              return { dial };
            },
          );
          const refreshPinInBackground = (httpBaseUrl: string, saved: QuicTransportCapability) =>
            fetchRemoteEnvironmentDescriptor({
              httpBaseUrl,
              timeoutMs: 5_000,
            }).pipe(
              Effect.provide(FetchHttpClient.layer),
              Effect.flatMap((fresh) => {
                const advertised = fresh.capabilities.quicTransport;
                if (advertised === undefined) {
                  return savedPins.delete(httpBaseUrl) ? persistPins() : Effect.void;
                }
                if (
                  advertised.port === saved.port &&
                  advertised.fingerprintSha256 === saved.fingerprintSha256 &&
                  advertised.alpn === saved.alpn
                ) {
                  return Effect.void;
                }
                savedPins.set(httpBaseUrl, advertised);
                return persistPins();
              }),
              Effect.ignore,
              Effect.forkDetach,
            );
          return {
            resolvePinned: Effect.fn("mobile.connectionPlatform.quic.resolvePinned")(
              function* (input: { readonly httpBaseUrl: string; readonly wsBaseUrl: string }) {
                const ctx = yield* loadDialContext(input.httpBaseUrl);
                if (ctx === null) {
                  return Option.none<ClientCapabilities.QuicTunneledEndpoint>();
                }
                yield* hydratePins;
                const saved = savedPins.get(input.httpBaseUrl);
                if (saved === undefined) {
                  return Option.none<ClientCapabilities.QuicTunneledEndpoint>();
                }
                const direct = yield* ctx.dial(saved);
                if (direct === null) {
                  return Option.none<ClientCapabilities.QuicTunneledEndpoint>();
                }
                yield* refreshPinInBackground(input.httpBaseUrl, saved);
                return Option.some<ClientCapabilities.QuicTunneledEndpoint>({
                  httpBaseUrl: direct.localHttpBaseUrl,
                  wsBaseUrl: direct.localWsBaseUrl,
                });
              },
            ),
            resolve: Effect.fn("mobile.connectionPlatform.quic.resolve")(function* (input: {
              readonly httpBaseUrl: string;
              readonly wsBaseUrl: string;
            }) {
              const ctx = yield* loadDialContext(input.httpBaseUrl);
              if (ctx === null) {
                return Option.none<ClientCapabilities.QuicTunneledEndpoint>();
              }
              yield* hydratePins;
              const saved = savedPins.get(input.httpBaseUrl);
              if (saved !== undefined) {
                const direct = yield* ctx.dial(saved);
                if (direct !== null) {
                  // Refresh the stored pin over HTTPS in the background so a pin saved while
                  // the server only spoke t3-quic/1 (or before a port/cert change) gets updated.
                  yield* refreshPinInBackground(input.httpBaseUrl, saved);
                  return Option.some<ClientCapabilities.QuicTunneledEndpoint>({
                    httpBaseUrl: direct.localHttpBaseUrl,
                    wsBaseUrl: direct.localWsBaseUrl,
                  });
                }
              }

              const descriptor = yield* fetchRemoteEnvironmentDescriptor({
                httpBaseUrl: input.httpBaseUrl,
                timeoutMs: 2_500,
              }).pipe(Effect.provide(FetchHttpClient.layer), Effect.option);
              if (Option.isNone(descriptor)) {
                return Option.none<ClientCapabilities.QuicTunneledEndpoint>();
              }
              const advertised = descriptor.value.capabilities.quicTransport;
              if (advertised === undefined) {
                if (savedPins.delete(input.httpBaseUrl)) {
                  yield* persistPins();
                }
                return Option.none<ClientCapabilities.QuicTunneledEndpoint>();
              }
              savedPins.set(input.httpBaseUrl, advertised);
              yield* persistPins();
              if (
                saved !== undefined &&
                saved.port === advertised.port &&
                saved.fingerprintSha256 === advertised.fingerprintSha256 &&
                saved.alpn === advertised.alpn
              ) {
                return Option.none<ClientCapabilities.QuicTunneledEndpoint>();
              }
              const ensured = yield* ctx.dial(advertised);
              if (ensured === null) {
                return Option.none<ClientCapabilities.QuicTunneledEndpoint>();
              }
              return Option.some<ClientCapabilities.QuicTunneledEndpoint>({
                httpBaseUrl: ensured.localHttpBaseUrl,
                wsBaseUrl: ensured.localWsBaseUrl,
              });
            }),
          };
        })(),
      ),
    );
  }),
);

const layerPlatformConnectionSource = Layer.succeed(
  PlatformConnectionSource.PlatformConnectionSource,
  PlatformConnectionSource.PlatformConnectionSource.of({
    registrations: Stream.empty,
  }),
);

const layerProvidedConnectionStorage = ConnectionStorage.layer.pipe(Layer.provide(Runtime.layer));
const layerProvidedCapabilities = layerCapabilities.pipe(Layer.provide(Runtime.layer));

type ConnectionPlatformLayerSource =
  | typeof layerProvidedConnectionStorage
  | typeof Runtime.layer
  | typeof layerConnectivity
  | typeof layerWakeups
  | typeof layerProvidedCapabilities
  | typeof layerPlatformConnectionSource
  | typeof EnvironmentOwnedDataCleanup.layer;

export const layer: Layer.Layer<
  Layer.Success<ConnectionPlatformLayerSource>,
  Layer.Error<ConnectionPlatformLayerSource>,
  Layer.Services<ConnectionPlatformLayerSource>
> = Layer.mergeAll(
  layerProvidedConnectionStorage,
  Runtime.layer,
  layerConnectivity,
  layerWakeups,
  layerProvidedCapabilities,
  layerPlatformConnectionSource,
  EnvironmentOwnedDataCleanup.layer,
);
