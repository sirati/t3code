import * as NodeNet from "node:net";

import * as HostProcess from "@t3tools/shared/HostProcess";
import { describe, expect, it } from "@effect/vitest";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";

import * as ElectronPowerMonitor from "../electron/ElectronPowerMonitor.ts";
import * as ElectronWindow from "../electron/ElectronWindow.ts";
import * as IpcChannels from "../ipc/channels.ts";
import { installQuicEventForwarding } from "../ipc/methods/quicTunnel.ts";
import {
  DesktopQuicTunnel,
  makeDesktopQuicTunnel,
  startDirectOriginForwarder,
  type NativeQuicTunnelManager,
} from "./DesktopQuicTunnel.ts";

function makeTestPowerMonitor() {
  const simpleListeners = new Map<string, Set<() => void>>();
  return ElectronPowerMonitor.ElectronPowerMonitor.of({
    isOnBatteryPower: Effect.succeed(false),
    getSystemIdleTime: Effect.succeed(0),
    getSystemIdleState: () => Effect.succeed("active"),
    getCurrentThermalState: Effect.succeed("nominal"),
    onSimpleEvent: (eventName, listener) =>
      Effect.acquireRelease(
        Effect.sync(() => {
          const set = simpleListeners.get(eventName) ?? new Set<() => void>();
          set.add(listener);
          simpleListeners.set(eventName, set);
        }),
        () =>
          Effect.sync(() => {
            simpleListeners.get(eventName)?.delete(listener);
          }),
      ).pipe(Effect.asVoid),
    onThermalStateChange: () => Effect.void,
    onSpeedLimitChange: () => Effect.void,
  });
}

describe("DesktopQuicTunnel", () => {
  it("enforces connect timeout on startDirectOriginForwarder when remote TCP stalls", async () => {
    // Simulate a blackholed HTTPS origin: TCP accepts but TLS handshake never completes.
    const blackholeSockets: Array<NodeNet.Socket> = [];
    const blackholeServer = NodeNet.createServer((sock) => {
      blackholeSockets.push(sock);
      sock.on("error", () => {});
    });
    await new Promise<void>((resolve) => blackholeServer.listen(0, "127.0.0.1", resolve));
    const blackholeAddr = blackholeServer.address();
    if (!blackholeAddr || typeof blackholeAddr === "string") {
      blackholeServer.close();
      throw new Error("Expected numeric TCP address");
    }

    const forwarder = await startDirectOriginForwarder(`https://127.0.0.1:${blackholeAddr.port}`, {
      connectTimeoutMs: 250,
    });
    expect(forwarder).not.toBeNull();

    try {
      const [host, portText] = forwarder!.addr.split(":");
      const closed = await new Promise<boolean>((resolve) => {
        const client = NodeNet.connect({ host: host!, port: Number(portText) });
        client.on("connect", () => {
          client.write("GET /.well-known/t3/environment HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n");
        });
        client.on("close", () => resolve(true));
        client.on("error", () => resolve(true));
      });
      expect(closed).toBe(true);
    } finally {
      forwarder?.close();
      for (const sock of blackholeSockets) {
        sock.destroy();
      }
      await new Promise<void>((resolve) => blackholeServer.close(() => resolve()));
    }
  });

  it.live(
    "ensureTunnel succeeds over QUIC and forwards empty disabledClasses even when remote TCP is refused",
    () =>
      Effect.gen(function* () {
        // Reserve and immediately close a local TCP port to guarantee ECONNREFUSED on TCP.
        const refusedServer = NodeNet.createServer();
        yield* Effect.promise(
          () => new Promise<void>((resolve) => refusedServer.listen(0, "127.0.0.1", resolve)),
        );
        const refusedAddr = refusedServer.address();
        const refusedPort =
          refusedAddr && typeof refusedAddr !== "string" ? refusedAddr.port : 39999;
        yield* Effect.promise(
          () => new Promise<void>((resolve) => refusedServer.close(() => resolve())),
        );

        const payloads: Array<Record<string, unknown>> = [];
        const fakeNative: NativeQuicTunnelManager = {
          ensureTunnel: async (requestJson: string) => {
            payloads.push(JSON.parse(requestJson) as Record<string, unknown>);
            return JSON.stringify({
              localHttpBaseUrl: "http://127.0.0.1:41234",
              localWsBaseUrl: "ws://127.0.0.1:41234",
              remoteAddr: "100.64.0.5:3773",
              rttMs: 12,
              redundancyFactor: 1,
              bulkSidecar: true,
              bulkPipelineDepth: 8,
              negotiatedAlpn: "t3-quic/2",
            });
          },
          getTunnelStatuses: async () => "[]",
          migrateTunnels: () => {},
          setRedundancyMode: () => {},
          setDisabledClasses: () => {},
          closeAllTunnels: () => {},
        };

        const powerMonitor = makeTestPowerMonitor();

        const layer = Layer.effect(
          DesktopQuicTunnel,
          makeDesktopQuicTunnel({
            loadManager: () => fakeNative,
            directForwarderConnectTimeoutMs: 250,
          }),
        ).pipe(
          Layer.provide(
            Layer.mergeAll(
              Layer.succeed(HostProcess.Environment, {}),
              Layer.succeed(HostProcess.Platform, "linux"),
              Layer.succeed(HostProcess.Architecture, "x64"),
              Layer.succeed(ElectronPowerMonitor.ElectronPowerMonitor, powerMonitor),
            ),
          ),
        );

        const result = yield* Effect.gen(function* () {
          const quic = yield* DesktopQuicTunnel;
          return yield* quic.ensureTunnel({
            remoteHost: "papa.example.ts.net",
            quicPort: 3773,
            fingerprintSha256: "a".repeat(64),
            alpn: "t3-quic/2",
            originHttpBaseUrl: `https://127.0.0.1:${refusedPort}`,
            disabledClasses: [],
          });
        }).pipe(Effect.provide(layer), Effect.scoped);

        expect(result?.localHttpBaseUrl).toBe("http://127.0.0.1:41234");
        expect(result?.quicRpcStreams).toBe(false);
        expect(result?.quicChannelPool).toBe(false);
        expect(payloads).toHaveLength(1);
        expect(payloads[0]?.disabledClasses).toEqual([]);
        expect(typeof payloads[0]?.directFallbackAddr).toBe("string");
      }),
  );

  it.live(
    "forwards openRpcStream, closeRpcStream, and executes effectful RPC stream event listeners via IPC",
    () =>
      Effect.gen(function* () {
        let nativeCallback: ((eventJson: string) => void) | undefined;
        const openedPayloads: Array<Record<string, unknown>> = [];
        const closedIds: Array<number> = [];
        const fakeNative: NativeQuicTunnelManager = {
          ensureTunnel: async () =>
            JSON.stringify({
              tunnelKey: "papa:3773:fp",
              localHttpBaseUrl: "http://127.0.0.1:41234",
              localWsBaseUrl: "ws://127.0.0.1:41234",
              remoteAddr: "100.64.0.5:3773",
              rttMs: 12,
              redundancyFactor: 1,
              negotiatedAlpn: "t3-quic/2",
              quicChannelPool: true,
            }),
          getTunnelStatuses: async () => "[]",
          migrateTunnels: () => {},
          setRedundancyMode: () => {},
          setDisabledClasses: () => {},
          closeAllTunnels: () => {},
          setRpcEventCallback: (callback) => {
            nativeCallback = callback;
          },
          openRpcStream: async (requestJson: string) => {
            openedPayloads.push(JSON.parse(requestJson) as Record<string, unknown>);
            return 42;
          },
          closeRpcStream: (streamId: number) => {
            closedIds.push(streamId);
          },
        };

        const sentIpc: Array<{ readonly channel: string; readonly args: ReadonlyArray<unknown> }> =
          [];
        const allDelivered = yield* Deferred.make<void>();
        const fakeWindow = ElectronWindow.ElectronWindow.of({
          create: () => Effect.never,
          main: Effect.succeedNone,
          currentMainOrFirst: Effect.succeedNone,
          focusedMainOrFirst: Effect.succeedNone,
          setMain: () => Effect.void,
          clearMain: () => Effect.void,
          prepareReveal: () => Effect.succeed(false),
          reveal: () => Effect.void,
          sendAll: (channel, ...args) =>
            Effect.sync(() => {
              sentIpc.push({ channel, args });
              if (sentIpc.length === 3) {
                Deferred.doneUnsafe(allDelivered, Exit.void);
              }
            }),
          destroyAll: Effect.void,
          syncAllAppearance: () => Effect.void,
        });

        const layer = Layer.mergeAll(
          Layer.effect(
            DesktopQuicTunnel,
            makeDesktopQuicTunnel({ loadManager: () => fakeNative }),
          ).pipe(
            Layer.provide(
              Layer.mergeAll(
                Layer.succeed(HostProcess.Environment, {}),
                Layer.succeed(HostProcess.Platform, "linux"),
                Layer.succeed(HostProcess.Architecture, "x64"),
                Layer.succeed(ElectronPowerMonitor.ElectronPowerMonitor, makeTestPowerMonitor()),
              ),
            ),
          ),
          Layer.succeed(ElectronWindow.ElectronWindow, fakeWindow),
        );

        const { ensured, streamId } = yield* Effect.gen(function* () {
          yield* installQuicEventForwarding();
          const quic = yield* DesktopQuicTunnel;
          const ensuredResult = yield* quic.ensureTunnel({
            remoteHost: "papa.example.ts.net",
            quicPort: 3773,
            fingerprintSha256: "a".repeat(64),
            alpn: "t3-quic/2",
          });
          const id = yield* quic.openRpcStream({
            tunnelKey: "papa:3773:fp",
            lane: "rpc-actions",
            path: "/api/rpc/quic?orchestrationProtocol=2",
            headers: { authorization: "Bearer tok" },
            body: '{"_tag":"Request"}\n',
          });
          nativeCallback?.(JSON.stringify({ kind: "open", streamId: id, status: 200 }));
          nativeCallback?.(JSON.stringify({ kind: "data", streamId: id, data: '{"ok":true}\n' }));
          nativeCallback?.(JSON.stringify({ kind: "end", streamId: id }));
          yield* Deferred.await(allDelivered);
          yield* quic.closeRpcStream(id);
          return { ensured: ensuredResult, streamId: id };
        }).pipe(Effect.provide(layer), Effect.scoped);

        expect(ensured?.quicRpcStreams).toBe(true);
        expect(ensured?.quicChannelPool).toBe(true);
        expect(streamId).toBe(42);
        expect(openedPayloads).toHaveLength(1);
        expect(openedPayloads[0]?.lane).toBe("rpc-actions");
        expect(closedIds).toEqual([42]);
        expect(sentIpc).toEqual([
          {
            channel: IpcChannels.QUIC_RPC_STREAM_EVENT_CHANNEL,
            args: [{ kind: "open", streamId: 42, status: 200 }],
          },
          {
            channel: IpcChannels.QUIC_RPC_STREAM_EVENT_CHANNEL,
            args: [{ kind: "data", streamId: 42, data: '{"ok":true}\n' }],
          },
          {
            channel: IpcChannels.QUIC_RPC_STREAM_EVENT_CHANNEL,
            args: [{ kind: "end", streamId: 42 }],
          },
        ]);
      }),
  );
});
