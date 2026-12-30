import * as NodeNet from "node:net";

import * as HostProcess from "@t3tools/shared/HostProcess";
import { describe, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as ElectronPowerMonitor from "../electron/ElectronPowerMonitor.ts";
import {
  DesktopQuicTunnel,
  makeDesktopQuicTunnel,
  startDirectOriginForwarder,
  type NativeQuicTunnelManager,
} from "./DesktopQuicTunnel.ts";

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

        const simpleListeners = new Map<string, Set<() => void>>();
        const powerMonitor = ElectronPowerMonitor.ElectronPowerMonitor.of({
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
        expect(payloads).toHaveLength(1);
        expect(payloads[0]?.disabledClasses).toEqual([]);
        expect(typeof payloads[0]?.directFallbackAddr).toBe("string");
      }),
  );
});
