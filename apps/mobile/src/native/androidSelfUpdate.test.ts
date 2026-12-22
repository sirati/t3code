import { describe, expect, it } from "@effect/vitest";

import { resolveUpdateTransportBaseUrlWithDeps } from "./androidSelfUpdateTransport";

const FP = "c".repeat(64);

describe("androidSelfUpdate QUIC-first transport resolution", () => {
  it("dials persisted QUIC pin over UDP without touching dead TCP when no tunnel is open yet", async () => {
    const fetchCalls: Array<string> = [];
    const ensureCalls: Array<{
      readonly remoteHost: string;
      readonly quicPort: number;
      readonly fingerprintSha256: string;
    }> = [];

    const resolved = await resolveUpdateTransportBaseUrlWithDeps("papa.example.ts.net", {
      getExistingQuicLocalBaseUrl: () => null,
      isQuicAvailable: () => true,
      readPersistedPinsJson: async () =>
        JSON.stringify({
          "https://papa.example.ts.net/": {
            port: 3773,
            fingerprintSha256: FP,
            alpn: "t3-quic/2",
            adaptiveRedundancy: true,
          },
        }),
      ensureQuicTunnel: async (input) => {
        ensureCalls.push({
          remoteHost: input.remoteHost,
          quicPort: input.quicPort,
          fingerprintSha256: input.fingerprintSha256,
        });
        return {
          localHttpBaseUrl: "http://127.0.0.1:42345/",
          localWsBaseUrl: "ws://127.0.0.1:42345/",
        };
      },
      fetchFn: (async (url) => {
        fetchCalls.push(String(url));
        throw new Error("ECONNREFUSED: TCP is dead");
      }) as typeof fetch,
    });

    expect(resolved).toEqual({
      baseUrl: "http://127.0.0.1:42345",
      viaQuic: true,
    });
    expect(ensureCalls).toEqual([
      {
        remoteHost: "papa.example.ts.net",
        quicPort: 3773,
        fingerprintSha256: FP,
      },
    ]);
    expect(fetchCalls).toEqual([]);
  });

  it("reuses an already-open QUIC tunnel immediately with zero TCP calls", async () => {
    const fetchCalls: Array<string> = [];
    const resolved = await resolveUpdateTransportBaseUrlWithDeps("papa.example.ts.net", {
      getExistingQuicLocalBaseUrl: () => "http://127.0.0.1:42999/",
      isQuicAvailable: () => true,
      ensureQuicTunnel: async () => null,
      readPersistedPinsJson: async () => null,
      fetchFn: (async (url) => {
        fetchCalls.push(String(url));
        throw new Error("TCP dead");
      }) as typeof fetch,
    });

    expect(resolved).toEqual({
      baseUrl: "http://127.0.0.1:42999",
      viaQuic: true,
    });
    expect(fetchCalls).toEqual([]);
  });
});
