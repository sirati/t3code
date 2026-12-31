import {
  QUIC_RPC_TICKET_HEADER,
  type QuicRpcStreamEvent,
  T3_TRANSPORT_CLASS_HEADER,
  WEBTRANSPORT_ALPN,
} from "@t3tools/contracts/quicTransport";
import { describe, expect, it } from "@effect/vitest";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";

import {
  BrowserWebTransportManager,
  BufferedStreamReader,
  classifyTransportClass,
  decodeChannelRespFrame,
  decodeWtPingResponse,
  encodeChannelCancelFrame,
  encodeChannelPoolOpenPrefix,
  encodeChannelReqFrame,
  encodeRpcStreamRequest,
  encodeWtHttpRequest,
  encodeWtPingRequest,
  formatHostForUrl,
  parseSha256Hex,
  STREAM_KIND_CHANNEL_POOL,
  STREAM_KIND_RPC_STREAM,
  STREAM_KIND_WT_HTTP,
  STREAM_KIND_WT_PING,
  type WebTransportBidirectionalStreamLike,
  type WebTransportConstructorLike,
  type WebTransportLike,
  type WebTransportOptionsLike,
} from "./webTransportQuic.ts";

function concatBytes(...parts: ReadonlyArray<Uint8Array>): Uint8Array<ArrayBuffer> {
  const total = parts.reduce((sum, p) => sum + p.byteLength, 0);
  const out = new Uint8Array(new ArrayBuffer(total));
  let offset = 0;
  for (const part of parts) {
    out.set(part, offset);
    offset += part.byteLength;
  }
  return out;
}

function u16be(value: number): Uint8Array<ArrayBuffer> {
  const buf = new Uint8Array(new ArrayBuffer(2));
  new DataView(buf.buffer).setUint16(0, value, false);
  return buf;
}

function u32be(value: number): Uint8Array<ArrayBuffer> {
  const buf = new Uint8Array(new ArrayBuffer(4));
  new DataView(buf.buffer).setUint32(0, value, false);
  return buf;
}

function u64be(value: number): Uint8Array<ArrayBuffer> {
  const buf = new Uint8Array(new ArrayBuffer(8));
  new DataView(buf.buffer).setBigUint64(0, BigInt(value), false);
  return buf;
}

function makePingReplyBytes(input: {
  readonly clientTsMs: number;
  readonly rttUs: number;
  readonly lostPackets: number;
  readonly sentPackets: number;
}): Uint8Array<ArrayBuffer> {
  return concatBytes(
    u64be(input.clientTsMs),
    u32be(input.rttUs),
    u64be(input.lostPackets),
    u64be(input.sentPackets),
  );
}

function makeRpcResponseBytes(
  status: number,
  headers: Record<string, string>,
  chunks: ReadonlyArray<Uint8Array>,
): Uint8Array<ArrayBuffer> {
  const headersBytes = new TextEncoder().encode(JSON.stringify(headers));
  const parts: Array<Uint8Array> = [u16be(status), u32be(headersBytes.byteLength), headersBytes];
  for (const chunk of chunks) {
    parts.push(u32be(chunk.byteLength), chunk);
  }
  parts.push(u32be(0));
  return concatBytes(...parts);
}

function makeWtHttpResponseBytes(
  status: number,
  headers: Record<string, string>,
  chunks: ReadonlyArray<Uint8Array>,
): Uint8Array<ArrayBuffer> {
  const headersBytes = new TextEncoder().encode(JSON.stringify(headers));
  const parts: Array<Uint8Array> = [
    u16be(status),
    new Uint8Array([0]),
    u32be(headersBytes.byteLength),
    headersBytes,
  ];
  for (const chunk of chunks) {
    parts.push(u32be(chunk.byteLength), chunk);
  }
  parts.push(u32be(0));
  return concatBytes(...parts);
}

interface FakeBidiContext {
  readonly requestBytes: Uint8Array;
  readonly enqueueResponse: (bytes: Uint8Array) => void;
  readonly closeResponse: () => void;
  readonly errorResponse: (err: unknown) => void;
  readonly isCancelled: () => boolean;
}

class FakeWebTransport implements WebTransportLike {
  readonly url: string;
  readonly options: WebTransportOptionsLike | undefined;
  readonly ready: Promise<void>;
  readonly closed: Promise<unknown>;
  closeCount = 0;
  readonly streamsCancelled: Array<number> = [];

  private resolveReady!: () => void;
  private rejectReady!: (err: unknown) => void;
  private resolveClosed!: (val?: unknown) => void;
  private rejectClosed!: (err: unknown) => void;
  private closedSettled = false;
  private readonly handler: (ctx: FakeBidiContext, streamIndex: number) => void | Promise<void>;
  private readonly createStreamError?: (streamIndex: number) => Error | null;
  private streamCounter = 0;

  constructor(
    url: string,
    options: WebTransportOptionsLike | undefined,
    config: {
      readonly autoReady?: boolean;
      readonly handler: (ctx: FakeBidiContext, streamIndex: number) => void | Promise<void>;
      readonly createStreamError?: (streamIndex: number) => Error | null;
    },
  ) {
    this.url = url;
    this.options = options;
    this.handler = config.handler;
    if (config.createStreamError !== undefined) {
      this.createStreamError = config.createStreamError;
    }
    this.ready = new Promise<void>((resolve, reject) => {
      this.resolveReady = resolve;
      this.rejectReady = reject;
    });
    this.closed = new Promise<unknown>((resolve, reject) => {
      this.resolveClosed = resolve;
      this.rejectClosed = reject;
    });
    if (config.autoReady !== false) {
      this.resolveReady();
    }
  }

  triggerReady(): void {
    this.resolveReady();
  }

  triggerReadyFailure(err: unknown): void {
    this.rejectReady(err);
  }

  triggerClosed(err?: unknown): void {
    if (this.closedSettled) return;
    this.closedSettled = true;
    if (err !== undefined) {
      this.rejectClosed(err);
    } else {
      this.resolveClosed(undefined);
    }
  }

  close(): void {
    this.closeCount += 1;
    this.triggerClosed();
  }

  async createBidirectionalStream(): Promise<WebTransportBidirectionalStreamLike> {
    const idx = this.streamCounter++;
    const maybeErr = this.createStreamError?.(idx);
    if (maybeErr) {
      throw maybeErr;
    }
    const written: Array<Uint8Array> = [];
    let cancelled = false;
    let responseController!: ReadableStreamDefaultController<Uint8Array>;

    const readable = new ReadableStream<Uint8Array>({
      start: (controller) => {
        responseController = controller;
      },
      cancel: () => {
        cancelled = true;
        this.streamsCancelled.push(idx);
      },
    });

    const writable = new WritableStream<Uint8Array>({
      write: (chunk) => {
        written.push(new Uint8Array(chunk));
      },
      close: () => {
        const requestBytes = concatBytes(...written);
        void this.handler(
          {
            requestBytes,
            enqueueResponse: (bytes) => {
              if (!cancelled) {
                responseController.enqueue(bytes);
              }
            },
            closeResponse: () => {
              if (!cancelled) {
                try {
                  responseController.close();
                } catch {
                  // Ignore already closed.
                }
              }
            },
            errorResponse: (err) => {
              if (!cancelled) {
                try {
                  responseController.error(err);
                } catch {
                  // Ignore already errored.
                }
              }
            },
            isCancelled: () => cancelled,
          },
          idx,
        );
      },
      abort: () => {
        cancelled = true;
        this.streamsCancelled.push(idx);
      },
    });

    return { readable, writable };
  }
}

describe("webTransportQuic wire codecs", () => {
  it("parses SHA-256 hex fingerprints and rejects malformed inputs", () => {
    const parsed = parseSha256Hex("sha256:AA:BB:" + "cc".repeat(30));
    expect(parsed).not.toBeNull();
    expect(parsed!.hex).toBe("aabb" + "cc".repeat(30));
    expect(parsed!.bytes).toHaveLength(32);
    expect(parsed!.bytes[0]).toBe(0xaa);
    expect(parsed!.bytes[1]).toBe(0xbb);
    expect(parsed!.bytes[31]).toBe(0xcc);

    expect(parseSha256Hex(undefined)).toBeNull();
    expect(parseSha256Hex("short")).toBeNull();
    expect(parseSha256Hex("g".repeat(64))).toBeNull();
  });

  it("formats IPv6 literals and classifies transport classes matching semantic.rs", () => {
    expect(formatHostForUrl("papa.example.ts.net")).toBe("papa.example.ts.net");
    expect(formatHostForUrl("127.0.0.1")).toBe("127.0.0.1");
    expect(formatHostForUrl("::1")).toBe("[::1]");
    expect(formatHostForUrl("[2001:db8::1]")).toBe("[2001:db8::1]");

    expect(classifyTransportClass("/api/terminals/ws?threadId=1")).toBe("terminal");
    expect(classifyTransportClass("/api/terminals/t1/term-1/history")).toBe("bulk-snapshot");
    expect(classifyTransportClass("/api/voice/stream")).toBe("realtime-audio");
    expect(classifyTransportClass("/api/preview-stream/ws")).toBe("realtime-media");
    expect(classifyTransportClass("/api/preview/tunnel")).toBe("preview-tunnel");
    expect(classifyTransportClass("/api/assets/abc")).toBe("bulk-file");
    expect(classifyTransportClass("/api/orchestration/threads/t1/snapshot")).toBe("bulk-snapshot");
    expect(classifyTransportClass("/api/other")).toBe("control");
    expect(classifyTransportClass("/api/other", { [T3_TRANSPORT_CLASS_HEADER]: "bulk-file" })).toBe(
      "bulk-file",
    );
  });

  it("encodes 0x07 RPC, 0x08 HTTP, and 0x09 ping frames in big-endian wire order", () => {
    const rpc = encodeRpcStreamRequest({
      lane: "rpc-shell",
      path: "/api/rpc/quic",
      headers: { "x-t3-rpc-ticket": "tok" },
      body: '{"id":1}\n',
    });
    expect(rpc[0]).toBe(STREAM_KIND_RPC_STREAM);
    expect(rpc[1]).toBe(2);
    const rpcView = new DataView(rpc.buffer);
    const metaLen = rpcView.getUint32(2, false);
    const meta = JSON.parse(new TextDecoder().decode(rpc.subarray(6, 6 + metaLen))) as {
      path: string;
      headers: Record<string, string>;
    };
    expect(meta).toEqual({ path: "/api/rpc/quic", headers: { "x-t3-rpc-ticket": "tok" } });
    const bodyLen = rpcView.getUint32(6 + metaLen, false);
    expect(new TextDecoder().decode(rpc.subarray(10 + metaLen, 10 + metaLen + bodyLen))).toBe(
      '{"id":1}\n',
    );

    const http = encodeWtHttpRequest({
      transportClass: "bulk-snapshot",
      method: "POST",
      path: "/api/echo",
      headers: { "content-type": "text/plain" },
      body: new TextEncoder().encode("hello"),
    });
    expect(http[0]).toBe(STREAM_KIND_WT_HTTP);
    expect(http[1]).toBe(5);

    const pingReq = encodeWtPingRequest(1_766_000_123_456);
    expect(pingReq).toHaveLength(9);
    expect(pingReq[0]).toBe(STREAM_KIND_WT_PING);
    expect(Number(new DataView(pingReq.buffer).getBigUint64(1, false))).toBe(1_766_000_123_456);

    const pingReply = decodeWtPingResponse(
      makePingReplyBytes({
        clientTsMs: 1_766_000_123_456,
        rttUs: 12_500,
        lostPackets: 3,
        sentPackets: 300,
      }),
    );
    expect(pingReply).toEqual({
      clientTsMs: 1_766_000_123_456,
      rttUs: 12_500,
      lostPackets: 3,
      sentPackets: 300,
    });
  });

  it("decodes incrementally across 1-byte chunks with BufferedStreamReader", async () => {
    const full = makeWtHttpResponseBytes(200, { "content-type": "application/json" }, [
      new TextEncoder().encode("abc"),
      new TextEncoder().encode("def"),
    ]);
    const stream = new ReadableStream<Uint8Array>({
      start: (controller) => {
        for (let i = 0; i < full.byteLength; i++) {
          controller.enqueue(full.subarray(i, i + 1));
        }
        controller.close();
      },
    });
    const reader = new BufferedStreamReader(stream.getReader());
    const head = await reader.readWtHttpResponseHead();
    expect(head).toEqual({
      status: 200,
      mode: 0,
      headers: { "content-type": "application/json" },
    });
    const c1 = await reader.readFramedChunk(1024);
    const c2 = await reader.readFramedChunk(1024);
    const eof = await reader.readFramedChunk(1024);
    expect(new TextDecoder().decode(c1!)).toBe("abc");
    expect(new TextDecoder().decode(c2!)).toBe("def");
    expect(eof).toBeNull();
  });
});

describe("BrowserWebTransportManager", () => {
  const WT_HASH = "e".repeat(64);
  const NATIVE_HASH = "a".repeat(64);

  it("connects with serverCertificateHashes, records ping telemetry, and rejects missing hash or timeout", async () => {
    const instances: Array<FakeWebTransport> = [];
    const ctor: WebTransportConstructorLike = class extends FakeWebTransport {
      constructor(url: string, options?: WebTransportOptionsLike) {
        super(url, options, {
          handler: (ctx) => {
            if (ctx.requestBytes[0] === STREAM_KIND_WT_PING) {
              const ts = Number(new DataView(ctx.requestBytes.buffer, 1, 8).getBigUint64(0, false));
              ctx.enqueueResponse(
                makePingReplyBytes({
                  clientTsMs: ts,
                  rttUs: 18_400,
                  lostPackets: 2,
                  sentPackets: 100,
                }),
              );
              ctx.closeResponse();
            }
          },
        });
        instances.push(this);
      }
    };

    const manager = new BrowserWebTransportManager({
      webTransportCtor: ctor,
      isSecureContext: () => true,
      pingIntervalMs: 0,
      historySampleIntervalMs: 0,
    });

    expect(manager.isSupported()).toBe(true);
    expect(
      await manager.ensureSession({
        remoteHost: "papa.example.ts.net",
        quicPort: 3773,
        fingerprintSha256: NATIVE_HASH,
        originHttpBaseUrl: "https://papa.example.ts.net",
      }),
    ).toBeNull();

    const ensured = await manager.ensureSession({
      remoteHost: "papa.example.ts.net",
      quicPort: 3773,
      fingerprintSha256: NATIVE_HASH,
      webTransportFingerprintSha256: WT_HASH,
      originHttpBaseUrl: "https://papa.example.ts.net",
    });

    expect(ensured).toEqual({
      tunnelKey: `wt:papa.example.ts.net:3773:${WT_HASH}`,
      localHttpBaseUrl: "https://papa.example.ts.net",
      localWsBaseUrl: "wss://papa.example.ts.net/",
      negotiatedAlpn: WEBTRANSPORT_ALPN,
      quicRpcStreams: true,
      quicChannelPool: true,
    });
    expect(instances).toHaveLength(1);
    expect(instances[0]!.url).toBe("https://papa.example.ts.net:3773/t3-wt");
    expect(instances[0]!.options?.serverCertificateHashes?.[0]?.algorithm).toBe("sha-256");

    const statuses = manager.getTunnelStatuses({ includeHistory: true });
    expect(statuses).toHaveLength(1);
    expect(statuses[0]!.connected).toBe(true);
    expect(statuses[0]!.negotiatedAlpn).toBe("h3");
    expect(statuses[0]!.rttMs).toBeCloseTo(18.4, 1);
    expect(statuses[0]!.quicLossRate).toBeCloseTo(0.02, 4);
    expect(statuses[0]!.history5m?.length).toBe(1);

    // Timeout cleans up wt.close() cleanly.
    const hangingInstances: Array<FakeWebTransport> = [];
    const hangingManager = new BrowserWebTransportManager({
      webTransportCtor: class extends FakeWebTransport {
        constructor(url: string, options?: WebTransportOptionsLike) {
          super(url, options, { autoReady: false, handler: () => {} });
          hangingInstances.push(this);
        }
      },
      isSecureContext: () => true,
      connectTimeoutMs: 25,
      pingIntervalMs: 0,
      historySampleIntervalMs: 0,
    });
    const timedOut = await hangingManager.ensureSession({
      remoteHost: "dead.example.ts.net",
      quicPort: 3773,
      fingerprintSha256: NATIVE_HASH,
      webTransportFingerprintSha256: WT_HASH,
      originHttpBaseUrl: "https://dead.example.ts.net",
    });
    expect(timedOut).toBeNull();
    expect(hangingInstances[0]!.closeCount).toBe(1);

    manager.dispose();
    hangingManager.dispose();
  });

  it.effect(
    "streams multi-chunk UTF-8 RPC responses, cancels streams, and emits tunnel_closed",
    () =>
      Effect.gen(function* () {
        let liveWt!: FakeWebTransport;
        let holdSecondStream = false;
        const manager = new BrowserWebTransportManager({
          webTransportCtor: class extends FakeWebTransport {
            constructor(url: string, options?: WebTransportOptionsLike) {
              super(url, options, {
                handler: (ctx) => {
                  if (ctx.requestBytes[0] === STREAM_KIND_WT_PING) {
                    const ts = Number(
                      new DataView(ctx.requestBytes.buffer, 1, 8).getBigUint64(0, false),
                    );
                    ctx.enqueueResponse(
                      makePingReplyBytes({
                        clientTsMs: ts,
                        rttUs: 5_000,
                        lostPackets: 0,
                        sentPackets: 10,
                      }),
                    );
                    ctx.closeResponse();
                    return;
                  }
                  if (ctx.requestBytes[0] === STREAM_KIND_RPC_STREAM) {
                    if (holdSecondStream) {
                      // Keep stream open to test closeStream cancellation.
                      const head = makeRpcResponseBytes(
                        200,
                        { "content-type": "application/ndjson" },
                        [],
                      );
                      ctx.enqueueResponse(head.subarray(0, head.byteLength - 4));
                      return;
                    }
                    // Split a 4-byte UTF-8 emoji across two framed chunks.
                    const emojiBytes = new TextEncoder().encode('{"text":"🚀"}\n');
                    const split = emojiBytes.indexOf(0xf0) + 2;
                    ctx.enqueueResponse(
                      makeRpcResponseBytes(200, { "content-type": "application/ndjson" }, [
                        emojiBytes.subarray(0, split),
                        emojiBytes.subarray(split),
                      ]),
                    );
                    ctx.closeResponse();
                  }
                },
              });
              liveWt = this;
            }
          },
          isSecureContext: () => true,
          pingIntervalMs: 0,
          historySampleIntervalMs: 0,
        });

        const ensured = yield* Effect.promise(() =>
          manager.ensureSession({
            remoteHost: "papa.example.ts.net",
            quicPort: 3773,
            fingerprintSha256: NATIVE_HASH,
            webTransportFingerprintSha256: WT_HASH,
            originHttpBaseUrl: "https://papa.example.ts.net",
          }),
        );
        expect(ensured).not.toBeNull();

        const rpc = manager.createRpcTransport();
        const events: Array<QuicRpcStreamEvent> = [];
        const stream1Ended = yield* Deferred.make<void>();
        const stream2Opened = yield* Deferred.make<void>();
        const tunnelClosed = yield* Deferred.make<void>();
        let streamId1 = -1;
        let streamId2 = -1;
        const unsubscribe = rpc.subscribeEvents((event) => {
          events.push(event);
          if (event.kind === "end" && event.streamId === streamId1) {
            Deferred.doneUnsafe(stream1Ended, Exit.void);
          }
          if (event.kind === "open" && event.streamId === streamId2) {
            Deferred.doneUnsafe(stream2Opened, Exit.void);
          }
          if (event.kind === "tunnel_closed" && event.tunnelKey === ensured!.tunnelKey) {
            Deferred.doneUnsafe(tunnelClosed, Exit.void);
          }
        });

        streamId1 = yield* rpc.openStream({
          tunnelKey: ensured!.tunnelKey!,
          lane: "rpc-actions",
          path: "/api/rpc/quic",
          headers: { "x-t3-rpc-ticket": "ticket-1" },
          body: '{"_tag":"Request"}\n',
        });

        yield* Deferred.await(stream1Ended);
        const joinedData = events
          .filter(
            (ev): ev is Extract<QuicRpcStreamEvent, { readonly kind: "data" }> =>
              ev.kind === "data" && ev.streamId === streamId1,
          )
          .map((ev) => ev.data)
          .join("");
        expect(joinedData).toBe('{"text":"🚀"}\n');

        holdSecondStream = true;
        streamId2 = yield* rpc.openStream({
          tunnelKey: ensured!.tunnelKey!,
          lane: "rpc-thread",
          path: "/api/rpc/quic",
          headers: {},
          body: '{"_tag":"Request"}\n',
        });
        yield* Deferred.await(stream2Opened);
        expect(manager.getTunnelStatuses()[0]!.rpcLaneActiveStreams?.[3]).toBe(1);

        yield* rpc.closeStream(streamId2);
        expect(manager.getTunnelStatuses()[0]!.rpcLaneActiveStreams?.[3]).toBe(0);
        expect(liveWt.streamsCancelled.length).toBeGreaterThanOrEqual(1);

        liveWt.triggerClosed(new Error("udp path dropped"));
        yield* Deferred.await(tunnelClosed);
        expect(manager.getTunnelStatuses()[0]!.connected).toBe(false);

        unsubscribe();
        manager.dispose();
      }),
  );

  it("routes HTTP fetch over WT, caches cookie tickets, safely falls back on pre-header errors, and never double-submits POST", async () => {
    let nowMs = 1_000_000;
    let ticketMints = 0;
    let baseFetchCalls: Array<string> = [];
    let failStreamMode: "none" | "create" | "after-write" = "none";
    const receivedWtHeaders: Array<Record<string, string>> = [];

    const baseFetch: typeof globalThis.fetch = async (input) => {
      const url =
        typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      baseFetchCalls.push(url);
      if (url.endsWith("/api/auth/websocket-ticket/rpc")) {
        ticketMints += 1;
        return new Response(
          JSON.stringify({
            ticket: `cookie-ticket-${ticketMints}`,
            expiresAt: DateTime.formatIso(DateTime.makeUnsafe(nowMs + 300_000)),
          }),
          { status: 200, headers: { "content-type": "application/json" } },
        );
      }
      return new Response(`fallback:${url}`, { status: 200 });
    };

    const manager = new BrowserWebTransportManager({
      webTransportCtor: class extends FakeWebTransport {
        constructor(url: string, options?: WebTransportOptionsLike) {
          super(url, options, {
            createStreamError: (idx) =>
              idx > 0 && failStreamMode === "create" ? new Error("stream open failed") : null,
            handler: (ctx) => {
              if (ctx.requestBytes[0] === STREAM_KIND_WT_PING) {
                const ts = Number(
                  new DataView(ctx.requestBytes.buffer, 1, 8).getBigUint64(0, false),
                );
                ctx.enqueueResponse(
                  makePingReplyBytes({
                    clientTsMs: ts,
                    rttUs: 8_000,
                    lostPackets: 0,
                    sentPackets: 20,
                  }),
                );
                ctx.closeResponse();
                return;
              }
              if (ctx.requestBytes[0] === STREAM_KIND_WT_HTTP) {
                if (failStreamMode === "after-write") {
                  ctx.errorResponse(new Error("reset mid-request"));
                  return;
                }
                const view = new DataView(
                  ctx.requestBytes.buffer,
                  ctx.requestBytes.byteOffset,
                  ctx.requestBytes.byteLength,
                );
                const metaLen = view.getUint32(2, false);
                const meta = JSON.parse(
                  new TextDecoder().decode(ctx.requestBytes.subarray(6, 6 + metaLen)),
                ) as { method: string; path: string; headers: Record<string, string> };
                receivedWtHeaders.push(meta.headers);
                const bodyLen = view.getUint32(6 + metaLen, false);
                const reqBody = ctx.requestBytes.subarray(10 + metaLen, 10 + metaLen + bodyLen);
                if (meta.path === "/api/no-content") {
                  ctx.enqueueResponse(makeWtHttpResponseBytes(204, {}, []));
                  ctx.closeResponse();
                  return;
                }
                ctx.enqueueResponse(
                  makeWtHttpResponseBytes(
                    200,
                    { "content-type": "text/plain", "transfer-encoding": "chunked" },
                    [new TextEncoder().encode(`wt:${meta.method}:${meta.path}:`), reqBody],
                  ),
                );
                ctx.closeResponse();
              }
            },
          });
        }
      },
      isSecureContext: () => true,
      baseFetch,
      now: () => nowMs,
      pingIntervalMs: 0,
      historySampleIntervalMs: 0,
    });

    await manager.ensureSession({
      remoteHost: "papa.example.ts.net",
      quicPort: 3773,
      fingerprintSha256: NATIVE_HASH,
      webTransportFingerprintSha256: WT_HASH,
      originHttpBaseUrl: "https://papa.example.ts.net",
    });

    const wtFetch = manager.createFetch(baseFetch);

    // 1. Cookie-authenticated GET mints & caches x-t3-rpc-ticket across concurrent requests.
    const [r1, r2] = await Promise.all([
      wtFetch("https://papa.example.ts.net/api/orchestration/shell", { credentials: "include" }),
      wtFetch("https://papa.example.ts.net/api/no-content", { credentials: "include" }),
    ]);
    expect(await r1.text()).toBe("wt:GET:/api/orchestration/shell:");
    expect(r2.status).toBe(204);
    expect(ticketMints).toBe(1);
    expect(receivedWtHeaders[0]?.[QUIC_RPC_TICKET_HEADER]).toBe("cookie-ticket-1");

    // Advance time within 60s of expiry -> refreshes ticket.
    nowMs += 250_000;
    const r3 = await wtFetch("https://papa.example.ts.net/api/echo", {
      method: "POST",
      credentials: "include",
      body: "hello",
    });
    expect(await r3.text()).toBe("wt:POST:/api/echo:hello");
    expect(ticketMints).toBe(2);

    // 2. Exclusions bypass WebTransport directly to baseFetch.
    baseFetchCalls = [];
    await wtFetch("https://papa.example.ts.net/api/auth/session");
    await wtFetch("https://papa.example.ts.net/.well-known/t3/environment");
    await wtFetch("https://papa.example.ts.net/api/echo", { mode: "no-cors" });
    manager.setDisabledClasses(["bulk-file"]);
    await wtFetch("https://papa.example.ts.net/api/assets/logo.png");
    expect(baseFetchCalls).toEqual([
      "https://papa.example.ts.net/api/auth/session",
      "https://papa.example.ts.net/.well-known/t3/environment",
      "https://papa.example.ts.net/api/echo",
      "https://papa.example.ts.net/api/assets/logo.png",
    ]);

    // 3. Pre-write failure on POST safely falls back to baseFetch.
    failStreamMode = "create";
    baseFetchCalls = [];
    const preWritePost = await wtFetch("https://papa.example.ts.net/api/submit", {
      method: "POST",
      headers: { authorization: "Bearer tok" },
      body: "payload",
    });
    expect(await preWritePost.text()).toBe("fallback:https://papa.example.ts.net/api/submit");
    expect(baseFetchCalls).toEqual(["https://papa.example.ts.net/api/submit"]);

    // 4. Post-write failure before headers: GET falls back safely, POST NEVER double-submits!
    failStreamMode = "after-write";
    baseFetchCalls = [];
    const afterWriteGet = await wtFetch("https://papa.example.ts.net/api/read", {
      headers: { authorization: "Bearer tok" },
    });
    expect(await afterWriteGet.text()).toBe("fallback:https://papa.example.ts.net/api/read");
    expect(baseFetchCalls).toEqual(["https://papa.example.ts.net/api/read"]);

    baseFetchCalls = [];
    await expect(
      wtFetch("https://papa.example.ts.net/api/submit", {
        method: "POST",
        headers: { authorization: "Bearer tok" },
        body: "non-idempotent",
      }),
    ).rejects.toThrow("reset mid-request");
    expect(baseFetchCalls).toEqual([]);
    expect(manager.getTunnelStatuses()[0]!.directFallbackConnections).toBe(2);

    manager.dispose();
  });

  it("completes HTTP response even when peer emits STOP_SENDING on writer.close()", async () => {
    const baseFetch: typeof globalThis.fetch = async () => {
      throw new Error("should not fall back to baseFetch");
    };
    const manager = new BrowserWebTransportManager({
      webTransportCtor: class implements WebTransportLike {
        readonly ready = Promise.resolve();
        readonly closed = new Promise<void>(() => {});
        close(): void {}
        async createBidirectionalStream(): Promise<WebTransportBidirectionalStreamLike> {
          let respCtrl!: ReadableStreamDefaultController<Uint8Array>;
          const readable = new ReadableStream<Uint8Array>({
            start: (c) => {
              respCtrl = c;
            },
          });
          const written: Array<Uint8Array> = [];
          const writable = new WritableStream<Uint8Array>({
            write: (chunk) => {
              written.push(new Uint8Array(chunk));
              const req = concatBytes(...written);
              if (req[0] === STREAM_KIND_WT_PING) {
                const ts = Number(new DataView(req.buffer, 1, 8).getBigUint64(0, false));
                respCtrl.enqueue(
                  makePingReplyBytes({
                    clientTsMs: ts,
                    rttUs: 1_000,
                    lostPackets: 0,
                    sentPackets: 4,
                  }),
                );
                respCtrl.close();
              } else if (req[0] === STREAM_KIND_WT_HTTP) {
                respCtrl.enqueue(
                  makeWtHttpResponseBytes(200, { "content-type": "text/plain" }, [
                    new TextEncoder().encode("fast-reply-ok"),
                  ]),
                );
                respCtrl.close();
              }
            },
            close: () => {
              throw new Error("WebTransportError: Received STOP_SENDING.");
            },
          });
          return { readable, writable };
        }
      },
      isSecureContext: () => true,
      baseFetch,
      pingIntervalMs: 0,
      historySampleIntervalMs: 0,
    });

    const ensured = await manager.ensureSession({
      remoteHost: "papa.example.ts.net",
      quicPort: 3773,
      fingerprintSha256: NATIVE_HASH,
      webTransportFingerprintSha256: WT_HASH,
      originHttpBaseUrl: "https://papa.example.ts.net",
    });
    expect(ensured).not.toBeNull();
    const wtFetch = manager.createFetch(baseFetch);
    const resp = await wtFetch("https://papa.example.ts.net/api/fast", {
      headers: { authorization: "Bearer tok" },
    });
    expect(resp.status).toBe(200);
    expect(await resp.text()).toBe("fast-reply-ok");
    expect(manager.getTunnelStatuses()[0]!.directFallbackConnections).toBe(0);
    manager.dispose();
  });

  it.effect(
    "multiplexes pooled channels (0x0A) with coalesced open prefix, hot reuse, forced re-claim, cancel, and interleaved demuxing",
    () =>
      Effect.gen(function* () {
        let nowMs = 1_000;
        let bidiCreates = 0;
        const writtenChunksByStream: Array<Array<Uint8Array>> = [];
        const respControllers: Array<ReadableStreamDefaultController<Uint8Array>> = [];
        const cancelFrameWritten = yield* Deferred.make<Uint8Array>();

        const makeServerFrame = (
          frameType: number,
          msgId: number,
          payload: Uint8Array = new Uint8Array(0),
        ) => {
          const out = new Uint8Array(new ArrayBuffer(10 + payload.byteLength));
          const view = new DataView(out.buffer);
          out[0] = frameType;
          out[1] = 0;
          view.setUint32(2, msgId, false);
          view.setUint32(6, payload.byteLength, false);
          out.set(payload, 10);
          return out;
        };
        const makeRespHead = (msgId: number, status: number, headers: Record<string, string>) => {
          const hBytes = new TextEncoder().encode(JSON.stringify(headers));
          return makeServerFrame(
            0x81,
            msgId,
            concatBytes(u16be(status), u32be(hBytes.byteLength), hBytes),
          );
        };
        const makeRespChunk = (msgId: number, text: string) =>
          makeServerFrame(0x82, msgId, new TextEncoder().encode(text));
        const makeRespEnd = (msgId: number) => makeServerFrame(0x83, msgId);
        const makeRespErr = (
          msgId: number,
          errCode: number,
          httpStatus: number,
          message: string,
        ) => {
          const mBytes = new TextEncoder().encode(message);
          return makeServerFrame(
            0x84,
            msgId,
            concatBytes(new Uint8Array([errCode]), u16be(httpStatus), mBytes),
          );
        };

        // Sanity-check standalone binary codec exports
        expect(Array.from(encodeChannelPoolOpenPrefix(32))).toEqual([
          STREAM_KIND_CHANNEL_POOL,
          0x01,
          0x00,
          0x20,
        ]);
        const cancelBytes = encodeChannelCancelFrame(9);
        expect(cancelBytes[0]).toBe(0x02);
        expect(new DataView(cancelBytes.buffer).getUint32(2, false)).toBe(9);
        const reqBytes = encodeChannelReqFrame({
          msgId: 1,
          channel: {
            channelId: 32,
            scope: "chat",
            purpose: "control",
            threadId: "t-1",
            claim: true,
            priority: 115,
          },
          claim: true,
          path: "/api/rpc/quic",
          headers: {},
          body: "{}",
        });
        expect(reqBytes[0]).toBe(0x01);
        expect(reqBytes[1]).toBe(0x01);
        const parsedErr = decodeChannelRespFrame(
          0x84,
          7,
          concatBytes(new Uint8Array([0x02]), u16be(0), new TextEncoder().encode("expired")),
        );
        expect(parsedErr).toEqual({
          kind: "error",
          msgId: 7,
          errCode: 0x02,
          httpStatus: 0,
          message: "expired",
        });

        const manager = new BrowserWebTransportManager({
          webTransportCtor: class implements WebTransportLike {
            readonly ready = Promise.resolve();
            readonly closed = new Promise<void>(() => {});
            close(): void {}
            async createBidirectionalStream(): Promise<WebTransportBidirectionalStreamLike> {
              const streamIdx = bidiCreates++;
              const chunks: Array<Uint8Array> = [];
              writtenChunksByStream.push(chunks);
              let respCtrl!: ReadableStreamDefaultController<Uint8Array>;
              const readable = new ReadableStream<Uint8Array>({
                start: (c) => {
                  respCtrl = c;
                  respControllers.push(c);
                },
              });
              const writable = new WritableStream<Uint8Array>({
                write: (chunk) => {
                  const copy = new Uint8Array(chunk);
                  chunks.push(copy);
                  if (copy[0] === 0x02) {
                    Deferred.doneUnsafe(cancelFrameWritten, Exit.succeed(copy));
                  }
                  if (copy[0] === STREAM_KIND_WT_PING) {
                    const ts = Number(new DataView(copy.buffer, 1, 8).getBigUint64(0, false));
                    respCtrl.enqueue(
                      makePingReplyBytes({
                        clientTsMs: ts,
                        rttUs: 2_000,
                        lostPackets: 0,
                        sentPackets: 4,
                      }),
                    );
                    respCtrl.close();
                  }
                },
              });
              void streamIdx;
              return { readable, writable };
            }
          },
          isSecureContext: () => true,
          now: () => nowMs,
          pingIntervalMs: 0,
          historySampleIntervalMs: 0,
        });

        const ensured = yield* Effect.promise(() =>
          manager.ensureSession({
            remoteHost: "papa.example.ts.net",
            quicPort: 3773,
            fingerprintSha256: NATIVE_HASH,
            webTransportFingerprintSha256: WT_HASH,
            originHttpBaseUrl: "https://papa.example.ts.net",
          }),
        );
        expect(ensured?.quicChannelPool).toBe(true);

        const rpc = manager.createRpcTransport();
        const receivedByStream = new Map<number, Array<QuicRpcStreamEvent>>();
        const ended1 = yield* Deferred.make<void>();
        const ended2 = yield* Deferred.make<void>();
        const err3 =
          yield* Deferred.make<Extract<QuicRpcStreamEvent, { readonly kind: "error" }>>();
        let sid1 = -1;
        let sid2 = -1;
        let sid3 = -1;
        const unsubscribe = rpc.subscribeEvents((ev) => {
          if (ev.kind === "tunnel_closed") return;
          const list = receivedByStream.get(ev.streamId) ?? [];
          list.push(ev);
          receivedByStream.set(ev.streamId, list);
          if (ev.kind === "end" && ev.streamId === sid1) Deferred.doneUnsafe(ended1, Exit.void);
          if (ev.kind === "end" && ev.streamId === sid2) Deferred.doneUnsafe(ended2, Exit.void);
          if (ev.kind === "error" && ev.streamId === sid3)
            Deferred.doneUnsafe(err3, Exit.succeed(ev));
        });

        // 1. First write on channel 32 coalesces [0x0A, 0x01, 0x00, 0x20] + FRAME_REQ(FLAG_CLAIM=1)
        sid1 = yield* rpc.openStream({
          tunnelKey: ensured!.tunnelKey!,
          lane: "rpc-actions",
          path: "/api/rpc/quic",
          headers: {},
          body: "req1",
          channel: {
            channelId: 32,
            scope: "chat",
            purpose: "control",
            threadId: "t-1",
            claim: false, // Even if caller passes false, fresh open MUST force FLAG_CLAIM = 1
            priority: 115,
          },
        });
        expect(bidiCreates).toBe(2); // 1 ping + 1 pooled bidi stream
        const poolWrites = writtenChunksByStream[1]!;
        expect(poolWrites).toHaveLength(1);
        expect(Array.from(poolWrites[0]!.subarray(0, 4))).toEqual([0x0a, 0x01, 0x00, 0x20]);
        expect(poolWrites[0]![4]).toBe(0x01); // FRAME_REQ
        expect(poolWrites[0]![5]).toBe(0x01); // FLAG_CLAIM forced on open

        // 2. Concurrent second request on SAME channel 32 with SAME affiliation omits FLAG_CLAIM
        sid2 = yield* rpc.openStream({
          tunnelKey: ensured!.tunnelKey!,
          lane: "rpc-actions",
          path: "/api/rpc/quic",
          headers: {},
          body: "req2",
          channel: {
            channelId: 32,
            scope: "chat",
            purpose: "control",
            threadId: "t-1",
            claim: false,
            priority: 115,
          },
        });
        expect(bidiCreates).toBe(2); // Still 1 pooled bidi stream
        expect(poolWrites[1]![0]).toBe(0x01); // FRAME_REQ
        expect(poolWrites[1]![1]).toBe(0x00); // FLAG_CLAIM omitted on hot reuse

        // Interleave RESP_HEAD / RESP_CHUNK / RESP_END across msg_id 1 and 2 on the same stream!
        const poolCtrl = respControllers[1]!;
        poolCtrl.enqueue(makeRespHead(1, 200, {}));
        poolCtrl.enqueue(makeRespHead(2, 200, {}));
        poolCtrl.enqueue(makeRespChunk(2, "two-a"));
        poolCtrl.enqueue(makeRespChunk(1, "one-a"));
        poolCtrl.enqueue(makeRespChunk(2, "-b"));
        poolCtrl.enqueue(makeRespEnd(2));
        poolCtrl.enqueue(makeRespChunk(1, "-b"));
        poolCtrl.enqueue(makeRespEnd(1));

        yield* Deferred.await(ended1);
        yield* Deferred.await(ended2);

        const textFor = (sid: number) =>
          (receivedByStream.get(sid) ?? [])
            .filter(
              (ev): ev is Extract<QuicRpcStreamEvent, { readonly kind: "data" }> =>
                ev.kind === "data",
            )
            .map((ev) => ev.data)
            .join("");
        expect(textFor(sid1)).toBe("one-a-b");
        expect(textFor(sid2)).toBe("two-a-b");

        // 3. After >= 25s idle, writer forces FLAG_CLAIM = 1 even if caller passed claim: false
        nowMs += 26_000;
        sid3 = yield* rpc.openStream({
          tunnelKey: ensured!.tunnelKey!,
          lane: "rpc-actions",
          path: "/api/rpc/quic",
          headers: {},
          body: "req3",
          channel: {
            channelId: 32,
            scope: "chat",
            purpose: "control",
            threadId: "t-1",
            claim: false,
            priority: 115,
          },
        });
        expect(poolWrites[2]![0]).toBe(0x01);
        expect(poolWrites[2]![1]).toBe(0x01); // FLAG_CLAIM forced after 25s

        // Server returns ERR_CHANNEL_UNAFFILIATED -> emits reclaimRequired: true
        poolCtrl.enqueue(makeRespErr(3, 0x02, 0, "expired"));
        const errEvent = yield* Deferred.await(err3);
        expect(errEvent.reclaimRequired).toBe(true);

        // 4. closeStream sends FRAME_CANCEL without closing the pooled bidi stream
        const sid4 = yield* rpc.openStream({
          tunnelKey: ensured!.tunnelKey!,
          lane: "rpc-actions",
          path: "/api/rpc/quic",
          headers: {},
          body: "req4",
          channel: {
            channelId: 32,
            scope: "chat",
            purpose: "control",
            threadId: "t-1",
            claim: true,
            priority: 115,
          },
        });
        yield* rpc.closeStream(sid4);
        const cancelFrame = yield* Deferred.await(cancelFrameWritten);
        expect(cancelFrame[0]).toBe(0x02); // FRAME_CANCEL
        expect(new DataView(cancelFrame.buffer, cancelFrame.byteOffset).getUint32(2, false)).toBe(
          4,
        );

        unsubscribe();
        manager.dispose();
      }),
  );

  it.effect(
    "reopens a dead pooled channel with fresh streamIds and emits no stale error for uncommitted writes",
    () =>
      Effect.gen(function* () {
        let bidiCreates = 0;
        let failSecondWriteOnFirstPool = false;
        const respControllers: Array<ReadableStreamDefaultController<Uint8Array>> = [];

        const makeServerFrame = (
          frameType: number,
          msgId: number,
          payload: Uint8Array = new Uint8Array(0),
        ) => {
          const out = new Uint8Array(new ArrayBuffer(10 + payload.byteLength));
          const view = new DataView(out.buffer);
          out[0] = frameType;
          out[1] = 0;
          view.setUint32(2, msgId, false);
          view.setUint32(6, payload.byteLength, false);
          out.set(payload, 10);
          return out;
        };

        const manager = new BrowserWebTransportManager({
          webTransportCtor: class implements WebTransportLike {
            readonly ready = Promise.resolve();
            readonly closed = new Promise<void>(() => {});
            close(): void {}
            async createBidirectionalStream(): Promise<WebTransportBidirectionalStreamLike> {
              const streamIdx = bidiCreates++;
              let writeCount = 0;
              let respCtrl!: ReadableStreamDefaultController<Uint8Array>;
              const readable = new ReadableStream<Uint8Array>({
                start: (c) => {
                  respCtrl = c;
                  respControllers.push(c);
                },
              });
              const writable = new WritableStream<Uint8Array>({
                write: (chunk) => {
                  writeCount += 1;
                  const copy = new Uint8Array(chunk);
                  if (copy[0] === STREAM_KIND_WT_PING) {
                    const ts = Number(new DataView(copy.buffer, 1, 8).getBigUint64(0, false));
                    respCtrl.enqueue(
                      makePingReplyBytes({
                        clientTsMs: ts,
                        rttUs: 2_000,
                        lostPackets: 0,
                        sentPackets: 4,
                      }),
                    );
                    respCtrl.close();
                    return;
                  }
                  if (streamIdx === 1 && writeCount >= 2 && failSecondWriteOnFirstPool) {
                    throw new Error("cached pooled stream reset");
                  }
                },
              });
              return { readable, writable };
            }
          },
          isSecureContext: () => true,
          pingIntervalMs: 0,
          historySampleIntervalMs: 0,
        });

        const ensured = yield* Effect.promise(() =>
          manager.ensureSession({
            remoteHost: "papa.example.ts.net",
            quicPort: 3773,
            fingerprintSha256: NATIVE_HASH,
            webTransportFingerprintSha256: WT_HASH,
            originHttpBaseUrl: "https://papa.example.ts.net",
          }),
        );
        expect(ensured?.quicChannelPool).toBe(true);

        const rpc = manager.createRpcTransport();
        const errorEvents: Array<QuicRpcStreamEvent> = [];
        const dataByStream = new Map<number, string>();
        const endedStreams = new Set<number>();
        const firstEnded = yield* Deferred.make<void>();
        const allRecovered = yield* Deferred.make<void>();
        const targetRecoveredIds = new Set<number>();

        const unsubscribe = rpc.subscribeEvents((ev) => {
          if (ev.kind === "error") {
            errorEvents.push(ev);
          } else if (ev.kind === "data") {
            dataByStream.set(ev.streamId, (dataByStream.get(ev.streamId) ?? "") + ev.data);
          } else if (ev.kind === "end") {
            endedStreams.add(ev.streamId);
            if (endedStreams.size === 1) {
              Deferred.doneUnsafe(firstEnded, Exit.void);
            }
            if (
              targetRecoveredIds.size === 2 &&
              Array.from(targetRecoveredIds).every((id) => endedStreams.has(id))
            ) {
              Deferred.doneUnsafe(allRecovered, Exit.void);
            }
          }
        });

        const dispatch = {
          channelId: 32,
          scope: "chat" as const,
          purpose: "control" as const,
          threadId: "t-dead",
          claim: true,
          priority: 115,
        };

        // 1. Open and finish req 1 on pooled stream 1.
        const sid1 = yield* rpc.openStream({
          tunnelKey: ensured!.tunnelKey!,
          lane: "rpc-actions",
          path: "/api/rpc/quic",
          headers: {},
          body: "first",
          channel: dispatch,
        });
        const hBytes = new TextEncoder().encode("{}");
        respControllers[1]!.enqueue(
          makeServerFrame(0x81, 1, concatBytes(u16be(200), u32be(hBytes.byteLength), hBytes)),
        );
        respControllers[1]!.enqueue(makeServerFrame(0x83, 1));
        yield* Deferred.await(firstEnded);

        // 2. Make subsequent writes on stream 1 fail and fire 2 concurrent requests on channel 32.
        failSecondWriteOnFirstPool = true;
        const [sid2, sid3] = yield* Effect.all(
          [
            rpc.openStream({
              tunnelKey: ensured!.tunnelKey!,
              lane: "rpc-actions",
              path: "/api/rpc/quic",
              headers: {},
              body: "retry-a",
              channel: { ...dispatch, claim: false },
            }),
            rpc.openStream({
              tunnelKey: ensured!.tunnelKey!,
              lane: "rpc-actions",
              path: "/api/rpc/quic",
              headers: {},
              body: "retry-b",
              channel: { ...dispatch, claim: false },
            }),
          ],
          { concurrency: "unbounded" },
        );

        // Replacement stream opened (ping=0, dead pool=1, replacement pool=2) with fresh streamIds.
        expect(bidiCreates).toBe(3);
        expect(sid2).toBeGreaterThan(sid1 + 1);
        expect(sid3).not.toBe(sid2);
        expect(errorEvents).toEqual([]);

        targetRecoveredIds.add(sid2);
        targetRecoveredIds.add(sid3);
        const replacementCtrl = respControllers[2]!;
        replacementCtrl.enqueue(
          makeServerFrame(0x81, 1, concatBytes(u16be(200), u32be(hBytes.byteLength), hBytes)),
        );
        replacementCtrl.enqueue(makeServerFrame(0x82, 1, new TextEncoder().encode("ok-a")));
        replacementCtrl.enqueue(makeServerFrame(0x83, 1));
        replacementCtrl.enqueue(
          makeServerFrame(0x81, 2, concatBytes(u16be(200), u32be(hBytes.byteLength), hBytes)),
        );
        replacementCtrl.enqueue(makeServerFrame(0x82, 2, new TextEncoder().encode("ok-b")));
        replacementCtrl.enqueue(makeServerFrame(0x83, 2));

        yield* Deferred.await(allRecovered);
        expect(errorEvents).toEqual([]);
        expect(new Set([dataByStream.get(sid2), dataByStream.get(sid3)])).toEqual(
          new Set(["ok-a", "ok-b"]),
        );

        unsubscribe();
        manager.dispose();
      }),
  );
});
