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
  decodeWtPingResponse,
  encodeRpcStreamRequest,
  encodeWtHttpRequest,
  encodeWtPingRequest,
  formatHostForUrl,
  parseSha256Hex,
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
});
