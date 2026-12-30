// oxlint-disable effecttsgo/global-fetch, effecttsgo/global-timers, effecttsgo/global-date -- This browser WebTransport engine runs outside an Effect runtime.
import {
  type DesktopQuicTelemetrySample,
  type DesktopQuicTunnelStatus,
  QUIC_CHANNEL_PROACTIVE_CLAIM_MS,
  QUIC_RPC_LANES,
  QUIC_RPC_TICKET_HEADER,
  type QuicChannelDispatch,
  type QuicChatChannelPurpose,
  type QuicGlobalChannelPurpose,
  type QuicRpcLane,
  type QuicRpcStreamEvent,
  type QuicRpcStreamOpenRequest,
  type QuicTransportClass,
  T3_TRANSPORT_CLASS_HEADER,
  WEBTRANSPORT_ALPN,
  WEBTRANSPORT_PATH,
} from "@t3tools/contracts/quicTransport";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

import * as ClientCapabilities from "../platform/capabilities.ts";
import type { PinnedQuicTunnelEnsureInput, PinnedQuicTunnelEnsureResult } from "./quicGateway.ts";
import { FAST_SAMPLE_INTERVAL_MS } from "./quicTelemetry.ts";

export const STREAM_KIND_RPC_STREAM = 0x07 as const;
export const STREAM_KIND_WT_HTTP = 0x08 as const;
export const STREAM_KIND_WT_PING = 0x09 as const;
export const STREAM_KIND_CHANNEL_POOL = 0x0a as const;

const CHANNEL_POOL_VERSION = 0x01;
const CHANNEL_FRAME_HEADER_BYTES = 10;
const CHANNEL_FRAME_REQ = 0x01;
const CHANNEL_FRAME_CANCEL = 0x02;
const CHANNEL_RESP_HEAD = 0x81;
const CHANNEL_RESP_CHUNK = 0x82;
const CHANNEL_RESP_END = 0x83;
const CHANNEL_RESP_ERR = 0x84;
const CHANNEL_FLAG_CLAIM = 0x01;
const CHANNEL_ERR_UNAFFILIATED = 0x02;
const MAX_CHANNEL_FRAME_BYTES = 16 * 1024 * 1024 + 64 * 1024 + 512;

const GLOBAL_PURPOSE_WIRE_BYTES: Readonly<Record<QuicGlobalChannelPurpose, number>> = {
  control: 0,
  config: 1,
  shell: 2,
  reads: 3,
  telemetry: 4,
};

const CHAT_PURPOSE_WIRE_BYTES: Readonly<Record<QuicChatChannelPurpose, number>> = {
  control: 0,
  stream: 1,
  ports: 2,
  history: 3,
};

const WT_HTTP_RESPONSE_MODE_RAW = 0x00;
const MAX_WT_META_BYTES = 64 * 1024;
const MAX_WT_HTTP_BODY_BYTES = 32 * 1024 * 1024;
const MAX_RPC_CHUNK_BYTES = 16 * 1024 * 1024;
const MAX_WT_HTTP_CHUNK_BYTES = 64 * 1024 * 1024;
const WT_PING_RESPONSE_BYTES = 28;
const DEFAULT_CONNECT_TIMEOUT_MS = 3_000;
const DEFAULT_PING_INTERVAL_MS = 10_000;
const NETWORK_CHANGE_PING_TIMEOUT_MS = 2_000;
const COOKIE_TICKET_REFRESH_SKEW_MS = 60_000;
const COOKIE_TICKET_DEFAULT_TTL_MS = 5 * 60_000;
const HISTORY_5M_MAX_SAMPLES = 150;
const HISTORY_1H_MAX_SAMPLES = 120;
const SLOW_ROLLUP_BATCH_SIZE = 15;

const ALLOWED_WT_HTTP_METHODS = new Set([
  "GET",
  "HEAD",
  "POST",
  "PUT",
  "PATCH",
  "DELETE",
  "OPTIONS",
]);

const IDEMPOTENT_HTTP_METHODS = new Set(["GET", "HEAD", "OPTIONS"]);

const SKIP_REQUEST_HEADERS = new Set([
  "content-length",
  "transfer-encoding",
  "connection",
  "accept-encoding",
  "keep-alive",
  "upgrade",
]);

const SKIP_RESPONSE_HEADERS = new Set(["transfer-encoding", "connection", "keep-alive"]);

const NULL_BODY_STATUSES = new Set([101, 103, 204, 205, 304]);

const TRANSPORT_CLASS_WIRE_BYTES: Readonly<Record<QuicTransportClass, number>> = {
  control: 0,
  terminal: 1,
  "realtime-audio": 2,
  "realtime-media": 3,
  "preview-tunnel": 4,
  "bulk-snapshot": 5,
  "bulk-file": 6,
};

const VALID_TRANSPORT_CLASSES = new Set<string>(Object.keys(TRANSPORT_CLASS_WIRE_BYTES));

const textEncoder = new TextEncoder();

export interface WebTransportHashLike {
  readonly algorithm: string;
  readonly value: BufferSource;
}

export interface WebTransportOptionsLike {
  readonly serverCertificateHashes?: ReadonlyArray<WebTransportHashLike>;
}

export interface WebTransportBidirectionalStreamLike {
  readonly readable: ReadableStream<Uint8Array>;
  readonly writable: WritableStream<Uint8Array>;
}

export interface WebTransportLike {
  readonly ready: Promise<void>;
  readonly closed: Promise<unknown>;
  createBidirectionalStream: () => Promise<WebTransportBidirectionalStreamLike>;
  close: (closeInfo?: { readonly closeCode?: number; readonly reason?: string }) => void;
}

export type WebTransportConstructorLike = new (
  url: string,
  options?: WebTransportOptionsLike,
) => WebTransportLike;

export interface WtPingResponse {
  readonly clientTsMs: number;
  readonly rttUs: number;
  readonly lostPackets: number;
  readonly sentPackets: number;
}

export interface BrowserWebTransportManagerOptions {
  readonly webTransportCtor?: WebTransportConstructorLike | null;
  readonly isSecureContext?: () => boolean;
  readonly baseFetch?: typeof globalThis.fetch;
  readonly now?: () => number;
  readonly connectTimeoutMs?: number;
  readonly pingIntervalMs?: number;
  readonly historySampleIntervalMs?: number;
}

function unrefTimer(timer: ReturnType<typeof setInterval> | ReturnType<typeof setTimeout>): void {
  if (typeof timer === "object" && timer !== null && "unref" in timer) {
    (timer as { readonly unref?: () => void }).unref?.();
  }
}

function createAbortError(reason?: unknown): Error {
  if (reason instanceof Error) {
    return reason;
  }
  if (typeof DOMException === "function") {
    return new DOMException("The operation was aborted.", "AbortError");
  }
  const err = new Error("The operation was aborted.");
  err.name = "AbortError";
  return err;
}

export function formatHostForUrl(host: string): string {
  const trimmed = host.trim();
  if (trimmed.includes(":") && !trimmed.startsWith("[")) {
    return `[${trimmed}]`;
  }
  return trimmed;
}

export function parseSha256Hex(
  raw: string | undefined,
): { readonly hex: string; readonly bytes: Uint8Array<ArrayBuffer> } | null {
  if (raw === undefined) return null;
  let cleaned = raw.trim().toLowerCase();
  if (cleaned.startsWith("sha256:")) {
    cleaned = cleaned.slice("sha256:".length);
  }
  cleaned = cleaned.replaceAll(":", "");
  if (!/^[0-9a-f]{64}$/.test(cleaned)) {
    return null;
  }
  const buffer = new ArrayBuffer(32);
  const bytes = new Uint8Array(buffer);
  for (let i = 0; i < 32; i++) {
    bytes[i] = Number.parseInt(cleaned.slice(i * 2, i * 2 + 2), 16);
  }
  return { hex: cleaned, bytes };
}

function transportClassToWireByte(transportClass: QuicTransportClass): number {
  return TRANSPORT_CLASS_WIRE_BYTES[transportClass];
}

function rpcLaneToWireByte(lane: QuicRpcLane): number {
  const idx = QUIC_RPC_LANES.indexOf(lane);
  return idx >= 0 ? idx : 5;
}

function rpcLaneToTransportClass(lane: QuicRpcLane): QuicTransportClass {
  return lane === "rpc-terminal" ? "terminal" : "control";
}

export function classifyTransportClass(
  path: string,
  headers?: Readonly<Record<string, string>>,
): QuicTransportClass {
  if (headers !== undefined) {
    for (const [key, value] of Object.entries(headers)) {
      if (key.toLowerCase() === T3_TRANSPORT_CLASS_HEADER) {
        const normalized = value.trim().toLowerCase();
        if (VALID_TRANSPORT_CLASSES.has(normalized)) {
          return normalized as QuicTransportClass;
        }
      }
    }
  }
  const clean = path.split("?", 1)[0] ?? path;
  if (clean === "/api/terminals/ws") {
    return "terminal";
  }
  if (clean.startsWith("/api/terminals/") && clean.endsWith("/history")) {
    return "bulk-snapshot";
  }
  if (
    clean === "/api/voice/stream" ||
    clean === "/ws/voice" ||
    (clean.startsWith("/api/voice/synthesis/") && clean.endsWith("/stream"))
  ) {
    return "realtime-audio";
  }
  if (clean === "/api/preview-stream/ws") {
    return "realtime-media";
  }
  if (clean === "/api/preview-stream/download" || clean === "/api/preview-stream/upload") {
    return "bulk-file";
  }
  if (clean === "/api/preview/tunnel") {
    return "preview-tunnel";
  }
  if (
    clean.startsWith("/api/assets/") ||
    clean.startsWith("/api/attachments/upload/") ||
    clean === "/api/mobile/android/apk" ||
    clean === "/android.apk"
  ) {
    return "bulk-file";
  }
  if (
    clean === "/api/orchestration/shell" ||
    clean === "/api/pull-requests/diff" ||
    (clean.startsWith("/api/orchestration/threads/") &&
      (clean.endsWith("/bounded") ||
        clean.endsWith("/snapshot") ||
        clean.endsWith("/history") ||
        clean.endsWith("/diff") ||
        clean.endsWith("/transcript")))
  ) {
    return "bulk-snapshot";
  }
  return "control";
}

export function encodeRpcStreamRequest(input: {
  readonly lane: QuicRpcLane;
  readonly path: string;
  readonly headers: Readonly<Record<string, string>>;
  readonly body: string;
}): Uint8Array<ArrayBuffer> {
  const metaBytes = textEncoder.encode(
    JSON.stringify({ path: input.path, headers: input.headers }),
  );
  const bodyBytes = textEncoder.encode(input.body);
  const total = 1 + 1 + 4 + metaBytes.byteLength + 4 + bodyBytes.byteLength;
  const out = new Uint8Array(new ArrayBuffer(total));
  const view = new DataView(out.buffer);
  let offset = 0;
  out[offset++] = STREAM_KIND_RPC_STREAM;
  out[offset++] = rpcLaneToWireByte(input.lane);
  view.setUint32(offset, metaBytes.byteLength, false);
  offset += 4;
  out.set(metaBytes, offset);
  offset += metaBytes.byteLength;
  view.setUint32(offset, bodyBytes.byteLength, false);
  offset += 4;
  out.set(bodyBytes, offset);
  return out;
}

export function encodeWtHttpRequest(input: {
  readonly transportClass: QuicTransportClass;
  readonly method: string;
  readonly path: string;
  readonly headers: Readonly<Record<string, string>>;
  readonly body: Uint8Array;
}): Uint8Array<ArrayBuffer> {
  const metaBytes = textEncoder.encode(
    JSON.stringify({ method: input.method, path: input.path, headers: input.headers }),
  );
  const total = 1 + 1 + 4 + metaBytes.byteLength + 4 + input.body.byteLength;
  const out = new Uint8Array(new ArrayBuffer(total));
  const view = new DataView(out.buffer);
  let offset = 0;
  out[offset++] = STREAM_KIND_WT_HTTP;
  out[offset++] = transportClassToWireByte(input.transportClass);
  view.setUint32(offset, metaBytes.byteLength, false);
  offset += 4;
  out.set(metaBytes, offset);
  offset += metaBytes.byteLength;
  view.setUint32(offset, input.body.byteLength, false);
  offset += 4;
  if (input.body.byteLength > 0) {
    out.set(input.body, offset);
  }
  return out;
}

export function encodeWtPingRequest(clientTsMs: number): Uint8Array<ArrayBuffer> {
  const out = new Uint8Array(new ArrayBuffer(9));
  const view = new DataView(out.buffer);
  out[0] = STREAM_KIND_WT_PING;
  view.setBigUint64(1, BigInt(Math.max(0, Math.trunc(clientTsMs))), false);
  return out;
}

export function encodeChannelPoolOpenPrefix(channelId: number): Uint8Array<ArrayBuffer> {
  const out = new Uint8Array(new ArrayBuffer(4));
  const view = new DataView(out.buffer);
  out[0] = STREAM_KIND_CHANNEL_POOL;
  out[1] = CHANNEL_POOL_VERSION;
  view.setUint16(2, channelId & 0xffff, false);
  return out;
}

export function encodeChannelReqFrame(input: {
  readonly msgId: number;
  readonly channel: QuicChannelDispatch;
  readonly claim: boolean;
  readonly method?: string;
  readonly path: string;
  readonly headers: Readonly<Record<string, string>>;
  readonly body: string | Uint8Array;
}): Uint8Array<ArrayBuffer> {
  const metaBytes = textEncoder.encode(
    JSON.stringify({
      ...(input.method === undefined ? {} : { method: input.method }),
      path: input.path,
      headers: input.headers,
    }),
  );
  const bodyBytes = typeof input.body === "string" ? textEncoder.encode(input.body) : input.body;
  const threadIdBytes =
    input.claim && input.channel.scope === "chat"
      ? textEncoder.encode(input.channel.threadId)
      : null;
  const claimHeaderBytes = input.claim ? 4 + (threadIdBytes?.byteLength ?? 0) : 0;
  const payloadLen = claimHeaderBytes + 4 + metaBytes.byteLength + 4 + bodyBytes.byteLength;
  const out = new Uint8Array(new ArrayBuffer(CHANNEL_FRAME_HEADER_BYTES + payloadLen));
  const view = new DataView(out.buffer);
  let offset = 0;
  out[offset++] = CHANNEL_FRAME_REQ;
  out[offset++] = input.claim ? CHANNEL_FLAG_CLAIM : 0;
  view.setUint32(offset, input.msgId >>> 0, false);
  offset += 4;
  view.setUint32(offset, payloadLen >>> 0, false);
  offset += 4;

  if (input.claim) {
    if (input.channel.scope === "global") {
      out[offset++] = 0x00;
      out[offset++] = GLOBAL_PURPOSE_WIRE_BYTES[input.channel.purpose];
      view.setUint16(offset, 0, false);
      offset += 2;
    } else {
      const tidBytes = threadIdBytes!;
      out[offset++] = 0x01;
      out[offset++] = CHAT_PURPOSE_WIRE_BYTES[input.channel.purpose];
      view.setUint16(offset, tidBytes.byteLength, false);
      offset += 2;
      out.set(tidBytes, offset);
      offset += tidBytes.byteLength;
    }
  }

  view.setUint32(offset, metaBytes.byteLength, false);
  offset += 4;
  out.set(metaBytes, offset);
  offset += metaBytes.byteLength;
  view.setUint32(offset, bodyBytes.byteLength, false);
  offset += 4;
  if (bodyBytes.byteLength > 0) {
    out.set(bodyBytes, offset);
  }
  return out;
}

export function encodeChannelCancelFrame(msgId: number): Uint8Array<ArrayBuffer> {
  const out = new Uint8Array(new ArrayBuffer(CHANNEL_FRAME_HEADER_BYTES));
  const view = new DataView(out.buffer);
  out[0] = CHANNEL_FRAME_CANCEL;
  out[1] = 0;
  view.setUint32(2, msgId >>> 0, false);
  view.setUint32(6, 0, false);
  return out;
}

export type DecodedChannelRespFrame =
  | {
      readonly kind: "head";
      readonly msgId: number;
      readonly status: number;
      readonly headers: Record<string, string>;
    }
  | {
      readonly kind: "chunk";
      readonly msgId: number;
      readonly data: Uint8Array;
    }
  | {
      readonly kind: "end";
      readonly msgId: number;
    }
  | {
      readonly kind: "error";
      readonly msgId: number;
      readonly errCode: number;
      readonly httpStatus: number;
      readonly message: string;
    };

export function decodeChannelRespFrame(
  frameType: number,
  msgId: number,
  payload: Uint8Array,
): DecodedChannelRespFrame {
  switch (frameType) {
    case CHANNEL_RESP_HEAD: {
      if (payload.byteLength < 6) {
        throw new Error("Truncated pooled channel RESP_HEAD payload");
      }
      const view = new DataView(payload.buffer, payload.byteOffset, payload.byteLength);
      const status = view.getUint16(0, false);
      const headersLen = view.getUint32(2, false);
      if (headersLen > MAX_WT_META_BYTES || payload.byteLength !== 6 + headersLen) {
        throw new Error(`Invalid pooled channel RESP_HEAD headers length (${headersLen})`);
      }
      const headers = parseHeadersJson(payload.subarray(6, 6 + headersLen));
      return { kind: "head", msgId, status, headers };
    }
    case CHANNEL_RESP_CHUNK:
      return { kind: "chunk", msgId, data: payload };
    case CHANNEL_RESP_END:
      return { kind: "end", msgId };
    case CHANNEL_RESP_ERR: {
      if (payload.byteLength < 3) {
        throw new Error("Truncated pooled channel RESP_ERR payload");
      }
      const view = new DataView(payload.buffer, payload.byteOffset, payload.byteLength);
      const errCode = payload[0]!;
      const httpStatus = view.getUint16(1, false);
      const message = new TextDecoder("utf-8").decode(payload.subarray(3));
      return { kind: "error", msgId, errCode, httpStatus, message };
    }
    default:
      throw new Error(`Unknown pooled channel response frame type: 0x${frameType.toString(16)}`);
  }
}

function channelAffiliationKey(channel: QuicChannelDispatch): string {
  return channel.scope === "global"
    ? `global:${channel.purpose}`
    : `chat:${channel.purpose}:${channel.threadId}`;
}

export function decodeWtPingResponse(bytes: Uint8Array): WtPingResponse {
  if (bytes.byteLength !== WT_PING_RESPONSE_BYTES) {
    throw new Error(
      `Invalid WebTransport ping reply length: expected ${WT_PING_RESPONSE_BYTES}, got ${bytes.byteLength}`,
    );
  }
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  return {
    clientTsMs: Number(view.getBigUint64(0, false)),
    rttUs: view.getUint32(8, false),
    lostPackets: Number(view.getBigUint64(12, false)),
    sentPackets: Number(view.getBigUint64(20, false)),
  };
}

export class BufferedStreamReader {
  private readonly reader: ReadableStreamDefaultReader<Uint8Array>;
  private readonly chunks: Array<Uint8Array> = [];
  private headOffset = 0;
  private bufferedBytes = 0;
  private eof = false;

  constructor(reader: ReadableStreamDefaultReader<Uint8Array>) {
    this.reader = reader;
  }

  private async ensureBytes(needed: number): Promise<void> {
    while (this.bufferedBytes < needed) {
      if (this.eof) {
        throw new Error(
          `Unexpected EOF while reading WebTransport stream (needed ${needed} bytes)`,
        );
      }
      const { value, done } = await this.reader.read();
      if (done) {
        this.eof = true;
        if (this.bufferedBytes < needed) {
          throw new Error(
            `Unexpected EOF while reading WebTransport stream (needed ${needed} bytes)`,
          );
        }
        return;
      }
      if (value && value.byteLength > 0) {
        this.chunks.push(value);
        this.bufferedBytes += value.byteLength;
      }
    }
  }

  async readExact(length: number): Promise<Uint8Array<ArrayBuffer>> {
    if (length === 0) {
      return new Uint8Array(new ArrayBuffer(0));
    }
    await this.ensureBytes(length);
    const out = new Uint8Array(new ArrayBuffer(length));
    let written = 0;
    while (written < length) {
      const head = this.chunks[0]!;
      const available = head.byteLength - this.headOffset;
      const take = Math.min(available, length - written);
      out.set(head.subarray(this.headOffset, this.headOffset + take), written);
      written += take;
      this.headOffset += take;
      this.bufferedBytes -= take;
      if (this.headOffset >= head.byteLength) {
        this.chunks.shift();
        this.headOffset = 0;
      }
    }
    return out;
  }

  async readU8(): Promise<number> {
    const buf = await this.readExact(1);
    return buf[0]!;
  }

  async readU16Be(): Promise<number> {
    const buf = await this.readExact(2);
    return new DataView(buf.buffer, buf.byteOffset, buf.byteLength).getUint16(0, false);
  }

  async readU32Be(): Promise<number> {
    const buf = await this.readExact(4);
    return new DataView(buf.buffer, buf.byteOffset, buf.byteLength).getUint32(0, false);
  }

  async readRpcResponseHead(): Promise<{
    readonly status: number;
    readonly headers: Record<string, string>;
  }> {
    const status = await this.readU16Be();
    const headersLen = await this.readU32Be();
    if (headersLen > MAX_WT_META_BYTES) {
      throw new Error(`RPC response headers exceed limit (${headersLen} bytes)`);
    }
    const headersBytes = await this.readExact(headersLen);
    return { status, headers: parseHeadersJson(headersBytes) };
  }

  async readWtHttpResponseHead(): Promise<{
    readonly status: number;
    readonly mode: number;
    readonly headers: Record<string, string>;
  }> {
    const status = await this.readU16Be();
    const mode = await this.readU8();
    if (mode !== WT_HTTP_RESPONSE_MODE_RAW) {
      throw new Error(`Unsupported WebTransport HTTP response mode: ${mode}`);
    }
    const headersLen = await this.readU32Be();
    if (headersLen > MAX_WT_META_BYTES) {
      throw new Error(`HTTP response headers exceed limit (${headersLen} bytes)`);
    }
    const headersBytes = await this.readExact(headersLen);
    return { status, mode, headers: parseHeadersJson(headersBytes) };
  }

  async readFramedChunk(maxBytes: number): Promise<Uint8Array<ArrayBuffer> | null> {
    const len = await this.readU32Be();
    if (len === 0) {
      return null;
    }
    if (len > maxBytes) {
      throw new Error(`Framed chunk exceeds limit (${len} bytes)`);
    }
    return this.readExact(len);
  }

  async cancel(reason?: unknown): Promise<void> {
    try {
      await this.reader.cancel(reason);
    } catch {
      // Ignore already-closed reader.
    }
    try {
      this.reader.releaseLock();
    } catch {
      // Ignore already-released reader.
    }
  }
}

function parseHeadersJson(bytes: Uint8Array): Record<string, string> {
  if (bytes.byteLength === 0) return {};
  const decoded = new TextDecoder().decode(bytes);
  const parsed: unknown = JSON.parse(decoded);
  if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed)) {
    return {};
  }
  const out: Record<string, string> = {};
  for (const [key, value] of Object.entries(parsed)) {
    if (typeof value === "string") {
      out[key] = value;
    }
  }
  return out;
}

function canonicalOrigin(httpBaseUrl: string): string {
  const parsed = URL.parse(httpBaseUrl);
  return parsed !== null
    ? parsed.origin.toLowerCase()
    : httpBaseUrl.trim().replace(/\/+$/, "").toLowerCase();
}

function httpBaseUrlToWsBaseUrl(httpBaseUrl: string): string {
  const parsed = URL.parse(httpBaseUrl);
  if (parsed === null) {
    return httpBaseUrl.replace(/^https:/i, "wss:").replace(/^http:/i, "ws:");
  }
  parsed.protocol = parsed.protocol === "https:" ? "wss:" : "ws:";
  return parsed.toString();
}

function isExcludedWebTransportPath(pathname: string): boolean {
  return (
    pathname === "/api/auth" ||
    pathname.startsWith("/api/auth/") ||
    pathname === "/oauth" ||
    pathname.startsWith("/oauth/") ||
    pathname.startsWith("/.well-known/")
  );
}

function isReadableStreamLike(value: unknown): value is ReadableStream<unknown> {
  return (
    value !== null &&
    typeof value === "object" &&
    "getReader" in value &&
    typeof (value as { readonly getReader?: unknown }).getReader === "function"
  );
}

function isFormDataLike(value: unknown): value is FormData {
  return typeof FormData === "function" && value instanceof FormData;
}

function isBlobLike(value: unknown): value is Blob {
  return typeof Blob === "function" && value instanceof Blob;
}

function isUrlSearchParamsLike(value: unknown): value is URLSearchParams {
  return typeof URLSearchParams === "function" && value instanceof URLSearchParams;
}

function isRequestLike(input: RequestInfo | URL): input is Request {
  return typeof Request === "function" && input instanceof Request;
}

function mergeRequestHeaders(
  input: RequestInfo | URL,
  initHeaders?: HeadersInit,
): { readonly headers: Record<string, string>; readonly hasAuthorization: boolean } {
  const merged = new Headers();
  if (isRequestLike(input)) {
    input.headers.forEach((value, key) => {
      merged.set(key, value);
    });
  }
  if (initHeaders !== undefined) {
    const override = new Headers(initHeaders);
    override.forEach((value, key) => {
      merged.set(key, value);
    });
  }
  const out: Record<string, string> = {};
  let hasAuthorization = false;
  merged.forEach((value, key) => {
    const lower = key.toLowerCase();
    if (lower === "authorization") {
      hasAuthorization = true;
    }
    if (SKIP_REQUEST_HEADERS.has(lower)) {
      return;
    }
    out[lower] = value;
  });
  return { headers: out, hasAuthorization };
}

async function serializeFetchBody(
  body: BodyInit | null | undefined,
): Promise<{ readonly bytes: Uint8Array; readonly defaultContentType?: string } | null> {
  if (body === undefined || body === null) {
    return { bytes: new Uint8Array(0) };
  }
  if (isReadableStreamLike(body) || isFormDataLike(body)) {
    return null;
  }
  if (typeof body === "string") {
    const bytes = textEncoder.encode(body);
    return bytes.byteLength <= MAX_WT_HTTP_BODY_BYTES ? { bytes } : null;
  }
  if (body instanceof Uint8Array) {
    return body.byteLength <= MAX_WT_HTTP_BODY_BYTES ? { bytes: body } : null;
  }
  if (body instanceof ArrayBuffer) {
    return body.byteLength <= MAX_WT_HTTP_BODY_BYTES ? { bytes: new Uint8Array(body) } : null;
  }
  if (ArrayBuffer.isView(body)) {
    return body.byteLength <= MAX_WT_HTTP_BODY_BYTES
      ? { bytes: new Uint8Array(body.buffer, body.byteOffset, body.byteLength) }
      : null;
  }
  if (isUrlSearchParamsLike(body)) {
    const bytes = textEncoder.encode(body.toString());
    return bytes.byteLength <= MAX_WT_HTTP_BODY_BYTES
      ? { bytes, defaultContentType: "application/x-www-form-urlencoded;charset=UTF-8" }
      : null;
  }
  if (isBlobLike(body)) {
    if (body.size > MAX_WT_HTTP_BODY_BYTES) {
      return null;
    }
    const bytes = new Uint8Array(await body.arrayBuffer());
    return {
      bytes,
      ...(body.type ? { defaultContentType: body.type } : {}),
    };
  }
  return null;
}

function buildResponseHeaders(raw: Readonly<Record<string, string>>): Headers {
  const headers = new Headers();
  for (const [key, value] of Object.entries(raw)) {
    const lower = key.toLowerCase();
    if (SKIP_RESPONSE_HEADERS.has(lower)) continue;
    try {
      headers.set(key, value);
    } catch {
      // Ignore header entries rejected by the runtime Headers guard.
    }
  }
  return headers;
}

function defaultIsSecureContext(): boolean {
  const g = globalThis as {
    readonly isSecureContext?: unknown;
    readonly window?: { readonly isSecureContext?: unknown };
  };
  if (typeof g.window === "object" && g.window !== null) {
    return g.window.isSecureContext === true;
  }
  if (typeof g.isSecureContext === "boolean") {
    return g.isSecureContext;
  }
  return true;
}

function defaultWebTransportCtor(): WebTransportConstructorLike | null {
  const g = globalThis as { readonly WebTransport?: unknown };
  return typeof g.WebTransport === "function"
    ? (g.WebTransport as WebTransportConstructorLike)
    : null;
}

export function isBrowserWebTransportSupported(): boolean {
  return defaultWebTransportCtor() !== null && defaultIsSecureContext();
}

interface ActiveRpcStreamHandle {
  readonly tunnelKey: string;
  readonly status: SessionStatusRecord;
  readonly laneIdx: number;
  closed: boolean;
  abort: () => void;
}

interface CachedCookieTicket {
  readonly ticket: string;
  readonly expiresAtMs: number;
}

interface SessionStatusRecord {
  key: string;
  readonly originKey: string;
  readonly remoteHost: string;
  readonly quicPort: number;
  readonly localHttpBaseUrl: string;
  readonly remoteAddr: string;
  connected: boolean;
  rttMs: number;
  rawLossRate: number;
  quicLossRate: number;
  packetsSent: number;
  lastLostPackets: number;
  lastSentPackets: number;
  reconnects: number;
  migrations: number;
  directFallbackConnections: number;
  lastReconnectError?: string;
  bytesUp: number;
  bytesDown: number;
  readonly classBytes: [number, number, number, number, number, number, number];
  readonly streamsByClass: [number, number, number, number, number, number, number];
  readonly rpcLaneStreams: [number, number, number, number, number, number, number];
  readonly rpcLaneBytes: [number, number, number, number, number, number, number];
  readonly rpcLaneActiveStreams: [number, number, number, number, number, number, number];
  readonly history5m: Array<DesktopQuicTelemetrySample>;
  readonly history1h: Array<DesktopQuicTelemetrySample>;
  lastSampleTsMs: number;
  lastSampleBytesUp: number;
  lastSampleBytesDown: number;
  lastSampleClassBytes: [number, number, number, number, number, number, number];
  lastSampleStreamsByClass: [number, number, number, number, number, number, number];
  readonly pendingSlowBatch: Array<DesktopQuicTelemetrySample>;
}

interface PendingPooledWtRequest {
  readonly streamId: number;
  readonly lane: QuicRpcLane;
  readonly laneIdx: number;
  readonly decoder: TextDecoder;
  committed: boolean;
}

interface LivePooledWtChannel {
  readonly channelId: number;
  readonly writer: WritableStreamDefaultWriter<Uint8Array>;
  readonly reader: BufferedStreamReader;
  nextMsgId: number;
  prefixWritten: boolean;
  lastSentAffiliationKey: string | null;
  lastSentAtMs: number | null;
  writeChain: Promise<void>;
  readonly pending: Map<number, PendingPooledWtRequest>;
  closed: boolean;
}

interface ActivePooledRequestEntry {
  readonly session: LiveWebTransportSession;
  readonly channel: LivePooledWtChannel;
  readonly msgId: number;
  readonly laneIdx: number;
}

interface LiveWebTransportSession {
  readonly tunnelKey: string;
  readonly originKey: string;
  readonly wt: WebTransportLike;
  readonly status: SessionStatusRecord;
  readonly pooledChannels: Map<number, LivePooledWtChannel>;
  readonly pendingChannelOpens: Map<number, Promise<LivePooledWtChannel>>;
  pingTimer: ReturnType<typeof setInterval> | null;
  historyTimer: ReturnType<typeof setInterval> | null;
  closed: boolean;
}

function createSessionStatusRecord(input: {
  readonly key: string;
  readonly originKey: string;
  readonly remoteHost: string;
  readonly quicPort: number;
  readonly localHttpBaseUrl: string;
  readonly nowMs: number;
}): SessionStatusRecord {
  return {
    key: input.key,
    originKey: input.originKey,
    remoteHost: input.remoteHost,
    quicPort: input.quicPort,
    localHttpBaseUrl: input.localHttpBaseUrl,
    remoteAddr: `${formatHostForUrl(input.remoteHost)}:${input.quicPort}`,
    connected: false,
    rttMs: 0,
    rawLossRate: 0,
    quicLossRate: 0,
    packetsSent: 0,
    lastLostPackets: 0,
    lastSentPackets: 0,
    reconnects: 0,
    migrations: 0,
    directFallbackConnections: 0,
    bytesUp: 0,
    bytesDown: 0,
    classBytes: [0, 0, 0, 0, 0, 0, 0],
    streamsByClass: [0, 0, 0, 0, 0, 0, 0],
    rpcLaneStreams: [0, 0, 0, 0, 0, 0, 0],
    rpcLaneBytes: [0, 0, 0, 0, 0, 0, 0],
    rpcLaneActiveStreams: [0, 0, 0, 0, 0, 0, 0],
    history5m: [],
    history1h: [],
    lastSampleTsMs: input.nowMs,
    lastSampleBytesUp: 0,
    lastSampleBytesDown: 0,
    lastSampleClassBytes: [0, 0, 0, 0, 0, 0, 0],
    lastSampleStreamsByClass: [0, 0, 0, 0, 0, 0, 0],
    pendingSlowBatch: [],
  };
}

function recordTelemetrySample(record: SessionStatusRecord, nowMs: number): void {
  const dtSec = Math.max(0.25, (nowMs - record.lastSampleTsMs) / 1_000);
  const deltaUp = Math.max(0, record.bytesUp - record.lastSampleBytesUp);
  const deltaDown = Math.max(0, record.bytesDown - record.lastSampleBytesDown);
  const classBytesPerSec = record.classBytes.map(
    (total, idx) => Math.max(0, total - record.lastSampleClassBytes[idx]!) / dtSec,
  );
  const deltaStreams = record.streamsByClass.map((total, idx) =>
    Math.max(0, total - record.lastSampleStreamsByClass[idx]!),
  );

  record.lastSampleTsMs = nowMs;
  record.lastSampleBytesUp = record.bytesUp;
  record.lastSampleBytesDown = record.bytesDown;
  for (let i = 0; i < 7; i++) {
    record.lastSampleClassBytes[i] = record.classBytes[i]!;
    record.lastSampleStreamsByClass[i] = record.streamsByClass[i]!;
  }

  const bulkBytesPerSec = (classBytesPerSec[5] ?? 0) + (classBytesPerSec[6] ?? 0);
  const sample: DesktopQuicTelemetrySample = {
    tsMs: nowMs,
    connected: record.connected,
    rttMs: record.rttMs,
    lossPct: Math.max(record.rawLossRate, record.quicLossRate) * 100,
    redundancyFactor: 1,
    bulkGoodputMbps: (bulkBytesPerSec * 8) / 1_000_000,
    bulkBytesPerSec,
    videoFps: 0,
    videoDropPct: 0,
    deltaControl: deltaStreams[0] ?? 0,
    deltaTerminal: deltaStreams[1] ?? 0,
    deltaRealtimeAudio: deltaStreams[2] ?? 0,
    deltaRealtimeMedia: deltaStreams[3] ?? 0,
    deltaPreviewTunnel: deltaStreams[4] ?? 0,
    deltaBulkTransfers: (deltaStreams[5] ?? 0) + (deltaStreams[6] ?? 0),
    deltaVideoDelivered: 0,
    deltaVideoDropped: 0,
    deltaVideoFecRecovered: 0,
    upBytesPerSec: deltaUp / dtSec,
    downBytesPerSec: deltaDown / dtSec,
    classBytesPerSec,
  };

  record.history5m.push(sample);
  if (record.history5m.length > HISTORY_5M_MAX_SAMPLES) {
    record.history5m.splice(0, record.history5m.length - HISTORY_5M_MAX_SAMPLES);
  }

  record.pendingSlowBatch.push(sample);
  if (record.pendingSlowBatch.length >= SLOW_ROLLUP_BATCH_SIZE) {
    const batch = record.pendingSlowBatch.splice(0, SLOW_ROLLUP_BATCH_SIZE);
    const n = batch.length;
    const avgClassRates = Array.from(
      { length: 7 },
      (_, idx) => batch.reduce((sum, item) => sum + (item.classBytesPerSec?.[idx] ?? 0), 0) / n,
    );
    const rolled: DesktopQuicTelemetrySample = {
      tsMs: batch[n - 1]!.tsMs,
      connected: batch.some((item) => item.connected),
      rttMs: batch.reduce((sum, item) => sum + item.rttMs, 0) / n,
      lossPct: batch.reduce((sum, item) => sum + item.lossPct, 0) / n,
      redundancyFactor: 1,
      bulkGoodputMbps: batch.reduce((sum, item) => sum + item.bulkGoodputMbps, 0) / n,
      bulkBytesPerSec: batch.reduce((sum, item) => sum + item.bulkBytesPerSec, 0) / n,
      videoFps: 0,
      videoDropPct: 0,
      deltaControl: batch.reduce((sum, item) => sum + item.deltaControl, 0),
      deltaTerminal: batch.reduce((sum, item) => sum + item.deltaTerminal, 0),
      deltaRealtimeAudio: batch.reduce((sum, item) => sum + item.deltaRealtimeAudio, 0),
      deltaRealtimeMedia: batch.reduce((sum, item) => sum + item.deltaRealtimeMedia, 0),
      deltaPreviewTunnel: batch.reduce((sum, item) => sum + item.deltaPreviewTunnel, 0),
      deltaBulkTransfers: batch.reduce((sum, item) => sum + item.deltaBulkTransfers, 0),
      deltaVideoDelivered: 0,
      deltaVideoDropped: 0,
      deltaVideoFecRecovered: 0,
      upBytesPerSec: batch.reduce((sum, item) => sum + (item.upBytesPerSec ?? 0), 0) / n,
      downBytesPerSec: batch.reduce((sum, item) => sum + (item.downBytesPerSec ?? 0), 0) / n,
      classBytesPerSec: avgClassRates,
    };
    record.history1h.push(rolled);
    if (record.history1h.length > HISTORY_1H_MAX_SAMPLES) {
      record.history1h.splice(0, record.history1h.length - HISTORY_1H_MAX_SAMPLES);
    }
  }
}

async function writeAndCloseStream(
  writer: WritableStreamDefaultWriter<Uint8Array>,
  payload: Uint8Array,
): Promise<void> {
  const writePromise = writer.write(payload);
  const closePromise = writer.close();
  await writePromise;
  try {
    await closePromise;
  } catch (cause) {
    // A peer that already read the framed payload and finished replying may emit STOP_SENDING
    // before our FIN arrives; let the response reader decide whether the stream succeeded.
    const msg = cause instanceof Error ? cause.message : String(cause);
    if (!msg.includes("STOP_SENDING")) {
      throw cause;
    }
  }
}

async function sendWtPing(
  wt: WebTransportLike,
  nowMs: number,
  timeoutMs: number,
): Promise<{ readonly reply: WtPingResponse; readonly measuredRttMs: number }> {
  let stream: WebTransportBidirectionalStreamLike | null = null;
  let writer: WritableStreamDefaultWriter<Uint8Array> | null = null;
  let reader: BufferedStreamReader | null = null;
  let timedOut = false;

  const cleanup = () => {
    if (writer !== null) {
      void writer.abort().catch(() => {});
    }
    if (reader !== null) {
      void reader.cancel().catch(() => {});
    }
  };

  let timer: ReturnType<typeof setTimeout> | null = null;
  const timeoutPromise = new Promise<never>((_resolve, reject) => {
    timer = setTimeout(() => {
      timedOut = true;
      cleanup();
      reject(new Error(`WebTransport ping timed out after ${timeoutMs}ms`));
    }, timeoutMs);
    unrefTimer(timer);
  });

  const pingPromise = (async () => {
    const startMs = Date.now();
    stream = await wt.createBidirectionalStream();
    if (timedOut) {
      throw new Error("WebTransport ping timed out");
    }
    writer = stream.writable.getWriter();
    reader = new BufferedStreamReader(stream.readable.getReader());
    await writeAndCloseStream(writer, encodeWtPingRequest(nowMs));
    writer = null;
    const replyBytes = await reader.readExact(WT_PING_RESPONSE_BYTES);
    await reader.cancel();
    reader = null;
    const reply = decodeWtPingResponse(replyBytes);
    const measuredRttMs = Math.max(0, Date.now() - startMs);
    return { reply, measuredRttMs };
  })();

  try {
    return await Promise.race([pingPromise, timeoutPromise]);
  } finally {
    if (timer !== null) clearTimeout(timer);
  }
}

function applyPingTelemetry(
  record: SessionStatusRecord,
  reply: WtPingResponse,
  measuredRttMs: number,
): void {
  record.rttMs = reply.rttUs > 0 ? reply.rttUs / 1_000 : measuredRttMs;
  const deltaSent =
    reply.sentPackets >= record.lastSentPackets
      ? reply.sentPackets - record.lastSentPackets
      : reply.sentPackets;
  const deltaLost =
    reply.lostPackets >= record.lastLostPackets
      ? reply.lostPackets - record.lastLostPackets
      : reply.lostPackets;
  record.lastSentPackets = reply.sentPackets;
  record.lastLostPackets = reply.lostPackets;
  record.packetsSent = reply.sentPackets;
  const lossRate =
    deltaSent > 0
      ? deltaLost / deltaSent
      : reply.sentPackets > 0
        ? reply.lostPackets / reply.sentPackets
        : 0;
  record.quicLossRate = Math.max(0, Math.min(1, lossRate));
  record.rawLossRate = record.quicLossRate;
}

class CookieTicketHttpError extends Schema.TaggedError<CookieTicketHttpError>()(
  "CookieTicketHttpError",
  {
    status: Schema.Number,
    message: Schema.String,
  },
) {}

export class BrowserWebTransportManager {
  private readonly getWebTransportCtor: () => WebTransportConstructorLike | null;
  private readonly checkSecureContext: () => boolean;
  private readonly getBaseFetch: () => typeof globalThis.fetch;
  private readonly now: () => number;
  private readonly connectTimeoutMs: number;
  private readonly pingIntervalMs: number;
  private readonly historySampleIntervalMs: number;

  private enabled = true;
  private disabledClasses = new Set<QuicTransportClass>();
  private readonly sessionsByTunnelKey = new Map<string, LiveWebTransportSession>();
  private readonly sessionsByOrigin = new Map<string, LiveWebTransportSession>();
  private readonly statusByOrigin = new Map<string, SessionStatusRecord>();
  private readonly inFlightEnsures = new Map<
    string,
    Promise<PinnedQuicTunnelEnsureResult | null>
  >();
  private readonly listeners = new Set<(event: QuicRpcStreamEvent) => void>();
  private readonly openRpcStreams = new Map<number, ActiveRpcStreamHandle>();
  private readonly activePooledRequests = new Map<number, ActivePooledRequestEntry>();
  private readonly cookieTicketCache = new Map<string, CachedCookieTicket>();
  private readonly inFlightCookieTickets = new Map<string, Promise<string>>();
  private nextStreamId = 1;

  constructor(options?: BrowserWebTransportManagerOptions) {
    this.getWebTransportCtor =
      options !== undefined && "webTransportCtor" in options
        ? () => options.webTransportCtor ?? null
        : defaultWebTransportCtor;
    this.checkSecureContext = options?.isSecureContext ?? defaultIsSecureContext;
    this.getBaseFetch =
      options?.baseFetch !== undefined
        ? () => options.baseFetch!
        : () => (input, init) => globalThis.fetch(input, init);
    this.now = options?.now ?? (() => Date.now());
    this.connectTimeoutMs = options?.connectTimeoutMs ?? DEFAULT_CONNECT_TIMEOUT_MS;
    this.pingIntervalMs = options?.pingIntervalMs ?? DEFAULT_PING_INTERVAL_MS;
    this.historySampleIntervalMs = options?.historySampleIntervalMs ?? FAST_SAMPLE_INTERVAL_MS;
  }

  isSupported(): boolean {
    return this.getWebTransportCtor() !== null && this.checkSecureContext();
  }

  setDisabledClasses(classes: ReadonlyArray<QuicTransportClass>): void {
    this.disabledClasses = new Set(classes);
  }

  setEnabled(enabled: boolean): void {
    if (this.enabled === enabled) return;
    this.enabled = enabled;
    if (!enabled) {
      for (const session of Array.from(this.sessionsByTunnelKey.values())) {
        this.teardownSession(session, "QUIC transport disabled by client settings.");
      }
    }
  }

  invalidateCookieRpcTicket(httpBaseUrl: string): void {
    this.cookieTicketCache.delete(canonicalOrigin(httpBaseUrl));
  }

  async resolveCookieRpcTicketRaw(
    httpBaseUrl: string,
    overrideBaseFetch?: typeof globalThis.fetch,
  ): Promise<string> {
    const originKey = canonicalOrigin(httpBaseUrl);
    const cached = this.cookieTicketCache.get(originKey);
    if (cached !== undefined && cached.expiresAtMs - this.now() > COOKIE_TICKET_REFRESH_SKEW_MS) {
      return cached.ticket;
    }
    const existing = this.inFlightCookieTickets.get(originKey);
    if (existing !== undefined) {
      return existing;
    }

    const fetchFn = overrideBaseFetch ?? this.getBaseFetch();
    const requestPromise = (async () => {
      const ticketUrl = new URL("/api/auth/websocket-ticket/rpc", httpBaseUrl).toString();
      const response = await fetchFn(ticketUrl, {
        method: "POST",
        credentials: "include",
        cache: "no-store",
      });
      if (!response.ok) {
        if (response.status === 401 || response.status === 403) {
          this.cookieTicketCache.delete(originKey);
        }
        throw new CookieTicketHttpError({
          status: response.status,
          message: `Failed to mint cookie RPC ticket (HTTP ${response.status}).`,
        });
      }
      const payload = (await response.json()) as {
        readonly ticket?: unknown;
        readonly expiresAt?: unknown;
      };
      if (typeof payload.ticket !== "string" || payload.ticket.trim().length === 0) {
        throw new Error("Server returned an invalid cookie RPC ticket.");
      }
      const parsedExpiresAt =
        typeof payload.expiresAt === "string" ? Date.parse(payload.expiresAt) : Number.NaN;
      const expiresAtMs = Number.isFinite(parsedExpiresAt)
        ? parsedExpiresAt
        : this.now() + COOKIE_TICKET_DEFAULT_TTL_MS;
      this.cookieTicketCache.set(originKey, {
        ticket: payload.ticket,
        expiresAtMs,
      });
      return payload.ticket;
    })().finally(() => {
      if (this.inFlightCookieTickets.get(originKey) === requestPromise) {
        this.inFlightCookieTickets.delete(originKey);
      }
    });

    this.inFlightCookieTickets.set(originKey, requestPromise);
    return requestPromise;
  }

  async ensureSession(
    input: PinnedQuicTunnelEnsureInput,
  ): Promise<PinnedQuicTunnelEnsureResult | null> {
    if (!this.enabled || !this.isSupported()) {
      return null;
    }
    const parsedHash = parseSha256Hex(input.webTransportFingerprintSha256);
    if (parsedHash === null) {
      return null;
    }
    if (input.disabledClasses !== undefined) {
      this.setDisabledClasses(input.disabledClasses);
    }

    const normalizedHost = input.remoteHost.trim().toLowerCase();
    const tunnelKey = `wt:${normalizedHost}:${input.quicPort}:${parsedHash.hex}`;
    const originKey = canonicalOrigin(input.originHttpBaseUrl);
    const originWsBaseUrl = httpBaseUrlToWsBaseUrl(input.originHttpBaseUrl);

    const existing = this.sessionsByTunnelKey.get(tunnelKey);
    if (existing !== undefined && !existing.closed && existing.status.connected) {
      return {
        tunnelKey,
        localHttpBaseUrl: input.originHttpBaseUrl,
        localWsBaseUrl: originWsBaseUrl,
        negotiatedAlpn: WEBTRANSPORT_ALPN,
        quicRpcStreams: true,
        quicChannelPool: true,
      };
    }

    const pending = this.inFlightEnsures.get(tunnelKey);
    if (pending !== undefined) {
      return pending;
    }

    const connectPromise = this.dialSession({
      tunnelKey,
      originKey,
      remoteHost: normalizedHost,
      quicPort: input.quicPort,
      originHttpBaseUrl: input.originHttpBaseUrl,
      originWsBaseUrl,
      certHashBytes: parsedHash.bytes,
    }).finally(() => {
      if (this.inFlightEnsures.get(tunnelKey) === connectPromise) {
        this.inFlightEnsures.delete(tunnelKey);
      }
    });

    this.inFlightEnsures.set(tunnelKey, connectPromise);
    return connectPromise;
  }

  private async dialSession(input: {
    readonly tunnelKey: string;
    readonly originKey: string;
    readonly remoteHost: string;
    readonly quicPort: number;
    readonly originHttpBaseUrl: string;
    readonly originWsBaseUrl: string;
    readonly certHashBytes: Uint8Array<ArrayBuffer>;
  }): Promise<PinnedQuicTunnelEnsureResult | null> {
    const WebTransportCtor = this.getWebTransportCtor();
    if (WebTransportCtor === null) {
      return null;
    }
    const wtUrl = `https://${formatHostForUrl(input.remoteHost)}:${input.quicPort}${WEBTRANSPORT_PATH}`;
    let wt: WebTransportLike;
    try {
      wt = new WebTransportCtor(wtUrl, {
        serverCertificateHashes: [{ algorithm: "sha-256", value: input.certHashBytes }],
      });
    } catch (cause) {
      this.recordDialFailure(input.originKey, cause);
      return null;
    }
    // Always observe wt.closed immediately so failed handshakes never trigger unhandled rejections.
    void wt.closed.catch(() => {});

    let timer: ReturnType<typeof setTimeout> | null = null;
    let timedOut = false;
    const timeoutPromise = new Promise<never>((_resolve, reject) => {
      timer = setTimeout(() => {
        timedOut = true;
        reject(new Error(`WebTransport connect timed out after ${this.connectTimeoutMs}ms`));
      }, this.connectTimeoutMs);
      unrefTimer(timer);
    });

    let initialPing: { readonly reply: WtPingResponse; readonly measuredRttMs: number };
    try {
      initialPing = await Promise.race([
        (async () => {
          await wt.ready;
          if (timedOut || !this.enabled) {
            throw new Error("WebTransport connect aborted");
          }
          return await sendWtPing(wt, this.now(), this.connectTimeoutMs);
        })(),
        timeoutPromise,
      ]);
    } catch (cause) {
      try {
        wt.close();
      } catch {
        // Ignore close errors on failed session.
      }
      this.recordDialFailure(input.originKey, cause);
      return null;
    } finally {
      if (timer !== null) clearTimeout(timer);
    }

    if (!this.enabled) {
      try {
        wt.close();
      } catch {
        // Ignore close error.
      }
      return null;
    }

    const previousSession = this.sessionsByOrigin.get(input.originKey);
    if (previousSession !== undefined && previousSession.tunnelKey !== input.tunnelKey) {
      this.teardownSession(previousSession, "Replaced by rotated WebTransport session.");
    }

    const nowMs = this.now();
    let status = this.statusByOrigin.get(input.originKey);
    if (status === undefined) {
      status = createSessionStatusRecord({
        key: input.tunnelKey,
        originKey: input.originKey,
        remoteHost: input.remoteHost,
        quicPort: input.quicPort,
        localHttpBaseUrl: input.originHttpBaseUrl,
        nowMs,
      });
      this.statusByOrigin.set(input.originKey, status);
    } else {
      status.key = input.tunnelKey;
      status.reconnects += 1;
      status.lastLostPackets = 0;
      status.lastSentPackets = 0;
    }
    status.connected = true;
    delete status.lastReconnectError;
    applyPingTelemetry(status, initialPing.reply, initialPing.measuredRttMs);
    recordTelemetrySample(status, nowMs);

    const liveSession: LiveWebTransportSession = {
      tunnelKey: input.tunnelKey,
      originKey: input.originKey,
      wt,
      status,
      pooledChannels: new Map(),
      pendingChannelOpens: new Map(),
      pingTimer: null,
      historyTimer: null,
      closed: false,
    };

    this.sessionsByTunnelKey.set(input.tunnelKey, liveSession);
    this.sessionsByOrigin.set(input.originKey, liveSession);

    if (this.pingIntervalMs > 0) {
      liveSession.pingTimer = setInterval(() => {
        if (liveSession.closed) return;
        void sendWtPing(liveSession.wt, this.now(), this.connectTimeoutMs).then(
          ({ reply, measuredRttMs }) => {
            if (liveSession.closed) return;
            applyPingTelemetry(liveSession.status, reply, measuredRttMs);
          },
          (error) => {
            if (liveSession.closed) return;
            this.teardownSession(
              liveSession,
              error instanceof Error ? error.message : String(error),
            );
          },
        );
      }, this.pingIntervalMs);
      unrefTimer(liveSession.pingTimer);
    }

    if (this.historySampleIntervalMs > 0) {
      liveSession.historyTimer = setInterval(() => {
        if (liveSession.closed) return;
        recordTelemetrySample(liveSession.status, this.now());
      }, this.historySampleIntervalMs);
      unrefTimer(liveSession.historyTimer);
    }

    void wt.closed.then(
      () => {
        this.teardownSession(liveSession);
      },
      (cause) => {
        this.teardownSession(liveSession, cause instanceof Error ? cause.message : String(cause));
      },
    );

    return {
      tunnelKey: input.tunnelKey,
      localHttpBaseUrl: input.originHttpBaseUrl,
      localWsBaseUrl: input.originWsBaseUrl,
      negotiatedAlpn: WEBTRANSPORT_ALPN,
      quicRpcStreams: true,
      quicChannelPool: true,
    };
  }

  private recordDialFailure(originKey: string, cause: unknown): void {
    const existing = this.statusByOrigin.get(originKey);
    if (existing !== undefined) {
      existing.lastReconnectError = cause instanceof Error ? cause.message : String(cause);
    }
  }

  private teardownSession(session: LiveWebTransportSession, error?: string): void {
    if (session.closed) return;
    session.closed = true;
    if (session.pingTimer !== null) {
      clearInterval(session.pingTimer);
      session.pingTimer = null;
    }
    if (session.historyTimer !== null) {
      clearInterval(session.historyTimer);
      session.historyTimer = null;
    }
    if (this.sessionsByTunnelKey.get(session.tunnelKey) === session) {
      this.sessionsByTunnelKey.delete(session.tunnelKey);
    }
    if (this.sessionsByOrigin.get(session.originKey) === session) {
      this.sessionsByOrigin.delete(session.originKey);
    }
    session.status.connected = false;
    if (error !== undefined) {
      session.status.lastReconnectError = error;
    }
    recordTelemetrySample(session.status, this.now());

    for (const [streamId, handle] of Array.from(this.openRpcStreams.entries())) {
      if (handle.tunnelKey === session.tunnelKey) {
        this.closeRpcStreamHandle(streamId, handle);
      }
    }

    for (const channel of Array.from(session.pooledChannels.values())) {
      this.closePooledChannel(session, channel, error ?? "WebTransport session closed.", false);
    }
    session.pooledChannels.clear();
    session.pendingChannelOpens.clear();

    try {
      session.wt.close();
    } catch {
      // Ignore already-closed transport.
    }

    this.emitEvent({
      kind: "tunnel_closed",
      tunnelKey: session.tunnelKey,
      ...(error === undefined ? {} : { error }),
    });
  }

  private emitEvent(event: QuicRpcStreamEvent): void {
    for (const listener of Array.from(this.listeners)) {
      try {
        listener(event);
      } catch {
        // Isolate listener defects.
      }
    }
  }

  private closeRpcStreamHandle(streamId: number, handle: ActiveRpcStreamHandle): void {
    if (handle.closed) return;
    handle.closed = true;
    this.openRpcStreams.delete(streamId);
    const current = handle.status.rpcLaneActiveStreams[handle.laneIdx] ?? 0;
    handle.status.rpcLaneActiveStreams[handle.laneIdx] = Math.max(0, current - 1);
    handle.abort();
  }

  private recordBytes(
    status: SessionStatusRecord,
    transportClass: QuicTransportClass,
    up: number,
    down: number,
  ): void {
    const classIdx = transportClassToWireByte(transportClass);
    if (up > 0) status.bytesUp += up;
    if (down > 0) status.bytesDown += down;
    status.classBytes[classIdx] = (status.classBytes[classIdx] ?? 0) + up + down;
  }

  private recordRpcBytes(
    status: SessionStatusRecord,
    lane: QuicRpcLane,
    up: number,
    down: number,
  ): void {
    const laneIdx = rpcLaneToWireByte(lane);
    status.rpcLaneBytes[laneIdx] = (status.rpcLaneBytes[laneIdx] ?? 0) + up + down;
    this.recordBytes(status, rpcLaneToTransportClass(lane), up, down);
  }

  createRpcTransport(): ClientCapabilities.QuicRpcTransportService {
    const manager = this;
    return {
      get available(): boolean {
        return manager.isSupported();
      },
      openStream: (request) => this.openRpcStream(request),
      closeStream: (streamId) =>
        Effect.sync(() => {
          const pooled = this.activePooledRequests.get(streamId);
          if (pooled !== undefined) {
            this.cancelPooledRequest(streamId, pooled);
            return;
          }
          const handle = this.openRpcStreams.get(streamId);
          if (handle !== undefined) {
            this.closeRpcStreamHandle(streamId, handle);
          }
        }),
      subscribeEvents: (listener) => {
        this.listeners.add(listener);
        return () => {
          this.listeners.delete(listener);
        };
      },
      resolveCookieRpcTicket: (httpBaseUrl) =>
        Effect.tryPromise({
          try: () => this.resolveCookieRpcTicketRaw(httpBaseUrl),
          catch: (cause) =>
            new ClientCapabilities.QuicRpcTransportError({
              message: cause instanceof Error ? cause.message : "Failed to mint cookie RPC ticket.",
              cause,
            }),
        }),
    };
  }

  private allocatePooledMsgId(channel: LivePooledWtChannel): number {
    let next = channel.nextMsgId >>> 0;
    if (next === 0) next = 1;
    channel.nextMsgId = next === 0xffffffff ? 1 : next + 1;
    return next;
  }

  private async getOrOpenPooledChannel(
    session: LiveWebTransportSession,
    channelId: number,
  ): Promise<LivePooledWtChannel> {
    const existing = session.pooledChannels.get(channelId);
    if (existing !== undefined && !existing.closed) {
      return existing;
    }
    const pendingOpen = session.pendingChannelOpens.get(channelId);
    if (pendingOpen !== undefined) {
      return pendingOpen;
    }

    const openPromise = (async () => {
      const stream = await session.wt.createBidirectionalStream();
      const channel: LivePooledWtChannel = {
        channelId,
        writer: stream.writable.getWriter(),
        reader: new BufferedStreamReader(stream.readable.getReader()),
        nextMsgId: 1,
        prefixWritten: false,
        lastSentAffiliationKey: null,
        lastSentAtMs: null,
        writeChain: Promise.resolve(),
        pending: new Map(),
        closed: false,
      };
      if (session.closed) {
        void channel.writer.abort().catch(() => {});
        void channel.reader.cancel().catch(() => {});
        throw new Error(`WebTransport session ${session.tunnelKey} closed while opening channel.`);
      }
      session.pooledChannels.set(channelId, channel);
      void this.pumpPooledChannel(session, channel);
      return channel;
    })().finally(() => {
      if (session.pendingChannelOpens.get(channelId) === openPromise) {
        session.pendingChannelOpens.delete(channelId);
      }
    });

    session.pendingChannelOpens.set(channelId, openPromise);
    return openPromise;
  }

  private closePooledChannel(
    session: LiveWebTransportSession,
    channel: LivePooledWtChannel,
    reason: string,
    emitErrors: boolean,
  ): void {
    if (channel.closed) return;
    channel.closed = true;
    if (session.pooledChannels.get(channel.channelId) === channel) {
      session.pooledChannels.delete(channel.channelId);
    }
    const pendingEntries = Array.from(channel.pending.values());
    channel.pending.clear();
    for (const entry of pendingEntries) {
      this.activePooledRequests.delete(entry.streamId);
      const active = session.status.rpcLaneActiveStreams[entry.laneIdx] ?? 0;
      session.status.rpcLaneActiveStreams[entry.laneIdx] = Math.max(0, active - 1);
      if (emitErrors && entry.committed) {
        this.emitEvent({
          kind: "error",
          streamId: entry.streamId,
          error: reason,
        });
      }
    }
    void channel.writer.abort().catch(() => {});
    void channel.reader.cancel().catch(() => {});
  }

  private cancelPooledRequest(streamId: number, entry: ActivePooledRequestEntry): void {
    this.activePooledRequests.delete(streamId);
    const removed = entry.channel.pending.delete(entry.msgId);
    if (!removed) return;
    const active = entry.session.status.rpcLaneActiveStreams[entry.laneIdx] ?? 0;
    entry.session.status.rpcLaneActiveStreams[entry.laneIdx] = Math.max(0, active - 1);
    if (entry.channel.closed) return;
    const cancelFrame = encodeChannelCancelFrame(entry.msgId);
    entry.channel.writeChain = entry.channel.writeChain
      .then(async () => {
        if (entry.channel.closed || !entry.channel.prefixWritten) return;
        await entry.channel.writer.write(cancelFrame);
      })
      .catch((cause) => {
        this.closePooledChannel(
          entry.session,
          entry.channel,
          cause instanceof Error ? cause.message : String(cause),
          true,
        );
      });
  }

  private async sendOnPooledChannel(
    session: LiveWebTransportSession,
    channel: LivePooledWtChannel,
    streamId: number,
    request: QuicRpcStreamOpenRequest,
    dispatch: QuicChannelDispatch,
  ): Promise<void> {
    const laneIdx = rpcLaneToWireByte(request.lane);
    const transportClass = rpcLaneToTransportClass(request.lane);
    const classIdx = transportClassToWireByte(transportClass);
    const msgId = this.allocatePooledMsgId(channel);

    const pendingEntry: PendingPooledWtRequest = {
      streamId,
      lane: request.lane,
      laneIdx,
      decoder: new TextDecoder("utf-8"),
      committed: false,
    };
    channel.pending.set(msgId, pendingEntry);
    this.activePooledRequests.set(streamId, {
      session,
      channel,
      msgId,
      laneIdx,
    });
    session.status.rpcLaneStreams[laneIdx] = (session.status.rpcLaneStreams[laneIdx] ?? 0) + 1;
    session.status.rpcLaneActiveStreams[laneIdx] =
      (session.status.rpcLaneActiveStreams[laneIdx] ?? 0) + 1;
    session.status.streamsByClass[classIdx] = (session.status.streamsByClass[classIdx] ?? 0) + 1;

    const writePromise = channel.writeChain.then(async () => {
      if (channel.closed || session.closed) {
        throw new Error(`Pooled WebTransport channel ${channel.channelId} is closed.`);
      }
      const nowMs = this.now();
      const affKey = channelAffiliationKey(dispatch);
      const idleReclaim =
        dispatch.scope === "chat" &&
        channel.lastSentAtMs !== null &&
        nowMs - channel.lastSentAtMs >= QUIC_CHANNEL_PROACTIVE_CLAIM_MS;
      const mustClaim =
        !channel.prefixWritten ||
        dispatch.claim ||
        channel.lastSentAffiliationKey !== affKey ||
        idleReclaim;

      const reqFrame = encodeChannelReqFrame({
        msgId,
        channel: dispatch,
        claim: mustClaim,
        method: "POST",
        path: request.path,
        headers: request.headers,
        body: request.body,
      });

      if (!channel.prefixWritten) {
        const prefix = encodeChannelPoolOpenPrefix(channel.channelId);
        const coalesced = new Uint8Array(new ArrayBuffer(prefix.byteLength + reqFrame.byteLength));
        coalesced.set(prefix, 0);
        coalesced.set(reqFrame, prefix.byteLength);
        await channel.writer.write(coalesced);
        channel.prefixWritten = true;
        this.recordRpcBytes(session.status, request.lane, coalesced.byteLength, 0);
      } else {
        await channel.writer.write(reqFrame);
        this.recordRpcBytes(session.status, request.lane, reqFrame.byteLength, 0);
      }
      pendingEntry.committed = true;
      channel.lastSentAffiliationKey = affKey;
      channel.lastSentAtMs = nowMs;
    });
    channel.writeChain = writePromise.catch(() => {});

    try {
      await writePromise;
    } catch (cause) {
      if (channel.pending.delete(msgId)) {
        this.activePooledRequests.delete(streamId);
        const active = session.status.rpcLaneActiveStreams[laneIdx] ?? 0;
        session.status.rpcLaneActiveStreams[laneIdx] = Math.max(0, active - 1);
      }
      this.closePooledChannel(
        session,
        channel,
        cause instanceof Error ? cause.message : String(cause),
        true,
      );
      throw cause;
    }
  }

  private async pumpPooledChannel(
    session: LiveWebTransportSession,
    channel: LivePooledWtChannel,
  ): Promise<void> {
    try {
      for (;;) {
        const headerBytes = await channel.reader.readExact(CHANNEL_FRAME_HEADER_BYTES);
        if (channel.closed) return;
        const view = new DataView(
          headerBytes.buffer,
          headerBytes.byteOffset,
          headerBytes.byteLength,
        );
        const frameType = headerBytes[0]!;
        const msgId = view.getUint32(2, false);
        const payloadLen = view.getUint32(6, false);
        if (payloadLen > MAX_CHANNEL_FRAME_BYTES) {
          throw new Error(`Pooled channel frame exceeds limit (${payloadLen} bytes)`);
        }
        const payload =
          payloadLen > 0 ? await channel.reader.readExact(payloadLen) : new Uint8Array(0);
        if (channel.closed) return;

        const decoded = decodeChannelRespFrame(frameType, msgId, payload);
        const wireBytes = CHANNEL_FRAME_HEADER_BYTES + payloadLen;
        const pending = channel.pending.get(msgId);
        if (pending === undefined) {
          continue;
        }
        this.recordRpcBytes(session.status, pending.lane, 0, wireBytes);

        switch (decoded.kind) {
          case "head": {
            if (decoded.status === 401 || decoded.status === 403) {
              this.cookieTicketCache.delete(session.originKey);
            }
            this.emitEvent({
              kind: "open",
              streamId: pending.streamId,
              status: decoded.status,
              headers: decoded.headers,
            });
            break;
          }
          case "chunk": {
            const text = pending.decoder.decode(decoded.data, { stream: true });
            if (text.length > 0) {
              this.emitEvent({
                kind: "data",
                streamId: pending.streamId,
                data: text,
              });
            }
            break;
          }
          case "end": {
            channel.pending.delete(msgId);
            this.activePooledRequests.delete(pending.streamId);
            const active = session.status.rpcLaneActiveStreams[pending.laneIdx] ?? 0;
            session.status.rpcLaneActiveStreams[pending.laneIdx] = Math.max(0, active - 1);
            const tail = pending.decoder.decode();
            if (tail.length > 0) {
              this.emitEvent({
                kind: "data",
                streamId: pending.streamId,
                data: tail,
              });
            }
            this.emitEvent({ kind: "end", streamId: pending.streamId });
            break;
          }
          case "error": {
            channel.pending.delete(msgId);
            this.activePooledRequests.delete(pending.streamId);
            const active = session.status.rpcLaneActiveStreams[pending.laneIdx] ?? 0;
            session.status.rpcLaneActiveStreams[pending.laneIdx] = Math.max(0, active - 1);
            this.emitEvent({
              kind: "error",
              streamId: pending.streamId,
              error: decoded.message,
              ...(decoded.httpStatus > 0 ? { status: decoded.httpStatus } : {}),
              ...(decoded.errCode === CHANNEL_ERR_UNAFFILIATED ? { reclaimRequired: true } : {}),
            });
            break;
          }
        }
      }
    } catch (cause) {
      if (channel.closed) return;
      this.closePooledChannel(
        session,
        channel,
        cause instanceof Error ? cause.message : String(cause),
        true,
      );
    }
  }

  private openRpcStream(
    request: QuicRpcStreamOpenRequest,
  ): Effect.Effect<number, ClientCapabilities.QuicRpcTransportError> {
    return Effect.tryPromise({
      try: async () => {
        const session = this.sessionsByTunnelKey.get(request.tunnelKey);
        if (session === undefined || session.closed || !session.status.connected) {
          throw new Error(`No active WebTransport session for tunnel ${request.tunnelKey}.`);
        }

        if (request.channel !== undefined) {
          const dispatch = request.channel;
          const existing = session.pooledChannels.get(dispatch.channelId);
          if (existing !== undefined && !existing.closed) {
            const attemptStreamId = this.nextStreamId++;
            try {
              await this.sendOnPooledChannel(session, existing, attemptStreamId, request, dispatch);
              return attemptStreamId;
            } catch {
              if (session.closed || !session.status.connected) {
                throw new Error(
                  `WebTransport session ${request.tunnelKey} closed while sending on channel ${dispatch.channelId}.`,
                );
              }
            }
          }
          const freshStreamId = this.nextStreamId++;
          const channel = await this.getOrOpenPooledChannel(session, dispatch.channelId);
          await this.sendOnPooledChannel(session, channel, freshStreamId, request, dispatch);
          return freshStreamId;
        }

        const encoded = encodeRpcStreamRequest({
          lane: request.lane,
          path: request.path,
          headers: request.headers,
          body: request.body,
        });
        const stream = await session.wt.createBidirectionalStream();
        const writer = stream.writable.getWriter();
        const reader = new BufferedStreamReader(stream.readable.getReader());
        const streamId = this.nextStreamId++;
        const laneIdx = rpcLaneToWireByte(request.lane);
        const transportClass = rpcLaneToTransportClass(request.lane);
        const classIdx = transportClassToWireByte(transportClass);

        let writerOpen = true;
        const handle: ActiveRpcStreamHandle = {
          tunnelKey: request.tunnelKey,
          status: session.status,
          laneIdx,
          closed: false,
          abort: () => {
            if (writerOpen) {
              writerOpen = false;
              void writer.abort().catch(() => {});
            }
            void reader.cancel().catch(() => {});
          },
        };

        this.openRpcStreams.set(streamId, handle);
        session.status.rpcLaneStreams[laneIdx] = (session.status.rpcLaneStreams[laneIdx] ?? 0) + 1;
        session.status.rpcLaneActiveStreams[laneIdx] =
          (session.status.rpcLaneActiveStreams[laneIdx] ?? 0) + 1;
        session.status.streamsByClass[classIdx] =
          (session.status.streamsByClass[classIdx] ?? 0) + 1;
        this.recordRpcBytes(session.status, request.lane, encoded.byteLength, 0);

        try {
          await writeAndCloseStream(writer, encoded);
          writerOpen = false;
        } catch (cause) {
          this.closeRpcStreamHandle(streamId, handle);
          throw cause;
        }

        void this.pumpRpcResponse(streamId, handle, session, request.lane, reader);
        return streamId;
      },
      catch: (cause) =>
        new ClientCapabilities.QuicRpcTransportError({
          message:
            cause instanceof Error ? cause.message : "Failed to open WebTransport RPC stream.",
          cause,
        }),
    });
  }

  private async pumpRpcResponse(
    streamId: number,
    handle: ActiveRpcStreamHandle,
    session: LiveWebTransportSession,
    lane: QuicRpcLane,
    reader: BufferedStreamReader,
  ): Promise<void> {
    const decoder = new TextDecoder("utf-8");
    try {
      const { status, headers } = await reader.readRpcResponseHead();
      if (handle.closed) return;
      if (status === 401 || status === 403) {
        this.cookieTicketCache.delete(session.originKey);
      }
      this.emitEvent({ kind: "open", streamId, status, headers });

      for (;;) {
        const chunk = await reader.readFramedChunk(MAX_RPC_CHUNK_BYTES);
        if (handle.closed) return;
        if (chunk === null) {
          const tail = decoder.decode();
          if (tail.length > 0) {
            this.emitEvent({ kind: "data", streamId, data: tail });
          }
          this.emitEvent({ kind: "end", streamId });
          return;
        }
        this.recordRpcBytes(session.status, lane, 0, chunk.byteLength);
        const text = decoder.decode(chunk, { stream: true });
        if (text.length > 0) {
          this.emitEvent({ kind: "data", streamId, data: text });
        }
      }
    } catch (cause) {
      if (handle.closed) return;
      this.emitEvent({
        kind: "error",
        streamId,
        error: cause instanceof Error ? cause.message : String(cause),
      });
    } finally {
      if (!handle.closed) {
        handle.closed = true;
        this.openRpcStreams.delete(streamId);
        const active = session.status.rpcLaneActiveStreams[handle.laneIdx] ?? 0;
        session.status.rpcLaneActiveStreams[handle.laneIdx] = Math.max(0, active - 1);
      }
      await reader.cancel();
    }
  }

  createFetch(baseFetch: typeof globalThis.fetch): typeof globalThis.fetch {
    return (input, init) => this.fetchThroughWebTransport(input, init, baseFetch);
  }

  async fetchThroughWebTransport(
    input: RequestInfo | URL,
    init: RequestInit | undefined,
    baseFetch: typeof globalThis.fetch,
  ): Promise<Response> {
    if (!this.enabled) {
      return baseFetch(input, init);
    }

    const rawUrl =
      typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
    const baseHref =
      typeof globalThis.location === "object" && typeof globalThis.location.href === "string"
        ? globalThis.location.href
        : undefined;
    const parsedUrl = baseHref !== undefined ? URL.parse(rawUrl, baseHref) : URL.parse(rawUrl);
    if (parsedUrl === null || (parsedUrl.protocol !== "http:" && parsedUrl.protocol !== "https:")) {
      return baseFetch(input, init);
    }

    const originKey = parsedUrl.origin.toLowerCase();
    const session = this.sessionsByOrigin.get(originKey);
    if (session === undefined || session.closed || !session.status.connected) {
      const disconnectedStatus = this.statusByOrigin.get(originKey);
      if (disconnectedStatus !== undefined && !isExcludedWebTransportPath(parsedUrl.pathname)) {
        disconnectedStatus.directFallbackConnections += 1;
      }
      return baseFetch(input, init);
    }

    if (isExcludedWebTransportPath(parsedUrl.pathname)) {
      return baseFetch(input, init);
    }

    const mode = init?.mode ?? (isRequestLike(input) ? input.mode : undefined);
    if (mode === "no-cors") {
      return baseFetch(input, init);
    }

    const method = (init?.method ?? (isRequestLike(input) ? input.method : "GET")).toUpperCase();
    if (!ALLOWED_WT_HTTP_METHODS.has(method)) {
      return baseFetch(input, init);
    }

    const { headers, hasAuthorization } = mergeRequestHeaders(input, init?.headers);
    const pathWithQuery = `${parsedUrl.pathname}${parsedUrl.search}`;
    const transportClass = classifyTransportClass(pathWithQuery, headers);
    if (this.disabledClasses.has(transportClass)) {
      return baseFetch(input, init);
    }

    // Do not intercept streaming/FormData Request objects whose bodies cannot be replayed safely.
    if (isRequestLike(input) && init?.body === undefined && input.body !== null) {
      return baseFetch(input, init);
    }
    const serializedBody = await serializeFetchBody(init?.body);
    if (serializedBody === null) {
      return baseFetch(input, init);
    }
    if (serializedBody.defaultContentType !== undefined && headers["content-type"] === undefined) {
      headers["content-type"] = serializedBody.defaultContentType;
    }

    const signal = init?.signal ?? (isRequestLike(input) ? input.signal : undefined);
    if (signal?.aborted) {
      throw createAbortError(signal.reason);
    }

    const credentials = init?.credentials ?? (isRequestLike(input) ? input.credentials : undefined);
    const sameOriginBrowser =
      typeof globalThis.location === "object" &&
      typeof globalThis.location.origin === "string" &&
      globalThis.location.origin.toLowerCase() === originKey;
    const needsCookieTicket =
      !hasAuthorization &&
      headers[QUIC_RPC_TICKET_HEADER] === undefined &&
      (credentials === "include" ||
        (sameOriginBrowser && (credentials === undefined || credentials === "same-origin")));

    let usedCookieTicket = false;
    if (needsCookieTicket) {
      try {
        headers[QUIC_RPC_TICKET_HEADER] = await this.resolveCookieRpcTicketRaw(
          parsedUrl.origin,
          baseFetch,
        );
        usedCookieTicket = true;
      } catch {
        return baseFetch(input, init);
      }
    }

    headers.host = parsedUrl.host;
    if (parsedUrl.protocol === "https:" && headers["x-forwarded-proto"] === undefined) {
      headers["x-forwarded-proto"] = "https";
    }

    const encodedRequest = encodeWtHttpRequest({
      transportClass,
      method,
      path: pathWithQuery,
      headers,
      body: serializedBody.bytes,
    });

    const classIdx = transportClassToWireByte(transportClass);
    let writer: WritableStreamDefaultWriter<Uint8Array> | null = null;
    let reader: BufferedStreamReader | null = null;
    let wroteAnyBytes = false;
    let headersReceived = false;
    let bodyController: ReadableStreamDefaultController<Uint8Array> | null = null;

    const cleanupTransport = () => {
      if (writer !== null) {
        const w = writer;
        writer = null;
        void w.abort().catch(() => {});
      }
      if (reader !== null) {
        const r = reader;
        reader = null;
        void r.cancel().catch(() => {});
      }
    };

    const onAbort = () => {
      const abortErr = createAbortError(signal?.reason);
      cleanupTransport();
      if (bodyController !== null) {
        try {
          bodyController.error(abortErr);
        } catch {
          // Controller already closed or errored.
        }
        bodyController = null;
      }
    };
    signal?.addEventListener("abort", onAbort, { once: true });

    try {
      const stream = await session.wt.createBidirectionalStream();
      if (signal?.aborted) {
        void stream.writable.abort().catch(() => {});
        void stream.readable.cancel().catch(() => {});
        throw createAbortError(signal.reason);
      }
      writer = stream.writable.getWriter();
      reader = new BufferedStreamReader(stream.readable.getReader());

      wroteAnyBytes = true;
      await writeAndCloseStream(writer, encodedRequest);
      writer = null;

      session.status.streamsByClass[classIdx] = (session.status.streamsByClass[classIdx] ?? 0) + 1;
      this.recordBytes(session.status, transportClass, encodedRequest.byteLength, 0);

      const head = await reader.readWtHttpResponseHead();
      headersReceived = true;

      if (usedCookieTicket && (head.status === 401 || head.status === 403)) {
        this.cookieTicketCache.delete(originKey);
      }

      const responseHeaders = buildResponseHeaders(head.headers);
      if (method === "HEAD" || NULL_BODY_STATUSES.has(head.status)) {
        signal?.removeEventListener("abort", onAbort);
        const r = reader;
        reader = null;
        void r.cancel().catch(() => {});
        return new Response(null, { status: head.status, headers: responseHeaders });
      }

      const activeReader = reader;
      reader = null;
      const bodyStream = new ReadableStream<Uint8Array>({
        start: (controller) => {
          bodyController = controller;
        },
        pull: async (controller) => {
          if (signal?.aborted) {
            bodyController = null;
            signal.removeEventListener("abort", onAbort);
            await activeReader.cancel();
            controller.error(createAbortError(signal.reason));
            return;
          }
          try {
            const chunk = await activeReader.readFramedChunk(MAX_WT_HTTP_CHUNK_BYTES);
            if (chunk === null) {
              bodyController = null;
              signal?.removeEventListener("abort", onAbort);
              await activeReader.cancel();
              controller.close();
              return;
            }
            this.recordBytes(session.status, transportClass, 0, chunk.byteLength);
            controller.enqueue(chunk);
          } catch (cause) {
            bodyController = null;
            signal?.removeEventListener("abort", onAbort);
            await activeReader.cancel();
            controller.error(signal?.aborted ? createAbortError(signal.reason) : cause);
          }
        },
        cancel: async () => {
          bodyController = null;
          signal?.removeEventListener("abort", onAbort);
          await activeReader.cancel();
        },
      });

      return new Response(bodyStream, {
        status: head.status,
        headers: responseHeaders,
      });
    } catch (cause) {
      signal?.removeEventListener("abort", onAbort);
      cleanupTransport();
      if (signal?.aborted) {
        throw createAbortError(signal.reason);
      }
      const canFallback =
        !headersReceived && (IDEMPOTENT_HTTP_METHODS.has(method) || !wroteAnyBytes);
      if (canFallback) {
        session.status.directFallbackConnections += 1;
        return baseFetch(input, init);
      }
      throw cause;
    }
  }

  async handleNetworkChange(): Promise<void> {
    const sessions = Array.from(this.sessionsByTunnelKey.values());
    await Promise.all(
      sessions.map(async (session) => {
        if (session.closed) return;
        session.status.migrations += 1;
        try {
          const { reply, measuredRttMs } = await sendWtPing(
            session.wt,
            this.now(),
            NETWORK_CHANGE_PING_TIMEOUT_MS,
          );
          if (!session.closed) {
            applyPingTelemetry(session.status, reply, measuredRttMs);
          }
        } catch (cause) {
          this.teardownSession(session, cause instanceof Error ? cause.message : String(cause));
        }
      }),
    );
  }

  getTunnelStatuses(options?: {
    readonly includeHistory?: boolean;
  }): ReadonlyArray<DesktopQuicTunnelStatus> {
    const includeHistory = options?.includeHistory === true;
    const disabled = Array.from(this.disabledClasses);
    return Array.from(this.statusByOrigin.values()).map((record) => ({
      key: record.key,
      remoteHost: record.remoteHost,
      quicPort: record.quicPort,
      localHttpBaseUrl: record.localHttpBaseUrl,
      remoteAddr: record.remoteAddr,
      connected: record.connected,
      rttMs: record.rttMs,
      rawLossRate: record.rawLossRate,
      quicLossRate: record.quicLossRate,
      redundancyFactor: 1,
      packetsSent: record.packetsSent,
      duplicatesSent: 0,
      duplicatesDroppedRx: 0,
      reconnects: record.reconnects,
      migrations: record.migrations,
      negotiatedAlpn: WEBTRANSPORT_ALPN,
      directFallbackAvailable: true,
      directFallbackConnections: record.directFallbackConnections,
      ...(record.lastReconnectError === undefined
        ? {}
        : { lastReconnectError: record.lastReconnectError }),
      streamsControl: record.streamsByClass[0],
      streamsTerminal: record.streamsByClass[1],
      streamsRealtimeAudio: record.streamsByClass[2],
      streamsRealtimeMedia: record.streamsByClass[3],
      streamsPreviewTunnel: record.streamsByClass[4],
      bytesUp: record.bytesUp,
      bytesDown: record.bytesDown,
      bytesControl: record.classBytes[0],
      bytesTerminal: record.classBytes[1],
      bytesRealtimeAudio: record.classBytes[2],
      bytesRealtimeMedia: record.classBytes[3],
      bytesPreviewTunnel: record.classBytes[4],
      bytesBulkSnapshot: record.classBytes[5],
      bytesBulkFile: record.classBytes[6],
      rpcLaneStreams: [...record.rpcLaneStreams],
      rpcLaneBytes: [...record.rpcLaneBytes],
      rpcLaneActiveStreams: [...record.rpcLaneActiveStreams],
      disabledClasses: disabled,
      ...(includeHistory
        ? {
            history5m: [...record.history5m],
            history1h: [...record.history1h],
          }
        : {}),
    }));
  }

  dispose(): void {
    for (const session of Array.from(this.sessionsByTunnelKey.values())) {
      this.teardownSession(session);
    }
    this.cookieTicketCache.clear();
    this.inFlightCookieTickets.clear();
    this.listeners.clear();
  }
}
