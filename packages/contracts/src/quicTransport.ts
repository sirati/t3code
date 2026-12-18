import * as Schema from "effect/Schema";
import {
  TerminalAttachInput,
  TerminalAttachStreamEvent,
  TerminalObserveInput,
  TerminalResizeInput,
  TerminalSessionStatus,
  TerminalWriteInput,
} from "./terminal.ts";

/**
 * Semantic traffic classes shared between T3 server, T3 clients, and `t3-quic-core`.
 *
 * Instead of sniffing opaque byte streams, T3 declares what kind of workload each
 * stream or HTTP transfer carries so `quinn-flaky` and `quinn-bulk` apply the exact
 * right plane, QUIC stream priority, redundancy policy, and Zstd vs raw framing.
 */
export const QuicTransportClass = Schema.Literals([
  /** Main `/ws` orchestration RPCs, chat token streaming, approvals, auth, pings. */
  "control",
  /** Dedicated PTY terminal I/O (`/api/terminals/ws`), isolated from `/ws` RPCs. */
  "terminal",
  /** Real-time voice dictation (`/api/voice/stream`) and live TTS audio streams. */
  "realtime-audio",
  /** Headless Chromium preview frames (`/api/preview-stream/ws`); loss-tolerant video. */
  "realtime-media",
  /** Raw TCP local dev-server port forwarding (`/api/preview/tunnel`). */
  "preview-tunnel",
  /** Structured compressible snapshots, histories, diffs, transcripts, terminal scrollback. */
  "bulk-snapshot",
  /** Discrete files, attachments, media assets, and Android APK updates. */
  "bulk-file",
]);
export type QuicTransportClass = typeof QuicTransportClass.Type;

/**
 * Semantic bulk priority for `quinn-bulk` + `oxbulk-core` scheduling:
 * - `0` = critical initial UI paint (shell snapshot, active bounded thread, terminal history)
 * - `1` = interactive user-opened data (diffs, history pages, images/assets, uploads)
 * - `2` = background / large exports (transcripts, 108 MB Android APK, prefetch)
 */
export const QuicBulkPriority = Schema.Literals(["0", "1", "2"]);
export type QuicBulkPriority = typeof QuicBulkPriority.Type;

export const QuicBulkCompressionHint = Schema.Literals(["auto", "zstd", "raw"]);
export type QuicBulkCompressionHint = typeof QuicBulkCompressionHint.Type;

export const T3_TRANSPORT_CLASS_HEADER = "x-t3-transport-class" as const;
export const T3_BULK_PRIORITY_HEADER = "x-t3-bulk-priority" as const;
export const T3_BULK_COMPRESSION_HEADER = "x-t3-bulk-compression" as const;
/**
 * Injected on loopback upstream requests by `t3-quic-bridge` when a `t3-quic-bulk/1`
 * sidecar is active, telling T3's Node.js HTTP server to skip redundant gzip/zstd/br
 * compression on bulk responses so `oxbulk-core` compresses once in native Rust.
 */
export const T3_QUIC_BULK_ACTIVE_HEADER = "x-t3-quic-bulk" as const;

export const DEDICATED_TERMINAL_WS_PATH = "/api/terminals/ws" as const;
export const TERMINAL_HISTORY_ROUTE_PREFIX = "/api/terminals" as const;

const ALREADY_COMPRESSED_MIME_PREFIXES = ["image/", "video/", "audio/"] as const;
const ALREADY_COMPRESSED_EXACT_MIMES = new Set([
  "application/zip",
  "application/gzip",
  "application/x-gzip",
  "application/zstd",
  "application/x-bzip2",
  "application/x-xz",
  "application/x-7z-compressed",
  "application/vnd.android.package-archive",
  "application/pdf",
  "application/octet-stream",
  "font/woff",
  "font/woff2",
]);

/**
 * Classify whether a MIME type should use `oxbulk-core` seekable Zstd frames (`zstd`)
 * or skip compression (`raw`) because the payload is already compressed.
 */
export function classifyBulkCompressionForMime(
  mimeType: string | undefined,
): QuicBulkCompressionHint {
  if (!mimeType) return "auto";
  const normalized = mimeType.split(";", 1)[0]?.trim().toLowerCase() ?? "";
  if (!normalized) return "auto";
  if (
    normalized === "image/svg+xml" ||
    normalized === "image/bmp" ||
    normalized === "image/x-icon"
  ) {
    return "zstd";
  }
  if (
    normalized.startsWith("text/") ||
    normalized === "application/json" ||
    normalized === "application/javascript" ||
    normalized === "application/typescript" ||
    normalized === "application/xml" ||
    normalized.endsWith("+json") ||
    normalized.endsWith("+xml")
  ) {
    return "zstd";
  }
  if (
    ALREADY_COMPRESSED_EXACT_MIMES.has(normalized) ||
    ALREADY_COMPRESSED_MIME_PREFIXES.some((prefix) => normalized.startsWith(prefix))
  ) {
    return "raw";
  }
  return "auto";
}

/** Build the semantic bulk headers stamped by T3 server routes or upload clients. */
export function semanticBulkHeaders(input: {
  readonly transportClass: "bulk-snapshot" | "bulk-file";
  readonly priority: QuicBulkPriority;
  readonly compression?: QuicBulkCompressionHint;
}): Record<string, string> {
  return {
    [T3_TRANSPORT_CLASS_HEADER]: input.transportClass,
    [T3_BULK_PRIORITY_HEADER]: input.priority,
    [T3_BULK_COMPRESSION_HEADER]: input.compression ?? "auto",
  };
}

/**
 * Client-to-server frames on the dedicated `/api/terminals/ws` socket.
 *
 * Isolating PTY I/O from `/ws` gives each terminal its own QUIC stream at priority 85
 * (`TransportClass::Terminal`) so heavy build output never stalls orchestration RPCs.
 */
export const DedicatedTerminalWsClientMessage = Schema.Union([
  Schema.Struct({
    type: Schema.Literal("attach"),
    input: TerminalAttachInput,
  }),
  Schema.Struct({
    type: Schema.Literal("observe"),
    input: TerminalObserveInput,
  }),
  Schema.Struct({
    type: Schema.Literal("write"),
    requestId: Schema.optionalKey(Schema.String),
    input: TerminalWriteInput,
  }),
  Schema.Struct({
    type: Schema.Literal("resize"),
    requestId: Schema.optionalKey(Schema.String),
    input: TerminalResizeInput,
  }),
]);
export type DedicatedTerminalWsClientMessage = typeof DedicatedTerminalWsClientMessage.Type;

/** Server-to-client frames on the dedicated `/api/terminals/ws` socket. */
export const DedicatedTerminalWsServerMessage = Schema.Union([
  Schema.Struct({
    type: Schema.Literal("event"),
    event: TerminalAttachStreamEvent,
  }),
  Schema.Struct({
    type: Schema.Literal("ack"),
    requestId: Schema.String,
  }),
  Schema.Struct({
    type: Schema.Literal("error"),
    requestId: Schema.optionalKey(Schema.String),
    message: Schema.String,
  }),
]);
export type DedicatedTerminalWsServerMessage = typeof DedicatedTerminalWsServerMessage.Type;

/**
 * Response payload for `GET /api/terminals/:threadId/:terminalId/history`.
 * Served with `bulk-snapshot` P0 Zstd headers so large scrollback flies over `quinn-bulk`.
 */
export const TerminalHistorySnapshotResponse = Schema.Struct({
  threadId: Schema.String,
  terminalId: Schema.String,
  sessionGeneration: Schema.NullOr(Schema.String),
  lastSequence: Schema.NullOr(Schema.Number),
  status: TerminalSessionStatus,
  cols: Schema.Number,
  rows: Schema.Number,
  history: Schema.String,
  historyTruncated: Schema.Boolean,
});
export type TerminalHistorySnapshotResponse = typeof TerminalHistorySnapshotResponse.Type;
