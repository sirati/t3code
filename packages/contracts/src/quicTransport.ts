import * as Schema from "effect/Schema";
import { PortSchema, TrimmedNonEmptyString } from "./baseSchemas.ts";
import {
  TerminalAttachInput,
  TerminalAttachStreamEvent,
  TerminalObserveInput,
  TerminalResizeInput,
  TerminalSessionStatus,
  TerminalWriteInput,
} from "./terminal.ts";

export const QuicRedundancyMode = Schema.Literals(["auto", "1", "2", "3", "off"]);
export type QuicRedundancyMode = typeof QuicRedundancyMode.Type;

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
/** Logical RPC lane stamped on `POST /api/rpc/quic` requests over `STREAM_KIND_RPC_STREAM`. */
export const T3_RPC_LANE_HEADER = "x-t3-rpc-lane" as const;
export const QUIC_RPC_STREAM_PATH = "/api/rpc/quic" as const;
export const WEBTRANSPORT_ALPN = "h3" as const;
export const WEBTRANSPORT_PATH = "/t3-wt" as const;
export const QUIC_RPC_TICKET_HEADER = "x-t3-rpc-ticket" as const;

export const DEDICATED_TERMINAL_WS_PATH = "/api/terminals/ws" as const;
export const TERMINAL_HISTORY_ROUTE_PREFIX = "/api/terminals" as const;

/**
 * Logical RPC stream lanes carried on independent QUIC bidirectional streams
 * (`STREAM_KIND_RPC_STREAM = 0x07`) with RFC 9218 / Quinn priority isolation.
 *
 * Array order matches the wire byte ID (`0..6`) used by `t3-quic-core` and telemetry arrays.
 */
export const QUIC_RPC_LANES = [
  "rpc-actions",
  "rpc-config",
  "rpc-shell",
  "rpc-thread",
  "rpc-terminal",
  "rpc-reads",
  "rpc-telemetry",
] as const;

export const QuicRpcLane = Schema.Literals(QUIC_RPC_LANES);
export type QuicRpcLane = typeof QuicRpcLane.Type;

export const QUIC_RPC_LANE_PRIORITIES: Readonly<Record<QuicRpcLane, number>> = {
  "rpc-actions": 115,
  "rpc-config": 100,
  "rpc-shell": 95,
  "rpc-thread": 90,
  "rpc-terminal": 85,
  "rpc-reads": 60,
  "rpc-telemetry": 35,
};

export const QuicRpcStreamOpenRequestSchema = Schema.Struct({
  tunnelKey: Schema.String.check(Schema.isNonEmpty()),
  lane: QuicRpcLane,
  path: Schema.String.check(Schema.isNonEmpty()),
  headers: Schema.Record(Schema.String, Schema.String),
  body: Schema.String,
});
export type QuicRpcStreamOpenRequest = typeof QuicRpcStreamOpenRequestSchema.Type;

export const QuicRpcStreamEventSchema = Schema.Union([
  Schema.Struct({
    kind: Schema.Literal("open"),
    streamId: Schema.Number,
    status: Schema.Int,
    headers: Schema.optionalKey(Schema.Record(Schema.String, Schema.String)),
  }),
  Schema.Struct({
    kind: Schema.Literal("data"),
    streamId: Schema.Number,
    data: Schema.String,
  }),
  Schema.Struct({
    kind: Schema.Literal("end"),
    streamId: Schema.Number,
  }),
  Schema.Struct({
    kind: Schema.Literal("error"),
    streamId: Schema.Number,
    error: Schema.String,
    status: Schema.optionalKey(Schema.Int),
  }),
  Schema.Struct({
    kind: Schema.Literal("tunnel_closed"),
    tunnelKey: Schema.String,
    error: Schema.optionalKey(Schema.String),
  }),
]);
export type QuicRpcStreamEvent = typeof QuicRpcStreamEventSchema.Type;

/**
 * Explicit logical QUIC RPC lane overrides for non-default lanes and methods whose names
 * do not follow standard read/subscribe/action verb prefixes.
 */
const RPC_LANE_OVERRIDES: Readonly<Record<string, QuicRpcLane>> = {
  // rpc-config (Quinn priority 100)
  subscribeServerConfig: "rpc-config",
  "server.getConfig": "rpc-config",
  "server.getSettings": "rpc-config",
  subscribeServerLifecycle: "rpc-config",
  subscribeAuthAccess: "rpc-config",
  "workspaceProfiles.subscribeThreadStates": "rpc-config",

  // rpc-shell (Quinn priority 95)
  "orchestration.subscribeShell": "rpc-shell",
  "orchestration.getArchivedShellSnapshot": "rpc-shell",

  // rpc-thread (Quinn priority 90)
  "orchestration.subscribeThread": "rpc-thread",
  "peerLinks.subscribeThread": "rpc-thread",
  "orchestration.subscribeCommandOutput": "rpc-thread",
  "orchestration.subscribePromptSuggestion": "rpc-thread",
  "agentCity.postboxSubscribe": "rpc-thread",

  // rpc-terminal (Quinn priority 85)
  "terminal.attach": "rpc-terminal",
  "terminal.observe": "rpc-terminal",
  "terminal.write": "rpc-terminal",
  "terminal.resize": "rpc-terminal",

  // rpc-telemetry (Quinn priority 35) — non-subscribe telemetry queries
  "workflows.counts": "rpc-telemetry",
  "server.getStorageCleanupReport": "rpc-telemetry",
  "server.getDatabaseStorage": "rpc-telemetry",

  // rpc-actions (Quinn priority 115) — noun-like actions without an action-verb prefix
  "agentCity.mailboxSend": "rpc-actions",
  "device.action": "rpc-actions",
  "device.easAccount": "rpc-actions",
  "device.simlockIdentity": "rpc-actions",
  "server.probe": "rpc-actions",
};

const ACTION_VERB_PREFIX_RE =
  /^(?:accept|add|adjust|adopt|answer|apply|approve|bind|call|cancel|clear|clone|close|comment|commit|compact|complete|configure|connect|consume|create|delete|disable|dispatch|ensure|force|fork|generate|import|init|install|invalidate|launch|link|logout|move|mutate|open|pair|persist|prepare|publish|pull|react|reclaim|reconnect|refresh|remove|rename|reply|report|request|resize|respond|resume|retry|rotate|route|run|save|send|set|shutdown|signIn|signOut|signal|star|start|stop|store|submit|switch|test|uninstall|unlink|update|upload|upsert|write)(?:$|[A-Z.-])/;

/**
 * Deterministically classify an RPC method into its logical QUIC stream lane.
 */
export function classifyRpcLane(method: string): QuicRpcLane {
  const explicit = RPC_LANE_OVERRIDES[method];
  if (explicit !== undefined) return explicit;
  const firstDot = method.indexOf(".");
  const afterNamespace = firstDot === -1 ? method : method.slice(firstDot + 1);
  const lastSegment = method.slice(method.lastIndexOf(".") + 1);
  if (
    method.startsWith("subscribe") ||
    afterNamespace.startsWith("subscribe") ||
    lastSegment.startsWith("subscribe")
  ) {
    return "rpc-telemetry";
  }
  if (ACTION_VERB_PREFIX_RE.test(afterNamespace) || ACTION_VERB_PREFIX_RE.test(lastSegment)) {
    return "rpc-actions";
  }
  return "rpc-reads";
}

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

export const DesktopQuicTunnelEnsureInputSchema = Schema.Struct({
  remoteHost: TrimmedNonEmptyString,
  quicPort: PortSchema,
  fingerprintSha256: TrimmedNonEmptyString,
  alpn: Schema.optionalKey(TrimmedNonEmptyString),
  redundancyMode: Schema.optionalKey(QuicRedundancyMode),
  originHttpBaseUrl: Schema.optionalKey(TrimmedNonEmptyString),
  disabledClasses: Schema.optionalKey(Schema.Array(QuicTransportClass)),
  prefetchPaths: Schema.optionalKey(Schema.Array(TrimmedNonEmptyString)),
});
export type DesktopQuicTunnelEnsureInput = typeof DesktopQuicTunnelEnsureInputSchema.Type;

export const DesktopQuicTunnelEnsureResultSchema = Schema.Struct({
  tunnelKey: Schema.optionalKey(TrimmedNonEmptyString),
  localHttpBaseUrl: TrimmedNonEmptyString,
  localWsBaseUrl: TrimmedNonEmptyString,
  remoteAddr: TrimmedNonEmptyString,
  rttMs: Schema.Number,
  redundancyFactor: Schema.Int,
  bulkSidecar: Schema.optionalKey(Schema.Boolean),
  bulkPipelineDepth: Schema.optionalKey(Schema.Int),
  negotiatedAlpn: Schema.optionalKey(Schema.String),
  quicRpcStreams: Schema.optionalKey(Schema.Boolean),
});
export type DesktopQuicTunnelEnsureResult = typeof DesktopQuicTunnelEnsureResultSchema.Type;

export const DesktopQuicTelemetrySampleSchema = Schema.Struct({
  tsMs: Schema.Number,
  connected: Schema.Boolean,
  rttMs: Schema.Number,
  lossPct: Schema.Number,
  redundancyFactor: Schema.Number,
  bulkGoodputMbps: Schema.Number,
  bulkBytesPerSec: Schema.Number,
  videoFps: Schema.Number,
  videoDropPct: Schema.Number,
  deltaControl: Schema.Number,
  deltaTerminal: Schema.Number,
  deltaRealtimeAudio: Schema.Number,
  deltaRealtimeMedia: Schema.Number,
  deltaPreviewTunnel: Schema.Number,
  deltaBulkTransfers: Schema.Number,
  deltaVideoDelivered: Schema.Number,
  deltaVideoDropped: Schema.Number,
  deltaVideoFecRecovered: Schema.Number,
  /** Application bytes/s sent to the server over QUIC (all traffic types). */
  upBytesPerSec: Schema.optionalKey(Schema.Number),
  /** Application bytes/s received from the server over QUIC (all traffic types). */
  downBytesPerSec: Schema.optionalKey(Schema.Number),
  /**
   * Application bytes/s per traffic type, ordered like the QUIC wire class id: control,
   * terminal, realtime-audio, realtime-media, preview-tunnel, bulk-snapshot, bulk-file.
   */
  classBytesPerSec: Schema.optionalKey(Schema.Array(Schema.Number)),
});
export type DesktopQuicTelemetrySample = typeof DesktopQuicTelemetrySampleSchema.Type;

export const DesktopQuicTunnelStatusSchema = Schema.Struct({
  key: TrimmedNonEmptyString,
  remoteHost: TrimmedNonEmptyString,
  quicPort: PortSchema,
  localHttpBaseUrl: TrimmedNonEmptyString,
  remoteAddr: TrimmedNonEmptyString,
  connected: Schema.Boolean,
  rttMs: Schema.Number,
  rawLossRate: Schema.Number,
  quicLossRate: Schema.Number,
  redundancyFactor: Schema.Int,
  packetsSent: Schema.Number,
  duplicatesSent: Schema.Number,
  duplicatesDroppedRx: Schema.Number,
  reconnects: Schema.Number,
  migrations: Schema.Number,
  zeroRttAttempts: Schema.optionalKey(Schema.Number),
  zeroRttAccepted: Schema.optionalKey(Schema.Number),
  zeroRttPrefetchHits: Schema.optionalKey(Schema.Number),
  /** ALPN of the live session; `t3-quic/1` has no bulk sidecar, datagrams or per-type routing. */
  negotiatedAlpn: Schema.optionalKey(Schema.String),
  bulkReady: Schema.optionalKey(Schema.Boolean),
  bulkPipelineDepth: Schema.optionalKey(Schema.Int),
  bulkTransfersSent: Schema.optionalKey(Schema.Number),
  bulkTransfersReceived: Schema.optionalKey(Schema.Number),
  bulkBytesSent: Schema.optionalKey(Schema.Number),
  bulkBytesReceived: Schema.optionalKey(Schema.Number),
  bulkMdsParitiesSent: Schema.optionalKey(Schema.Number),
  bulkRetransmits: Schema.optionalKey(Schema.Number),
  bulkActiveTransfers: Schema.optionalKey(Schema.Number),
  bulkGoodputMbps: Schema.optionalKey(Schema.Number),
  bulkPriority0Transfers: Schema.optionalKey(Schema.Number),
  bulkBatchTransfers: Schema.optionalKey(Schema.Number),
  directFileTransfers: Schema.optionalKey(Schema.Number),
  bulkFileTransfers: Schema.optionalKey(Schema.Number),
  streamsControl: Schema.optionalKey(Schema.Number),
  streamsTerminal: Schema.optionalKey(Schema.Number),
  streamsRealtimeAudio: Schema.optionalKey(Schema.Number),
  streamsRealtimeMedia: Schema.optionalKey(Schema.Number),
  streamsPreviewTunnel: Schema.optionalKey(Schema.Number),
  /** Loopback connections served over the direct HTTPS origin path while QUIC was down. */
  directFallbackConnections: Schema.optionalKey(Schema.Number),
  /** Application bytes carried over QUIC since the tunnel started. */
  bytesUp: Schema.optionalKey(Schema.Number),
  bytesDown: Schema.optionalKey(Schema.Number),
  bytesControl: Schema.optionalKey(Schema.Number),
  bytesTerminal: Schema.optionalKey(Schema.Number),
  bytesRealtimeAudio: Schema.optionalKey(Schema.Number),
  bytesRealtimeMedia: Schema.optionalKey(Schema.Number),
  bytesPreviewTunnel: Schema.optionalKey(Schema.Number),
  bytesBulkSnapshot: Schema.optionalKey(Schema.Number),
  bytesBulkFile: Schema.optionalKey(Schema.Number),
  /** Per-RPC-lane stream totals indexed by `QUIC_RPC_LANES` (actions..telemetry). */
  rpcLaneStreams: Schema.optionalKey(Schema.Array(Schema.Number)),
  /** Per-RPC-lane byte totals (both directions) indexed by `QUIC_RPC_LANES`. */
  rpcLaneBytes: Schema.optionalKey(Schema.Array(Schema.Number)),
  /** Per-RPC-lane currently active stream counts indexed by `QUIC_RPC_LANES`. */
  rpcLaneActiveStreams: Schema.optionalKey(Schema.Array(Schema.Number)),
  /** A direct HTTPS/TCP origin forwarder keeps traffic flowing while the QUIC session is down. */
  directFallbackAvailable: Schema.optionalKey(Schema.Boolean),
  /** Error from the most recent failed QUIC re-dial, cleared on reconnect. */
  lastReconnectError: Schema.optionalKey(Schema.String),
  videoFramesSent: Schema.optionalKey(Schema.Number),
  videoFramesDelivered: Schema.optionalKey(Schema.Number),
  videoFramesDropped: Schema.optionalKey(Schema.Number),
  videoFecRecovered: Schema.optionalKey(Schema.Number),
  videoBytesSent: Schema.optionalKey(Schema.Number),
  videoBytesReceived: Schema.optionalKey(Schema.Number),
  disabledClasses: Schema.optionalKey(Schema.Array(QuicTransportClass)),
  history5m: Schema.optionalKey(Schema.Array(DesktopQuicTelemetrySampleSchema)),
  history1h: Schema.optionalKey(Schema.Array(DesktopQuicTelemetrySampleSchema)),
});
export type DesktopQuicTunnelStatus = typeof DesktopQuicTunnelStatusSchema.Type;
