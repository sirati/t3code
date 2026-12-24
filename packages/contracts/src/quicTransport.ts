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
/** Logical RPC lane stamped on `POST /api/rpc/quic` requests over `STREAM_KIND_RPC_STREAM`. */
export const T3_RPC_LANE_HEADER = "x-t3-rpc-lane" as const;
export const QUIC_RPC_STREAM_PATH = "/api/rpc/quic" as const;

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

/** Explicit logical QUIC RPC lane assignment for every method in `WsRpcGroup`. */
export const RPC_LANE_BY_METHOD: Readonly<Record<string, QuicRpcLane>> = {
  // rpc-config (Quinn priority 100)
  subscribeServerConfig: "rpc-config",
  "server.getConfig": "rpc-config",
  "server.getSettings": "rpc-config",
  subscribeServerLifecycle: "rpc-config",
  subscribeAuthAccess: "rpc-config",
  "workspaceProfiles.subscribeThreadStates": "rpc-config",
  "workspaceProfiles.listThreadStates": "rpc-config",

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

  // rpc-telemetry (Quinn priority 35)
  subscribeResourceTelemetry: "rpc-telemetry",
  subscribeVcsStatus: "rpc-telemetry",
  subscribeVcsBranch: "rpc-telemetry",
  subscribeProjectClones: "rpc-telemetry",
  subscribeWorktreeSetup: "rpc-telemetry",
  subscribePreviewEvents: "rpc-telemetry",
  subscribeHtmlPreviewTheme: "rpc-telemetry",
  subscribeDiscoveredLocalServers: "rpc-telemetry",
  subscribeTerminalMetadata: "rpc-telemetry",
  subscribeDeviceState: "rpc-telemetry",
  "workflows.subscribe": "rpc-telemetry",
  "workflows.counts": "rpc-telemetry",
  "scheduledTasks.subscribe": "rpc-telemetry",
  "homeWidgets.subscribe": "rpc-telemetry",
  "pullRequests.subscribeRefreshes": "rpc-telemetry",
  "pullRequests.subscribeLinkedThreadRefreshes": "rpc-telemetry",
  "server.getStorageCleanupReport": "rpc-telemetry",
  "server.getDatabaseStorage": "rpc-telemetry",
  "provider.auth.subscribe": "rpc-telemetry",
  "provider.install.subscribe": "rpc-telemetry",
  "provider.chatgpt.handoff.subscribe": "rpc-telemetry",

  // rpc-reads (Quinn priority 60)
  "agentCity.get": "rpc-reads",
  "agentCity.list": "rpc-reads",
  "agentCity.mailboxList": "rpc-reads",
  "agentCity.mailboxRead": "rpc-reads",
  "agentCity.postboxGetState": "rpc-reads",
  "agentSessions.scan": "rpc-reads",
  "cloud.getRelayClientStatus": "rpc-reads",
  "device.detail": "rpc-reads",
  "device.list": "rpc-reads",
  "filesystem.browse": "rpc-reads",
  "filesystem.getMetadata": "rpc-reads",
  "git.resolvePullRequest": "rpc-reads",
  "issueTrackers.list": "rpc-reads",
  "issues.candidates": "rpc-reads",
  "issues.comments": "rpc-reads",
  "issues.detail": "rpc-reads",
  "issues.linkedThreads": "rpc-reads",
  "issues.list": "rpc-reads",
  "issues.summaries": "rpc-reads",
  "issues.templates": "rpc-reads",
  "mcpApps.readResource": "rpc-reads",
  "mcpApps.toolInfo": "rpc-reads",
  "mcpGateway.serverIcons": "rpc-reads",
  "mcpGateway.servers": "rpc-reads",
  "orchestration.getFullThreadDiff": "rpc-reads",
  "orchestration.getNativeChildWork": "rpc-reads",
  "orchestration.getOlderSettledThreads": "rpc-reads",
  "orchestration.getThreadFamily": "rpc-reads",
  "orchestration.getThreadLinkMetadata": "rpc-reads",
  "orchestration.getThreadProjection": "rpc-reads",
  "orchestration.getThreadTitles": "rpc-reads",
  "orchestration.getTurnDiff": "rpc-reads",
  "orchestration.getTurnItem": "rpc-reads",
  "orchestration.getWorkflowScript": "rpc-reads",
  "orchestration.getWorktreeThreadIds": "rpc-reads",
  "orchestration.searchThread": "rpc-reads",
  "orchestration.searchThreadStream": "rpc-reads",
  "orchestration.searchThreads": "rpc-reads",
  "peerLinks.list": "rpc-reads",
  "peerLinks.names": "rpc-reads",
  "peerLinks.threadHistoryPage": "rpc-reads",
  "peerLinks.threadItem": "rpc-reads",
  "preview.list": "rpc-reads",
  "projects.listEntries": "rpc-reads",
  "projects.listIgnoredFiles": "rpc-reads",
  "projects.readFile": "rpc-reads",
  "projects.searchContents": "rpc-reads",
  "projects.searchEntries": "rpc-reads",
  "pullRequests.activity": "rpc-reads",
  "pullRequests.artifacts": "rpc-reads",
  "pullRequests.changeBreakdown": "rpc-reads",
  "pullRequests.checks": "rpc-reads",
  "pullRequests.detail": "rpc-reads",
  "pullRequests.diffFileContents": "rpc-reads",
  "pullRequests.filesViewed": "rpc-reads",
  "pullRequests.filterOptions": "rpc-reads",
  "pullRequests.labelCandidates": "rpc-reads",
  "pullRequests.linkedThreads": "rpc-reads",
  "pullRequests.list": "rpc-reads",
  "pullRequests.listStats": "rpc-reads",
  "pullRequests.preview": "rpc-reads",
  "pullRequests.reviewGuide": "rpc-reads",
  "pullRequests.reviewerCandidates": "rpc-reads",
  "pullRequests.routing": "rpc-reads",
  "pullRequests.routingIdentity": "rpc-reads",
  "pullRequests.stack": "rpc-reads",
  "pullRequests.summary": "rpc-reads",
  "pullRequests.threadComments": "rpc-reads",
  "review.getBranchCommits": "rpc-reads",
  "review.getDiffFileContents": "rpc-reads",
  "review.getDiffPreview": "rpc-reads",
  "scheduledTasks.getWebhookDelivery": "rpc-reads",
  "scheduledTasks.listWebhookDeliveries": "rpc-reads",
  "server.checkOtlpEndpoint": "rpc-reads",
  "server.checkSecretSource": "rpc-reads",
  "server.discoverSourceControl": "rpc-reads",
  "server.getHostResources": "rpc-reads",
  "server.getNpmRelease": "rpc-reads",
  "server.getProcessDiagnostics": "rpc-reads",
  "server.getProcessResourceHistory": "rpc-reads",
  "server.getProviderRuntimeModeLimits": "rpc-reads",
  "server.getResourceTelemetryHistory": "rpc-reads",
  "server.getTraceDiagnostics": "rpc-reads",
  "server.getUsageSummary": "rpc-reads",
  "server.listAcpRegistryProviders": "rpc-reads",
  "server.listAcpRegistrySessions": "rpc-reads",
  "server.listTextGeneratorModels": "rpc-reads",
  "server.searchAcpRegistry": "rpc-reads",
  "sourceControl.appAccess": "rpc-reads",
  "sourceControl.lookupRepository": "rpc-reads",
  "sourceControl.starred": "rpc-reads",
  "threadHandoff.options": "rpc-reads",
  "tools.agentMcpServers": "rpc-reads",
  "tools.list": "rpc-reads",
  "vcs.listRefs": "rpc-reads",
  "workflows.about": "rpc-reads",
  "workflows.get": "rpc-reads",
  "workflows.getDefinition": "rpc-reads",
  "workspace.layoutCommands": "rpc-reads",
  "workspace.listFolders": "rpc-reads",
  "workspace.scanFolders": "rpc-reads",
  "workspace.taskFolder": "rpc-reads",

  // rpc-actions (Quinn priority 115)
  "agentCity.compactThread": "rpc-actions",
  "agentCity.create": "rpc-actions",
  "agentCity.forkHandoff": "rpc-actions",
  "agentCity.forkLoopRun": "rpc-actions",
  "agentCity.mailboxSend": "rpc-actions",
  "agentCity.routeMessage": "rpc-actions",
  "agentFeedback.answerRequest": "rpc-actions",
  "agentSessions.import": "rpc-actions",
  "assets.createUrl": "rpc-actions",
  "assets.persistChatAttachments": "rpc-actions",
  "attachments.createUploadUrl": "rpc-actions",
  "attachments.delete": "rpc-actions",
  "cloud.installRelayClient": "rpc-actions",
  "device.action": "rpc-actions",
  "device.close": "rpc-actions",
  "device.configure": "rpc-actions",
  "device.easAccount": "rpc-actions",
  "device.open": "rpc-actions",
  "device.shutdown": "rpc-actions",
  "device.simlockIdentity": "rpc-actions",
  "device.testHost": "rpc-actions",
  "git.preparePullRequestThread": "rpc-actions",
  "git.runStackedAction": "rpc-actions",
  "guestShare.create": "rpc-actions",
  "homeWidgets.applyEdits": "rpc-actions",
  "homeWidgets.delete": "rpc-actions",
  "issueTrackers.bindProject": "rpc-actions",
  "issueTrackers.connect": "rpc-actions",
  "issues.comment": "rpc-actions",
  "issues.create": "rpc-actions",
  "issues.react": "rpc-actions",
  "issues.setState": "rpc-actions",
  "issues.update": "rpc-actions",
  "mcpApps.callTool": "rpc-actions",
  "mcpApps.updateModelContext": "rpc-actions",
  "mcpGateway.signIn.complete": "rpc-actions",
  "mcpGateway.signIn.start": "rpc-actions",
  "mcpGateway.signOut": "rpc-actions",
  "orchestration.dispatchCommand": "rpc-actions",
  "orchestration.forceStopThread": "rpc-actions",
  "orchestration.launchThread": "rpc-actions",
  "orchestration.stopWorkflow": "rpc-actions",
  "peerLinks.answerRequest": "rpc-actions",
  "peerLinks.link": "rpc-actions",
  "peerLinks.pairClient": "rpc-actions",
  "peerLinks.pairLink": "rpc-actions",
  "peerLinks.unlink": "rpc-actions",
  "preview.adjust": "rpc-actions",
  "preview.clearProfile": "rpc-actions",
  "preview.close": "rpc-actions",
  "preview.open": "rpc-actions",
  "preview.reportProfiles": "rpc-actions",
  "preview.reportStatus": "rpc-actions",
  "preview.resize": "rpc-actions",
  "preview.stopLocalServer": "rpc-actions",
  "projectClone.cancel": "rpc-actions",
  "projectClone.retry": "rpc-actions",
  "projectClone.start": "rpc-actions",
  "projects.createFromThread": "rpc-actions",
  "projects.createNew": "rpc-actions",
  "projects.ensureScratch": "rpc-actions",
  "projects.mutate": "rpc-actions",
  "projects.writeFile": "rpc-actions",
  "provider.auth.cancel": "rpc-actions",
  "provider.auth.complete": "rpc-actions",
  "provider.auth.logout": "rpc-actions",
  "provider.auth.removeMethod": "rpc-actions",
  "provider.auth.respond": "rpc-actions",
  "provider.auth.start": "rpc-actions",
  "provider.chatgpt.import-profile": "rpc-actions",
  "provider.chatgpt.reconnect-profile": "rpc-actions",
  "provider.consumeResetCredit": "rpc-actions",
  "provider.install.cancel": "rpc-actions",
  "provider.install.remove": "rpc-actions",
  "provider.install.start": "rpc-actions",
  "provider.mcpSignIn.complete": "rpc-actions",
  "provider.mcpSignIn.start": "rpc-actions",
  "provider.uploadFeedback": "rpc-actions",
  "pullRequests.comment": "rpc-actions",
  "pullRequests.generateReviewGuide": "rpc-actions",
  "pullRequests.invalidate": "rpc-actions",
  "pullRequests.replyToThread": "rpc-actions",
  "pullRequests.reportState": "rpc-actions",
  "pullRequests.requestReviewers": "rpc-actions",
  "pullRequests.runAction": "rpc-actions",
  "pullRequests.setFilesViewed": "rpc-actions",
  "pullRequests.setLabels": "rpc-actions",
  "pullRequests.setReaction": "rpc-actions",
  "pullRequests.setThreadResolution": "rpc-actions",
  "pullRequests.submitReview": "rpc-actions",
  "pullRequests.update": "rpc-actions",
  "pullRequests.updateComment": "rpc-actions",
  "scheduledTasks.delete": "rpc-actions",
  "scheduledTasks.rotateWebhookToken": "rpc-actions",
  "scheduledTasks.runNow": "rpc-actions",
  "scheduledTasks.setEnabled": "rpc-actions",
  "scheduledTasks.upsert": "rpc-actions",
  "secrets.answerRequest": "rpc-actions",
  "secrets.storePasted": "rpc-actions",
  "server.acceptAcpRegistryUrlAuth": "rpc-actions",
  "server.commitDesktopUpdate": "rpc-actions",
  "server.deleteAcpRegistrySession": "rpc-actions",
  "server.disableAcpRegistryProvider": "rpc-actions",
  "server.importAcpRegistrySession": "rpc-actions",
  "server.logoutAcpRegistry": "rpc-actions",
  "server.prepareAcpRegistryAgent": "rpc-actions",
  "server.prepareTriage": "rpc-actions",
  "server.probe": "rpc-actions",
  "server.reclaimDatabaseSpace": "rpc-actions",
  "server.refreshProviders": "rpc-actions",
  "server.refreshUsageRates": "rpc-actions",
  "server.removeKeybinding": "rpc-actions",
  "server.reportClientActivity": "rpc-actions",
  "server.retryResourceTelemetry": "rpc-actions",
  "server.runStorageCleanup": "rpc-actions",
  "server.setAcpRegistryProvider": "rpc-actions",
  "server.signalProcess": "rpc-actions",
  "server.uninstallAcpRegistryManagedBinary": "rpc-actions",
  "server.updateProvider": "rpc-actions",
  "server.updateServer": "rpc-actions",
  "server.updateServerWithProgress": "rpc-actions",
  "server.updateSettings": "rpc-actions",
  "server.upsertKeybinding": "rpc-actions",
  "shell.openInEditor": "rpc-actions",
  "sourceControl.cloneRepository": "rpc-actions",
  "sourceControl.publishHost": "rpc-actions",
  "sourceControl.publishRepository": "rpc-actions",
  "sourceControl.signInCancel": "rpc-actions",
  "sourceControl.signInStart": "rpc-actions",
  "sourceControl.signInWait": "rpc-actions",
  "sourceControl.star": "rpc-actions",
  "terminal.clear": "rpc-actions",
  "terminal.close": "rpc-actions",
  "terminal.open": "rpc-actions",
  "threadHandoff.adopt": "rpc-actions",
  "threadHandoff.cancel": "rpc-actions",
  "threadHandoff.start": "rpc-actions",
  "threads.moveWorkspace": "rpc-actions",
  "vcs.createRef": "rpc-actions",
  "vcs.createWorktree": "rpc-actions",
  "vcs.init": "rpc-actions",
  "vcs.pull": "rpc-actions",
  "vcs.refreshBranch": "rpc-actions",
  "vcs.refreshStatus": "rpc-actions",
  "vcs.removeWorktree": "rpc-actions",
  "vcs.switchRef": "rpc-actions",
  "workflows.answer": "rpc-actions",
  "workflows.cancel": "rpc-actions",
  "workflows.deleteDefinition": "rpc-actions",
  "workflows.resume": "rpc-actions",
  "workflows.saveDefinition": "rpc-actions",
  "workspace.addTaskFolderRepository": "rpc-actions",
  "workspace.approveLayoutCommands": "rpc-actions",
  "workspaceProfiles.create": "rpc-actions",
  "workspaceProfiles.delete": "rpc-actions",
  "workspaceProfiles.rename": "rpc-actions",
  "workspaceProfiles.setDefault": "rpc-actions",
  "workspaceProfiles.setThreadVisibility": "rpc-actions",
  "worktreeSetup.cancel": "rpc-actions",
};

/**
 * Deterministically classify an RPC method into its logical QUIC stream lane.
 */
export function classifyRpcLane(method: string): QuicRpcLane {
  const explicit = RPC_LANE_BY_METHOD[method];
  if (explicit !== undefined) return explicit;
  if (method.startsWith("subscribe") || method.endsWith(".subscribe")) {
    return "rpc-telemetry";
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
