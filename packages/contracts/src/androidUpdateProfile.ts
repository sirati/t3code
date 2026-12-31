import * as Schema from "effect/Schema";

export const T3_UPDATE_TRANSFER_ID_HEADER = "x-t3-update-transfer-id" as const;
export const T3_QUIC_SERVER_PROFILE_HEADER = "x-t3-quic-server-profile" as const;
export const T3_QUIC_SERVER_PROFILE_TOKEN_HEADER = "x-t3-quic-server-profile-token" as const;
export const T3_QUIC_PROXY_HEADER = "x-t3-quic-proxy" as const;

export const ANDROID_UPDATE_PROFILE_SCHEMA_VERSION = 1 as const;
export const ANDROID_UPDATE_PROFILE_MAX_BODY_BYTES = 2 * 1024 * 1024;
export const ANDROID_UPDATE_PROFILE_MAX_SAMPLES = 1_200;
export const ANDROID_UPDATE_PROFILE_MAX_STALLS = 200;
export const ANDROID_UPDATE_PROFILE_MAX_EVENTS = 200;
export const ANDROID_UPDATE_PROFILE_RETENTION_LIMIT = 50;

export const ANDROID_UPDATE_TRANSFER_ID_REGEX = /^[a-zA-Z0-9_-]{8,96}$/;

export function isValidAndroidUpdateTransferId(value: string): boolean {
  return ANDROID_UPDATE_TRANSFER_ID_REGEX.test(value);
}

export function sanitizeAndroidUpdateTransferId(
  value: string | null | undefined,
): string | undefined {
  if (typeof value !== "string") return undefined;
  const trimmed = value.trim();
  return ANDROID_UPDATE_TRANSFER_ID_REGEX.test(trimmed) ? trimmed : undefined;
}

const FiniteNumber = Schema.Number.check(Schema.isFinite());
const NonNegativeNumber = Schema.Number.check(Schema.isFinite(), Schema.isGreaterThanOrEqualTo(0));

export const AndroidUpdateProfileRole = Schema.Literals(["client", "server_quic", "server_http"]);
export type AndroidUpdateProfileRole = typeof AndroidUpdateProfileRole.Type;

export const AndroidUpdateProfileStatus = Schema.Literals([
  "completed",
  "failed",
  "aborted",
  "fallback",
]);
export type AndroidUpdateProfileStatus = typeof AndroidUpdateProfileStatus.Type;

export const AndroidUpdateProfileTransport = Schema.Literals(["quic-bulk", "quic", "https"]);
export type AndroidUpdateProfileTransport = typeof AndroidUpdateProfileTransport.Type;

export const AndroidUpdateProfilePhase = Schema.Literals([
  "handshake",
  "lane_wait",
  "upstream_read",
  "fec_encode",
  "fec_decode",
  "quic_write",
  "quic_read",
  "disk_write",
  "disk_read",
  "https_read",
  "downstream_backpressure",
  "finishing",
  "verifying",
  "idle",
]);
export type AndroidUpdateProfilePhase = typeof AndroidUpdateProfilePhase.Type;

export const QuinnStatsSnapshot = Schema.Struct({
  rttMs: NonNegativeNumber,
  minRttMs: Schema.optionalKey(NonNegativeNumber),
  cwnd: NonNegativeNumber,
  mtu: NonNegativeNumber,
  blackHoles: NonNegativeNumber,
  congestionEvents: NonNegativeNumber,
  lostPackets: NonNegativeNumber,
  lostBytes: NonNegativeNumber,
  sentPackets: NonNegativeNumber,
  udpTxDatagrams: NonNegativeNumber,
  udpRxDatagrams: NonNegativeNumber,
  udpTxBytes: NonNegativeNumber,
  udpRxBytes: NonNegativeNumber,
  dataBlockedTx: NonNegativeNumber,
  dataBlockedRx: NonNegativeNumber,
  streamDataBlockedTx: NonNegativeNumber,
  streamDataBlockedRx: NonNegativeNumber,
  maxDataTx: NonNegativeNumber,
  maxDataRx: NonNegativeNumber,
  maxStreamDataTx: NonNegativeNumber,
  maxStreamDataRx: NonNegativeNumber,
  resetStreamTx: NonNegativeNumber,
  resetStreamRx: NonNegativeNumber,
  stopSendingTx: NonNegativeNumber,
  stopSendingRx: NonNegativeNumber,
  pathChallengeTx: NonNegativeNumber,
  pathChallengeRx: NonNegativeNumber,
  datagramTx: Schema.optionalKey(NonNegativeNumber),
  datagramRx: Schema.optionalKey(NonNegativeNumber),
  acksTx: Schema.optionalKey(NonNegativeNumber),
  acksRx: Schema.optionalKey(NonNegativeNumber),
  closed: Schema.optionalKey(Schema.Boolean),
});
export type QuinnStatsSnapshot = typeof QuinnStatsSnapshot.Type;

export const QuinnConnectionPairSnapshot = Schema.Struct({
  primary: Schema.optionalKey(Schema.NullOr(QuinnStatsSnapshot)),
  bulk: Schema.optionalKey(Schema.NullOr(QuinnStatsSnapshot)),
});
export type QuinnConnectionPairSnapshot = typeof QuinnConnectionPairSnapshot.Type;

export const BulkStateSnapshot = Schema.Struct({
  bulkReady: Schema.optionalKey(Schema.Boolean),
  bulkPipelineDepth: Schema.optionalKey(NonNegativeNumber),
  bulkActiveTransfers: Schema.optionalKey(NonNegativeNumber),
  bulkTransfersSent: Schema.optionalKey(NonNegativeNumber),
  bulkTransfersReceived: Schema.optionalKey(NonNegativeNumber),
  bulkBytesSent: Schema.optionalKey(NonNegativeNumber),
  bulkBytesReceived: Schema.optionalKey(NonNegativeNumber),
  bulkMdsParitiesSent: Schema.optionalKey(NonNegativeNumber),
  bulkRetransmits: Schema.optionalKey(NonNegativeNumber),
  redundancyFactor: Schema.optionalKey(NonNegativeNumber),
  rawLossRate: Schema.optionalKey(NonNegativeNumber),
  quicLossRate: Schema.optionalKey(NonNegativeNumber),
  flakyDuplicatesSent: Schema.optionalKey(NonNegativeNumber),
  flakyDuplicatesDroppedRx: Schema.optionalKey(NonNegativeNumber),
  ccPacingRateBps: Schema.optionalKey(NonNegativeNumber),
  ccBwEstBps: Schema.optionalKey(NonNegativeNumber),
  ccPClean: Schema.optionalKey(NonNegativeNumber),
  ccMinRttMs: Schema.optionalKey(NonNegativeNumber),
  ccSrttMs: Schema.optionalKey(NonNegativeNumber),
  ccCongested: Schema.optionalKey(Schema.Boolean),
  ccBlackoutFrozen: Schema.optionalKey(Schema.Boolean),
  ccDelayTargetMode: Schema.optionalKey(Schema.Boolean),
  usedUniFallback: Schema.optionalKey(Schema.Boolean),
  compressionHint: Schema.optionalKey(Schema.NullOr(Schema.String)),
  bulkConfigCompression: Schema.optionalKey(Schema.NullOr(Schema.String)),
  transferMdsParitiesSent: Schema.optionalKey(NonNegativeNumber),
  transferRetransmits: Schema.optionalKey(NonNegativeNumber),
  transferRamDrops: Schema.optionalKey(NonNegativeNumber),
});
export type BulkStateSnapshot = typeof BulkStateSnapshot.Type;

export const TransferWaitBreakdownMs = Schema.Struct({
  upstreamReadWaitMs: Schema.optionalKey(NonNegativeNumber),
  spoolWriteMs: Schema.optionalKey(NonNegativeNumber),
  quicWriteWaitMs: Schema.optionalKey(NonNegativeNumber),
  quicReadWaitMs: Schema.optionalKey(NonNegativeNumber),
  fecEncodeMs: Schema.optionalKey(NonNegativeNumber),
  fecDecodeMs: Schema.optionalKey(NonNegativeNumber),
  diskWriteMs: Schema.optionalKey(NonNegativeNumber),
  diskReadMs: Schema.optionalKey(NonNegativeNumber),
  verifyHashMs: Schema.optionalKey(NonNegativeNumber),
  progressCallbackMs: Schema.optionalKey(NonNegativeNumber),
  httpReadWaitMs: Schema.optionalKey(NonNegativeNumber),
  downstreamWriteWaitMs: Schema.optionalKey(NonNegativeNumber),
});
export type TransferWaitBreakdownMs = typeof TransferWaitBreakdownMs.Type;

export const TransferTimelineSample = Schema.Struct({
  tMs: NonNegativeNumber,
  bytes: NonNegativeNumber,
  deltaBytes: NonNegativeNumber,
  rateMbps: NonNegativeNumber,
  phase: AndroidUpdateProfilePhase,
  wireBytes: Schema.optionalKey(NonNegativeNumber),
  waitsMs: Schema.optionalKey(TransferWaitBreakdownMs),
  quinn: Schema.optionalKey(Schema.NullOr(QuinnConnectionPairSnapshot)),
  bulk: Schema.optionalKey(Schema.NullOr(BulkStateSnapshot)),
});
export type TransferTimelineSample = typeof TransferTimelineSample.Type;

export const TransferStallEvent = Schema.Struct({
  startMs: NonNegativeNumber,
  endMs: NonNegativeNumber,
  durationMs: NonNegativeNumber,
  bytesAtStart: NonNegativeNumber,
  bytesAtEnd: NonNegativeNumber,
  where: Schema.String,
  quinnAtStart: Schema.optionalKey(Schema.NullOr(QuinnConnectionPairSnapshot)),
  quinnAtEnd: Schema.optionalKey(Schema.NullOr(QuinnConnectionPairSnapshot)),
  bulkAtStart: Schema.optionalKey(Schema.NullOr(BulkStateSnapshot)),
  bulkAtEnd: Schema.optionalKey(Schema.NullOr(BulkStateSnapshot)),
  note: Schema.optionalKey(Schema.NullOr(Schema.String)),
});
export type TransferStallEvent = typeof TransferStallEvent.Type;

export const TransferProtocolEvent = Schema.Struct({
  atMs: NonNegativeNumber,
  kind: Schema.String,
  detail: Schema.optionalKey(Schema.NullOr(Schema.String)),
});
export type TransferProtocolEvent = typeof TransferProtocolEvent.Type;

export const TransferMilestones = Schema.Struct({
  ensureTunnelStartMs: Schema.optionalKey(Schema.NullOr(FiniteNumber)),
  ensureTunnelDoneMs: Schema.optionalKey(Schema.NullOr(FiniteNumber)),
  requestSentMs: Schema.optionalKey(Schema.NullOr(NonNegativeNumber)),
  headersReceivedMs: Schema.optionalKey(Schema.NullOr(NonNegativeNumber)),
  firstByteMs: Schema.optionalKey(Schema.NullOr(NonNegativeNumber)),
  downloadDoneMs: Schema.optionalKey(Schema.NullOr(NonNegativeNumber)),
  sha256StartMs: Schema.optionalKey(Schema.NullOr(NonNegativeNumber)),
  sha256DoneMs: Schema.optionalKey(Schema.NullOr(NonNegativeNumber)),
  verifyApkStartMs: Schema.optionalKey(Schema.NullOr(NonNegativeNumber)),
  verifyApkDoneMs: Schema.optionalKey(Schema.NullOr(NonNegativeNumber)),
  cacheCommitMs: Schema.optionalKey(Schema.NullOr(NonNegativeNumber)),
  fallbackTriggeredMs: Schema.optionalKey(Schema.NullOr(NonNegativeNumber)),
  fallbackReason: Schema.optionalKey(Schema.NullOr(Schema.String)),
  retryAttempts: Schema.optionalKey(NonNegativeNumber),
  streamAcceptedMs: Schema.optionalKey(Schema.NullOr(NonNegativeNumber)),
  upstreamRequestStartMs: Schema.optionalKey(Schema.NullOr(NonNegativeNumber)),
  upstreamHeadersMs: Schema.optionalKey(Schema.NullOr(NonNegativeNumber)),
  firstUpstreamChunkMs: Schema.optionalKey(Schema.NullOr(NonNegativeNumber)),
  upstreamDoneMs: Schema.optionalKey(Schema.NullOr(NonNegativeNumber)),
  bulkSidecarReadyMs: Schema.optionalKey(Schema.NullOr(NonNegativeNumber)),
  bulkPrepStartMs: Schema.optionalKey(Schema.NullOr(NonNegativeNumber)),
  bulkPrepDoneMs: Schema.optionalKey(Schema.NullOr(NonNegativeNumber)),
  firstQuicWriteMs: Schema.optionalKey(Schema.NullOr(NonNegativeNumber)),
  streamFinishStartMs: Schema.optionalKey(Schema.NullOr(NonNegativeNumber)),
  streamFinishDoneMs: Schema.optionalKey(Schema.NullOr(NonNegativeNumber)),
  requestReceivedMs: Schema.optionalKey(Schema.NullOr(NonNegativeNumber)),
  fileOpenMs: Schema.optionalKey(Schema.NullOr(NonNegativeNumber)),
  firstChunkReadMs: Schema.optionalKey(Schema.NullOr(NonNegativeNumber)),
  firstChunkEmittedMs: Schema.optionalKey(Schema.NullOr(NonNegativeNumber)),
  streamDoneMs: Schema.optionalKey(Schema.NullOr(NonNegativeNumber)),
  abortedMs: Schema.optionalKey(Schema.NullOr(NonNegativeNumber)),
});
export type TransferMilestones = typeof TransferMilestones.Type;

export const AndroidUpdateDeviceContext = Schema.Struct({
  fromVersionCode: Schema.optionalKey(Schema.NullOr(NonNegativeNumber)),
  fromVersionName: Schema.optionalKey(Schema.NullOr(Schema.String)),
  toVersionCode: Schema.optionalKey(Schema.NullOr(NonNegativeNumber)),
  toVersionName: Schema.optionalKey(Schema.NullOr(Schema.String)),
  targetSha256: Schema.optionalKey(Schema.NullOr(Schema.String)),
  androidSdk: Schema.optionalKey(Schema.NullOr(NonNegativeNumber)),
  deviceModel: Schema.optionalKey(Schema.NullOr(Schema.String)),
  activeNetworkType: Schema.optionalKey(Schema.NullOr(Schema.String)),
  originHost: Schema.optionalKey(Schema.NullOr(Schema.String)),
});
export type AndroidUpdateDeviceContext = typeof AndroidUpdateDeviceContext.Type;

export const AndroidUpdateSideProfileBase = Schema.Struct({
  schemaVersion: Schema.Literal(ANDROID_UPDATE_PROFILE_SCHEMA_VERSION),
  transferId: Schema.String.check(Schema.isPattern(ANDROID_UPDATE_TRANSFER_ID_REGEX)),
  role: AndroidUpdateProfileRole,
  attemptIndex: Schema.optionalKey(NonNegativeNumber),
  startedAtMs: NonNegativeNumber,
  finishedAtMs: NonNegativeNumber,
  durationMs: NonNegativeNumber,
  status: AndroidUpdateProfileStatus,
  error: Schema.NullOr(Schema.String),
  transport: AndroidUpdateProfileTransport,
  path: Schema.String,
  expectedBytes: Schema.optionalKey(Schema.NullOr(NonNegativeNumber)),
  transferredBytes: NonNegativeNumber,
  wireBytes: Schema.optionalKey(Schema.NullOr(NonNegativeNumber)),
  rangeHeader: Schema.optionalKey(Schema.NullOr(Schema.String)),
  offsetBytes: Schema.optionalKey(Schema.NullOr(NonNegativeNumber)),
  avgGoodputMbps: NonNegativeNumber,
  peakSampleMbps: NonNegativeNumber,
  timeToFirstByteMs: Schema.optionalKey(Schema.NullOr(NonNegativeNumber)),
  stallCount250ms: NonNegativeNumber,
  stallCount1000ms: NonNegativeNumber,
  maxStallMs: NonNegativeNumber,
  totalStalledMs: NonNegativeNumber,
  sampleIntervalMs: Schema.optionalKey(NonNegativeNumber),
  sampleStride: Schema.optionalKey(NonNegativeNumber),
  milestones: Schema.optionalKey(TransferMilestones),
  device: Schema.optionalKey(AndroidUpdateDeviceContext),
  waitsMs: Schema.optionalKey(TransferWaitBreakdownMs),
  finalQuinn: Schema.optionalKey(Schema.NullOr(QuinnConnectionPairSnapshot)),
  finalBulk: Schema.optionalKey(Schema.NullOr(BulkStateSnapshot)),
  samples: Schema.Array(TransferTimelineSample),
  stalls: Schema.Array(TransferStallEvent),
  events: Schema.Array(TransferProtocolEvent),
});

export const AndroidUpdateSideProfile = Schema.Struct({
  ...AndroidUpdateSideProfileBase.fields,
  /** Optional prior/inner transport attempts (e.g. failed quic-bulk attempt before HTTP fallback). */
  attempts: Schema.optionalKey(Schema.Array(AndroidUpdateSideProfileBase)),
});
export type AndroidUpdateSideProfile = typeof AndroidUpdateSideProfile.Type;

export const AndroidUpdateCorrelatedSummary = Schema.Struct({
  schemaVersion: Schema.Literal(ANDROID_UPDATE_PROFILE_SCHEMA_VERSION),
  transferId: Schema.String,
  startedAtMs: NonNegativeNumber,
  updatedAtMs: NonNegativeNumber,
  status: AndroidUpdateProfileStatus,
  transport: AndroidUpdateProfileTransport,
  path: Schema.String,
  sidesPresent: Schema.Array(AndroidUpdateProfileRole),
  expectedBytes: Schema.NullOr(NonNegativeNumber),
  transferredBytes: NonNegativeNumber,
  clientDurationMs: Schema.NullOr(NonNegativeNumber),
  serverQuicDurationMs: Schema.NullOr(NonNegativeNumber),
  serverHttpDurationMs: Schema.NullOr(NonNegativeNumber),
  clientAvgMbps: Schema.NullOr(NonNegativeNumber),
  serverQuicAvgMbps: Schema.NullOr(NonNegativeNumber),
  serverHttpAvgMbps: Schema.NullOr(NonNegativeNumber),
  clientMaxStallMs: Schema.NullOr(NonNegativeNumber),
  serverQuicMaxStallMs: Schema.NullOr(NonNegativeNumber),
  serverHttpMaxStallMs: Schema.NullOr(NonNegativeNumber),
  maxStallMs: NonNegativeNumber,
  totalStalledMs: NonNegativeNumber,
  stallCount250ms: NonNegativeNumber,
  stallCount1000ms: NonNegativeNumber,
  apkVersionCode: Schema.NullOr(NonNegativeNumber),
  apkVersionName: Schema.NullOr(Schema.String),
  apkSha256: Schema.NullOr(Schema.String),
  error: Schema.NullOr(Schema.String),
});
export type AndroidUpdateCorrelatedSummary = typeof AndroidUpdateCorrelatedSummary.Type;

export const AndroidUpdateCorrelatedProfile = Schema.Struct({
  schemaVersion: Schema.Literal(ANDROID_UPDATE_PROFILE_SCHEMA_VERSION),
  transferId: Schema.String,
  createdAtMs: NonNegativeNumber,
  updatedAtMs: NonNegativeNumber,
  summary: AndroidUpdateCorrelatedSummary,
  client: Schema.optionalKey(Schema.NullOr(AndroidUpdateSideProfile)),
  serverQuic: Schema.optionalKey(Schema.NullOr(AndroidUpdateSideProfile)),
  serverHttp: Schema.optionalKey(Schema.NullOr(AndroidUpdateSideProfile)),
});
export type AndroidUpdateCorrelatedProfile = typeof AndroidUpdateCorrelatedProfile.Type;
