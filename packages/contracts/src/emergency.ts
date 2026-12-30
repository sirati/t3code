import * as Schema from "effect/Schema";

import { IsoDateTime, ThreadId, TrimmedNonEmptyString } from "./baseSchemas.ts";
import { ModelSelection } from "./modelSelection.ts";

const MIN_EMERGENCY_ACK_TIMEOUT_SECS = 15;
const MAX_EMERGENCY_ACK_TIMEOUT_SECS = 600;
export const DEFAULT_EMERGENCY_ACK_TIMEOUT_SECS = 90;
export const DEFAULT_EMERGENCY_GPU_SWITCH_SOCKET_PATH = "/run/gpu-switch/host.sock";

export const EmergencyAckTimeoutSecs = Schema.Int.check(
  Schema.isBetween({
    minimum: MIN_EMERGENCY_ACK_TIMEOUT_SECS,
    maximum: MAX_EMERGENCY_ACK_TIMEOUT_SECS,
  }),
);
export type EmergencyAckTimeoutSecs = typeof EmergencyAckTimeoutSecs.Type;

export const EmergencyMetadata = Schema.Record(
  TrimmedNonEmptyString,
  Schema.String.check(Schema.isMaxLength(2_048)),
).check(
  Schema.makeFilter(
    (record) => Object.keys(record).length <= 32 || "Metadata may contain at most 32 entries.",
  ),
);
export type EmergencyMetadata = typeof EmergencyMetadata.Type;

export const EmergencyTriggerInput = Schema.Struct({
  emergencyId: TrimmedNonEmptyString.check(Schema.isMaxLength(256)),
  source: TrimmedNonEmptyString.check(Schema.isMaxLength(128)),
  reason: TrimmedNonEmptyString.check(Schema.isMaxLength(128)),
  message: TrimmedNonEmptyString.check(Schema.isMaxLength(32_768)),
  ackTimeoutSecs: Schema.optionalKey(EmergencyAckTimeoutSecs),
  metadata: Schema.optionalKey(EmergencyMetadata),
});
export type EmergencyTriggerInput = typeof EmergencyTriggerInput.Type;

export const EmergencyAckInput = Schema.Struct({
  note: Schema.optionalKey(TrimmedNonEmptyString.check(Schema.isMaxLength(2_048))),
  acknowledgedBy: Schema.optionalKey(TrimmedNonEmptyString.check(Schema.isMaxLength(256))),
});
export type EmergencyAckInput = typeof EmergencyAckInput.Type;

export const EmergencyState = Schema.Literals([
  "pending",
  "delivering",
  "awaiting_ack",
  "waiting_ninfer",
  "acknowledged",
  "exhausted",
  "failed",
]);
export type EmergencyState = typeof EmergencyState.Type;

export const EmergencyTier = Schema.Literals(["owning_thread", "emergency_worker", "local_ninfer"]);
export type EmergencyTier = typeof EmergencyTier.Type;

export const EmergencyAttemptOutcome = Schema.Literals([
  "in_progress",
  "acknowledged",
  "ack_timeout",
  "completed_without_ack",
  "delivery_failed",
  "launch_failed",
  "run_failed",
  "usage_limited",
  "skipped_out_of_budget",
  "skipped_unsendable",
  "ninfer_failed",
]);
export type EmergencyAttemptOutcome = typeof EmergencyAttemptOutcome.Type;

export const EmergencyAttempt = Schema.Struct({
  tier: EmergencyTier,
  workerId: Schema.optionalKey(TrimmedNonEmptyString),
  targetThreadId: Schema.NullOr(ThreadId),
  modelSelection: Schema.optionalKey(ModelSelection),
  outcome: EmergencyAttemptOutcome,
  startedAt: IsoDateTime,
  finishedAt: Schema.optionalKey(IsoDateTime),
  detail: Schema.optionalKey(Schema.String),
});
export type EmergencyAttempt = typeof EmergencyAttempt.Type;

export const EmergencyStatus = Schema.Struct({
  emergencyId: TrimmedNonEmptyString,
  threadId: ThreadId,
  source: TrimmedNonEmptyString,
  reason: TrimmedNonEmptyString,
  state: EmergencyState,
  tier: Schema.NullOr(EmergencyTier),
  activeWorkerThreadId: Schema.NullOr(ThreadId),
  activeModelSelection: Schema.NullOr(ModelSelection),
  acknowledgedAt: Schema.NullOr(IsoDateTime),
  acknowledgedBy: Schema.NullOr(Schema.String),
  ackNote: Schema.NullOr(Schema.String),
  attempts: Schema.Array(EmergencyAttempt),
  createdAt: IsoDateTime,
  updatedAt: IsoDateTime,
  error: Schema.NullOr(Schema.String),
});
export type EmergencyStatus = typeof EmergencyStatus.Type;

export const EmergencyAckResult = Schema.Struct({
  emergencyId: TrimmedNonEmptyString,
  acknowledged: Schema.Literal(true),
  state: Schema.Literal("acknowledged"),
  acknowledgedAt: IsoDateTime,
  acknowledgedBy: Schema.NullOr(Schema.String),
});
export type EmergencyAckResult = typeof EmergencyAckResult.Type;

export const EmergencyAckToolInput = Schema.Struct({
  emergencyId: TrimmedNonEmptyString.check(Schema.isMaxLength(256)).annotate({
    description: "The emergencyId from the emergency notification.",
  }),
  note: Schema.optional(TrimmedNonEmptyString.check(Schema.isMaxLength(2_048))).annotate({
    description: "Brief acknowledgment note describing the action you are taking.",
  }),
});
export type EmergencyAckToolInput = typeof EmergencyAckToolInput.Type;

export const EmergencyAckToolResult = Schema.Struct({
  emergencyId: TrimmedNonEmptyString,
  acknowledged: Schema.Literal(true),
  acknowledgedAt: IsoDateTime,
  state: Schema.Literal("acknowledged"),
});
export type EmergencyAckToolResult = typeof EmergencyAckToolResult.Type;
