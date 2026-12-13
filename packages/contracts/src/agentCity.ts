import * as Schema from "effect/Schema";

import {
  ContextTransferId,
  IsoDateTime,
  NonNegativeInt,
  ProjectId,
  RunId,
  ThreadId,
  TrimmedNonEmptyString,
} from "./baseSchemas.ts";
import { ModelSelection } from "./modelSelection.ts";
import { ProviderInteractionMode, RuntimeMode } from "./providerPolicy.ts";

export const AgentCityId = TrimmedNonEmptyString.pipe(Schema.brand("AgentCityId"));
export type AgentCityId = typeof AgentCityId.Type;

export const PostboxId = TrimmedNonEmptyString.pipe(Schema.brand("PostboxId"));
export type PostboxId = typeof PostboxId.Type;

export const MailboxMessageId = TrimmedNonEmptyString.pipe(Schema.brand("MailboxMessageId"));
export type MailboxMessageId = typeof MailboxMessageId.Type;

export const AgentCityRole = Schema.Literals([
  "main",
  "research",
  "plan_pm",
  "planner",
  "impl_pm",
  "implementer",
  "keep_on_track",
  "postbox",
  "router",
]);
export type AgentCityRole = typeof AgentCityRole.Type;

export const AgentCityWorker = Schema.Struct({
  role: AgentCityRole,
  label: TrimmedNonEmptyString,
  threadId: ThreadId,
  parentThreadId: Schema.NullOr(ThreadId),
  postboxId: Schema.optionalKey(Schema.NullOr(PostboxId)),
  createdAt: IsoDateTime,
});
export type AgentCityWorker = typeof AgentCityWorker.Type;

export const AgentCityPostboxRoute = Schema.Struct({
  postboxId: PostboxId,
  cityId: Schema.NullOr(AgentCityId),
  fromRole: Schema.NullOr(AgentCityRole),
  toRole: Schema.NullOr(AgentCityRole),
  toThreadId: ThreadId,
  baseThreadId: Schema.NullOr(ThreadId),
  enabled: Schema.Boolean,
  createdAt: IsoDateTime,
});
export type AgentCityPostboxRoute = typeof AgentCityPostboxRoute.Type;

export const AgentCitySummary = Schema.Struct({
  id: AgentCityId,
  name: TrimmedNonEmptyString,
  projectId: ProjectId,
  rootThreadId: ThreadId,
  triageModelSelection: Schema.NullOr(ModelSelection),
  workers: Schema.Array(AgentCityWorker),
  routes: Schema.Array(AgentCityPostboxRoute),
  pendingMailboxCount: NonNegativeInt,
  createdAt: IsoDateTime,
  updatedAt: IsoDateTime,
});
export type AgentCitySummary = typeof AgentCitySummary.Type;

export const MailboxTriageAction = Schema.Literals(["urgent", "digest", "batch", "drop"]);
export type MailboxTriageAction = typeof MailboxTriageAction.Type;

export const MailboxMessage = Schema.Struct({
  id: MailboxMessageId,
  postboxId: PostboxId,
  cityId: Schema.NullOr(AgentCityId),
  fromThreadId: Schema.NullOr(ThreadId),
  toThreadId: ThreadId,
  subject: Schema.NullOr(Schema.String),
  rawBody: Schema.String,
  triageAction: Schema.NullOr(MailboxTriageAction),
  triageSummary: Schema.NullOr(Schema.String),
  triageReason: Schema.NullOr(Schema.String),
  deliveredAt: Schema.NullOr(IsoDateTime),
  deliveredRunId: Schema.NullOr(RunId),
  createdAt: IsoDateTime,
});
export type MailboxMessage = typeof MailboxMessage.Type;

export const ForkLoopReflectionOutput = Schema.Struct({
  hasNewInfo: Schema.Boolean,
  note: Schema.optionalKey(Schema.String),
});
export type ForkLoopReflectionOutput = typeof ForkLoopReflectionOutput.Type;

export const AgentCityRouteDecision = Schema.Struct({
  destination: Schema.Literals(["main", "research"]),
  targetThreadId: Schema.NullOr(ThreadId),
  confidence: Schema.Literals(["high", "medium", "low"]),
  reason: Schema.String,
  dispatchedRunId: Schema.optionalKey(Schema.NullOr(RunId)),
});
export type AgentCityRouteDecision = typeof AgentCityRouteDecision.Type;

export const ThreadCompactInput = Schema.Struct({
  threadId: ThreadId,
  instructions: Schema.optionalKey(Schema.String),
  waitForCompletion: Schema.optionalKey(Schema.Boolean),
});
export type ThreadCompactInput = typeof ThreadCompactInput.Type;

export const ThreadCompactResult = Schema.Struct({
  threadId: ThreadId,
  runId: RunId,
  strategy: Schema.Literals(["native", "native_with_instructions", "guided_then_native"]),
  compacted: Schema.Boolean,
});
export type ThreadCompactResult = typeof ThreadCompactResult.Type;

export const ThreadForkHandoffInput = Schema.Struct({
  sourceThreadId: ThreadId,
  title: Schema.optionalKey(TrimmedNonEmptyString),
  role: Schema.optionalKey(Schema.String),
  sourceRole: Schema.optionalKey(Schema.String),
  prelude: Schema.optionalKey(Schema.String),
  message: Schema.optionalKey(Schema.String),
  compact: Schema.optionalKey(Schema.Boolean),
  compactInstructions: Schema.optionalKey(Schema.String),
  askSourceToListPreserved: Schema.optionalKey(Schema.Boolean),
  sideChat: Schema.optionalKey(Schema.Boolean),
  modelSelection: Schema.optionalKey(ModelSelection),
});
export type ThreadForkHandoffInput = typeof ThreadForkHandoffInput.Type;

export const ThreadForkHandoffResult = Schema.Struct({
  sourceThreadId: ThreadId,
  targetThreadId: ThreadId,
  transferId: ContextTransferId,
  compacted: Schema.Boolean,
  compactRunId: Schema.optionalKey(Schema.NullOr(RunId)),
  runId: Schema.optionalKey(Schema.NullOr(RunId)),
});
export type ThreadForkHandoffResult = typeof ThreadForkHandoffResult.Type;

export const AgentCityCreateInput = Schema.Struct({
  projectId: ProjectId,
  name: TrimmedNonEmptyString,
  roles: Schema.optionalKey(Schema.Array(AgentCityRole)),
  modelSelection: Schema.optionalKey(ModelSelection),
  triageModelSelection: Schema.optionalKey(Schema.NullOr(ModelSelection)),
  runtimeMode: Schema.optionalKey(RuntimeMode),
  interactionMode: Schema.optionalKey(ProviderInteractionMode),
  initialBrief: Schema.optionalKey(Schema.String),
});
export type AgentCityCreateInput = typeof AgentCityCreateInput.Type;

export const AgentCityListInput = Schema.Struct({
  projectId: Schema.optionalKey(ProjectId),
});
export type AgentCityListInput = typeof AgentCityListInput.Type;

export const AgentCityListResult = Schema.Struct({
  cities: Schema.Array(AgentCitySummary),
});
export type AgentCityListResult = typeof AgentCityListResult.Type;

export const AgentCityGetInput = Schema.Struct({
  cityId: Schema.optionalKey(AgentCityId),
  threadId: Schema.optionalKey(ThreadId),
});
export type AgentCityGetInput = typeof AgentCityGetInput.Type;

export const AgentCityGetResult = Schema.Struct({
  city: Schema.NullOr(AgentCitySummary),
});
export type AgentCityGetResult = typeof AgentCityGetResult.Type;

export const AgentCityRouteMessageInput = Schema.Struct({
  cityId: AgentCityId,
  message: TrimmedNonEmptyString,
  dispatch: Schema.optionalKey(Schema.Boolean),
});
export type AgentCityRouteMessageInput = typeof AgentCityRouteMessageInput.Type;

export const MailboxSendInput = Schema.Struct({
  toThreadId: ThreadId,
  fromThreadId: Schema.optionalKey(Schema.NullOr(ThreadId)),
  postboxId: Schema.optionalKey(PostboxId),
  cityId: Schema.optionalKey(Schema.NullOr(AgentCityId)),
  subject: Schema.optionalKey(Schema.String),
  body: TrimmedNonEmptyString,
  bypassTriage: Schema.optionalKey(Schema.Boolean),
});
export type MailboxSendInput = typeof MailboxSendInput.Type;

export const MailboxSendResult = Schema.Struct({
  message: MailboxMessage,
  delivered: Schema.Boolean,
});
export type MailboxSendResult = typeof MailboxSendResult.Type;

export const MailboxReadInput = Schema.Struct({
  messageId: MailboxMessageId,
});
export type MailboxReadInput = typeof MailboxReadInput.Type;

export const MailboxReadResult = Schema.Struct({
  message: Schema.NullOr(MailboxMessage),
});
export type MailboxReadResult = typeof MailboxReadResult.Type;

export const MailboxListInput = Schema.Struct({
  cityId: Schema.optionalKey(AgentCityId),
  postboxId: Schema.optionalKey(PostboxId),
  toThreadId: Schema.optionalKey(ThreadId),
  limit: Schema.optionalKey(NonNegativeInt),
});
export type MailboxListInput = typeof MailboxListInput.Type;

export const MailboxListResult = Schema.Struct({
  messages: Schema.Array(MailboxMessage),
});
export type MailboxListResult = typeof MailboxListResult.Type;

export const ForkLoopRunInput = Schema.Struct({
  baseThreadId: ThreadId,
  taskPrompt: TrimmedNonEmptyString,
  reflectionPrompt: Schema.optionalKey(Schema.String),
  title: Schema.optionalKey(TrimmedNonEmptyString),
  modelSelection: Schema.optionalKey(ModelSelection),
});
export type ForkLoopRunInput = typeof ForkLoopRunInput.Type;

export const ForkLoopRunResult = Schema.Struct({
  baseThreadId: ThreadId,
  forkThreadId: ThreadId,
  taskReply: Schema.String,
  hasNewInfo: Schema.Boolean,
  appendedNote: Schema.NullOr(Schema.String),
});
export type ForkLoopRunResult = typeof ForkLoopRunResult.Type;

export class AgentCityError extends Schema.TaggedError<AgentCityError>()("AgentCityError", {
  message: Schema.String,
  code: Schema.optionalKey(
    Schema.Literals([
      "not_found",
      "invalid_request",
      "compaction_failed",
      "fork_failed",
      "internal",
    ]),
  ),
}) {}
