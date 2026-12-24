import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

import {
  ContextTransferId,
  IsoDateTime,
  MailboxMessageId,
  MessageId,
  NonNegativeInt,
  PostboxId,
  ProjectId,
  RunId,
  ThreadId,
  TrimmedNonEmptyString,
} from "./baseSchemas.ts";
import { BusyForkPolicyPatch, BusyForkStrategy } from "./forkCacheMonitor.ts";
import { ProviderOptionSelections } from "./model.ts";
import { ModelSelection } from "./modelSelection.ts";
import { ProviderDriverKind, ProviderInstanceId } from "./providerInstance.ts";
import { ProviderInteractionMode, RuntimeMode } from "./providerPolicy.ts";

export const AgentCityId = TrimmedNonEmptyString.pipe(Schema.brand("AgentCityId"));
export type AgentCityId = typeof AgentCityId.Type;

export { PostboxId, MailboxMessageId };

export const MailboxDeliveryId = TrimmedNonEmptyString.pipe(Schema.brand("MailboxDeliveryId"));
export type MailboxDeliveryId = typeof MailboxDeliveryId.Type;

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

/**
 * One fallback model/harness entry in a mailbox's ordered quota fallback chain.
 * When the active mailbox model exhausts usage quota, the mailbox automatically
 * advances to the next available entry in this list.
 */
export const MailboxModelFallbackEntry = Schema.Struct({
  providerInstanceId: ProviderInstanceId,
  model: TrimmedNonEmptyString,
  options: Schema.optionalKey(ProviderOptionSelections),
});
export type MailboxModelFallbackEntry = typeof MailboxModelFallbackEntry.Type;

/**
 * Per-harness mailbox model configuration: primary mailbox model plus an ordered
 * quota fallback list of `(providerInstanceId, model, options)` entries.
 */
export const MailboxHarnessConfig = Schema.Struct({
  model: TrimmedNonEmptyString,
  providerInstanceId: Schema.optionalKey(ProviderInstanceId),
  options: Schema.optionalKey(ProviderOptionSelections),
  fallbacks: Schema.Array(MailboxModelFallbackEntry).pipe(
    Schema.withDecodingDefault(Effect.succeed([] as ReadonlyArray<MailboxModelFallbackEntry>)),
  ),
});
export type MailboxHarnessConfig = typeof MailboxHarnessConfig.Type;

/**
 * Per-harness mailbox model and fallback configuration keyed by provider driver
 * kind / harness (e.g. `antigravity`, `claudeAgent`, `codex`).
 * Ready to be wired into `ServerSettings` under `mailboxHarnessConfigs`.
 */
export const MailboxHarnessConfigMap = Schema.Record(ProviderDriverKind, MailboxHarnessConfig);
export type MailboxHarnessConfigMap = typeof MailboxHarnessConfigMap.Type;

export const MailboxTriageDecisionAction = Schema.Literals([
  "forward",
  "trim",
  "escalate",
  "redirect",
  "withhold",
]);
export type MailboxTriageDecisionAction = typeof MailboxTriageDecisionAction.Type;

export const MailboxTriageAction = Schema.Literals([
  "forward",
  "trim",
  "escalate",
  "redirect",
  "withhold",
  // Legacy actions kept for backward compatibility with existing records/callers.
  "urgent",
  "digest",
  "batch",
  "drop",
]);
export type MailboxTriageAction = typeof MailboxTriageAction.Type;

export const MailboxDeliveryMethod = Schema.Literals([
  "async_inbox",
  "direct_steer",
  "steer_fallback",
  "chat_queue",
  "redirected",
  "escalated",
  "withheld",
]);
export type MailboxDeliveryMethod = typeof MailboxDeliveryMethod.Type;

export const PostboxDeliveryMode = Schema.Literals([
  "summary",
  "quoted",
  "passthrough",
  "escalated",
  "replied",
  "held",
  "redirected",
  "dismissed",
]);
export type PostboxDeliveryMode = typeof PostboxDeliveryMode.Type;

export const PostboxMessageStatus = Schema.Literals([
  "processing",
  "delivered",
  "escalated",
  "replied",
  "held",
  "dismissed",
]);
export type PostboxMessageStatus = typeof PostboxMessageStatus.Type;

export const PostboxTriageActionSummary = Schema.Struct({
  kind: Schema.Literals([
    "tool",
    "command",
    "file_read",
    "web_search",
    "decision",
    "reply",
    "note",
  ]),
  label: Schema.String,
  detail: Schema.optionalKey(Schema.NullOr(Schema.String)),
  status: Schema.optionalKey(Schema.Literals(["running", "completed", "failed"])),
});
export type PostboxTriageActionSummary = typeof PostboxTriageActionSummary.Type;

export const PostboxLivePreview = Schema.Struct({
  summary: Schema.String,
  activeToolLabel: Schema.optionalKey(Schema.NullOr(Schema.String)),
  updatedAt: IsoDateTime,
});
export type PostboxLivePreview = typeof PostboxLivePreview.Type;

export const PostboxMailItem = Schema.Struct({
  id: MailboxMessageId,
  postboxId: PostboxId,
  ownerThreadId: ThreadId,
  fromThreadId: Schema.NullOr(ThreadId),
  senderTitle: Schema.String,
  externalSource: Schema.NullOr(Schema.String),
  subject: Schema.NullOr(Schema.String),
  rawBody: Schema.String,
  status: PostboxMessageStatus,
  deliveryMode: Schema.NullOr(PostboxDeliveryMode),
  triageAction: Schema.NullOr(MailboxTriageAction),
  triageReason: Schema.NullOr(Schema.String),
  compactSummary: Schema.NullOr(Schema.String),
  forwardedBody: Schema.NullOr(Schema.String),
  quotedSpans: Schema.Array(Schema.String),
  replyToSenderText: Schema.NullOr(Schema.String),
  actions: Schema.Array(PostboxTriageActionSummary),
  triageForkThreadId: Schema.NullOr(ThreadId),
  escalationThreadId: Schema.NullOr(ThreadId),
  redirectedToThreadId: Schema.NullOr(ThreadId),
  deliveredMessageId: Schema.NullOr(MessageId),
  steered: Schema.NullOr(Schema.Boolean),
  livePreview: Schema.NullOr(PostboxLivePreview),
  createdAt: IsoDateTime,
  deliveredAt: Schema.NullOr(IsoDateTime),
  updatedAt: IsoDateTime,
});
export type PostboxMailItem = typeof PostboxMailItem.Type;

export const PostboxThreadState = Schema.Struct({
  ownerThreadId: ThreadId,
  hasPostbox: Schema.Boolean,
  postboxId: Schema.NullOr(PostboxId),
  baseThreadId: Schema.NullOr(ThreadId),
  enabled: Schema.Boolean,
  processingCount: NonNegativeInt,
  totalCount: NonNegativeInt,
  items: Schema.Array(PostboxMailItem),
  updatedAt: IsoDateTime,
});
export type PostboxThreadState = typeof PostboxThreadState.Type;

export const PostboxGetStateInput = Schema.Struct({
  ownerThreadId: ThreadId,
  limit: Schema.optionalKey(NonNegativeInt),
});
export type PostboxGetStateInput = typeof PostboxGetStateInput.Type;

export const PostboxSubscribeStateInput = Schema.Struct({
  ownerThreadId: ThreadId,
  limit: Schema.optionalKey(NonNegativeInt),
});
export type PostboxSubscribeStateInput = typeof PostboxSubscribeStateInput.Type;

export const AgentMailbox = Schema.Struct({
  postboxId: PostboxId,
  ownerThreadId: ThreadId,
  baseThreadId: ThreadId,
  cityId: Schema.NullOr(AgentCityId),
  harness: Schema.NullOr(ProviderDriverKind),
  modelSelection: ModelSelection,
  fallbackChain: Schema.Array(MailboxModelFallbackEntry),
  activeFallbackIndex: NonNegativeInt,
  baseForkRunId: Schema.NullOr(RunId),
  additionalInstructions: Schema.Array(Schema.String),
  enabled: Schema.Boolean,
  createdAt: IsoDateTime,
  updatedAt: IsoDateTime,
});
export type AgentMailbox = typeof AgentMailbox.Type;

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
  externalSource: Schema.optionalKey(Schema.NullOr(Schema.String)),
  attemptedSteer: Schema.optionalKey(Schema.Boolean),
  steered: Schema.optionalKey(Schema.NullOr(Schema.Boolean)),
  compactSummary: Schema.optionalKey(Schema.NullOr(Schema.String)),
  deliveredText: Schema.optionalKey(Schema.NullOr(Schema.String)),
  deliveryMethod: Schema.optionalKey(Schema.NullOr(MailboxDeliveryMethod)),
  redirectedToThreadId: Schema.optionalKey(Schema.NullOr(ThreadId)),
  escalatedThreadId: Schema.optionalKey(Schema.NullOr(ThreadId)),
  triageForkThreadId: Schema.optionalKey(Schema.NullOr(ThreadId)),
  triageForkLink: Schema.optionalKey(Schema.NullOr(Schema.String)),
  reAuditCount: Schema.optionalKey(NonNegativeInt),
  updatedAt: Schema.optionalKey(IsoDateTime),
  status: Schema.optionalKey(PostboxMessageStatus),
  deliveryMode: Schema.optionalKey(Schema.NullOr(PostboxDeliveryMode)),
  senderTitle: Schema.optionalKey(Schema.NullOr(Schema.String)),
  quotedSpans: Schema.optionalKey(Schema.Array(Schema.String)),
  actions: Schema.optionalKey(Schema.Array(PostboxTriageActionSummary)),
  replyToSenderText: Schema.optionalKey(Schema.NullOr(Schema.String)),
  deliveredMessageId: Schema.optionalKey(Schema.NullOr(MessageId)),
});
export type MailboxMessage = typeof MailboxMessage.Type;

/**
 * Compact summary view returned when browsing/listing mail without a search query.
 * Deliberately excludes `rawBody` and `deliveredText` so listing stays compact.
 */
export const MailboxSummaryEntry = Schema.Struct({
  id: MailboxMessageId,
  postboxId: PostboxId,
  cityId: Schema.NullOr(AgentCityId),
  fromThreadId: Schema.NullOr(ThreadId),
  externalSource: Schema.NullOr(Schema.String),
  toThreadId: ThreadId,
  subject: Schema.NullOr(Schema.String),
  compactSummary: Schema.NullOr(Schema.String),
  triageAction: Schema.NullOr(MailboxTriageAction),
  attemptedSteer: Schema.Boolean,
  steered: Schema.NullOr(Schema.Boolean),
  deliveryMethod: Schema.NullOr(MailboxDeliveryMethod),
  deliveredAt: Schema.NullOr(IsoDateTime),
  redirectedToThreadId: Schema.NullOr(ThreadId),
  escalatedThreadId: Schema.NullOr(ThreadId),
  triageForkThreadId: Schema.optionalKey(Schema.NullOr(ThreadId)),
  triageForkLink: Schema.optionalKey(Schema.NullOr(Schema.String)),
  reAuditCount: NonNegativeInt,
  createdAt: IsoDateTime,
});
export type MailboxSummaryEntry = typeof MailboxSummaryEntry.Type;

export const MailboxSearchField = Schema.Literals(["summary", "body", "subject"]);
export type MailboxSearchField = typeof MailboxSearchField.Type;

export const MailboxSearchMatch = Schema.Struct({
  ...MailboxSummaryEntry.fields,
  matchedIn: Schema.Array(MailboxSearchField),
  bodyExcerpt: Schema.NullOr(Schema.String),
});
export type MailboxSearchMatch = typeof MailboxSearchMatch.Type;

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
  busyForkStrategy: Schema.optionalKey(BusyForkStrategy),
  busyForkPolicy: Schema.optionalKey(BusyForkPolicyPatch),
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

export const MailboxSetupInput = Schema.Struct({
  ownerThreadId: ThreadId,
  title: Schema.optionalKey(TrimmedNonEmptyString),
  modelSelection: Schema.optionalKey(ModelSelection),
  fallbackChain: Schema.optionalKey(Schema.Array(MailboxModelFallbackEntry)),
  instructions: Schema.optionalKey(Schema.String),
  enabled: Schema.optionalKey(Schema.Boolean),
  waitForBootstrap: Schema.optionalKey(Schema.Boolean),
});
export type MailboxSetupInput = typeof MailboxSetupInput.Type;

export const MailboxSetupResult = Schema.Struct({
  mailbox: AgentMailbox,
  created: Schema.Boolean,
  switchedFallback: Schema.Boolean,
});
export type MailboxSetupResult = typeof MailboxSetupResult.Type;

export const MailboxStatusResult = Schema.Struct({
  mailbox: Schema.NullOr(AgentMailbox),
  activeAsyncListener: Schema.Boolean,
  pendingAsyncDeliveries: NonNegativeInt,
});
export type MailboxStatusResult = typeof MailboxStatusResult.Type;

export const MailboxSendInput = Schema.Struct({
  toThreadId: ThreadId,
  fromThreadId: Schema.optionalKey(Schema.NullOr(ThreadId)),
  externalSource: Schema.optionalKey(Schema.NullOr(TrimmedNonEmptyString)),
  postboxId: Schema.optionalKey(PostboxId),
  cityId: Schema.optionalKey(Schema.NullOr(AgentCityId)),
  subject: Schema.optionalKey(Schema.String),
  body: TrimmedNonEmptyString,
  attemptedSteer: Schema.optionalKey(Schema.Boolean),
  bypassTriage: Schema.optionalKey(Schema.Boolean),
  compactSummary: Schema.optionalKey(Schema.String),
  busyForkStrategy: Schema.optionalKey(BusyForkStrategy),
  busyForkPolicy: Schema.optionalKey(BusyForkPolicyPatch),
});
export type MailboxSendInput = typeof MailboxSendInput.Type;

export const MailboxSendResult = Schema.Struct({
  message: MailboxMessage,
  delivered: Schema.Boolean,
  deliveryMethod: Schema.optionalKey(Schema.NullOr(MailboxDeliveryMethod)),
  switchedModel: Schema.optionalKey(Schema.NullOr(ModelSelection)),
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

export const MailboxBrowseResult = Schema.Struct({
  messages: Schema.Array(MailboxSummaryEntry),
});
export type MailboxBrowseResult = typeof MailboxBrowseResult.Type;

export const MailboxSearchInput = Schema.Struct({
  query: TrimmedNonEmptyString,
  cityId: Schema.optionalKey(AgentCityId),
  postboxId: Schema.optionalKey(PostboxId),
  toThreadId: Schema.optionalKey(ThreadId),
  limit: Schema.optionalKey(NonNegativeInt),
});
export type MailboxSearchInput = typeof MailboxSearchInput.Type;

export const MailboxSearchResult = Schema.Struct({
  query: TrimmedNonEmptyString,
  matches: Schema.Array(MailboxSearchMatch),
});
export type MailboxSearchResult = typeof MailboxSearchResult.Type;

export const MailboxInstructionType = Schema.Literals(["additional_instructions", "re_audit_mail"]);
export type MailboxInstructionType = typeof MailboxInstructionType.Type;

export const MailboxInstructInput = Schema.Struct({
  ownerThreadId: ThreadId,
  postboxId: Schema.optionalKey(PostboxId),
  type: MailboxInstructionType,
  instructions: Schema.optionalKey(TrimmedNonEmptyString),
  messageIds: Schema.optionalKey(Schema.Array(MailboxMessageId)),
  since: Schema.optionalKey(IsoDateTime),
  limit: Schema.optionalKey(NonNegativeInt),
});
export type MailboxInstructInput = typeof MailboxInstructInput.Type;

export const MailboxReAuditItemResult = Schema.Struct({
  messageId: MailboxMessageId,
  previousAction: Schema.NullOr(MailboxTriageAction),
  newAction: Schema.NullOr(MailboxTriageAction),
  delivered: Schema.Boolean,
  compactSummary: Schema.NullOr(Schema.String),
});
export type MailboxReAuditItemResult = typeof MailboxReAuditItemResult.Type;

export const MailboxInstructResult = Schema.Struct({
  type: MailboxInstructionType,
  postboxId: PostboxId,
  baseThreadId: ThreadId,
  newForkRunId: Schema.NullOr(RunId),
  reAuditedCount: NonNegativeInt,
  reAudited: Schema.Array(MailboxReAuditItemResult),
  switchedModel: Schema.optionalKey(Schema.NullOr(ModelSelection)),
});
export type MailboxInstructResult = typeof MailboxInstructResult.Type;

export const MailboxTriageToolAction = Schema.Literals([
  "submit_summary",
  "forward",
  "trim",
  "escalate",
  "redirect",
  "self_clarify",
  "withhold",
]);
export type MailboxTriageToolAction = typeof MailboxTriageToolAction.Type;

export const MailboxTriageActionResult = Schema.Struct({
  action: MailboxTriageToolAction,
  messageId: Schema.NullOr(MailboxMessageId),
  compactSummary: Schema.NullOr(Schema.String),
  delivered: Schema.Boolean,
  deliveryMethod: Schema.NullOr(MailboxDeliveryMethod),
  steered: Schema.NullOr(Schema.Boolean),
  targetThreadId: Schema.NullOr(ThreadId),
  escalationThreadId: Schema.NullOr(ThreadId),
  usedCachePreservingFork: Schema.optionalKey(Schema.Boolean),
  newBaseForkRunId: Schema.optionalKey(Schema.NullOr(RunId)),
  deliveredRunId: Schema.NullOr(RunId),
});
export type MailboxTriageActionResult = typeof MailboxTriageActionResult.Type;

export const MailboxInboxDelivery = Schema.Struct({
  deliveryId: MailboxDeliveryId,
  messageId: MailboxMessageId,
  postboxId: PostboxId,
  fromThreadId: Schema.NullOr(ThreadId),
  externalSource: Schema.NullOr(Schema.String),
  fromLabel: Schema.String,
  toThreadId: ThreadId,
  subject: Schema.NullOr(Schema.String),
  compactSummary: Schema.NullOr(Schema.String),
  deliveredText: Schema.String,
  triageAction: MailboxTriageAction,
  urgent: Schema.Boolean,
  enqueuedAt: IsoDateTime,
  acknowledged: Schema.Boolean,
});
export type MailboxInboxDelivery = typeof MailboxInboxDelivery.Type;

export const MailboxReceiveResult = Schema.Struct({
  messages: Schema.Array(MailboxInboxDelivery),
  acknowledgedCount: NonNegativeInt,
  listenerActive: Schema.Boolean,
  timedOut: Schema.Boolean,
  steerFallbackTimeoutMs: NonNegativeInt,
});
export type MailboxReceiveResult = typeof MailboxReceiveResult.Type;

export const ForkLoopRunInput = Schema.Struct({
  baseThreadId: ThreadId,
  taskPrompt: TrimmedNonEmptyString,
  reflectionPrompt: Schema.optionalKey(Schema.String),
  title: Schema.optionalKey(TrimmedNonEmptyString),
  modelSelection: Schema.optionalKey(ModelSelection),
  busyForkStrategy: Schema.optionalKey(BusyForkStrategy),
  busyForkPolicy: Schema.optionalKey(BusyForkPolicyPatch),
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
      "summary_invalid",
      "quota_exhausted",
      "compaction_failed",
      "fork_failed",
      "internal",
    ]),
  ),
}) {}
