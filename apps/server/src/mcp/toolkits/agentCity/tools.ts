import {
  AgentCityId,
  AgentCityRole,
  AgentCitySummary,
  BusyForkPolicyPatch,
  BusyForkStrategy,
  ForkLoopRunResult,
  IsoDateTime,
  MailboxBrowseResult,
  MailboxDeliveryId,
  MailboxInboxDelivery,
  MailboxInstructResult,
  MailboxInstructionType,
  MailboxMessageId,
  MailboxModelFallbackEntry,
  MailboxReadResult,
  MailboxSearchResult,
  MailboxSendResult,
  MailboxSetupResult,
  MailboxStatusResult,
  MailboxTriageActionResult,
  MailboxTriageToolAction,
  ModelSelection,
  NonNegativeInt,
  OrchestratorMcpFailure,
  PostboxId,
  RunId,
  ThreadCompactResult,
  ThreadForkHandoffResult,
  ThreadId,
  TrimmedNonEmptyString,
} from "@t3tools/contracts";
import * as Schema from "effect/Schema";
import { McpSchema, Tool, Toolkit } from "effect/ai";

import * as AgentCityService from "../../../agentCity/AgentCityService.ts";
import * as ThreadCompactService from "../../../agentCity/ThreadCompactService.ts";
import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";

const ThreadCompactTool = Tool.make("t3_thread_compact", {
  description:
    "Compact a thread's context on demand. Omit `threadId` for this thread. Pass `instructions` to focus what the compaction preserves.",
  parameters: Schema.Struct({
    threadId: Schema.optional(ThreadId),
    instructions: Schema.optional(Schema.String),
    waitForCompletion: Schema.optional(Schema.Boolean),
  }),
  success: ThreadCompactResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return" as const,
  dependencies: [
    McpInvocationContext.McpInvocationContext,
    ThreadCompactService.ThreadCompactService,
    ThreadManagementService.ThreadManagementService,
  ],
})
  .annotate(Tool.Title, "Compact thread")
  .annotate(Tool.Strict, true)
  .annotate(Tool.Destructive, true);

const ThreadForkHandoffTool = Tool.make("t3_thread_fork_handoff", {
  description:
    "Fork a thread into a new role with an explicit handoff prelude, optional immediate compaction (`compact: true`), and optional source preservation checklist (`askSourceToListPreserved: true`). Omit `sourceThreadId` for this thread.",
  parameters: Schema.Struct({
    sourceThreadId: Schema.optional(ThreadId),
    title: Schema.optional(TrimmedNonEmptyString),
    role: Schema.optional(TrimmedNonEmptyString),
    sourceRole: Schema.optional(TrimmedNonEmptyString),
    prelude: Schema.optional(Schema.String),
    message: Schema.optional(Schema.String),
    compact: Schema.optional(Schema.Boolean),
    askSourceToListPreserved: Schema.optional(Schema.Boolean),
    compactInstructions: Schema.optional(Schema.String),
    sideChat: Schema.optional(Schema.Boolean),
    modelSelection: Schema.optional(ModelSelection),
    busyForkStrategy: Schema.optional(BusyForkStrategy),
    busyForkPolicy: Schema.optional(BusyForkPolicyPatch),
  }),
  success: ThreadForkHandoffResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return" as const,
  dependencies: [
    McpInvocationContext.McpInvocationContext,
    ThreadCompactService.ThreadCompactService,
    ThreadManagementService.ThreadManagementService,
  ],
})
  .annotate(Tool.Title, "Fork thread with handoff")
  .annotate(Tool.Strict, true)
  .annotate(Tool.Destructive, true);

const MailboxTool = Tool.make("t3_mailbox", {
  description:
    "Agent Mailbox & Postbox. `setup`: attach/configure a mailbox for this thread (with optional model & quota fallback chain). `status`: inspect mailbox config and async inbox status. `send`: send a message through a recipient's postbox (set `attemptedSteer` if interrupting). `list`: browse mail compact summaries only (pass `query` to search summary+body). `search`: search both compact summaries and full bodies. `read`: fetch full original message by `messageId`.",
  parameters: Schema.Struct({
    action: Schema.Literals(["setup", "status", "send", "read", "list", "search"]),
    ownerThreadId: Schema.optional(ThreadId),
    title: Schema.optional(TrimmedNonEmptyString),
    modelSelection: Schema.optional(ModelSelection),
    fallbackChain: Schema.optional(Schema.Array(MailboxModelFallbackEntry)),
    instructions: Schema.optional(Schema.String),
    enabled: Schema.optional(Schema.Boolean),
    cityId: Schema.optional(AgentCityId),
    postboxId: Schema.optional(PostboxId),
    messageId: Schema.optional(MailboxMessageId),
    fromThreadId: Schema.optional(ThreadId),
    externalSource: Schema.optional(TrimmedNonEmptyString),
    toThreadId: Schema.optional(ThreadId),
    toRole: Schema.optional(AgentCityRole),
    subject: Schema.optional(TrimmedNonEmptyString),
    body: Schema.optional(TrimmedNonEmptyString),
    attemptedSteer: Schema.optional(Schema.Boolean),
    bypassTriage: Schema.optional(Schema.Boolean),
    compactSummary: Schema.optional(Schema.String),
    busyForkStrategy: Schema.optional(BusyForkStrategy),
    busyForkPolicy: Schema.optional(BusyForkPolicyPatch),
    query: Schema.optional(TrimmedNonEmptyString),
    limit: Schema.optional(Schema.Int.check(Schema.isGreaterThan(0))),
  }),
  success: Schema.Union([
    MailboxSetupResult,
    MailboxStatusResult,
    MailboxSendResult,
    MailboxReadResult,
    MailboxBrowseResult,
    MailboxSearchResult,
  ]),
  failure: OrchestratorMcpFailure,
  failureMode: "return" as const,
  dependencies: [
    McpInvocationContext.McpInvocationContext,
    AgentCityService.AgentCityService,
    ThreadManagementService.ThreadManagementService,
  ],
})
  .annotate(Tool.Title, "Agent mailbox")
  .annotate(Tool.Strict, true)
  .annotate(Tool.Destructive, true);

const MailboxInstructTool = Tool.make("t3_mailbox_instruct", {
  description:
    "Update your mailbox Postbox agent. `additional_instructions`: delivered directly to the unforked base postbox thread so that completed turn becomes the new fork point. `re_audit_mail`: re-audits existing/recent mail against updated instructions.",
  parameters: Schema.Struct({
    type: MailboxInstructionType,
    ownerThreadId: Schema.optional(ThreadId),
    postboxId: Schema.optional(PostboxId),
    instructions: Schema.optional(TrimmedNonEmptyString),
    messageIds: Schema.optional(Schema.Array(MailboxMessageId)),
    since: Schema.optional(IsoDateTime),
    limit: Schema.optional(Schema.Int.check(Schema.isGreaterThan(0))),
  }),
  success: MailboxInstructResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return" as const,
  dependencies: [
    McpInvocationContext.McpInvocationContext,
    AgentCityService.AgentCityService,
    ThreadManagementService.ThreadManagementService,
  ],
})
  .annotate(Tool.Title, "Instruct mailbox")
  .annotate(Tool.Strict, true)
  .annotate(Tool.Destructive, true);

const MailboxTriageTool = Tool.make("t3_mailbox_triage", {
  description:
    "Forked read-only Postbox triage actions. `submit_summary`: submit mandatory compact summary (<=3 sentences, <=30 words, no numbers/stats/abbreviations). `forward`: raw unmodified + steer. `trim`: section summary + quotes only where needed + steer. `escalate`: fork main thread ONLY if genuinely unable to decide. `redirect`: send to better-suited thread. `self_clarify`: clarify unclear prior instructions to unforked base postbox (never an action log). `withhold`: archive without delivering.",
  parameters: Schema.Struct({
    action: MailboxTriageToolAction,
    messageId: Schema.optional(MailboxMessageId),
    compactSummary: Schema.optional(Schema.String),
    steer: Schema.optional(Schema.Boolean),
    trimmedSummary: Schema.optional(Schema.String),
    quotedSpans: Schema.optional(Schema.Array(Schema.String)),
    escalationReason: Schema.optional(Schema.String),
    questions: Schema.optional(Schema.Array(Schema.String)),
    targetThreadId: Schema.optional(ThreadId),
    redirectReason: Schema.optional(Schema.String),
    clarification: Schema.optional(Schema.String),
    unclearInstructionRef: Schema.optional(Schema.String),
    reason: Schema.optional(Schema.String),
    replyToSender: Schema.optional(Schema.String),
    busyForkStrategy: Schema.optional(BusyForkStrategy),
    busyForkPolicy: Schema.optional(BusyForkPolicyPatch),
  }),
  success: MailboxTriageActionResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return" as const,
  dependencies: [
    McpInvocationContext.McpInvocationContext,
    AgentCityService.AgentCityService,
    ThreadManagementService.ThreadManagementService,
  ],
})
  .annotate(Tool.Title, "Postbox triage action")
  .annotate(Tool.Strict, true)
  .annotate(Tool.Destructive, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

export const AsyncInboxSourceKindSchema = Schema.Literals([
  "mailbox",
  "thread_send",
  "external_tool",
  "reminder",
]);

export const AsyncInboxToolDelivery = Schema.Struct({
  ...MailboxInboxDelivery.fields,
  sourceKind: Schema.optional(AsyncInboxSourceKindSchema),
  fromLink: Schema.optional(Schema.NullOr(Schema.String)),
});

export const AsyncInboxListenerHandle = Schema.Struct({
  listenerId: Schema.String,
  threadId: ThreadId,
  runId: RunId,
  waitUrl: Schema.String,
  command: Schema.String,
  instruction: Schema.String,
  isolationNotice: Schema.String,
});

export const MailboxReceiveToolResult = Schema.Struct({
  messages: Schema.Array(AsyncInboxToolDelivery),
  acknowledgedCount: NonNegativeInt,
  listenerActive: Schema.Boolean,
  timedOut: Schema.Boolean,
  steerFallbackTimeoutMs: NonNegativeInt,
  nonBlocking: Schema.Boolean,
  ignoredWaitMs: Schema.optional(NonNegativeInt),
  listener: Schema.NullOr(AsyncInboxListenerHandle),
  warning: Schema.optional(Schema.String),
});

const MailboxReceiveTool = Tool.make("t3_mailbox_receive", {
  description:
    "Non-blocking async inbox check, ack, and listener setup. NEVER blocks synchronously (waitMs is ignored). Returns queued messages immediately plus a run-scoped shell command to run strictly asynchronously in a background terminal while continuing work. Pass ackDeliveryIds to cancel the 60s steer fallback, or unregister=true to stop.",
  parameters: Schema.Struct({
    action: Schema.optional(Schema.Literals(["listen", "poll", "ack", "unregister"])),
    waitMs: Schema.optional(Schema.Int.check(Schema.isGreaterThanOrEqualTo(0))),
    limit: Schema.optional(Schema.Int.check(Schema.isGreaterThan(0))),
    autoAck: Schema.optional(Schema.Boolean),
    ackDeliveryIds: Schema.optional(Schema.Array(MailboxDeliveryId)),
    ackMessageIds: Schema.optional(Schema.Array(MailboxMessageId)),
    unregister: Schema.optional(Schema.Boolean),
  }),
  success: MailboxReceiveToolResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return" as const,
  dependencies: [
    McpInvocationContext.McpInvocationContext,
    AgentCityService.AgentCityService,
    ThreadManagementService.ThreadManagementService,
  ],
})
  .annotate(Tool.Title, "Receive mailbox messages")
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Strict, true)
  .annotate(Tool.Destructive, false)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

const CityTool = Tool.make("t3_city", {
  description:
    "Agent City control. `status`: inspect the current thread's city workers, roles, threadIds, and postbox routes. `fork_loop`: fork `baseThreadId` for a recurrent task, run `taskPrompt`, and append a brief durable note to the pre-fork base only if genuinely new info is found.",
  parameters: Schema.Struct({
    action: Schema.Literals(["status", "fork_loop"]),
    cityId: Schema.optional(AgentCityId),
    threadId: Schema.optional(ThreadId),
    baseThreadId: Schema.optional(ThreadId),
    taskPrompt: Schema.optional(TrimmedNonEmptyString),
    reflectionPrompt: Schema.optional(Schema.String),
    title: Schema.optional(TrimmedNonEmptyString),
    busyForkStrategy: Schema.optional(BusyForkStrategy),
    busyForkPolicy: Schema.optional(BusyForkPolicyPatch),
  }),
  success: Schema.Union([
    Schema.Struct({ city: Schema.NullOr(AgentCitySummary) }),
    ForkLoopRunResult,
  ]),
  failure: OrchestratorMcpFailure,
  failureMode: "return" as const,
  dependencies: [
    McpInvocationContext.McpInvocationContext,
    AgentCityService.AgentCityService,
    ThreadCompactService.ThreadCompactService,
    ThreadManagementService.ThreadManagementService,
  ],
})
  .annotate(Tool.Title, "Agent city")
  .annotate(Tool.Strict, true)
  .annotate(Tool.Destructive, true);

export const AgentCityToolkit = Toolkit.make(
  ThreadCompactTool,
  ThreadForkHandoffTool,
  MailboxTool,
  CityTool,
);

/**
 * Dedicated mailbox instruction, forked postbox triage, and non-disruptive async receive tools.
 * Exported as a separate toolkit so `McpHttpServer` compiles without editing `t3McpToolPresentation.ts`
 * or `McpHttpServer.ts`; wire into `McpHttpServer` once presentation entries are added.
 */
export const AgentCityMailboxToolkit = Toolkit.make(
  MailboxInstructTool,
  MailboxTriageTool,
  MailboxReceiveTool,
);
