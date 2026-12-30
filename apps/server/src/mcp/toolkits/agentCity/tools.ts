import {
  AgentCityId,
  AgentCitySummary,
  MailboxBrowseResult,
  MailboxDeliveryId,
  MailboxInboxDelivery,
  MailboxMessageId,
  MailboxModelFallbackEntry,
  MailboxReadResult,
  MailboxSearchResult,
  MailboxSetupResult,
  MailboxStatusResult,
  MailboxTriageActionResult,
  MailboxTriageToolAction,
  PostboxId,
  ThreadCompactResult,
  ThreadForkHandoffResult,
} from "@t3tools/contracts/agentCity";
import {
  NonNegativeInt,
  RunId,
  ThreadId,
  TrimmedNonEmptyString,
} from "@t3tools/contracts/baseSchemas";
import { BusyForkPolicyPatch, BusyForkStrategy } from "@t3tools/contracts/forkCacheMonitor";
import { ModelSelection } from "@t3tools/contracts/modelSelection";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import * as Schema from "effect/Schema";
import * as McpSchema from "effect/ai/McpSchema";
import * as Tool from "effect/ai/Tool";
import * as Toolkit from "effect/ai/Toolkit";

import * as AgentCityService from "../../../agentCity/AgentCityService.ts";
import * as AsyncInboxService from "../../../agentCity/AsyncInboxService.ts";
import * as ThreadCompactService from "../../../agentCity/ThreadCompactService.ts";
import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";

const POSTBOX_TRIAGE_TOOL_NAMES = ["t3_mailbox_triage"] as const;
export const POSTBOX_TRIAGE_TOOL_NAME_SET: ReadonlySet<string> = new Set(POSTBOX_TRIAGE_TOOL_NAMES);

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
  .annotate(Tool.Destructive, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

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
  .annotate(Tool.Destructive, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

const MailboxTool = Tool.make("t3_mailbox", {
  description:
    "Agent Mailbox & Postbox. `setup`: attach/configure a mailbox for this thread (with optional model & quota fallback chain). `status`: inspect mailbox config and async inbox status. `list`: browse mail compact summaries only (pass `query` to search summary+body). `search`: search both compact summaries and full bodies. `read`: fetch full original message by `messageId`. Senders send mail with normal `t3_thread_send` (automatically routed into the recipient's Postbox when enabled). Owners update Postbox instructions by sending normal `t3_thread_send` to their `[postbox]` base thread.",
  parameters: Schema.Struct({
    action: Schema.Literals(["setup", "status", "read", "list", "search"]),
    ownerThreadId: Schema.optional(ThreadId),
    title: Schema.optional(TrimmedNonEmptyString),
    modelSelection: Schema.optional(ModelSelection),
    fallbackChain: Schema.optional(Schema.Array(MailboxModelFallbackEntry)),
    instructions: Schema.optional(Schema.String),
    enabled: Schema.optional(Schema.Boolean),
    cityId: Schema.optional(AgentCityId),
    postboxId: Schema.optional(PostboxId),
    messageId: Schema.optional(MailboxMessageId),
    toThreadId: Schema.optional(ThreadId),
    query: Schema.optional(TrimmedNonEmptyString),
    limit: Schema.optional(Schema.Int.check(Schema.isGreaterThan(0))),
  }),
  success: Schema.Union([
    MailboxSetupResult,
    MailboxStatusResult,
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
  .annotate(Tool.Destructive, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

const MailboxTriageTool = Tool.make("t3_mailbox_triage", {
  description:
    "Forked read-only Postbox triage actions. `submit_summary`: submit mandatory compact summary (<=3 sentences, <=30 words, no numbers/stats/abbreviations). `forward`: raw unmodified + steer. `trim`: section summary + quotes only where needed + steer. `escalate`: fork main thread to handle the issue itself (ONLY when unable to triage). `redirect`: send to better-suited thread. `self_clarify`: clarify unclear prior instructions to unforked base postbox (never an action log). `withhold`: archive without delivering.",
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
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.postboxTriageOnly);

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
  dependencies: [McpInvocationContext.McpInvocationContext, AsyncInboxService.AsyncInboxService],
})
  .annotate(Tool.Title, "Receive mailbox messages")
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Strict, true)
  .annotate(Tool.Destructive, false)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

const CityTool = Tool.make("t3_city", {
  description:
    "Inspect the current thread's Agent City workers, roles, threadIds, and postbox routes.",
  parameters: Schema.Struct({
    action: Schema.Literals(["status"]),
    cityId: Schema.optional(AgentCityId),
    threadId: Schema.optional(ThreadId),
  }),
  success: Schema.Struct({ city: Schema.NullOr(AgentCitySummary) }),
  failure: OrchestratorMcpFailure,
  failureMode: "return" as const,
  dependencies: [McpInvocationContext.McpInvocationContext, AgentCityService.AgentCityService],
})
  .annotate(Tool.Title, "Agent city")
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Strict, true)
  .annotate(Tool.Destructive, false)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

export const AgentCityToolkit = Toolkit.make(
  ThreadCompactTool,
  ThreadForkHandoffTool,
  MailboxTool,
  CityTool,
);

export const AgentCityMailboxToolkit = Toolkit.make(MailboxReceiveTool);

/** Scoped exclusively to active postbox triage forks; registered outside `layerTools`. */
export const PostboxTriageToolkit = Toolkit.make(MailboxTriageTool);
