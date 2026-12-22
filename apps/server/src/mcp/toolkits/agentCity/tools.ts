import {
  AgentCityId,
  AgentCityRole,
  AgentCitySummary,
  ForkLoopRunResult,
  MailboxListResult,
  MailboxMessageId,
  MailboxReadResult,
  MailboxSendResult,
  ModelSelection,
  OrchestratorMcpFailure,
  PostboxId,
  ThreadCompactResult,
  ThreadForkHandoffResult,
  ThreadId,
  TrimmedNonEmptyString,
} from "@t3tools/contracts";
import * as Schema from "effect/Schema";
import { Tool, Toolkit } from "effect/ai";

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
    "Agent City Postbox messaging. `send`: route a message through the lightweight postbox helper so the recipient gets a short brief plus UUID. `read`: fetch the full original message by `messageId` UUID. `list`: list recent postbox messages.",
  parameters: Schema.Struct({
    action: Schema.Literals(["send", "read", "list"]),
    cityId: Schema.optional(AgentCityId),
    postboxId: Schema.optional(PostboxId),
    messageId: Schema.optional(MailboxMessageId),
    fromThreadId: Schema.optional(ThreadId),
    toThreadId: Schema.optional(ThreadId),
    toRole: Schema.optional(AgentCityRole),
    subject: Schema.optional(TrimmedNonEmptyString),
    body: Schema.optional(TrimmedNonEmptyString),
    bypassTriage: Schema.optional(Schema.Boolean),
    limit: Schema.optional(Schema.Int.check(Schema.isGreaterThan(0))),
  }),
  success: Schema.Union([MailboxSendResult, MailboxReadResult, MailboxListResult]),
  failure: OrchestratorMcpFailure,
  failureMode: "return" as const,
  dependencies: [
    McpInvocationContext.McpInvocationContext,
    AgentCityService.AgentCityService,
    ThreadManagementService.ThreadManagementService,
  ],
})
  .annotate(Tool.Title, "Agent postbox")
  .annotate(Tool.Strict, true)
  .annotate(Tool.Destructive, true);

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
