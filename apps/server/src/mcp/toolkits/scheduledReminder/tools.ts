import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import {
  SCHEDULED_REMINDER_MESSAGE_HUMAN_TOOL,
  SCHEDULED_REMINDER_NOTIFY_AGENT_TOOL,
  ScheduledReminderMessageHumanInput,
  ScheduledReminderMessageHumanResult,
  ScheduledReminderNotifyAgentInput,
  ScheduledReminderNotifyAgentResult,
} from "@t3tools/contracts/scheduledReminderFork";
import * as McpSchema from "effect/ai/McpSchema";
import * as Tool from "effect/ai/Tool";
import * as Toolkit from "effect/ai/Toolkit";

import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import * as ScheduledReminderForkService from "../../../scheduledTasks/ScheduledReminderForkService.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";

const reminderDependencies = [
  McpInvocationContext.McpInvocationContext,
  ThreadManagementService.ThreadManagementService,
  ScheduledReminderForkService.ScheduledReminderForkService,
] as const;

const ReminderNotifyAgentTool = Tool.make(SCHEDULED_REMINDER_NOTIFY_AGENT_TOOL, {
  description:
    "Send an update or wake message to the main thread ONLY when the main agent needs to know something or take action. Do NOT call this if everything is green.",
  parameters: ScheduledReminderNotifyAgentInput,
  success: ScheduledReminderNotifyAgentResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return" as const,
  dependencies: [...reminderDependencies],
})
  .annotate(Tool.Title, "Notify main agent")
  .annotate(Tool.Strict, true)
  .annotate(Tool.Destructive, true)
  .annotate(Tool.Meta, { "anthropic/alwaysLoad": true })
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.scheduledReminderForkOnly);

const ReminderMessageHumanTool = Tool.make(SCHEDULED_REMINDER_MESSAGE_HUMAN_TOOL, {
  description:
    "Post an out-of-band Markdown update to the human user in the main thread's chat UI WITHOUT waking the main agent or entering the main agent's conversation context. Do NOT call this if everything is green.",
  parameters: ScheduledReminderMessageHumanInput,
  success: ScheduledReminderMessageHumanResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return" as const,
  dependencies: [...reminderDependencies],
})
  .annotate(Tool.Title, "Message human only")
  .annotate(Tool.Strict, true)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Meta, { "anthropic/alwaysLoad": true })
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.scheduledReminderForkOnly);

export const ScheduledReminderToolkit = Toolkit.make(
  ReminderNotifyAgentTool,
  ReminderMessageHumanTool,
);
