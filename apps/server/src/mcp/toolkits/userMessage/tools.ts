import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import {
  USER_MESSAGE_EDIT_TOOL_NAME,
  USER_MESSAGE_TOOL_NAME,
  UserMessageEditToolInput,
  UserMessageToolInput,
  UserMessageToolResult,
} from "@t3tools/contracts/userMessage";
import * as McpSchema from "effect/ai/McpSchema";
import * as Tool from "effect/ai/Tool";
import * as Toolkit from "effect/ai/Toolkit";

import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import * as UserMessageService from "../../../userMessage/UserMessageService.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";

const sharedDependencies = [
  McpInvocationContext.McpInvocationContext,
  ThreadManagementService.ThreadManagementService,
  UserMessageService.UserMessageService,
] as const;

export const MessageUserTool = Tool.make(USER_MESSAGE_TOOL_NAME, {
  description:
    "Send a structured message to the user with kind 'status_update', 'requesting_feedback', or 'urgent'. Required fields: executiveSummary (target max 1 sentence, 10 words) for all kinds; mainAchievement (target max 3 sentences, 40 words) and optional unrestricted details for 'status_update'; problem, why, suggestedSolution (each target max 3 sentences, 40 words) and unrestricted required details for 'requesting_feedback' and 'urgent'. For 'status_update': Do NOT use internal task language, internal IDs, or project-specific abbreviations. Always use plain human language that someone in the field can understand without requiring project-specific context. Target limits are soft guidance, while strictly exceeding 2x a constrained field's limit saves a pending draft and returns status 'needs_edit' with draftMessageId and ONLY the rejected fields so you can shorten them via t3_message_user_edit without repeating accepted fields. 'urgent' moves the thread to the top of every mailbox view and shows a persistent blocking alert requiring explicit dismissal.",
  parameters: UserMessageToolInput,
  success: UserMessageToolResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return" as const,
  dependencies: [...sharedDependencies],
})
  .annotate(Tool.Title, "Send structured message to user")
  .annotate(Tool.Strict, true)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, false)
  .annotate(Tool.OpenWorld, false)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

export const MessageUserEditTool = Tool.make(USER_MESSAGE_EDIT_TOOL_NAME, {
  description:
    "Edit ONLY the rejected field(s) of a pending user-message draft saved by t3_message_user (status 'needs_edit'). Pass draftMessageId and ONLY the shortened replacement field(s); already-accepted fields remain preserved on the draft, and once all fields pass validation the full message is sent automatically.",
  parameters: UserMessageEditToolInput,
  success: UserMessageToolResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return" as const,
  dependencies: [...sharedDependencies],
})
  .annotate(Tool.Title, "Edit pending user message draft")
  .annotate(Tool.Strict, true)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, false)
  .annotate(Tool.OpenWorld, false)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

export const UserMessageToolkit = Toolkit.make(MessageUserTool, MessageUserEditTool);
