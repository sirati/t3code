import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import {
  TURN_COMPLETION_VERIFIER_DONE_TOOL,
  TURN_COMPLETION_VERIFIER_MESSAGE_PARENT_TOOL,
  TURN_COMPLETION_VERIFIER_TASK_LIST_TOOL,
  TurnCompletionVerifierDoneInput,
  TurnCompletionVerifierDoneResult,
  TurnCompletionVerifierMessageParentInput,
  TurnCompletionVerifierMessageParentResult,
  TurnCompletionVerifierUpdateTaskListInput,
  TurnCompletionVerifierUpdateTaskListResult,
} from "@t3tools/contracts/turnCompletionVerifier";
import * as McpSchema from "effect/ai/McpSchema";
import * as Tool from "effect/ai/Tool";
import * as Toolkit from "effect/ai/Toolkit";

import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import * as TurnCompletionVerifierService from "../../../orchestration-v2/TurnCompletionVerifierService.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";

const verifierDependencies = [
  McpInvocationContext.McpInvocationContext,
  ThreadManagementService.ThreadManagementService,
  TurnCompletionVerifierService.TurnCompletionVerifierService,
] as const;

const VerifierDoneTool = Tool.make(TURN_COMPLETION_VERIFIER_DONE_TOOL, {
  description:
    "Confirm that all user-requested and implied work on the parent thread is genuinely finished with nothing left to do. Closes this verification session cleanly.",
  parameters: TurnCompletionVerifierDoneInput,
  success: TurnCompletionVerifierDoneResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return" as const,
  dependencies: [...verifierDependencies],
})
  .annotate(Tool.Title, "Confirm work complete")
  .annotate(Tool.Strict, true)
  .annotate(Tool.Destructive, false)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.turnCompletionVerifierOnly);

const VerifierUpdateTaskListTool = Tool.make(TURN_COMPLETION_VERIFIER_TASK_LIST_TOOL, {
  description:
    "Update the parent thread's task list with completed, running, and remaining steps before waking the parent thread.",
  parameters: TurnCompletionVerifierUpdateTaskListInput,
  success: TurnCompletionVerifierUpdateTaskListResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return" as const,
  dependencies: [...verifierDependencies],
})
  .annotate(Tool.Title, "Update parent task list")
  .annotate(Tool.Strict, true)
  .annotate(Tool.Destructive, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.turnCompletionVerifierOnly);

const VerifierMessageParentTool = Tool.make(TURN_COMPLETION_VERIFIER_MESSAGE_PARENT_TOOL, {
  description:
    "Send a brief continuation message to the parent thread so it wakes and finishes the open work. Call t3_verifier_update_task_list first, and include only open task details not in the task list plus what caused the premature turn end.",
  parameters: TurnCompletionVerifierMessageParentInput,
  success: TurnCompletionVerifierMessageParentResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return" as const,
  dependencies: [...verifierDependencies],
})
  .annotate(Tool.Title, "Message parent thread")
  .annotate(Tool.Strict, true)
  .annotate(Tool.Destructive, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.turnCompletionVerifierOnly);

export const TurnCompletionVerifierToolkit = Toolkit.make(
  VerifierDoneTool,
  VerifierUpdateTaskListTool,
  VerifierMessageParentTool,
);
