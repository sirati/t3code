import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import {
  SELF_FORK_TOOL_NAME,
  SelfForkToolInput,
  SelfForkToolResult,
} from "@t3tools/contracts/selfFork";
import * as McpSchema from "effect/ai/McpSchema";
import * as Tool from "effect/ai/Tool";
import * as Toolkit from "effect/ai/Toolkit";

import * as SelfForkService from "../../../orchestration-v2/SelfForkService.ts";
import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";

export const SelfForkTool = Tool.make(SELF_FORK_TOOL_NAME, {
  description:
    "Fork THIS thread into a new branch while preserving prompt cache. Default mode 'after_turn' works on all providers: queues the fork and returns immediately so you can end your turn, then forks, starts the new branch with forkPrompt, and resumes this thread with parentContinuePrompt. Mode 'immediate_from_last_completed' forks immediately from the last completed turn if supported, else defers to 'after_turn'.",
  parameters: SelfForkToolInput,
  success: SelfForkToolResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return" as const,
  dependencies: [
    McpInvocationContext.McpInvocationContext,
    ThreadManagementService.ThreadManagementService,
    SelfForkService.SelfForkService,
  ],
})
  .annotate(Tool.Title, "Fork this thread")
  .annotate(Tool.Strict, true)
  .annotate(Tool.Destructive, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

export const SelfForkToolkit = Toolkit.make(SelfForkTool);
