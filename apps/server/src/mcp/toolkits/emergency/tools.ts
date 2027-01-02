import { EmergencyAckToolInput, EmergencyAckToolResult } from "@t3tools/contracts/emergency";
import {
  EMERGENCY_ACK_TOOL_NAME,
  OrchestratorMcpFailure,
} from "@t3tools/contracts/orchestratorMcp";
import * as McpSchema from "effect/ai/McpSchema";
import * as Tool from "effect/ai/Tool";
import * as Toolkit from "effect/ai/Toolkit";

import * as EmergencyService from "../../../orchestration-v2/EmergencyService.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";

const EmergencyAckTool = Tool.make(EMERGENCY_ACK_TOOL_NAME, {
  description:
    "Acknowledge an active emergency notification immediately so T3 Code stops escalating to fallback workers.",
  parameters: EmergencyAckToolInput,
  success: EmergencyAckToolResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return" as const,
  dependencies: [McpInvocationContext.McpInvocationContext, EmergencyService.EmergencyService],
})
  .annotate(Tool.Title, "Acknowledge emergency")
  .annotate(Tool.Strict, true)
  .annotate(Tool.Destructive, false)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.emergencyActiveOnly);

export const EmergencyAckToolkit = Toolkit.make(EmergencyAckTool);
