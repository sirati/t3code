import {
  EMERGENCY_ACK_TOOL_NAME,
  EmergencyAckToolInput,
  EmergencyAckToolResult,
  OrchestratorMcpFailure,
} from "@t3tools/contracts";
import { McpSchema, Tool, Toolkit } from "effect/ai";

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
