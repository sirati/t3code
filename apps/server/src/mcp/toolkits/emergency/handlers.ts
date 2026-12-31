import {
  EMERGENCY_ACK_TOOL_NAME,
  OrchestratorMcpFailure,
} from "@t3tools/contracts/orchestratorMcp";
import * as Effect from "effect/Effect";

import * as EmergencyService from "../../../orchestration-v2/EmergencyService.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import { EmergencyAckToolkit } from "./tools.ts";

export const layer = McpToolAccess.toLayer(EmergencyAckToolkit, {
  [EMERGENCY_ACK_TOOL_NAME]: McpToolAccess.readsAsCaller((input) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      if (scope.thread === undefined) {
        return yield* new OrchestratorMcpFailure({
          code: "thread_credential_required",
          message: `${EMERGENCY_ACK_TOOL_NAME} requires an active T3 thread session.`,
        });
      }
      if (scope.emergencyActive !== true) {
        return yield* new OrchestratorMcpFailure({
          code: "invalid_request",
          message: `${EMERGENCY_ACK_TOOL_NAME} is only available to a thread handling an active emergency.`,
        });
      }
      const emergency = yield* EmergencyService.EmergencyService;
      const result = yield* emergency
        .acknowledge(input.emergencyId, {
          acknowledgedBy: scope.thread.threadId,
          callerThreadId: scope.thread.threadId,
          ...(input.note === undefined ? {} : { note: input.note }),
        })
        .pipe(
          Effect.catchTags({
            EmergencyNotFoundError: () =>
              Effect.fail(
                new OrchestratorMcpFailure({
                  code: "invalid_request",
                  message: `Emergency "${input.emergencyId}" was not found.`,
                }),
              ),
            EmergencyForbiddenError: (error) =>
              Effect.fail(
                new OrchestratorMcpFailure({
                  code: "capability_denied",
                  message: error.message,
                }),
              ),
          }),
        );
      return {
        emergencyId: result.emergencyId,
        acknowledged: result.acknowledged,
        acknowledgedAt: result.acknowledgedAt,
        state: result.state,
      };
    }),
  ),
});
