import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import {
  TURN_COMPLETION_VERIFIER_DONE_TOOL,
  TURN_COMPLETION_VERIFIER_MESSAGE_PARENT_TOOL,
  TURN_COMPLETION_VERIFIER_TASK_LIST_TOOL,
} from "@t3tools/contracts/turnCompletionVerifier";
import * as Effect from "effect/Effect";

import * as TurnCompletionVerifierService from "../../../orchestration-v2/TurnCompletionVerifierService.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import { TurnCompletionVerifierToolkit } from "./tools.ts";

const requireVerifierCaller = Effect.gen(function* () {
  const scope = yield* McpInvocationContext.McpInvocationContext;
  if (scope.thread === undefined || scope.turnCompletionVerifier === undefined) {
    return yield* new OrchestratorMcpFailure({
      code: "invalid_request",
      message: "This tool is only available to an active turn-completion verifier subthread.",
    });
  }
  return scope.thread.threadId;
});

export const layer = McpToolAccess.toLayer(TurnCompletionVerifierToolkit, {
  [TURN_COMPLETION_VERIFIER_DONE_TOOL]: McpToolAccess.actsAsCaller((input) =>
    Effect.gen(function* () {
      const verifierThreadId = yield* requireVerifierCaller;
      const service = yield* TurnCompletionVerifierService.TurnCompletionVerifierService;
      return yield* service.markDone({
        verifierThreadId,
        ...(input.summary === undefined ? {} : { summary: input.summary }),
      });
    }),
  ),
  [TURN_COMPLETION_VERIFIER_TASK_LIST_TOOL]: McpToolAccess.actsAsCaller((input) =>
    Effect.gen(function* () {
      const verifierThreadId = yield* requireVerifierCaller;
      const service = yield* TurnCompletionVerifierService.TurnCompletionVerifierService;
      return yield* service.updateParentTaskList({
        verifierThreadId,
        steps: input.steps,
        ...(input.explanation === undefined ? {} : { explanation: input.explanation }),
      });
    }),
  ),
  [TURN_COMPLETION_VERIFIER_MESSAGE_PARENT_TOOL]: McpToolAccess.actsAsCaller((input) =>
    Effect.gen(function* () {
      const verifierThreadId = yield* requireVerifierCaller;
      const service = yield* TurnCompletionVerifierService.TurnCompletionVerifierService;
      return yield* service.messageParent({
        verifierThreadId,
        message: input.message,
      });
    }),
  ),
});
