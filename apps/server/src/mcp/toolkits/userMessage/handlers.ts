import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import {
  USER_MESSAGE_EDIT_TOOL_NAME,
  USER_MESSAGE_TOOL_NAME,
} from "@t3tools/contracts/userMessage";
import * as Effect from "effect/Effect";

import * as UserMessageService from "../../../userMessage/UserMessageService.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import { loadCaller } from "../../threadAccess.ts";
import { UserMessageToolkit } from "./tools.ts";

const requireCallingThread = Effect.fn("userMessage.requireCallingThread")(function* (
  toolName: string,
) {
  const { scope, caller } = yield* loadCaller();
  if (scope.thread === undefined || caller === undefined) {
    return yield* new OrchestratorMcpFailure({
      code: "thread_credential_required",
      message: `${toolName} acts as the calling T3 thread, so it needs an agent running inside T3 Code.`,
    });
  }
  if (caller.archivedAt !== null) {
    return yield* new OrchestratorMcpFailure({
      code: "invalid_request",
      message: "Archived threads cannot send structured user messages.",
    });
  }
  return caller;
});

export const layer = McpToolAccess.toLayer(UserMessageToolkit, {
  [USER_MESSAGE_TOOL_NAME]: McpToolAccess.actsAsCaller((input, activeRunId) =>
    Effect.gen(function* () {
      const caller = yield* requireCallingThread(USER_MESSAGE_TOOL_NAME);
      const service = yield* UserMessageService.UserMessageService;
      return yield* service.submitMessage({
        threadId: caller.id,
        threadTitle: caller.title,
        anchorRunId: activeRunId ?? caller.latestRunId,
        kind: input.kind,
        executiveSummary: input.executiveSummary,
        ...(input.mainAchievement === undefined ? {} : { mainAchievement: input.mainAchievement }),
        ...(input.problem === undefined ? {} : { problem: input.problem }),
        ...(input.why === undefined ? {} : { why: input.why }),
        ...(input.suggestedSolution === undefined
          ? {}
          : { suggestedSolution: input.suggestedSolution }),
        ...(input.details === undefined ? {} : { details: input.details }),
      });
    }),
  ),
  [USER_MESSAGE_EDIT_TOOL_NAME]: McpToolAccess.actsAsCaller((input, activeRunId) =>
    Effect.gen(function* () {
      const caller = yield* requireCallingThread(USER_MESSAGE_EDIT_TOOL_NAME);
      const service = yield* UserMessageService.UserMessageService;
      return yield* service.editDraft({
        threadId: caller.id,
        threadTitle: caller.title,
        anchorRunId: activeRunId ?? caller.latestRunId,
        draftMessageId: input.draftMessageId,
        ...(input.executiveSummary === undefined
          ? {}
          : { executiveSummary: input.executiveSummary }),
        ...(input.mainAchievement === undefined ? {} : { mainAchievement: input.mainAchievement }),
        ...(input.problem === undefined ? {} : { problem: input.problem }),
        ...(input.why === undefined ? {} : { why: input.why }),
        ...(input.suggestedSolution === undefined
          ? {}
          : { suggestedSolution: input.suggestedSolution }),
        ...(input.details === undefined ? {} : { details: input.details }),
      });
    }),
  ),
});
