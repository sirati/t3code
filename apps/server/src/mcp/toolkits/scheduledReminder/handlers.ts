import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import {
  SCHEDULED_REMINDER_MESSAGE_HUMAN_TOOL,
  SCHEDULED_REMINDER_NOTIFY_AGENT_TOOL,
} from "@t3tools/contracts/scheduledReminderFork";
import * as Effect from "effect/Effect";

import * as ScheduledReminderForkService from "../../../scheduledTasks/ScheduledReminderForkService.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import { ScheduledReminderToolkit } from "./tools.ts";

const requireReminderForkCaller = Effect.gen(function* () {
  const scope = yield* McpInvocationContext.McpInvocationContext;
  if (scope.thread === undefined || scope.scheduledReminderFork === undefined) {
    return yield* new OrchestratorMcpFailure({
      code: "invalid_request",
      message: "This tool is only available to an active forked scheduled reminder session.",
    });
  }
  const service = yield* ScheduledReminderForkService.ScheduledReminderForkService;
  const session = yield* service.getForkSession(scope.thread.threadId);
  if (session === undefined) {
    return yield* new OrchestratorMcpFailure({
      code: "invalid_request",
      message: "This tool is only available to an active forked scheduled reminder session.",
    });
  }
  return scope.thread.threadId;
});

export const layer = McpToolAccess.toLayer(ScheduledReminderToolkit, {
  [SCHEDULED_REMINDER_NOTIFY_AGENT_TOOL]: McpToolAccess.actsAsCaller((input) =>
    Effect.gen(function* () {
      const forkThreadId = yield* requireReminderForkCaller;
      const service = yield* ScheduledReminderForkService.ScheduledReminderForkService;
      return yield* service.notifyAgent({
        forkThreadId,
        message: input.message,
        ...(input.urgency === undefined ? {} : { urgency: input.urgency }),
      });
    }),
  ),
  [SCHEDULED_REMINDER_MESSAGE_HUMAN_TOOL]: McpToolAccess.actsAsCaller((input) =>
    Effect.gen(function* () {
      const forkThreadId = yield* requireReminderForkCaller;
      const service = yield* ScheduledReminderForkService.ScheduledReminderForkService;
      return yield* service.messageHuman({
        forkThreadId,
        message: input.message,
        ...(input.title === undefined ? {} : { title: input.title }),
        ...(input.urgency === undefined ? {} : { urgency: input.urgency }),
      });
    }),
  ),
});
