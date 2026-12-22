import { type AgentCityError, OrchestratorMcpFailure } from "@t3tools/contracts";
import * as Effect from "effect/Effect";

import * as AgentCityService from "../../../agentCity/AgentCityService.ts";
import * as ThreadCompactService from "../../../agentCity/ThreadCompactService.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import { AgentCityToolkit } from "./tools.ts";

const mapCityError = (error: AgentCityError) =>
  new OrchestratorMcpFailure({
    code:
      error.code === "not_found" || error.code === "invalid_request"
        ? "invalid_request"
        : "orchestration_error",
    message: error.message,
  });

const missingField = (name: string) =>
  new OrchestratorMcpFailure({
    code: "invalid_request",
    message: `This action requires \`${name}\`.`,
  });

export const layer = McpToolAccess.toLayer(AgentCityToolkit, {
  t3_thread_compact: McpToolAccess.writesThreads(
    (input) => [input.threadId],
    (input) =>
      Effect.gen(function* () {
        const scope = yield* McpInvocationContext.McpInvocationContext;
        const threadId = input.threadId ?? scope.thread?.threadId;
        if (threadId === undefined) return yield* missingField("threadId");
        const service = yield* ThreadCompactService.ThreadCompactService;
        return yield* service
          .compactThread({
            threadId,
            ...(input.instructions === undefined ? {} : { instructions: input.instructions }),
            ...(input.waitForCompletion === undefined
              ? {}
              : { waitForCompletion: input.waitForCompletion }),
          })
          .pipe(Effect.mapError(mapCityError));
      }),
  ),
  t3_thread_fork_handoff: McpToolAccess.writesThreads(
    (input) => [input.sourceThreadId],
    (input) =>
      Effect.gen(function* () {
        const scope = yield* McpInvocationContext.McpInvocationContext;
        const sourceThreadId = input.sourceThreadId ?? scope.thread?.threadId;
        if (sourceThreadId === undefined) return yield* missingField("sourceThreadId");
        const service = yield* ThreadCompactService.ThreadCompactService;
        return yield* service
          .forkWithHandoff({
            sourceThreadId,
            ...(input.title === undefined ? {} : { title: input.title }),
            ...(input.role === undefined ? {} : { role: input.role }),
            ...(input.sourceRole === undefined ? {} : { sourceRole: input.sourceRole }),
            ...(input.prelude === undefined ? {} : { prelude: input.prelude }),
            ...(input.message === undefined ? {} : { message: input.message }),
            ...(input.compact === undefined ? {} : { compact: input.compact }),
            ...(input.askSourceToListPreserved === undefined
              ? {}
              : { askSourceToListPreserved: input.askSourceToListPreserved }),
            ...(input.compactInstructions === undefined
              ? {}
              : { compactInstructions: input.compactInstructions }),
            ...(input.sideChat === undefined ? {} : { sideChat: input.sideChat }),
            ...(input.modelSelection === undefined ? {} : { modelSelection: input.modelSelection }),
          })
          .pipe(Effect.mapError(mapCityError));
      }),
  ),
  t3_mailbox: McpToolAccess.either(
    (input) => input.action === "read" || input.action === "list",
    McpToolAccess.reads((input) =>
      Effect.gen(function* () {
        const scope = yield* McpInvocationContext.McpInvocationContext;
        const service = yield* AgentCityService.AgentCityService;
        if (input.action === "read") {
          if (input.messageId === undefined) return yield* missingField("messageId");
          const message = yield* service
            .readMailboxMessage(input.messageId)
            .pipe(Effect.mapError(mapCityError));
          return { message };
        }
        let cityId = input.cityId;
        if (cityId === undefined && input.postboxId === undefined && scope.thread !== undefined) {
          const found = yield* service
            .getCity({ threadId: scope.thread.threadId })
            .pipe(Effect.mapError(mapCityError));
          cityId = found?.id;
        }
        const messages = yield* service
          .listMailboxMessages({
            ...(cityId === undefined ? {} : { cityId }),
            ...(input.postboxId === undefined ? {} : { postboxId: input.postboxId }),
            ...(input.limit === undefined ? {} : { limit: input.limit }),
          })
          .pipe(Effect.mapError(mapCityError));
        return { messages };
      }),
    ),
    McpToolAccess.writesThreads(
      (input) => [input.toThreadId],
      (input) =>
        Effect.gen(function* () {
          const scope = yield* McpInvocationContext.McpInvocationContext;
          const service = yield* AgentCityService.AgentCityService;
          if (input.body === undefined) return yield* missingField("body");
          const fromThreadId = input.fromThreadId ?? scope.thread?.threadId;
          let cityId = input.cityId;
          let toThreadId = input.toThreadId;
          if (cityId === undefined && fromThreadId !== undefined) {
            const found = yield* service
              .getCity({ threadId: fromThreadId })
              .pipe(Effect.mapError(mapCityError));
            cityId = found?.id;
            if (toThreadId === undefined && input.toRole !== undefined && found !== null) {
              toThreadId = found.workers.find((w) => w.role === input.toRole)?.threadId;
            }
          }
          if (toThreadId === undefined && cityId !== undefined && input.toRole !== undefined) {
            const found = yield* service.getCity({ cityId }).pipe(Effect.mapError(mapCityError));
            toThreadId = found?.workers.find((w) => w.role === input.toRole)?.threadId;
          }
          if (toThreadId === undefined) return yield* missingField("toThreadId");
          return yield* service
            .sendThroughPostbox({
              ...(cityId === undefined ? {} : { cityId }),
              ...(input.postboxId === undefined ? {} : { postboxId: input.postboxId }),
              ...(fromThreadId === undefined ? {} : { fromThreadId }),
              toThreadId,
              ...(input.subject === undefined ? {} : { subject: input.subject }),
              body: input.body,
              ...(input.bypassTriage === undefined ? {} : { bypassTriage: input.bypassTriage }),
            })
            .pipe(Effect.mapError(mapCityError));
        }),
    ),
  ),
  t3_city: McpToolAccess.either(
    (input) => input.action === "status",
    McpToolAccess.reads((input) =>
      Effect.gen(function* () {
        const scope = yield* McpInvocationContext.McpInvocationContext;
        const service = yield* AgentCityService.AgentCityService;
        const threadId = input.threadId ?? scope.thread?.threadId;
        const city = yield* service
          .getCity({
            ...(input.cityId === undefined ? {} : { cityId: input.cityId }),
            ...(input.cityId === undefined && threadId !== undefined ? { threadId } : {}),
          })
          .pipe(Effect.mapError(mapCityError));
        return { city };
      }),
    ),
    McpToolAccess.writesThreads(
      (input) => [input.baseThreadId],
      (input) =>
        Effect.gen(function* () {
          const scope = yield* McpInvocationContext.McpInvocationContext;
          const compactService = yield* ThreadCompactService.ThreadCompactService;
          const baseThreadId = input.baseThreadId ?? scope.thread?.threadId;
          if (baseThreadId === undefined) return yield* missingField("baseThreadId");
          if (input.taskPrompt === undefined) return yield* missingField("taskPrompt");
          return yield* compactService
            .runForkLoop({
              baseThreadId,
              taskPrompt: input.taskPrompt,
              ...(input.reflectionPrompt === undefined
                ? {}
                : { reflectionPrompt: input.reflectionPrompt }),
              ...(input.title === undefined ? {} : { title: input.title }),
            })
            .pipe(Effect.mapError(mapCityError));
        }),
    ),
  ),
});
