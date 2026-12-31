import type { AgentCityError } from "@t3tools/contracts/agentCity";
import { NonNegativeInt } from "@t3tools/contracts/baseSchemas";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import * as Effect from "effect/Effect";

import * as AgentCityService from "../../../agentCity/AgentCityService.ts";
import * as AsyncInboxService from "../../../agentCity/AsyncInboxService.ts";
import * as ThreadCompactService from "../../../agentCity/ThreadCompactService.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import { AgentCityMailboxToolkit, AgentCityToolkit, PostboxTriageToolkit } from "./tools.ts";

const mapCityError = (error: AgentCityError) =>
  new OrchestratorMcpFailure({
    code:
      error.code === "not_found" ||
      error.code === "invalid_request" ||
      error.code === "summary_invalid"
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
            ...(input.busyForkStrategy === undefined
              ? {}
              : { busyForkStrategy: input.busyForkStrategy }),
            ...(input.busyForkPolicy === undefined ? {} : { busyForkPolicy: input.busyForkPolicy }),
          })
          .pipe(Effect.mapError(mapCityError));
      }),
  ),
  t3_mailbox: McpToolAccess.either(
    (input) =>
      input.action === "read" ||
      input.action === "list" ||
      input.action === "search" ||
      input.action === "status",
    McpToolAccess.reads((input) =>
      Effect.gen(function* () {
        const scope = yield* McpInvocationContext.McpInvocationContext;
        const service = yield* AgentCityService.AgentCityService;

        if (input.action === "status") {
          const ownerThreadId = input.ownerThreadId ?? scope.thread?.threadId;
          return yield* service
            .getMailboxStatus({
              ...(ownerThreadId === undefined ? {} : { ownerThreadId }),
              ...(input.postboxId === undefined ? {} : { postboxId: input.postboxId }),
            })
            .pipe(Effect.mapError(mapCityError));
        }

        if (input.action === "read") {
          if (input.messageId === undefined) return yield* missingField("messageId");
          const message = yield* service
            .readMailboxMessage(input.messageId, { environmentId: scope.environmentId })
            .pipe(Effect.mapError(mapCityError));
          return { message };
        }

        // Resolve default mail filter for list/search: caller's own mailbox first, else caller's city.
        let cityId = input.cityId;
        let toThreadId = input.toThreadId;
        let postboxId = input.postboxId;
        if (
          cityId === undefined &&
          postboxId === undefined &&
          toThreadId === undefined &&
          scope.thread !== undefined
        ) {
          const ownStatus = yield* service
            .getMailboxStatus({ ownerThreadId: scope.thread.threadId })
            .pipe(Effect.mapError(mapCityError));
          if (ownStatus.mailbox !== null) {
            postboxId = ownStatus.mailbox.postboxId;
          } else {
            const foundCity = yield* service
              .getCity({ threadId: scope.thread.threadId })
              .pipe(Effect.mapError(mapCityError));
            if (foundCity !== null) {
              cityId = foundCity.id;
            } else {
              toThreadId = scope.thread.threadId;
            }
          }
        }

        const limit = input.limit === undefined ? undefined : NonNegativeInt.make(input.limit);

        if (input.action === "search" || (input.action === "list" && input.query !== undefined)) {
          if (input.query === undefined) return yield* missingField("query");
          return yield* service
            .searchMailboxMessages(
              {
                query: input.query,
                ...(cityId === undefined ? {} : { cityId }),
                ...(postboxId === undefined ? {} : { postboxId }),
                ...(toThreadId === undefined ? {} : { toThreadId }),
                ...(limit === undefined ? {} : { limit }),
              },
              { environmentId: scope.environmentId },
            )
            .pipe(Effect.mapError(mapCityError));
        }

        // Browsing/listing mail without a search query returns ONLY compact summaries + metadata.
        const messages = yield* service
          .browseMailboxMessages(
            {
              ...(cityId === undefined ? {} : { cityId }),
              ...(postboxId === undefined ? {} : { postboxId }),
              ...(toThreadId === undefined ? {} : { toThreadId }),
              ...(limit === undefined ? {} : { limit }),
            },
            { environmentId: scope.environmentId },
          )
          .pipe(Effect.mapError(mapCityError));
        return { messages };
      }),
    ),
    McpToolAccess.writesThreads(
      (input) => [input.ownerThreadId],
      (input) =>
        Effect.gen(function* () {
          const scope = yield* McpInvocationContext.McpInvocationContext;
          const service = yield* AgentCityService.AgentCityService;
          const ownerThreadId = input.ownerThreadId ?? scope.thread?.threadId;
          if (ownerThreadId === undefined) return yield* missingField("ownerThreadId");
          return yield* service
            .setupMailbox(
              {
                ownerThreadId,
                ...(input.title === undefined ? {} : { title: input.title }),
                ...(input.modelSelection === undefined
                  ? {}
                  : { modelSelection: input.modelSelection }),
                ...(input.fallbackChain === undefined
                  ? {}
                  : { fallbackChain: input.fallbackChain }),
                ...(input.instructions === undefined ? {} : { instructions: input.instructions }),
                ...(input.enabled === undefined ? {} : { enabled: input.enabled }),
              },
              { environmentId: scope.environmentId },
            )
            .pipe(Effect.mapError(mapCityError));
        }),
    ),
  ),
  t3_city: McpToolAccess.reads((input) =>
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
});

export const layerMailboxTools = McpToolAccess.toLayer(AgentCityMailboxToolkit, {
  t3_mailbox_receive: McpToolAccess.readsAsCaller((input) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const threadId = scope.thread?.threadId;
      if (threadId === undefined) return yield* missingField("thread");

      const asyncInbox = yield* AsyncInboxService.AsyncInboxService;
      const result = yield* asyncInbox.receiveNonBlocking({
        threadId,
        ...(input.action === undefined ? {} : { action: input.action }),
        ...(input.waitMs === undefined ? {} : { waitMs: input.waitMs }),
        ...(input.limit === undefined ? {} : { limit: input.limit }),
        ...(input.autoAck === undefined ? {} : { autoAck: input.autoAck }),
        ...(input.ackDeliveryIds === undefined ? {} : { ackDeliveryIds: input.ackDeliveryIds }),
        ...(input.ackMessageIds === undefined ? {} : { ackMessageIds: input.ackMessageIds }),
        ...(input.unregister === undefined ? {} : { unregister: input.unregister }),
      });
      return {
        messages: result.messages.map((item) => ({
          deliveryId: item.deliveryId,
          messageId: item.messageId,
          postboxId: item.postboxId,
          fromThreadId: item.fromThreadId,
          externalSource: item.externalSource,
          fromLabel: item.fromLabel,
          toThreadId: item.toThreadId,
          subject: item.subject,
          compactSummary: item.compactSummary,
          deliveredText: item.deliveredText,
          triageAction: item.triageAction,
          urgent: item.urgent,
          enqueuedAt: item.enqueuedAt,
          acknowledged: item.acknowledged,
          sourceKind: item.sourceKind,
          fromLink: item.fromLink,
        })),
        acknowledgedCount: result.acknowledgedCount,
        listenerActive: result.listenerActive,
        timedOut: false,
        steerFallbackTimeoutMs: result.steerFallbackTimeoutMs,
        nonBlocking: true,
        ...(result.ignoredWaitMs === undefined ? {} : { ignoredWaitMs: result.ignoredWaitMs }),
        listener: result.listener,
        ...(result.warning === undefined ? {} : { warning: result.warning }),
      };
    }),
  ),
});

export const layerPostboxTriage = McpToolAccess.toLayer(PostboxTriageToolkit, {
  t3_mailbox_triage: McpToolAccess.actsAsCaller((input) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const callerThreadId = scope.thread?.threadId;
      if (callerThreadId === undefined) return yield* missingField("thread");
      const service = yield* AgentCityService.AgentCityService;
      return yield* service
        .executeMailboxTriageAction({
          callerThreadId,
          action: input.action,
          ...(input.messageId === undefined ? {} : { messageId: input.messageId }),
          ...(input.compactSummary === undefined ? {} : { compactSummary: input.compactSummary }),
          ...(input.steer === undefined ? {} : { steer: input.steer }),
          ...(input.trimmedSummary === undefined ? {} : { trimmedSummary: input.trimmedSummary }),
          ...(input.quotedSpans === undefined ? {} : { quotedSpans: input.quotedSpans }),
          ...(input.escalationReason === undefined
            ? {}
            : { escalationReason: input.escalationReason }),
          ...(input.questions === undefined ? {} : { questions: input.questions }),
          ...(input.targetThreadId === undefined ? {} : { targetThreadId: input.targetThreadId }),
          ...(input.redirectReason === undefined ? {} : { redirectReason: input.redirectReason }),
          ...(input.clarification === undefined ? {} : { clarification: input.clarification }),
          ...(input.unclearInstructionRef === undefined
            ? {}
            : { unclearInstructionRef: input.unclearInstructionRef }),
          ...(input.reason === undefined ? {} : { reason: input.reason }),
          ...(input.replyToSender === undefined ? {} : { replyToSender: input.replyToSender }),
          ...(input.busyForkStrategy === undefined
            ? {}
            : { busyForkStrategy: input.busyForkStrategy }),
          ...(input.busyForkPolicy === undefined ? {} : { busyForkPolicy: input.busyForkPolicy }),
          environmentId: scope.environmentId,
        })
        .pipe(Effect.mapError(mapCityError));
    }),
  ),
});
