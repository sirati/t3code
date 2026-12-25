import {
  CommandId,
  MailboxDeliveryId,
  MessageId,
  OrchestratorMcpFailure,
} from "@t3tools/contracts";
import { formatThreadLink } from "@t3tools/shared/threadLinks";
import { OrchestratorToolkit } from "./tools.ts";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";

import * as AgentCityService from "../../../agentCity/AgentCityService.ts";
import * as AgentCityStore from "../../../agentCity/AgentCityStore.ts";
import * as AsyncInboxService from "../../../agentCity/AsyncInboxService.ts";
import type {
  AsyncInboxDelivery,
  AsyncInboxSourceKind,
} from "../../../agentCity/MailboxInboxBroker.ts";
import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import * as PeerForwarding from "../../../peer/PeerForwarding.ts";
import * as PeerLinkRequests from "../../../peer/PeerLinkRequests.ts";
import * as PeerLinks from "../../../peer/PeerLinks.ts";
import * as RemoteDelegation from "../../../peer/RemoteDelegation.ts";
import * as ThreadHandoff from "../../../peer/handoff/ThreadHandoff.ts";
import { assertSendableThread, readCaller } from "../../threadAccess.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import * as ToolFailures from "../../ToolFailures.ts";
import * as OrchestratorMcpService from "../../OrchestratorMcpService.ts";
import * as ThreadMetadataMcpService from "../../ThreadMetadataMcpService.ts";

let asyncInboxSendSequence = 0;

// A linked machine with Thread groups on answers with groups; this machine's setting still decides.
const groupsHidden = Effect.map(
  McpInvocationContext.McpInvocationContext,
  (scope) => scope.threadGroups !== true,
);
const withoutGroup = <T extends { readonly group?: unknown }>({ group: _, ...thread }: T) => thread;

const UNMATCHED_WAIT_CODES = {
  finished: "task_not_found_finished",
  never_listed: "task_not_found_never_listed",
} as const;

const handlers = {
  orchestrator_capabilities: McpToolAccess.reads((input) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const service = yield* OrchestratorMcpService.OrchestratorMcpService;
      return yield* service.capabilities(scope, input);
    }),
  ),
  delegate_task: McpToolAccess.actsAsCaller((input) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const service = yield* OrchestratorMcpService.OrchestratorMcpService;
      return yield* service.delegateTask(scope, input);
    }),
  ),
  task_status: McpToolAccess.actsAsCaller(({ taskId }) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const service = yield* OrchestratorMcpService.OrchestratorMcpService;
      return yield* service.taskStatus(scope, taskId);
    }),
  ),
  task_cancel: McpToolAccess.actsAsCaller((input) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const service = yield* OrchestratorMcpService.OrchestratorMcpService;
      return yield* service.cancelTask(scope, input);
    }),
  ),
  task_reparent: McpToolAccess.writesThreads(
    (input) => [input.childThreadId, input.targetParentThreadId ?? undefined],
    (input) =>
      Effect.gen(function* () {
        const scope = yield* McpInvocationContext.McpInvocationContext;
        const service = yield* OrchestratorMcpService.OrchestratorMcpService;
        return yield* service.reparentTask(scope, input);
      }),
  ),
  t3_workflow_stop: McpToolAccess.writesThreads(
    (input) => [input.threadId],
    (input) =>
      Effect.gen(function* () {
        const { threads } = yield* readCaller();
        return yield* threads.stopWorkflow(input).pipe(
          Effect.as({}),
          Effect.mapError(
            (cause) =>
              new OrchestratorMcpFailure({
                code:
                  cause.reason === "unavailable" || cause.reason === "stop-failed"
                    ? "orchestration_error"
                    : "invalid_request",
                message: cause.message,
              }),
          ),
        );
      }),
  ),
  // Claude can start a turn by itself before T3 starts its run, so a live-run check would refuse the mark.
  t3_background_wait: McpToolAccess.readsAsCaller((input) =>
    Effect.gen(function* () {
      const { scope, threads } = yield* readCaller();
      const caller = yield* McpInvocationContext.requireThreadScope(scope, "t3_background_wait");
      return yield* threads
        .awaitBackgroundTasks({
          threadId: caller.thread.threadId,
          taskIds: input.taskIds,
          awaited: input.waiting ?? true,
          needsUserAction: input.needsUserAction === true,
        })
        .pipe(
          Effect.mapError((cause) => {
            const failure = new OrchestratorMcpFailure({
              code:
                cause.reason === "unmatched"
                  ? "task_not_found"
                  : cause.reason === "unsupported" || cause.reason === "user_action_unsupported"
                    ? "invalid_request"
                    : "orchestration_error",
              message: cause.message,
            });
            // The agent reads one failure; analytics also learns whether the id was ever a task.
            return cause.unmatchedKind === undefined
              ? failure
              : Object.defineProperty(failure, ToolFailures.FailureCode, {
                  value: UNMATCHED_WAIT_CODES[cause.unmatchedKind],
                });
          }),
        );
    }),
  ),
  schedule_task: McpToolAccess.either(
    (input) => input.scheduledTaskId === undefined,
    McpToolAccess.startsThreads(
      () => ({}),
      ({ prompt, schedule, ...input }) =>
        Effect.gen(function* () {
          if (prompt === undefined || schedule === undefined) {
            return yield* new OrchestratorMcpFailure({
              code: "invalid_request",
              message: "A new scheduled task needs `prompt` and `schedule`.",
            });
          }
          const scope = yield* McpInvocationContext.McpInvocationContext;
          const service = yield* OrchestratorMcpService.OrchestratorMcpService;
          return yield* service.scheduleTask(scope, { ...input, prompt, schedule });
        }),
      // A scheduled run starts long after its caller, with nothing to carry the link.
      { refused: "schedule tasks in this environment" },
    ),
    McpToolAccess.writes(
      ({
        scheduledTaskId,
        prompt,
        title,
        schedule,
        enabled,
        freshSession,
        bindToCurrentThread,
        sendMode,
      }) =>
        Effect.gen(function* () {
          if (scheduledTaskId === undefined) return yield* Effect.die("unreachable");
          const scope = yield* McpInvocationContext.McpInvocationContext;
          const service = yield* OrchestratorMcpService.OrchestratorMcpService;
          return yield* service.updateScheduledTask(scope, {
            scheduledTaskId,
            prompt,
            title,
            schedule,
            enabled,
            freshSession,
            bindToCurrentThread,
            sendMode,
          });
        }),
    ),
  ),
  list_scheduled_tasks: McpToolAccess.reads((input) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const service = yield* OrchestratorMcpService.OrchestratorMcpService;
      return yield* service.listScheduledTasks(scope, input);
    }),
  ),
  delete_scheduled_task: McpToolAccess.writes((input) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const service = yield* OrchestratorMcpService.OrchestratorMcpService;
      return yield* service.deleteScheduledTask(scope, input);
    }),
  ),
  request_secret: McpToolAccess.actsAsCaller((input) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const service = yield* OrchestratorMcpService.OrchestratorMcpService;
      return yield* service.requestSecret(scope, input);
    }),
  ),
  create_threads: McpToolAccess.actsAsCaller((input) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const service = yield* OrchestratorMcpService.OrchestratorMcpService;
      return yield* service.createThreads(scope, input);
    }),
  ),
  t3_thread_list: McpToolAccess.afterForwarding(
    McpToolAccess.readsHistory((input) =>
      Effect.gen(function* () {
        const scope = yield* McpInvocationContext.McpInvocationContext;
        const service = yield* OrchestratorMcpService.OrchestratorMcpService;
        return yield* service.listThreads(scope, input);
      }),
    ),
    (_input, _environmentId, listed) =>
      Effect.map(groupsHidden, (hidden) =>
        hidden ? { ...listed, threads: listed.threads.map(withoutGroup) } : listed,
      ),
  ),
  t3_thread_read: McpToolAccess.afterForwarding(
    McpToolAccess.readsHistory((input) =>
      Effect.gen(function* () {
        const scope = yield* McpInvocationContext.McpInvocationContext;
        const service = yield* OrchestratorMcpService.OrchestratorMcpService;
        return yield* service.readThread(scope, input);
      }),
    ),
    (_input, _environmentId, read) =>
      Effect.map(groupsHidden, (hidden) =>
        hidden ? { ...read, thread: withoutGroup(read.thread) } : read,
      ),
  ),
  t3_thread_update: McpToolAccess.writesThreads(
    (input) => [input.threadId],
    (input) =>
      Effect.gen(function* () {
        const scope = yield* McpInvocationContext.McpInvocationContext;
        const service = yield* ThreadMetadataMcpService.ThreadMetadataMcpService;
        return yield* service.update(scope, input);
      }),
  ),
  t3_thread_send: McpToolAccess.afterForwarding(
    McpToolAccess.writesThreads(
      (input) => [input.threadId],
      (input) =>
        Effect.gen(function* () {
          const scope = yield* McpInvocationContext.McpInvocationContext;
          const service = yield* OrchestratorMcpService.OrchestratorMcpService;
          const mode = input.mode ?? "auto";

          // Route inter-agent and external MCP tool messages into the recipient's active,
          // verified async inbox listener without disrupting its turn as a synthetic user message.
          if (
            (mode === "auto" || mode === "steer") &&
            input.freshContext !== true &&
            input.outputSchema === undefined
          ) {
            const asyncInboxOpt = yield* Effect.serviceOption(AsyncInboxService.AsyncInboxService);
            if (Option.isSome(asyncInboxOpt)) {
              const asyncInbox = asyncInboxOpt.value;
              const threads = yield* ThreadManagementService.ThreadManagementService;
              const targetShell = yield* threads
                .getThreadShell(input.threadId)
                .pipe(Effect.orElseSucceed(() => null));
              if (
                targetShell !== null &&
                targetShell.deletedAt === null &&
                targetShell.archivedAt === null &&
                targetShell.activeRunId !== null
              ) {
                const activeRunId = targetShell.activeRunId;
                const hasVerifiedListener = yield* asyncInbox.hasActiveVerifiedListener(
                  input.threadId,
                  activeRunId,
                );
                if (hasVerifiedListener) {
                  const agentCityStoreOpt = yield* Effect.serviceOption(
                    AgentCityStore.AgentCityStore,
                  );
                  const agentCityServiceOpt = yield* Effect.serviceOption(
                    AgentCityService.AgentCityService,
                  );
                  const targetIdLower = targetShell.id.toLowerCase();
                  const mailboxByBase = Option.isSome(agentCityStoreOpt)
                    ? yield* agentCityStoreOpt.value
                        .getMailboxByBaseThreadId(targetShell.id)
                        .pipe(Effect.orElseSucceed(() => null))
                    : null;

                  // Let OrchestratorMcpService route registered postbox-base targets (owner
                  // instructions or non-owner async triage), and never bypass an enabled Postbox.
                  if (mailboxByBase !== null && Option.isSome(agentCityServiceOpt)) {
                    return yield* service.sendToThread(scope, input);
                  }
                  if (
                    mailboxByBase === null &&
                    !targetIdLower.startsWith("postbox-base:") &&
                    !targetIdLower.startsWith("postbox-triage:") &&
                    Option.isSome(agentCityStoreOpt) &&
                    Option.isSome(agentCityServiceOpt)
                  ) {
                    const mailboxByOwner = yield* agentCityStoreOpt.value
                      .getMailboxByOwnerThreadId(targetShell.id)
                      .pipe(Effect.orElseSucceed(() => null));
                    if (mailboxByOwner !== null && mailboxByOwner.enabled) {
                      const callerThreadId = scope.thread?.threadId;
                      const callerShell =
                        callerThreadId === undefined
                          ? null
                          : yield* threads
                              .getThreadShell(callerThreadId)
                              .pipe(Effect.orElseSucceed(() => null));
                      const callerIdLower = callerThreadId?.toLowerCase() ?? "";
                      const bypassesPostbox =
                        callerThreadId === mailboxByOwner.ownerThreadId ||
                        callerThreadId === mailboxByOwner.baseThreadId ||
                        (callerIdLower.startsWith("postbox-triage:") &&
                          callerShell?.lineage.parentThreadId === mailboxByOwner.baseThreadId) ||
                        (callerIdLower.startsWith("postbox-escalation:") &&
                          callerShell?.lineage.parentThreadId === mailboxByOwner.ownerThreadId);
                      if (!bypassesPostbox) {
                        return yield* service.sendToThread(scope, input);
                      }
                    }
                  }

                  yield* assertSendableThread(targetShell, scope.thread?.threadId);

                  const senderThreadId =
                    scope.thread?.threadId ?? scope.client?.senderThread?.threadId ?? null;
                  let fromLabel = "external-tool";
                  let fromLink: string | null = null;
                  let externalSource: string | null = null;
                  let sourceKind: AsyncInboxSourceKind = "external_tool";

                  if (scope.thread !== undefined) {
                    sourceKind = "thread_send";
                    const senderShell = yield* threads
                      .getThreadShell(scope.thread.threadId)
                      .pipe(Effect.orElseSucceed(() => null));
                    fromLabel = senderShell?.title ?? scope.thread.threadId;
                    fromLink = McpInvocationContext.threadLinkFor(
                      scope,
                      scope.thread.threadId,
                      senderShell?.title,
                    );
                  } else if (scope.client?.senderThread !== undefined) {
                    sourceKind = "thread_send";
                    fromLabel =
                      scope.client.senderThread.title ??
                      scope.client.label ??
                      scope.client.senderThread.threadId;
                    fromLink = formatThreadLink(
                      {
                        environmentId: scope.client.senderThread.environmentId,
                        threadId: scope.client.senderThread.threadId,
                      },
                      scope.client.senderThread.title,
                    );
                    externalSource = scope.client.label;
                  } else if (scope.client !== undefined) {
                    sourceKind = "external_tool";
                    fromLabel = scope.client.label || "external-mcp-client";
                    externalSource = scope.client.label || "external-mcp-client";
                  } else {
                    externalSource = "external-tool";
                  }

                  const nowMs = yield* Clock.currentTimeMillis;
                  asyncInboxSendSequence += 1;
                  const suffix = input.clientRequestId ?? `${nowMs}-${asyncInboxSendSequence}`;
                  const deliveryId = MailboxDeliveryId.make(
                    `inbx-send:${scope.requestNamespace}:${suffix}`,
                  );
                  const messageId = MessageId.make(deliveryId);

                  const dispatchFallback = Effect.fn("t3_thread_send.asyncInboxFallback")(
                    function* (delivery: AsyncInboxDelivery) {
                      const baseSend = {
                        projectId: targetShell.projectId,
                        commandId: CommandId.make(`async-inbox:fallback:${delivery.deliveryId}`),
                        threadId: input.threadId,
                        ...(scope.thread === undefined
                          ? {}
                          : { senderThreadId: scope.thread.threadId }),
                        ...(scope.thread === undefined && scope.client?.senderThread !== undefined
                          ? { linkedSender: scope.client.senderThread }
                          : {}),
                        messageId,
                        text: input.message,
                        attachments: [] as const,
                        createdBy: "agent" as const,
                        creationSource: "mcp" as const,
                      };
                      const fallbackMode = mode === "steer" ? "steer" : "auto";
                      yield* threads.sendToThread({ ...baseSend, mode: fallbackMode }).pipe(
                        Effect.catchIf(
                          (error) =>
                            fallbackMode === "steer" &&
                            error._tag === "ThreadManagementNoSteerableRunError",
                          () =>
                            threads.sendToThread({
                              ...baseSend,
                              commandId: CommandId.make(
                                `async-inbox:fallback-auto:${delivery.deliveryId}`,
                              ),
                              mode: "auto",
                            }),
                        ),
                        Effect.asVoid,
                        Effect.catchCause((cause) =>
                          Effect.logWarning(
                            "Async inbox 1-minute steer fallback failed for t3_thread_send",
                            {
                              targetThreadId: input.threadId,
                              deliveryId: delivery.deliveryId,
                              cause,
                            },
                          ),
                        ),
                      );
                    },
                  );

                  const outcome = yield* asyncInbox.enqueueIncomingMessage({
                    deliveryId,
                    sourceKind,
                    fromThreadId: senderThreadId,
                    externalSource,
                    fromLabel,
                    fromLink,
                    toThreadId: input.threadId,
                    subject: null,
                    compactSummary: null,
                    message: input.message,
                    urgent: true,
                    requireVerifiedWaiter: true,
                    armFallbackForNonUrgent: true,
                    fallbackOnDisconnect: true,
                    onSteerFallback: dispatchFallback,
                  });

                  if (outcome.mode === "async_inbox") {
                    return {
                      threadId: input.threadId,
                      link: McpInvocationContext.threadLinkFor(
                        scope,
                        input.threadId,
                        targetShell.title,
                      ),
                      messageId,
                      runId: activeRunId,
                      status: targetShell.activityRunStatus ?? "running",
                      delivery: "steered" as const,
                      read: false,
                    };
                  }
                }
              }
            }
          }

          return yield* service.sendToThread(scope, input);
        }),
    ),
    // There the thread's parent is here, so only this side can make a follow-up a task.
    (input, environmentId, sent) =>
      Effect.gen(function* () {
        const scope = yield* McpInvocationContext.McpInvocationContext;
        const remote = yield* RemoteDelegation.RemoteDelegation;
        return yield* remote.followUp(scope, environmentId, input, sent);
      }),
  ),
  t3_thread_wait: McpToolAccess.reads((input) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const service = yield* OrchestratorMcpService.OrchestratorMcpService;
      return yield* service.waitForThread(scope, input);
    }),
  ),
  t3_thread_handoff: McpToolAccess.writesThreads(
    () => [],
    (input) =>
      Effect.gen(function* () {
        const scope = yield* McpInvocationContext.McpInvocationContext;
        const handoff = yield* ThreadHandoff.ThreadHandoff;
        // An agent only asks: the user confirms in the thread and picks the machine.
        const proposed = yield* handoff
          .propose(scope, {
            environmentId: input.environmentId,
            projectId: input.projectId,
            continuationPrompt: input.continuationPrompt,
          })
          .pipe(
            Effect.mapError(
              (error) =>
                new OrchestratorMcpFailure({
                  code:
                    error.reason === "not_found"
                      ? "thread_not_found"
                      : error.reason === "refused"
                        ? "invalid_request"
                        : "orchestration_error",
                  message: error.message,
                }),
            ),
          );
        return {
          state: "proposed" as const,
          environmentId: proposed.environmentId ?? null,
          label: proposed.label ?? null,
          message: `The user was asked to confirm the move${
            proposed.label === undefined ? "" : ` to ${proposed.label}`
          } in a card. End your turn: the thread moves if they accept and stays here if they decline. Do not ask again.`,
        };
      }),
  ),
  t3_environment_links: McpToolAccess.reads(() =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const forwarding = yield* PeerForwarding.PeerForwarding;
      return yield* forwarding.links(scope);
    }),
  ),
  // A link lets every agent here reach the other environment, so it is an
  // environment setting: full access, and never for linked work.
  t3_environment_link: McpToolAccess.writesEnvironment((input) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const requests = yield* PeerLinkRequests.PeerLinkRequests;
      return yield* requests.request(scope, input);
    }),
  ),
  t3_environment_unlink: McpToolAccess.writesEnvironment(({ environmentId }) =>
    Effect.gen(function* () {
      const links = yield* PeerLinks.PeerLinks;
      const result = yield* links
        .unlink(environmentId)
        .pipe(
          Effect.mapError(
            (error) =>
              new OrchestratorMcpFailure({ code: "orchestration_error", message: error.message }),
          ),
        );
      return { environmentId, ...result };
    }),
  ),
  t3_thread_interrupt: McpToolAccess.writesThreads(
    (input) => [input.threadId],
    (input) =>
      Effect.gen(function* () {
        const scope = yield* McpInvocationContext.McpInvocationContext;
        const service = yield* OrchestratorMcpService.OrchestratorMcpService;
        return yield* service.interruptThread(scope, input);
      }),
  ),
  t3_thread_force_stop: McpToolAccess.writesThreads(
    (input) => [input.threadId],
    (input) =>
      Effect.gen(function* () {
        const scope = yield* McpInvocationContext.McpInvocationContext;
        const service = yield* OrchestratorMcpService.OrchestratorMcpService;
        return yield* service.forceStopThread(scope, input);
      }),
  ),
} satisfies McpToolAccess.Handlers<typeof OrchestratorToolkit.tools>;

export const layer = McpToolAccess.toLayer(OrchestratorToolkit, handlers);
