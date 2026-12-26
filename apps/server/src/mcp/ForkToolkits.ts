import {
  EMERGENCY_ACK_TOOL_NAME_SET,
  SCHEDULED_REMINDER_TOOL_NAME_SET,
  TURN_COMPLETION_VERIFIER_TOOL_NAME_SET,
  type ThreadId,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";

import * as AgentCityService from "../agentCity/AgentCityService.ts";
import { POSTBOX_TRIAGE_THREAD_ID_PREFIX } from "../agentCity/PostboxVanillaProjection.ts";
import * as EmergencyService from "../orchestration-v2/EmergencyService.ts";
import * as TurnCompletionVerifierService from "../orchestration-v2/TurnCompletionVerifierService.ts";
import * as ScheduledReminderForkService from "../scheduledTasks/ScheduledReminderForkService.ts";
import type { ServedToolkitRegistration } from "./McpHttpServer.ts";
import type * as McpInvocationContext from "./McpInvocationContext.ts";
import * as AgentCityHandlers from "./toolkits/agentCity/handlers.ts";
import {
  AgentCityMailboxToolkit,
  AgentCityToolkit,
  POSTBOX_TRIAGE_TOOL_NAME_SET,
  PostboxTriageToolkit,
} from "./toolkits/agentCity/tools.ts";
import * as EmergencyHandlers from "./toolkits/emergency/handlers.ts";
import { EmergencyAckToolkit } from "./toolkits/emergency/tools.ts";
import * as ScheduledReminderHandlers from "./toolkits/scheduledReminder/handlers.ts";
import { ScheduledReminderToolkit } from "./toolkits/scheduledReminder/tools.ts";
import * as SelfForkHandlers from "./toolkits/selfFork/handlers.ts";
import { SelfForkToolkit } from "./toolkits/selfFork/tools.ts";
import * as TurnCompletionVerifierHandlers from "./toolkits/turnCompletionVerifier/handlers.ts";
import { TurnCompletionVerifierToolkit } from "./toolkits/turnCompletionVerifier/tools.ts";
import * as UserMessageHandlers from "./toolkits/userMessage/handlers.ts";
import { UserMessageToolkit } from "./toolkits/userMessage/tools.ts";

export function makeForkToolkits(register: ServedToolkitRegistration) {
  const layerAgentCityToolkit = register(AgentCityToolkit, AgentCityHandlers.layer);
  const layerAgentCityMailboxToolkit = register(
    AgentCityMailboxToolkit,
    AgentCityHandlers.layerMailboxTools,
  );
  const layerSelfForkToolkit = register(SelfForkToolkit, SelfForkHandlers.layer);
  const layerUserMessageToolkit = register(UserMessageToolkit, UserMessageHandlers.layer);

  // Scoped fork-only toolkits registered outside `layerTools` so normal thread context budgets stay clean.
  const layerTurnCompletionVerifierToolkit = register(
    TurnCompletionVerifierToolkit,
    TurnCompletionVerifierHandlers.layer,
  );
  const layerScheduledReminderToolkit = register(
    ScheduledReminderToolkit,
    ScheduledReminderHandlers.layer,
  );
  const layerPostboxTriageToolkit = register(
    PostboxTriageToolkit,
    AgentCityHandlers.layerPostboxTriage,
  );
  const layerEmergencyAckToolkit = register(EmergencyAckToolkit, EmergencyHandlers.layer);

  return {
    layerTools: Layer.mergeAll(
      layerAgentCityToolkit,
      layerAgentCityMailboxToolkit,
      layerSelfForkToolkit,
      layerUserMessageToolkit,
    ),
    layerScopedToolkits: Layer.mergeAll(
      layerTurnCompletionVerifierToolkit,
      layerScheduledReminderToolkit,
      layerPostboxTriageToolkit,
      layerEmergencyAckToolkit,
    ),
    layerTurnCompletionVerifierToolkit,
    layerScheduledReminderToolkit,
    layerPostboxTriageToolkit,
    layerEmergencyAckToolkit,
  };
}

/** Resolves scoped fork-session flags attached to `McpInvocationScope` during `/mcp` auth. */
export const makeForkScopeResolver = Effect.gen(function* () {
  const turnCompletionVerifier = yield* Effect.serviceOption(
    TurnCompletionVerifierService.TurnCompletionVerifierService,
  );
  const scheduledReminderFork = yield* Effect.serviceOption(
    ScheduledReminderForkService.ScheduledReminderForkService,
  );
  const agentCity = yield* Effect.serviceOption(AgentCityService.AgentCityService);
  const emergencyService = yield* Effect.serviceOption(EmergencyService.EmergencyService);

  // Untraced: called inside `McpHttpServer.authenticateRequest`, which already owns the span.
  return Effect.fnUntraced(function* (threadId: ThreadId | undefined) {
    if (threadId === undefined) return {};
    const verifierSession = Option.isNone(turnCompletionVerifier)
      ? undefined
      : yield* turnCompletionVerifier.value.getVerifierSession(threadId);
    const reminderForkSession = Option.isNone(scheduledReminderFork)
      ? undefined
      : yield* scheduledReminderFork.value.getForkSession(threadId);
    const postboxTriageSession = Option.isSome(agentCity)
      ? yield* agentCity.value.getActiveTriageSession(threadId)
      : threadId.startsWith(POSTBOX_TRIAGE_THREAD_ID_PREFIX)
        ? { forkThreadId: threadId }
        : undefined;
    const emergencyActive = Option.isNone(emergencyService)
      ? false
      : yield* emergencyService.value.hasActiveEmergencyForThread(threadId);
    return {
      ...(verifierSession === undefined
        ? {}
        : {
            turnCompletionVerifier: {
              parentThreadId: verifierSession.parentThreadId,
              parentRunId: verifierSession.parentRunId,
            },
          }),
      ...(reminderForkSession === undefined
        ? {}
        : {
            scheduledReminderFork: {
              parentThreadId: reminderForkSession.parentThreadId,
              taskId: reminderForkSession.taskId,
            },
          }),
      ...(postboxTriageSession === undefined ? {} : { postboxTriage: postboxTriageSession }),
      ...(emergencyActive ? { emergencyActive: true as const } : {}),
    } satisfies Pick<
      McpInvocationContext.McpInvocationScope,
      "turnCompletionVerifier" | "scheduledReminderFork" | "postboxTriage" | "emergencyActive"
    >;
  });
});

/** Scoped fork tools stay eagerly listed for their own active fork even under deferred modes. */
export function isEagerlyListedScopedForkTool(
  scopeValue: McpInvocationContext.McpInvocationScope | undefined,
  target: string,
): boolean {
  if (
    scopeValue?.turnCompletionVerifier !== undefined &&
    TURN_COMPLETION_VERIFIER_TOOL_NAME_SET.has(target)
  ) {
    return true;
  }
  if (
    scopeValue?.scheduledReminderFork !== undefined &&
    SCHEDULED_REMINDER_TOOL_NAME_SET.has(target)
  ) {
    return true;
  }
  if (scopeValue?.postboxTriage !== undefined && POSTBOX_TRIAGE_TOOL_NAME_SET.has(target)) {
    return true;
  }
  if (scopeValue?.emergencyActive === true && EMERGENCY_ACK_TOOL_NAME_SET.has(target)) {
    return true;
  }
  return false;
}
