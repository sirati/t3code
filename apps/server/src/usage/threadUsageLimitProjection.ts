import type { RunId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2Run,
  OrchestrationV2ThreadProjection,
  OrchestrationV2ThreadShell,
  OrchestrationV2TurnItem,
  OrchestrationV2UsageLimitInfo,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, type ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerSettings as ServerSettingsValue } from "@t3tools/contracts/settings";
import {
  buildUsageLimitInfo,
  latestRootProviderFailure,
} from "@t3tools/shared/orchestrationV2ThreadError";
import * as DateTime from "effect/DateTime";
import type { ActiveDelegateQuotaHold } from "../orchestration-v2/DelegateLaunches.ts";

export type UsageLimitProjectionSettings = Pick<
  ServerSettingsValue,
  "autoResumeLimitedThreads" | "providerInstances"
>;

function resolveProviderDriver(
  instanceId: ProviderInstanceId,
  settings: Pick<ServerSettingsValue, "providerInstances">,
): ProviderDriverKind | undefined {
  const configured = settings.providerInstances[instanceId]?.driver;
  if (configured !== undefined) return configured;
  if (instanceId === "claudeAgent" || instanceId === "codex" || instanceId === "antigravity") {
    return ProviderDriverKind.make(instanceId);
  }
  return undefined;
}

export function parkedDelegateUsageLimitInfo(input: {
  readonly runId?: RunId | null | undefined;
  readonly hold: ActiveDelegateQuotaHold;
  readonly model?: string | null | undefined;
  readonly nowMs: number;
  readonly settings: Pick<ServerSettingsValue, "providerInstances">;
}): OrchestrationV2UsageLimitInfo {
  const model = input.model ?? input.hold.model ?? null;
  const reason =
    input.hold.scope === "model" && model
      ? `Queued behind an active usage limit hold for ${model} on ${input.hold.instanceId}.`
      : `Queued behind an active usage limit hold on ${input.hold.instanceId}.`;
  return buildUsageLimitInfo({
    runId: input.runId,
    resetAt: input.hold.resetAt,
    stoppedAtMs: input.hold.parkedAtMs,
    recovery: null,
    snoozedUntilMs: null,
    nowMs: input.nowMs,
    autoResumeEnabled: true,
    reason,
    providerInstanceId: input.hold.instanceId,
    model,
    driver: resolveProviderDriver(input.hold.instanceId, input.settings),
  });
}

export function shellUsageLimitInfo(
  shell: OrchestrationV2ThreadShell,
  nowMs: number,
  settings: UsageLimitProjectionSettings,
): OrchestrationV2UsageLimitInfo | undefined {
  if (
    shell.activityRunStatus != null ||
    shell.status !== "failed" ||
    shell.lastErrorClass !== "usage_limit"
  ) {
    return undefined;
  }
  return buildUsageLimitInfo({
    runId: shell.latestRunId,
    resetAt: shell.usageLimitResetAt ?? null,
    stoppedAtMs: DateTime.toEpochMillis(shell.updatedAt),
    recovery: shell.limitRecovery ?? null,
    snoozedUntilMs: shell.snoozedUntil != null ? DateTime.toEpochMillis(shell.snoozedUntil) : null,
    nowMs,
    autoResumeEnabled: settings.autoResumeLimitedThreads,
    reason: shell.lastError,
    providerInstanceId: shell.modelSelection.instanceId,
    model: shell.modelSelection.model,
    driver: resolveProviderDriver(shell.modelSelection.instanceId, settings),
    proxyRecoveryId: shell.proxyRecoveryId ?? null,
  });
}

export function runUsageLimitInfo(
  projection: Pick<OrchestrationV2ThreadProjection, "thread">,
  run: OrchestrationV2Run,
  errorItems: ReadonlyArray<OrchestrationV2TurnItem>,
  latestRunId: RunId | null,
  nowMs: number,
  settings: UsageLimitProjectionSettings,
): OrchestrationV2UsageLimitInfo | undefined {
  const failure = run.status === "failed" ? latestRootProviderFailure(run, errorItems) : null;
  if (run.status !== "failed" || failure?.class !== "usage_limit") {
    return undefined;
  }
  return buildUsageLimitInfo({
    runId: run.id,
    resetAt: failure.resetAt ?? null,
    stoppedAtMs: DateTime.toEpochMillis(run.completedAt ?? run.requestedAt),
    recovery: projection.thread.limitRecovery ?? null,
    snoozedUntilMs:
      projection.thread.snoozedUntil != null
        ? DateTime.toEpochMillis(projection.thread.snoozedUntil)
        : null,
    nowMs,
    autoResumeEnabled: run.id === latestRunId && settings.autoResumeLimitedThreads,
    reason: failure.message,
    providerInstanceId: run.modelSelection.instanceId,
    model: run.modelSelection.model,
    driver: resolveProviderDriver(run.modelSelection.instanceId, settings),
    proxyRecoveryId: failure.proxyRecoveryId ?? null,
  });
}
