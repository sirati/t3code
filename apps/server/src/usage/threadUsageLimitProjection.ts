import {
  ProviderDriverKind,
  type OrchestrationV2Run,
  type OrchestrationV2ThreadProjection,
  type OrchestrationV2ThreadShell,
  type OrchestrationV2TurnItem,
  type OrchestrationV2UsageLimitInfo,
  type ProviderInstanceId,
  type RunId,
  type ServerSettings as ServerSettingsValue,
} from "@t3tools/contracts";
import {
  buildUsageLimitInfo,
  latestRootProviderFailure,
} from "@t3tools/shared/orchestrationV2ThreadError";
import * as DateTime from "effect/DateTime";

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
