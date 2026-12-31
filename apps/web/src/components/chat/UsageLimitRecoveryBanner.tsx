import { mSource, useMessages, T, msg, useGT } from "gt-react";
import { thrownErrorMessage } from "@t3tools/client-runtime/errors";
import type { MessageResolver } from "~/i18n/messages";
import type { RunId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2LimitRecovery,
  OrchestrationV2LimitRecoveryUpdate,
} from "@t3tools/contracts/orchestrationV2";
import { type TimestampFormat } from "@t3tools/contracts/settings";
import { countdownSecondsStore, deadlineStore } from "@t3tools/client-runtime/clock";
import {
  formatProviderErrorRetryStatus,
  isProviderErrorRecovery,
  limitRecoveryOwnsSnooze,
} from "@t3tools/client-runtime/state/thread-execution";
import {
  CHATGPT_USAGE_LIMIT_CODE,
  CHATGPT_WORKSPACE_USAGE_LIMIT_CODE,
} from "@t3tools/shared/usageLimits";
import { GaugeIcon, RotateCcwIcon } from "lucide-react";
import { useState, useSyncExternalStore } from "react";
import { useDeadlinePassed } from "../../hooks/useDeadline";
import { OpenAI } from "../Icons";
import { ChatGptUsageButton } from "../settings/ChatGptUsageButton";
import { Button, InlineButton } from "../ui/button";
import { formatUpcomingTimestamp } from "../../timestampFormat";
import { toastManager } from "../ui/toast";
import type { ComposerBannerStackItem } from "./ComposerBannerStack";
import { copyAdminRequest } from "./ThreadErrorBanner";

type RecoveryProps = {
  runId: RunId;
  errorCode: string | null;
  resetAt: string | null;
  proxyRecoveryId?: string | null;
  isRetry: boolean;
  stoppedAt: string;
  settled: boolean;
  requestPending: boolean;
  snoozedUntil: string | null;
  recovery: OrchestrationV2LimitRecovery | null;
  timestampFormat: TimestampFormat;
  resetPassed?: boolean;
  displayPassed?: boolean;
  onChange: (recovery: OrchestrationV2LimitRecoveryUpdate) => Promise<void>;
};

function parseEpochMs(isoDate: string | null): number | null {
  if (isoDate === null) return null;
  const parsed = Date.parse(isoDate);
  return Number.isFinite(parsed) ? parsed : null;
}

function limitRecoveryScheduleState(
  props: Pick<
    RecoveryProps,
    | "runId"
    | "resetAt"
    | "proxyRecoveryId"
    | "stoppedAt"
    | "settled"
    | "requestPending"
    | "recovery"
    | "snoozedUntil"
  >,
) {
  // The server refuses recovery changes while a request is pending.
  const hasProxyRecovery =
    Boolean(props.proxyRecoveryId) ||
    (props.recovery?.runId === props.runId && props.recovery.source === "cliproxy");
  const canSchedule =
    !props.settled &&
    !props.requestPending &&
    (hasProxyRecovery ||
      (props.resetAt !== null && Date.parse(props.resetAt) > Date.parse(props.stoppedAt)));
  const resumes =
    canSchedule &&
    props.recovery?.runId === props.runId &&
    props.recovery.resetAt === props.resetAt &&
    props.recovery.autoResume;
  const displayAt =
    resumes &&
    props.resetAt &&
    props.snoozedUntil &&
    Date.parse(props.snoozedUntil) > Date.parse(props.resetAt)
      ? props.snoozedUntil
      : props.resetAt;
  return { canSchedule, resumes, displayAt };
}

export function useUsageLimitRecoveryBannerItem(
  props: RecoveryProps | null,
  providedResolve?: MessageResolver,
): ComposerBannerStackItem | null {
  const currentMessages = useMessages();
  const resolve = providedResolve ?? currentMessages;
  const providerErrorActive =
    props !== null &&
    !props.settled &&
    !props.requestPending &&
    isProviderErrorRecovery(props.recovery) &&
    props.recovery?.runId === props.runId &&
    props.recovery.autoResume &&
    props.resetAt !== null;
  const countdownStore = countdownSecondsStore(
    providerErrorActive && props !== null ? parseEpochMs(props.resetAt) : null,
  );
  const remainingSeconds = useSyncExternalStore(
    countdownStore.subscribe,
    countdownStore.getSnapshot,
    countdownStore.getSnapshot,
  );
  const displayAt = props === null ? null : limitRecoveryScheduleState(props).displayAt;
  const resetPassed = useDeadlinePassed(
    props === null || providerErrorActive ? null : parseEpochMs(props.resetAt),
  );
  const displayPassed = useDeadlinePassed(providerErrorActive ? null : parseEpochMs(displayAt));
  if (props === null) return null;
  if (providerErrorActive && props.resetAt !== null) {
    return {
      id: `provider-error-recovery:${props.runId}`,
      variant: "warning",
      group: "environment",
      icon: <RotateCcwIcon />,
      title: formatProviderErrorRetryStatus(remainingSeconds, resolve),
      actions: (
        <ProviderErrorRecoveryActions
          key={`${props.runId}:${props.resetAt}`}
          runId={props.runId}
          resetAt={props.resetAt}
          onChange={props.onChange}
        />
      ),
    };
  }
  return usageLimitRecoveryBannerItem({ ...props, resetPassed, displayPassed }, resolve);
}

function ProviderErrorRecoveryActions({
  runId,
  resetAt,
  onChange,
}: {
  readonly runId: RunId;
  readonly resetAt: string;
  readonly onChange: (recovery: OrchestrationV2LimitRecoveryUpdate) => Promise<void>;
}) {
  const m = useMessages();
  const gt = useGT();
  const [pendingAction, setPendingAction] = useState<"retry_now" | "cancel" | null>(null);
  const pending = pendingAction !== null;

  async function act(action: "retry_now" | "cancel") {
    setPendingAction(action);
    try {
      await onChange({
        runId,
        resetAt: action === "retry_now" ? new Date().toISOString() : resetAt,
        source: "provider_error",
        autoResume: action === "retry_now",
        snooze: false,
      });
    } catch (cause) {
      toastManager.add({
        type: "error",
        title:
          action === "retry_now"
            ? m(msg("Could not retry now"))
            : m(msg("Could not cancel automatic retry")),
        description: thrownErrorMessage(cause, m) ?? m(msg("An error occurred.")),
      });
    }
    setPendingAction(null);
  }

  return (
    <span className="flex flex-wrap items-center gap-x-3 gap-y-1 px-1">
      <InlineButton touchTarget="padded" disabled={pending} onClick={() => void act("retry_now")}>
        {pendingAction === "retry_now" ? gt`Saving...` : gt`Retry now`}
      </InlineButton>
      <InlineButton touchTarget="padded" disabled={pending} onClick={() => void act("cancel")}>
        {pendingAction === "cancel" ? gt`Saving...` : gt`Cancel`}
      </InlineButton>
    </span>
  );
}

function usageLimitRecoveryBannerItem(
  props: RecoveryProps,
  resolve: MessageResolver = mSource,
): ComposerBannerStackItem {
  const { runId, errorCode, resetAt, timestampFormat } = props;
  const { canSchedule, resumes, displayAt } = limitRecoveryScheduleState(props);
  const resetAtMs = parseEpochMs(resetAt);
  const displayAtMs = parseEpochMs(displayAt);
  const resetPassed = props.resetPassed ?? (resetAtMs !== null && resetAtMs <= Date.now());
  const displayPassed = props.displayPassed ?? (displayAtMs !== null && displayAtMs <= Date.now());
  const workspaceLimit = errorCode === CHATGPT_WORKSPACE_USAGE_LIMIT_CODE;
  const chatGptLimit = workspaceLimit || errorCode === CHATGPT_USAGE_LIMIT_CODE;
  const recoveryActions = canSchedule ? (
    <RecoveryActions key={`${runId}:${resetAt}`} {...props} />
  ) : null;
  const resumesUpcoming = resumes && !displayPassed;
  const shownAt = resumesUpcoming ? displayAt : resetAt;
  const formattedTime = shownAt
    ? formatUpcomingTimestamp(shownAt, timestampFormat, undefined, undefined, resolve)
    : null;
  const resetDescription =
    props.isRetry && displayPassed
      ? resolve(msg("Waiting to retry"))
      : formattedTime !== null
        ? resumesUpcoming
          ? resolve(msg`Resumes ${{ time: formattedTime }}`)
          : resetPassed
            ? resolve(msg`Reset ${{ time: formattedTime }}`)
            : resolve(msg`Resets ${{ time: formattedTime }}`)
        : props.proxyRecoveryId ||
            (props.recovery?.runId === runId && props.recovery.source === "cliproxy")
          ? resolve(msg("Waiting for provider availability"))
          : resolve(msg("Reset time unavailable; retry manually"));
  if (!chatGptLimit) {
    return {
      id: `usage-limit-recovery:${runId}`,
      variant: "warning",
      group: "environment",
      icon: <GaugeIcon />,
      title: resolve(msg("Usage limit reached")),
      description: resetDescription,
      actions: recoveryActions,
    };
  }
  // OpenAI's partner guidelines specify this ChatGPT notice and its actions.
  return {
    id: `usage-limit-recovery:${runId}`,
    variant: "warning",
    group: "environment",
    icon: <OpenAI aria-hidden="true" />,
    title: resolve(msg("ChatGPT usage limit reached")),
    description: workspaceLimit
      ? resolve(
          msg("You've reached your workspace's limit for using your ChatGPT plan in other apps."),
        )
      : resetDescription,
    actions: (
      <>
        {workspaceLimit && props.isRetry && resumes ? (
          <span className="text-muted-foreground">{resetDescription}</span>
        ) : null}
        {recoveryActions}
        {workspaceLimit ? (
          <Button size="xs" variant="ghost" onClick={copyAdminRequest}>
            <T>Copy request for admin</T>
          </Button>
        ) : (
          <ChatGptUsageButton size="xs" variant="ghost" />
        )}
      </>
    ),
  };
}

function RecoveryActions({
  runId,
  resetAt,
  proxyRecoveryId,
  recovery,
  snoozedUntil,
  onChange,
}: RecoveryProps) {
  const m = useMessages();
  const gt = useGT();
  const [pendingAction, setPendingAction] = useState<"resume" | "snooze" | null>(null);
  const pending = pendingAction !== null;

  const scheduled =
    recovery?.runId === runId && recovery.resetAt === resetAt && recovery.autoResume;
  // The server leaves snoozedUntil in place after the timer wakes the thread,
  // so a snooze whose reset has passed is no longer active.
  const resetPassed = useDeadlinePassed(resetAt === null ? null : Date.parse(resetAt));
  const snoozed =
    limitRecoveryOwnsSnooze({ runId, resetAt, recovery, snoozedUntil }) && !resetPassed;
  const hasProxyRecovery =
    Boolean(proxyRecoveryId) || (recovery?.runId === runId && recovery.source === "cliproxy");
  const matchedRecovery = recovery?.runId === runId ? recovery : null;
  async function toggle(action: "resume" | "snooze") {
    if (resetAt === null && (!hasProxyRecovery || action === "snooze")) return;
    if (action === "snooze" && resetAt !== null && !snoozed && Date.parse(resetAt) <= Date.now()) {
      toastManager.add({
        type: "error",
        title: m(msg("Could not snooze thread")),
        description: m(msg("The reset time has passed. Retry the thread manually.")),
      });
      // The deadline timer can lag after a throttled tab or sleep; disable now.
      deadlineStore(Date.parse(resetAt)).refresh();
      return;
    }
    setPendingAction(action);
    try {
      await onChange({
        runId,
        resetAt,
        ...(proxyRecoveryId ? { proxyRecoveryId } : {}),
        ...(matchedRecovery?.source !== undefined ? { source: matchedRecovery.source } : {}),
        ...(matchedRecovery?.budgetBucket !== undefined
          ? { budgetBucket: matchedRecovery.budgetBucket }
          : {}),
        ...(action === "resume" ? { autoResume: !scheduled } : { snooze: !snoozed }),
      });
    } catch (cause) {
      toastManager.add({
        type: "error",
        title:
          action === "resume"
            ? m(msg("Could not change auto-resume"))
            : m(msg("Could not snooze thread")),
        description: thrownErrorMessage(cause, m) ?? m(msg("An error occurred.")),
      });
    }
    setPendingAction(null);
  }
  // Inline errors would widen the actions column and crush the title.
  return (
    <span className="flex flex-wrap items-center gap-x-3 gap-y-1 px-1">
      <InlineButton touchTarget="padded" disabled={pending} onClick={() => void toggle("resume")}>
        {pendingAction === "resume"
          ? gt`Saving...`
          : scheduled
            ? gt`Cancel auto-resume`
            : resetPassed
              ? gt`Resume now`
              : hasProxyRecovery
                ? gt`Resume when available`
                : gt`Resume at reset`}
      </InlineButton>
      <InlineButton
        touchTarget="padded"
        disabled={pending || resetAt === null || (!snoozed && resetPassed)}
        onClick={() => void toggle("snooze")}
      >
        {pendingAction === "snooze"
          ? gt`Saving...`
          : snoozed
            ? gt`Wake now`
            : gt`Snooze until reset`}
      </InlineButton>
    </span>
  );
}
