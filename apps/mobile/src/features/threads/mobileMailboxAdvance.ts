import { isThreadWorking } from "@t3tools/client-runtime/state/thread-inbox";
import {
  selectMailboxPrefetchTargets,
  type MailboxPrefetchTarget,
} from "@t3tools/client-runtime/state/mailbox-prefetch";
import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/shell";
import {
  resolveEffectiveGroupMode,
  resolveEffectivePinMode,
  resolveNextMailboxThread,
  threadViewHiddenKeysSet,
  threadViewPinnedKeysSet,
  threadViewProjectKeysSet,
  threadViewUnpinnedKeysSet,
} from "@t3tools/client-runtime/state/thread-list";
import {
  DEFAULT_THREAD_VIEW_ID,
  EnvironmentId,
  ProjectId,
  type MailboxQueueDeferral,
  type ScopedThreadRef,
  type ThreadView,
} from "@t3tools/contracts";

import { scopedThreadKey } from "../../lib/scopedEntities";
import { buildThreadListItems } from "./threadList";

export function resolveThreadViewProjectRefs(view: ThreadView): ReadonlyArray<{
  readonly environmentId: EnvironmentId;
  readonly projectId: ProjectId;
}> | null {
  if (view.id === DEFAULT_THREAD_VIEW_ID) return null;
  const keys = threadViewProjectKeysSet(view);
  if (keys === null) return null;
  return [...keys].flatMap((entry) => {
    const separator = entry.indexOf(":");
    if (separator <= 0 || separator >= entry.length - 1) return [];
    return [
      {
        environmentId: EnvironmentId.make(entry.slice(0, separator)),
        projectId: ProjectId.make(entry.slice(separator + 1)),
      },
    ];
  });
}

export interface ResolveMobileMailboxQueueInput {
  readonly activeView: ThreadView;
  readonly mailboxQueueDeferrals: ReadonlyArray<MailboxQueueDeferral>;
  readonly threads: ReadonlyArray<EnvironmentThreadShell>;
  readonly environmentId: EnvironmentId | null;
  readonly projectRefs: ReadonlyArray<{
    readonly environmentId: EnvironmentId;
    readonly projectId: ProjectId;
  }> | null;
  readonly now: string;
  readonly otherWorkspaceThreadKeys: ReadonlySet<string>;
  readonly sentFromThreadKeys: ReadonlySet<string>;
  readonly queuedThreadKeys: ReadonlySet<string>;
  readonly inboxReturnAt?: (thread: EnvironmentThreadShell) => number | undefined;
}

export function resolveMobileMailboxQueue(input: ResolveMobileMailboxQueueInput): {
  readonly mailboxQueueThreads: ReadonlyArray<EnvironmentThreadShell>;
  readonly mailboxSnoozedThreads: ReadonlyArray<EnvironmentThreadShell>;
} {
  if (input.activeView.mode !== "mailbox") {
    return { mailboxQueueThreads: [], mailboxSnoozedThreads: [] };
  }

  const layout = buildThreadListItems({
    threads: input.threads.filter((thread) => thread.archivedAt === null),
    environmentId: input.environmentId,
    projectRefs: input.projectRefs,
    searchQuery: "",
    queuedThreadKeys: input.queuedThreadKeys,
    now: input.now,
    workingShelfEnabled: true,
    mailboxMode: true,
    hiddenThreadKeys: threadViewHiddenKeysSet(input.activeView),
    otherWorkspaceThreadKeys: input.otherWorkspaceThreadKeys,
    sentFromThreadKeys: input.sentFromThreadKeys,
    mailboxQueueDeferrals: input.mailboxQueueDeferrals,
    mailboxSnoozes: input.activeView.mailboxSnoozes,
    pinnedBehavior: input.activeView.pinnedBehavior,
    pinMode: resolveEffectivePinMode(input.activeView),
    pinnedThreadKeys: threadViewPinnedKeysSet(input.activeView),
    unpinnedThreadKeys: threadViewUnpinnedKeysSet(input.activeView),
    pinnedThreadOrder: input.activeView.pinnedThreadKeys,
    groupMode: resolveEffectiveGroupMode(input.activeView),
    viewThreadGroups: input.activeView.threadGroups,
    ungroupedThreadKeys: input.activeView.ungroupedThreadKeys,
    isWorking: isThreadWorking,
    inboxReturnAt: input.inboxReturnAt,
  });

  return {
    mailboxQueueThreads: layout.mailboxQueueThreads ?? [],
    mailboxSnoozedThreads: layout.mailboxSnoozedThreads ?? [],
  };
}

export interface SelectMobileMailboxPrefetchTargetsInput extends ResolveMobileMailboxQueueInput {
  readonly currentThreadKey: string | null;
  readonly excludeKeys?: ReadonlySet<string> | undefined;
  readonly count?: number | undefined;
}

export function selectMobileMailboxPrefetchTargets(
  input: SelectMobileMailboxPrefetchTargetsInput,
): ReadonlyArray<MailboxPrefetchTarget> {
  if (input.activeView.mode !== "mailbox") return [];
  const { mailboxQueueThreads, mailboxSnoozedThreads } = resolveMobileMailboxQueue(input);
  return selectMailboxPrefetchTargets({
    mailboxQueueThreads,
    mailboxSnoozedThreads,
    currentThreadKey: input.currentThreadKey,
    excludeKeys: input.excludeKeys,
    count: input.count,
  });
}

export interface PlanMobileMailboxAdvanceInput extends ResolveMobileMailboxQueueInput {
  readonly threadRef: ScopedThreadRef;
  readonly excludeKeys?: ReadonlySet<string> | undefined;
  readonly onClearSearch?: (() => void) | undefined;
  readonly onSelectThread: (thread: EnvironmentThreadShell) => void;
}

/**
 * Plans a mailbox-mode advance against the unfiltered FIFO mailbox queue (ignoring any active
 * search query). Executing the returned callback closes/clears search first and then navigates
 * to the top remaining thread, or returns false at inbox zero.
 */
export function planMobileMailboxAdvanceTarget(
  input: PlanMobileMailboxAdvanceInput,
): () => boolean {
  if (input.activeView.mode !== "mailbox") return () => false;

  const { mailboxQueueThreads, mailboxSnoozedThreads } = resolveMobileMailboxQueue(input);
  const currentKey = scopedThreadKey(input.threadRef.environmentId, input.threadRef.threadId);
  const nextThread =
    resolveNextMailboxThread(mailboxQueueThreads, currentKey, input.excludeKeys) ??
    resolveNextMailboxThread(mailboxSnoozedThreads, currentKey, input.excludeKeys);

  return () => {
    input.onClearSearch?.();
    if (nextThread) {
      input.onSelectThread(nextThread);
      return true;
    }
    return false;
  };
}
