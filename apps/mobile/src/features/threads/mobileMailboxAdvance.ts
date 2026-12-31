import { isThreadWorking } from "@t3tools/client-runtime/state/thread-inbox";
import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/shell";
import {
  buildThreadListItems,
  resolveEffectiveGroupMode,
  resolveEffectivePinMode,
  resolveNextMailboxThread,
  threadViewHiddenKeysSet,
  threadViewPinnedKeysSet,
  threadViewProjectKeysSet,
  threadViewUnpinnedKeysSet,
} from "@t3tools/client-runtime/state/thread-list";
import { EnvironmentId, ProjectId } from "@t3tools/contracts/baseSchemas";
import type { ScopedThreadRef } from "@t3tools/contracts/environment";
import {
  DEFAULT_THREAD_VIEW_ID,
  type MailboxQueueDeferral,
  type ThreadView,
} from "@t3tools/contracts/threadViews";

import { scopedThreadKey } from "../../lib/scopedEntities";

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

export interface PlanMobileMailboxAdvanceInput {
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

  const currentKey = scopedThreadKey(input.threadRef.environmentId, input.threadRef.threadId);
  const nextThread =
    resolveNextMailboxThread(layout.mailboxQueueThreads ?? [], currentKey, input.excludeKeys) ??
    resolveNextMailboxThread(layout.mailboxSnoozedThreads ?? [], currentKey, input.excludeKeys);

  return () => {
    input.onClearSearch?.();
    if (nextThread) {
      input.onSelectThread(nextThread);
      return true;
    }
    return false;
  };
}
