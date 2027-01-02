import { useAtomMount } from "@effect/atom-react";
import { scopedThreadKey } from "@t3tools/client-runtime/environment";
import { parseThreadKey, threadKey } from "@t3tools/client-runtime/state/entities";
import { threadWokeAt } from "@t3tools/client-runtime/state/thread-settled";
import { createThreadVisitTracker } from "@t3tools/client-runtime/state/thread-visits";
import { resolveActiveWorkspaceSentFromKey } from "@t3tools/client-runtime/state/workspace-profiles";
import type { ScopedThreadRef } from "@t3tools/contracts/environment";
import * as DateTime from "effect/DateTime";
import * as Atom from "effect/reactivity/Atom";

import { environmentCatalog } from "../../connection/catalog";
import { useThreadHtmlPreviewTheme } from "../../hooks/useHtmlRenderTheme";
import { getDocumentActivity, subscribeDocumentActivity } from "../../lib/documentActivity";
import { useOwnerWindow } from "../../lib/ownerWindow";
import { useUiStateStore } from "../../uiStateStore";
import { environmentThreadShells, threadEnvironment, threadFamilies } from "../../state/threads";
import { activeThreadViewIsMailboxAtom } from "../../state/threadViews";
import {
  syncedWorkspacesStateAtom,
  workspaceProfileEnvironment,
} from "../../state/workspaceProfiles";
import { threadOpens } from "~/state/threadOpens";

// A thread pop-out is viewed through its own window, so each window has its own tracker.
const threadVisitTrackers = new WeakMap<Window, ReturnType<typeof createThreadVisitTracker>>();

// A scheduled wake can take effect without a newer server update, so the
// tracker is told when one does and can clear Woke at once.
const wakeAwareVisitShell = Atom.family((key: string) => {
  const ref = parseThreadKey(key);
  return Atom.make((get) => {
    const shell = get(environmentThreadShells.threadShellAtom(ref));
    if (shell === null) return null;
    // Read the server-confirmed visit watermark so unconfirmed optimistic visits cannot mark themselves accepted.
    const confirmedThread = get(threadFamilies.snapshotAtom(ref.environmentId))?.threads.find(
      (candidate) => candidate.id === ref.threadId,
    );
    const confirmedLastVisitedAt =
      confirmedThread === undefined
        ? shell.lastVisitedAt
        : confirmedThread.lastVisitedAt === undefined
          ? undefined
          : confirmedThread.lastVisitedAt === null
            ? null
            : DateTime.formatIso(confirmedThread.lastVisitedAt);
    const nowMs = Date.now();
    const wokeAt = threadWokeAt(shell, { now: new Date(nowMs).toISOString() });
    const wakeAtMs = shell.snoozedUntil == null ? NaN : Date.parse(shell.snoozedUntil);
    if (wokeAt === null && wakeAtMs > nowMs) {
      const timer = setTimeout(
        () => get.refreshSelf(),
        Math.min(wakeAtMs - nowMs + 50, 2_147_483_647),
      );
      get.addFinalizer(() => clearTimeout(timer));
    }
    const activeWorkspaceId = get(syncedWorkspacesStateAtom).activeWorkspace.id;
    const statesForThread =
      get(workspaceProfileEnvironment.statesAtom(ref.environmentId)).statesByThreadId.get(
        ref.threadId,
      ) ?? [];
    const unseenWorkspaceSendKey = resolveActiveWorkspaceSentFromKey({
      activeWorkspaceId,
      statesForThread,
    });
    return { ...shell, lastVisitedAt: confirmedLastVisitedAt, wokeAt, unseenWorkspaceSendKey };
  }).pipe(Atom.withLabel(`web-thread-visit-shell:${key}`));
});

function threadVisitTrackerFor(view: Window) {
  const existing = threadVisitTrackers.get(view);
  if (existing) return existing;
  const isViewed = () => {
    const activity = getDocumentActivity(view);
    return activity.visible && activity.focused;
  };
  const documentViewedAtom = Atom.make((get) => {
    get.addFinalizer(subscribeDocumentActivity(() => get.setSelf(isViewed()), view));
    return isViewed();
  }).pipe(Atom.withLabel("document-activity-viewed"));
  const tracker = createThreadVisitTracker({
    threadOpens,
    threadShellAtom: (ref) => wakeAwareVisitShell(threadKey(ref)),
    sessionGenerationAtom: environmentCatalog.sessionGenerationAtom,
    visit: threadEnvironment.visit,
    markLocalVisit: (ref, visitedAt) =>
      useUiStateStore.getState().markThreadVisited(scopedThreadKey(ref), visitedAt),
    viewingAtom: Atom.make((get) => {
      // Mailbox mode keeps threads unread on open until the user acts (sends or marks read).
      if (get(activeThreadViewIsMailboxAtom)) return false;
      return get(documentViewedAtom);
    }).pipe(Atom.withLabel("document-viewed")),
  });
  threadVisitTrackers.set(view, tracker);
  return tracker;
}

// The visit watermark is the one part of the chat view that follows the
// shell's updatedAt, which ticks while a run streams. The tracker subscribes to
// it outside React, so ChatView keeps reading the quiet shell.
export function ThreadVisitWatermark(props: { readonly threadRef: ScopedThreadRef }) {
  useAtomMount(threadVisitTrackerFor(useOwnerWindow())(props.threadRef));
  useThreadHtmlPreviewTheme(props.threadRef);
  return null;
}
