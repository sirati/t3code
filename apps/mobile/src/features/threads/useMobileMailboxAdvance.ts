import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/shell";
import { threadListInboxReturns } from "@t3tools/client-runtime/state/thread-list";
import type { EnvironmentId, ProjectId } from "@t3tools/contracts/baseSchemas";
import type { ScopedThreadRef } from "@t3tools/contracts/environment";
import type { M } from "gt-react-native";
import { useEffect, useRef } from "react";

import { scopedThreadKey } from "../../lib/scopedEntities";
import { useStableCallback } from "../../lib/useStableCallback";
import { appAtomRegistry } from "../../state/atom-registry";
import {
  effectiveMobileThreadViewsAtom,
  readActiveMobileThreadView,
  registerMobileMailboxAdvance,
} from "../../state/threadViews";
import { environmentThreadShells } from "../../state/threads";
import {
  planMobileMailboxAdvanceTarget,
  resolveThreadViewProjectRefs,
} from "./mobileMailboxAdvance";
import { createMobileMailboxListScopeRegistration } from "./mobileMailboxPrefetch";

export function useMobileMailboxAdvanceRegistration(input: {
  readonly fallbackThreads: ReadonlyArray<EnvironmentThreadShell>;
  readonly environmentId: EnvironmentId | null;
  readonly fallbackProjectRefs: ReadonlyArray<{
    readonly environmentId: EnvironmentId;
    readonly projectId: ProjectId;
  }> | null;
  readonly queuedThreadKeys: ReadonlySet<string>;
  readonly projectThreadForActiveWorkspace: (
    thread: EnvironmentThreadShell,
  ) => EnvironmentThreadShell;
  readonly isThreadInOtherWorkspaces: (thread: EnvironmentThreadShell) => boolean;
  readonly getRowSentFromLabel: (thread: EnvironmentThreadShell, resolve: M) => string | null;
  readonly resolveMessages: M;
  readonly onClearSearch?: (() => void) | undefined;
  readonly onSelectThread: (thread: EnvironmentThreadShell) => void;
}) {
  const planMobileMailboxAdvanceStable = useStableCallback(
    (threadRef: ScopedThreadRef, excludeKeys?: ReadonlySet<string>) => {
      const liveActiveView = readActiveMobileThreadView();
      if (liveActiveView.mode !== "mailbox") return () => false;
      const liveEffective = appAtomRegistry.get(effectiveMobileThreadViewsAtom);
      // Read live shells instead of the list's props so covered Home lists and active search
      // queries never plan against frozen or search-filtered thread state.
      const liveRawThreads = appAtomRegistry.get(
        environmentThreadShells.liveNavigationThreadShellsAtom,
      );
      const sourceThreads = liveRawThreads.length > 0 ? liveRawThreads : input.fallbackThreads;
      const liveThreads = sourceThreads.map(input.projectThreadForActiveWorkspace);
      const liveOtherWorkspaceKeys = new Set<string>();
      const liveSentFromKeys = new Set<string>();
      for (const thread of liveThreads) {
        const key = scopedThreadKey(thread.environmentId, thread.id);
        if (input.isThreadInOtherWorkspaces(thread)) {
          liveOtherWorkspaceKeys.add(key);
        } else if (input.getRowSentFromLabel(thread, input.resolveMessages) !== null) {
          liveSentFromKeys.add(key);
        }
      }
      const viewProjectRefs = resolveThreadViewProjectRefs(liveActiveView);
      return planMobileMailboxAdvanceTarget({
        activeView: liveActiveView,
        mailboxQueueDeferrals: liveEffective.mailboxQueueDeferrals,
        threads: liveThreads,
        environmentId: input.environmentId,
        projectRefs: viewProjectRefs ?? input.fallbackProjectRefs,
        now: new Date().toISOString(),
        otherWorkspaceThreadKeys: liveOtherWorkspaceKeys,
        sentFromThreadKeys: liveSentFromKeys,
        queuedThreadKeys: input.queuedThreadKeys,
        inboxReturnAt: threadListInboxReturns.returnedAt,
        threadRef,
        excludeKeys,
        onClearSearch: input.onClearSearch,
        onSelectThread: input.onSelectThread,
      });
    },
  );

  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- registers the active mailbox queue planner for ThreadDetailScreen and ThreadHeader auto-advance
  useEffect(
    () => registerMobileMailboxAdvance(planMobileMailboxAdvanceStable),
    [planMobileMailboxAdvanceStable],
  );

  const listScopeRegistrationRef = useRef<ReturnType<
    typeof createMobileMailboxListScopeRegistration
  > | null>(null);
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- registers this list's scope slot once on mount so filter updates never momentarily flash unfiltered scope
  useEffect(() => {
    const registration = createMobileMailboxListScopeRegistration();
    listScopeRegistrationRef.current = registration;
    return () => {
      listScopeRegistrationRef.current = null;
      registration.dispose();
    };
  }, []);
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- keeps the registered mailbox list scope aligned with the active environment and project filters
  useEffect(() => {
    listScopeRegistrationRef.current?.update({
      environmentId: input.environmentId,
      fallbackProjectRefs: input.fallbackProjectRefs,
    });
  }, [input.environmentId, input.fallbackProjectRefs]);

  return planMobileMailboxAdvanceStable;
}
