import { useAtomValue } from "@effect/atom-react";
import { createThreadViewActions } from "@t3tools/client-runtime/state/thread-list";

import {
  effectiveThreadViewsStateAtom,
  persistThreadViewsPatch,
  selectActiveThreadView,
} from "../state/threadViews";
import { useClientSettings } from "./useSettings";

export function useThreadViews() {
  const { threadViews: persistedViews, mailboxQueueDeferrals } = useAtomValue(
    effectiveThreadViewsStateAtom,
  );
  const activeThreadViewId = useClientSettings((settings) => settings.activeThreadViewId);

  return createThreadViewActions({
    persistedViews,
    mailboxQueueDeferrals,
    activeThreadViewId,
    persistPatch: persistThreadViewsPatch,
    onSelectView: (viewId) => {
      void selectActiveThreadView(viewId);
    },
  });
}
