import {
  DEFAULT_THREAD_VIEW_ID,
  MailboxQueueDeferrals,
  ThreadViews,
  normalizeMailboxQueueDeferrals,
  normalizeThreadViews,
  type MailboxQueueDeferral,
  type ThreadView,
} from "@t3tools/contracts";
import {
  clearMailboxDeferral,
  deferMailboxThread,
  resolveActiveThreadView,
  resolveThreadViews,
  type DeferMailboxThreadOptions,
  type MailQueueThread,
} from "@t3tools/client-runtime/state/thread-list";
import { runAtomCommand } from "@t3tools/client-runtime/state/runtime";
import { Atom } from "effect/reactivity";
import * as Schema from "effect/Schema";

import { appAtomRegistry } from "../rpc/atomRegistry";
import {
  getClientSettings,
  subscribeClientSettings,
  updateClientSettings,
} from "../hooks/useSettings";
import { primaryEnvironmentIdAtom } from "./primaryEnvironment";
import { primaryServerSettingsAtom, serverEnvironment } from "./server";

const LOCAL_THREAD_VIEWS_STORAGE_KEY = "t3code:thread-views-local:v1";

const LocalThreadViewsFallbackSchema = Schema.Struct({
  threadViews: ThreadViews,
  mailboxQueueDeferrals: MailboxQueueDeferrals,
});

interface LocalThreadViewsFallback {
  readonly threadViews: ReadonlyArray<ThreadView>;
  readonly mailboxQueueDeferrals: ReadonlyArray<MailboxQueueDeferral>;
}

const EMPTY_LOCAL_FALLBACK: LocalThreadViewsFallback = {
  threadViews: [],
  mailboxQueueDeferrals: [],
};

const decodeLocalFallback = Schema.decodeUnknownOption(LocalThreadViewsFallbackSchema);
const fallbackListeners = new Set<() => void>();

function readLocalFallbackFromStorage(): LocalThreadViewsFallback {
  if (typeof window === "undefined") return EMPTY_LOCAL_FALLBACK;
  try {
    const raw = window.localStorage.getItem(LOCAL_THREAD_VIEWS_STORAGE_KEY);
    if (!raw) return EMPTY_LOCAL_FALLBACK;
    const decoded = decodeLocalFallback(JSON.parse(raw));
    if (decoded._tag === "None") return EMPTY_LOCAL_FALLBACK;
    return {
      threadViews: normalizeThreadViews(decoded.value.threadViews),
      mailboxQueueDeferrals: normalizeMailboxQueueDeferrals(decoded.value.mailboxQueueDeferrals),
    };
  } catch {
    return EMPTY_LOCAL_FALLBACK;
  }
}

let localFallbackSnapshot: LocalThreadViewsFallback = readLocalFallbackFromStorage();

function emitFallbackChange(): void {
  for (const listener of Array.from(fallbackListeners)) listener();
}

export function subscribeLocalThreadViewsFallback(listener: () => void): () => void {
  fallbackListeners.add(listener);
  return () => {
    fallbackListeners.delete(listener);
  };
}

export function getLocalThreadViewsFallbackSnapshot(): LocalThreadViewsFallback {
  return localFallbackSnapshot;
}

export function writeLocalThreadViewsFallback(next: LocalThreadViewsFallback): void {
  const normalized: LocalThreadViewsFallback = {
    threadViews: normalizeThreadViews(next.threadViews),
    mailboxQueueDeferrals: normalizeMailboxQueueDeferrals(next.mailboxQueueDeferrals),
  };
  localFallbackSnapshot = normalized;
  if (typeof window !== "undefined") {
    try {
      window.localStorage.setItem(LOCAL_THREAD_VIEWS_STORAGE_KEY, JSON.stringify(normalized));
    } catch {
      // Ignore quota / storage errors.
    }
  }
  emitFallbackChange();
}

export function readPersistedThreadViews(): ReadonlyArray<ThreadView> {
  const primaryEnvironmentId = appAtomRegistry.get(primaryEnvironmentIdAtom);
  if (primaryEnvironmentId !== null) {
    return appAtomRegistry.get(primaryServerSettingsAtom).threadViews;
  }
  return localFallbackSnapshot.threadViews;
}

export function readResolvedThreadViews(): ReadonlyArray<ThreadView> {
  return resolveThreadViews(readPersistedThreadViews());
}

export function readActiveThreadView(): ThreadView {
  return resolveActiveThreadView(
    readPersistedThreadViews(),
    getClientSettings().activeThreadViewId,
  );
}

export function isActiveThreadViewMailboxMode(): boolean {
  return readActiveThreadView().mode === "mailbox";
}

export function readMailboxQueueDeferrals(): ReadonlyArray<MailboxQueueDeferral> {
  const primaryEnvironmentId = appAtomRegistry.get(primaryEnvironmentIdAtom);
  if (primaryEnvironmentId !== null) {
    return appAtomRegistry.get(primaryServerSettingsAtom).mailboxQueueDeferrals;
  }
  return localFallbackSnapshot.mailboxQueueDeferrals;
}

const activeThreadViewIdAtom = Atom.make((get) => {
  get.addFinalizer(
    subscribeClientSettings(() => get.setSelf(getClientSettings().activeThreadViewId)),
  );
  return getClientSettings().activeThreadViewId;
}).pipe(Atom.withLabel("web-active-thread-view-id"));

const localThreadViewsFallbackAtom = Atom.make((get) => {
  get.addFinalizer(
    subscribeLocalThreadViewsFallback(() =>
      get.setSelf(getLocalThreadViewsFallbackSnapshot().threadViews),
    ),
  );
  return getLocalThreadViewsFallbackSnapshot().threadViews;
}).pipe(Atom.withLabel("web-local-thread-views-fallback"));

/** Reactive atom tracking whether the active view is currently in mailbox mode. */
export const activeThreadViewIsMailboxAtom = Atom.make((get) => {
  const primaryEnvironmentId = get(primaryEnvironmentIdAtom);
  const persistedViews =
    primaryEnvironmentId !== null
      ? get(primaryServerSettingsAtom).threadViews
      : get(localThreadViewsFallbackAtom);
  const activeView = resolveActiveThreadView(persistedViews, get(activeThreadViewIdAtom));
  return activeView.mode === "mailbox";
}).pipe(Atom.withLabel("web-active-thread-view-is-mailbox"));

export function selectActiveThreadView(viewId: string): Promise<void> {
  return updateClientSettings({ activeThreadViewId: viewId || DEFAULT_THREAD_VIEW_ID });
}

function persistMailboxDeferralsImperative(next: ReadonlyArray<MailboxQueueDeferral>): void {
  const normalized = normalizeMailboxQueueDeferrals(next);
  const primaryEnvironmentId = appAtomRegistry.get(primaryEnvironmentIdAtom);
  if (primaryEnvironmentId !== null) {
    void runAtomCommand(
      appAtomRegistry,
      serverEnvironment.updateSettings,
      {
        environmentId: primaryEnvironmentId,
        input: { patch: { mailboxQueueDeferrals: normalized } },
      },
      { reportFailure: false },
    );
    return;
  }
  writeLocalThreadViewsFallback({
    ...getLocalThreadViewsFallbackSnapshot(),
    mailboxQueueDeferrals: normalized,
  });
}

export function clearMailboxDeferralImperative(threadKey: string): void {
  const current = readMailboxQueueDeferrals();
  const next = clearMailboxDeferral(current, threadKey);
  if (next === current) return;
  persistMailboxDeferralsImperative(next);
}

export function deferMailboxThreadImperative(
  thread: Pick<MailQueueThread, "environmentId" | "id" | "latestRun">,
  deferredAt = new Date().toISOString(),
  options?: DeferMailboxThreadOptions,
): void {
  const next = deferMailboxThread(readMailboxQueueDeferrals(), thread, deferredAt, options);
  persistMailboxDeferralsImperative(next);
}

export function __resetLocalThreadViewsFallbackForTests(): void {
  localFallbackSnapshot = EMPTY_LOCAL_FALLBACK;
  fallbackListeners.clear();
  if (typeof window !== "undefined") {
    try {
      window.localStorage.removeItem(LOCAL_THREAD_VIEWS_STORAGE_KEY);
    } catch {
      // Ignore storage errors in tests.
    }
  }
}
