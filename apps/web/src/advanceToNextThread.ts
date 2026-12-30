import type { ScopedThreadRef } from "@t3tools/contracts/environment";

/** Snapshots the thread after `threadRef` in the list; the returned function navigates there. */
type PlanAdvanceToNextThread = (threadRef: ScopedThreadRef) => () => void;

let registeredPlanner: PlanAdvanceToNextThread | null = null;
let registeredMailboxPlanner: PlanAdvanceToNextThread | null = null;

export function registerAdvanceToNextThread(planner: PlanAdvanceToNextThread): () => void {
  registeredPlanner = planner;
  return () => {
    if (registeredPlanner === planner) registeredPlanner = null;
  };
}

/** Null means no sidebar is mounted to supply the list order. */
export function planAdvanceToNextThread(threadRef: ScopedThreadRef): (() => void) | null {
  return registeredPlanner?.(threadRef) ?? null;
}

export function registerAdvanceToNextMailboxThread(planner: PlanAdvanceToNextThread): () => void {
  registeredMailboxPlanner = planner;
  return () => {
    if (registeredMailboxPlanner === planner) registeredMailboxPlanner = null;
  };
}

/** Snapshots the next unread thread in the active mailbox queue; navigates to `/` at inbox zero. */
export function planAdvanceToNextMailboxThread(threadRef: ScopedThreadRef): (() => void) | null {
  return registeredMailboxPlanner?.(threadRef) ?? null;
}
