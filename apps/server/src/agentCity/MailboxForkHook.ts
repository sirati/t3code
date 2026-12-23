import type {
  AgentCityError,
  BusyForkPolicy,
  BusyForkStrategy,
  OrchestrationV2ThreadShell,
  ThreadId,
} from "@t3tools/contracts";
import * as Context from "effect/Context";
import type * as Effect from "effect/Effect";

export interface BusyThreadForkInput {
  readonly sourceThreadId: ThreadId;
  readonly targetThreadId: ThreadId;
  readonly title: string;
  readonly sideChat?: boolean;
  readonly purpose: "mailbox_escalation";
  readonly pinnedAccount?: string | undefined;
  readonly busyForkStrategy?: BusyForkStrategy | undefined;
  readonly busyForkPolicy?: Partial<BusyForkPolicy> | undefined;
}

export interface BusyThreadForkResult {
  readonly targetThreadId: ThreadId;
  readonly usedCachePreservingFork: boolean;
}

export type MailboxBusyThreadForkFn = (
  input: BusyThreadForkInput,
) => Effect.Effect<BusyThreadForkResult, AgentCityError>;

/**
 * Pluggable hook for cache-preserving busy-thread forking when the Postbox escalates to a
 * main thread that currently has an active run in progress.
 *
 * Wired cleanly by the server runtime layer (e.g. from `CachePreservingForkService`) via
 * `Layer.succeed(MailboxBusyThreadForkHook, fn)` without creating circular dependencies.
 */
export class MailboxBusyThreadForkHook extends Context.Reference<
  MailboxBusyThreadForkFn | undefined
>("t3/agentCity/MailboxBusyThreadForkHook", {
  defaultValue: () => undefined,
}) {}

/**
 * Returns true when a thread currently has an active or in-flight run that would block a
 * standard latest-stable fork or risk invalidating prompt cache without a busy-fork hook.
 */
export function isThreadBusy(
  shell: Pick<OrchestrationV2ThreadShell, "activeRunId" | "status" | "activityRunStatus">,
): boolean {
  if (shell.activeRunId !== null) return true;
  if (shell.status === "running") return true;
  return (
    shell.activityRunStatus === "preparing" ||
    shell.activityRunStatus === "starting" ||
    shell.activityRunStatus === "running" ||
    shell.activityRunStatus === "waiting"
  );
}
