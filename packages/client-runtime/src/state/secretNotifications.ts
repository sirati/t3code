import { isListedThreadLineage, type EnvironmentId, type ThreadId } from "@t3tools/contracts";

import { scopeThreadRef, scopedThreadKey } from "../environment/scoped.ts";
import type { EnvironmentThreadShell } from "./models.ts";
import { effectiveSnoozed } from "./threadSettled.ts";
import { hasOwnPendingSecret, resolveThreadListStatus } from "./threadStatus.ts";

export interface SecretNotificationCandidate {
  readonly environmentId: EnvironmentId;
  readonly threadId: ThreadId;
  readonly title: string;
  readonly requestKey: string;
  readonly deepLink: string;
}

export type SecretNotificationThread = Pick<
  EnvironmentThreadShell,
  | "archivedAt"
  | "environmentId"
  | "hasPendingApprovals"
  | "hasPendingSecret"
  | "hasPendingUserInput"
  | "id"
  | "latestRun"
  | "latestUserMessageAt"
  | "lineage"
  | "pendingGuestMessageCount"
  | "pendingSecretAt"
  | "pendingSubagentRequest"
  | "pendingUserInputAt"
  | "remoteWorking"
  | "runtime"
  | "snoozedAt"
  | "snoozedUntil"
  | "title"
> & {
  readonly blockedOnThreadWait?: EnvironmentThreadShell["blockedOnThreadWait"] | undefined;
  readonly connectionPhase?: EnvironmentThreadShell["connectionPhase"] | undefined;
  readonly pendingBackgroundTasks?: EnvironmentThreadShell["pendingBackgroundTasks"] | undefined;
  readonly source?: Pick<EnvironmentThreadShell["source"], "pendingRuntimeRequest"> | undefined;
};

function buildChildThreadsByParent(
  threads: ReadonlyArray<SecretNotificationThread>,
): ReadonlyMap<string, ReadonlyArray<SecretNotificationThread>> {
  const byParent = new Map<string, SecretNotificationThread[]>();
  for (const candidate of threads) {
    const parentId = candidate.lineage.parentThreadId;
    if (
      parentId === null ||
      (candidate.lineage.relationshipToParent !== "subagent" && candidate.lineage.sideChat !== true)
    ) {
      continue;
    }
    const key = scopedThreadKey(scopeThreadRef(candidate.environmentId, parentId));
    const list = byParent.get(key);
    if (list) list.push(candidate);
    else byParent.set(key, [candidate]);
  }
  return byParent;
}

function resolveLocalChildSecretKey(
  parent: SecretNotificationThread,
  childrenByParent: ReadonlyMap<string, ReadonlyArray<SecretNotificationThread>>,
): string | null {
  const seen = new Set<string>([scopedThreadKey(scopeThreadRef(parent.environmentId, parent.id))]);
  const queue: string[] = [...seen];
  let latest: { readonly key: string; readonly atMs: number } | null = null;
  for (const current of queue) {
    for (const child of childrenByParent.get(current) ?? []) {
      const childKey = scopedThreadKey(scopeThreadRef(child.environmentId, child.id));
      if (seen.has(childKey)) continue;
      seen.add(childKey);
      queue.push(childKey);
      if (!hasOwnPendingSecret(child)) continue;
      const request = child.source?.pendingRuntimeRequest;
      const key =
        request?.id !== undefined
          ? `secret:${request.id}`
          : child.pendingSecretAt
            ? `secret:at:${child.pendingSecretAt}`
            : null;
      if (key === null) continue;
      const parsedAt =
        request?.createdAt !== undefined
          ? request.createdAt.epochMilliseconds
          : Date.parse(child.pendingSecretAt ?? "");
      const atMs = Number.isFinite(parsedAt) ? parsedAt : 0;
      if (latest === null || atMs >= latest.atMs) {
        latest = { key, atMs };
      }
    }
  }
  return latest?.key ?? null;
}

function secretRequestKey(
  thread: SecretNotificationThread,
  childrenByParent: ReadonlyMap<string, ReadonlyArray<SecretNotificationThread>>,
): string | null {
  const status = resolveThreadListStatus({
    ...thread,
    blockedOnThreadWait: thread.blockedOnThreadWait ?? false,
    connectionPhase: thread.connectionPhase ?? "connected",
  });
  if (status !== "secret") return null;
  if (hasOwnPendingSecret(thread)) {
    const requestId = thread.source?.pendingRuntimeRequest?.id;
    if (requestId !== undefined) return `secret:${requestId}`;
    if (thread.pendingSecretAt) return `secret:at:${thread.pendingSecretAt}`;
  }
  const childKey = resolveLocalChildSecretKey(thread, childrenByParent);
  if (childKey !== null) return childKey;
  return `secret:run:${thread.latestRun?.runId ?? ""}`;
}

function encodeThreadDeepLink(environmentId: EnvironmentId, threadId: ThreadId): string {
  return `/threads/${encodeURIComponent(environmentId)}/${encodeURIComponent(threadId)}`;
}

/**
 * Tracks listed threads entering `"secret"` status across live environments, returning new secret
 * notifications deduplicated by request key. The first live observation for each environment
 * establishes a silent baseline so startup and reconnects never replay already-pending secrets,
 * and non-secret `"input"` requests never trigger notifications.
 */
export function createSecretNotificationTracker() {
  const baselinedEnvironments = new Set<EnvironmentId>();
  const seenKeysByThread = new Map<string, Set<string>>();

  return {
    observe(input: {
      readonly threads: ReadonlyArray<SecretNotificationThread>;
      readonly liveEnvironmentIds: ReadonlySet<EnvironmentId>;
      readonly now: string;
    }): ReadonlyArray<SecretNotificationCandidate> {
      const notifications: SecretNotificationCandidate[] = [];
      const liveThreadKeysByEnvironment = new Map<EnvironmentId, Set<string>>();
      const newlyLiveEnvironments = new Set<EnvironmentId>();
      const childrenByParent = buildChildThreadsByParent(input.threads);

      for (const environmentId of input.liveEnvironmentIds) {
        liveThreadKeysByEnvironment.set(environmentId, new Set());
      }

      for (const thread of input.threads) {
        const envLiveKeys = liveThreadKeysByEnvironment.get(thread.environmentId);
        if (envLiveKeys === undefined) continue;
        if (thread.archivedAt !== null || !isListedThreadLineage(thread.lineage)) continue;
        const threadKey = scopedThreadKey(scopeThreadRef(thread.environmentId, thread.id));
        envLiveKeys.add(threadKey);

        const isBaseline = !baselinedEnvironments.has(thread.environmentId);
        if (isBaseline) newlyLiveEnvironments.add(thread.environmentId);

        const key = secretRequestKey(thread, childrenByParent);
        if (key === null) {
          seenKeysByThread.delete(threadKey);
          continue;
        }

        const seen = seenKeysByThread.get(threadKey);
        if (seen?.has(key)) continue;
        if (seen) seen.add(key);
        else seenKeysByThread.set(threadKey, new Set([key]));

        if (isBaseline) continue;
        if (effectiveSnoozed(thread, { now: input.now })) continue;

        notifications.push({
          environmentId: thread.environmentId,
          threadId: thread.id,
          title: thread.title,
          requestKey: key,
          deepLink: encodeThreadDeepLink(thread.environmentId, thread.id),
        });
      }

      for (const environmentId of input.liveEnvironmentIds) {
        if (newlyLiveEnvironments.has(environmentId) || !baselinedEnvironments.has(environmentId)) {
          baselinedEnvironments.add(environmentId);
        }
      }

      // Prune only threads belonging to currently live environments so offline reconnects
      // remember already-seen secret requests and still alert on new ones.
      for (const threadKey of seenKeysByThread.keys()) {
        const separator = threadKey.indexOf(":");
        if (separator === -1) continue;
        const envId = threadKey.slice(0, separator) as EnvironmentId;
        const envLiveKeys = liveThreadKeysByEnvironment.get(envId);
        if (envLiveKeys !== undefined && !envLiveKeys.has(threadKey)) {
          seenKeysByThread.delete(threadKey);
        }
      }

      return notifications;
    },
    reset(): void {
      baselinedEnvironments.clear();
      seenKeysByThread.clear();
    },
  };
}
