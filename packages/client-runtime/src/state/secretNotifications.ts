import type { EnvironmentId, RuntimeRequestId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { isListedThreadLineage } from "@t3tools/contracts/orchestrationV2";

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

interface LocalChildLineageLike {
  readonly lineage: {
    readonly parentThreadId: ThreadId | null;
    readonly relationshipToParent?: string | null | undefined;
    readonly sideChat?: boolean | undefined;
  };
}

function isLocalSubagentOrSideChat(thread: LocalChildLineageLike): boolean {
  return (
    thread.lineage.parentThreadId !== null &&
    (thread.lineage.relationshipToParent === "subagent" || thread.lineage.sideChat === true)
  );
}

function collectLocalChildThreads<T>(
  startKey: string,
  childrenByParent: ReadonlyMap<string, ReadonlyArray<T>>,
  keyOf: (thread: T) => string,
): ReadonlyArray<T> {
  const seen = new Set<string>([startKey]);
  const queue: string[] = [startKey];
  const visited: T[] = [];
  for (const current of queue) {
    for (const child of childrenByParent.get(current) ?? []) {
      const childKey = keyOf(child);
      if (seen.has(childKey)) continue;
      seen.add(childKey);
      queue.push(childKey);
      visited.push(child);
    }
  }
  return visited;
}

export function resolveLatestLocalChildSecretRequestId(
  parentThreadId: ThreadId,
  threads: ReadonlyArray<
    LocalChildLineageLike & {
      readonly id: ThreadId;
      readonly pendingRuntimeRequest?:
        | {
            readonly id: RuntimeRequestId;
            readonly kind: string;
            readonly secret?: boolean | undefined;
            readonly createdAt: { readonly epochMilliseconds: number };
          }
        | null
        | undefined;
    }
  >,
): RuntimeRequestId | null {
  const childrenByParent = new Map<string, Array<(typeof threads)[number]>>();
  for (const candidate of threads) {
    if (!isLocalSubagentOrSideChat(candidate)) continue;
    const parentId = candidate.lineage.parentThreadId!;
    const list = childrenByParent.get(parentId);
    if (list) list.push(candidate);
    else childrenByParent.set(parentId, [candidate]);
  }
  let latest: { readonly id: RuntimeRequestId; readonly createdAtMs: number } | null = null;
  for (const child of collectLocalChildThreads(
    parentThreadId,
    childrenByParent,
    (node) => node.id,
  )) {
    const pending = child.pendingRuntimeRequest;
    if (pending?.kind === "user_input" && pending.secret === true) {
      const createdAtMs = pending.createdAt.epochMilliseconds;
      if (latest === null || createdAtMs >= latest.createdAtMs) {
        latest = { id: pending.id, createdAtMs };
      }
    }
  }
  return latest?.id ?? null;
}

function buildChildThreadsByParent(
  threads: ReadonlyArray<SecretNotificationThread>,
): ReadonlyMap<string, ReadonlyArray<SecretNotificationThread>> {
  const byParent = new Map<string, SecretNotificationThread[]>();
  for (const candidate of threads) {
    if (!isLocalSubagentOrSideChat(candidate)) continue;
    const key = scopedThreadKey(
      scopeThreadRef(candidate.environmentId, candidate.lineage.parentThreadId!),
    );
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
  let latest: { readonly key: string; readonly atMs: number } | null = null;
  for (const child of collectLocalChildThreads(
    scopedThreadKey(scopeThreadRef(parent.environmentId, parent.id)),
    childrenByParent,
    (node) => scopedThreadKey(scopeThreadRef(node.environmentId, node.id)),
  )) {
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
 * Tracks listed threads entering `"secret"` status, deduplicated by request key.
 * The first live observation per environment baselines silently so startup/reconnects never replay.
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
