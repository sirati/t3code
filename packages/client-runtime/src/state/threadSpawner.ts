import type {
  EnvironmentId,
  OrchestrationV2Actor,
  OrchestrationV2AppThreadLineage,
  OrchestrationV2DelegatedFrom,
  OrchestrationV2LinkedSender,
  OrchestrationV2ThreadSpawner,
  OrchestrationV2WorkflowOrigin,
  ThreadId,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";

export interface ResolvedThreadSpawner {
  readonly threadId: ThreadId;
  readonly environmentId: EnvironmentId | null;
  readonly fallbackTitle: string | null;
}

export interface ThreadSpawnerThread {
  readonly id?: ThreadId | undefined;
  readonly createdBy?: OrchestrationV2Actor | undefined;
  readonly lineage: Pick<
    OrchestrationV2AppThreadLineage,
    "parentThreadId" | "sideChat" | "workflowStep"
  >;
  readonly delegatedFrom?: OrchestrationV2DelegatedFrom | null | undefined;
  readonly workflowRun?: OrchestrationV2WorkflowOrigin | null | undefined;
  readonly spawnedBy?: OrchestrationV2ThreadSpawner | null | undefined;
}

export interface ThreadSpawnerMessage {
  readonly role: string;
  readonly createdAt?: DateTime.Utc | string | undefined;
  readonly senderThreadId?: ThreadId | undefined;
  readonly linkedSender?: OrchestrationV2LinkedSender | undefined;
}

function createdAtEpochMs(value: DateTime.Utc | string | undefined): number | null {
  if (value === undefined) return null;
  if (DateTime.isDateTime(value)) {
    const ms = DateTime.toEpochMillis(value);
    return Number.isFinite(ms) ? ms : null;
  }
  const ms = Date.parse(value);
  return Number.isFinite(ms) ? ms : null;
}

function earliestUserMessage(
  messages: ReadonlyArray<ThreadSpawnerMessage>,
): ThreadSpawnerMessage | null {
  let earliest: ThreadSpawnerMessage | null = null;
  let earliestMs: number | null = null;
  for (const message of messages) {
    if (message.role !== "user") continue;
    const ms = createdAtEpochMs(message.createdAt);
    if (earliest === null) {
      earliest = message;
      earliestMs = ms;
      continue;
    }
    if (ms !== null && (earliestMs === null || ms < earliestMs)) {
      earliest = message;
      earliestMs = ms;
    }
  }
  return earliest;
}

export function resolveThreadSpawner(
  thread: ThreadSpawnerThread | null | undefined,
  messages?: ReadonlyArray<ThreadSpawnerMessage> | null,
): ResolvedThreadSpawner | null {
  if (thread == null) return null;
  if (
    thread.lineage.parentThreadId !== null ||
    thread.lineage.sideChat === true ||
    thread.lineage.workflowStep === true ||
    thread.delegatedFrom != null ||
    thread.workflowRun != null
  ) {
    return null;
  }
  if (thread.spawnedBy != null) {
    const environmentId = thread.spawnedBy.environmentId ?? null;
    if (
      thread.id !== undefined &&
      environmentId === null &&
      thread.spawnedBy.threadId === thread.id
    ) {
      return null;
    }
    return {
      threadId: thread.spawnedBy.threadId,
      environmentId,
      fallbackTitle: thread.spawnedBy.title ?? null,
    };
  }
  if (thread.createdBy !== "agent" || messages == null || messages.length === 0) {
    return null;
  }
  const firstUser = earliestUserMessage(messages);
  if (firstUser === null) return null;
  if (firstUser.linkedSender != null) {
    return {
      threadId: firstUser.linkedSender.threadId,
      environmentId: firstUser.linkedSender.environmentId,
      fallbackTitle: firstUser.linkedSender.title,
    };
  }
  if (firstUser.senderThreadId != null) {
    if (thread.id !== undefined && firstUser.senderThreadId === thread.id) {
      return null;
    }
    return {
      threadId: firstUser.senderThreadId,
      environmentId: null,
      fallbackTitle: null,
    };
  }
  return null;
}
