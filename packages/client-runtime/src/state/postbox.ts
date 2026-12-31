import type {
  PostboxDeliveryMode,
  PostboxMailItem,
  PostboxMessageStatus,
  PostboxThreadState,
} from "@t3tools/contracts/agentCity";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type {
  PostboxMessageAttribution,
  PostboxMessageDeliveryMode,
} from "@t3tools/contracts/composerContext";
import type {
  OrchestrationV2Subagent,
  OrchestrationV2ThreadShell,
} from "@t3tools/contracts/orchestrationV2";
import { isPostboxEscalationThreadId } from "@t3tools/contracts/orchestratorMcp";
import { WS_METHODS } from "@t3tools/contracts/rpc";
import * as Cause from "effect/Cause";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as Atom from "effect/reactivity/Atom";
import { mSource, msg, type M } from "gt-i18n";

import type { EnvironmentRegistry } from "../connection/registry.ts";
import { subscribe } from "../rpc/client.ts";
import {
  createEnvironmentRpcQueryAtomFamily,
  createEnvironmentSubscriptionAtomFamily,
} from "./runtime.ts";

const POSTBOX_BASE_THREAD_ID_PREFIX = "postbox-base:";
const POSTBOX_TRIAGE_THREAD_ID_PREFIX = "postbox-triage:";
const POSTBOX_VANILLA_TITLE = "[postbox]";
export { isPostboxEscalationThreadId };

export function isPostboxBaseThreadId(threadId: ThreadId | string | null | undefined): boolean {
  return typeof threadId === "string" && threadId.startsWith(POSTBOX_BASE_THREAD_ID_PREFIX);
}

export function isPostboxTriageThreadId(threadId: ThreadId | string | null | undefined): boolean {
  return typeof threadId === "string" && threadId.startsWith(POSTBOX_TRIAGE_THREAD_ID_PREFIX);
}

/** Hides `[postbox]` base and triage forks from owner sub-agent lists (triage forks stay visible inside the base thread). */
export function isPostboxManagedThreadShell(
  shell: Pick<OrchestrationV2ThreadShell, "id"> & {
    readonly title?: string | undefined;
    readonly lineage?: OrchestrationV2ThreadShell["lineage"] | undefined;
  },
  currentThreadId?: ThreadId | null | undefined,
  postboxBaseThreadId?: ThreadId | null | undefined,
): boolean {
  const viewingPostboxBase =
    isPostboxBaseThreadId(currentThreadId) ||
    (postboxBaseThreadId != null && currentThreadId === postboxBaseThreadId);

  if (
    isPostboxBaseThreadId(shell.id) ||
    (postboxBaseThreadId != null && shell.id === postboxBaseThreadId) ||
    (shell.lineage?.relationshipToParent === "subagent" &&
      shell.title?.trim().toLowerCase() === POSTBOX_VANILLA_TITLE)
  ) {
    return shell.id !== currentThreadId;
  }

  if (viewingPostboxBase) {
    return false;
  }

  if (isPostboxTriageThreadId(shell.id) || isPostboxEscalationThreadId(shell.id)) {
    return true;
  }

  const parentId = shell.lineage?.parentThreadId ?? null;
  if (
    parentId !== null &&
    (isPostboxBaseThreadId(parentId) ||
      (postboxBaseThreadId != null && parentId === postboxBaseThreadId))
  ) {
    return true;
  }

  return false;
}

export function isPostboxManagedSubagent(
  subagent: Pick<OrchestrationV2Subagent, "childThreadId" | "title">,
  currentThreadId?: ThreadId | null | undefined,
  postboxBaseThreadId?: ThreadId | null | undefined,
): boolean {
  const childId = subagent.childThreadId;
  if (childId !== null) {
    if (isPostboxBaseThreadId(childId)) return childId !== currentThreadId;
    if (postboxBaseThreadId != null && childId === postboxBaseThreadId) {
      return childId !== currentThreadId;
    }
    if (isPostboxTriageThreadId(childId) || isPostboxEscalationThreadId(childId)) {
      return !isPostboxBaseThreadId(currentThreadId);
    }
  }
  const title = subagent.title?.trim().toLowerCase();
  if (title === POSTBOX_VANILLA_TITLE) return true;
  return false;
}

export function postboxDeliveryModeLabel(
  mode: PostboxDeliveryMode | PostboxMessageDeliveryMode,
  resolve: M = mSource,
): string {
  switch (mode) {
    case "summary":
      return resolve(msg({ context: "Postbox delivery mode: summarized message" })`Summary`);
    case "quoted":
      return resolve(msg({ context: "Postbox delivery mode: quoted excerpt" })`Quoted`);
    case "passthrough":
      return resolve(
        msg({ context: "Postbox delivery mode: full unmodified message" })`Full pass-through`,
      );
    case "escalated":
      return resolve(msg({ context: "Postbox delivery mode: escalated to owner" })`Escalated`);
    case "replied":
      return resolve(msg({ context: "Postbox delivery mode: replied to sender" })`Auto-replied`);
    case "held":
      return resolve(msg({ context: "Postbox delivery mode: held in mailbox" })`Held`);
    case "redirected":
      return resolve(
        msg({ context: "Postbox delivery mode: redirected to another agent" })`Redirected`,
      );
    case "dismissed":
      return resolve(msg({ context: "Postbox delivery mode: dismissed" })`Dismissed`);
  }
}

export function postboxStatusLabel(status: PostboxMessageStatus, resolve: M = mSource): string {
  switch (status) {
    case "processing":
      return resolve(msg({ context: "Postbox mail item status" })`Processing`);
    case "delivered":
      return resolve(msg({ context: "Postbox mail item status" })`Delivered`);
    case "escalated":
      return resolve(msg({ context: "Postbox mail item status" })`Escalated`);
    case "replied":
      return resolve(msg({ context: "Postbox mail item status" })`Replied`);
    case "held":
      return resolve(msg({ context: "Postbox mail item status" })`Held`);
    case "dismissed":
      return resolve(msg({ context: "Postbox mail item status" })`Dismissed`);
  }
}

export function resolvePostboxDisplayParts(input: {
  readonly senderShellTitle?: string | null | undefined;
  readonly fallbackSenderLabel: string;
  readonly postbox?: PostboxMessageAttribution | undefined;
  readonly fallbackText?: string | undefined;
  readonly item?: PostboxMailItem | undefined;
}) {
  const senderLabel = input.senderShellTitle?.trim() || input.fallbackSenderLabel;
  const quotedSpans = input.postbox?.quotedSpans ?? [];
  const rawDisplayBody = input.postbox?.displayBody ?? "";
  const displayBody =
    rawDisplayBody.trim().length > 0 ? rawDisplayBody : (input.fallbackText ?? "");
  const summaryText =
    input.postbox?.deliveryMode === "quoted" && quotedSpans.length > 0
      ? displayBody
          .split(/\r?\n/)
          .filter((line) => !line.trimStart().startsWith(">"))
          .join("\n")
          .trim()
      : displayBody;
  const escalationTargetThreadId =
    input.item === undefined
      ? null
      : (input.item.escalationThreadId ?? input.item.triageForkThreadId);
  const sentToAgentText =
    input.item === undefined
      ? null
      : (input.item.forwardedBody ?? input.item.compactSummary ?? null);
  return {
    senderLabel,
    displayBody,
    summaryText,
    quotedSpans,
    escalationTargetThreadId,
    sentToAgentText,
  };
}

export interface TimelinePostboxItems {
  readonly processingItems: ReadonlyArray<PostboxMailItem>;
  readonly escalatedItems: ReadonlyArray<PostboxMailItem>;
}

const EMPTY_TIMELINE_POSTBOX_ITEMS: TimelinePostboxItems = {
  processingItems: [],
  escalatedItems: [],
};

export function selectTimelinePostboxItems(
  state: PostboxThreadState | null | undefined,
): TimelinePostboxItems {
  if (!state || !state.hasPostbox || state.items.length === 0) {
    return EMPTY_TIMELINE_POSTBOX_ITEMS;
  }
  const processingItems: PostboxMailItem[] = [];
  const escalatedItems: PostboxMailItem[] = [];
  for (const item of state.items) {
    if (item.status === "processing") {
      processingItems.push(item);
    } else if (item.status === "escalated") {
      escalatedItems.push(item);
    }
  }
  // Present oldest-first in chat timelines so newer events sit closer to the composer.
  processingItems.sort((a, b) => a.createdAt.localeCompare(b.createdAt));
  escalatedItems.sort((a, b) =>
    (a.deliveredAt ?? a.createdAt).localeCompare(b.deliveredAt ?? b.createdAt),
  );
  return { processingItems, escalatedItems };
}

export function createPostboxEnvironmentAtoms<R, E>(
  runtime: Atom.AtomRuntime<EnvironmentRegistry | R, E>,
) {
  const getState = createEnvironmentRpcQueryAtomFamily(runtime, {
    label: "environment-data:postbox:state",
    tag: WS_METHODS.agentCityPostboxGetState,
    staleTimeMs: 3_000,
  });

  const subscribeState = createEnvironmentSubscriptionAtomFamily(runtime, {
    label: "environment-data:subscriptions:postbox:state",
    subscribe: (input: { readonly ownerThreadId: ThreadId; readonly limit?: number }) =>
      subscribe(WS_METHODS.agentCityPostboxSubscribe, input, {
        onDefect: (cause) =>
          Effect.logWarning("Postbox state subscription hit a defect; waiting for reconnect.", {
            cause: Cause.pretty(cause),
          }),
        onExpectedFailure: (cause) =>
          Effect.logWarning("Postbox state subscription failed; retrying.", {
            cause: Cause.pretty(cause),
          }),
        retryExpectedFailureAfter: Duration.seconds(3),
      }),
  });

  const threadStateAtom = Atom.family((key: string) => {
    const [environmentId, ownerThreadId] = JSON.parse(key) as [EnvironmentId, ThreadId];
    return Atom.make((get): PostboxThreadState | null =>
      AsyncResult.getOrElse(
        get(subscribeState({ environmentId, input: { ownerThreadId } })),
        () => null,
      ),
    ).pipe(Atom.withLabel(`postbox:thread-state:${key}`));
  });

  const stateAtom = (environmentId: EnvironmentId, ownerThreadId: ThreadId) =>
    threadStateAtom(JSON.stringify([environmentId, ownerThreadId]));

  return {
    getState,
    subscribeState,
    stateAtom,
  };
}
