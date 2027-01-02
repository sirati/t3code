import { EnvironmentId, type ThreadId } from "@t3tools/contracts/baseSchemas";
import {
  CLICKABLE_AGENT_SENDER_CAPABILITY,
  CLIENT_CAPABILITIES_HEADER,
  CLIENT_CAPABILITIES_QUERY_PARAM,
} from "@t3tools/contracts/environment";
import type {
  OrchestrationV2ProjectedTurnItem,
  OrchestrationV2ThreadProjection,
  OrchestrationV2ThreadStreamItem,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import { isThreadMoveMessage } from "@t3tools/contracts/orchestratorMcp";
import { isAttachmentOnlyBootstrapPrompt } from "@t3tools/shared/composerContextReferences";
import { formatThreadLink, hasThreadLinks, threadLinkRefs } from "@t3tools/shared/threadLinks";
import * as Effect from "effect/Effect";
import * as Stream from "effect/Stream";

const LEADING_COMMAND = /^\s*(?:\/|\p{Sc}[a-zA-Z0-9:_-]*[a-zA-Z])/u;
const FALLBACK_LINK_ENVIRONMENT_ID = EnvironmentId.make("environment:local");

function parseCapabilities(raw: string | undefined): ReadonlyArray<string> {
  if (!raw) return [];
  return raw.split(",").map((entry) => entry.trim());
}

export function requestDeclaresClickableAgentSender(input: {
  readonly url: string;
  readonly headers?: Readonly<Record<string, string | undefined>> | undefined;
}): boolean {
  const headerValues = parseCapabilities(input.headers?.[CLIENT_CAPABILITIES_HEADER]);
  if (headerValues.includes(CLICKABLE_AGENT_SENDER_CAPABILITY)) return true;
  const parsed = URL.parse(input.url, "http://localhost");
  const queryValues =
    parsed?.searchParams
      .getAll(CLIENT_CAPABILITIES_QUERY_PARAM)
      .flatMap((entry) => parseCapabilities(entry)) ?? [];
  return queryValues.includes(CLICKABLE_AGENT_SENDER_CAPABILITY);
}

/** Avoids appending markdown outside an unclosed fenced code block. */
function endsInsideCodeFence(markdown: string): boolean {
  let openChar: "`" | "~" | null = null;
  let openLength = 0;
  for (const rawLine of markdown.split(/\r?\n/)) {
    const line = rawLine.trimStart();
    if (openChar === null) {
      const open = /^(`{3,}|~{3,})/.exec(line);
      if (open === null) continue;
      const fence = open[1]!;
      const char = fence[0] as "`" | "~";
      const info = line.slice(fence.length);
      if (char === "`" && info.includes("`")) continue;
      openChar = char;
      openLength = fence.length;
    } else {
      const close = new RegExp(`^${openChar}{${openLength},}[ \\t]*$`);
      if (close.test(line)) {
        openChar = null;
        openLength = 0;
      }
    }
  }
  return openChar !== null;
}

type UserMessageTurnItem = Extract<OrchestrationV2TurnItem, { readonly type: "user_message" }>;

function isDecoratableAgentUserItem(item: OrchestrationV2TurnItem): item is UserMessageTurnItem {
  if (item.type !== "user_message") return false;
  if (item.createdBy !== "agent" || item.creationSource === "server") return false;
  if (item.scheduledTaskId !== undefined || item.context?.guest !== undefined) return false;
  if (item.linkedSender === undefined && item.senderThreadId === undefined) return false;
  if (isThreadMoveMessage({ id: item.messageId, linkedSender: item.linkedSender })) return false;
  if (item.text.trim().length === 0 || isAttachmentOnlyBootstrapPrompt(item.text)) return false;
  if (LEADING_COMMAND.test(item.text) || endsInsideCodeFence(item.text)) return false;
  return true;
}

export interface VanillaAgentSenderDecorationOptions {
  readonly hostEnvironmentId: EnvironmentId | null;
  readonly senderTitles?: ReadonlyMap<ThreadId, string> | undefined;
}

/**
 * Vanilla clients keep inter-agent headers non-clickable, so for clients without
 * `clickableAgentSender` append a `t3-thread://` footer on `user_message` turn items only
 * (preserving collapsed first-line previews and leaving `messages` untouched for edits).
 */
export function decorateTurnItemForVanillaAgentSender(
  item: OrchestrationV2TurnItem,
  options: VanillaAgentSenderDecorationOptions,
): OrchestrationV2TurnItem {
  if (!isDecoratableAgentUserItem(item)) return item;
  const ref =
    item.linkedSender !== undefined
      ? {
          environmentId: item.linkedSender.environmentId,
          threadId: item.linkedSender.threadId,
        }
      : {
          environmentId: options.hostEnvironmentId,
          threadId: item.senderThreadId!,
        };
  if (hasThreadLinks(item.text)) {
    const existing = threadLinkRefs(
      item.text,
      options.hostEnvironmentId ?? FALLBACK_LINK_ENVIRONMENT_ID,
    );
    const alreadyLinked = existing.some((candidate) =>
      ref.environmentId !== null
        ? candidate.environmentId === ref.environmentId && candidate.threadId === ref.threadId
        : candidate.threadId === ref.threadId,
    );
    if (alreadyLinked) return item;
  }
  const label =
    item.linkedSender !== undefined
      ? item.linkedSender.title.trim() || undefined
      : options.senderTitles?.get(item.senderThreadId!)?.trim() || undefined;
  const senderLink = formatThreadLink(ref, label);
  return {
    ...item,
    text: `${item.text.trimEnd()}\n\nSent by ${senderLink}`,
  };
}

export function collectSameEnvSenderThreadIdsFromTurnItems(
  items: ReadonlyArray<OrchestrationV2TurnItem>,
): ReadonlyArray<ThreadId> {
  const ids = new Set<ThreadId>();
  for (const item of items) {
    if (
      isDecoratableAgentUserItem(item) &&
      item.linkedSender === undefined &&
      item.senderThreadId !== undefined
    ) {
      ids.add(item.senderThreadId);
    }
  }
  return [...ids];
}

export function resolveSenderTitlesForVanilla<E>(
  threadIds: ReadonlyArray<ThreadId>,
  getThreadShell: (threadId: ThreadId) => Effect.Effect<{ readonly title: string } | null, E>,
): Effect.Effect<ReadonlyMap<ThreadId, string>> {
  if (threadIds.length === 0) return Effect.succeed(new Map());
  return Effect.forEach(
    threadIds,
    (threadId) =>
      getThreadShell(threadId).pipe(
        Effect.map((shell) => [threadId, shell?.title.trim() ?? ""] as const),
        Effect.orElseSucceed(() => [threadId, ""] as const),
      ),
    { concurrency: 8 },
  ).pipe(
    Effect.map((entries) => {
      const titles = new Map<ThreadId, string>();
      for (const [threadId, title] of entries) {
        if (title.length > 0) titles.set(threadId, title);
      }
      return titles;
    }),
  );
}

/** Keeps shared `turnItems`/`visibleTurnItems` identity so bounded snapshot compaction stays intact. */
export function decorateProjectionForVanillaAgentSenders(
  projection: OrchestrationV2ThreadProjection,
  options: VanillaAgentSenderDecorationOptions,
): OrchestrationV2ThreadProjection {
  const mapped = new Map<OrchestrationV2TurnItem, OrchestrationV2TurnItem>();
  let changed = false;
  const once = (item: OrchestrationV2TurnItem) => {
    let next = mapped.get(item);
    if (next === undefined) {
      next = decorateTurnItemForVanillaAgentSender(item, options);
      mapped.set(item, next);
      if (next !== item) changed = true;
    }
    return next;
  };
  const visibleTurnItems = projection.visibleTurnItems.map((row) => {
    const item = once(row.item);
    return item === row.item ? row : { ...row, item };
  });
  const turnItems = projection.turnItems.map(once);
  if (!changed) return projection;
  return {
    ...projection,
    turnItems,
    visibleTurnItems,
  };
}

export function decorateHistoryPageForVanillaAgentSenders<
  T extends { readonly items: ReadonlyArray<OrchestrationV2ProjectedTurnItem> },
>(page: T, options: VanillaAgentSenderDecorationOptions): T {
  let changed = false;
  const items = page.items.map((row) => {
    const item = decorateTurnItemForVanillaAgentSender(row.item, options);
    if (item === row.item) return row;
    changed = true;
    return { ...row, item };
  });
  return changed ? { ...page, items } : page;
}

export function decorateThreadStreamItemForVanillaAgentSenders(
  streamItem: OrchestrationV2ThreadStreamItem,
  options: VanillaAgentSenderDecorationOptions,
): OrchestrationV2ThreadStreamItem {
  if (streamItem.kind !== "event" || streamItem.event.type !== "turn-item.updated") {
    return streamItem;
  }
  const nextPayload = decorateTurnItemForVanillaAgentSender(streamItem.event.payload, options);
  if (nextPayload === streamItem.event.payload) return streamItem;
  return {
    ...streamItem,
    event: {
      ...streamItem.event,
      payload: nextPayload,
    },
  };
}

export const decorateProjectionForVanillaAgentSenderIfNeeded = Effect.fn(
  "VanillaAgentSenderWire.decorateProjectionIfNeeded",
)(function* <E>(
  projection: OrchestrationV2ThreadProjection,
  input: {
    readonly enabled: boolean;
    readonly hostEnvironmentId: EnvironmentId | null;
    readonly getThreadShell: (
      threadId: ThreadId,
    ) => Effect.Effect<{ readonly title: string } | null, E>;
  },
) {
  if (!input.enabled) return projection;
  const senderTitles = yield* resolveSenderTitlesForVanilla(
    collectSameEnvSenderThreadIdsFromTurnItems([
      ...projection.turnItems,
      ...projection.visibleTurnItems.map((row) => row.item),
    ]),
    input.getThreadShell,
  );
  return decorateProjectionForVanillaAgentSenders(projection, {
    hostEnvironmentId: input.hostEnvironmentId,
    senderTitles,
  });
});

export const decorateHistoryPageForVanillaAgentSenderIfNeeded = Effect.fn(
  "VanillaAgentSenderWire.decorateHistoryPageIfNeeded",
)(function* <T extends { readonly items: ReadonlyArray<OrchestrationV2ProjectedTurnItem> }, E>(
  page: T,
  input: {
    readonly enabled: boolean;
    readonly hostEnvironmentId: EnvironmentId | null;
    readonly getThreadShell: (
      threadId: ThreadId,
    ) => Effect.Effect<{ readonly title: string } | null, E>;
  },
) {
  if (!input.enabled) return page;
  const senderTitles = yield* resolveSenderTitlesForVanilla(
    collectSameEnvSenderThreadIdsFromTurnItems(page.items.map((row) => row.item)),
    input.getThreadShell,
  );
  return decorateHistoryPageForVanillaAgentSenders(page, {
    hostEnvironmentId: input.hostEnvironmentId,
    senderTitles,
  });
});

export const withVanillaAgentSenderStream = <E, R, ShellError>(
  stream: Stream.Stream<OrchestrationV2ThreadStreamItem, E, R>,
  input: {
    readonly enabled: boolean;
    readonly hostEnvironmentId: EnvironmentId | null;
    readonly getThreadShell: (
      threadId: ThreadId,
    ) => Effect.Effect<{ readonly title: string } | null, ShellError>;
  },
): Stream.Stream<OrchestrationV2ThreadStreamItem, E, R> =>
  input.enabled
    ? stream.pipe(
        Stream.mapEffect((streamItem) => {
          if (
            streamItem.kind !== "event" ||
            streamItem.event.type !== "turn-item.updated" ||
            streamItem.event.payload.type !== "user_message"
          ) {
            return Effect.succeed(streamItem);
          }
          const senderIds = collectSameEnvSenderThreadIdsFromTurnItems([streamItem.event.payload]);
          return resolveSenderTitlesForVanilla(senderIds, input.getThreadShell).pipe(
            Effect.map((senderTitles) =>
              decorateThreadStreamItemForVanillaAgentSenders(streamItem, {
                hostEnvironmentId: input.hostEnvironmentId,
                senderTitles,
              }),
            ),
          );
        }),
      )
    : stream;
