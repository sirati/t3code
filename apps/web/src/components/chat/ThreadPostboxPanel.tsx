import { useAtomValue } from "@effect/atom-react";
import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import {
  postboxDeliveryModeLabel,
  postboxStatusLabel,
} from "@t3tools/client-runtime/state/postbox";
import {
  type EnvironmentId,
  type PostboxMailItem,
  type PostboxMessageStatus,
  type PostboxTriageActionSummary,
  type ScopedThreadRef,
  type ThreadId,
} from "@t3tools/contracts";
import { useNavigate } from "@tanstack/react-router";
import { T, useGT, useMessages, Var } from "gt-react";
import {
  ArrowUpRightIcon,
  ChevronDownIcon,
  FileSearchIcon,
  GitForkIcon,
  GlobeIcon,
  InboxIcon,
  MailIcon,
  ReplyIcon,
  TerminalIcon,
  WrenchIcon,
} from "lucide-react";
import { useState } from "react";

import { RelativeTime } from "~/components/RelativeTime";
import { openSideThread } from "~/lib/sideChatPane";
import { cn } from "~/lib/utils";
import { postboxEnvironment } from "~/state/agentCity";
import { useQuietThreadShellSelector } from "~/state/entities";
import { markdownProseDirection, textDirection } from "~/textDirection";
import { buildThreadRouteParams } from "~/threadRoutes";
import { Button } from "../ui/button";
import { Empty, EmptyDescription, EmptyHeader, EmptyMedia, EmptyTitle } from "../ui/empty";
import { ScrollArea } from "../ui/scroll-area";
import { SharedTooltipTrigger } from "../ui/shared-tooltip";

const selectShellTitle = (shell: { readonly title: string } | null) =>
  shell === null ? null : shell.title.trim();

function statusBadgeClassName(status: PostboxMessageStatus): string {
  switch (status) {
    case "processing":
      return "border-info/40 bg-info/12 text-info-foreground";
    case "delivered":
      return "border-success/40 bg-success/12 text-success-foreground";
    case "escalated":
      return "border-warning/40 bg-warning/15 text-warning-foreground";
    case "replied":
      return "border-guest/40 bg-guest/12 text-guest-foreground";
    case "held":
      return "border-border bg-muted text-muted-foreground";
    case "dismissed":
      return "border-border/70 bg-muted/60 text-muted-foreground";
  }
}

function ActionIcon({ kind }: { readonly kind: PostboxTriageActionSummary["kind"] }) {
  switch (kind) {
    case "command":
      return <TerminalIcon aria-hidden="true" className="size-3 shrink-0 text-muted-foreground" />;
    case "file_read":
      return (
        <FileSearchIcon aria-hidden="true" className="size-3 shrink-0 text-muted-foreground" />
      );
    case "web_search":
      return <GlobeIcon aria-hidden="true" className="size-3 shrink-0 text-muted-foreground" />;
    case "reply":
      return <ReplyIcon aria-hidden="true" className="size-3 shrink-0 text-muted-foreground" />;
    default:
      return <WrenchIcon aria-hidden="true" className="size-3 shrink-0 text-muted-foreground" />;
  }
}

function PostboxFeedItemCard({
  environmentId,
  item,
  onOpenThread,
}: {
  readonly environmentId: EnvironmentId;
  readonly item: PostboxMailItem;
  readonly onOpenThread: (threadId: ThreadId) => void;
}) {
  const gt = useGT();
  const m = useMessages();
  const [detailsExpanded, setDetailsExpanded] = useState(false);
  const senderRef =
    item.fromThreadId === null ? null : scopeThreadRef(environmentId, item.fromThreadId);
  const senderShellTitle = useQuietThreadShellSelector(senderRef, selectShellTitle);
  const senderLabel = senderShellTitle || item.senderTitle;

  return (
    <article
      data-postbox-feed-item={item.id}
      data-postbox-item-status={item.status}
      className="rounded-xl border border-border/80 bg-card/70 p-3 shadow-2xs"
    >
      <div className="flex flex-wrap items-center gap-1.5 text-xs">
        {item.fromThreadId !== null ? (
          <SharedTooltipTrigger
            render={
              <button
                type="button"
                data-postbox-feed-sender=""
                onClick={() => onOpenThread(item.fromThreadId!)}
                className="inline-flex max-w-48 cursor-pointer items-center gap-0.5 truncate rounded-sm font-semibold text-foreground underline-offset-2 hover:underline focus-visible:outline-2 focus-visible:outline-ring"
                dir={textDirection(senderLabel)}
              />
            }
            label={gt`Open sender thread`}
          >
            <span className="truncate">{senderLabel}</span>
            <ArrowUpRightIcon aria-hidden="true" className="size-3 shrink-0 opacity-70" />
          </SharedTooltipTrigger>
        ) : (
          <span
            className="max-w-48 truncate font-semibold text-foreground"
            dir={textDirection(senderLabel)}
          >
            {senderLabel}
          </span>
        )}
        <span aria-hidden="true" className="text-muted-foreground/50">
          ·
        </span>
        <span className="text-2xs text-muted-foreground tabular-nums">
          <RelativeTime timestamp={item.createdAt} />
        </span>
        <span
          className={cn(
            "ml-auto inline-flex shrink-0 items-center rounded-full border px-2 py-0.5 text-2xs font-medium",
            statusBadgeClassName(item.status),
          )}
        >
          {postboxStatusLabel(item.status, m)}
        </span>
      </div>

      {item.subject ? (
        <p
          className="mt-1.5 text-xs font-semibold text-foreground/90"
          dir={textDirection(item.subject)}
        >
          {item.subject}
        </p>
      ) : null}

      <p
        className="mt-1.5 whitespace-pre-wrap break-words text-sm text-foreground/95"
        dir={markdownProseDirection(item.rawBody)}
      >
        {item.rawBody}
      </p>

      {item.status === "processing" && item.livePreview ? (
        <div className="mt-2 rounded-lg border border-dashed border-info/35 bg-info/6 px-2.5 py-1.5 text-xs text-muted-foreground">
          {item.livePreview.activeToolLabel ? (
            <span className="mr-1.5 font-mono text-2xs text-info-foreground">
              {item.livePreview.activeToolLabel}
            </span>
          ) : null}
          <span dir={textDirection(item.livePreview.summary)}>{item.livePreview.summary}</span>
        </div>
      ) : null}

      <div className="mt-2.5 border-t border-border/60 pt-2">
        <div className="flex items-center gap-1.5">
          <button
            type="button"
            aria-expanded={detailsExpanded}
            data-postbox-handling-toggle=""
            onClick={() => setDetailsExpanded((value) => !value)}
            className="inline-flex min-w-0 flex-1 cursor-pointer items-center gap-1.5 rounded-md py-0.5 text-left text-xs font-medium text-muted-foreground transition-colors hover:text-foreground focus-visible:outline-2 focus-visible:outline-ring"
          >
            <ChevronDownIcon
              aria-hidden="true"
              className={cn(
                "size-3.5 shrink-0 transition-transform",
                detailsExpanded && "rotate-180",
              )}
            />
            <span>{gt`Handling details`}</span>
            {item.deliveryMode !== null ? (
              <span className="rounded-full border border-border/80 bg-muted/60 px-1.5 py-0.5 text-2xs font-normal text-foreground/80">
                {postboxDeliveryModeLabel(item.deliveryMode, m)}
              </span>
            ) : null}
          </button>
          {item.triageForkThreadId !== null ? (
            <SharedTooltipTrigger
              render={
                <Button
                  type="button"
                  size="icon-micro"
                  variant="ghost-muted"
                  data-postbox-feed-fork-icon=""
                  aria-label={gt`Open triage fork thread`}
                  onClick={() => onOpenThread(item.triageForkThreadId!)}
                />
              }
              label={gt`Open triage fork thread`}
            >
              <GitForkIcon className="size-3.5" />
            </SharedTooltipTrigger>
          ) : null}
        </div>

        {detailsExpanded ? (
          <div
            data-postbox-handling-details=""
            className="mt-2 flex flex-col gap-2.5 rounded-lg bg-muted/40 p-2.5 text-xs"
          >
            <div className="flex flex-col gap-1">
              <span className="text-2xs font-semibold uppercase tracking-wide text-muted-foreground">
                <T>Decision</T>
              </span>
              <div className="flex flex-wrap items-center gap-1.5">
                {item.deliveryMode !== null ? (
                  <span className="rounded-full border border-border bg-background px-2 py-0.5 text-2xs font-medium text-foreground">
                    {postboxDeliveryModeLabel(item.deliveryMode, m)}
                  </span>
                ) : null}
                {item.steered === true ? (
                  <span className="rounded-full border border-warning/40 bg-warning/12 px-2 py-0.5 text-2xs font-medium text-warning-foreground">
                    <T>Steered</T>
                  </span>
                ) : null}
              </div>
              {item.triageReason ? (
                <p className="text-muted-foreground" dir={textDirection(item.triageReason)}>
                  {item.triageReason}
                </p>
              ) : null}
            </div>

            {item.forwardedBody || item.compactSummary || item.replyToSenderText ? (
              <div className="flex flex-col gap-1.5">
                {item.forwardedBody || item.compactSummary ? (
                  <div>
                    <span className="text-2xs font-semibold uppercase tracking-wide text-muted-foreground">
                      <T>Sent to agent</T>
                    </span>
                    <p
                      className="mt-0.5 whitespace-pre-wrap break-words rounded-md border border-border/60 bg-background/80 p-2 text-xs text-foreground/90"
                      dir={markdownProseDirection(item.forwardedBody ?? item.compactSummary ?? "")}
                    >
                      {item.forwardedBody ?? item.compactSummary}
                    </p>
                  </div>
                ) : null}
                {item.replyToSenderText ? (
                  <div>
                    <span className="text-2xs font-semibold uppercase tracking-wide text-muted-foreground">
                      <T>Reply sent to sender</T>
                    </span>
                    <p
                      className="mt-0.5 whitespace-pre-wrap break-words rounded-md border border-border/60 bg-background/80 p-2 text-xs text-foreground/90"
                      dir={markdownProseDirection(item.replyToSenderText)}
                    >
                      {item.replyToSenderText}
                    </p>
                  </div>
                ) : null}
              </div>
            ) : null}

            {item.actions.length > 0 ? (
              <div className="flex flex-col gap-1">
                <span className="text-2xs font-semibold uppercase tracking-wide text-muted-foreground">
                  <T>Actions &amp; tools</T>
                </span>
                <ul className="flex flex-col gap-1">
                  {item.actions.map((action) => (
                    <li
                      key={`${action.kind}:${action.label}:${action.detail ?? ""}`}
                      className="flex items-start gap-1.5 text-xs text-foreground/90"
                    >
                      <span className="mt-0.5">
                        <ActionIcon kind={action.kind} />
                      </span>
                      <span className="min-w-0 flex-1 break-words">
                        <span className="font-medium">{action.label}</span>
                        {action.detail ? (
                          <span className="block text-2xs text-muted-foreground">
                            {action.detail}
                          </span>
                        ) : null}
                      </span>
                    </li>
                  ))}
                </ul>
              </div>
            ) : null}

            <div className="flex flex-wrap items-center gap-2 pt-0.5">
              {item.triageForkThreadId !== null ? (
                <Button
                  type="button"
                  size="xs"
                  variant="outline"
                  data-postbox-open-triage-fork=""
                  onClick={() => onOpenThread(item.triageForkThreadId!)}
                >
                  <GitForkIcon className="size-3.5" />
                  <span>{gt`Open triage fork`}</span>
                </Button>
              ) : null}
              {item.escalationThreadId !== null ? (
                <Button
                  type="button"
                  size="xs"
                  variant="outline"
                  data-postbox-open-escalation-thread=""
                  onClick={() => onOpenThread(item.escalationThreadId!)}
                >
                  <ArrowUpRightIcon className="size-3.5" />
                  <span>{gt`Open escalation thread`}</span>
                </Button>
              ) : null}
              {item.redirectedToThreadId !== null ? (
                <Button
                  type="button"
                  size="xs"
                  variant="outline"
                  onClick={() => onOpenThread(item.redirectedToThreadId!)}
                >
                  <ArrowUpRightIcon className="size-3.5" />
                  <span>{gt`Open redirected thread`}</span>
                </Button>
              ) : null}
            </div>
          </div>
        ) : null}
      </div>
    </article>
  );
}

export function ThreadPostboxPanel({ threadRef }: { readonly threadRef: ScopedThreadRef }) {
  const gt = useGT();
  const navigate = useNavigate();
  const state = useAtomValue(
    postboxEnvironment.stateAtom(threadRef.environmentId, threadRef.threadId),
  );

  const openThread = (targetThreadId: ThreadId) => {
    openSideThread({
      threadRef: scopeThreadRef(threadRef.environmentId, targetThreadId),
      panelRef: threadRef,
      intent: "panel",
      navigate: (ref) =>
        void navigate({
          to: "/$environmentId/$threadId",
          params: buildThreadRouteParams(ref),
        }),
    });
  };

  const items = state?.items ?? [];

  return (
    <div data-slot="thread-postbox-panel" className="flex h-full min-h-0 flex-col bg-background">
      <div className="flex items-center justify-between gap-2 border-b border-border/70 px-3 py-2">
        <div className="flex min-w-0 items-center gap-2">
          <MailIcon aria-hidden="true" className="size-4 shrink-0 text-primary" />
          <h3 className="truncate text-sm font-semibold text-foreground">
            <T>Mailbox agent</T>
          </h3>
          {state && state.processingCount > 0 ? (
            <span className="rounded-full border border-info/40 bg-info/12 px-1.5 py-0.5 text-2xs font-medium text-info-foreground tabular-nums">
              <T>
                <Var>{state.processingCount}</Var> processing
              </T>
            </span>
          ) : state && state.totalCount > 0 ? (
            <span className="text-xs text-muted-foreground tabular-nums">{state.totalCount}</span>
          ) : null}
        </div>
        {state?.baseThreadId ? (
          <SharedTooltipTrigger
            render={
              <Button
                type="button"
                size="icon-xs"
                variant="ghost-muted"
                aria-label={gt`Inspect mailbox base thread`}
                onClick={() => openThread(state.baseThreadId!)}
              />
            }
            label={gt`Inspect mailbox base thread`}
          >
            <ArrowUpRightIcon className="size-3.5" />
          </SharedTooltipTrigger>
        ) : null}
      </div>

      {items.length === 0 ? (
        <div className="flex flex-1 items-center justify-center p-4">
          <Empty size="compact">
            <EmptyMedia variant="icon">
              <InboxIcon />
            </EmptyMedia>
            <EmptyHeader>
              <EmptyTitle>
                <T>No mailbox messages yet</T>
              </EmptyTitle>
              <EmptyDescription>
                <T>Messages triaged by this thread&apos;s Mailbox agent appear here one by one.</T>
              </EmptyDescription>
            </EmptyHeader>
          </Empty>
        </div>
      ) : (
        <ScrollArea className="min-h-0 flex-1">
          <div role="list" className="flex flex-col gap-3 p-3">
            {items.map((item) => (
              <div key={item.id} role="listitem">
                <PostboxFeedItemCard
                  environmentId={threadRef.environmentId}
                  item={item}
                  onOpenThread={openThread}
                />
              </div>
            ))}
          </div>
        </ScrollArea>
      )}
    </div>
  );
}
