import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import {
  postboxDeliveryModeLabel,
  postboxStatusLabel,
} from "@t3tools/client-runtime/state/postbox";
import { resolveUserMessagePresentation } from "@t3tools/client-runtime/user-message";
import {
  type EnvironmentId,
  type PostboxMailItem,
  type PostboxMessageAttribution,
  type PostboxMessageDeliveryMode,
  type ThreadId,
} from "@t3tools/contracts";
import { T, useGT, useMessages, Var } from "gt-react";
import {
  ArrowUpRightIcon,
  ChevronDownIcon,
  CornerUpRightIcon,
  FileTextIcon,
  ForwardIcon,
  GitForkIcon,
  MailIcon,
  MailWarningIcon,
  QuoteIcon,
} from "lucide-react";
import { use, useState, type ReactNode } from "react";

import { cn } from "~/lib/utils";
import { useQuietThreadShellSelector } from "~/state/entities";
import { markdownProseDirection, textDirection } from "~/textDirection";
import { formatChatTimestampTooltip, formatDayAwareTimestamp } from "~/timestampFormat";
import ChatMarkdown from "../ChatMarkdown";
import { Button } from "../ui/button";
import { SharedTooltipTrigger } from "../ui/shared-tooltip";
import { MessageCopyButton } from "./MessageCopyButton";
import { MESSAGE_HEADING_LEVEL, MessageAuthorHeading } from "./TimelineRowParts";
import { TimelineRowCtx, type TimelineRow } from "./timelineRowContext";

const selectShellTitle = (shell: { readonly title: string } | null) =>
  shell === null ? null : shell.title.trim();

function deliveryModeChrome(mode: PostboxMessageDeliveryMode): {
  readonly bubbleClassName: string;
  readonly badgeClassName: string;
  readonly icon: typeof FileTextIcon;
} {
  switch (mode) {
    case "summary":
      return {
        bubbleClassName: "border-warning/35 bg-warning-surface/60",
        badgeClassName: "border-warning/35 bg-warning/12 text-warning-foreground",
        icon: FileTextIcon,
      };
    case "quoted":
      return {
        bubbleClassName: "border-guest/35 bg-guest-surface/70",
        badgeClassName: "border-guest/35 bg-guest/12 text-guest-foreground",
        icon: QuoteIcon,
      };
    case "passthrough":
      return {
        bubbleClassName: "border-info/35 bg-info/6",
        badgeClassName: "border-info/35 bg-info/12 text-info-foreground",
        icon: ForwardIcon,
      };
    case "escalated":
      return {
        bubbleClassName: "border-destructive/35 bg-destructive/6",
        badgeClassName: "border-destructive/35 bg-destructive/12 text-destructive",
        icon: MailWarningIcon,
      };
    case "redirected":
      return {
        bubbleClassName: "border-success/35 bg-success/6",
        badgeClassName: "border-success/35 bg-success/12 text-success-foreground",
        icon: CornerUpRightIcon,
      };
  }
}

export function PostboxDeliveredMessageRow({
  row,
  note,
}: {
  readonly row: Extract<TimelineRow, { kind: "message" }>;
  readonly note: ReactNode;
}) {
  const ctx = use(TimelineRowCtx);
  const gt = useGT();
  const m = useMessages();
  const presentation = resolveUserMessagePresentation(row.message);
  const postbox: PostboxMessageAttribution | undefined = presentation.postbox;
  const senderThreadId = postbox?.senderThreadId ?? row.message.senderThreadId ?? null;
  const senderRef =
    senderThreadId === null ? null : scopeThreadRef(ctx.activeThreadEnvironmentId, senderThreadId);
  const senderShellTitle = useQuietThreadShellSelector(senderRef, selectShellTitle);

  if (postbox === undefined) return null;

  const senderLabel = senderShellTitle || postbox.senderLabel;
  const chrome = deliveryModeChrome(postbox.deliveryMode);
  const ModeIcon = chrome.icon;
  const modeLabel = postboxDeliveryModeLabel(postbox.deliveryMode, m);
  const quotedSpans = postbox.quotedSpans ?? [];
  const summaryText =
    postbox.deliveryMode === "quoted" && quotedSpans.length > 0
      ? postbox.displayBody
          .split(/\r?\n/)
          .filter((line) => !line.trimStart().startsWith(">"))
          .join("\n")
          .trim()
      : postbox.displayBody;

  return (
    <div
      className="group flex flex-col items-end gap-1"
      data-user-message-attribution="postbox"
      data-postbox-delivery-mode={postbox.deliveryMode}
    >
      <div
        className={cn(
          "relative min-w-0 max-w-[82%] rounded-2xl border px-3.5 py-2.5 text-foreground shadow-2xs",
          chrome.bubbleClassName,
          ctx.highlightedMessageId === row.message.id &&
            "ring-2 ring-primary/70 ring-offset-2 ring-offset-background",
        )}
        data-user-message-bubble=""
        data-postbox-delivered-bubble={postbox.messageId}
      >
        <MessageAuthorHeading>{gt`Mailbox message from ${{ sender: senderLabel }}`}</MessageAuthorHeading>
        <div className="mb-2 flex flex-wrap items-center gap-1.5 border-b border-border/50 pb-1.5 text-xs">
          <span className="inline-flex items-center gap-1 font-medium text-muted-foreground">
            <MailIcon aria-hidden="true" className="size-3.5 shrink-0" />
            <span>
              <T>Mailbox</T>
            </span>
          </span>
          <span aria-hidden="true" className="text-muted-foreground/50">
            ·
          </span>
          {senderThreadId !== null ? (
            <SharedTooltipTrigger
              render={
                <button
                  type="button"
                  data-postbox-sender-link=""
                  onClick={() => ctx.onOpenThread(senderThreadId, ctx.activeThreadEnvironmentId)}
                  className="inline-flex max-w-52 cursor-pointer items-center gap-0.5 truncate rounded-sm font-medium text-foreground underline-offset-2 hover:underline focus-visible:outline-2 focus-visible:outline-ring"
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
              className="max-w-52 truncate font-medium text-foreground"
              dir={textDirection(senderLabel)}
            >
              {senderLabel}
            </span>
          )}
          <span
            data-postbox-mode-badge={postbox.deliveryMode}
            className={cn(
              "inline-flex shrink-0 items-center gap-1 rounded-full border px-2 py-0.5 text-2xs font-medium leading-none",
              chrome.badgeClassName,
            )}
          >
            <ModeIcon aria-hidden="true" className="size-2.5 shrink-0" />
            <span>{modeLabel}</span>
          </span>
          {postbox.triageForkThreadId !== null ? (
            <SharedTooltipTrigger
              render={
                <Button
                  type="button"
                  size="icon-micro"
                  variant="ghost-muted"
                  data-postbox-triage-link=""
                  aria-label={gt`Open Postbox triage thread`}
                  onClick={() =>
                    ctx.onOpenThread(postbox.triageForkThreadId!, ctx.activeThreadEnvironmentId)
                  }
                  className="ml-auto shrink-0"
                />
              }
              label={gt`Open Postbox triage thread`}
            >
              <GitForkIcon className="size-3.5" />
            </SharedTooltipTrigger>
          ) : null}
        </div>
        {postbox.subject ? (
          <p
            className="mb-1.5 text-xs font-semibold text-foreground/90"
            dir={textDirection(postbox.subject)}
          >
            {postbox.subject}
          </p>
        ) : null}
        <div dir={markdownProseDirection(summaryText)} data-thread-find-text="true">
          <ChatMarkdown
            text={summaryText}
            cwd={ctx.markdownCwd}
            threadRef={ctx.threadRef ?? undefined}
            skills={ctx.skills}
            className="text-foreground user-message-markdown"
            lineBreaks
            parseRawHtml={false}
            headingLevelOffset={MESSAGE_HEADING_LEVEL}
          />
        </div>
        {postbox.deliveryMode === "quoted" && quotedSpans.length > 0 ? (
          <div className="mt-2 flex flex-col gap-1.5" data-postbox-quoted-spans="">
            {quotedSpans.map((span) => (
              <blockquote
                key={`${postbox.messageId}:${span}`}
                dir={markdownProseDirection(span)}
                className="rounded-r-lg border-l-2 border-guest/60 bg-background/70 px-2.5 py-1.5 text-xs text-foreground/90 whitespace-pre-wrap"
              >
                {span}
              </blockquote>
            ))}
          </div>
        ) : null}
      </div>
      {note ? <div className="flex max-w-full justify-end pe-1">{note}</div> : null}
      <div className="flex w-full max-w-[82%] items-center justify-end gap-2 pe-1 text-xs tabular-nums opacity-0 transition-opacity duration-200 pointer-coarse:opacity-100 focus-within:opacity-100 group-hover:opacity-100">
        <SharedTooltipTrigger
          render={<p className="text-muted-foreground text-xs tabular-nums" />}
          label={formatChatTimestampTooltip(row.message.createdAt, ctx.timestampFormat, m)}
        >
          {formatDayAwareTimestamp(
            row.message.createdAt,
            ctx.timestampFormat,
            undefined,
            undefined,
            m,
          )}
        </SharedTooltipTrigger>
        <MessageCopyButton text={postbox.displayBody} variant="ghost" />
      </div>
    </div>
  );
}

export function PostboxEscalationTimelineRow({
  environmentId,
  item,
  onOpenThread,
}: {
  readonly environmentId: EnvironmentId;
  readonly item: PostboxMailItem;
  readonly onOpenThread: (threadId: ThreadId, environmentId?: EnvironmentId) => void;
}) {
  const gt = useGT();
  const m = useMessages();
  const senderRef =
    item.fromThreadId === null ? null : scopeThreadRef(environmentId, item.fromThreadId);
  const senderShellTitle = useQuietThreadShellSelector(senderRef, selectShellTitle);
  const senderLabel = senderShellTitle || item.senderTitle;
  const targetThreadId = item.escalationThreadId ?? item.triageForkThreadId;

  return (
    <div className="flex justify-end pb-3" data-postbox-escalation={item.id}>
      <div className="w-full max-w-[82%] rounded-2xl border border-warning/45 bg-warning-surface/75 px-3.5 py-2.5 text-sm shadow-2xs">
        <div className="flex flex-wrap items-center gap-1.5">
          <MailWarningIcon aria-hidden="true" className="size-4 shrink-0 text-warning-foreground" />
          <span className="font-medium text-foreground">
            <T>
              Postbox escalated from{" "}
              <Var>
                {item.fromThreadId !== null ? (
                  <button
                    type="button"
                    data-postbox-escalation-sender=""
                    onClick={() => onOpenThread(item.fromThreadId!, environmentId)}
                    className="cursor-pointer font-semibold underline decoration-warning/60 underline-offset-2 hover:text-primary focus-visible:outline-2 focus-visible:outline-ring"
                    dir={textDirection(senderLabel)}
                  >
                    {senderLabel}
                  </button>
                ) : (
                  <span className="font-semibold" dir={textDirection(senderLabel)}>
                    {senderLabel}
                  </span>
                )}
              </Var>
            </T>
          </span>
          <span className="ml-auto inline-flex items-center rounded-full border border-warning/40 bg-warning/15 px-2 py-0.5 text-2xs font-medium text-warning-foreground">
            {postboxStatusLabel("escalated", m)}
          </span>
        </div>
        {item.compactSummary || item.triageReason ? (
          <p
            className="mt-1.5 text-xs text-muted-foreground"
            dir={textDirection(item.compactSummary ?? item.triageReason ?? "")}
          >
            {item.compactSummary ?? item.triageReason}
          </p>
        ) : null}
        <div className="mt-2 flex flex-wrap items-center gap-2">
          {targetThreadId !== null ? (
            <Button
              type="button"
              size="xs"
              variant="outline"
              data-postbox-open-escalation=""
              onClick={() => onOpenThread(targetThreadId, environmentId)}
            >
              <ArrowUpRightIcon className="size-3.5" />
              <span>{gt`Open escalation thread`}</span>
            </Button>
          ) : null}
          {item.triageForkThreadId !== null && item.triageForkThreadId !== targetThreadId ? (
            <SharedTooltipTrigger
              render={
                <Button
                  type="button"
                  size="icon-xs"
                  variant="ghost-muted"
                  data-postbox-open-triage=""
                  aria-label={gt`Open Postbox triage thread`}
                  onClick={() => onOpenThread(item.triageForkThreadId!, environmentId)}
                />
              }
              label={gt`Open Postbox triage thread`}
            >
              <GitForkIcon className="size-3.5" />
            </SharedTooltipTrigger>
          ) : null}
        </div>
      </div>
    </div>
  );
}

export function PostboxProcessingTimelineRow({
  environmentId,
  item,
  onOpenThread,
}: {
  readonly environmentId: EnvironmentId;
  readonly item: PostboxMailItem;
  readonly onOpenThread: (threadId: ThreadId, environmentId?: EnvironmentId) => void;
}) {
  const gt = useGT();
  const m = useMessages();
  const [expanded, setExpanded] = useState(false);
  const senderRef =
    item.fromThreadId === null ? null : scopeThreadRef(environmentId, item.fromThreadId);
  const senderShellTitle = useQuietThreadShellSelector(senderRef, selectShellTitle);
  const senderLabel = senderShellTitle || item.senderTitle;
  const previewText =
    item.livePreview?.summary ?? item.actions.at(-1)?.label ?? gt`Triaging incoming message…`;

  return (
    <div className="flex justify-end pb-3" data-postbox-processing={item.id}>
      <div className="w-full max-w-[82%] rounded-2xl border border-dashed border-info/45 bg-info/6 text-sm">
        <div className="flex items-center gap-2 px-3.5 py-2">
          <MailIcon aria-hidden="true" className="size-4 shrink-0 text-info-foreground" />
          <div className="min-w-0 flex-1 text-xs font-medium text-foreground">
            <T>
              Message received from{" "}
              <Var>
                {item.fromThreadId !== null ? (
                  <button
                    type="button"
                    data-postbox-processing-sender=""
                    onClick={(event) => {
                      event.stopPropagation();
                      onOpenThread(item.fromThreadId!, environmentId);
                    }}
                    className="cursor-pointer font-semibold underline decoration-info/60 underline-offset-2 hover:text-primary focus-visible:outline-2 focus-visible:outline-ring"
                    dir={textDirection(senderLabel)}
                  >
                    {senderLabel}
                  </button>
                ) : (
                  <span className="font-semibold" dir={textDirection(senderLabel)}>
                    {senderLabel}
                  </span>
                )}
              </Var>
              : processing
            </T>
          </div>
          <span className="inline-flex shrink-0 items-center rounded-full border border-info/35 bg-info/12 px-2 py-0.5 text-2xs font-medium text-info-foreground">
            {postboxStatusLabel("processing", m)}
          </span>
          <button
            type="button"
            aria-expanded={expanded}
            aria-label={expanded ? gt`Collapse processing preview` : gt`Expand processing preview`}
            data-postbox-processing-toggle=""
            onClick={() => setExpanded((value) => !value)}
            className="inline-flex size-6 shrink-0 cursor-pointer items-center justify-center rounded-md text-muted-foreground transition-colors hover:bg-accent/70 hover:text-foreground focus-visible:outline-2 focus-visible:outline-ring"
          >
            <ChevronDownIcon
              aria-hidden="true"
              className={cn("size-3.5 transition-transform", expanded && "rotate-180")}
            />
          </button>
        </div>
        {expanded ? (
          <div
            data-postbox-processing-details=""
            className="border-t border-info/20 px-3.5 py-2.5 text-xs"
          >
            {item.livePreview?.activeToolLabel ? (
              <p className="mb-1 font-mono text-2xs text-info-foreground">
                {item.livePreview.activeToolLabel}
              </p>
            ) : null}
            <p className="text-muted-foreground" dir={textDirection(previewText)}>
              {previewText}
            </p>
            {item.triageForkThreadId !== null ? (
              <div className="mt-2 flex items-center justify-end">
                <Button
                  type="button"
                  size="xs"
                  variant="outline"
                  data-postbox-processing-open-fork=""
                  onClick={() => onOpenThread(item.triageForkThreadId!, environmentId)}
                >
                  <GitForkIcon className="size-3.5" />
                  <span>{gt`Open triage fork`}</span>
                </Button>
              </div>
            ) : null}
          </div>
        ) : null}
      </div>
    </div>
  );
}

export function PostboxTimelineOverlayRows({
  environmentId,
  escalatedItems,
  processingItems,
  onOpenThread,
}: {
  readonly environmentId: EnvironmentId;
  readonly escalatedItems: ReadonlyArray<PostboxMailItem>;
  readonly processingItems: ReadonlyArray<PostboxMailItem>;
  readonly onOpenThread: (threadId: ThreadId, environmentId?: EnvironmentId) => void;
}) {
  if (escalatedItems.length === 0 && processingItems.length === 0) return null;
  return (
    <div className="messages-timeline-row-frame">
      <div className="chat-content-lane flex flex-col">
        {escalatedItems.map((item) => (
          <PostboxEscalationTimelineRow
            key={`postbox-escalated:${item.id}`}
            environmentId={environmentId}
            item={item}
            onOpenThread={onOpenThread}
          />
        ))}
        {processingItems.map((item) => (
          <PostboxProcessingTimelineRow
            key={`postbox-processing:${item.id}`}
            environmentId={environmentId}
            item={item}
            onOpenThread={onOpenThread}
          />
        ))}
      </div>
    </div>
  );
}
