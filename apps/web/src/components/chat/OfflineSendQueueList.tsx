import {
  isAttachmentOnlyBootstrapPrompt,
  replaceComposerContextReferences,
} from "@t3tools/shared/composerContextReferences";
import { composerFileLinksToPlainText } from "@t3tools/shared/composerInlineTokens";
import { trimMessageText } from "@t3tools/shared/model";
import { part, plural, T, useGT } from "gt-react";
import {
  AlertCircleIcon,
  CheckIcon,
  Clock3Icon,
  GripVerticalIcon,
  LockIcon,
  PaperclipIcon,
  PencilIcon,
  RotateCwIcon,
  WifiOffIcon,
  XIcon,
} from "lucide-react";
import {
  useEffect,
  useId,
  useRef,
  useState,
  type KeyboardEvent,
  type PointerEvent as ReactPointerEvent,
} from "react";

import { useOwnerWindow } from "../../lib/ownerWindow";
import { cn } from "~/lib/utils";
import { markdownProseDirection } from "~/textDirection";
import {
  canSendQueuedItemAtIndex,
  computeDragBarrierIndex,
  computeEditBarrierIndex,
  computeSendBarrierIndex,
  offlineSendQueue,
  useOfflineThreadQueueState,
  type OfflineQueuedMessage,
  type OfflineSendQueueController,
} from "../../state/offlineSendQueue";
import { Button } from "../ui/button";
import { SharedTooltipTrigger } from "../ui/shared-tooltip";
import { Spinner } from "../ui/spinner";

export interface OfflineSendQueueListProps {
  readonly threadKey: string;
  readonly isConnected: boolean;
  readonly controller?: OfflineSendQueueController;
}

/** Picks the drop target slot index closest to the vertical pointer position. */
export function computeDropIndexFromPointerY(
  rects: ReadonlyArray<{ readonly top: number; readonly height: number }>,
  clientY: number,
): number {
  if (rects.length === 0) return 0;
  let bestIndex = 0;
  let bestDistance = Infinity;
  for (let index = 0; index < rects.length; index += 1) {
    const rect = rects[index]!;
    const midpoint = rect.top + rect.height / 2;
    const distance = Math.abs(clientY - midpoint);
    if (distance < bestDistance) {
      bestDistance = distance;
      bestIndex = index;
    }
  }
  return bestIndex;
}

function isInteractiveDragExclusionTarget(target: EventTarget | null): boolean {
  if (!(target instanceof Element)) return false;
  return (
    target.closest(
      'button, textarea, input, select, a, [contenteditable="true"], [data-offline-queue-no-drag="true"]',
    ) !== null
  );
}

function formatQueuedPreviewText(text: string): string {
  if (isAttachmentOnlyBootstrapPrompt(text)) return "";
  return trimMessageText(
    composerFileLinksToPlainText(
      replaceComposerContextReferences(text, (reference) => reference.label),
    ),
  );
}

function OfflineQueuedItemInlineEditor(props: {
  readonly item: OfflineQueuedMessage;
  readonly onSave: (nextText: string) => boolean;
  readonly onCancel: () => void;
}) {
  const gt = useGT();
  const [draftText, setDraftText] = useState(props.item.text);
  const [emptyError, setEmptyError] = useState(false);
  const textareaRef = useRef<HTMLTextAreaElement>(null);

  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- focuses the inline editor when an item enters edit mode
  useEffect(() => {
    const textarea = textareaRef.current;
    if (!textarea) return;
    textarea.focus();
    const length = textarea.value.length;
    textarea.setSelectionRange(length, length);
  }, []);

  const submit = () => {
    const saved = props.onSave(draftText);
    if (!saved) {
      setEmptyError(true);
      textareaRef.current?.focus();
    }
  };

  const handleKeyDown = (event: KeyboardEvent<HTMLTextAreaElement>) => {
    if (event.nativeEvent.isComposing || event.keyCode === 229) return;
    if (event.key === "Escape") {
      event.preventDefault();
      event.stopPropagation();
      props.onCancel();
      return;
    }
    if (event.key === "Enter" && (!event.shiftKey || event.metaKey || event.ctrlKey)) {
      event.preventDefault();
      event.stopPropagation();
      submit();
    }
  };

  return (
    <div
      data-offline-queue-editor={props.item.id}
      data-offline-queue-no-drag="true"
      className="flex w-full flex-col gap-2"
    >
      <textarea
        ref={textareaRef}
        aria-label={gt`Edit queued message text`}
        value={draftText}
        rows={Math.min(6, Math.max(2, draftText.split("\n").length))}
        onChange={(event) => {
          setDraftText(event.target.value);
          if (emptyError && event.target.value.trim().length > 0) {
            setEmptyError(false);
          }
        }}
        onKeyDown={handleKeyDown}
        className="w-full min-w-56 resize-y rounded-lg border border-input bg-background px-2.5 py-1.5 text-sm text-foreground outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring"
      />
      {emptyError ? (
        <p role="alert" className="text-xs text-destructive">
          <T>Message cannot be empty. Remove it or cancel editing.</T>
        </p>
      ) : null}
      <div className="flex items-center justify-end gap-1.5">
        <Button
          type="button"
          size="xs"
          variant="ghost"
          aria-label={gt`Cancel editing queued message`}
          onClick={props.onCancel}
        >
          <T>Cancel</T>
        </Button>
        <Button
          type="button"
          size="xs"
          variant="default"
          aria-label={gt`Save edited queued message`}
          onClick={submit}
        >
          <CheckIcon className="size-3.5" aria-hidden="true" />
          <T>Save</T>
        </Button>
      </div>
    </div>
  );
}

export function OfflineSendQueueList({
  threadKey,
  isConnected,
  controller = offlineSendQueue,
}: OfflineSendQueueListProps) {
  const gt = useGT();
  const ownerWindow = useOwnerWindow();
  const listId = useId();
  const threadState = useOfflineThreadQueueState(threadKey, controller);
  const { items, editingItemId, dragState } = threadState;

  const rowElementsRef = useRef(new Map<string, HTMLLIElement>());
  const activePointerIdRef = useRef<number | null>(null);
  const stopDragListenersRef = useRef<(() => void) | null>(null);

  const editBarrierIndex = computeEditBarrierIndex(items, editingItemId);
  const dragBarrierIndex = computeDragBarrierIndex(items, dragState);
  const sendBarrierIndex = computeSendBarrierIndex(threadState);
  const isDragging = dragState !== null;

  const detachDragListeners = () => {
    stopDragListenersRef.current?.();
    stopDragListenersRef.current = null;
    activePointerIdRef.current = null;
  };

  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- detaches global drag listeners if the queue unmounts mid-drag
  useEffect(
    () => () => {
      stopDragListenersRef.current?.();
      stopDragListenersRef.current = null;
      activePointerIdRef.current = null;
    },
    [],
  );

  if (items.length === 0) return null;

  const startItemDrag = (
    event: ReactPointerEvent<HTMLElement>,
    item: OfflineQueuedMessage,
    fromHandle: boolean,
  ) => {
    if (event.button !== 0) return;
    if (item.status === "sending" || item.id === editingItemId) return;
    if (!fromHandle && isInteractiveDragExclusionTarget(event.target)) return;
    if (fromHandle) {
      event.preventDefault();
    }
    detachDragListeners();
    if (!controller.beginDrag(threadKey, item.id)) return;
    activePointerIdRef.current = event.pointerId;

    const handlePointerMove = (moveEvent: PointerEvent) => {
      if (
        activePointerIdRef.current !== null &&
        moveEvent.pointerId !== activePointerIdRef.current
      ) {
        return;
      }
      const currentItems = controller.getItems(threadKey);
      const rects: Array<{ readonly top: number; readonly height: number }> = [];
      for (const entry of currentItems) {
        const element = rowElementsRef.current.get(entry.id);
        if (element) {
          const rect = element.getBoundingClientRect();
          rects.push({ top: rect.top, height: rect.height });
        }
      }
      if (rects.length === 0) return;
      const nextDropIndex = computeDropIndexFromPointerY(rects, moveEvent.clientY);
      controller.updateDragTarget(threadKey, nextDropIndex);
    };
    const handlePointerFinish = (upEvent: PointerEvent) => {
      if (activePointerIdRef.current !== null && upEvent.pointerId !== activePointerIdRef.current) {
        return;
      }
      detachDragListeners();
      controller.commitDrag(threadKey);
    };
    const handleMouseUp = () => {
      if (controller.getThreadState(threadKey).dragState === null) return;
      detachDragListeners();
      controller.commitDrag(threadKey);
    };
    const handlePointerCancel = (cancelEvent: PointerEvent) => {
      if (
        activePointerIdRef.current !== null &&
        cancelEvent.pointerId !== activePointerIdRef.current
      ) {
        return;
      }
      detachDragListeners();
      controller.cancelDrag(threadKey);
    };
    const handleKeyDown = (keyEvent: globalThis.KeyboardEvent) => {
      if (keyEvent.key !== "Escape") return;
      keyEvent.preventDefault();
      keyEvent.stopPropagation();
      detachDragListeners();
      controller.cancelDrag(threadKey);
    };

    ownerWindow.addEventListener("pointermove", handlePointerMove);
    ownerWindow.addEventListener("pointerup", handlePointerFinish);
    ownerWindow.addEventListener("mouseup", handleMouseUp);
    ownerWindow.addEventListener("pointercancel", handlePointerCancel);
    ownerWindow.addEventListener("keydown", handleKeyDown, true);
    stopDragListenersRef.current = () => {
      ownerWindow.removeEventListener("pointermove", handlePointerMove);
      ownerWindow.removeEventListener("pointerup", handlePointerFinish);
      ownerWindow.removeEventListener("mouseup", handleMouseUp);
      ownerWindow.removeEventListener("pointercancel", handlePointerCancel);
      ownerWindow.removeEventListener("keydown", handleKeyDown, true);
    };
  };

  return (
    <section
      aria-label={gt`${plural(
        { count: items.length },
        {
          one: part`${{ count: items.length }} offline queued message`,
          other: part`${{ count: items.length }} offline queued messages`,
        },
      )}`}
      data-offline-send-queue="true"
      data-send-barrier-index={
        Number.isFinite(sendBarrierIndex) ? String(sendBarrierIndex) : "none"
      }
      className={cn(
        "relative mx-auto flex w-full max-w-(--chat-content-max-width) flex-col gap-2 pb-4",
        isDragging && "select-none",
      )}
    >
      <span className="sr-only" aria-live="polite">
        {isConnected
          ? gt`${plural(
              { count: items.length },
              {
                one: part`${{ count: items.length }} message queued`,
                other: part`${{ count: items.length }} messages queued`,
              },
            )}`
          : gt`${plural(
              { count: items.length },
              {
                one: part`${{ count: items.length }} message waiting for connection`,
                other: part`${{ count: items.length }} messages waiting for connection`,
              },
            )}`}
      </span>
      <ol id={listId} className="flex flex-col items-end gap-3">
        {items.map((item, index) => {
          const isEditing = item.id === editingItemId;
          const isSending = item.status === "sending";
          const isRetryPending = item.status === "retry_pending";
          const isDraggedItem = dragState?.itemId === item.id;
          const isBlockedByBarrier =
            !isSending && !canSendQueuedItemAtIndex(index, sendBarrierIndex);
          const blockedByDrag =
            isBlockedByBarrier &&
            dragState !== null &&
            index >= dragBarrierIndex &&
            dragBarrierIndex <= editBarrierIndex;
          const blockedByEdit = isBlockedByBarrier && !blockedByDrag && editingItemId !== null;
          const showDropLineAbove =
            dragState !== null &&
            dragState.dropIndex === index &&
            dragState.dropIndex < dragState.originIndex;
          const showDropLineBelow =
            dragState !== null &&
            dragState.dropIndex === index &&
            dragState.dropIndex > dragState.originIndex;
          const isDropTargetSlot = dragState !== null && dragState.dropIndex === index;
          const previewText = formatQueuedPreviewText(item.text);
          const attachmentCount = item.images.length + item.files.length;

          const pauseTooltip = blockedByDrag
            ? gt`Paused while reordering so messages at or after the dragged position cannot send out of order.`
            : gt`Paused while editing so messages at or after the edited message cannot send until editing finishes.`;

          return (
            <li
              key={item.id}
              ref={(node) => {
                if (node) rowElementsRef.current.set(item.id, node);
                else rowElementsRef.current.delete(item.id);
              }}
              aria-label={gt`Queued message ${{ position: index + 1 }} of ${{ total: items.length }}`}
              aria-posinset={index + 1}
              aria-setsize={items.length}
              aria-current={isEditing ? "true" : undefined}
              data-offline-queue-item={item.id}
              data-offline-queue-index={index}
              data-offline-queue-status={item.status}
              data-send-blocked={isBlockedByBarrier ? "true" : "false"}
              data-dragging={isDraggedItem ? "true" : "false"}
              data-drop-target={isDropTargetSlot ? "true" : "false"}
              className="group/offline-queued flex w-full flex-col items-end gap-1"
            >
              {showDropLineAbove ? (
                <div
                  aria-hidden="true"
                  data-offline-queue-drop-indicator={index}
                  className="mb-1 h-0.5 w-full max-w-[80%] rounded-full bg-primary"
                />
              ) : null}

              <div
                draggable={false}
                data-offline-queue-drag-surface={item.id}
                onDragStart={(event) => event.preventDefault()}
                onPointerDown={(event) => startItemDrag(event, item, false)}
                onDoubleClick={() => {
                  if (!isSending && !isEditing) {
                    controller.beginEdit(threadKey, item.id);
                  }
                }}
                className={cn(
                  "flex min-w-0 max-w-[80%] flex-col gap-2 rounded-2xl border border-dashed px-3 py-2 text-sm transition-colors",
                  isEditing
                    ? "w-full border-primary/60 bg-background/60 text-foreground"
                    : isDraggedItem
                      ? "cursor-grabbing border-primary/70 bg-accent/30 text-foreground opacity-85 ring-2 ring-inset ring-primary/30"
                      : isDropTargetSlot
                        ? "border-primary/50 bg-accent/20 text-foreground"
                        : isRetryPending && item.failureKind === "error"
                          ? "border-destructive/50 text-foreground"
                          : isBlockedByBarrier
                            ? "border-muted-foreground/35 bg-muted/20 text-muted-foreground"
                            : "border-muted-foreground/40 text-muted-foreground",
                  !isEditing && !isSending && !isDraggedItem && "cursor-grab",
                )}
              >
                {item.images.length > 0 ? (
                  <span className="flex flex-wrap items-center gap-1">
                    {item.images.map((image) => (
                      <span
                        key={image.id}
                        className="size-8 overflow-hidden rounded-md border border-border/70 bg-background"
                      >
                        {image.previewUrl ? (
                          <img
                            src={image.previewUrl}
                            alt={image.name}
                            className="size-full object-cover"
                          />
                        ) : (
                          <span aria-label={image.name} className="block size-full bg-muted/60" />
                        )}
                      </span>
                    ))}
                  </span>
                ) : null}

                {item.files.length > 0 ? (
                  <span className="flex flex-wrap items-center gap-1.5 text-xs text-muted-foreground">
                    {item.files.map((file) => (
                      <span
                        key={file.id}
                        className="inline-flex items-center gap-1 rounded-md border border-border/60 bg-background/50 px-1.5 py-0.5"
                      >
                        <PaperclipIcon aria-hidden="true" className="size-3" />
                        <span>{file.name}</span>
                      </span>
                    ))}
                  </span>
                ) : null}

                {isEditing ? (
                  <OfflineQueuedItemInlineEditor
                    key={item.id}
                    item={item}
                    onSave={(nextText) => controller.saveEdit(threadKey, item.id, nextText).ok}
                    onCancel={() => controller.cancelEdit(threadKey)}
                  />
                ) : previewText ? (
                  <p
                    data-offline-queue-text={item.id}
                    className="whitespace-pre-wrap wrap-anywhere"
                    dir={markdownProseDirection(previewText)}
                  >
                    {previewText}
                  </p>
                ) : attachmentCount > 0 ? (
                  <p data-offline-queue-text={item.id} className="text-xs italic">
                    {gt`${plural(
                      { count: attachmentCount },
                      {
                        one: part`${{ count: attachmentCount }} attachment`,
                        other: part`${{ count: attachmentCount }} attachments`,
                      },
                    )}`}
                  </p>
                ) : null}
              </div>

              <div className="flex flex-wrap items-center justify-end gap-1 pe-1 text-xs text-muted-foreground">
                {isSending ? (
                  <span
                    data-offline-queue-badge="sending"
                    className="inline-flex items-center gap-1 px-1 text-foreground"
                  >
                    <Spinner size="xs" aria-hidden="true" />
                    <T>Sending</T>
                  </span>
                ) : !isConnected ? (
                  <span
                    data-offline-queue-badge="offline"
                    className="inline-flex items-center gap-1 rounded-full bg-muted/60 px-2 py-0.5 text-2xs text-muted-foreground"
                  >
                    <WifiOffIcon aria-hidden="true" className="size-3" />
                    {isRetryPending ? <T>Waiting to reconnect</T> : <T>Waiting for connection</T>}
                  </span>
                ) : isRetryPending ? (
                  <span
                    data-offline-queue-badge="retry"
                    className="inline-flex items-center gap-1 text-destructive"
                  >
                    <AlertCircleIcon aria-hidden="true" className="size-3" />
                    <span>{item.lastError ?? gt`Send failed`}</span>
                  </span>
                ) : isEditing ? (
                  <span
                    data-offline-queue-badge="editing"
                    className="inline-flex items-center gap-1 px-1 text-foreground"
                  >
                    <LockIcon aria-hidden="true" className="size-3" />
                    <T>Editing</T>
                  </span>
                ) : (
                  <span
                    data-offline-queue-badge="queued"
                    className="inline-flex items-center gap-1 px-1"
                  >
                    <Clock3Icon aria-hidden="true" className="size-3" />
                    <T>Queued</T>
                  </span>
                )}

                {isBlockedByBarrier && !isEditing ? (
                  <SharedTooltipTrigger
                    render={
                      <span
                        data-offline-queue-barrier-badge={item.id}
                        className="inline-flex items-center gap-1 rounded-full bg-warning-surface px-2 py-0.5 text-2xs text-warning-foreground"
                      />
                    }
                    label={pauseTooltip}
                  >
                    <LockIcon aria-hidden="true" className="size-3" />
                    {blockedByDrag ? (
                      <T>Paused while reordering</T>
                    ) : blockedByEdit ? (
                      <T>Paused while editing</T>
                    ) : (
                      <T>Send paused</T>
                    )}
                  </SharedTooltipTrigger>
                ) : null}

                {isRetryPending && isConnected && !isEditing ? (
                  <Button
                    type="button"
                    size="xs"
                    variant="ghost"
                    aria-label={gt`Retry sending queued message`}
                    onClick={() => controller.retryItem(threadKey, item.id)}
                  >
                    <RotateCwIcon aria-hidden="true" className="size-3" />
                    <T>Retry</T>
                  </Button>
                ) : null}

                {!isEditing && !isSending ? (
                  <span className="flex items-center gap-0.5">
                    {items.length > 1 ? (
                      <SharedTooltipTrigger
                        render={
                          <button
                            type="button"
                            draggable={false}
                            data-offline-queue-drag-handle={item.id}
                            aria-label={gt`Drag to reorder queued message`}
                            onDragStart={(event) => event.preventDefault()}
                            onPointerDown={(event) => startItemDrag(event, item, true)}
                            className="inline-flex size-6 cursor-grab items-center justify-center rounded-md text-muted-foreground transition-colors hover:bg-accent hover:text-foreground active:cursor-grabbing focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring"
                          />
                        }
                        label={gt`Drag to reorder`}
                      >
                        <GripVerticalIcon aria-hidden="true" className="size-3.5" />
                      </SharedTooltipTrigger>
                    ) : null}
                    <SharedTooltipTrigger
                      render={
                        <Button
                          type="button"
                          size="icon-xs"
                          variant="ghost-muted"
                          aria-label={gt`Edit queued message`}
                          onClick={() => controller.beginEdit(threadKey, item.id)}
                        />
                      }
                      label={gt`Edit message`}
                    >
                      <PencilIcon aria-hidden="true" />
                    </SharedTooltipTrigger>
                    <SharedTooltipTrigger
                      render={
                        <Button
                          type="button"
                          size="icon-xs"
                          variant="ghost-muted"
                          aria-label={gt`Remove queued message`}
                          onClick={() => controller.removeItem(threadKey, item.id)}
                        />
                      }
                      label={gt`Remove from queue`}
                    >
                      <XIcon aria-hidden="true" />
                    </SharedTooltipTrigger>
                  </span>
                ) : null}
              </div>

              {showDropLineBelow ? (
                <div
                  aria-hidden="true"
                  data-offline-queue-drop-indicator={index}
                  className="mt-1 h-0.5 w-full max-w-[80%] rounded-full bg-primary"
                />
              ) : null}
            </li>
          );
        })}
      </ol>
    </section>
  );
}
