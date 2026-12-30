import {
  COMPOSER_SEND_LONG_PRESS_DURATION_MS,
  COMPOSER_SEND_LONG_PRESS_MOVE_SLOP_PX,
  COMPOSER_SEND_OPTION_LABEL,
  COMPOSER_SEND_OPTION_SUBTITLE,
  computeComposerSendPopupFrame,
  resolveComposerSendPopupHit,
  resolveComposerSendPopupReleaseOutcome,
  type ComposerSendOption,
  type ComposerSendOptionKind,
  type ComposerSendPopupOptionBox,
  type ComposerSendPopupRect,
} from "@t3tools/client-runtime/state/composer-dispatch";
import { useGT, useMessages } from "gt-react";
import { ArrowUpIcon, CornerUpRightIcon, ListPlusIcon, PinIcon } from "lucide-react";
import {
  useEffect,
  useLayoutEffect,
  useRef,
  useState,
  type MouseEvent as ReactMouseEvent,
  type PointerEvent as ReactPointerEvent,
} from "react";
import { createPortal } from "react-dom";

import { useStableCallback } from "~/hooks/useStableCallback";
import { useOwnerWindow } from "~/lib/ownerWindow";
import { cn } from "~/lib/utils";
import { OpenPopupRegistration, PopupActionsProvider, usePopupActionsRef } from "../ui/open-popups";
import { usePortalContainer } from "../ui/portal-container";

const WEB_SEND_POPUP_WIDTH = 248;

type PopoverMode = "gesture" | "click";

interface PopoverState {
  readonly mode: PopoverMode;
  readonly anchor: ComposerSendPopupRect;
  readonly highlightedId: string | null;
}

function SendOptionIcon({ kind }: { readonly kind: ComposerSendOptionKind }) {
  switch (kind) {
    case "send_stay":
      return <ArrowUpIcon className="size-4 shrink-0" aria-hidden="true" />;
    case "steer":
    case "steer_stay":
      return <CornerUpRightIcon className="size-4 shrink-0" aria-hidden="true" />;
    case "queue":
    case "queue_stay":
      return <ListPlusIcon className="size-4 shrink-0" aria-hidden="true" />;
  }
}

function rectFromElement(element: HTMLElement): ComposerSendPopupRect {
  const rect = element.getBoundingClientRect();
  return { x: rect.left, y: rect.top, width: rect.width, height: rect.height };
}

export function useComposerSendOptionsPopover(input: {
  readonly options: ReadonlyArray<ComposerSendOption>;
  readonly disabled: boolean;
  readonly onSelectOption: ((option: ComposerSendOption) => void) | undefined;
}) {
  const { options, disabled, onSelectOption } = input;
  const enabled = !disabled && options.length > 0 && onSelectOption !== undefined;
  const [popoverState, setPopoverState] = useState<PopoverState | null>(null);
  const triggerRef = useRef<HTMLButtonElement | null>(null);
  const popupRef = useRef<HTMLDivElement | null>(null);
  const itemRefs = useRef(new Map<string, HTMLButtonElement>());
  const cancelPendingHoldRef = useRef<(() => void) | null>(null);
  const activePointerIdRef = useRef<number | null>(null);
  const suppressNextClickRef = useRef(false);
  const popoverStateRef = useRef<PopoverState | null>(popoverState);
  const optionsRef = useRef(options);

  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- publishes committed popover state and options to async window listeners
  useLayoutEffect(() => {
    popoverStateRef.current = popoverState;
    optionsRef.current = options;
  });

  const cancelPendingHold = useStableCallback(() => {
    cancelPendingHoldRef.current?.();
    cancelPendingHoldRef.current = null;
  });

  const close = useStableCallback(() => {
    cancelPendingHold();
    activePointerIdRef.current = null;
    setPopoverState(null);
  });

  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- dismisses popover and cancels pending long-press when send becomes disabled or options clear
  useEffect(() => {
    if (!enabled) {
      close();
    }
  }, [enabled, close]);

  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- cleans up any armed long-press timer on unmount
  useEffect(() => () => cancelPendingHold(), [cancelPendingHold]);

  const readOptionBoxes = useStableCallback((): ReadonlyArray<ComposerSendPopupOptionBox> => {
    const boxes: ComposerSendPopupOptionBox[] = [];
    for (const option of optionsRef.current) {
      const node = itemRefs.current.get(option.id);
      if (!node) continue;
      boxes.push({ option, rect: rectFromElement(node) });
    }
    return boxes;
  });

  const selectOption = useStableCallback((option: ComposerSendOption) => {
    suppressNextClickRef.current = false;
    close();
    onSelectOption?.(option);
  });

  const openFromButton = useStableCallback((button: HTMLButtonElement, mode: PopoverMode) => {
    setPopoverState({
      mode,
      anchor: rectFromElement(button),
      highlightedId: null,
    });
  });

  const handlePointerDown = useStableCallback((event: ReactPointerEvent<HTMLButtonElement>) => {
    suppressNextClickRef.current = false;
    if (!enabled) return;
    if (event.button !== 0 || event.metaKey || event.ctrlKey) return;
    const button = event.currentTarget;
    const view = button.ownerDocument.defaultView;
    if (!view) return;

    cancelPendingHold();
    const pointerId = event.pointerId;
    const startX = event.clientX;
    const startY = event.clientY;
    const controller = new AbortController();

    const cleanup = () => {
      view.clearTimeout(timerId);
      controller.abort();
    };
    const onMove = (moveEvent: PointerEvent) => {
      if (moveEvent.pointerId !== pointerId) return;
      const dx = moveEvent.clientX - startX;
      const dy = moveEvent.clientY - startY;
      if (dx * dx + dy * dy > COMPOSER_SEND_LONG_PRESS_MOVE_SLOP_PX ** 2) {
        cancelPendingHold();
      }
    };
    const onEndBeforeOpen = (endEvent: PointerEvent) => {
      if (endEvent.pointerId !== pointerId) return;
      cancelPendingHold();
    };

    view.addEventListener("pointermove", onMove, { capture: true, signal: controller.signal });
    view.addEventListener("pointerup", onEndBeforeOpen, {
      capture: true,
      signal: controller.signal,
    });
    view.addEventListener("pointercancel", onEndBeforeOpen, {
      capture: true,
      signal: controller.signal,
    });
    view.addEventListener("blur", () => cancelPendingHold(), { signal: controller.signal });

    const timerId = view.setTimeout(() => {
      cancelPendingHoldRef.current = null;
      controller.abort();
      suppressNextClickRef.current = true;
      activePointerIdRef.current = pointerId;
      openFromButton(button, "gesture");
    }, COMPOSER_SEND_LONG_PRESS_DURATION_MS);

    cancelPendingHoldRef.current = cleanup;
  });

  const handleContextMenu = useStableCallback((event: ReactMouseEvent<HTMLButtonElement>) => {
    if (!enabled) return;
    event.preventDefault();
    cancelPendingHold();
    activePointerIdRef.current = null;
    suppressNextClickRef.current = false;
    openFromButton(event.currentTarget, "click");
  });

  const consumeSuppressedClick = useStableCallback((event: ReactMouseEvent<HTMLButtonElement>) => {
    if (suppressNextClickRef.current) {
      suppressNextClickRef.current = false;
      event.preventDefault();
      event.stopPropagation();
      return true;
    }
    if (popoverStateRef.current !== null) {
      event.preventDefault();
      event.stopPropagation();
      close();
      return true;
    }
    return false;
  });

  const popoverMode = popoverState?.mode ?? null;

  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- tracks slide-up pointer movement and release while the long-press gesture is held
  useEffect(() => {
    if (popoverMode !== "gesture") return;
    const view = triggerRef.current?.ownerDocument.defaultView;
    if (!view) return;
    const controller = new AbortController();

    const onPointerMove = (event: PointerEvent) => {
      if (activePointerIdRef.current !== null && event.pointerId !== activePointerIdRef.current) {
        return;
      }
      const hit = resolveComposerSendPopupHit(
        { x: event.clientX, y: event.clientY },
        readOptionBoxes(),
      );
      const nextId = hit?.id ?? null;
      setPopoverState((current) =>
        current === null || current.highlightedId === nextId
          ? current
          : { ...current, highlightedId: nextId },
      );
    };

    const onPointerFinish = (event: PointerEvent) => {
      if (activePointerIdRef.current !== null && event.pointerId !== activePointerIdRef.current) {
        return;
      }
      const current = popoverStateRef.current;
      if (current === null) return;
      activePointerIdRef.current = null;

      const hoveredOption =
        current.highlightedId === null
          ? null
          : (optionsRef.current.find((option) => option.id === current.highlightedId) ?? null);
      const outcome = resolveComposerSendPopupReleaseOutcome({
        point: { x: event.clientX, y: event.clientY },
        hoveredOption,
        anchorRect: current.anchor,
        optionBoxes: readOptionBoxes(),
        cancelled: event.type === "pointercancel",
      });

      switch (outcome.action) {
        case "select":
          selectOption(outcome.option);
          return;
        case "keep-open":
          setPopoverState((live) =>
            live === null ? null : { ...live, mode: "click", highlightedId: null },
          );
          return;
        case "dismiss":
          close();
          return;
      }
    };

    view.addEventListener("pointermove", onPointerMove, {
      capture: true,
      signal: controller.signal,
    });
    view.addEventListener("pointerup", onPointerFinish, {
      capture: true,
      signal: controller.signal,
    });
    view.addEventListener("pointercancel", onPointerFinish, {
      capture: true,
      signal: controller.signal,
    });
    view.addEventListener("blur", close, { signal: controller.signal });
    return () => controller.abort();
  }, [popoverMode, readOptionBoxes, selectOption, close]);

  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- handles outside click, Escape, and keyboard navigation while the popover stays open in click mode
  useEffect(() => {
    if (popoverMode !== "click") return;
    const view = triggerRef.current?.ownerDocument.defaultView;
    if (!view) return;
    const controller = new AbortController();

    const onOutsidePointerDown = (event: PointerEvent) => {
      const target = event.target as Node | null;
      if (target && (popupRef.current?.contains(target) || triggerRef.current?.contains(target))) {
        return;
      }
      close();
    };

    const onKeyDown = (event: KeyboardEvent) => {
      if (event.key === "Escape") {
        event.preventDefault();
        event.stopPropagation();
        close();
        return;
      }
      const list = optionsRef.current;
      if (list.length === 0) return;
      if (event.key === "ArrowUp" || event.key === "ArrowDown") {
        event.preventDefault();
        event.stopPropagation();
        setPopoverState((current) => {
          if (current === null) return null;
          const currentIndex =
            current.highlightedId === null
              ? -1
              : list.findIndex((option) => option.id === current.highlightedId);
          const nextIndex =
            event.key === "ArrowUp"
              ? currentIndex <= 0
                ? list.length - 1
                : currentIndex - 1
              : currentIndex === -1 || currentIndex >= list.length - 1
                ? 0
                : currentIndex + 1;
          return { ...current, highlightedId: list[nextIndex]?.id ?? null };
        });
        return;
      }
      if (event.key === "Enter" || event.key === " ") {
        const currentId = popoverStateRef.current?.highlightedId;
        if (!currentId) return;
        const matched = list.find((option) => option.id === currentId);
        if (!matched) return;
        event.preventDefault();
        event.stopPropagation();
        selectOption(matched);
      }
    };

    view.addEventListener("pointerdown", onOutsidePointerDown, {
      capture: true,
      signal: controller.signal,
    });
    view.addEventListener("keydown", onKeyDown, { capture: true, signal: controller.signal });
    view.addEventListener("blur", close, { signal: controller.signal });
    view.addEventListener("resize", close, { signal: controller.signal });
    return () => controller.abort();
  }, [popoverMode, selectOption, close]);

  const setItemRef = useStableCallback((id: string, node: HTMLButtonElement | null) => {
    if (node) itemRefs.current.set(id, node);
    else itemRefs.current.delete(id);
  });

  const setHighlightedId = useStableCallback((id: string | null) => {
    setPopoverState((current) =>
      current === null || current.highlightedId === id
        ? current
        : { ...current, highlightedId: id },
    );
  });

  const attachTrigger = useStableCallback((node: HTMLButtonElement | null) => {
    triggerRef.current = node;
  });

  const attachPopup = useStableCallback((node: HTMLDivElement | null) => {
    popupRef.current = node;
  });

  const popover =
    popoverState === null || !enabled ? null : (
      <ComposerSendOptionsPopoverPortal
        onClose={close}
        onPopupRef={attachPopup}
        anchor={popoverState.anchor}
        options={options}
        highlightedId={popoverState.highlightedId}
        mode={popoverState.mode}
        onHighlightChange={setHighlightedId}
        onItemRef={setItemRef}
        onSelect={selectOption}
      />
    );

  return {
    isOpen: popoverState !== null,
    attachTrigger,
    handlePointerDown,
    handleContextMenu,
    consumeSuppressedClick,
    popover,
  };
}

function ComposerSendOptionsPopoverPortal({
  onClose,
  onPopupRef,
  anchor,
  options,
  highlightedId,
  mode,
  onHighlightChange,
  onItemRef,
  onSelect,
}: {
  readonly onClose: () => void;
  readonly onPopupRef: (node: HTMLDivElement | null) => void;
  readonly anchor: ComposerSendPopupRect;
  readonly options: ReadonlyArray<ComposerSendOption>;
  readonly highlightedId: string | null;
  readonly mode: PopoverMode;
  readonly onHighlightChange: (id: string | null) => void;
  readonly onItemRef: (id: string, node: HTMLButtonElement | null) => void;
  readonly onSelect: (option: ComposerSendOption) => void;
}) {
  const gt = useGT();
  const m = useMessages();
  const actionsRef = usePopupActionsRef<{ close: () => void }>(undefined);
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- exposes close action to OpenPopupRegistration so modal dialogs dismiss this popover
  useLayoutEffect(() => {
    actionsRef.current = { close: onClose };
  }, [actionsRef, onClose]);
  const portalContainer = usePortalContainer();
  const ownerWindow = useOwnerWindow();
  const target = portalContainer ?? ownerWindow.document.body;
  const view = target.ownerDocument.defaultView ?? ownerWindow;
  const viewportWidth = view.innerWidth || 1024;
  const viewportHeight = view.innerHeight || 768;
  const frame = computeComposerSendPopupFrame({
    anchor,
    viewportWidth,
    viewportHeight,
    desiredWidth: WEB_SEND_POPUP_WIDTH,
  });

  return createPortal(
    <PopupActionsProvider value={actionsRef}>
      <OpenPopupRegistration />
      <div
        ref={onPopupRef}
        role="menu"
        aria-label={gt`Send options`}
        data-slot="composer-send-options-popup"
        style={{
          position: "fixed",
          left: frame.left,
          bottom: frame.bottom,
          width: frame.width,
          maxHeight: frame.maxHeight,
        }}
        className="dropdown-glass z-[130] flex flex-col gap-0.5 overflow-y-auto rounded-lg p-1 shadow-lg outline-none [-webkit-app-region:no-drag]"
      >
        {options.map((option) => {
          const highlighted = highlightedId === option.id;
          const label = m(COMPOSER_SEND_OPTION_LABEL[option.kind]);
          const subtitle = m(COMPOSER_SEND_OPTION_SUBTITLE[option.kind]);
          return (
            <button
              key={option.id}
              ref={(node) => onItemRef(option.id, node)}
              type="button"
              role="menuitem"
              data-send-option={option.id}
              data-highlighted={highlighted ? "" : undefined}
              onPointerDown={(event) => event.preventDefault()}
              onPointerEnter={() => {
                if (mode === "click") onHighlightChange(option.id);
              }}
              onPointerLeave={() => {
                if (mode === "click" && highlightedId === option.id) {
                  onHighlightChange(null);
                }
              }}
              onClick={() => onSelect(option)}
              className={cn(
                "flex w-full cursor-pointer select-none items-center gap-2.5 rounded-sm px-2.5 py-1.5 text-left text-foreground outline-none transition-colors",
                highlighted
                  ? "bg-accent text-accent-foreground"
                  : "hover:bg-accent hover:text-accent-foreground",
              )}
            >
              <span
                className={cn(
                  "flex size-5 shrink-0 items-center justify-center",
                  highlighted ? "text-accent-foreground" : "text-muted-foreground",
                )}
              >
                <SendOptionIcon kind={option.kind} />
              </span>
              <span className="flex min-w-0 flex-1 flex-col gap-0.5">
                <span className="truncate font-medium text-sm leading-tight">{label}</span>
                <span className="truncate text-muted-foreground text-xs leading-tight">
                  {subtitle}
                </span>
              </span>
              {option.stayInThread ? (
                <PinIcon
                  className={cn(
                    "size-3.5 shrink-0",
                    highlighted ? "text-accent-foreground" : "text-muted-foreground",
                  )}
                  aria-hidden="true"
                />
              ) : null}
            </button>
          );
        })}
      </div>
    </PopupActionsProvider>,
    target,
  );
}
