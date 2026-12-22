import { msg, useGT, useMessages } from "gt-react";
import { Component, useLayoutEffect, useState, type ErrorInfo, type ReactNode } from "react";
import { createPortal } from "react-dom";
import { useStore } from "zustand";
import { AudioLines, ArrowDownToLine, XIcon } from "lucide-react";
import { dictationState, type DictationSessionView } from "../lib/dictationState";
import { dictationTargetId, isDictationElement } from "../lib/dictationTargets";
import { VoiceInputPill, VoiceWaveform } from "./chat/VoiceInputPill";
import { Button } from "./ui/button";
import { Tooltip, TooltipTrigger, TooltipPopup } from "./ui/tooltip";
import { observeResize } from "../lib/observeResize";
import type { MessageResolver } from "~/i18n/messages";
import { Spinner } from "./ui/spinner";

// Popups sit above document.body overlays (e.g. PopoverPositioner is z-[130]) and dismiss on
// outside-press; portaling indicators inside the enclosing popup keeps them visible and clickable.
const OVERLAY_HOST_SELECTOR = [
  '[data-slot="popover-popup"]',
  '[data-slot="dialog-popup"]',
  '[data-slot="alert-dialog-popup"]',
  '[data-slot="sheet-popup"]',
  '[data-slot="menu-popup"]',
  '[data-slot="combobox-popup"]',
  '[data-slot="autocomplete-popup"]',
  '[data-slot="command-dialog-popup"]',
  '[data-slot="command-overlay-popup"]',
].join(", ");

interface Field {
  element: HTMLElement;
  id: string;
  label: string | null;
  posLeft: number;
  posTop: number;
  dock: HTMLElement | null;
  host: HTMLElement | null;
}

function dictationStatus(session: DictationSessionView, resolve: MessageResolver) {
  if (session.moving) return resolve(msg("Moving dictation here"));
  if (session.phase === "processing") return resolve(msg("Transcribing…"));
  if (session.phase === "delivering") return resolve(msg("Inserting…"));
  return session.levelSupported
    ? resolve(msg("Recording"))
    : resolve(msg("Recording. This provider does not supply voice levels."));
}

const keepFocus = (event: { preventDefault(): void }) => event.preventDefault();

function SessionVoiceWaveform({ session, enabled }: { session: string; enabled: boolean }) {
  const level = useStore(dictationState, (state) =>
    enabled ? (state.audio[session]?.level ?? 0) : 0,
  );
  return <VoiceWaveform level={level} />;
}

function isIndicatorNode(node: Node): boolean {
  return (
    node instanceof Element &&
    (node.matches("[data-dictation-indicators]") ||
      node.closest("[data-dictation-indicators]") !== null)
  );
}

function isOwnDictationMutation(record: MutationRecord): boolean {
  if (record.target instanceof Element && record.target.closest("[data-dictation-indicators]")) {
    return true;
  }
  if (record.type === "childList") {
    const count = record.addedNodes.length + record.removedNodes.length;
    if (count > 0) {
      for (const node of record.addedNodes) {
        if (!isIndicatorNode(node)) return false;
      }
      for (const node of record.removedNodes) {
        if (!isIndicatorNode(node)) return false;
      }
      return true;
    }
  }
  return false;
}

function topElementIgnoringIndicators(x: number, y: number): Element | null {
  if (typeof document.elementsFromPoint === "function") {
    for (const hit of document.elementsFromPoint(x, y)) {
      if (!hit.closest("[data-dictation-indicators]")) return hit;
    }
    return null;
  }
  const hit = document.elementFromPoint(x, y);
  return hit && !hit.closest("[data-dictation-indicators]") ? hit : null;
}

// The composer gets the capsule in-app voice input uses, with the broker's provider in place of a timer.
function DockedDictation({ session, label }: { session: DictationSessionView; label: string }) {
  const gt = useGT();
  const status = dictationStatus(session, useMessages());
  const recording = session.phase === "recording" && !session.moving;
  return (
    <VoiceInputPill>
      <Tooltip>
        <TooltipTrigger
          render={
            <Button
              type="button"
              size="icon-sm-pill"
              variant="ghost"
              aria-label={gt`Cancel dictation`}
              onPointerDown={keepFocus}
              onClick={() => dictationState.getState().cancel?.(session.session)}
              className="pointer-events-auto shrink-0"
            />
          }
        >
          <XIcon />
        </TooltipTrigger>
        <TooltipPopup side="top">{gt`Cancel dictation`}</TooltipPopup>
      </Tooltip>
      <div
        role="status"
        aria-live={recording ? "off" : "polite"}
        aria-label={gt`${{ status }}: ${{ field: label }}`}
        className="flex min-w-0 flex-1 items-center gap-2 overflow-hidden pe-2.5"
      >
        {recording ? (
          <>
            <span aria-hidden className="size-2 shrink-0 rounded-full bg-destructive" />
            <span className="min-w-0 truncate text-xs text-muted-foreground">
              {session.provider}
            </span>
            {session.levelSupported ? (
              <div className="flex w-16 min-w-0 shrink grow">
                <SessionVoiceWaveform session={session.session} enabled />
              </div>
            ) : null}
          </>
        ) : (
          <>
            <Spinner aria-hidden size="sm" tone="muted" className="shrink-0" />
            <span className="min-w-0 truncate text-sm text-muted-foreground">{status}</span>
          </>
        )}
      </div>
    </VoiceInputPill>
  );
}

// A plain field only has room for the level, drawn like the in-app waveform.
function InlineDictation({ session, label }: { session: DictationSessionView; label: string }) {
  const gt = useGT();
  const status = dictationStatus(session, useMessages());
  return (
    <span
      role="status"
      aria-label={gt`${{ status }}: ${{ field: label }}`}
      className="flex h-6 w-10 items-center justify-center overflow-hidden rounded-md bg-muted/48 px-1 ring-1 ring-border ring-inset"
    >
      {session.phase === "recording" && !session.moving ? (
        <SessionVoiceWaveform session={session.session} enabled={session.levelSupported} />
      ) : (
        <Spinner aria-hidden size="sm" tone="muted" />
      )}
    </span>
  );
}

class DictationIndicatorsBoundary extends Component<
  { readonly children: ReactNode },
  { readonly failed: boolean }
> {
  override state = { failed: false };

  static getDerivedStateFromError() {
    return { failed: true };
  }

  override componentDidCatch(error: Error, info: ErrorInfo) {
    console.error("Dictation indicators failed", { error, componentStack: info.componentStack });
  }

  override render() {
    return this.state.failed ? null : this.props.children;
  }
}

export function DictationIndicators() {
  const sessions = useStore(dictationState, (state) => state.sessions);
  return sessions.length ? (
    <DictationIndicatorsBoundary>
      <ActiveDictationIndicators sessions={sessions} />
    </DictationIndicatorsBoundary>
  ) : null;
}

function ActiveDictationIndicators({ sessions }: { sessions: readonly DictationSessionView[] }) {
  const gt = useGT();
  const messages = useMessages();
  const [fields, setFields] = useState<readonly Field[]>([]);
  const count = sessions.length;
  // Loudness updates must not rebuild observers or temporarily change input padding.
  const layoutKey = JSON.stringify(sessions.map(({ targetId, canMove }) => [targetId, canMove]));
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- Observe native and registered editor bounds while dictation is active, releasing observers and field references when it ends.
  useLayoutEffect(() => {
    const destinations = JSON.parse(layoutKey) as readonly (readonly [string | null, boolean])[];
    let stopped = false;
    let frame: number | null = null;
    let needsDiscovery = false;
    let elements: HTMLElement[] = [];
    const resized = new Map<HTMLElement, () => void>();
    const noPadding = new WeakSet<HTMLElement>();
    const padding = new Map<HTMLElement, { value: string; priority: string; applied: string }>();
    let changed: MutationObserver | null = null;
    const cancelScheduled = () => {
      if (frame === null) return;
      cancelAnimationFrame(frame);
      frame = null;
    };
    const schedule = (discover: boolean) => {
      if (stopped) return;
      if (discover) needsDiscovery = true;
      if (frame !== null) return;
      frame = requestAnimationFrame(() => {
        frame = null;
        if (stopped) return;
        if (needsDiscovery) {
          needsDiscovery = false;
          refresh();
        } else {
          measure();
        }
      });
    };
    const scheduleMeasure = () => schedule(false);
    const scheduleRefresh = () => schedule(true);
    const mutateStyleQuietly = (fn: () => void) => {
      const prior = changed?.takeRecords() ?? [];
      if (prior.length > 0 && !prior.every(isOwnDictationMutation)) {
        scheduleRefresh();
      }
      fn();
      changed?.takeRecords();
    };
    const restore = (element: HTMLElement) => {
      const original = padding.get(element);
      if (!original) return;
      if (element.style.paddingInlineEnd === original.applied) {
        mutateStyleQuietly(() => {
          if (original.value)
            element.style.setProperty("padding-inline-end", original.value, original.priority);
          else element.style.removeProperty("padding-inline-end");
        });
      }
      padding.delete(element);
    };
    const measure = () => {
      if (stopped) return;
      const next: Field[] = [];
      for (const element of elements) {
        const id = dictationTargetId(element);
        const isTarget = destinations.some(([targetId]) => targetId === id);
        const visibleCount = destinations.filter(
          ([targetId, canMove]) => targetId === id || canMove,
        ).length;
        const composer = element
          .closest("[data-dictation-composer-editor]")
          ?.closest("[data-chat-composer-surface]");
        const dock = composer
          ? ([...composer.querySelectorAll<HTMLElement>("[data-dictation-composer-controls]")].find(
              (slot) => slot.parentElement?.checkVisibility(),
            ) ?? null)
          : null;
        if (
          !element.isConnected ||
          !isDictationElement(element) ||
          (!dock && !element.checkVisibility()) ||
          visibleCount === 0 ||
          (composer && !dock)
        ) {
          restore(element);
          continue;
        }
        const indicatorWidth = visibleCount * 44 - 4;
        const rect = (dock?.parentElement ?? element).getBoundingClientRect();
        let left = Math.max(0, rect.left),
          top = Math.max(0, rect.top);
        let right = Math.min(window.innerWidth, rect.right),
          bottom = Math.min(window.innerHeight, rect.bottom);
        for (let parent = (dock ?? element).parentElement; parent; parent = parent.parentElement) {
          const style = getComputedStyle(parent);
          const bounds = parent.getBoundingClientRect();
          if (/(hidden|auto|scroll|clip)/.test(style.overflowX)) {
            left = Math.max(left, bounds.left);
            right = Math.min(right, bounds.right);
          }
          if (/(hidden|auto|scroll|clip)/.test(style.overflowY)) {
            top = Math.max(top, bounds.top);
            bottom = Math.min(bottom, bounds.bottom);
          }
        }
        const minWidth = dock || isTarget ? 28 : indicatorWidth + 8;
        if (right - left < minWidth || bottom - top < 20 || (!dock && right < rect.right - 1)) {
          if (padding.has(element)) {
            noPadding.add(element);
            restore(element);
          }
          continue;
        }
        const hit = topElementIgnoringIndicators(left + 3, top + Math.min(8, (bottom - top) / 2));
        if (!dock && (!hit || !element.contains(hit))) {
          restore(element);
          continue;
        }
        if (dock) {
          restore(element);
        } else if (!padding.has(element) && !noPadding.has(element)) {
          const computed = getComputedStyle(element);
          if (computed.boxSizing === "border-box" && rect.width >= indicatorWidth + 24) {
            const applied = `${Math.max(indicatorWidth + 8, parseFloat(computed.paddingInlineEnd) || 0)}px`;
            padding.set(element, {
              value: element.style.getPropertyValue("padding-inline-end"),
              priority: element.style.getPropertyPriority("padding-inline-end"),
              applied,
            });
            mutateStyleQuietly(() => {
              element.style.paddingInlineEnd = applied;
            });
            const afterRect = element.getBoundingClientRect();
            if (
              Math.abs(afterRect.right - rect.right) > 1 ||
              Math.abs(afterRect.width - rect.width) > 1
            ) {
              noPadding.add(element);
              restore(element);
            }
          }
        }
        const rawHost = dock ? null : element.closest<HTMLElement>(OVERLAY_HOST_SELECTOR);
        const host = rawHost && getComputedStyle(rawHost).position !== "static" ? rawHost : null;
        let posLeft = 0;
        let posTop = 0;
        if (!dock) {
          const width = right - left;
          const height = bottom - top;
          const viewportLeft = Math.max(
            0,
            Math.min(
              window.innerWidth - indicatorWidth,
              Math.max(left, left + width - indicatorWidth - 4),
            ),
          );
          const viewportTop = top + Math.max(0, (Math.min(height, 32) - 24) / 2);
          if (host) {
            const hostRect = host.getBoundingClientRect();
            const scaleX = host.offsetWidth > 0 ? hostRect.width / host.offsetWidth : 1;
            const scaleY = host.offsetHeight > 0 ? hostRect.height / host.offsetHeight : 1;
            posLeft = (viewportLeft - hostRect.left) / (scaleX || 1) - host.clientLeft;
            posTop = (viewportTop - hostRect.top) / (scaleY || 1) - host.clientTop;
          } else {
            posLeft = viewportLeft;
            posTop = viewportTop;
          }
        }
        const labels =
          element instanceof HTMLInputElement || element instanceof HTMLTextAreaElement
            ? element.labels
            : null;
        next.push({
          element,
          id,
          dock,
          host,
          label:
            element.getAttribute("aria-label") ??
            labels?.[0]?.textContent?.trim() ??
            element.getAttribute("placeholder") ??
            null,
          posLeft,
          posTop,
        });
      }
      setFields((previous) =>
        previous.length === next.length &&
        previous.every((field, i) => {
          const other = next[i];
          return (
            other &&
            field.element === other.element &&
            field.id === other.id &&
            field.dock === other.dock &&
            field.host === other.host &&
            field.label === other.label &&
            field.posLeft === other.posLeft &&
            field.posTop === other.posTop
          );
        })
          ? previous
          : next,
      );
    };
    const refresh = () => {
      if (stopped) return;
      const next = [
        ...document.querySelectorAll<HTMLElement>("input, textarea, [contenteditable=true]"),
      ].filter(isDictationElement);
      for (const element of elements)
        if (!next.includes(element)) {
          resized.get(element)?.();
          resized.delete(element);
          restore(element);
        }
      for (const element of next)
        if (!elements.includes(element)) {
          resized.set(element, observeResize(element, scheduleMeasure));
        }
      elements = next;
      measure();
    };
    changed = new MutationObserver((records) => {
      if (records.every(isOwnDictationMutation)) return;
      scheduleRefresh();
    });
    refresh();
    changed.observe(document.body, {
      childList: true,
      subtree: true,
      attributes: true,
      attributeFilter: [
        "disabled",
        "readonly",
        "hidden",
        "contenteditable",
        "aria-label",
        "style",
        "class",
        "data-anchor-hidden",
        "data-open",
        "data-starting-style",
        "data-ending-style",
        "inert",
      ],
    });
    window.addEventListener("resize", scheduleMeasure);
    document.addEventListener("scroll", scheduleMeasure, true);
    document.addEventListener("transitionend", scheduleMeasure, true);
    return () => {
      stopped = true;
      cancelScheduled();
      changed?.disconnect();
      for (const unobserve of resized.values()) unobserve();
      resized.clear();
      window.removeEventListener("resize", scheduleMeasure);
      document.removeEventListener("scroll", scheduleMeasure, true);
      document.removeEventListener("transitionend", scheduleMeasure, true);
      for (const element of padding.keys()) restore(element);
      elements = [];
    };
  }, [layoutKey]);
  return fields.map((field) => {
    const label = field.label ?? messages(msg("text field"));
    const visibleSessions = sessions.filter(
      (session) => session.targetId === field.id || session.canMove,
    );
    if (
      !visibleSessions.length ||
      !field.element.isConnected ||
      (field.host && !field.host.isConnected)
    )
      return null;
    return createPortal(
      <span
        data-dictation-indicators=""
        className={
          field.dock
            ? "pointer-events-none flex shrink-0 items-center gap-1"
            : field.host
              ? "pointer-events-none absolute z-10 flex items-center gap-1 rounded-md bg-background/95"
              : "pointer-events-none fixed z-[60] flex items-center gap-1 rounded-md bg-background/95"
        }
        style={
          field.dock
            ? undefined
            : {
                left: field.posLeft,
                top: field.posTop,
              }
        }
      >
        {visibleSessions.map((session) =>
          session.targetId === field.id ? (
            field.dock ? (
              <DockedDictation key={session.session} session={session} label={label} />
            ) : (
              <InlineDictation key={session.session} session={session} label={label} />
            )
          ) : session.canMove ? (
            <Tooltip key={session.session}>
              <TooltipTrigger
                render={
                  <span className="pointer-events-auto flex w-10 items-center justify-center" />
                }
              >
                <Button
                  variant="ghost-muted"
                  size="icon-xs"
                  aria-label={
                    count > 1
                      ? gt`Move dictation here: ${{ field: label }} (${{ provider: session.provider }})`
                      : gt`Move dictation here: ${{ field: label }}`
                  }
                  onPointerDown={keepFocus}
                  onMouseDown={keepFocus}
                  onClick={() => {
                    void dictationState.getState().move?.(session.session, field.element);
                  }}
                >
                  <span className="relative flex size-5 items-center">
                    <AudioLines size={14} />
                    <ArrowDownToLine size={10} className="absolute -right-0.5 bottom-0" />
                  </span>
                </Button>
              </TooltipTrigger>
              <TooltipPopup>{gt`Move ongoing dictation here`}</TooltipPopup>
            </Tooltip>
          ) : null,
        )}
      </span>,
      field.dock ?? field.host ?? document.body,
      field.id,
    );
  });
}
