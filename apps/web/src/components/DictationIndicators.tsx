import { msg, useGT, useMessages } from "gt-react";
import {
  Component,
  useEffect,
  useLayoutEffect,
  useState,
  type ErrorInfo,
  type ReactNode,
} from "react";
import { createPortal } from "react-dom";
import { useStore } from "zustand";
import { AudioLines, ArrowDownToLine, CheckIcon, XIcon } from "lucide-react";
import { useMediaQuery } from "~/hooks/useMediaQuery";
import type { MessageResolver } from "~/i18n/messages";
import { sanitizeDisplayText } from "../lib/dictationContext";
import { dictationState, type DictationSessionView } from "../lib/dictationState";
import { dictationTargetId, isDictationElement } from "../lib/dictationTargets";
import { observeResize } from "../lib/observeResize";
import { VoiceInputPill, VoiceWaveform } from "./chat/VoiceInputPill";
import { Button } from "./ui/button";
import { Spinner } from "./ui/spinner";
import { Tooltip, TooltipPopup, TooltipTrigger } from "./ui/tooltip";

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

const MAX_BAND_BARS = 16;
const BAND_BAR_IDS = Array.from({ length: MAX_BAND_BARS }, (_, index) => `band-${index}`);
const BAND_REST_SCALE = 0.2;

interface Field {
  element: HTMLElement;
  id: string;
  label: string | null;
  posLeft: number;
  posTop: number;
  bannerLeft: number;
  bannerTop: number;
  bannerWidth: number;
  dock: HTMLElement | null;
  host: HTMLElement | null;
}

function useRetryCountdownSeconds(
  statusUpdatedAt: number,
  retryAfterMs: number | null | undefined,
  active: boolean,
): number | null {
  const hasCountdown =
    active && typeof retryAfterMs === "number" && Number.isFinite(retryAfterMs) && retryAfterMs > 0;
  const deadline = hasCountdown ? statusUpdatedAt + retryAfterMs : null;
  const [now, setNow] = useState(() => Date.now());
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- Tick retry countdown once per second while status.state === "retrying".
  useEffect(() => {
    if (deadline === null) return;
    const timer = setInterval(() => {
      const current = Date.now();
      setNow(current);
      if (current >= deadline) clearInterval(timer);
    }, 1000);
    return () => clearInterval(timer);
  }, [deadline]);
  if (deadline === null) return null;
  return Math.max(0, Math.ceil((deadline - Math.max(now, statusUpdatedAt)) / 1000));
}

function formatStatusLabel(
  session: DictationSessionView,
  resolve: MessageResolver,
  retrySeconds: number | null,
): string {
  if (session.moving) return resolve(msg("Moving dictation here"));
  if (session.phase === "delivering") return resolve(msg("Inserting…"));
  const { status } = session;
  if (status.stalled) return resolve(msg("Waiting for speech engine…"));
  if (status.state === "retrying") {
    if (status.code === "offline") {
      return retrySeconds !== null && retrySeconds > 0
        ? resolve(msg`Offline; retrying in ${{ seconds: retrySeconds }}s…`)
        : resolve(msg("Offline; retrying…"));
    }
    return retrySeconds !== null && retrySeconds > 0
      ? resolve(msg`Retrying in ${{ seconds: retrySeconds }}s…`)
      : resolve(msg("Retrying…"));
  }
  if (status.state === "error") {
    if (status.code === "mic_unavailable") return resolve(msg("Microphone unavailable"));
    if (status.code === "auth_required") return resolve(msg("Speech engine sign-in required"));
    if (status.code === "quota_exceeded") return resolve(msg("Speech engine quota exceeded"));
    if (status.code === "offline") return resolve(msg("Offline"));
    if (status.code === "network_error") return resolve(msg("Network error"));
    if (status.code === "rate_limited") return resolve(msg("Rate limited"));
    if (status.code === "service_unavailable") return resolve(msg("Speech service unavailable"));
    if (status.code === "timeout") return resolve(msg("Speech engine timed out"));
    return status.message ? sanitizeDisplayText(status.message) : resolve(msg("Dictation error"));
  }
  if (status.state === "degraded") {
    if (status.code === "mic_silent") return resolve(msg("Microphone is silent"));
    if (status.code === "offline") return resolve(msg("Offline"));
    if (status.code === "rate_limited") return resolve(msg("Rate limited"));
    return status.message
      ? sanitizeDisplayText(status.message)
      : resolve(msg("Dictation degraded"));
  }
  if (session.phase === "processing") {
    if (status.code === "uploading") return resolve(msg("Uploading…"));
    if (status.code === "formatting") return resolve(msg("Formatting…"));
    if (status.code === "queued") return resolve(msg("Queued…"));
    if (status.code === "model_loading") return resolve(msg("Loading speech model…"));
    return resolve(msg("Transcribing…"));
  }
  if (session.endRejectedNotice) return session.endRejectedNotice;
  if (status.code === "model_loading") return resolve(msg("Loading speech model…"));
  if (status.code === "mic_silent") return resolve(msg("Microphone is silent"));
  return session.visualizationSupported
    ? resolve(msg("Recording"))
    : resolve(msg("Recording. This provider does not supply voice levels."));
}

const keepFocus = (event: { preventDefault(): void }) => event.preventDefault();

function SessionBands({ bands }: { readonly bands: readonly number[] }) {
  const prefersReducedMotion = useMediaQuery("(prefers-reduced-motion: reduce)");
  const visible = bands.slice(0, MAX_BAND_BARS);
  return (
    <div
      aria-hidden
      data-dictation-visualization="bands"
      className="flex h-4 min-w-0 flex-1 items-center justify-end gap-0.5 overflow-hidden"
    >
      {visible.map((value, index) => {
        const raw = Number.isFinite(value) ? Math.max(0, Math.min(1, value)) : 0;
        const clamped = raw < 0.02 ? 0 : raw;
        const scale = prefersReducedMotion ? 0.4 : Math.max(BAND_REST_SCALE, clamped);
        return (
          <span
            key={BAND_BAR_IDS[index]}
            className="h-full w-0.5 shrink-0 origin-center rounded-full bg-foreground transition-[transform,opacity] duration-100 ease-out motion-reduce:transition-none"
            style={{
              opacity: prefersReducedMotion ? 0.35 : 0.3 + clamped * 0.55,
              transform: `scaleY(${scale})`,
            }}
          />
        );
      })}
    </div>
  );
}

function SessionVisualization({ session, enabled }: { session: string; enabled: boolean }) {
  const frame = useStore(dictationState, (state) =>
    enabled ? state.visualization[session] : undefined,
  );
  if (enabled && frame?.bands && frame.bands.length > 0) {
    return <SessionBands bands={frame.bands} />;
  }
  return (
    <div data-dictation-visualization="level" className="flex min-w-0 flex-1 items-center">
      <VoiceWaveform
        level={enabled ? (frame?.level ?? 0) : 0}
        sampleSeq={enabled ? (frame?.sampleSeq ?? 0) : 0}
      />
    </div>
  );
}

function isIndicatorNode(node: Node): boolean {
  return (
    node instanceof Element &&
    (node.matches("[data-dictation-indicators]") ||
      node.closest("[data-dictation-indicators]") !== null ||
      node.matches("[data-dictation-live-preview-banner]") ||
      node.closest("[data-dictation-live-preview-banner]") !== null ||
      node.matches("[data-dictation-anchor]") ||
      node.closest("[data-dictation-anchor]") !== null)
  );
}

function isOwnDictationMutation(record: MutationRecord): boolean {
  if (
    record.target instanceof Element &&
    (record.target.closest("[data-dictation-indicators]") ||
      record.target.closest("[data-dictation-live-preview-banner]") ||
      record.target.closest("[data-dictation-anchor]"))
  ) {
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
      if (
        !hit.closest("[data-dictation-indicators]") &&
        !hit.closest("[data-dictation-live-preview-banner]")
      ) {
        return hit;
      }
    }
    return null;
  }
  const hit = document.elementFromPoint(x, y);
  return hit &&
    !hit.closest("[data-dictation-indicators]") &&
    !hit.closest("[data-dictation-live-preview-banner]")
    ? hit
    : null;
}

// The composer gets the capsule in-app voice input uses, with the broker's provider in place of a timer.
function DockedDictation({ session, label }: { session: DictationSessionView; label: string }) {
  const gt = useGT();
  const retrySeconds = useRetryCountdownSeconds(
    session.statusUpdatedAt,
    session.status.retry_after_ms,
    session.status.state === "retrying",
  );
  const statusLabel = formatStatusLabel(session, useMessages(), retrySeconds);
  const capturingHealthy =
    session.phase === "capturing" &&
    !session.moving &&
    !session.status.stalled &&
    session.status.state === "ok" &&
    !session.endRejectedNotice;
  const isError = session.status.state === "error";
  const showSpinner =
    session.moving ||
    session.phase !== "capturing" ||
    session.status.stalled ||
    session.status.state === "retrying";

  return (
    <VoiceInputPill tone={isError ? "error" : "default"}>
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
        aria-live={capturingHealthy ? "off" : "polite"}
        aria-label={gt`${{ status: statusLabel }}: ${{ field: label }}`}
        data-dictation-stalled={session.status.stalled ? "true" : undefined}
        data-dictation-state={session.status.state}
        className="flex min-w-0 flex-1 items-center gap-2 overflow-hidden pe-2"
      >
        {capturingHealthy ? (
          <>
            <span aria-hidden className="size-2 shrink-0 rounded-full bg-destructive" />
            <span className="min-w-0 truncate text-xs text-muted-foreground">
              {session.provider}
            </span>
            {session.visualizationSupported ? (
              <div className="flex w-16 min-w-0 shrink grow">
                <SessionVisualization session={session.session} enabled />
              </div>
            ) : null}
          </>
        ) : (
          <>
            {showSpinner ? (
              <Spinner aria-hidden size="sm" tone="muted" className="shrink-0" />
            ) : null}
            <span
              className={
                isError
                  ? "min-w-0 truncate text-xs text-destructive"
                  : "min-w-0 truncate text-sm text-muted-foreground"
              }
            >
              {statusLabel}
            </span>
          </>
        )}
      </div>
      {session.phase === "capturing" && !session.moving && session.endIntentSupported ? (
        <Tooltip>
          <TooltipTrigger
            render={
              <Button
                type="button"
                size="icon-sm-pill"
                variant="ghost"
                disabled={session.ending}
                aria-label={gt`Finish dictation`}
                onPointerDown={keepFocus}
                onClick={() => {
                  void dictationState.getState().end?.(session.session);
                }}
                className="pointer-events-auto shrink-0"
              />
            }
          >
            {session.ending ? <Spinner aria-hidden size="xs" /> : <CheckIcon />}
          </TooltipTrigger>
          <TooltipPopup side="top">{gt`Finish dictation`}</TooltipPopup>
        </Tooltip>
      ) : null}
    </VoiceInputPill>
  );
}

// A plain field only has room for the level/bands, drawn like the in-app waveform.
function InlineDictation({ session, label }: { session: DictationSessionView; label: string }) {
  const gt = useGT();
  const retrySeconds = useRetryCountdownSeconds(
    session.statusUpdatedAt,
    session.status.retry_after_ms,
    session.status.state === "retrying",
  );
  const statusLabel = formatStatusLabel(session, useMessages(), retrySeconds);
  const showVisualization =
    session.phase === "capturing" &&
    !session.moving &&
    !session.status.stalled &&
    session.status.state === "ok";
  return (
    <span
      role="status"
      aria-label={gt`${{ status: statusLabel }}: ${{ field: label }}`}
      data-dictation-stalled={session.status.stalled ? "true" : undefined}
      data-dictation-state={session.status.state}
      className={
        session.status.state === "error"
          ? "flex h-6 w-10 items-center justify-center overflow-hidden rounded-md bg-destructive/10 px-1 ring-1 ring-destructive/40 ring-inset"
          : "flex h-6 w-10 items-center justify-center overflow-hidden rounded-md bg-muted/48 px-1 ring-1 ring-border ring-inset"
      }
    >
      {showVisualization ? (
        <SessionVisualization session={session.session} enabled={session.visualizationSupported} />
      ) : (
        <Spinner aria-hidden size="sm" tone="muted" />
      )}
    </span>
  );
}

function PlainFieldLivePreviewBanner({
  field,
  session,
}: {
  readonly field: Field;
  readonly session: DictationSessionView;
}) {
  const transcript = session.liveTranscript;
  if (
    session.rendersLivePreviewInline ||
    !transcript ||
    (transcript.stable.length === 0 && transcript.tentative.length === 0)
  ) {
    return null;
  }
  const stable = sanitizeDisplayText(transcript.stable);
  const tentative = sanitizeDisplayText(transcript.tentative);
  if (stable.length === 0 && tentative.length === 0) return null;

  return createPortal(
    <div
      data-dictation-live-preview-banner=""
      role="status"
      aria-live="polite"
      className={
        field.host
          ? "pointer-events-none absolute z-10 max-w-full truncate rounded-md border border-border bg-popover/95 px-2 py-1 text-xs shadow-sm select-none"
          : "pointer-events-none fixed z-[60] truncate rounded-md border border-border bg-popover/95 px-2 py-1 text-xs shadow-sm select-none"
      }
      style={{
        left: field.bannerLeft,
        top: field.bannerTop,
        maxWidth: Math.max(120, field.bannerWidth),
      }}
    >
      {stable.length > 0 ? (
        <span data-dictation-preview-stable="" className="text-foreground">
          {stable}
        </span>
      ) : null}
      {tentative.length > 0 ? (
        <span data-dictation-preview-tentative="" className="text-muted-foreground italic">
          {tentative}
        </span>
      ) : null}
    </div>,
    field.host ?? document.body,
    `${field.id}:preview:${session.session}`,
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
  const externalActive = useStore(dictationState, (state) => state.externalActive);
  return sessions.length > 0 || externalActive ? (
    <DictationIndicatorsBoundary>
      <ActiveDictationIndicators sessions={sessions} externalActive={externalActive} />
    </DictationIndicatorsBoundary>
  ) : null;
}

function ActiveDictationIndicators({
  sessions,
  externalActive,
}: {
  sessions: readonly DictationSessionView[];
  externalActive: boolean;
}) {
  const gt = useGT();
  const messages = useMessages();
  const claiming = useStore(dictationState, (state) => state.claiming);
  const [fields, setFields] = useState<readonly Field[]>([]);
  const count = sessions.length;
  const hasLocalCapturing = sessions.some((session) => session.phase === "capturing");
  const showExternalClaim = externalActive && !hasLocalCapturing;
  // Loudness updates must not rebuild observers or temporarily change input padding.
  const layoutKey = JSON.stringify({
    destinations: sessions.map(({ targetId, canMove }) => [targetId, canMove]),
    showExternalClaim,
  });
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- Observe native and registered editor bounds while dictation is active, releasing observers and field references when it ends.
  useLayoutEffect(() => {
    const { destinations, showExternalClaim: canClaimExternal } = JSON.parse(layoutKey) as {
      destinations: readonly (readonly [string | null, boolean])[];
      showExternalClaim: boolean;
    };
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
        const visibleCount =
          destinations.filter(([targetId, canMove]) => targetId === id || canMove).length +
          (canClaimExternal ? 1 : 0);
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
        let bannerLeft = 0;
        let bannerTop = 0;
        const bannerWidth = Math.max(120, right - left);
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
          const viewportBannerTop = Math.min(window.innerHeight - 28, bottom + 4);
          if (host) {
            const hostRect = host.getBoundingClientRect();
            const scaleX = host.offsetWidth > 0 ? hostRect.width / host.offsetWidth : 1;
            const scaleY = host.offsetHeight > 0 ? hostRect.height / host.offsetHeight : 1;
            posLeft = (viewportLeft - hostRect.left) / (scaleX || 1) - host.clientLeft;
            posTop = (viewportTop - hostRect.top) / (scaleY || 1) - host.clientTop;
            bannerLeft = (left - hostRect.left) / (scaleX || 1) - host.clientLeft;
            bannerTop = (viewportBannerTop - hostRect.top) / (scaleY || 1) - host.clientTop;
          } else {
            posLeft = viewportLeft;
            posTop = viewportTop;
            bannerLeft = left;
            bannerTop = viewportBannerTop;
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
          bannerLeft,
          bannerTop,
          bannerWidth,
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
            field.posTop === other.posTop &&
            field.bannerLeft === other.bannerLeft &&
            field.bannerTop === other.bannerTop &&
            field.bannerWidth === other.bannerWidth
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

  return fields.flatMap((field) => {
    const label = field.label ?? messages(msg("text field"));
    const visibleSessions = sessions.filter(
      (session) => session.targetId === field.id || session.canMove,
    );
    if (
      (!visibleSessions.length && !showExternalClaim) ||
      !field.element.isConnected ||
      (field.host && !field.host.isConnected)
    ) {
      return [];
    }
    const targetSessions = visibleSessions.filter((session) => session.targetId === field.id);
    const portals: ReactNode[] = [
      createPortal(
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
          {showExternalClaim ? (
            field.dock ? (
              <Button
                type="button"
                variant="outline"
                size="xs-pill"
                disabled={claiming}
                data-dictation-claim=""
                aria-label={gt`Move dictation here: ${{ field: label }}`}
                onPointerDown={keepFocus}
                onMouseDown={keepFocus}
                onClick={() => {
                  void dictationState.getState().claim?.(field.element);
                }}
                className="pointer-events-auto"
              >
                <AudioLines size={13} />
                <span>{gt`Move dictation here`}</span>
              </Button>
            ) : (
              <Tooltip>
                <TooltipTrigger
                  render={
                    <span className="pointer-events-auto flex w-10 items-center justify-center" />
                  }
                >
                  <Button
                    variant="ghost-muted"
                    size="icon-xs"
                    disabled={claiming}
                    data-dictation-claim=""
                    aria-label={gt`Move dictation here: ${{ field: label }}`}
                    onPointerDown={keepFocus}
                    onMouseDown={keepFocus}
                    onClick={() => {
                      void dictationState.getState().claim?.(field.element);
                    }}
                  >
                    <span className="relative flex size-5 items-center">
                      <AudioLines size={14} />
                      <ArrowDownToLine size={10} className="absolute -right-0.5 bottom-0" />
                    </span>
                  </Button>
                </TooltipTrigger>
                <TooltipPopup>{gt`Move dictation here`}</TooltipPopup>
              </Tooltip>
            )
          ) : null}
        </span>,
        field.dock ?? field.host ?? document.body,
        field.id,
      ),
    ];

    if (!field.dock) {
      for (const session of targetSessions) {
        const banner = (
          <PlainFieldLivePreviewBanner
            key={`${field.id}:banner:${session.session}`}
            field={field}
            session={session}
          />
        );
        portals.push(banner);
      }
    }

    return portals;
  });
}
