import type {
  DesktopDictationBridge,
  DesktopDictationContext,
  DesktopDictationEndReply,
  DesktopDictationLiveTranscript,
  DesktopDictationLiveTranscriptEdit,
  DesktopDictationSessionSnapshot,
  DesktopDictationSessionStatus,
  DesktopDictationVisualizationFrame,
} from "@t3tools/contracts/ipc";
import { DictationSessionTargets } from "@t3tools/shared/dictationSessionTargets";
import { getMessages, msg } from "gt-react";
import { flushSync } from "react-dom";
import { toastManager } from "../components/ui/toast";
import { readDomInputContext, sanitizeDisplayText } from "./dictationContext";
import {
  dictationState,
  type DictationDeliveryOutcome,
  type DictationSessionView,
  type DictationVisualizationView,
} from "./dictationState";

export const CONTEXT_DEBOUNCE_MS = 300;
export const LIVE_EDIT_DEBOUNCE_MS = 150;
const END_REJECTED_NOTICE_MS = 3000;

export type DictationTargetDisposeReason =
  | "completed"
  | "moved"
  | "cancelled"
  | "timeout"
  | "teardown";

export type DictationLiveTranscriptUserEdit = DesktopDictationLiveTranscriptEdit;

export type DictationLiveTranscriptUpdate = DesktopDictationLiveTranscript;

export interface DictationApplyOptions {
  readonly acked_edit_revision?: number | null;
}

export interface DictationTarget {
  apply(text: string, submit: boolean, options?: DictationApplyOptions): boolean;
  dispose(reason?: DictationTargetDisposeReason): void;
  failureReason?(): string | null;
  readContext?(): DesktopDictationContext | null;
  subscribeContext?(onChange: () => void): () => void;
  setLivePreview?(preview: DictationLiveTranscriptUpdate | null): void;
  initLiveEditRevision?(lastEditRevision: number): void;
  subscribeLiveTranscriptEdit?(onEdit: (edit: DictationLiveTranscriptUserEdit) => void): () => void;
  readonly rendersLivePreviewInline?: boolean;
}

const editors = new WeakMap<Element, { capture: () => DictationTarget | null; id: string }>();
const inputIds = new WeakMap<Element, string>();
let nextInputId = 0;

export function dictationTargetId(element: Element): string {
  const registered = editors.get(element);
  if (registered) return registered.id;
  let id = inputIds.get(element);
  if (!id) {
    id = `input-${++nextInputId}`;
    inputIds.set(element, id);
  }
  return id;
}

export function isDictationElement(element: Element): boolean {
  if (editors.has(element)) return element.getAttribute("contenteditable") !== "false";
  return (
    (element instanceof HTMLTextAreaElement ||
      (element instanceof HTMLInputElement &&
        ["text", "search", "url", "tel"].includes(element.type))) &&
    !element.disabled &&
    !element.readOnly
  );
}

export function registerDictationEditor(
  element: Element,
  capture: () => DictationTarget | null,
  id?: string,
) {
  editors.set(element, { capture, id: id ?? dictationTargetId(element) });
  return () => {
    editors.delete(element);
  };
}

export function captureDictationTarget(document: Document): DictationTarget | null {
  const focused = document.activeElement;
  if (!focused) return null;
  return captureDictationElement(focused);
}

function captureDictationElement(focused: Element): DictationTarget | null {
  const editor = editors.get(focused);
  if (editor) return editor.capture();
  if (!(focused instanceof HTMLInputElement || focused instanceof HTMLTextAreaElement)) return null;
  let element: HTMLInputElement | HTMLTextAreaElement | null = focused;
  if (
    element.disabled ||
    element.readOnly ||
    (element instanceof HTMLInputElement &&
      !["text", "search", "url", "tel"].includes(element.type))
  )
    return null;
  const start = element.selectionStart;
  const end = element.selectionEnd;
  if (start === null || end === null) return null;
  const original = element.value;
  let disposed = false;
  let failure: string | null = null;
  return {
    readContext() {
      if (disposed || !element) return null;
      return readDomInputContext(element);
    },
    subscribeContext(onChange) {
      const targetEl = element;
      if (disposed || !targetEl) return () => {};
      const events = ["input", "keyup", "mouseup", "select"] as const;
      for (const name of events) targetEl.addEventListener(name, onChange);
      return () => {
        for (const name of events) targetEl.removeEventListener(name, onChange);
      };
    },
    apply(text, submit) {
      const input = element;
      failure =
        disposed || !input
          ? "The captured text input was disposed before delivery."
          : !input.isConnected
            ? "The original text input was removed from the page."
            : input.disabled || input.readOnly
              ? "The original text input is now disabled or read-only."
              : input.value !== original
                ? "The original text input changed after dictation started."
                : null;
      if (failure || !input) return false;
      // RFC §5.4.4: empty text with submit=true submits existing value without deleting selection.
      if (text.length > 0) {
        const value = original.slice(0, start) + text + original.slice(end);
        const prototype =
          input instanceof HTMLInputElement
            ? HTMLInputElement.prototype
            : HTMLTextAreaElement.prototype;
        Object.getOwnPropertyDescriptor(prototype, "value")!.set!.call(input, value);
        input.setSelectionRange(start + text.length, start + text.length);
        flushSync(() =>
          input.dispatchEvent(
            new InputEvent("input", { bubbles: true, inputType: "insertText", data: text }),
          ),
        );
      }
      if (submit && input.form) input.form.requestSubmit();
      return true;
    },
    failureReason: () => failure,
    dispose() {
      disposed = true;
      element = null;
    },
  };
}

interface Session {
  session: string;
  provider: string;
  features: readonly string[];
  target: DictationTarget | null;
  targetId: string | null;
  previous: DictationTarget | null;
  previousId: string | null;
  owned: boolean;
  revision: number;
  moveRevision: number | null;
  canMove: boolean;
  moving: boolean;
  ending: boolean;
  endRejectedNotice: string | null;
  endRejectedTimer: ReturnType<typeof setTimeout> | null;
  phase: "capturing" | "processing" | "delivering";
  status: DesktopDictationSessionStatus;
  statusUpdatedAt: number;
  liveTranscript: DesktopDictationLiveTranscript | null;
  lastEditRevision: number;
  lastSentContextJson: string | null;
  contextTarget: DictationTarget | null;
  contextUnsubscribe: (() => void) | null;
  contextDebounceTimer: ReturnType<typeof setTimeout> | null;
  liveEditTarget: DictationTarget | null;
  liveEditUnsubscribe: (() => void) | null;
  liveEditDebounceTimer: ReturnType<typeof setTimeout> | null;
  pendingLiveEdit: DesktopDictationLiveTranscriptEdit | null;
  endReason: DictationTargetDisposeReason;
  previousEndReason: DictationTargetDisposeReason;
}

function stopContextSync(entry: Session) {
  if (entry.contextDebounceTimer !== null) {
    clearTimeout(entry.contextDebounceTimer);
    entry.contextDebounceTimer = null;
  }
  if (entry.contextUnsubscribe) {
    entry.contextUnsubscribe();
    entry.contextUnsubscribe = null;
  }
  entry.contextTarget = null;
}

function stopLiveEditSync(entry: Session) {
  if (entry.liveEditDebounceTimer !== null) {
    clearTimeout(entry.liveEditDebounceTimer);
    entry.liveEditDebounceTimer = null;
  }
  entry.pendingLiveEdit = null;
  if (entry.liveEditUnsubscribe) {
    entry.liveEditUnsubscribe();
    entry.liveEditUnsubscribe = null;
  }
  entry.liveEditTarget = null;
}

function clearEndRejectedNotice(entry: Session) {
  if (entry.endRejectedTimer !== null) {
    clearTimeout(entry.endRejectedTimer);
    entry.endRejectedTimer = null;
  }
  entry.endRejectedNotice = null;
}

function releaseTargets(
  entry: Session,
  targetReason: DictationTargetDisposeReason,
  previousReason: DictationTargetDisposeReason = targetReason,
) {
  stopContextSync(entry);
  stopLiveEditSync(entry);
  clearEndRejectedNotice(entry);
  const target = entry.target;
  const previous = entry.previous;
  entry.target = null;
  entry.previous = null;
  entry.targetId = null;
  entry.previousId = null;
  entry.liveTranscript = null;
  try {
    target?.setLivePreview?.(null);
    target?.dispose(targetReason);
  } finally {
    if (previous && previous !== target) {
      previous.setLivePreview?.(null);
      previous.dispose(previousReason);
    }
  }
}

function defaultStatus(
  phase: "capturing" | "processing" = "capturing",
): DesktopDictationSessionStatus {
  return { phase, state: "ok", stalled: false };
}

function toSessionView(entry: Session): DictationSessionView {
  return {
    session: entry.session,
    provider: entry.provider,
    features: entry.features,
    targetId: entry.targetId,
    owned: entry.owned,
    canMove: entry.canMove && !entry.moving,
    moving: entry.moving,
    ending: entry.ending,
    endRejectedNotice: entry.endRejectedNotice,
    phase: entry.phase,
    status: entry.status,
    statusUpdatedAt: entry.statusUpdatedAt,
    liveTranscript: entry.liveTranscript,
    rendersLivePreviewInline: Boolean(entry.target?.rendersLivePreviewInline),
    visualizationSupported: entry.features.includes("visualization"),
    endIntentSupported: entry.features.includes("end_intent"),
  };
}

export function startDictationTargets() {
  const bridge: DesktopDictationBridge | undefined = window.desktopBridge?.dictation;
  if (!bridge) return () => {};

  const canSendContextForSession = (features: readonly string[]) =>
    dictationState.getState().consumerFeatures.includes("context") || features.includes("context");

  const canSendLiveEditForSession = (features: readonly string[]) =>
    dictationState.getState().consumerFeatures.includes("live_transcript_edit") ||
    features.includes("live_transcript_edit");

  const shouldReadInitialContext = () => {
    const state = dictationState.getState();
    return !state.connected || state.consumerFeatures.includes("context");
  };

  const publish = () =>
    dictationState.setState((state) => {
      let visualization = state.visualization;
      for (const session of Object.keys(state.visualization)) {
        const entry = sessions.get(session);
        if (!entry || entry.phase !== "capturing") {
          if (visualization === state.visualization) visualization = { ...state.visualization };
          delete (visualization as Record<string, DictationVisualizationView>)[session];
        }
      }
      return {
        sessions: [...sessions].map(([, entry]) => toSessionView(entry)),
        visualization,
      };
    });

  const publishVisualization = (session: string, frame: DesktopDictationVisualizationFrame) =>
    dictationState.setState((state) => {
      const previous = state.visualization[session];
      return {
        visualization: {
          ...state.visualization,
          [session]: {
            level: frame.level,
            bands: frame.bands ? [...frame.bands] : null,
            sampleSeq: (previous?.sampleSeq ?? 0) + 1,
          },
        },
      };
    });

  const deliveryWaiters = new Map<string, Set<(outcome: DictationDeliveryOutcome) => void>>();
  const resolveDeliveryWaiters = (session: string, outcome: DictationDeliveryOutcome) => {
    const waiters = deliveryWaiters.get(session);
    if (!waiters) return;
    deliveryWaiters.delete(session);
    for (const resolve of waiters) resolve(outcome);
  };
  const waitForDelivery = (session: string): Promise<DictationDeliveryOutcome> => {
    if (!sessions.get(session)) return Promise.resolve("aborted");
    return new Promise<DictationDeliveryOutcome>((resolve) => {
      let waiters = deliveryWaiters.get(session);
      if (!waiters) {
        waiters = new Set();
        deliveryWaiters.set(session, waiters);
      }
      waiters.add(resolve);
    });
  };

  const sessions = new DictationSessionTargets<Session>((entry, timedOut) => {
    resolveDeliveryWaiters(entry.session, "aborted");
    releaseTargets(
      entry,
      timedOut ? "timeout" : entry.endReason,
      timedOut ? "timeout" : entry.previousEndReason,
    );
    publish();
  });

  const createEntry = (
    session: string,
    provider = "Dictation",
    features: readonly string[] = [],
  ): Session => ({
    session,
    provider,
    features: [...features],
    target: null,
    targetId: null,
    previous: null,
    previousId: null,
    owned: false,
    revision: 0,
    moveRevision: null,
    canMove: false,
    moving: false,
    ending: false,
    endRejectedNotice: null,
    endRejectedTimer: null,
    phase: "capturing",
    status: defaultStatus("capturing"),
    statusUpdatedAt: Date.now(),
    liveTranscript: null,
    lastEditRevision: 0,
    lastSentContextJson: null,
    contextTarget: null,
    contextUnsubscribe: null,
    contextDebounceTimer: null,
    liveEditTarget: null,
    liveEditUnsubscribe: null,
    liveEditDebounceTimer: null,
    pendingLiveEdit: null,
    endReason: "cancelled",
    previousEndReason: "cancelled",
  });

  const syncContextSubscription = (entry: Session) => {
    const shouldSubscribe =
      entry.owned &&
      entry.target !== null &&
      Boolean(entry.target.subscribeContext) &&
      canSendContextForSession(entry.features) &&
      (entry.phase === "capturing" || entry.phase === "processing");
    if (!shouldSubscribe) {
      stopContextSync(entry);
      return;
    }
    if (entry.contextUnsubscribe && entry.contextTarget === entry.target) {
      return;
    }
    stopContextSync(entry);
    entry.contextTarget = entry.target;
    entry.contextUnsubscribe = entry.target!.subscribeContext!(() => {
      if (entry.contextDebounceTimer !== null) {
        clearTimeout(entry.contextDebounceTimer);
      }
      entry.contextDebounceTimer = setTimeout(() => {
        entry.contextDebounceTimer = null;
        if (
          sessions.get(entry.session) !== entry ||
          !entry.owned ||
          !entry.target ||
          (entry.phase !== "capturing" && entry.phase !== "processing")
        ) {
          return;
        }
        const nextContext = entry.target.readContext?.() ?? null;
        const serialized = JSON.stringify(nextContext);
        if (serialized === entry.lastSentContextJson) return;
        entry.lastSentContextJson = serialized;
        void bridge.updateContext(entry.session, nextContext).catch(() => {});
      }, CONTEXT_DEBOUNCE_MS);
    });
  };

  const flushPendingLiveEdit = async (entry: Session): Promise<void> => {
    if (entry.liveEditDebounceTimer !== null) {
      clearTimeout(entry.liveEditDebounceTimer);
      entry.liveEditDebounceTimer = null;
    }
    const pending = entry.pendingLiveEdit;
    entry.pendingLiveEdit = null;
    if (
      !pending ||
      sessions.get(entry.session) !== entry ||
      !entry.owned ||
      !canSendLiveEditForSession(entry.features) ||
      (entry.phase !== "capturing" && entry.phase !== "processing")
    ) {
      return;
    }
    try {
      await bridge.liveTranscriptEdit(entry.session, pending);
    } catch {
      // Best-effort live edit sync; late edits may race with session end/delivery.
    }
  };

  const syncLiveEditSubscription = (entry: Session) => {
    const shouldSubscribe =
      entry.owned &&
      entry.target !== null &&
      Boolean(entry.target.subscribeLiveTranscriptEdit) &&
      canSendLiveEditForSession(entry.features) &&
      (entry.phase === "capturing" || entry.phase === "processing");
    if (!shouldSubscribe) {
      stopLiveEditSync(entry);
      return;
    }
    if (entry.liveEditUnsubscribe && entry.liveEditTarget === entry.target) {
      return;
    }
    stopLiveEditSync(entry);
    entry.liveEditTarget = entry.target;
    entry.liveEditUnsubscribe = entry.target!.subscribeLiveTranscriptEdit!((edit) => {
      if (edit.edit_revision > entry.lastEditRevision) {
        entry.lastEditRevision = edit.edit_revision;
      }
      entry.pendingLiveEdit = edit;
      if (entry.liveEditDebounceTimer !== null) {
        clearTimeout(entry.liveEditDebounceTimer);
      }
      entry.liveEditDebounceTimer = setTimeout(() => {
        entry.liveEditDebounceTimer = null;
        void flushPendingLiveEdit(entry);
      }, LIVE_EDIT_DEBOUNCE_MS);
    });
  };

  const syncTargetSubscriptions = (entry: Session) => {
    syncContextSubscription(entry);
    syncLiveEditSubscription(entry);
  };

  const applyLiveTranscript = (
    entry: Session,
    transcript: DictationLiveTranscriptUpdate | null,
  ) => {
    if (transcript === null) {
      entry.liveTranscript = null;
      entry.target?.setLivePreview?.(null);
      return;
    }
    if (entry.liveTranscript && transcript.revision <= entry.liveTranscript.revision) {
      return;
    }
    entry.liveTranscript = transcript;
    entry.target?.setLivePreview?.(transcript);
  };

  const applySnapshot = (
    entry: Session,
    snapshot: DesktopDictationSessionSnapshot,
    sentContext: DesktopDictationContext | null,
  ) => {
    entry.provider = snapshot.provider;
    entry.features = [...snapshot.features];
    entry.owned = true;
    entry.status = snapshot.status;
    entry.statusUpdatedAt = Date.now();
    entry.phase = snapshot.status.phase === "processing" ? "processing" : "capturing";
    entry.canMove = entry.phase === "capturing";
    entry.lastSentContextJson = JSON.stringify(sentContext);
    if (
      typeof snapshot.last_edit_revision === "number" &&
      Number.isSafeInteger(snapshot.last_edit_revision) &&
      snapshot.last_edit_revision >= 0
    ) {
      entry.lastEditRevision = Math.max(entry.lastEditRevision, snapshot.last_edit_revision);
      entry.target?.initLiveEditRevision?.(entry.lastEditRevision);
    }
    if (snapshot.latest_transcript) {
      applyLiveTranscript(entry, snapshot.latest_transcript);
    }
    syncTargetSubscriptions(entry);
  };

  const commitMove = async (
    session: string,
    entry: Session,
    contextForMove: DesktopDictationContext | null,
  ) => {
    try {
      const revision = await bridge.move(
        session,
        canSendContextForSession(entry.features) ? contextForMove : undefined,
      );
      if (sessions.get(session) !== entry || !entry.moving) return false;
      if (entry.revision <= revision) {
        entry.revision = revision;
        entry.owned = true;
      }
      if (!entry.owned) releaseTargets(entry, "cancelled", "moved");
      resolveDeliveryWaiters(session, "aborted");
      const previous = entry.previous;
      entry.previous = null;
      entry.previousId = null;
      previous?.setLivePreview?.(null);
      previous?.dispose("moved");
      entry.moving = false;
      entry.moveRevision = null;
      entry.lastSentContextJson = JSON.stringify(contextForMove);
      if (entry.lastEditRevision > 0) {
        entry.target?.initLiveEditRevision?.(entry.lastEditRevision);
      }
      if (entry.liveTranscript && entry.target) {
        entry.target.setLivePreview?.(entry.liveTranscript);
      }
      syncTargetSubscriptions(entry);
      publish();
      return entry.owned;
    } catch (error) {
      if (sessions.get(session) !== entry || !entry.moving) return false;
      const candidate = entry.target;
      if (!entry.owned) {
        entry.previous?.setLivePreview?.(null);
        entry.previous?.dispose("moved");
      }
      entry.target = entry.owned ? entry.previous : null;
      entry.targetId = entry.owned ? entry.previousId : null;
      entry.previous = null;
      entry.previousId = null;
      candidate?.setLivePreview?.(null);
      candidate?.dispose("cancelled");
      entry.moving = false;
      entry.moveRevision = null;
      if (entry.liveTranscript && entry.target) {
        entry.target.setLivePreview?.(entry.liveTranscript);
      }
      syncTargetSubscriptions(entry);
      publish();
      console.error("Could not move dictation", { session, error });
      void getMessages().then((m) =>
        toastManager.add({
          type: "error",
          title: m(msg("Could not move dictation")),
          description: m(
            msg("The session may already be finishing. Try again while dictation is active."),
          ),
        }),
      );
      return false;
    }
  };

  const start = async (element?: Element): Promise<boolean> => {
    const targetEl = element ?? document.activeElement;
    if (!targetEl) return false;
    const target = captureDictationElement(targetEl);
    if (!target) return false;
    const context = shouldReadInitialContext() ? (target.readContext?.() ?? null) : null;
    try {
      const result = await bridge.start(context);
      if (!result.ok) {
        target.dispose("cancelled");
        void getMessages().then((m) => {
          const description =
            result.code === "other_dictation_active"
              ? m(msg("Another dictation is already active."))
              : result.code === "provider_unavailable"
                ? m(msg("No speech engine is available right now."))
                : result.code === "not_focused"
                  ? m(msg("Focus this window before starting dictation."))
                  : sanitizeDisplayText(result.message) || m(msg("Could not start dictation."));
          toastManager.add({
            type: "error",
            title: m(msg("Could not start dictation")),
            description,
          });
        });
        return false;
      }
      const existing = sessions.get(result.snapshot.session);
      const entry =
        existing ??
        createEntry(result.snapshot.session, result.snapshot.provider, result.snapshot.features);
      entry.target = target;
      entry.targetId = dictationTargetId(targetEl);
      if (!existing) sessions.set(result.snapshot.session, entry);
      applySnapshot(entry, result.snapshot, context);
      dictationState.setState({ externalActive: false });
      publish();
      return true;
    } catch {
      target.dispose("cancelled");
      return false;
    }
  };

  const claim = async (element: Element): Promise<boolean> => {
    if (dictationState.getState().claiming) return false;
    // RFC §6.3: capture local insertion target BEFORE sending claim.
    const target = captureDictationElement(element);
    if (!target) return false;
    const context = shouldReadInitialContext() ? (target.readContext?.() ?? null) : null;
    dictationState.setState({ claiming: true });
    try {
      const result = await bridge.claim(context);
      if (!result.ok) {
        target.dispose("cancelled");
        if (result.code === "claim_unavailable") {
          dictationState.setState({ externalActive: false });
        }
        void getMessages().then((m) =>
          toastManager.add({
            type: "error",
            title: m(msg("Could not move dictation")),
            description:
              result.code === "claim_unavailable"
                ? m(msg("No active dictation is available to move here."))
                : sanitizeDisplayText(result.message) ||
                  m(
                    msg(
                      "The session may already be finishing. Try again while dictation is active.",
                    ),
                  ),
          }),
        );
        return false;
      }
      const existing = sessions.get(result.snapshot.session);
      const entry =
        existing ??
        createEntry(result.snapshot.session, result.snapshot.provider, result.snapshot.features);
      entry.target = target;
      entry.targetId = dictationTargetId(element);
      if (!existing) sessions.set(result.snapshot.session, entry);
      applySnapshot(entry, result.snapshot, context);
      dictationState.setState({ externalActive: false });
      publish();
      return true;
    } catch {
      target.dispose("cancelled");
      return false;
    } finally {
      dictationState.setState({ claiming: false });
    }
  };

  const move = (session: string, element: Element): Promise<boolean> => {
    const entry = sessions.get(session);
    if (!entry || !entry.canMove || entry.moving) return Promise.resolve(false);
    const target = captureDictationElement(element);
    if (!target) return Promise.resolve(false);
    const context = canSendContextForSession(entry.features)
      ? (target.readContext?.() ?? null)
      : null;
    stopContextSync(entry);
    stopLiveEditSync(entry);
    entry.previous = entry.target;
    entry.previousId = entry.targetId;
    entry.previous?.setLivePreview?.(null);
    entry.target = target;
    entry.targetId = dictationTargetId(element);
    if (entry.lastEditRevision > 0) target.initLiveEditRevision?.(entry.lastEditRevision);
    if (entry.liveTranscript) target.setLivePreview?.(entry.liveTranscript);
    entry.moving = true;
    entry.moveRevision = entry.revision;
    publish();
    return commitMove(session, entry, context);
  };

  const end = async (session: string): Promise<DesktopDictationEndReply> => {
    const entry = sessions.get(session);
    if (!entry || entry.phase !== "capturing" || !entry.features.includes("end_intent")) {
      return { accepted: false, code: "invalid_state" };
    }
    if (entry.ending) {
      return { accepted: false, code: "busy" };
    }
    clearEndRejectedNotice(entry);
    entry.ending = true;
    publish();
    try {
      await flushPendingLiveEdit(entry);
      if (sessions.get(session) !== entry || entry.phase !== "capturing") {
        if (sessions.get(session) === entry) {
          entry.ending = false;
          publish();
        }
        return { accepted: false, code: "invalid_state" };
      }
      const reply = await bridge.end(session);
      if (sessions.get(session) !== entry) return reply;
      entry.ending = false;
      if (reply.accepted) {
        // Non-optimistic (RFC §6.4): transition only after Broker accepts end.
        if (entry.phase === "capturing") {
          entry.phase = "processing";
          entry.canMove = false;
          entry.status = { ...entry.status, phase: "processing" };
          entry.statusUpdatedAt = Date.now();
        }
        clearEndRejectedNotice(entry);
        publish();
      } else {
        // Stay in capturing and show brief feedback on rejection (e.g. user_continuing).
        const messages = await getMessages();
        const notice =
          reply.code === "user_continuing"
            ? messages(msg("Dictation is still active"))
            : reply.code === "busy"
              ? messages(msg("Speech engine is busy"))
              : reply.code === "policy"
                ? messages(msg("Cannot stop dictation here"))
                : reply.code === "timeout"
                  ? messages(msg("Speech engine did not respond"))
                  : reply.message
                    ? sanitizeDisplayText(reply.message)
                    : messages(msg("Could not finish dictation"));
        if (sessions.get(session) === entry) {
          entry.endRejectedNotice = notice;
          entry.endRejectedTimer = setTimeout(() => {
            entry.endRejectedTimer = null;
            if (sessions.get(session) === entry) {
              entry.endRejectedNotice = null;
              publish();
            }
          }, END_REJECTED_NOTICE_MS);
          publish();
        }
      }
      return reply;
    } catch (error) {
      if (sessions.get(session) === entry) {
        entry.ending = false;
        publish();
      }
      return {
        accepted: false,
        code: "error",
        message: error instanceof Error ? error.message : String(error),
      };
    }
  };

  const cancel = (session: string) => {
    bridge.cancel(session).catch((error: unknown) => {
      console.error("Could not cancel dictation", { session, error });
      void getMessages().then((m) =>
        toastManager.add({
          type: "error",
          title: m(msg("Could not cancel dictation")),
          description: m(msg("The session may already be finishing.")),
        }),
      );
    });
  };

  dictationState.setState({ start, claim, move, end, waitForDelivery, cancel });

  const unsubscribe = bridge.onEvent(async (event) => {
    if (event.kind === "connection") {
      dictationState.setState({
        connected: event.connected,
        consumerFeatures: [...event.features],
      });
      for (const [, entry] of sessions) {
        syncTargetSubscriptions(entry);
      }
      return;
    }

    if (event.kind === "external_active") {
      dictationState.setState({ externalActive: event.active });
      return;
    }

    if (event.kind === "active_cleared") {
      dictationState.setState({ externalActive: false });
      return;
    }

    if (event.kind === "disconnected") {
      // Discard all active session previews cleanly without committing.
      for (const [, entry] of sessions) {
        entry.endReason = "cancelled";
        entry.previousEndReason = "cancelled";
      }
      sessions.clear();
      dictationState.setState({
        connected: false,
        consumerFeatures: [],
        externalActive: false,
        claiming: false,
        sessions: [],
        visualization: {},
      });
      return;
    }

    if (event.kind === "offer") {
      const focused = document.activeElement;
      const target = captureDictationTarget(document);
      if (!target || !focused) {
        void bridge.decline(event.session).catch(() => {});
        return;
      }
      const context = canSendContextForSession(event.features)
        ? (target.readContext?.() ?? null)
        : null;
      const entry = createEntry(event.session, event.provider, event.features);
      entry.target = target;
      entry.targetId = dictationTargetId(focused);
      entry.owned = true;
      sessions.set(event.session, entry);
      publish();
      try {
        const result = await bridge.accept(event.session, context);
        if (!result.ok) {
          const current = sessions.get(event.session);
          if (current) {
            current.endReason = "cancelled";
            current.previousEndReason = "cancelled";
            sessions.delete(event.session);
          }
          return;
        }
        const current = sessions.get(event.session);
        if (current) {
          applySnapshot(current, result.snapshot, context);
          publish();
        }
      } catch {
        const current = sessions.get(event.session);
        if (current) {
          current.endReason = "cancelled";
          current.previousEndReason = "cancelled";
          sessions.delete(event.session);
        }
      }
      return;
    }

    if (event.kind === "active") {
      let entry = sessions.get(event.session);
      if (!entry) {
        entry = createEntry(event.session, event.provider, event.features);
        sessions.set(event.session, entry);
      }
      if (event.revision < entry.revision) return;
      entry.revision = event.revision;
      entry.owned = event.owned;
      entry.provider = event.provider;
      entry.features = [...event.features];
      entry.canMove = event.canMove;
      entry.phase = event.phase;
      entry.status = event.status;
      entry.statusUpdatedAt = Date.now();
      if (event.phase !== "capturing") {
        entry.ending = false;
        clearEndRejectedNotice(entry);
      }
      if (
        typeof event.lastEditRevision === "number" &&
        Number.isSafeInteger(event.lastEditRevision) &&
        event.lastEditRevision >= 0
      ) {
        entry.lastEditRevision = Math.max(entry.lastEditRevision, event.lastEditRevision);
        entry.target?.initLiveEditRevision?.(entry.lastEditRevision);
      }
      if (event.latestTranscript) {
        applyLiveTranscript(entry, event.latestTranscript);
      }
      if (!event.owned && !entry.moving) {
        releaseTargets(entry, "moved");
      }
      if (
        entry.moving &&
        !event.canMove &&
        (!event.owned || event.revision === entry.moveRevision)
      ) {
        const candidate = entry.target;
        if (!event.owned) {
          entry.previous?.setLivePreview?.(null);
          entry.previous?.dispose("moved");
        }
        entry.target = entry.owned ? entry.previous : null;
        entry.targetId = entry.owned ? entry.previousId : null;
        entry.previous = null;
        entry.previousId = null;
        candidate?.setLivePreview?.(null);
        candidate?.dispose("cancelled");
        entry.moving = false;
        entry.moveRevision = null;
        if (entry.liveTranscript && entry.target) {
          entry.target.setLivePreview?.(entry.liveTranscript);
        }
      }
      syncTargetSubscriptions(entry);
      publish();
      return;
    }

    if (event.kind === "visualization") {
      const entry = sessions.get(event.session);
      if (!entry || entry.phase !== "capturing") return;
      publishVisualization(event.session, event.frame);
      return;
    }

    if (event.kind === "live_transcript") {
      const entry = sessions.get(event.session);
      if (!entry || (entry.phase !== "capturing" && entry.phase !== "processing")) return;
      applyLiveTranscript(entry, event.transcript);
      publish();
      return;
    }

    if (event.kind === "status") {
      const entry = sessions.get(event.session);
      if (!entry || (entry.phase !== "capturing" && entry.phase !== "processing")) return;
      if (entry.phase === "processing" && event.status.phase === "capturing") return;
      entry.status = event.status;
      entry.statusUpdatedAt = Date.now();
      if (event.status.phase === "processing" && entry.phase === "capturing") {
        entry.phase = "processing";
        entry.canMove = false;
        entry.ending = false;
        clearEndRejectedNotice(entry);
      }
      publish();
      return;
    }

    if (event.kind === "transcript") {
      const entry = sessions.get(event.session);
      let applied = false;
      let error: string | null = null;
      try {
        if (entry) {
          stopContextSync(entry);
          stopLiveEditSync(entry);
          // Clear session-level liveTranscript without calling target.setLivePreview(null) first so
          // inline editable targets can merge local live edits and commit in one atomic transaction.
          entry.liveTranscript = null;
        }
        const ackedEditRevision = event.transcript.acked_edit_revision;
        applied =
          ackedEditRevision !== undefined
            ? (entry?.target?.apply(event.transcript.text, event.transcript.submit, {
                acked_edit_revision: ackedEditRevision,
              }) ?? false)
            : (entry?.target?.apply(event.transcript.text, event.transcript.submit) ?? false);
        if (!applied) {
          error = !entry
            ? "The renderer no longer has this dictation session."
            : !entry.target
              ? "No captured input exists for this dictation session."
              : (entry.target.failureReason?.() ?? "The captured input rejected the transcript.");
        }
      } catch (cause) {
        error = cause instanceof Error ? cause.message : "Transcript insertion failed.";
      } finally {
        if (!applied && entry) {
          console.error("Dictation delivery failed", { session: event.session, error });
        }
        if (entry) {
          resolveDeliveryWaiters(
            event.session,
            applied ? (event.transcript.submit ? "submitted" : "delivered") : "aborted",
          );
          entry.endReason = "completed";
          entry.previousEndReason = "moved";
        }
        sessions.delete(event.session);
        try {
          await bridge.ack(event.session, applied, error);
        } catch {
          /* The broker may have cancelled or disconnected during delivery. */
        }
      }
      return;
    }

    if (event.kind === "ended") {
      const entry = sessions.get(event.session);
      const wasOwned = Boolean(entry?.owned);
      const reason: DictationTargetDisposeReason =
        event.code === "timeout" ? "timeout" : event.code === "transferred" ? "moved" : "cancelled";
      if (entry) {
        entry.endReason = reason;
        entry.previousEndReason = reason;
      }
      sessions.delete(event.session);
      if (wasOwned && (event.code === "timeout" || event.code === "provider_disconnected")) {
        const description = event.message ? sanitizeDisplayText(event.message) : null;
        console.error("Dictation ended unexpectedly", {
          session: event.session,
          code: event.code,
          message: event.message,
        });
        void getMessages().then((m) =>
          toastManager.add({
            type: "error",
            title:
              event.code === "timeout"
                ? m(msg("Dictation timed out"))
                : m(msg("Speech engine disconnected")),
            description:
              description ??
              (event.code === "timeout"
                ? m(
                    msg(
                      "The speech engine stopped responding. The original input has been released.",
                    ),
                  )
                : m(msg("The speech engine disconnected before dictation finished."))),
          }),
        );
      }
    }
  });

  return () => {
    unsubscribe();
    for (const [, entry] of sessions) {
      entry.endReason = "teardown";
      entry.previousEndReason = "teardown";
    }
    sessions.clear();
    if (dictationState.getState().move === move) {
      dictationState.setState({
        connected: false,
        consumerFeatures: [],
        externalActive: false,
        claiming: false,
        sessions: [],
        visualization: {},
        start: null,
        claim: null,
        move: null,
        end: null,
        waitForDelivery: null,
        cancel: null,
      });
    }
  };
}
