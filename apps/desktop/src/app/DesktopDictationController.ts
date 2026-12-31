import type {
  ApplicationInfo,
  ConsumerEvent,
  ContextItem,
  DictationContext,
  EndReply,
  LiveTranscriptEdit,
  SessionSnapshot,
} from "@dictation-api/client";
import type {
  DesktopDictationContext,
  DesktopDictationContextItem,
  DesktopDictationEndReply,
  DesktopDictationEvent,
  DesktopDictationLiveTranscriptEdit,
  DesktopDictationSessionResult,
} from "@t3tools/contracts/ipc";
import { DesktopDictationRoutes } from "./DesktopDictationRoutes.ts";

export const DDP_CONSUMER_FEATURES = [
  "visualization",
  "live_transcript",
  "live_transcript_edit",
  "end_intent",
  "context",
] as const;

export const MAX_ICON_BYTES = 65_536;
const MAX_ICON_DIMENSION = 256;
export const QUERY_ACTIVE_RETRY_DELAY_MS = 120;

const PNG_SIGNATURE = [0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a] as const;

export interface DictationConsumerLike {
  readonly features: readonly string[];
  hasFeature(feature: string): boolean;
  start(context?: DictationContext | null): Promise<SessionSnapshot>;
  accept(session: string, context?: DictationContext | null): Promise<SessionSnapshot>;
  decline(session: string): Promise<void>;
  queryActive(): Promise<boolean>;
  claim(context?: DictationContext | null): Promise<SessionSnapshot>;
  context(session: string, context: DictationContext | null): Promise<void>;
  liveTranscriptEdit(session: string, edit: LiveTranscriptEdit): Promise<void>;
  end(session: string): Promise<EndReply>;
  ack(session: string, applied: boolean, message?: string | null): Promise<void>;
  cancel(session: string, code?: string | null, message?: string | null): Promise<void>;
  events(): AsyncIterable<ConsumerEvent>;
  close(): void;
}

export interface DictationApiErrorShape {
  readonly code: string;
  readonly brokerMessage: string;
}

function asDictationApiError(err: unknown): DictationApiErrorShape | null {
  if (
    typeof err === "object" &&
    err !== null &&
    "code" in err &&
    typeof err.code === "string" &&
    "brokerMessage" in err &&
    typeof err.brokerMessage === "string"
  ) {
    return { code: err.code, brokerMessage: err.brokerMessage };
  }
  return null;
}

export function encodePngBytesIfValid(
  bytes: Uint8Array,
  width: number,
  height: number,
): string | null {
  if (
    !Number.isInteger(width) ||
    !Number.isInteger(height) ||
    width < 1 ||
    width > MAX_ICON_DIMENSION ||
    height < 1 ||
    height > MAX_ICON_DIMENSION
  ) {
    return null;
  }
  if (bytes.length < PNG_SIGNATURE.length || bytes.length > MAX_ICON_BYTES) {
    return null;
  }
  for (let i = 0; i < PNG_SIGNATURE.length; i += 1) {
    if (bytes[i] !== PNG_SIGNATURE[i]) return null;
  }
  return Buffer.from(bytes).toString("base64");
}

function toDictationContextItem(item: DesktopDictationContextItem): ContextItem | null {
  if (
    typeof item !== "object" ||
    item === null ||
    typeof item.kind !== "string" ||
    typeof item.text !== "string"
  ) {
    return null;
  }
  return {
    kind: item.kind,
    ...(item.role !== undefined ? { role: item.role } : {}),
    ...(item.label !== undefined ? { label: item.label } : {}),
    ...(item.language !== undefined ? { language: item.language } : {}),
    text: item.text,
  };
}

function toDictationContext(context?: DesktopDictationContext | null): DictationContext | null {
  if (!context) return null;
  const items =
    context.items === undefined
      ? undefined
      : Array.isArray(context.items)
        ? context.items
            .map(toDictationContextItem)
            .filter((item): item is ContextItem => item !== null)
        : null;
  return {
    ...(context.field_kind !== undefined ? { field_kind: context.field_kind } : {}),
    ...(context.language !== undefined ? { language: context.language } : {}),
    ...(context.location !== undefined ? { location: context.location } : {}),
    ...(context.title !== undefined ? { title: context.title } : {}),
    ...(context.summary !== undefined ? { summary: context.summary } : {}),
    ...(context.before_cursor !== undefined ? { before_cursor: context.before_cursor } : {}),
    ...(context.selected !== undefined ? { selected: context.selected } : {}),
    ...(context.after_cursor !== undefined ? { after_cursor: context.after_cursor } : {}),
    ...(items !== undefined ? { items } : {}),
    ...(context.vocabulary !== undefined
      ? { vocabulary: Array.isArray(context.vocabulary) ? [...context.vocabulary] : null }
      : {}),
  };
}

function normalizeLiveTranscriptEdit(
  edit: DesktopDictationLiveTranscriptEdit,
): LiveTranscriptEdit | null {
  if (
    typeof edit !== "object" ||
    edit === null ||
    typeof edit.text !== "string" ||
    typeof edit.edit_revision !== "number" ||
    typeof edit.base_revision !== "number" ||
    !Number.isFinite(edit.edit_revision) ||
    !Number.isFinite(edit.base_revision)
  ) {
    return null;
  }
  const edit_revision = Math.floor(edit.edit_revision);
  const base_revision = Math.floor(edit.base_revision);
  if (
    edit_revision < 1 ||
    edit_revision > Number.MAX_SAFE_INTEGER ||
    base_revision < 0 ||
    base_revision > Number.MAX_SAFE_INTEGER
  ) {
    return null;
  }
  return { edit_revision, base_revision, text: edit.text };
}

function toErrorResult(err: unknown): {
  readonly ok: false;
  readonly code: string;
  readonly message: string;
} {
  const apiErr = asDictationApiError(err);
  if (apiErr) {
    return { ok: false, code: apiErr.code, message: apiErr.brokerMessage };
  }
  if (typeof err === "object" && err !== null && "code" in err && typeof err.code === "string") {
    const message = "message" in err && typeof err.message === "string" ? err.message : String(err);
    return { ok: false, code: err.code, message };
  }
  return {
    ok: false,
    code: "error",
    message: err instanceof Error ? err.message : String(err),
  };
}

export interface DesktopDictationControllerDeps {
  readonly application: ApplicationInfo;
  readonly connect: (
    application: ApplicationInfo,
    features: readonly string[],
  ) => Promise<DictationConsumerLike>;
  readonly send: (windowId: number, event: DesktopDictationEvent) => void;
  readonly reportError: (session: string, error: string) => void;
  readonly getFocusedWindowId: () => number | null;
  readonly hasListener: (windowId: number) => boolean;
}

export class DesktopDictationController {
  readonly routes: DesktopDictationRoutes;
  private readonly deps: DesktopDictationControllerDeps;
  private stopped = false;
  private consumer: DictationConsumerLike | null = null;
  private appFocused = false;
  private lastWindowId: number | null = null;
  private focusGen = 0;
  private queryRetryTimer: ReturnType<typeof setTimeout> | null = null;
  private pendingSessionOps = 0;
  private deferredEvents: ConsumerEvent[] = [];

  constructor(deps: DesktopDictationControllerDeps) {
    this.deps = deps;
    this.routes = new DesktopDictationRoutes(deps.send, deps.reportError);
    const initialFocused = deps.getFocusedWindowId();
    if (initialFocused !== null) {
      this.appFocused = true;
      this.lastWindowId = initialFocused;
    }
  }

  private cancelQueryRetry() {
    if (this.queryRetryTimer !== null) {
      clearTimeout(this.queryRetryTimer);
      this.queryRetryTimer = null;
    }
  }

  private contextForWire(
    consumer: DictationConsumerLike,
    context?: DesktopDictationContext | null,
  ): DictationContext | undefined {
    if (context === undefined || context === null) return undefined;
    if (!consumer.hasFeature("context")) return undefined;
    return toDictationContext(context) ?? undefined;
  }

  private async runQueryActive(gen: number, allowRetry: boolean): Promise<void> {
    const current = this.consumer;
    if (
      this.stopped ||
      !current ||
      !this.appFocused ||
      gen !== this.focusGen ||
      this.routes.hasCapturingSession()
    ) {
      return;
    }
    try {
      const active = await current.queryActive();
      if (
        this.stopped ||
        this.consumer !== current ||
        !this.appFocused ||
        gen !== this.focusGen ||
        this.routes.hasCapturingSession()
      ) {
        return;
      }
      this.routes.setExternalActive(active);
    } catch (err) {
      if (this.stopped || this.consumer !== current || !this.appFocused || gen !== this.focusGen) {
        return;
      }
      const apiErr = asDictationApiError(err);
      if (apiErr) {
        if (apiErr.code === "not_focused" && allowRetry) {
          this.cancelQueryRetry();
          // oxlint-disable-next-line effecttsgo/global-timers -- RFC Appendix A single 120 ms retry for async Linux AT-SPI2 focus lag.
          this.queryRetryTimer = setTimeout(() => {
            this.queryRetryTimer = null;
            void this.runQueryActive(gen, false);
          }, QUERY_ACTIVE_RETRY_DELAY_MS);
          return;
        }
        if (
          apiErr.code === "query_unavailable" ||
          apiErr.code === "not_authorized" ||
          apiErr.code === "not_focused"
        ) {
          return;
        }
      }
    }
  }

  onWindowFocus(windowId: number) {
    this.lastWindowId = windowId;
    if (!this.appFocused) {
      this.appFocused = true;
      this.focusGen += 1;
      this.cancelQueryRetry();
      void this.runQueryActive(this.focusGen, true);
    }
  }

  onWindowBlur() {
    const focusedWindowId = this.deps.getFocusedWindowId();
    if (focusedWindowId !== null) {
      this.lastWindowId = focusedWindowId;
      return;
    }
    if (this.appFocused) {
      this.appFocused = false;
      this.focusGen += 1;
      this.cancelQueryRetry();
      this.routes.setExternalActive(false);
    }
  }

  listen(windowId: number) {
    this.routes.listen(windowId);
    const focused = this.deps.getFocusedWindowId();
    if (focused === windowId) {
      this.onWindowFocus(windowId);
    }
  }

  unlisten(windowId: number) {
    this.routes.unlisten(windowId);
    if (this.lastWindowId === windowId) {
      this.lastWindowId = this.deps.getFocusedWindowId();
    }
    if (this.deps.getFocusedWindowId() === null && this.appFocused) {
      this.onWindowBlur();
    }
  }

  private async flushDeferredEvents(): Promise<void> {
    if (this.pendingSessionOps > 0 || this.deferredEvents.length === 0) return;
    const queued = this.deferredEvents;
    this.deferredEvents = [];
    for (const event of queued) {
      if (this.stopped || !this.consumer) break;
      await this.handleBrokerEvent(this.consumer, event);
    }
  }

  async start(
    senderId: number,
    context?: DesktopDictationContext | null,
  ): Promise<DesktopDictationSessionResult> {
    if (!this.deps.hasListener(senderId)) {
      return {
        ok: false,
        code: "invalid_state",
        message: "Window is not listening for dictation.",
      };
    }
    const current = this.consumer;
    if (!current) {
      return { ok: false, code: "disconnected", message: "Dictation broker is not connected." };
    }
    this.pendingSessionOps += 1;
    try {
      const snapshot = await current.start(this.contextForWire(current, context));
      this.routes.activateFromSnapshot(snapshot, senderId);
      return { ok: true, snapshot };
    } catch (err) {
      return toErrorResult(err);
    } finally {
      this.pendingSessionOps -= 1;
      await this.flushDeferredEvents();
    }
  }

  async claim(
    senderId: number,
    context?: DesktopDictationContext | null,
  ): Promise<DesktopDictationSessionResult> {
    if (!this.deps.hasListener(senderId)) {
      return {
        ok: false,
        code: "invalid_state",
        message: "Window is not listening for dictation.",
      };
    }
    const current = this.consumer;
    if (!current) {
      return { ok: false, code: "disconnected", message: "Dictation broker is not connected." };
    }
    this.pendingSessionOps += 1;
    try {
      const snapshot = await current.claim(this.contextForWire(current, context));
      this.routes.clearExternalActive(false);
      this.routes.activateFromSnapshot(snapshot, senderId);
      return { ok: true, snapshot };
    } catch (err) {
      if (asDictationApiError(err)?.code === "claim_unavailable") {
        this.routes.clearExternalActive(false);
      }
      return toErrorResult(err);
    } finally {
      this.pendingSessionOps -= 1;
      await this.flushDeferredEvents();
    }
  }

  async accept(
    senderId: number,
    session: string,
    context?: DesktopDictationContext | null,
  ): Promise<DesktopDictationSessionResult> {
    if (!this.routes.isOfferedTo(session, senderId)) {
      return { ok: false, code: "unknown_session", message: "Invalid dictation offer response." };
    }
    const current = this.consumer;
    if (!current) {
      this.routes.declineOffer(session, senderId);
      return { ok: false, code: "disconnected", message: "Dictation broker is not connected." };
    }
    this.pendingSessionOps += 1;
    try {
      const snapshot = await current.accept(session, this.contextForWire(current, context));
      this.routes.activateFromSnapshot(snapshot, senderId);
      return { ok: true, snapshot };
    } catch (err) {
      this.routes.declineOffer(session, senderId);
      return toErrorResult(err);
    } finally {
      this.pendingSessionOps -= 1;
      await this.flushDeferredEvents();
    }
  }

  async decline(senderId: number, session: string): Promise<void> {
    if (!this.routes.isOfferedTo(session, senderId)) return;
    this.routes.declineOffer(session, senderId);
    try {
      await this.consumer?.decline(session);
    } catch {
      // Offer may have expired or broker may have disconnected.
    }
  }

  async updateContext(
    senderId: number,
    session: string,
    context: DesktopDictationContext | null,
  ): Promise<void> {
    const current = this.consumer;
    if (
      !current ||
      !current.hasFeature("context") ||
      !this.routes.canUpdateContext(session, senderId)
    ) {
      return;
    }
    try {
      await current.context(session, toDictationContext(context));
    } catch {
      // Best-effort context push; session may have transitioned or rate-limited.
    }
  }

  async liveTranscriptEdit(
    senderId: number,
    session: string,
    edit: DesktopDictationLiveTranscriptEdit,
  ): Promise<void> {
    const current = this.consumer;
    if (
      !current ||
      !current.hasFeature("live_transcript_edit") ||
      !this.routes.canSendLiveTranscriptEdit(session, senderId)
    ) {
      return;
    }
    const normalized = normalizeLiveTranscriptEdit(edit);
    if (!normalized) return;
    try {
      await current.liveTranscriptEdit(session, normalized);
      this.routes.recordLiveEditRevision(session, normalized.edit_revision);
    } catch {
      // Best-effort live edit sync; late edits may race with session end/delivery or unsupported feature.
    }
  }

  async end(senderId: number, session: string): Promise<DesktopDictationEndReply> {
    const check = this.routes.canRequestEnd(session, senderId);
    if (!check.ok) {
      return { accepted: false, code: check.code, message: check.message };
    }
    const current = this.consumer;
    if (!current) {
      return {
        accepted: false,
        code: "disconnected",
        message: "Dictation broker is not connected.",
      };
    }
    try {
      const reply = await current.end(session);
      // Non-optimistic (RFC §6.4): transition to processing ONLY when Broker accepts end.
      if (reply.accepted) {
        this.routes.transitionToProcessing(session);
      }
      return reply;
    } catch (err) {
      const failure = toErrorResult(err);
      return { accepted: false, code: failure.code, message: failure.message };
    }
  }

  move(senderId: number, session: string, context?: DesktopDictationContext | null): number {
    if (!this.deps.hasListener(senderId)) {
      throw new Error("Invalid dictation destination");
    }
    const { revision } = this.routes.move(session, senderId);
    const current = this.consumer;
    // Asymmetric (RFC §5.4.6): push context whenever Consumer negotiated "context" so Broker stores
    // latest_context for downstream "processor" stages even when the capture Provider omits it.
    if (context !== undefined && current && current.hasFeature("context")) {
      void current.context(session, toDictationContext(context)).catch(() => {});
    }
    return revision;
  }

  async ack(
    senderId: number,
    session: string,
    applied: boolean,
    message?: string | null,
  ): Promise<void> {
    this.routes.acknowledge(session, senderId, applied);
    if (!applied) {
      this.deps.reportError(session, message ?? "Dictation could not be delivered.");
    }
    await this.consumer?.ack(session, applied, message ?? undefined);
  }

  async cancel(
    senderId: number,
    session: string,
    code?: string | null,
    message?: string | null,
  ): Promise<void> {
    if (!this.routes.visibleTo(session, senderId)) {
      throw new Error("Invalid dictation session");
    }
    const current = this.consumer;
    if (!current) {
      this.routes.end(session, code ?? "user_cancelled", message ?? null);
      return;
    }
    try {
      await current.cancel(session, code ?? undefined, message ?? undefined);
      // Per RFC §6.4, Broker replies {} to cancelling Consumer and only emits ended to Provider.
      this.routes.end(session, code ?? "user_cancelled", message ?? null);
    } catch (err) {
      if (asDictationApiError(err)?.code === "unknown_session") {
        this.routes.end(session, code ?? "user_cancelled", message ?? null);
        return;
      }
      throw err;
    }
  }

  private async handleBrokerEvent(
    current: DictationConsumerLike,
    event: ConsumerEvent,
  ): Promise<boolean> {
    if (event.event === "offer") {
      const targetWindow = this.deps.getFocusedWindowId() ?? this.lastWindowId;
      if (targetWindow === null || !this.deps.hasListener(targetWindow)) {
        await current.decline(event.session).catch(() => {});
        return true;
      }
      this.routes.offer(event.session, targetWindow, event.provider, event.features);
      return true;
    }
    if (event.event === "active_cleared") {
      this.routes.clearExternalActive(true);
      return true;
    }
    if (event.event === "disconnected") {
      this.routes.handleDisconnected(event.code, event.message ?? null);
      return false;
    }

    if (this.pendingSessionOps > 0 && !this.hasActiveRoute(event.session)) {
      this.deferredEvents.push(event);
      return true;
    }

    if (event.event === "visualization") {
      this.routes.visualization(event.session, event.frame);
    } else if (event.event === "live_transcript") {
      this.routes.liveTranscript(event.session, event.transcript);
    } else if (event.event === "status") {
      this.routes.status(event.session, event.status);
    } else if (event.event === "transcript") {
      if (!this.routes.deliver(event.session, event.transcript)) {
        this.routes.end(event.session, "error", "The destination window closed before delivery.");
        await current
          .ack(event.session, false, "The destination window closed before delivery.")
          .catch(() => {});
      }
    } else if (event.event === "ended") {
      this.routes.end(event.session, event.code, event.message ?? null);
    }
    return true;
  }

  private hasActiveRoute(session: string): boolean {
    const focused = this.deps.getFocusedWindowId();
    if (focused !== null && this.routes.visibleTo(session, focused)) return true;
    if (this.lastWindowId !== null && this.routes.visibleTo(session, this.lastWindowId)) {
      return true;
    }
    return false;
  }

  async runOnce(): Promise<void> {
    if (this.stopped) return;
    let current: DictationConsumerLike | null = null;
    let sawDisconnectedEvent = false;
    try {
      current = await this.deps.connect(this.deps.application, DDP_CONSUMER_FEATURES);
      if (this.stopped) {
        current.close();
        return;
      }
      this.consumer = current;
      this.routes.setConnection(true, current.features);
      const focused = this.deps.getFocusedWindowId();
      if (focused !== null) {
        this.lastWindowId = focused;
        this.appFocused = true;
        this.focusGen += 1;
        this.cancelQueryRetry();
        void this.runQueryActive(this.focusGen, true);
      }
      for await (const event of current.events()) {
        if (this.stopped) break;
        const keepGoing = await this.handleBrokerEvent(current, event);
        if (!keepGoing) {
          sawDisconnectedEvent = true;
          break;
        }
      }
      if (!this.stopped && !sawDisconnectedEvent) {
        this.routes.handleDisconnected("eof", "Broker connection closed unexpectedly.");
      }
    } catch (err) {
      if (current && !this.stopped && !sawDisconnectedEvent) {
        const message =
          err instanceof Error
            ? err.message
            : typeof err === "object" &&
                err !== null &&
                "message" in err &&
                typeof err.message === "string"
              ? err.message
              : null;
        this.routes.handleDisconnected("eof", message);
      }
    } finally {
      this.cancelQueryRetry();
      this.deferredEvents = [];
      if (this.consumer === current) {
        this.consumer = null;
      }
      current?.close();
    }
  }

  stop() {
    this.stopped = true;
    this.cancelQueryRetry();
    this.deferredEvents = [];
    this.consumer?.close();
    this.consumer = null;
    this.routes.clear();
  }
}
