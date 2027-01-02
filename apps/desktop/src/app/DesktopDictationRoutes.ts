import type {
  DesktopDictationEvent,
  DesktopDictationLiveTranscript,
  DesktopDictationSessionSnapshot,
  DesktopDictationSessionStatus,
  DesktopDictationTranscript,
  DesktopDictationVisualizationFrame,
} from "@t3tools/contracts/ipc";
import { DictationSessionTargets } from "@t3tools/shared/dictationSessionTargets";

const MAX_VISUALIZATION_BANDS = 16;

type RoutePhase = "offered" | "capturing" | "processing" | "delivering";

interface Route {
  owner: number | null;
  phase: RoutePhase;
  provider: string;
  features: readonly string[];
  status: DesktopDictationSessionStatus;
  latestTranscript: DesktopDictationLiveTranscript | null;
  lastEditRevision: number;
  revision: number;
}

function clampUnit(value: number): number {
  return Number.isFinite(value) ? Math.max(0, Math.min(1, value)) : 0;
}

function normalizeFrame(
  frame: DesktopDictationVisualizationFrame,
): DesktopDictationVisualizationFrame {
  const bands =
    Array.isArray(frame.bands) && frame.bands.length > 0
      ? frame.bands.slice(0, MAX_VISUALIZATION_BANDS).map(clampUnit)
      : null;
  return {
    level: clampUnit(frame.level),
    ...(bands !== null ? { bands } : { bands: null }),
  };
}

export class DesktopDictationRoutes {
  private readonly listeners = new Set<number>();
  private readonly sessions: DictationSessionTargets<Route>;
  private readonly send: (window: number, event: DesktopDictationEvent) => void;
  private readonly reportError: (session: string, error: string) => void;
  private connected = false;
  private consumerFeatures: readonly string[] = [];
  private externalActive = false;

  constructor(
    send: (window: number, event: DesktopDictationEvent) => void,
    reportError: (session: string, error: string) => void,
  ) {
    this.send = send;
    this.reportError = reportError;
    this.sessions = new DictationSessionTargets(() => {});
  }

  private broadcast(event: DesktopDictationEvent) {
    for (const id of this.listeners) this.send(id, event);
  }

  private toActiveEvent(
    session: string,
    route: Route,
    targetWindow: number,
  ): DesktopDictationEvent {
    return {
      kind: "active",
      session,
      provider: route.provider,
      features: route.features,
      owned: route.owner === targetWindow,
      canMove: route.phase === "capturing",
      phase: route.phase === "offered" ? "capturing" : route.phase,
      status: route.status,
      latestTranscript: route.latestTranscript,
      lastEditRevision: route.lastEditRevision,
      revision: route.revision,
    };
  }

  private publish(session: string, route: Route) {
    for (const id of this.listeners) this.send(id, this.toActiveEvent(session, route, id));
  }

  setConnection(connected: boolean, features: readonly string[]) {
    this.connected = connected;
    this.consumerFeatures = [...features];
    this.broadcast({
      kind: "connection",
      connected: this.connected,
      features: this.consumerFeatures,
    });
  }

  setExternalActive(active: boolean) {
    if (this.externalActive === active) return;
    this.externalActive = active;
    this.broadcast({ kind: "external_active", active });
  }

  clearExternalActive(fromBrokerEvent = false) {
    const wasActive = this.externalActive;
    this.externalActive = false;
    if (fromBrokerEvent) {
      this.broadcast({ kind: "active_cleared" });
    } else if (wasActive) {
      this.broadcast({ kind: "external_active", active: false });
    }
  }

  isExternalActive() {
    return this.externalActive;
  }

  hasCapturingSession() {
    for (const [, route] of this.sessions) {
      if (route.phase === "offered" || route.phase === "capturing") return true;
    }
    return false;
  }

  listen(id: number) {
    this.listeners.add(id);
    this.send(id, {
      kind: "connection",
      connected: this.connected,
      features: this.consumerFeatures,
    });
    if (this.externalActive) {
      this.send(id, { kind: "external_active", active: true });
    }
    for (const [session, route] of this.sessions) {
      if (route.phase !== "offered") {
        this.send(id, this.toActiveEvent(session, route, id));
      }
    }
  }

  unlisten(id: number) {
    this.listeners.delete(id);
    for (const [session, route] of this.sessions) {
      if (route.owner !== id) continue;
      if (route.phase === "offered") {
        this.end(session, "offer_expired");
      } else {
        route.owner = null;
        this.publish(session, route);
      }
    }
  }

  offer(session: string, owner: number, provider: string, features: readonly string[]) {
    this.clearExternalActive(false);
    this.sessions.set(session, {
      owner,
      provider,
      features: [...features],
      phase: "offered",
      status: { phase: "capturing", state: "ok", stalled: false },
      latestTranscript: null,
      lastEditRevision: 0,
      revision: 0,
    });
    this.send(owner, { kind: "offer", session, provider, features: [...features] });
  }

  isOfferedTo(session: string, owner: number) {
    const route = this.sessions.get(session);
    return route !== undefined && route.owner === owner && route.phase === "offered";
  }

  activateFromSnapshot(snapshot: DesktopDictationSessionSnapshot, owner: number) {
    this.clearExternalActive(false);
    const existing = this.sessions.get(snapshot.session);
    const phase: RoutePhase = snapshot.status.phase === "processing" ? "processing" : "capturing";
    const snapshotEditRevision =
      typeof snapshot.last_edit_revision === "number" &&
      Number.isSafeInteger(snapshot.last_edit_revision) &&
      snapshot.last_edit_revision >= 0
        ? snapshot.last_edit_revision
        : 0;
    const route: Route = existing
      ? {
          ...existing,
          owner,
          provider: snapshot.provider,
          features: [...snapshot.features],
          phase,
          status: snapshot.status,
          latestTranscript: snapshot.latest_transcript ?? existing.latestTranscript,
          lastEditRevision: Math.max(existing.lastEditRevision, snapshotEditRevision),
        }
      : {
          owner,
          provider: snapshot.provider,
          features: [...snapshot.features],
          phase,
          status: snapshot.status,
          latestTranscript: snapshot.latest_transcript ?? null,
          lastEditRevision: snapshotEditRevision,
          revision: 0,
        };
    if (existing) {
      Object.assign(existing, route);
      this.publish(snapshot.session, existing);
    } else {
      this.sessions.set(snapshot.session, route);
      this.publish(snapshot.session, route);
    }
  }

  declineOffer(session: string, owner: number) {
    const route = this.sessions.get(session);
    if (!route || route.owner !== owner || route.phase !== "offered") return;
    this.sessions.delete(session);
  }

  move(session: string, owner: number): { revision: number; features: readonly string[] } {
    const route = this.sessions.get(session);
    if (!route || route.phase !== "capturing" || !this.listeners.has(owner)) {
      throw new Error("This dictation has already finished or is being inserted.");
    }
    route.owner = owner;
    route.revision += 1;
    this.publish(session, route);
    return { revision: route.revision, features: route.features };
  }

  isOwnedBy(session: string, owner: number) {
    const route = this.sessions.get(session);
    return route !== undefined && route.owner === owner && route.phase !== "offered";
  }

  canUpdateContext(session: string, owner: number) {
    const route = this.sessions.get(session);
    return (
      route !== undefined &&
      route.owner === owner &&
      (route.phase === "capturing" || route.phase === "processing")
    );
  }

  canSendLiveTranscriptEdit(session: string, owner: number) {
    const route = this.sessions.get(session);
    return (
      route !== undefined &&
      route.owner === owner &&
      (route.phase === "capturing" || route.phase === "processing")
    );
  }

  recordLiveEditRevision(session: string, editRevision: number) {
    const route = this.sessions.get(session);
    if (!route) return;
    if (editRevision > route.lastEditRevision) {
      route.lastEditRevision = editRevision;
    }
  }

  canRequestEnd(
    session: string,
    window: number,
  ): { ok: true } | { ok: false; code: string; message: string } {
    const route = this.sessions.get(session);
    if (!route || route.phase === "offered" || !this.listeners.has(window)) {
      return { ok: false, code: "unknown_session", message: "Unknown dictation session." };
    }
    if (!route.features.includes("end_intent")) {
      return {
        ok: false,
        code: "unsupported_feature",
        message: "This dictation session does not support end_intent.",
      };
    }
    if (route.phase !== "capturing") {
      return {
        ok: false,
        code: "invalid_state",
        message: "Dictation is no longer capturing.",
      };
    }
    return { ok: true };
  }

  /** Called ONLY after the Broker replies `{ accepted: true }` to `end`. */
  transitionToProcessing(session: string) {
    const route = this.sessions.get(session);
    if (!route || route.phase !== "capturing") return;
    route.phase = "processing";
    route.status = { ...route.status, phase: "processing" };
    this.publish(session, route);
    this.broadcast({ kind: "status", session, status: route.status });
  }

  // Every listening window shows an accepted session, so any of them may cancel it.
  visibleTo(session: string, window: number) {
    const route = this.sessions.get(session);
    return route !== undefined && route.phase !== "offered" && this.listeners.has(window);
  }

  visualization(session: string, frame: DesktopDictationVisualizationFrame) {
    const route = this.sessions.get(session);
    if (!route || route.phase !== "capturing") return;
    this.broadcast({
      kind: "visualization",
      session,
      frame: normalizeFrame(frame),
    });
  }

  liveTranscript(session: string, transcript: DesktopDictationLiveTranscript) {
    const route = this.sessions.get(session);
    if (!route || (route.phase !== "capturing" && route.phase !== "processing")) return;
    if (
      !Number.isSafeInteger(transcript.revision) ||
      transcript.revision < 1 ||
      (route.latestTranscript !== null && transcript.revision <= route.latestTranscript.revision)
    ) {
      return;
    }
    route.latestTranscript = transcript;
    this.broadcast({ kind: "live_transcript", session, transcript });
  }

  status(session: string, status: DesktopDictationSessionStatus) {
    const route = this.sessions.get(session);
    if (!route || (route.phase !== "capturing" && route.phase !== "processing")) return;
    if (route.phase === "processing" && status.phase === "capturing") return;
    const phaseChanged = route.phase === "capturing" && status.phase === "processing";
    route.status = status;
    if (phaseChanged) {
      route.phase = "processing";
      this.publish(session, route);
    }
    this.broadcast({ kind: "status", session, status });
  }

  deliver(session: string, transcript: DesktopDictationTranscript) {
    const route = this.sessions.get(session);
    if (
      !route ||
      (route.phase !== "capturing" && route.phase !== "processing") ||
      route.owner === null ||
      !this.listeners.has(route.owner)
    ) {
      return false;
    }
    route.phase = "delivering";
    route.latestTranscript = null;
    this.publish(session, route);
    this.send(route.owner, { kind: "transcript", session, transcript });
    return true;
  }

  acknowledge(session: string, owner: number, applied: boolean) {
    const route = this.sessions.get(session);
    if (!route || route.owner !== owner || route.phase !== "delivering") {
      throw new Error("Invalid dictation acknowledgement");
    }
    this.sessions.delete(session);
    this.broadcast({
      kind: "ended",
      session,
      code: applied ? "completed" : "error",
      message: null,
    });
  }

  end(session: string, code: string, message?: string | null) {
    if (!this.sessions.get(session)) return;
    this.sessions.delete(session);
    if (code === "timeout" || code === "error" || code === "provider_disconnected") {
      this.reportError(session, message ?? `Dictation ended with ${code}.`);
    }
    this.broadcast({ kind: "ended", session, code, message: message ?? null });
  }

  handleDisconnected(code: string, message?: string | null) {
    this.sessions.clear();
    this.connected = false;
    this.consumerFeatures = [];
    this.externalActive = false;
    this.broadcast({ kind: "disconnected", code, message: message ?? null });
  }

  clear() {
    for (const [session] of this.sessions) {
      this.end(session, "user_cancelled");
    }
    this.externalActive = false;
  }
}
