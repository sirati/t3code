// oxlint-disable effecttsgo/global-timers -- Renderer and Electron event handlers share native timers armed only during delivery.
export const DICTATION_DELIVERY_TIMEOUT_MS = 10_000;

interface TargetEntry<T> {
  value: T;
  timer: ReturnType<typeof setTimeout> | null;
}

/**
 * Tracks active dictation targets by SessionId. Broker owns Capturing/Processing timeouts,
 * so `set()` never arms a local idle timer; only `armDeliveryTimeout()` arms a timer.
 */
export class DictationSessionTargets<T> {
  private readonly targets = new Map<string, TargetEntry<T>>();
  private readonly release: (value: T, timedOut: boolean) => void;
  private readonly expired: ((session: string, value: T) => void) | undefined;

  constructor(
    release: (value: T, timedOut: boolean) => void,
    expired?: (session: string, value: T) => void,
  ) {
    this.release = release;
    this.expired = expired;
  }

  set(session: string, value: T) {
    this.delete(session);
    this.targets.set(session, { value, timer: null });
  }

  armDeliveryTimeout(session: string, delayMs = DICTATION_DELIVERY_TIMEOUT_MS) {
    const entry = this.targets.get(session);
    if (!entry) return;
    if (entry.timer !== null) clearTimeout(entry.timer);
    entry.timer = setTimeout(() => {
      const current = this.targets.get(session);
      if (!current) return;
      try {
        this.delete(session, true);
      } finally {
        this.expired?.(session, current.value);
      }
    }, delayMs);
  }

  disarmTimeout(session: string) {
    const entry = this.targets.get(session);
    if (!entry || entry.timer === null) return;
    clearTimeout(entry.timer);
    entry.timer = null;
  }

  get(session: string) {
    return this.targets.get(session)?.value;
  }

  has(session: string) {
    return this.targets.has(session);
  }

  get size() {
    return this.targets.size;
  }

  delete(session: string, timedOut = false) {
    const entry = this.targets.get(session);
    if (!entry) return;
    this.targets.delete(session);
    if (entry.timer !== null) clearTimeout(entry.timer);
    this.release(entry.value, timedOut);
  }

  *[Symbol.iterator](): IterableIterator<[string, T]> {
    for (const [session, entry] of this.targets) yield [session, entry.value];
  }

  clear() {
    for (const session of this.targets.keys()) this.delete(session);
  }
}
