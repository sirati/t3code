import type {
  ApplicationInfo,
  ConsumerEvent,
  DictationContext,
  EndReply,
  LiveTranscriptEdit,
  SessionSnapshot,
} from "@dictation-api/client";
import type { DesktopDictationEvent } from "@t3tools/contracts/ipc";
import { afterEach, describe, expect, it, vi } from "vite-plus/test";
import {
  DDP_CONSUMER_FEATURES,
  DesktopDictationController,
  MAX_ICON_BYTES,
  QUERY_ACTIVE_RETRY_DELAY_MS,
  encodePngBytesIfValid,
  type DictationConsumerLike,
} from "./DesktopDictationController.ts";

afterEach(() => {
  vi.useRealTimers();
});

function makeApiError(code: string, brokerMessage: string) {
  return Object.assign(new Error(`${code}: ${brokerMessage}`), {
    name: "DictationApiError",
    code,
    brokerMessage,
  });
}

function makeDisconnectedError(message: string) {
  return Object.assign(new Error(message), {
    name: "DictationDisconnectedError",
    code: "disconnected",
  });
}

class FakeConsumer implements DictationConsumerLike {
  readonly features: readonly string[];
  private readonly queue: ConsumerEvent[] = [];
  private waiter: ((value: IteratorResult<ConsumerEvent>) => void) | null = null;
  private rejectWaiter: ((error: unknown) => void) | null = null;
  private done = false;
  closed = false;

  startMock = vi.fn(async (_ctx?: DictationContext | null): Promise<SessionSnapshot> => ({
    session: "s-start",
    provider: "Local ASR",
    features: [...this.features],
    status: { phase: "capturing", state: "ok", stalled: false },
    latest_transcript: null,
  }));
  acceptMock = vi.fn(
    async (session: string, _ctx?: DictationContext | null): Promise<SessionSnapshot> => ({
      session,
      provider: "Local ASR",
      features: [...this.features],
      status: { phase: "capturing", state: "ok", stalled: false },
      latest_transcript: null,
    }),
  );
  declineMock = vi.fn(async (_session: string) => {});
  queryActiveMock = vi.fn(async () => false);
  claimMock = vi.fn(async (_ctx?: DictationContext | null): Promise<SessionSnapshot> => ({
    session: "s-claimed",
    provider: "External ASR",
    features: [...this.features],
    status: { phase: "capturing", state: "ok", stalled: false },
    latest_transcript: { revision: 3, stable: "hello ", tentative: "world" },
  }));
  contextMock = vi.fn(async (_session: string, _ctx: DictationContext | null) => {});
  liveTranscriptEditMock = vi.fn(async (_session: string, _edit: LiveTranscriptEdit) => {});
  endMock = vi.fn(async (_session: string): Promise<EndReply> => ({ accepted: true }));
  ackMock = vi.fn(async (_session: string, _applied: boolean, _message?: string | null) => {});
  cancelMock = vi.fn(
    async (_session: string, _code?: string | null, _message?: string | null) => {},
  );

  constructor(features: readonly string[] = DDP_CONSUMER_FEATURES) {
    this.features = features;
  }

  hasFeature(feature: string): boolean {
    return this.features.includes(feature);
  }

  start(context?: DictationContext | null) {
    return this.startMock(context);
  }
  accept(session: string, context?: DictationContext | null) {
    return this.acceptMock(session, context);
  }
  decline(session: string) {
    return this.declineMock(session);
  }
  queryActive() {
    return this.queryActiveMock();
  }
  claim(context?: DictationContext | null) {
    return this.claimMock(context);
  }
  context(session: string, context: DictationContext | null) {
    return this.contextMock(session, context);
  }
  liveTranscriptEdit(session: string, edit: LiveTranscriptEdit) {
    return this.liveTranscriptEditMock(session, edit);
  }
  end(session: string) {
    return this.endMock(session);
  }
  ack(session: string, applied: boolean, message?: string | null) {
    return this.ackMock(session, applied, message);
  }
  cancel(session: string, code?: string | null, message?: string | null) {
    return this.cancelMock(session, code, message);
  }

  push(event: ConsumerEvent) {
    if (this.waiter) {
      const resolve = this.waiter;
      this.waiter = null;
      this.rejectWaiter = null;
      resolve({ value: event, done: false });
    } else {
      this.queue.push(event);
    }
  }

  crash(error: Error = makeDisconnectedError("abrupt EOF")) {
    this.done = true;
    if (this.rejectWaiter) {
      const reject = this.rejectWaiter;
      this.waiter = null;
      this.rejectWaiter = null;
      reject(error);
    }
  }

  close() {
    this.closed = true;
    this.done = true;
    if (this.waiter) {
      const resolve = this.waiter;
      this.waiter = null;
      this.rejectWaiter = null;
      resolve({ value: undefined as never, done: true });
    }
  }

  events(): AsyncIterable<ConsumerEvent> {
    return {
      [Symbol.asyncIterator]: () => ({
        next: () => {
          if (this.queue.length > 0) {
            return Promise.resolve({ value: this.queue.shift()!, done: false });
          }
          if (this.done) {
            return Promise.resolve({ value: undefined as never, done: true });
          }
          return new Promise<IteratorResult<ConsumerEvent>>((resolve, reject) => {
            this.waiter = resolve;
            this.rejectWaiter = reject;
          });
        },
      }),
    };
  }
}

describe("encodePngBytesIfValid", () => {
  const validPngHeader = Uint8Array.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0x00]);

  it("returns raw Base64 PNG without a data URL prefix when within bounds", () => {
    const encoded = encodePngBytesIfValid(validPngHeader, 64, 64);
    expect(encoded).toBe(Buffer.from(validPngHeader).toString("base64"));
    expect(encoded).not.toContain("data:");
  });

  it("rejects oversized icons (> 65536 bytes), dimensions > 256, or non-PNG bytes", () => {
    const oversized = new Uint8Array(MAX_ICON_BYTES + 1);
    oversized.set(validPngHeader);
    expect(encodePngBytesIfValid(oversized, 64, 64)).toBeNull();
    expect(encodePngBytesIfValid(validPngHeader, 257, 64)).toBeNull();
    expect(encodePngBytesIfValid(validPngHeader, 0, 64)).toBeNull();
    expect(encodePngBytesIfValid(Uint8Array.from([1, 2, 3, 4, 5, 6, 7, 8]), 64, 64)).toBeNull();
  });
});

describe("DesktopDictationController (DDP 0.1)", () => {
  it("connects with ApplicationInfo (no process_id), queries active on focus, retries once after 120ms on not_focused, and clears on blur or active_cleared", async () => {
    vi.useFakeTimers();
    const consumer = new FakeConsumer();
    let focusedWindowId: number | null = null;
    const listeners = new Set<number>([1]);
    const sent: Array<{ windowId: number; event: DesktopDictationEvent }> = [];
    let receivedAppInfo: ApplicationInfo | null = null;
    let receivedFeatures: readonly string[] = [];

    consumer.queryActiveMock
      .mockRejectedValueOnce(makeApiError("not_focused", "AT-SPI lag"))
      .mockResolvedValueOnce(true);

    const controller = new DesktopDictationController({
      application: { id: "t3-code", name: "T3 Code", icon_png: null },
      connect: async (appInfo, features) => {
        receivedAppInfo = appInfo;
        receivedFeatures = features;
        return consumer;
      },
      send: (windowId, event) => sent.push({ windowId, event }),
      reportError: () => {},
      getFocusedWindowId: () => focusedWindowId,
      hasListener: (id) => listeners.has(id),
    });

    const runPromise = controller.runOnce();
    await vi.advanceTimersByTimeAsync(0);
    controller.listen(1);

    expect(receivedAppInfo).toEqual({ id: "t3-code", name: "T3 Code", icon_png: null });
    expect("process_id" in (receivedAppInfo ?? {})).toBe(false);
    expect(receivedFeatures).toEqual(DDP_CONSUMER_FEATURES);

    focusedWindowId = 1;
    controller.onWindowFocus(1);
    await vi.advanceTimersByTimeAsync(QUERY_ACTIVE_RETRY_DELAY_MS - 1);
    expect(consumer.queryActiveMock).toHaveBeenCalledTimes(1);
    expect(controller.routes.isExternalActive()).toBe(false);

    await vi.advanceTimersByTimeAsync(1);
    expect(consumer.queryActiveMock).toHaveBeenCalledTimes(2);
    expect(controller.routes.isExternalActive()).toBe(true);
    expect(sent.at(-1)).toEqual({
      windowId: 1,
      event: { kind: "external_active", active: true },
    });

    consumer.push({ event: "active_cleared" });
    await vi.advanceTimersByTimeAsync(0);
    expect(controller.routes.isExternalActive()).toBe(false);
    expect(sent.at(-1)?.event).toEqual({ kind: "active_cleared" });

    focusedWindowId = null;
    controller.onWindowBlur();
    consumer.queryActiveMock.mockRejectedValueOnce(
      makeApiError("query_unavailable", "budget spent"),
    );
    focusedWindowId = 1;
    controller.onWindowFocus(1);
    await vi.advanceTimersByTimeAsync(200);
    expect(controller.routes.isExternalActive()).toBe(false);

    controller.stop();
    await runPromise;
  });

  it("cancels the 120 ms queryActive retry when focus is lost before the timer fires", async () => {
    vi.useFakeTimers();
    const consumer = new FakeConsumer();
    let focusedWindowId: number | null = null;
    consumer.queryActiveMock.mockRejectedValueOnce(makeApiError("not_focused", "lag"));

    const controller = new DesktopDictationController({
      application: { id: "t3-code", name: "T3 Code" },
      connect: async () => consumer,
      send: () => {},
      reportError: () => {},
      getFocusedWindowId: () => focusedWindowId,
      hasListener: () => true,
    });

    const runPromise = controller.runOnce();
    await vi.advanceTimersByTimeAsync(0);
    focusedWindowId = 1;
    controller.onWindowFocus(1);
    await vi.advanceTimersByTimeAsync(50);
    expect(consumer.queryActiveMock).toHaveBeenCalledTimes(1);

    focusedWindowId = null;
    controller.onWindowBlur();
    await vi.advanceTimersByTimeAsync(200);
    expect(consumer.queryActiveMock).toHaveBeenCalledTimes(1);

    controller.stop();
    await runPromise;
  });

  it("handles non-optimistic end (staying in capturing on rejection, transitioning only on accepted=true), claim, move context push, and cancel", async () => {
    const consumer = new FakeConsumer();
    const sent: Array<{ windowId: number; event: DesktopDictationEvent }> = [];
    const controller = new DesktopDictationController({
      application: { id: "t3-code", name: "T3 Code" },
      connect: async () => consumer,
      send: (windowId, event) => sent.push({ windowId, event }),
      reportError: () => {},
      getFocusedWindowId: () => 1,
      hasListener: () => true,
    });

    const runPromise = controller.runOnce();
    await Promise.resolve();
    controller.listen(1);

    const claimed = await controller.claim(1, { field_kind: "prompt", before_cursor: "Hi " });
    expect(claimed.ok).toBe(true);
    expect(consumer.claimMock).toHaveBeenCalledWith({ field_kind: "prompt", before_cursor: "Hi " });

    const rev = controller.move(1, "s-claimed", { field_kind: "chat", before_cursor: "New " });
    expect(rev).toBe(1);
    expect(consumer.contextMock).toHaveBeenCalledWith("s-claimed", {
      field_kind: "chat",
      before_cursor: "New ",
    });

    consumer.endMock.mockResolvedValueOnce({
      accepted: false,
      code: "user_continuing",
      message: "Push-to-talk key held",
    });
    const rejected = await controller.end(1, "s-claimed");
    expect(rejected).toEqual({
      accepted: false,
      code: "user_continuing",
      message: "Push-to-talk key held",
    });
    expect(controller.routes.hasCapturingSession()).toBe(true);

    consumer.endMock.mockResolvedValueOnce({ accepted: true });
    const accepted = await controller.end(1, "s-claimed");
    expect(accepted).toEqual({ accepted: true });
    expect(controller.routes.hasCapturingSession()).toBe(false);

    await controller.cancel(1, "s-claimed");
    expect(consumer.cancelMock).toHaveBeenCalledWith("s-claimed", undefined, undefined);
    expect(controller.routes.visibleTo("s-claimed", 1)).toBe(false);

    controller.stop();
    await runPromise;
  });

  it("omits context on wire when Broker did not negotiate the context feature", async () => {
    const consumer = new FakeConsumer(["visualization", "live_transcript"]);
    const controller = new DesktopDictationController({
      application: { id: "t3-code", name: "T3 Code" },
      connect: async () => consumer,
      send: () => {},
      reportError: () => {},
      getFocusedWindowId: () => 1,
      hasListener: () => true,
    });

    const runPromise = controller.runOnce();
    await Promise.resolve();
    controller.listen(1);

    await controller.start(1, { field_kind: "prompt", before_cursor: "secret-free" });
    expect(consumer.startMock).toHaveBeenCalledWith(undefined);
    await controller.updateContext(1, "s-start", {
      field_kind: "prompt",
      before_cursor: "updated",
    });
    expect(consumer.contextMock).not.toHaveBeenCalled();

    controller.stop();
    await runPromise;
  });

  it("broadcasts disconnected and clears active routes on abrupt EOF (DictationDisconnectedError)", async () => {
    const consumer = new FakeConsumer();
    const sent: Array<{ windowId: number; event: DesktopDictationEvent }> = [];
    const controller = new DesktopDictationController({
      application: { id: "t3-code", name: "T3 Code" },
      connect: async () => consumer,
      send: (windowId, event) => sent.push({ windowId, event }),
      reportError: () => {},
      getFocusedWindowId: () => 1,
      hasListener: () => true,
    });

    const runPromise = controller.runOnce();
    await Promise.resolve();
    controller.listen(1);
    await controller.start(1);
    expect(controller.routes.visibleTo("s-start", 1)).toBe(true);

    consumer.crash(makeDisconnectedError("broker died"));
    await runPromise;

    expect(controller.routes.visibleTo("s-start", 1)).toBe(false);
    expect(sent.at(-1)).toEqual({
      windowId: 1,
      event: { kind: "disconnected", code: "eof", message: "broker died" },
    });
  });

  it("negotiates live_transcript_edit, forwards validated edits and acked_edit_revision/last_edit_revision, and swallows late race errors gracefully", async () => {
    expect(DDP_CONSUMER_FEATURES).toContain("live_transcript_edit");
    const consumer = new FakeConsumer();
    consumer.claimMock.mockResolvedValueOnce({
      session: "s-rev2",
      provider: "Capture ASR",
      // Capture provider omits both live_transcript_edit and context; downstream processor uses them!
      features: ["visualization", "live_transcript", "end_intent"],
      status: { phase: "capturing", state: "ok", stalled: false },
      latest_transcript: {
        revision: 2,
        stable: "Draft ",
        tentative: "text",
        acked_edit_revision: 3,
      },
      last_edit_revision: 4,
    });
    const sent: Array<{ windowId: number; event: DesktopDictationEvent }> = [];
    const errors: Array<{ session: string; error: string }> = [];
    const controller = new DesktopDictationController({
      application: { id: "t3-code", name: "T3 Code" },
      connect: async () => consumer,
      send: (windowId, event) => sent.push({ windowId, event }),
      reportError: (session, error) => errors.push({ session, error }),
      getFocusedWindowId: () => 1,
      hasListener: () => true,
    });

    const runPromise = controller.runOnce();
    await Promise.resolve();
    controller.listen(1);

    const structuredContext = {
      field_kind: "comment",
      language: "markdown",
      location: "Citation comment",
      title: "DDP Rev2 Thread",
      summary: "Reviewing live transcript edits",
      before_cursor: "Fix ",
      selected: "",
      after_cursor: "",
      items: [
        { kind: "conversation_turn", role: "user", text: "Let's check DDP Rev2." },
        {
          kind: "quoted_excerpt",
          role: "assistant",
          label: "Quoted passage being commented on",
          text: "Broker stores latest_context",
        },
      ],
      vocabulary: ["LiveTranscriptEdit", "DictationContext"],
    } as const;

    const claimed = await controller.claim(1, structuredContext);
    expect(claimed.ok).toBe(true);
    if (claimed.ok) {
      expect(claimed.snapshot.last_edit_revision).toBe(4);
    }
    expect(consumer.claimMock).toHaveBeenCalledWith(structuredContext);
    expect(sent.at(-1)?.event).toMatchObject({
      kind: "active",
      session: "s-rev2",
      lastEditRevision: 4,
      latestTranscript: { revision: 2, acked_edit_revision: 3 },
    });

    // Asymmetric context updates and move push context even when session.features omits "context".
    await controller.updateContext(1, "s-rev2", {
      field_kind: "prompt",
      title: "DDP Rev2 Thread",
      before_cursor: "Updated ",
    });
    expect(consumer.contextMock).toHaveBeenCalledWith("s-rev2", {
      field_kind: "prompt",
      title: "DDP Rev2 Thread",
      before_cursor: "Updated ",
    });
    controller.move(1, "s-rev2", { field_kind: "prompt", before_cursor: "Moved " });
    expect(consumer.contextMock).toHaveBeenLastCalledWith("s-rev2", {
      field_kind: "prompt",
      before_cursor: "Moved ",
    });

    // Asymmetric liveTranscriptEdit forwards validated edits and ignores invalid inputs.
    await controller.liveTranscriptEdit(1, "s-rev2", {
      edit_revision: 0,
      base_revision: 2,
      text: "invalid rev",
    });
    await controller.liveTranscriptEdit(1, "s-rev2", {
      edit_revision: 5,
      base_revision: -1,
      text: "invalid base",
    });
    expect(consumer.liveTranscriptEditMock).not.toHaveBeenCalled();

    await controller.liveTranscriptEdit(1, "s-rev2", {
      edit_revision: 5,
      base_revision: 2,
      text: "Draft RFC-Draft",
    });
    expect(consumer.liveTranscriptEditMock).toHaveBeenCalledWith("s-rev2", {
      edit_revision: 5,
      base_revision: 2,
      text: "Draft RFC-Draft",
    });

    // Late edit racing with invalid_state / unknown_session / unsupported_feature does not throw or report error.
    for (const code of ["invalid_state", "unknown_session", "unsupported_feature"] as const) {
      consumer.liveTranscriptEditMock.mockRejectedValueOnce(makeApiError(code, "race"));
      await expect(
        controller.liveTranscriptEdit(1, "s-rev2", {
          edit_revision: 6,
          base_revision: 2,
          text: "Late edit",
        }),
      ).resolves.toBeUndefined();
    }
    expect(errors).toEqual([]);

    // Forward acked_edit_revision on live_transcript and final transcript events.
    consumer.push({
      event: "live_transcript",
      session: "s-rev2",
      transcript: {
        revision: 3,
        stable: "Draft RFC-Draft ",
        tentative: "now",
        acked_edit_revision: 5,
      },
    });
    consumer.push({
      event: "transcript",
      session: "s-rev2",
      transcript: {
        text: "Draft RFC-Draft now.",
        submit: false,
        acked_edit_revision: 5,
      },
    });
    await vi.waitFor(() => {
      expect(sent).toContainEqual({
        windowId: 1,
        event: {
          kind: "live_transcript",
          session: "s-rev2",
          transcript: {
            revision: 3,
            stable: "Draft RFC-Draft ",
            tentative: "now",
            acked_edit_revision: 5,
          },
        },
      });
      expect(sent).toContainEqual({
        windowId: 1,
        event: {
          kind: "transcript",
          session: "s-rev2",
          transcript: {
            text: "Draft RFC-Draft now.",
            submit: false,
            acked_edit_revision: 5,
          },
        },
      });
    });

    controller.stop();
    await runPromise;
  });
});
