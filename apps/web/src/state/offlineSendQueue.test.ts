import { scopedThreadKey, scopeThreadRef } from "@t3tools/client-runtime/environment";
import { EnvironmentId, MessageId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { describe, expect, it } from "vite-plus/test";

import {
  canSendQueuedItemAtIndex,
  computeSendBarrierIndex,
  createOfflineSendQueueController,
  OFFLINE_SEND_QUEUE_STORAGE_KEY,
  type OfflineQueuedMessage,
  type OfflineSendDispatchResult,
  type OfflineSendQueueStorage,
} from "./offlineSendQueue";

const ENV_ID = EnvironmentId.make("env:offline-test");
const THREAD_ID = ThreadId.make("thread:offline-test");
const SECOND_THREAD_ID = ThreadId.make("thread:offline-test-2");
const THREAD_REF = scopeThreadRef(ENV_ID, THREAD_ID);
const SECOND_THREAD_REF = scopeThreadRef(ENV_ID, SECOND_THREAD_ID);
const THREAD_KEY = scopedThreadKey(THREAD_REF);
const SECOND_THREAD_KEY = scopedThreadKey(SECOND_THREAD_REF);

const MODEL_SELECTION: ModelSelection = {
  instanceId: ProviderInstanceId.make("codex"),
  model: "gpt-5.4",
};

interface PendingDispatch {
  readonly item: OfflineQueuedMessage;
  readonly resolve: (result: OfflineSendDispatchResult) => void;
}

function makeMemoryStorage(): OfflineSendQueueStorage & {
  readonly data: Map<string, string>;
} {
  const data = new Map<string, string>();
  return {
    data,
    getItem: (key) => data.get(key) ?? null,
    setItem: (key, value) => {
      data.set(key, value);
    },
    removeItem: (key) => {
      data.delete(key);
    },
  };
}

function createHarness(options?: { readonly storage?: OfflineSendQueueStorage | null }) {
  const dispatched: OfflineQueuedMessage[] = [];
  const pending: PendingDispatch[] = [];
  let seq = 0;

  const controller = createOfflineSendQueueController({
    storage: options?.storage ?? null,
    createId: () => `item-${++seq}`,
    createMessageId: () => MessageId.make(`msg-${seq}`),
    now: () => `2026-10-27T12:00:0${seq}.000Z`,
    dispatchItem: (item) => {
      dispatched.push(item);
      const deferred = Promise.withResolvers<OfflineSendDispatchResult>();
      pending.push({ item, resolve: deferred.resolve });
      return deferred.promise;
    },
  });

  const enqueueText = (text: string, threadRef = THREAD_REF) =>
    controller.enqueue({
      threadRef,
      text,
      modelSelection: MODEL_SELECTION,
      runtimeMode: "full-access",
      interactionMode: "default",
      deliveryIntent: "queue",
    });

  const flushMicrotasks = async () => {
    for (let i = 0; i < 6; i += 1) {
      await Promise.resolve();
    }
  };

  const resolveNext = async (result: OfflineSendDispatchResult = { status: "sent" }) => {
    const next = pending.shift();
    if (!next) throw new Error("No pending dispatch to resolve");
    next.resolve(result);
    await flushMicrotasks();
    return next.item;
  };

  return {
    controller,
    dispatched,
    pending,
    enqueueText,
    flushMicrotasks,
    resolveNext,
  };
}

describe("offlineSendQueue", () => {
  it("queues messages while disconnected, drains strictly FIFO on reconnect, and preserves head item on mid-drain disconnect", async () => {
    const { controller, dispatched, pending, enqueueText, resolveNext, flushMicrotasks } =
      createHarness();

    const first = enqueueText("First offline message");
    const second = enqueueText("Second offline message");
    const third = enqueueText("Third offline message");
    const otherThreadItem = enqueueText("Other thread message", SECOND_THREAD_REF);

    expect(dispatched).toHaveLength(0);
    expect(controller.getItems(THREAD_KEY).map((item) => item.id)).toEqual([
      first.id,
      second.id,
      third.id,
    ]);
    expect(controller.getItems(SECOND_THREAD_KEY).map((item) => item.id)).toEqual([
      otherThreadItem.id,
    ]);

    // Reconnect starts draining index 0 only (strict FIFO, awaiting confirmation before index 1).
    controller.setEnvironmentConnected(ENV_ID, true);
    await flushMicrotasks();

    const mainDispatches = () =>
      dispatched.filter((item) => item.threadRef.threadId === THREAD_ID).map((item) => item.text);
    expect(mainDispatches()).toEqual(["First offline message"]);
    expect(controller.getItems(THREAD_KEY)[0]?.status).toBe("sending");

    // Simulate connection drop mid-send on first item: first item must stay at head, second must NOT send.
    controller.setEnvironmentConnected(ENV_ID, false);
    const firstPendingIndex = pending.findIndex((entry) => entry.item.id === first.id);
    const [firstPending] = pending.splice(firstPendingIndex, 1);
    firstPending!.resolve({ status: "disconnected", error: "Connection dropped" });
    await flushMicrotasks();

    expect(mainDispatches()).toEqual(["First offline message"]);
    expect(controller.getItems(THREAD_KEY).map((item) => item.text)).toEqual([
      "First offline message",
      "Second offline message",
      "Third offline message",
    ]);
    expect(controller.getItems(THREAD_KEY)[0]?.status).toBe("retry_pending");
    expect(controller.getItems(THREAD_KEY)[0]?.failureKind).toBe("disconnected");
    expect(controller.getItems(THREAD_KEY)[0]?.retryCount).toBe(1);

    // Finish the other thread's pending dispatch as disconnected too so pending is clean.
    while (pending.length > 0) {
      await resolveNext({ status: "disconnected" });
    }

    // Reconnect again: retries item 0 first, then drains 1, then 2 strictly in FIFO order.
    controller.setEnvironmentConnected(ENV_ID, true);
    await flushMicrotasks();

    expect(mainDispatches()).toEqual(["First offline message", "First offline message"]);
    const resolveForThread = async (expectedText: string) => {
      const idx = pending.findIndex(
        (entry) => entry.item.threadRef.threadId === THREAD_ID && entry.item.text === expectedText,
      );
      expect(idx).toBeGreaterThanOrEqual(0);
      const [entry] = pending.splice(idx, 1);
      entry!.resolve({ status: "sent" });
      await flushMicrotasks();
    };

    await resolveForThread("First offline message");
    expect(mainDispatches()).toEqual([
      "First offline message",
      "First offline message",
      "Second offline message",
    ]);

    await resolveForThread("Second offline message");
    expect(mainDispatches()).toEqual([
      "First offline message",
      "First offline message",
      "Second offline message",
      "Third offline message",
    ]);

    await resolveForThread("Third offline message");
    expect(controller.getItems(THREAD_KEY)).toHaveLength(0);
  });

  it("enforces the editing barrier: allows items strictly before editIdx and blocks editIdx and all items after it", async () => {
    const { controller, dispatched, enqueueText, resolveNext, flushMicrotasks } = createHarness();

    const i0 = enqueueText("Message 0");
    const i1 = enqueueText("Message 1");
    const i2 = enqueueText("Message 2");
    const i3 = enqueueText("Message 3");

    // Begin editing index 1 before reconnecting.
    expect(controller.beginEdit(THREAD_KEY, i1.id)).toBe(true);
    expect(controller.getSendBarrierIndex(THREAD_KEY)).toBe(1);
    expect(canSendQueuedItemAtIndex(0, controller.getSendBarrierIndex(THREAD_KEY))).toBe(true);
    expect(canSendQueuedItemAtIndex(1, controller.getSendBarrierIndex(THREAD_KEY))).toBe(false);
    expect(canSendQueuedItemAtIndex(2, controller.getSendBarrierIndex(THREAD_KEY))).toBe(false);
    expect(canSendQueuedItemAtIndex(3, controller.getSendBarrierIndex(THREAD_KEY))).toBe(false);

    // Reconnect: ONLY item 0 drains.
    controller.setEnvironmentConnected(ENV_ID, true);
    await flushMicrotasks();
    expect(dispatched.map((item) => item.id)).toEqual([i0.id]);

    // Item 0 finishes and shifts out: queue is now [i1, i2, i3], editIdx shifted to 0 -> draining PAUSES!
    await resolveNext({ status: "sent" });
    expect(controller.getItems(THREAD_KEY).map((item) => item.id)).toEqual([i1.id, i2.id, i3.id]);
    expect(controller.getSendBarrierIndex(THREAD_KEY)).toBe(0);
    expect(dispatched.map((item) => item.id)).toEqual([i0.id]);

    // Saving empty/whitespace text is rejected and keeps the editing barrier up.
    expect(controller.saveEdit(THREAD_KEY, i1.id, "   \n  ")).toEqual({
      ok: false,
      reason: "empty",
    });
    await flushMicrotasks();
    expect(controller.getThreadState(THREAD_KEY).editingItemId).toBe(i1.id);
    expect(dispatched.map((item) => item.id)).toEqual([i0.id]);

    // Saving updated text lifts the barrier and immediately resumes FIFO draining with updated text!
    const saveResult = controller.saveEdit(THREAD_KEY, i1.id, "Updated Message 1");
    expect(saveResult.ok).toBe(true);
    await flushMicrotasks();
    expect(dispatched.map((item) => item.text)).toEqual(["Message 0", "Updated Message 1"]);

    await resolveNext({ status: "sent" });
    expect(dispatched.map((item) => item.text)).toEqual([
      "Message 0",
      "Updated Message 1",
      "Message 2",
    ]);

    await resolveNext({ status: "sent" });
    expect(dispatched.map((item) => item.text)).toEqual([
      "Message 0",
      "Updated Message 1",
      "Message 2",
      "Message 3",
    ]);

    await resolveNext({ status: "sent" });
    expect(controller.getItems(THREAD_KEY)).toHaveLength(0);
  });

  it("resumes draining immediately when editing is cancelled", async () => {
    const { controller, dispatched, enqueueText, resolveNext, flushMicrotasks } = createHarness();
    const i0 = enqueueText("Keep original");
    enqueueText("Follow up");

    controller.beginEdit(THREAD_KEY, i0.id);
    controller.setEnvironmentConnected(ENV_ID, true);
    await flushMicrotasks();
    expect(dispatched).toHaveLength(0);

    controller.cancelEdit(THREAD_KEY);
    await flushMicrotasks();
    expect(dispatched.map((item) => item.text)).toEqual(["Keep original"]);

    await resolveNext({ status: "sent" });
    expect(dispatched.map((item) => item.text)).toEqual(["Keep original", "Follow up"]);
    await resolveNext({ status: "sent" });
    expect(controller.getItems(THREAD_KEY)).toHaveLength(0);
  });

  it("enforces the dual-position drag barrier when dragging UP (over slot 1 and over slot 0)", async () => {
    const { controller, dispatched, enqueueText, resolveNext, flushMicrotasks } = createHarness();

    const items = [0, 1, 2, 3, 4].map((idx) => enqueueText(`Msg ${idx}`));

    // On pointerdown on index 3 (before moving), barrier is immediately 3.
    expect(controller.beginDrag(THREAD_KEY, items[3]!.id)).toBe(true);
    expect(controller.getSendBarrierIndex(THREAD_KEY)).toBe(3);

    // Drag UP over drop slot 1 -> barrier is min(3, 1) = 1. ONLY 0 can send; 1, 2, 3, 4 are ALL blocked.
    controller.updateDragTarget(THREAD_KEY, 1);
    expect(controller.getSendBarrierIndex(THREAD_KEY)).toBe(1);
    expect(canSendQueuedItemAtIndex(0, controller.getSendBarrierIndex(THREAD_KEY))).toBe(true);
    expect(canSendQueuedItemAtIndex(1, controller.getSendBarrierIndex(THREAD_KEY))).toBe(false);
    expect(canSendQueuedItemAtIndex(2, controller.getSendBarrierIndex(THREAD_KEY))).toBe(false);
    expect(canSendQueuedItemAtIndex(3, controller.getSendBarrierIndex(THREAD_KEY))).toBe(false);
    expect(canSendQueuedItemAtIndex(4, controller.getSendBarrierIndex(THREAD_KEY))).toBe(false);

    // Drag further UP over drop slot 0 -> barrier is min(3, 0) = 0 -> NOTHING can send!
    controller.updateDragTarget(THREAD_KEY, 0);
    expect(controller.getSendBarrierIndex(THREAD_KEY)).toBe(0);

    controller.setEnvironmentConnected(ENV_ID, true);
    await flushMicrotasks();
    expect(dispatched).toHaveLength(0);

    // Move drop slot back down to 1 -> barrier relaxes to min(3, 1) = 1 -> ONLY item 0 starts sending!
    controller.updateDragTarget(THREAD_KEY, 1);
    await flushMicrotasks();
    expect(dispatched.map((item) => item.text)).toEqual(["Msg 0"]);

    // Once item 0 finishes and shifts out, originIndex=2 and dropIndex=0 -> barrier becomes 0 -> draining stops!
    await resolveNext({ status: "sent" });
    expect(controller.getThreadState(THREAD_KEY).dragState).toEqual({
      itemId: items[3]!.id,
      originIndex: 2,
      dropIndex: 0,
    });
    expect(controller.getSendBarrierIndex(THREAD_KEY)).toBe(0);
    expect(dispatched.map((item) => item.text)).toEqual(["Msg 0"]);
  });

  it("enforces the dual-position drag barrier when dragging DOWN", async () => {
    const { controller, dispatched, enqueueText, resolveNext, flushMicrotasks } = createHarness();

    const items = [0, 1, 2, 3, 4].map((idx) => enqueueText(`Msg ${idx}`));

    // Drag index 1 DOWN over slot 3 -> barrier is min(1, 3) = 1. ONLY 0 can send; 1, 2, 3, 4 are ALL blocked.
    controller.beginDrag(THREAD_KEY, items[1]!.id);
    controller.updateDragTarget(THREAD_KEY, 3);
    expect(controller.getSendBarrierIndex(THREAD_KEY)).toBe(1);
    expect(canSendQueuedItemAtIndex(0, controller.getSendBarrierIndex(THREAD_KEY))).toBe(true);
    expect(canSendQueuedItemAtIndex(1, controller.getSendBarrierIndex(THREAD_KEY))).toBe(false);
    expect(canSendQueuedItemAtIndex(2, controller.getSendBarrierIndex(THREAD_KEY))).toBe(false);
    expect(canSendQueuedItemAtIndex(3, controller.getSendBarrierIndex(THREAD_KEY))).toBe(false);
    expect(canSendQueuedItemAtIndex(4, controller.getSendBarrierIndex(THREAD_KEY))).toBe(false);

    controller.setEnvironmentConnected(ENV_ID, true);
    await flushMicrotasks();
    expect(dispatched.map((item) => item.text)).toEqual(["Msg 0"]);

    // Item 0 shifts out -> remaining [1, 2, 3, 4], originIndex=0, dropIndex=2 -> barrier=0 -> PAUSED!
    await resolveNext({ status: "sent" });
    expect(controller.getSendBarrierIndex(THREAD_KEY)).toBe(0);
    expect(dispatched.map((item) => item.text)).toEqual(["Msg 0"]);

    // Commit drag -> Msg 1 moves from 0 to 2 -> [Msg 2, Msg 3, Msg 1, Msg 4] -> immediately drains Msg 2!
    controller.commitDrag(THREAD_KEY);
    await flushMicrotasks();
    expect(controller.getItems(THREAD_KEY).map((item) => item.text)).toEqual([
      "Msg 2",
      "Msg 3",
      "Msg 1",
      "Msg 4",
    ]);
    expect(dispatched.map((item) => item.text)).toEqual(["Msg 0", "Msg 2"]);
  });

  it("decrements both originIndex and dropIndex when head items shift out during an active drag", async () => {
    const { controller, dispatched, enqueueText, resolveNext, flushMicrotasks } = createHarness();

    const items = [0, 1, 2, 3, 4].map((idx) => enqueueText(`Msg ${idx}`));

    // Drag index 3 over slot 2 -> barrier is min(3, 2) = 2 -> items 0 and 1 can send sequentially, 2, 3, 4 cannot!
    controller.beginDrag(THREAD_KEY, items[3]!.id);
    controller.updateDragTarget(THREAD_KEY, 2);
    expect(controller.getSendBarrierIndex(THREAD_KEY)).toBe(2);

    controller.setEnvironmentConnected(ENV_ID, true);
    await flushMicrotasks();
    expect(dispatched.map((item) => item.text)).toEqual(["Msg 0"]);

    // Item 0 sends and shifts out -> remaining [1, 2, 3, 4], originIndex=2, dropIndex=1 -> barrier=1!
    await resolveNext({ status: "sent" });
    expect(controller.getItems(THREAD_KEY).map((item) => item.text)).toEqual([
      "Msg 1",
      "Msg 2",
      "Msg 3",
      "Msg 4",
    ]);
    expect(controller.getThreadState(THREAD_KEY).dragState).toEqual({
      itemId: items[3]!.id,
      originIndex: 2,
      dropIndex: 1,
    });
    expect(controller.getSendBarrierIndex(THREAD_KEY)).toBe(1);
    expect(dispatched.map((item) => item.text)).toEqual(["Msg 0", "Msg 1"]);

    // Item 1 sends and shifts out -> remaining [2, 3, 4], originIndex=1, dropIndex=0 -> barrier=0 -> STOPS CLEANLY!
    await resolveNext({ status: "sent" });
    expect(controller.getItems(THREAD_KEY).map((item) => item.text)).toEqual([
      "Msg 2",
      "Msg 3",
      "Msg 4",
    ]);
    expect(controller.getThreadState(THREAD_KEY).dragState).toEqual({
      itemId: items[3]!.id,
      originIndex: 1,
      dropIndex: 0,
    });
    expect(controller.getSendBarrierIndex(THREAD_KEY)).toBe(0);
    expect(dispatched.map((item) => item.text)).toEqual(["Msg 0", "Msg 1"]);
  });

  it("handles combined edit + drag barrier, drag commit reordering + drain, and drag cancel restoring order + drain", async () => {
    const { controller, dispatched, enqueueText, resolveNext, flushMicrotasks } = createHarness();

    const items = [0, 1, 2, 3, 4].map((idx) => enqueueText(`Msg ${idx}`));

    // Edit index 3 AND drag index 4 over slot 1 -> combined barrier = min(3, min(4, 1)) = 1.
    controller.beginEdit(THREAD_KEY, items[3]!.id);
    controller.beginDrag(THREAD_KEY, items[4]!.id);
    controller.updateDragTarget(THREAD_KEY, 1);
    expect(computeSendBarrierIndex(controller.getThreadState(THREAD_KEY))).toBe(1);

    // Cancel drag restores order [0, 1, 2, 3, 4], leaving edit barrier at 3!
    controller.cancelDrag(THREAD_KEY);
    expect(controller.getItems(THREAD_KEY).map((item) => item.text)).toEqual([
      "Msg 0",
      "Msg 1",
      "Msg 2",
      "Msg 3",
      "Msg 4",
    ]);
    expect(controller.getSendBarrierIndex(THREAD_KEY)).toBe(3);

    // Cancel edit too, then test drag commit + immediate resume drain in the NEW order.
    controller.cancelEdit(THREAD_KEY);
    controller.beginDrag(THREAD_KEY, items[2]!.id);
    controller.updateDragTarget(THREAD_KEY, 0);
    controller.setEnvironmentConnected(ENV_ID, true);
    await flushMicrotasks();
    expect(dispatched).toHaveLength(0);

    // Commit drag moves Msg 2 to index 0 -> [Msg 2, Msg 0, Msg 1, Msg 3, Msg 4] -> immediately drains Msg 2!
    controller.commitDrag(THREAD_KEY);
    await flushMicrotasks();
    expect(dispatched.map((item) => item.text)).toEqual(["Msg 2"]);

    // Hold Msg 3 over slot 1 while Msg 2 is in flight, then press Escape (cancelDrag) after Msg 2 finishes.
    controller.beginDrag(THREAD_KEY, items[3]!.id);
    controller.updateDragTarget(THREAD_KEY, 1);
    await resolveNext({ status: "sent" });
    // After Msg 2 shifts out, remaining is [Msg 0, Msg 1, Msg 3, Msg 4], dropIndex shifted 1 -> 0 -> barrier 0.
    expect(dispatched.map((item) => item.text)).toEqual(["Msg 2"]);

    // Cancelling drag preserves original order [Msg 0, Msg 1, Msg 3, Msg 4] and resumes draining Msg 0 immediately!
    controller.cancelDrag(THREAD_KEY);
    await flushMicrotasks();
    expect(dispatched.map((item) => item.text)).toEqual(["Msg 2", "Msg 0"]);
  });

  it("mirrors serializable text/context items to sessionStorage without losing in-memory File attachments", () => {
    const storage = makeMemoryStorage();
    const { controller } = createHarness({ storage });

    const file = new File(["hello"], "note.txt", { type: "text/plain" });
    controller.enqueue({
      threadRef: THREAD_REF,
      text: "Check attached file",
      files: [
        {
          type: "file",
          id: "file-1",
          name: "note.txt",
          mimeType: "text/plain",
          sizeBytes: 5,
          file,
        },
      ],
      modelSelection: MODEL_SELECTION,
      runtimeMode: "full-access",
      interactionMode: "default",
    });

    // In-memory store preserves the File attachment intact.
    expect(controller.getItems(THREAD_KEY)[0]?.files[0]?.file).toBe(file);

    // sessionStorage holds the serializable text/metadata snapshot.
    const raw = storage.data.get(OFFLINE_SEND_QUEUE_STORAGE_KEY);
    expect(raw).toBeDefined();

    // A fresh controller simulating a page reload hydrates the serializable item cleanly.
    const reloaded = createOfflineSendQueueController({
      storage,
      dispatchItem: async () => ({ status: "sent" }),
    });
    expect(reloaded.getItems(THREAD_KEY)).toHaveLength(1);
    expect(reloaded.getItems(THREAD_KEY)[0]?.text).toBe("Check attached file");
    expect(reloaded.getItems(THREAD_KEY)[0]?.files).toEqual([]);
  });
});
