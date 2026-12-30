import "~/index.css";

import { scopedThreadKey, scopeThreadRef } from "@t3tools/client-runtime/environment";
import { EnvironmentId, MessageId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { useState } from "react";
import { expect, it } from "vite-plus/test";
import { userEvent } from "vite-plus/test/browser";

import { act, render } from "../../../test/render";
import {
  createOfflineSendQueueController,
  type OfflineQueuedMessage,
  type OfflineSendDispatchResult,
} from "../../state/offlineSendQueue";
import { SharedTooltipProvider } from "../ui/shared-tooltip";
import { ComposerPrimaryActions } from "./ComposerPrimaryActions";
import { OfflineSendQueueList } from "./OfflineSendQueueList";

const ENV_ID = EnvironmentId.make("env:browser-offline");
const THREAD_ID = ThreadId.make("thread:browser-offline");
const THREAD_REF = scopeThreadRef(ENV_ID, THREAD_ID);
const THREAD_KEY = scopedThreadKey(THREAD_REF);

const MODEL_SELECTION: ModelSelection = {
  instanceId: ProviderInstanceId.make("codex"),
  model: "gpt-5.4",
};

interface PendingDispatch {
  readonly item: OfflineQueuedMessage;
  readonly resolve: (result: OfflineSendDispatchResult) => void;
}

function createBrowserHarness() {
  const dispatched: OfflineQueuedMessage[] = [];
  const pending: PendingDispatch[] = [];
  let seq = 0;

  const controller = createOfflineSendQueueController({
    storage: null,
    createId: () => `browser-item-${++seq}`,
    createMessageId: () => MessageId.make(`browser-msg-${seq}`),
    now: () => `2026-10-27T12:00:0${seq}.000Z`,
    dispatchItem: (item) => {
      dispatched.push(item);
      const deferred = Promise.withResolvers<OfflineSendDispatchResult>();
      pending.push({ item, resolve: deferred.resolve });
      return deferred.promise;
    },
  });

  const enqueueText = (text: string) =>
    controller.enqueue({
      threadRef: THREAD_REF,
      text,
      modelSelection: MODEL_SELECTION,
      runtimeMode: "full-access",
      interactionMode: "default",
      deliveryIntent: "queue",
    });

  const resolveNext = async (result: OfflineSendDispatchResult = { status: "sent" }) => {
    await expect.poll(() => pending.length).toBeGreaterThan(0);
    const next = pending.shift()!;
    await act(async () => {
      next.resolve(result);
      await Promise.resolve();
      await Promise.resolve();
    });
    return next.item;
  };

  return {
    controller,
    dispatched,
    pending,
    enqueueText,
    resolveNext,
  };
}

function OfflineComposerHarness(props: {
  readonly controller: ReturnType<typeof createOfflineSendQueueController>;
  readonly connected: boolean;
}) {
  const [draft, setDraft] = useState("");
  const submitDraft = () => {
    const trimmed = draft.trim();
    if (!trimmed) return;
    props.controller.enqueue({
      threadRef: THREAD_REF,
      text: trimmed,
      modelSelection: MODEL_SELECTION,
      runtimeMode: "full-access",
      interactionMode: "default",
      deliveryIntent: "auto",
    });
    setDraft("");
  };
  return (
    <SharedTooltipProvider>
      <div className="mx-auto flex w-full max-w-xl flex-col gap-4 p-4">
        <OfflineSendQueueList
          threadKey={THREAD_KEY}
          isConnected={props.connected}
          controller={props.controller}
        />
        <form
          onSubmit={(event) => {
            event.preventDefault();
            submitDraft();
          }}
          className="flex items-center gap-2"
        >
          <input
            aria-label="Message composer"
            value={draft}
            onChange={(event) => setDraft(event.target.value)}
            className="flex-1 rounded border px-2 py-1"
          />
          <ComposerPrimaryActions
            compact={false}
            canOperateThread={false}
            pendingAction={null}
            isRunning={false}
            canInterrupt={false}
            isSendBusy={false}
            sendDisabledReason={null}
            isEnvironmentUnavailable={false}
            isOffline={!props.connected}
            isPreparingWorktree={false}
            hasSendableContent={draft.trim().length > 0}
            onPreviousPendingQuestion={() => undefined}
            onInterrupt={() => undefined}
          />
        </form>
      </div>
    </SharedTooltipProvider>
  );
}

it("queues messages in the UI while disconnected instead of blocking send, then drains FIFO on reconnect", async () => {
  const { controller, dispatched, resolveNext } = createBrowserHarness();
  await using screen = await render(
    <OfflineComposerHarness controller={controller} connected={false} />,
  );

  const input = screen.getByRole("textbox", { name: "Message composer" });
  const sendButton = screen.getByRole("button", { name: "Queue message" });

  // Typing enables the offline Queue message button even when disconnected.
  await userEvent.fill(input, "First offline prompt");
  await expect.element(sendButton).toBeEnabled();
  await userEvent.click(sendButton);

  // Composer clears and message appears immediately as queued while offline.
  await expect.element(input).toHaveValue("");
  await expect.element(screen.getByText("First offline prompt", { exact: true })).toBeVisible();
  await expect.element(screen.getByText("Waiting for connection", { exact: true })).toBeVisible();
  expect(dispatched).toHaveLength(0);

  // Submitting via Enter also queues while disconnected.
  await userEvent.fill(input, "Second offline prompt");
  await userEvent.keyboard("{Enter}");
  await expect.element(input).toHaveValue("");
  await expect.element(screen.getByText("Second offline prompt", { exact: true })).toBeVisible();
  expect(dispatched).toHaveLength(0);

  // Reconnecting drains strictly FIFO (index 0 first, waiting before index 1).
  await screen.rerender(<OfflineComposerHarness controller={controller} connected />);
  await act(() => {
    controller.setEnvironmentConnected(ENV_ID, true);
  });

  await expect.poll(() => dispatched.map((item) => item.text)).toEqual(["First offline prompt"]);
  await expect.element(screen.getByText("Sending", { exact: true })).toBeVisible();

  await resolveNext({ status: "sent" });
  await expect
    .poll(() => dispatched.map((item) => item.text))
    .toEqual(["First offline prompt", "Second offline prompt"]);
  await expect
    .element(screen.getByText("First offline prompt", { exact: true }))
    .not.toBeInTheDocument();

  await resolveNext({ status: "sent" });
  await expect
    .element(screen.getByText("Second offline prompt", { exact: true }))
    .not.toBeInTheDocument();
});

it("inline editing updates a queued message, rejects empty save, and enforces the editing send barrier", async () => {
  const { controller, dispatched, enqueueText, resolveNext } = createBrowserHarness();
  const i0 = enqueueText("Msg 0");
  const i1 = enqueueText("Msg 1");
  const i2 = enqueueText("Msg 2");

  const renderList = (isConnected: boolean) => (
    <SharedTooltipProvider>
      <div className="mx-auto w-full max-w-xl p-4">
        <OfflineSendQueueList
          threadKey={THREAD_KEY}
          isConnected={isConnected}
          controller={controller}
        />
      </div>
    </SharedTooltipProvider>
  );

  await using screen = await render(renderList(false));

  // Click Edit on Msg 1 (index 1).
  const row1 = screen.container.querySelector(`[data-offline-queue-item="${i1.id}"]`)!;
  const editButton = row1.querySelector<HTMLButtonElement>(
    'button[aria-label="Edit queued message"]',
  )!;
  await userEvent.click(editButton);

  const editor = screen.getByRole("textbox", { name: "Edit queued message text" });
  await expect.element(editor).toBeVisible();
  await expect.element(editor).toHaveValue("Msg 1");

  // Barrier is at index 1: Msg 0 unblocked, Msg 1 and Msg 2 blocked.
  const section = screen.container.querySelector('[data-offline-send-queue="true"]')!;
  expect(section.getAttribute("data-send-barrier-index")).toBe("1");
  expect(
    screen.container
      .querySelector(`[data-offline-queue-item="${i0.id}"]`)
      ?.getAttribute("data-send-blocked"),
  ).toBe("false");
  expect(
    screen.container
      .querySelector(`[data-offline-queue-item="${i2.id}"]`)
      ?.getAttribute("data-send-blocked"),
  ).toBe("true");
  await expect.element(screen.getByText("Paused while editing", { exact: true })).toBeVisible();

  // Reconnect while editing Msg 1: ONLY Msg 0 drains.
  await screen.rerender(renderList(true));
  await act(() => {
    controller.setEnvironmentConnected(ENV_ID, true);
  });
  await expect.poll(() => dispatched.map((item) => item.text)).toEqual(["Msg 0"]);

  // Msg 0 finishes and shifts out -> Msg 1 is now at index 0 with barrier 0 -> draining PAUSES!
  await resolveNext({ status: "sent" });
  expect(section.getAttribute("data-send-barrier-index")).toBe("0");
  expect(dispatched.map((item) => item.text)).toEqual(["Msg 0"]);

  // Attempting to save whitespace-only text shows an error hint and keeps the barrier up.
  await userEvent.fill(editor, "   ");
  await userEvent.click(screen.getByRole("button", { name: "Save edited queued message" }));
  await expect
    .element(screen.getByText("Message cannot be empty. Remove it or cancel editing."))
    .toBeVisible();
  expect(dispatched.map((item) => item.text)).toEqual(["Msg 0"]);

  // Saving valid updated text lifts the barrier and drains updated Msg 1 then Msg 2.
  await userEvent.fill(editor, "Msg 1 revised");
  await userEvent.click(screen.getByRole("button", { name: "Save edited queued message" }));

  await expect.poll(() => dispatched.map((item) => item.text)).toEqual(["Msg 0", "Msg 1 revised"]);
  await resolveNext({ status: "sent" });
  await expect
    .poll(() => dispatched.map((item) => item.text))
    .toEqual(["Msg 0", "Msg 1 revised", "Msg 2"]);
  await resolveNext({ status: "sent" });
  expect(controller.getItems(THREAD_KEY)).toHaveLength(0);
});

it("mouse pointer drag-and-drop enforces the dual-position send barrier during drag and drains in the reordered order on mouseup", async () => {
  const { controller, dispatched, enqueueText, resolveNext } = createBrowserHarness();
  const items = [0, 1, 2, 3, 4].map((index) => enqueueText(`Item ${index}`));

  const renderList = (isConnected: boolean) => (
    <SharedTooltipProvider>
      <div className="mx-auto w-full max-w-xl p-4">
        <OfflineSendQueueList
          threadKey={THREAD_KEY}
          isConnected={isConnected}
          controller={controller}
        />
      </div>
    </SharedTooltipProvider>
  );

  await using screen = await render(renderList(false));

  const row = (index: number) =>
    screen.container.querySelector<HTMLLIElement>(
      `[data-offline-queue-item="${items[index]!.id}"]`,
    )!;
  const handle3 = screen.container.querySelector<HTMLButtonElement>(
    `[data-offline-queue-drag-handle="${items[3]!.id}"]`,
  )!;
  const section = () => screen.container.querySelector('[data-offline-send-queue="true"]')!;

  const handle3Rect = handle3.getBoundingClientRect();
  const row1Rect = row(1).getBoundingClientRect();

  // Pointerdown on item 3 immediately sets drag barrier at originIndex (3) before mouse moves.
  await act(() => {
    handle3.dispatchEvent(
      new PointerEvent("pointerdown", {
        bubbles: true,
        cancelable: true,
        button: 0,
        pointerId: 1,
        clientX: handle3Rect.left + handle3Rect.width / 2,
        clientY: handle3Rect.top + handle3Rect.height / 2,
      }),
    );
  });
  expect(section().getAttribute("data-send-barrier-index")).toBe("3");
  expect(row(3).getAttribute("data-dragging")).toBe("true");
  expect(row(3).getAttribute("data-send-blocked")).toBe("true");
  expect(row(4).getAttribute("data-send-blocked")).toBe("true");
  expect(row(2).getAttribute("data-send-blocked")).toBe("false");

  // Move mouse UP over item 1 -> dual-position barrier tightens to min(3, 1) = 1.
  await act(() => {
    window.dispatchEvent(
      new PointerEvent("pointermove", {
        bubbles: true,
        pointerId: 1,
        clientX: row1Rect.left + row1Rect.width / 2,
        clientY: row1Rect.top + row1Rect.height / 2,
      }),
    );
  });
  expect(section().getAttribute("data-send-barrier-index")).toBe("1");
  expect(screen.container.querySelector('[data-offline-queue-drop-indicator="1"]')).not.toBeNull();
  expect(row(0).getAttribute("data-send-blocked")).toBe("false");
  expect(row(1).getAttribute("data-send-blocked")).toBe("true");
  expect(row(2).getAttribute("data-send-blocked")).toBe("true");
  expect(row(3).getAttribute("data-send-blocked")).toBe("true");
  expect(row(4).getAttribute("data-send-blocked")).toBe("true");

  // Reconnect while STILL dragging item 3 over slot 1: ONLY Item 0 can send!
  await screen.rerender(renderList(true));
  await act(() => {
    controller.setEnvironmentConnected(ENV_ID, true);
  });
  await expect.poll(() => dispatched.map((item) => item.text)).toEqual(["Item 0"]);

  // Item 0 finishes and shifts out -> originIndex=2, dropIndex=0 -> barrier becomes 0 -> draining pauses!
  await resolveNext({ status: "sent" });
  expect(section().getAttribute("data-send-barrier-index")).toBe("0");
  expect(dispatched.map((item) => item.text)).toEqual(["Item 0"]);

  // Release mouse (pointerup): commits Item 3 to slot 0 ([Item 3, Item 1, Item 2, Item 4]) and resumes draining!
  await act(() => {
    window.dispatchEvent(
      new PointerEvent("pointerup", {
        bubbles: true,
        pointerId: 1,
        clientX: row1Rect.left + row1Rect.width / 2,
        clientY: row1Rect.top + row1Rect.height / 2,
      }),
    );
  });

  expect(controller.getItems(THREAD_KEY).map((item) => item.text)).toEqual([
    "Item 3",
    "Item 1",
    "Item 2",
    "Item 4",
  ]);
  await expect.poll(() => dispatched.map((item) => item.text)).toEqual(["Item 0", "Item 3"]);

  await resolveNext({ status: "sent" });
  await expect
    .poll(() => dispatched.map((item) => item.text))
    .toEqual(["Item 0", "Item 3", "Item 1"]);

  await resolveNext({ status: "sent" });
  await expect
    .poll(() => dispatched.map((item) => item.text))
    .toEqual(["Item 0", "Item 3", "Item 1", "Item 2"]);

  await resolveNext({ status: "sent" });
  await expect
    .poll(() => dispatched.map((item) => item.text))
    .toEqual(["Item 0", "Item 3", "Item 1", "Item 2", "Item 4"]);

  await resolveNext({ status: "sent" });
  expect(controller.getItems(THREAD_KEY)).toHaveLength(0);
});

it("cancels pointer drag on Escape, restores original order, and resumes draining", async () => {
  const { controller, dispatched, enqueueText, resolveNext } = createBrowserHarness();
  const items = ["Alpha", "Beta", "Gamma", "Delta"].map((text) => enqueueText(text));

  const renderList = (isConnected: boolean) => (
    <SharedTooltipProvider>
      <div className="mx-auto w-full max-w-xl p-4">
        <OfflineSendQueueList
          threadKey={THREAD_KEY}
          isConnected={isConnected}
          controller={controller}
        />
      </div>
    </SharedTooltipProvider>
  );

  await using screen = await render(renderList(false));

  const row = (index: number) =>
    screen.container.querySelector<HTMLLIElement>(
      `[data-offline-queue-item="${items[index]!.id}"]`,
    )!;
  const handle1 = screen.container.querySelector<HTMLButtonElement>(
    `[data-offline-queue-drag-handle="${items[1]!.id}"]`,
  )!;
  const handle1Rect = handle1.getBoundingClientRect();
  const row3Rect = row(3).getBoundingClientRect();

  // Drag Beta (index 1) DOWN over Delta (index 3) -> barrier is min(1, 3) = 1.
  await act(() => {
    handle1.dispatchEvent(
      new PointerEvent("pointerdown", {
        bubbles: true,
        cancelable: true,
        button: 0,
        pointerId: 2,
        clientX: handle1Rect.left + handle1Rect.width / 2,
        clientY: handle1Rect.top + handle1Rect.height / 2,
      }),
    );
    window.dispatchEvent(
      new PointerEvent("pointermove", {
        bubbles: true,
        pointerId: 2,
        clientX: row3Rect.left + row3Rect.width / 2,
        clientY: row3Rect.top + row3Rect.height / 2,
      }),
    );
  });

  expect(
    screen.container
      .querySelector('[data-offline-send-queue="true"]')
      ?.getAttribute("data-send-barrier-index"),
  ).toBe("1");
  expect(screen.container.querySelector('[data-offline-queue-drop-indicator="3"]')).not.toBeNull();

  // Reconnect: Alpha drains, then barrier becomes 0 and pauses before Beta.
  await screen.rerender(renderList(true));
  await act(() => {
    controller.setEnvironmentConnected(ENV_ID, true);
  });
  await expect.poll(() => dispatched.map((item) => item.text)).toEqual(["Alpha"]);
  await resolveNext({ status: "sent" });
  expect(dispatched.map((item) => item.text)).toEqual(["Alpha"]);

  // Escape cancels drag, keeps original order [Beta, Gamma, Delta], and immediately drains Beta.
  await act(() => {
    window.dispatchEvent(new KeyboardEvent("keydown", { key: "Escape", bubbles: true }));
  });

  expect(controller.getItems(THREAD_KEY).map((item) => item.text)).toEqual([
    "Beta",
    "Gamma",
    "Delta",
  ]);
  await expect.poll(() => dispatched.map((item) => item.text)).toEqual(["Alpha", "Beta"]);

  await resolveNext({ status: "sent" });
  await resolveNext({ status: "sent" });
  await resolveNext({ status: "sent" });
  expect(controller.getItems(THREAD_KEY)).toHaveLength(0);
});

it("supports double-click inline editing, Escape cancel, and deleting queued items", async () => {
  const { controller, enqueueText } = createBrowserHarness();
  const first = enqueueText("Double click me");
  const second = enqueueText("Remove me");

  await using screen = await render(
    <SharedTooltipProvider>
      <div className="mx-auto w-full max-w-xl p-4">
        <OfflineSendQueueList threadKey={THREAD_KEY} isConnected={false} controller={controller} />
      </div>
    </SharedTooltipProvider>,
  );

  // Double-click message text opens inline editor.
  await userEvent.dblClick(screen.getByText("Double click me", { exact: true }));
  const editor = screen.getByRole("textbox", { name: "Edit queued message text" });
  await expect.element(editor).toBeVisible();

  // Escape cancels editing cleanly.
  await userEvent.keyboard("{Escape}");
  await expect.element(editor).not.toBeInTheDocument();
  await expect.element(screen.getByText("Double click me", { exact: true })).toBeVisible();

  // Remove button deletes the second item.
  const secondRow = screen.container.querySelector(`[data-offline-queue-item="${second.id}"]`)!;
  const removeButton = secondRow.querySelector<HTMLButtonElement>(
    'button[aria-label="Remove queued message"]',
  )!;
  await userEvent.click(removeButton);

  await expect.element(screen.getByText("Remove me", { exact: true })).not.toBeInTheDocument();
  expect(controller.getItems(THREAD_KEY).map((item) => item.id)).toEqual([first.id]);
});
