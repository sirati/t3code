import { createRef, useState } from "react";
import { DictationIndicators } from "../components/DictationIndicators";
import {
  ComposerPromptEditorTiptap,
  type ComposerPromptEditorHandle,
} from "../components/ComposerPromptEditorTiptap";
import { I18nProvider } from "../i18n/I18nProvider";
import { findAssistantCitationSourceAnchor } from "./assistantTextSelection";
import { dictationState } from "./dictationState";
import { Editor } from "@tiptap/core";
import StarterKit from "@tiptap/starter-kit";
import { expect, it, vi } from "vite-plus/test";
import { act, fakeTimers, render } from "../../test/render";
import { page, userEvent } from "vite-plus/test/browser";
import { EnvironmentId, MessageId, ThreadId, type DesktopBridge } from "@t3tools/contracts";
import {
  serializeAssistantCitation,
  withAssistantCitationComment,
} from "@t3tools/shared/assistantCitations";
import { ToastProvider } from "../components/ui/toast";
import {
  captureDictationTarget,
  registerDictationEditor,
  startDictationTargets,
} from "./dictationTargets";
import { registerDictationTiptap } from "./dictationTiptap";
import "../index.css";

function pendingMove() {
  let resolve!: (revision: number) => void;
  let reject!: (error: unknown) => void;
  const promise = new Promise<number>((done, fail) => {
    resolve = done;
    reject = fail;
  });
  return { promise, resolve, reject };
}

function installDictationBridge(rejectOffer = false) {
  type Listener = Parameters<NonNullable<DesktopBridge["dictation"]>["onEvent"]>[0];
  let deliver: Listener = () => {};
  const acknowledge = vi.fn(async () => {});
  const cancel = vi.fn(async (_session: string) => {});
  const previous = Object.getOwnPropertyDescriptor(window, "desktopBridge");
  Object.defineProperty(window, "desktopBridge", {
    configurable: true,
    value: {
      dictation: {
        onEvent: (listener: Listener) => {
          deliver = listener;
          return () => {
            deliver = () => {};
          };
        },
        respond: async () => {
          if (rejectOffer) throw new Error("Disconnected");
        },
        move: async () => 1,
        acknowledge,
        cancel,
      },
    },
  });
  return {
    deliver: (event: Parameters<Listener>[0]) => deliver(event),
    acknowledge,
    cancel,
    [Symbol.dispose]() {
      if (previous) Object.defineProperty(window, "desktopBridge", previous);
      else Reflect.deleteProperty(window, "desktopBridge");
    },
  };
}

it("replaces the captured input selection after focus moves and submits its original form", async () => {
  const submit = vi.fn((event: React.FormEvent) => event.preventDefault());
  // router: false because these targets have no application navigation.
  await using screen = await render(
    <>
      <form onSubmit={submit}>
        <input aria-label="original" defaultValue="hello world" />
      </form>
      <input aria-label="other" />
    </>,
    { router: false },
  );
  const original = screen.getByRole("textbox", { name: "original" }).element() as HTMLInputElement;
  const other = screen.getByRole("textbox", { name: "other" }).element() as HTMLInputElement;
  original.focus();
  original.setSelectionRange(6, 11);
  const target = captureDictationTarget(document)!;
  other.focus();
  expect(target.apply("dictation", true)).toBe(true);
  expect(original.value).toBe("hello dictation");
  expect(other.value).toBe("");
  expect(document.activeElement).toBe(other);
  expect(submit).toHaveBeenCalledOnce();
  target.dispose();
});

it("fails if an ordinary input changed instead of replacing unrelated text", async () => {
  // router: false because this test only exercises DOM insertion ownership.
  await using screen = await render(<input aria-label="original" defaultValue="old draft" />, {
    router: false,
  });
  const input = screen.getByRole("textbox").element() as HTMLInputElement;
  input.focus();
  const target = captureDictationTarget(document)!;
  input.value = "new draft";
  expect(target.apply("speech", false)).toBe(false);
  expect(input.value).toBe("new draft");
  target.dispose();
});

it("maps the remembered rich-text selection through edits and inserts transcript as literal text", async () => {
  // router: false because the test creates an isolated ProseMirror editor.
  await using screen = await render(
    <>
      <div data-testid="editor" />
      <input aria-label="other" />
    </>,
    { router: false },
  );
  const editor = new Editor({
    element: screen.getByTestId("editor").element() as HTMLElement,
    extensions: [StarterKit],
    content: "<p>hello world</p>",
  });
  const unregister = registerDictationTiptap(editor);
  try {
    editor.commands.setTextSelection({ from: 7, to: 12 });
    editor.view.dom.focus();
    const target = captureDictationTarget(document)!;
    editor.view.dispatch(editor.state.tr.insertText("prefix ", 1));
    editor.commands.setTextSelection(1);
    (screen.getByRole("textbox", { name: "other" }).element() as HTMLInputElement).focus();
    expect(target.apply("<b>speech</b>", false)).toBe(true);
    expect(editor.getText()).toBe("prefix hello <b>speech</b>");
    expect(editor.getHTML()).not.toContain("<b>");
    target.dispose();
    editor.view.dom.focus();
    const destroyed = captureDictationTarget(document)!;
    editor.destroy();
    expect(destroyed.apply("wrong conversation", true)).toBe(false);
    destroyed.dispose();
  } finally {
    unregister();
    if (!editor.isDestroyed) editor.destroy();
  }
});

it("reattaches a pending selection to its own remounted draft and maps subsequent edits", async () => {
  // router: false because this test exercises editor lifetime rather than application navigation.
  await using screen = await render(<div data-testid="editor" />, { router: false });
  const element = screen.getByTestId("editor").element() as HTMLElement;
  const original = new Editor({ element, extensions: [StarterKit], content: "<p>hello world</p>" });
  const unregister = registerDictationTiptap(original, undefined, "remounted-draft");
  original.commands.setTextSelection({ from: 7, to: 12 });
  original.view.dom.focus();
  const target = captureDictationTarget(document)!;
  original.destroy();
  unregister();
  const restored = new Editor({ element, extensions: [StarterKit], content: "<p>hello world</p>" });
  const unregisterRestored = registerDictationTiptap(restored, undefined, "remounted-draft");
  try {
    restored.view.dispatch(restored.state.tr.insertText("prefix ", 1));
    restored.commands.setTextSelection(1);
    expect(target.apply("speech", false)).toBe(true);
    expect(restored.getText()).toBe("prefix hello speech");
  } finally {
    target.dispose();
    unregisterRestored();
    restored.destroy();
  }
});

it.each(["renderer", "main", "broker"] as const)(
  "releases an abandoned dictation on the %s lifetime limit, logs an error and shows it in the UI",
  async (source) => {
    await using screen = await render(
      <ToastProvider>
        <input aria-label="dictation" />
      </ToastProvider>,
    );
    using _timers = fakeTimers();
    using errors = vi.spyOn(console, "error").mockImplementation(() => {});
    const target = { apply: vi.fn(() => true), dispose: vi.fn() };
    const input = screen.getByRole("textbox").element() as HTMLInputElement;
    const unregister = registerDictationEditor(input, () => target);
    using bridge = installDictationBridge();
    const stop = startDictationTargets();
    using _cleanup = {
      [Symbol.dispose]() {
        stop();
        unregister();
      },
    };
    input.focus();
    await bridge.deliver({ kind: "offer", session: "abandoned" });
    await vi.advanceTimersByTimeAsync(30 * 60 * 1000 - 1);
    expect(target.dispose).not.toHaveBeenCalled();
    const errorText = source === "broker" ? "Broker session timed out" : "30 minutes";
    if (source !== "renderer")
      await bridge.deliver({
        kind: "timeout",
        session: "abandoned",
        ...(source === "broker" ? { error: errorText } : {}),
      });
    await vi.advanceTimersByTimeAsync(1);
    expect(target.dispose).toHaveBeenCalledOnce();
    expect(errors).toHaveBeenCalledWith(expect.stringContaining(errorText), expect.anything());
    await expect.element(page.getByText("Dictation timed out")).toBeVisible();
    expect(bridge.acknowledge).toHaveBeenCalledWith(
      "abandoned",
      false,
      expect.stringContaining(errorText),
    );
    await bridge.deliver({
      kind: "transcript",
      session: "abandoned",
      text: "too late",
      submit: true,
    });
    expect(target.apply).not.toHaveBeenCalled();
    expect(target.dispose).toHaveBeenCalledOnce();
    expect(errors).toHaveBeenCalledOnce();
  },
);

it.each(["completion", "cancellation", "rejection", "teardown"] as const)(
  "releases dictation on %s without reaching the lifetime limit",
  async (ending) => {
    // router: false because this test drives session resource cleanup through the desktop bridge.
    await using screen = await render(<input aria-label="dictation" />, { router: false });
    using _timers = fakeTimers();
    using errors = vi.spyOn(console, "error").mockImplementation(() => {});
    const input = screen.getByRole("textbox").element() as HTMLInputElement;
    const target = { apply: vi.fn(() => true), dispose: vi.fn() };
    const unregister = registerDictationEditor(input, () => target);
    using bridge = installDictationBridge(ending === "rejection");
    const stop = startDictationTargets();
    using _cleanup = {
      [Symbol.dispose]() {
        stop();
        unregister();
      },
    };
    input.focus();
    const timers = vi.getTimerCount();
    await bridge.deliver({ kind: "offer", session: "normal" });
    if (ending === "completion")
      await bridge.deliver({
        kind: "transcript",
        session: "normal",
        text: "finished",
        submit: false,
      });
    else if (ending === "cancellation")
      await bridge.deliver({ kind: "cancelled", session: "normal" });
    else if (ending === "teardown") stop();
    expect(target.dispose).toHaveBeenCalledOnce();
    expect(vi.getTimerCount()).toBe(timers);
    await vi.advanceTimersByTimeAsync(30 * 60 * 1000);
    expect(errors).not.toHaveBeenCalled();
    expect(target.dispose).toHaveBeenCalledOnce();
    expect(target.apply).toHaveBeenCalledTimes(ending === "completion" ? 1 : 0);
  },
);

it("shows live bars in the saved field and moves the selection and submission only after a click", async () => {
  const submit = vi.fn((event: React.FormEvent) => event.preventDefault());
  // router: false because this test drives dictation through isolated fields.
  await using screen = await render(
    <>
      <input aria-label="first" defaultValue="original" />
      <form onSubmit={submit}>
        <input aria-label="second" defaultValue="hello world" />
      </form>
      <DictationIndicators />
    </>,
    { router: false },
  );
  using bridge = installDictationBridge();
  const stop = startDictationTargets();
  using _cleanup = { [Symbol.dispose]: stop };
  const first = screen.getByRole("textbox", { name: "first" }).element() as HTMLInputElement;
  const second = screen.getByRole("textbox", { name: "second" }).element() as HTMLInputElement;
  const originalPadding = second.style.paddingInlineEnd;
  first.focus();
  await bridge.deliver({
    kind: "offer",
    session: "ui",
    provider: "Speech",
    audio: { level: true, spectrum: true },
  });
  await bridge.deliver({
    kind: "active",
    phase: "recording",
    session: "ui",
    provider: "Speech",
    owned: true,
    canMove: true,
    revision: 0,
    audio: { level: true, spectrum: true },
  });
  const originalBars = page.getByRole("status", { name: "Recording: first", exact: true });
  await expect.element(originalBars).toBeVisible();
  await bridge.deliver({
    kind: "audio",
    session: "ui",
    level: 0.8,
    spectrum: [0.2, 0.4, 0.6, 0.8, 1],
  });
  await vi.waitFor(() => {
    const bars = originalBars.element().querySelectorAll<HTMLElement>("span");
    expect(bars[bars.length - 1]?.style.transform).toBe("scaleY(0.8)");
  });
  second.focus();
  second.setSelectionRange(6, 11);
  await expect.element(originalBars).toBeVisible();
  await page.getByRole("button", { name: "Move dictation here: second", exact: true }).click();
  await expect
    .element(page.getByRole("status", { name: "Recording: second", exact: true }))
    .toBeVisible();
  await expect
    .element(page.getByRole("button", { name: "Move dictation here: first", exact: true }))
    .toBeVisible();
  first.focus();
  await bridge.deliver({ kind: "transcript", session: "ui", text: "speech", submit: true });
  expect(first.value).toBe("original");
  expect(second.value).toBe("hello speech");
  expect(document.activeElement).toBe(first);
  expect(submit).toHaveBeenCalledOnce();
  expect(bridge.acknowledge).toHaveBeenCalledWith("ui", true, null);
  await expect
    .element(page.getByRole("button", { name: "Move dictation here: first", exact: true }))
    .not.toBeInTheDocument();
  await vi.waitFor(() => expect(second.style.paddingInlineEnd).toBe(originalPadding));
});

it("docks composer dictation by its actions and reserves no text space for hidden controls", async () => {
  // router: false because this fixture checks native field and composer toolbar geometry.
  await using screen = await render(
    <>
      <div data-chat-composer-surface="" style={{ width: 360 }}>
        <div data-dictation-composer-editor="">
          <textarea
            aria-label="thread composer"
            style={{ width: "100%", padding: 8 }}
            defaultValue="A draft whose text must retain the same width while dictation is active."
          />
        </div>
        <div
          role="group"
          aria-label="Composer actions"
          style={{ display: "flex", justifyContent: "flex-end", gap: 8 }}
        >
          <button type="button">Attach</button>
          <span
            data-dictation-composer-controls=""
            className="flex shrink-0 items-center empty:hidden"
          />
          <button type="button">Submit</button>
        </div>
        <div
          role="group"
          aria-label="Collapsed composer actions"
          data-testid="collapsed-dictation-actions"
          style={{ display: "none", justifyContent: "flex-end", gap: 8 }}
        >
          <span
            data-dictation-composer-controls=""
            className="flex shrink-0 items-center empty:hidden"
          />
          <button type="button">Expand</button>
        </div>
      </div>
      <input aria-label="other field" style={{ width: 320, padding: 8 }} />
      <DictationIndicators />
    </>,
    { router: false },
  );
  using bridge = installDictationBridge();
  const stop = startDictationTargets();
  using _cleanup = { [Symbol.dispose]: stop };
  const composer = screen
    .getByRole("textbox", { name: "thread composer" })
    .element() as HTMLTextAreaElement;
  const other = screen.getByRole("textbox", { name: "other field" }).element() as HTMLInputElement;
  const originalComposerPadding = getComputedStyle(composer).paddingInlineEnd;
  const originalComposerHeight = composer.scrollHeight;
  const originalOtherPadding = other.style.paddingInlineEnd;
  const actions = screen
    .getByRole("group", { name: "Composer actions", exact: true })
    .element() as HTMLElement;
  const collapsedActions = screen
    .getByTestId("collapsed-dictation-actions")
    .element() as HTMLElement;
  const slot = actions.querySelector<HTMLElement>("[data-dictation-composer-controls]")!;
  expect(getComputedStyle(slot).display).toBe("none");
  composer.focus();
  await bridge.deliver({
    kind: "offer",
    session: "docked",
    audio: { level: true, spectrum: false },
  });
  const active = {
    kind: "active" as const,
    phase: "recording" as const,
    session: "docked",
    provider: "Speech",
    owned: true,
    canMove: true,
    revision: 0,
    audio: { level: true, spectrum: false },
  };
  await bridge.deliver(active);
  const bars = page.getByRole("status", { name: "Recording: thread composer", exact: true });
  await expect.element(bars).toBeVisible();
  expect(bars.element().closest("[data-dictation-composer-controls]")).not.toBeNull();
  await page.getByRole("button", { name: "Cancel dictation", exact: true }).click();
  expect(bridge.cancel).toHaveBeenCalledWith("docked");
  expect(getComputedStyle(composer).paddingInlineEnd).toBe(originalComposerPadding);
  expect(composer.scrollHeight).toBe(originalComposerHeight);
  const move = page.getByRole("button", { name: "Move dictation here: other field", exact: true });
  await expect.element(move).toBeVisible();
  const overlay = move.element().closest<HTMLElement>("[data-dictation-indicators]")!;
  expect(
    Math.abs(overlay.getBoundingClientRect().right - (other.getBoundingClientRect().right - 4)),
  ).toBeLessThan(1);
  await bridge.deliver({ ...active, phase: "processing", canMove: false });
  const processing = page.getByRole("status", {
    name: "Transcribing…: thread composer",
    exact: true,
  });
  await expect.element(processing).toBeVisible();
  expect(processing.element().closest("[data-dictation-composer-controls]")).not.toBeNull();
  await expect.element(move).not.toBeInTheDocument();
  await vi.waitFor(() => expect(other.style.paddingInlineEnd).toBe(originalOtherPadding));
  expect(getComputedStyle(composer).paddingInlineEnd).toBe(originalComposerPadding);
  expect(composer.scrollHeight).toBe(originalComposerHeight);
  actions.style.display = "none";
  collapsedActions.style.display = "flex";
  composer.style.display = "none";
  await vi.waitFor(() => expect(collapsedActions.contains(processing.element())).toBe(true));
  await expect.element(processing).toBeVisible();
  await bridge.deliver({ kind: "cancelled", session: "docked" });
  await vi.waitFor(() =>
    expect(
      collapsedActions.querySelector("[data-dictation-composer-controls]")!.childElementCount,
    ).toBe(0),
  );
});

it("offers moves only for the new recording while the previous session is processing", async () => {
  // router: false because two broker sessions share isolated input fields.
  await using screen = await render(
    <>
      <input aria-label="first" />
      <input aria-label="second" />
      <input aria-label="third" />
      <DictationIndicators />
    </>,
    { router: false },
  );
  using bridge = installDictationBridge();
  const stop = startDictationTargets();
  using _cleanup = { [Symbol.dispose]: stop };
  const first = screen.getByRole("textbox", { name: "first" }).element() as HTMLInputElement;
  const second = screen.getByRole("textbox", { name: "second" }).element() as HTMLInputElement;
  const active = {
    kind: "active" as const,
    phase: "recording" as const,
    provider: "Speech",
    owned: true,
    canMove: true,
    revision: 0,
    audio: { level: true, spectrum: false },
  };
  first.focus();
  await bridge.deliver({ kind: "offer", session: "old", audio: active.audio });
  await bridge.deliver({ ...active, session: "old" });
  await bridge.deliver({ ...active, session: "old", phase: "processing", canMove: false });
  second.focus();
  await bridge.deliver({ kind: "offer", session: "new", audio: active.audio });
  await bridge.deliver({ ...active, session: "new" });
  await expect.element(page.getByRole("status", { name: "Transcribing…: first" })).toBeVisible();
  await expect.element(page.getByRole("status", { name: "Recording: second" })).toBeVisible();
  await vi.waitFor(() =>
    expect(
      document.querySelectorAll('button[aria-label^="Move dictation here: third"]'),
    ).toHaveLength(1),
  );
  expect(await dictationState.getState().move!("old", second)).toBe(false);
  await bridge.deliver({
    kind: "transcript",
    session: "old",
    text: "first transcript",
    submit: false,
  });
  expect(first.value).toBe("first transcript");
  expect(second.value).toBe("");
  expect(dictationState.getState().sessions.map((entry) => entry.session)).toEqual(["new"]);
  await bridge.deliver({ kind: "cancelled", session: "new" });
  expect(dictationState.getState().sessions).toEqual([]);
  await expect
    .element(page.getByRole("button", { name: /Move dictation here/ }))
    .not.toBeInTheDocument();
});

it.each(["rejected", "superseded", "cancelled", "finishing"] as const)(
  "releases pending move targets when %s",
  async (outcome) => {
    // router: false because this test drives IPC ownership races directly.
    await using screen = await render(
      <>
        <input aria-label="first" />
        <input aria-label="second" />
      </>,
      { router: false },
    );
    using bridge = installDictationBridge();
    using _errors = vi.spyOn(console, "error").mockImplementation(() => {});
    const first = screen.getByRole("textbox", { name: "first" }).element() as HTMLInputElement;
    const second = screen.getByRole("textbox", { name: "second" }).element() as HTMLInputElement;
    const original = { apply: vi.fn(() => true), dispose: vi.fn() };
    const candidate = { apply: vi.fn(() => true), dispose: vi.fn() };
    const unregisterFirst = registerDictationEditor(first, () => original);
    const unregisterSecond = registerDictationEditor(second, () => candidate);
    const stop = startDictationTargets();
    using _cleanup = {
      [Symbol.dispose]() {
        stop();
        unregisterFirst();
        unregisterSecond();
      },
    };
    first.focus();
    await bridge.deliver({ kind: "offer", session: "race" });
    const active = {
      kind: "active" as const,
      phase: "recording" as const,
      session: "race",
      provider: "Speech",
      owned: true,
      canMove: true,
      revision: 0,
      audio: { level: true, spectrum: false },
    };
    await bridge.deliver(active);
    const pending = pendingMove();
    using _move = vi
      .spyOn(window.desktopBridge!.dictation!, "move")
      .mockReturnValue(pending.promise);
    const moved = dictationState.getState().move!("race", second);
    if (outcome === "rejected") pending.reject(new Error("Already finished"));
    else {
      if (outcome === "superseded") await bridge.deliver({ ...active, owned: false, revision: 2 });
      if (outcome === "cancelled") await bridge.deliver({ kind: "cancelled", session: "race" });
      if (outcome === "finishing") await bridge.deliver({ ...active, canMove: false });
      pending.resolve(1);
    }
    expect(await moved).toBe(false);
    if (outcome === "rejected" || outcome === "finishing") {
      expect(original.dispose).not.toHaveBeenCalled();
      await bridge.deliver({ kind: "transcript", session: "race", text: "speech", submit: false });
      expect(original.apply).toHaveBeenCalledOnce();
    }
    expect(candidate.apply).not.toHaveBeenCalled();
    expect(original.dispose).toHaveBeenCalledOnce();
    expect(candidate.dispose).toHaveBeenCalledOnce();
  },
);

it("keeps a long dictation alive past 30 minutes while voice updates arrive, and times out only after 30 minutes of silence", async () => {
  // router: false because this test checks watchdog timer resets without navigation.
  await using screen = await render(
    <>
      <input aria-label="first" />
      <input aria-label="second" />
    </>,
    { router: false },
  );
  using _timers = fakeTimers();
  using errors = vi.spyOn(console, "error").mockImplementation(() => {});
  using bridge = installDictationBridge();
  const first = screen.getByRole("textbox", { name: "first" }).element() as HTMLInputElement;
  const second = screen.getByRole("textbox", { name: "second" }).element() as HTMLInputElement;
  const original = { apply: vi.fn(() => true), dispose: vi.fn() };
  const candidate = { apply: vi.fn(() => true), dispose: vi.fn() };
  const unregisterFirst = registerDictationEditor(first, () => original);
  const unregisterSecond = registerDictationEditor(second, () => candidate);
  const stop = startDictationTargets();
  using _cleanup = {
    [Symbol.dispose]() {
      stop();
      unregisterFirst();
      unregisterSecond();
    },
  };
  first.focus();
  await bridge.deliver({ kind: "offer", session: "long-recording" });
  await bridge.deliver({
    kind: "active",
    phase: "recording",
    session: "long-recording",
    provider: "Speech",
    owned: true,
    canMove: true,
    revision: 0,
    audio: { level: true, spectrum: true },
  });

  // 90 minutes (3x the 30-minute stall threshold) with live voice-shape updates never times out.
  for (let step = 0; step < 9; step += 1) {
    await vi.advanceTimersByTimeAsync(10 * 60 * 1000);
    await bridge.deliver({
      kind: "audio",
      session: "long-recording",
      level: 0.6,
      spectrum: [0.2, 0.5, 0.8],
    });
    expect(original.dispose).not.toHaveBeenCalled();
    expect(errors).not.toHaveBeenCalled();
  }

  expect(await dictationState.getState().move!("long-recording", second)).toBe(true);
  expect(original.dispose).toHaveBeenCalledOnce();
  expect(candidate.dispose).not.toHaveBeenCalled();

  await bridge.deliver({
    kind: "transcript",
    session: "long-recording",
    text: "still alive after 90 minutes",
    submit: false,
  });
  expect(candidate.apply).toHaveBeenCalledExactlyOnceWith("still alive after 90 minutes", false);
  expect(bridge.acknowledge).toHaveBeenCalledWith("long-recording", true, null);
  expect(errors).not.toHaveBeenCalled();

  // If voice updates stop arriving for a full 30 minutes, the stall watchdog still cleans up.
  const stalledTarget = { apply: vi.fn(() => true), dispose: vi.fn() };
  unregisterFirst();
  const unregisterStalled = registerDictationEditor(first, () => stalledTarget);
  try {
    first.focus();
    await bridge.deliver({ kind: "offer", session: "stalled" });
    await bridge.deliver({
      kind: "active",
      phase: "recording",
      session: "stalled",
      provider: "Speech",
      owned: true,
      canMove: true,
      revision: 0,
      audio: { level: true, spectrum: false },
    });
    await vi.advanceTimersByTimeAsync(20 * 60 * 1000);
    await bridge.deliver({ kind: "audio", session: "stalled", level: 0.5, spectrum: null });
    await vi.advanceTimersByTimeAsync(30 * 60 * 1000 - 1);
    expect(stalledTarget.dispose).not.toHaveBeenCalled();
    await vi.advanceTimersByTimeAsync(1);
    expect(stalledTarget.dispose).toHaveBeenCalledOnce();
    expect(dictationState.getState().sessions).toEqual([]);
    expect(errors).toHaveBeenCalledOnce();
    expect(bridge.acknowledge).toHaveBeenCalledWith(
      "stalled",
      false,
      expect.stringContaining("30 minutes"),
    );
  } finally {
    unregisterStalled();
  }
});

it("inserts into a transferred destination even if delivery arrives before its move receipt", async () => {
  // router: false because this test checks ordered main-process events and late IPC receipts.
  await using screen = await render(
    <>
      <input aria-label="first" />
      <input aria-label="second" />
    </>,
    { router: false },
  );
  using bridge = installDictationBridge();
  const first = screen.getByRole("textbox", { name: "first" }).element() as HTMLInputElement;
  const second = screen.getByRole("textbox", { name: "second" }).element() as HTMLInputElement;
  const original = { apply: vi.fn(() => true), dispose: vi.fn() };
  const candidate = { apply: vi.fn(() => true), dispose: vi.fn() };
  const unregisterFirst = registerDictationEditor(first, () => original);
  const unregisterSecond = registerDictationEditor(second, () => candidate);
  const stop = startDictationTargets();
  using _cleanup = {
    [Symbol.dispose]() {
      stop();
      unregisterFirst();
      unregisterSecond();
    },
  };
  first.focus();
  await bridge.deliver({ kind: "offer", session: "fast-delivery" });
  const active = {
    kind: "active" as const,
    phase: "recording" as const,
    session: "fast-delivery",
    provider: "Speech",
    owned: true,
    canMove: true,
    revision: 0,
    audio: { level: false, spectrum: false },
  };
  await bridge.deliver(active);
  const pending = pendingMove();
  using _move = vi.spyOn(window.desktopBridge!.dictation!, "move").mockReturnValue(pending.promise);
  const moved = dictationState.getState().move!("fast-delivery", second);
  await bridge.deliver({ ...active, revision: 1 });
  await bridge.deliver({ ...active, revision: 1, canMove: false });
  await bridge.deliver({
    kind: "transcript",
    session: "fast-delivery",
    text: "speech",
    submit: true,
  });
  pending.resolve(1);
  await moved;
  expect(original.apply).not.toHaveBeenCalled();
  expect(candidate.apply).toHaveBeenCalledWith("speech", true);
  expect(original.dispose).toHaveBeenCalledOnce();
  expect(candidate.dispose).toHaveBeenCalledOnce();
  expect(dictationState.getState().sessions).toEqual([]);
});

it("renders active dictation indicators inside I18nProvider and isolates missing-provider failures", async () => {
  await using insideProvider = await render(
    <I18nProvider>
      <input aria-label="provider-field" />
      <DictationIndicators />
    </I18nProvider>,
    { router: false, locale: false },
  );
  using bridge = installDictationBridge();
  const stop = startDictationTargets();
  using _cleanup = { [Symbol.dispose]: stop };
  const input = insideProvider
    .getByRole("textbox", { name: "provider-field" })
    .element() as HTMLInputElement;
  input.focus();
  await bridge.deliver({ kind: "offer", session: "in-provider" });
  await bridge.deliver({
    kind: "active",
    phase: "recording",
    session: "in-provider",
    provider: "Speech",
    owned: true,
    canMove: false,
    revision: 0,
    audio: { level: true, spectrum: false },
  });
  await expect
    .element(page.getByRole("status", { name: "Recording: provider-field", exact: true }))
    .toBeVisible();
  await bridge.deliver({ kind: "cancelled", session: "in-provider" });

  // Outside I18nProvider, the boundary catches gt-react's error so sibling app UI stays mounted.
  using consoleError = vi.spyOn(console, "error").mockImplementation(() => {});
  await using withoutProvider = await render(
    <>
      <main>App stays visible</main>
      <input aria-label="orphan-field" />
      <DictationIndicators />
    </>,
    { router: false, locale: false },
  );
  const orphan = withoutProvider
    .getByRole("textbox", { name: "orphan-field" })
    .element() as HTMLInputElement;
  orphan.focus();
  await bridge.deliver({ kind: "offer", session: "outside-provider" });
  await expect.element(withoutProvider.getByText("App stays visible")).toBeVisible();
  expect(consoleError).toHaveBeenCalled();
  await bridge.deliver({ kind: "cancelled", session: "outside-provider" });
});

it("stays responsive and avoids oscillation with narrow, content-box, and overflow-clipped inputs", async () => {
  // router: false because this regression test verifies overlay layout stability directly.
  await using screen = await render(
    <>
      <textarea aria-label="composer" style={{ width: 320, height: 80 }} />
      <div style={{ width: 120, overflow: "hidden", display: "flex" }}>
        <input type="search" aria-label="Search threads" style={{ width: 36, height: 24 }} />
        <input type="search" aria-label="Medium search" style={{ width: 44, height: 24 }} />
      </div>
      <div style={{ width: 128, overflow: "hidden" }}>
        <input
          aria-label="Content box field"
          style={{ boxSizing: "content-box", width: 120, height: 24, padding: 0, border: 0 }}
        />
      </div>
      <DictationIndicators />
    </>,
    { router: false },
  );
  using bridge = installDictationBridge();
  const stop = startDictationTargets();
  let portalMutations = 0;
  const observer = new MutationObserver((records) => {
    for (const record of records) {
      for (const node of [...record.addedNodes, ...record.removedNodes]) {
        if (node instanceof Element && node.matches("[data-dictation-indicators]")) {
          portalMutations += 1;
        }
      }
    }
  });
  observer.observe(document.body, { childList: true });
  using _cleanup = {
    [Symbol.dispose]() {
      observer.disconnect();
      stop();
    },
  };

  const composer = screen
    .getByRole("textbox", { name: "composer" })
    .element() as HTMLTextAreaElement;
  const narrowSearch = screen
    .getByRole("searchbox", { name: "Search threads" })
    .element() as HTMLInputElement;
  const contentBox = screen
    .getByRole("textbox", { name: "Content box field" })
    .element() as HTMLInputElement;
  const originalContentBoxWidth = contentBox.getBoundingClientRect().width;

  composer.focus();
  await bridge.deliver({
    kind: "offer",
    session: "narrow-loop",
    provider: "Speech",
    audio: { level: true, spectrum: false },
  });
  await bridge.deliver({
    kind: "active",
    phase: "recording",
    session: "narrow-loop",
    provider: "Speech",
    owned: true,
    canMove: true,
    revision: 0,
    audio: { level: true, spectrum: false },
  });

  const composerStatus = page.getByRole("status", { name: "Recording: composer", exact: true });
  await expect.element(composerStatus).toBeVisible();
  await expect
    .element(page.getByRole("button", { name: "Move dictation here: Content box field" }))
    .toBeVisible();

  for (let i = 1; i <= 10; i += 1) {
    await bridge.deliver({
      kind: "audio",
      session: "narrow-loop",
      level: i / 10,
      spectrum: null,
    });
  }
  // Force extra layout and observer passes while verifying the macrotask queue stays responsive.
  window.dispatchEvent(new Event("resize"));
  await bridge.deliver({
    kind: "audio",
    session: "narrow-loop",
    level: 0.7,
    spectrum: null,
  });
  await vi.waitFor(() => {
    const bars = composerStatus.element().querySelectorAll<HTMLElement>("span");
    expect(bars[bars.length - 1]?.style.transform).toBe("scaleY(0.7)");
  });

  expect(portalMutations).toBeLessThanOrEqual(4);
  expect(narrowSearch.style.paddingInlineEnd).toBe("");
  expect(contentBox.style.paddingInlineEnd).toBe("");
  expect(contentBox.getBoundingClientRect().width).toBeCloseTo(originalContentBoxWidth, 1);
  await expect
    .element(page.getByRole("button", { name: "Move dictation here: Search threads" }))
    .not.toBeInTheDocument();

  await bridge.deliver({
    kind: "transcript",
    session: "narrow-loop",
    text: "still responsive",
    submit: false,
  });
  expect(composer.value).toBe("still responsive");
  expect(bridge.acknowledge).toHaveBeenCalledWith("narrow-loop", true, null);
});

it("keeps a narrow active dictation target mounted without self-occlusion", async () => {
  // router: false because this test checks overlay self-occlusion on a narrow active input.
  await using screen = await render(
    <>
      <div style={{ width: 40, overflow: "hidden" }}>
        <input
          type="search"
          aria-label="Narrow active"
          style={{ width: 36, height: 24, padding: 0, border: 0 }}
        />
      </div>
      <DictationIndicators />
    </>,
    { router: false },
  );
  using bridge = installDictationBridge();
  const stop = startDictationTargets();
  let portalMutations = 0;
  const observer = new MutationObserver((records) => {
    for (const record of records) {
      for (const node of [...record.addedNodes, ...record.removedNodes]) {
        if (node instanceof Element && node.matches("[data-dictation-indicators]")) {
          portalMutations += 1;
        }
      }
    }
  });
  observer.observe(document.body, { childList: true });
  using _cleanup = {
    [Symbol.dispose]() {
      observer.disconnect();
      stop();
    },
  };

  const narrow = screen
    .getByRole("searchbox", { name: "Narrow active" })
    .element() as HTMLInputElement;
  narrow.focus();
  await bridge.deliver({
    kind: "offer",
    session: "narrow-active",
    provider: "Speech",
    audio: { level: true, spectrum: false },
  });
  await bridge.deliver({
    kind: "active",
    phase: "recording",
    session: "narrow-active",
    provider: "Speech",
    owned: true,
    canMove: true,
    revision: 0,
    audio: { level: true, spectrum: false },
  });

  const narrowStatus = page.getByRole("status", { name: "Recording: Narrow active", exact: true });
  await expect.element(narrowStatus).toBeVisible();
  for (let i = 1; i <= 5; i += 1) {
    await bridge.deliver({
      kind: "audio",
      session: "narrow-active",
      level: i / 5,
      spectrum: null,
    });
  }
  window.dispatchEvent(new Event("resize"));
  await bridge.deliver({
    kind: "audio",
    session: "narrow-active",
    level: 0.6,
    spectrum: null,
  });
  await vi.waitFor(() => {
    const bars = narrowStatus.element().querySelectorAll<HTMLElement>("span");
    expect(bars[bars.length - 1]?.style.transform).toBe("scaleY(0.6)");
  });

  expect(portalMutations).toBeLessThanOrEqual(2);
  expect(narrow.style.paddingInlineEnd).toBe("");
  await expect.element(narrowStatus).toBeVisible();

  await bridge.deliver({
    kind: "transcript",
    session: "narrow-active",
    text: "ok",
    submit: false,
  });
  expect(narrow.value).toBe("ok");
  expect(bridge.acknowledge).toHaveBeenCalledWith("narrow-active", true, null);
});

it("shows and activates the move dictation button in cite and edit cite comment popovers", async () => {
  const citation = {
    version: 1 as const,
    environmentId: EnvironmentId.make("environment"),
    threadId: ThreadId.make("thread"),
    messageId: MessageId.make("source"),
    text: "hello",
    start: 0,
    end: 5,
    prefix: "",
    suffix: "",
  };
  const editorRef = createRef<ComposerPromptEditorHandle>();

  function CiteDictationHarness() {
    const [prompt, setPrompt] = useState("See ");
    const [cursor, setCursor] = useState(4);
    const citeSelection = () => {
      const citationText = `${serializeAssistantCitation(citation)} `;
      const nextValue = `${prompt}${citationText}`;
      const sourceAnchor = findAssistantCitationSourceAnchor(document, citation);
      if (!sourceAnchor) throw new Error("Citation source did not resolve");
      editorRef.current?.requestCitationComment({
        previousValue: prompt,
        value: nextValue,
        citationStart: prompt.length,
        sourceAnchor,
        insertedSpaces: { before: false, after: true },
      });
      setPrompt(nextValue);
      setCursor(nextValue.length);
    };
    return (
      <div style={{ padding: 16 }}>
        <div data-assistant-citation-viewport="">
          <p
            data-assistant-citation-source={citation.messageId}
            data-assistant-citation-environment={citation.environmentId}
            data-assistant-citation-thread={citation.threadId}
          >
            hello world
          </p>
        </div>
        <button type="button" onClick={citeSelection}>
          Cite
        </button>
        <output data-prompt={prompt} />
        <div data-chat-composer-surface="" style={{ width: 320, marginTop: 180 }}>
          <div data-dictation-composer-editor="">
            <ComposerPromptEditorTiptap
              editorRef={editorRef}
              value={prompt}
              cursor={cursor}
              contextRecords={new Map()}
              skills={[]}
              disabled={false}
              placeholder=""
              onChange={(next, nextCursor) => {
                setPrompt(next);
                setCursor(nextCursor);
              }}
              onCitationDraftSave={(replacedValue, savedValue) => {
                if (replacedValue === prompt) setPrompt(savedValue);
              }}
              onPaste={() => {}}
            />
          </div>
          <div style={{ display: "flex", justifyContent: "flex-end", gap: 8 }}>
            <span data-dictation-composer-controls="" className="flex shrink-0 items-center" />
            <button type="button">Submit</button>
          </div>
        </div>
        <DictationIndicators />
      </div>
    );
  }

  await using screen = await render(<CiteDictationHarness />);
  using bridge = installDictationBridge();
  const stop = startDictationTargets();
  using _cleanup = { [Symbol.dispose]: stop };

  const assertTopHit = (element: Element) => {
    const rect = element.getBoundingClientRect();
    const hits = document.elementsFromPoint(rect.left + rect.width / 2, rect.top + rect.height / 2);
    expect(hits[0] && (element.contains(hits[0]) || hits[0].contains(element))).toBe(true);
  };

  // 1. Cite flow: active broker dictation on the composer, then open Cite comment popover.
  await userEvent.click(page.getByTestId("composer-editor"));
  await bridge.deliver({
    kind: "offer",
    session: "cite-new",
    provider: "Speech",
    audio: { level: true, spectrum: false },
  });
  await bridge.deliver({
    kind: "active",
    phase: "recording",
    session: "cite-new",
    provider: "Speech",
    owned: true,
    canMove: true,
    revision: 0,
    audio: { level: true, spectrum: false },
  });

  await userEvent.click(screen.getByRole("button", { name: "Cite" }));
  const comment = page.getByLabelText("Comment on selected text");
  await expect.element(comment).toBeVisible();
  await expect.element(comment).toHaveFocus();

  const moveButton = page.getByRole("button", {
    name: "Move dictation here: Comment on selected text",
    exact: true,
  });
  await expect.element(moveButton).toBeVisible();
  await vi.waitFor(() => assertTopHit(moveButton.element()));

  await userEvent.click(moveButton);
  await expect.element(comment).toBeVisible();
  const citeStatus = page.getByRole("status", {
    name: "Recording: Comment on selected text",
    exact: true,
  });
  await expect.element(citeStatus).toBeVisible();
  expect(citeStatus.element().closest('[data-slot="popover-popup"]')).not.toBeNull();

  await bridge.deliver({
    kind: "transcript",
    session: "cite-new",
    text: "dictated on cite",
    submit: false,
  });
  await expect.element(comment).toHaveValue("dictated on cite");
  await userEvent.keyboard("{Enter}");
  await expect.element(comment).not.toBeInTheDocument();
  await expect
    .element(screen.getByRole("status"))
    .toHaveAttribute(
      "data-prompt",
      `See ${serializeAssistantCitation(withAssistantCitationComment(citation, "dictated on cite"))} `,
    );

  // 2. Edit cite comment flow: active broker dictation on the composer, then edit saved citation comment.
  await act(async () => editorRef.current?.focusAtEnd());
  await bridge.deliver({
    kind: "offer",
    session: "cite-edit",
    provider: "Speech",
    audio: { level: true, spectrum: false },
  });
  await bridge.deliver({
    kind: "active",
    phase: "recording",
    session: "cite-edit",
    provider: "Speech",
    owned: true,
    canMove: true,
    revision: 0,
    audio: { level: true, spectrum: false },
  });

  await userEvent.click(page.getByRole("button", { name: "Edit citation comment" }));
  await expect.element(comment).toBeVisible();
  await expect.element(comment).toHaveValue("dictated on cite");

  await expect.element(moveButton).toBeVisible();
  await vi.waitFor(() => assertTopHit(moveButton.element()));

  await userEvent.click(moveButton);
  await expect.element(comment).toBeVisible();
  await expect.element(citeStatus).toBeVisible();
  expect(citeStatus.element().closest('[data-slot="popover-popup"]')).not.toBeNull();

  await bridge.deliver({
    kind: "transcript",
    session: "cite-edit",
    text: " refined",
    submit: false,
  });
  await expect.element(comment).toHaveValue("dictated on cite refined");
  expect(bridge.acknowledge).toHaveBeenCalledWith("cite-edit", true, null);
});

function createCitationDictationFixture(options?: {
  readonly initialPrompt?: string;
  readonly onSend?: (prompt: string) => void;
}) {
  const citation = {
    version: 1 as const,
    environmentId: EnvironmentId.make("environment"),
    threadId: ThreadId.make("thread"),
    messageId: MessageId.make("source"),
    text: "hello",
    start: 0,
    end: 5,
    prefix: "",
    suffix: "",
  };
  const editorRef = createRef<ComposerPromptEditorHandle>();
  const promptRef = { current: options?.initialPrompt ?? "See " };

  function Harness({
    draftKey = "thread-a",
    storedPrompts,
  }: {
    draftKey?: string;
    storedPrompts?: Record<string, string>;
  }) {
    const [prompt, setPrompt] = useState(
      storedPrompts ? (storedPrompts[draftKey] ?? "") : promptRef.current,
    );
    const [cursor, setCursor] = useState(prompt.length);
    const currentPrompt = storedPrompts ? (storedPrompts[draftKey] ?? "") : prompt;
    const writePrompt = (key: string, next: string) => {
      if (storedPrompts) storedPrompts[key] = next;
      if (key === draftKey) promptRef.current = next;
      setPrompt(next);
    };
    const citeSelection = () => {
      const citationText = `${serializeAssistantCitation(citation)} `;
      const nextValue = `${currentPrompt}${citationText}`;
      const sourceAnchor = findAssistantCitationSourceAnchor(document, citation);
      if (!sourceAnchor) throw new Error("Citation source did not resolve");
      editorRef.current?.requestCitationComment({
        previousValue: currentPrompt,
        value: nextValue,
        citationStart: currentPrompt.length,
        sourceAnchor,
        insertedSpaces: { before: false, after: true },
      });
      writePrompt(draftKey, nextValue);
      setCursor(nextValue.length);
    };
    return (
      <div style={{ padding: 16 }}>
        <div data-assistant-citation-viewport="">
          <p
            data-assistant-citation-source={citation.messageId}
            data-assistant-citation-environment={citation.environmentId}
            data-assistant-citation-thread={citation.threadId}
          >
            hello world
          </p>
        </div>
        <button type="button" onClick={citeSelection}>
          Cite
        </button>
        <output data-testid="prompt-output" data-prompt={currentPrompt} />
        <div data-chat-composer-surface="" style={{ width: 320, marginTop: 180 }}>
          <div data-dictation-composer-editor="">
            <ComposerPromptEditorTiptap
              draftKey={draftKey}
              editorRef={editorRef}
              value={currentPrompt}
              cursor={cursor}
              contextRecords={new Map()}
              skills={[]}
              disabled={false}
              placeholder=""
              onChange={(next, nextCursor) => {
                writePrompt(draftKey, next);
                setCursor(nextCursor);
              }}
              onCitationDraftSave={(replacedValue, savedValue, savedDraftKey) => {
                if (storedPrompts) {
                  if (storedPrompts[savedDraftKey] === replacedValue) {
                    writePrompt(savedDraftKey, savedValue);
                  }
                } else if (replacedValue === promptRef.current) {
                  writePrompt(draftKey, savedValue);
                }
              }}
              citationVoiceDraft={
                storedPrompts
                  ? {
                      ownerScope: draftKey,
                      label: draftKey,
                      readPrompt: () => storedPrompts[draftKey] ?? null,
                      commitPrompt: (next) => writePrompt(draftKey, next),
                      open: () => {},
                    }
                  : undefined
              }
              onCitationSubmitAndSend={() => {
                const latest = editorRef.current?.readSnapshot().value ?? promptRef.current;
                options?.onSend?.(latest);
                writePrompt(draftKey, "");
                setCursor(0);
                return true;
              }}
              onPaste={() => {}}
            />
          </div>
          <div style={{ display: "flex", justifyContent: "flex-end", gap: 8 }}>
            <span data-dictation-composer-controls="" className="flex shrink-0 items-center" />
            <button type="button">Submit</button>
          </div>
        </div>
        <div style={{ marginTop: 24 }}>
          <input aria-label="other field" style={{ width: 240 }} />
        </div>
        <DictationIndicators />
      </div>
    );
  }

  return { citation, editorRef, promptRef, Harness };
}

async function startActiveSession(
  bridge: ReturnType<typeof installDictationBridge>,
  session: string,
) {
  await bridge.deliver({
    kind: "offer",
    session,
    provider: "Speech",
    audio: { level: true, spectrum: false },
  });
  await bridge.deliver({
    kind: "active",
    phase: "recording",
    session,
    provider: "Speech",
    owned: true,
    canMove: true,
    revision: 0,
    audio: { level: true, spectrum: false },
  });
}

it("delivers dictated text into the saved citation after clicking Save in Cite and Edit-Citation dialogs", async () => {
  const { citation, Harness } = createCitationDictationFixture();
  await using screen = await render(<Harness />);
  using bridge = installDictationBridge();
  const stop = startDictationTargets();
  using _cleanup = { [Symbol.dispose]: stop };

  // Scenario 1: Cite dialog -> start dictation -> click Save -> dialog closes -> dictation completes.
  await userEvent.click(screen.getByRole("button", { name: "Cite" }));
  const comment = page.getByLabelText("Comment on selected text");
  await expect.element(comment).toBeVisible();
  await expect.element(comment).toHaveFocus();

  await startActiveSession(bridge, "save-cite");
  await userEvent.click(page.getByRole("button", { name: /^Save/ }));
  await expect.element(comment).not.toBeInTheDocument();

  await bridge.deliver({
    kind: "transcript",
    session: "save-cite",
    text: "dictated after save",
    submit: false,
  });
  expect(bridge.acknowledge).toHaveBeenCalledWith("save-cite", true, null);
  await expect
    .element(screen.getByTestId("prompt-output"))
    .toHaveAttribute(
      "data-prompt",
      `See ${serializeAssistantCitation(withAssistantCitationComment(citation, "dictated after save"))} `,
    );

  // Scenario 2: Edit-Citation dialog -> start dictation -> click Save -> dialog closes -> dictation completes with spacing.
  await userEvent.click(page.getByRole("button", { name: "Edit citation comment" }));
  await expect.element(comment).toBeVisible();
  await expect.element(comment).toHaveValue("dictated after save");
  await expect.element(comment).toHaveFocus();

  await startActiveSession(bridge, "save-edit");
  await userEvent.click(page.getByRole("button", { name: /^Save/ }));
  await expect.element(comment).not.toBeInTheDocument();

  await bridge.deliver({
    kind: "transcript",
    session: "save-edit",
    text: "with extra detail",
    submit: false,
  });
  expect(bridge.acknowledge).toHaveBeenCalledWith("save-edit", true, null);
  await expect
    .element(screen.getByTestId("prompt-output"))
    .toHaveAttribute(
      "data-prompt",
      `See ${serializeAssistantCitation(withAssistantCitationComment(citation, "dictated after save with extra detail"))} `,
    );
});

it("retargets cleanly when moving dictation after Save, re-attaches when reopening Edit-Citation, and falls back if chip is deleted", async () => {
  const { citation, Harness } = createCitationDictationFixture();
  await using screen = await render(<Harness />);
  using bridge = installDictationBridge();
  const stop = startDictationTargets();
  using _cleanup = { [Symbol.dispose]: stop };

  // Scenario 3: Start dictation in Cite -> click Save -> move dictation to another field -> text goes ONLY to new field.
  await userEvent.click(screen.getByRole("button", { name: "Cite" }));
  const comment = page.getByLabelText("Comment on selected text");
  await expect.element(comment).toHaveFocus();
  await userEvent.keyboard("initial note");

  await startActiveSession(bridge, "save-then-move");
  await userEvent.click(page.getByRole("button", { name: /^Save/ }));
  await expect.element(comment).not.toBeInTheDocument();

  const moveOther = page.getByRole("button", {
    name: "Move dictation here: other field",
    exact: true,
  });
  await expect.element(moveOther).toBeVisible();
  await userEvent.click(moveOther);

  await bridge.deliver({
    kind: "transcript",
    session: "save-then-move",
    text: "belongs in other field",
    submit: false,
  });
  expect(bridge.acknowledge).toHaveBeenCalledWith("save-then-move", true, null);
  const otherField = screen
    .getByRole("textbox", { name: "other field" })
    .element() as HTMLInputElement;
  expect(otherField.value).toBe("belongs in other field");
  await expect
    .element(screen.getByTestId("prompt-output"))
    .toHaveAttribute(
      "data-prompt",
      `See ${serializeAssistantCitation(withAssistantCitationComment(citation, "initial note"))} `,
    );

  // Edge case: Save while active -> re-open Edit-Citation on same chip -> seamlessly re-attaches live!
  await userEvent.click(page.getByRole("button", { name: "Edit citation comment" }));
  await expect.element(comment).toHaveFocus();
  await startActiveSession(bridge, "save-then-reopen");
  await userEvent.click(page.getByRole("button", { name: /^Save/ }));
  await expect.element(comment).not.toBeInTheDocument();

  await userEvent.click(page.getByRole("button", { name: "Edit citation comment" }));
  await expect.element(comment).toBeVisible();
  await expect
    .element(page.getByRole("status", { name: "Recording: Comment on selected text", exact: true }))
    .toBeVisible();

  await bridge.deliver({
    kind: "transcript",
    session: "save-then-reopen",
    text: "live again",
    submit: false,
  });
  expect(bridge.acknowledge).toHaveBeenCalledWith("save-then-reopen", true, null);
  await expect.element(comment).toHaveValue("initial note live again");
  await userEvent.click(page.getByRole("button", { name: /^Save/ }));
  await expect.element(comment).not.toBeInTheDocument();

  // Edge case: Save while active -> delete citation chip from composer -> falls back to acknowledge(false).
  using _errors = vi.spyOn(console, "error").mockImplementation(() => {});
  await userEvent.click(page.getByRole("button", { name: "Edit citation comment" }));
  await expect.element(comment).toHaveFocus();
  await startActiveSession(bridge, "save-then-delete");
  await userEvent.click(page.getByRole("button", { name: /^Save/ }));
  await expect.element(comment).not.toBeInTheDocument();

  // Select all and delete the composer content including the citation chip.
  await userEvent.click(page.getByTestId("composer-editor"));
  await userEvent.keyboard("{ControlOrMeta>}a{/ControlOrMeta}{Backspace}");
  await expect.element(screen.getByTestId("prompt-output")).toHaveAttribute("data-prompt", "");

  await bridge.deliver({
    kind: "transcript",
    session: "save-then-delete",
    text: "orphaned speech",
    submit: false,
  });
  expect(bridge.acknowledge).toHaveBeenCalledWith(
    "save-then-delete",
    false,
    expect.stringContaining("removed"),
  );
});

it("updates the saved citation in the stored composer draft even after switching to another thread", async () => {
  const { citation, Harness } = createCitationDictationFixture();
  const storedPrompts: Record<string, string> = {
    "thread-a": "See ",
    "thread-b": "Other thread draft",
  };
  await using screen = await render(<Harness draftKey="thread-a" storedPrompts={storedPrompts} />);
  using bridge = installDictationBridge();
  const stop = startDictationTargets();
  using _cleanup = { [Symbol.dispose]: stop };

  await userEvent.click(screen.getByRole("button", { name: "Cite" }));
  const comment = page.getByLabelText("Comment on selected text");
  await expect.element(comment).toHaveFocus();
  await userEvent.keyboard("Prefix");

  await startActiveSession(bridge, "save-switch-thread");
  await userEvent.click(page.getByRole("button", { name: /^Save/ }));
  await expect.element(comment).not.toBeInTheDocument();

  await screen.rerender(<Harness draftKey="thread-b" storedPrompts={storedPrompts} />);
  await expect
    .element(screen.getByTestId("prompt-output"))
    .toHaveAttribute("data-prompt", "Other thread draft");

  await bridge.deliver({
    kind: "transcript",
    session: "save-switch-thread",
    text: "after thread switch",
    submit: false,
  });
  expect(bridge.acknowledge).toHaveBeenCalledWith("save-switch-thread", true, null);
  expect(storedPrompts["thread-a"]).toBe(
    `See ${serializeAssistantCitation(withAssistantCitationComment(citation, "Prefix after thread switch"))} `,
  );
  expect(storedPrompts["thread-b"]).toBe("Other thread draft");
});

it("waits on Send (click and shortcut), lets clicking Send again cancel, and sends immediately when dictation finishes", async () => {
  const sentPrompts: string[] = [];
  const { citation, Harness } = createCitationDictationFixture({
    onSend: (prompt) => sentPrompts.push(prompt),
  });
  await using screen = await render(<Harness />);
  using bridge = installDictationBridge();
  const stop = startDictationTargets();
  using _cleanup = { [Symbol.dispose]: stop };

  // Scenarios 4 & 5: Click Send -> waits with tooltip -> click Send again -> cancels wait, inserts without sending.
  await userEvent.click(screen.getByRole("button", { name: "Cite" }));
  const comment = page.getByLabelText("Comment on selected text");
  await expect.element(comment).toHaveFocus();
  await userEvent.keyboard("Note");

  await startActiveSession(bridge, "send-toggle");

  const sendButton = page.getByRole("button", { name: /^Send/ });
  await userEvent.click(sendButton);

  await expect.element(comment).toBeVisible();
  await expect.element(sendButton).toHaveAttribute("aria-pressed", "true");
  await expect.element(sendButton).toHaveAttribute("data-waiting-for-dictation", "true");
  await expect.element(page.getByText("Waiting for dictation to finish")).toBeVisible();
  expect(sentPrompts).toEqual([]);

  // Click Send again -> cancels pending send, tooltip disappears, dialog stays open, dictation keeps running.
  await userEvent.click(sendButton);
  await expect.element(comment).toBeVisible();
  await expect.element(sendButton).not.toHaveAttribute("aria-pressed", "true");
  await expect.element(page.getByText("Waiting for dictation to finish")).not.toBeInTheDocument();
  expect(sentPrompts).toEqual([]);

  // Pressing Escape while waiting also cancels pending send without closing the dialog.
  await userEvent.keyboard("{Control>}{Enter}{/Control}");
  await expect.element(page.getByText("Waiting for dictation to finish")).toBeVisible();
  await userEvent.keyboard("{Escape}");
  await expect.element(page.getByText("Waiting for dictation to finish")).not.toBeInTheDocument();
  await expect.element(comment).toBeVisible();
  expect(sentPrompts).toEqual([]);

  await bridge.deliver({
    kind: "transcript",
    session: "send-toggle",
    text: "inserted without sending",
    submit: false,
  });
  expect(bridge.acknowledge).toHaveBeenCalledWith("send-toggle", true, null);
  await expect.element(comment).toBeVisible();
  await expect.element(comment).toHaveValue("Note inserted without sending");
  expect(sentPrompts).toEqual([]);

  // Scenario 4 & 6 via keyboard shortcut (Ctrl+Enter): waits with tooltip -> dictation finishes -> includes text & sends immediately!
  await startActiveSession(bridge, "send-shortcut-finish");
  await userEvent.keyboard("{Control>}{Enter}{/Control}");

  await expect.element(comment).toBeVisible();
  await expect.element(page.getByText("Waiting for dictation to finish")).toBeVisible();
  expect(sentPrompts).toEqual([]);

  await bridge.deliver({
    kind: "transcript",
    session: "send-shortcut-finish",
    text: "ready to send",
    submit: false,
  });
  expect(bridge.acknowledge).toHaveBeenCalledWith("send-shortcut-finish", true, null);
  await expect.element(comment).not.toBeInTheDocument();
  expect(sentPrompts).toEqual([
    `See ${serializeAssistantCitation(withAssistantCitationComment(citation, "Note inserted without sending ready to send"))} `,
  ]);
});

it("sends immediately with current text when dictation moves elsewhere while waiting, and clears waiting cleanly on cancel", async () => {
  const sentPrompts: string[] = [];
  const { citation, Harness } = createCitationDictationFixture({
    onSend: (prompt) => sentPrompts.push(prompt),
  });
  await using screen = await render(<Harness />);
  using bridge = installDictationBridge();
  const stop = startDictationTargets();
  using _cleanup = { [Symbol.dispose]: stop };

  // Edge case: dictation cancelled while waiting to send -> clears waiting state without sending, keeps dialog open.
  await userEvent.click(screen.getByRole("button", { name: "Cite" }));
  const comment = page.getByLabelText("Comment on selected text");
  await expect.element(comment).toHaveFocus();
  await userEvent.keyboard("Keep me safe");

  await startActiveSession(bridge, "send-then-cancel");
  await userEvent.click(page.getByRole("button", { name: /^Send/ }));
  await expect.element(page.getByText("Waiting for dictation to finish")).toBeVisible();
  expect(sentPrompts).toEqual([]);

  await bridge.deliver({ kind: "cancelled", session: "send-then-cancel" });
  await expect.element(page.getByText("Waiting for dictation to finish")).not.toBeInTheDocument();
  await expect.element(comment).toBeVisible();
  await expect.element(comment).toHaveValue("Keep me safe");
  expect(sentPrompts).toEqual([]);

  // Edge case: dictation timeout while waiting to send also clears waiting state without sending.
  using _errors = vi.spyOn(console, "error").mockImplementation(() => {});
  await startActiveSession(bridge, "send-then-timeout");
  await userEvent.click(page.getByRole("button", { name: /^Send/ }));
  await expect.element(page.getByText("Waiting for dictation to finish")).toBeVisible();
  await bridge.deliver({
    kind: "timeout",
    session: "send-then-timeout",
    error: "Broker session timed out",
  });
  await expect.element(page.getByText("Waiting for dictation to finish")).not.toBeInTheDocument();
  await expect.element(comment).toBeVisible();
  expect(sentPrompts).toEqual([]);

  // Scenario 7: waiting to send -> user clicks "Move dictation here" on another field -> sends immediately with current text!
  await startActiveSession(bridge, "send-then-move");
  await userEvent.click(page.getByRole("button", { name: /^Send/ }));
  await expect.element(page.getByText("Waiting for dictation to finish")).toBeVisible();
  expect(sentPrompts).toEqual([]);

  const moveOther = page.getByRole("button", {
    name: "Move dictation here: other field",
    exact: true,
  });
  await expect.element(moveOther).toBeVisible();
  await userEvent.click(moveOther);

  await expect.element(comment).not.toBeInTheDocument();
  expect(sentPrompts).toEqual([
    `See ${serializeAssistantCitation(withAssistantCitationComment(citation, "Keep me safe"))} `,
  ]);
  await expect
    .element(page.getByRole("status", { name: "Recording: other field", exact: true }))
    .toBeVisible();

  await bridge.deliver({
    kind: "transcript",
    session: "send-then-move",
    text: "dictated into other field",
    submit: false,
  });
  expect(bridge.acknowledge).toHaveBeenCalledWith("send-then-move", true, null);
  const otherField = screen
    .getByRole("textbox", { name: "other field" })
    .element() as HTMLInputElement;
  expect(otherField.value).toBe("dictated into other field");
});
