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
import { fakeTimers, render } from "../../test/render";
import { page, userEvent } from "vite-plus/test/browser";
import {
  EnvironmentId,
  MessageId,
  ThreadId,
  type DesktopBridge,
  type DesktopDictationContext,
  type DesktopDictationEndReply,
  type DesktopDictationEvent,
  type DesktopDictationSessionResult,
  type DesktopDictationSessionSnapshot,
  type DesktopDictationSessionStatus,
} from "@t3tools/contracts";
import {
  serializeAssistantCitation,
  withAssistantCitationComment,
} from "@t3tools/shared/assistantCitations";
import { ToastProvider } from "../components/ui/toast";
import {
  CONTEXT_DEBOUNCE_MS,
  captureDictationTarget,
  registerDictationEditor,
  startDictationTargets,
} from "./dictationTargets";
import { registerDictationTiptap } from "./dictationTiptap";
import "../index.css";

const DEFAULT_FEATURES = ["visualization", "live_transcript", "end_intent", "context"] as const;

const CAPTURING_STATUS: DesktopDictationSessionStatus = {
  phase: "capturing",
  state: "ok",
  stalled: false,
};

function makeSnapshot(
  session: string,
  overrides?: Partial<DesktopDictationSessionSnapshot>,
): DesktopDictationSessionSnapshot {
  return {
    session,
    provider: "Speech",
    features: [...DEFAULT_FEATURES],
    status: CAPTURING_STATUS,
    latest_transcript: null,
    ...overrides,
  };
}

function pendingMove() {
  let resolve!: (revision: number) => void;
  let reject!: (error: unknown) => void;
  const promise = new Promise<number>((done, fail) => {
    resolve = done;
    reject = fail;
  });
  return { promise, resolve, reject };
}

function installDictationBridge(options?: {
  rejectOffer?: boolean;
  acceptFeatures?: readonly string[];
  claimSnapshot?: DesktopDictationSessionSnapshot;
  endReply?: DesktopDictationEndReply;
}) {
  type Listener = Parameters<NonNullable<DesktopBridge["dictation"]>["onEvent"]>[0];
  let deliver: Listener = () => {};
  const start = vi.fn(
    async (_context?: DesktopDictationContext | null): Promise<DesktopDictationSessionResult> => ({
      ok: true,
      snapshot: makeSnapshot("started", {
        features: options?.acceptFeatures ?? DEFAULT_FEATURES,
      }),
    }),
  );
  const claim = vi.fn(
    async (_context?: DesktopDictationContext | null): Promise<DesktopDictationSessionResult> => ({
      ok: true,
      snapshot: options?.claimSnapshot ?? makeSnapshot("claimed"),
    }),
  );
  const accept = vi.fn(
    async (
      session: string,
      _context?: DesktopDictationContext | null,
    ): Promise<DesktopDictationSessionResult> => {
      if (options?.rejectOffer) {
        return { ok: false, code: "disconnected", message: "Disconnected" };
      }
      return {
        ok: true,
        snapshot: makeSnapshot(session, {
          features: options?.acceptFeatures ?? DEFAULT_FEATURES,
        }),
      };
    },
  );
  const decline = vi.fn(async (_session: string) => {});
  const updateContext = vi.fn(
    async (_session: string, _context: DesktopDictationContext | null) => {},
  );
  const end = vi.fn(
    async (_session: string): Promise<DesktopDictationEndReply> =>
      options?.endReply ?? { accepted: true },
  );
  const move = vi.fn(async (_session: string, _context?: DesktopDictationContext | null) => 1);
  const ack = vi.fn(async (_session: string, _applied: boolean, _message?: string | null) => {});
  const cancel = vi.fn(
    async (_session: string, _code?: string | null, _message?: string | null) => {},
  );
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
        start,
        claim,
        accept,
        decline,
        updateContext,
        end,
        move,
        ack,
        cancel,
      },
    },
  });
  return {
    deliver: (event: DesktopDictationEvent) => deliver(event),
    start,
    claim,
    accept,
    decline,
    updateContext,
    end,
    move,
    ack,
    cancel,
    [Symbol.dispose]() {
      if (previous) Object.defineProperty(window, "desktopBridge", previous);
      else Reflect.deleteProperty(window, "desktopBridge");
    },
  };
}

async function startActiveSession(
  bridge: ReturnType<typeof installDictationBridge>,
  session: string,
  features: readonly string[] = ["visualization", "live_transcript", "context"],
) {
  await bridge.deliver({
    kind: "offer",
    session,
    provider: "Speech",
    features,
  });
  await bridge.deliver({
    kind: "active",
    phase: "capturing",
    session,
    provider: "Speech",
    features,
    owned: true,
    canMove: true,
    revision: 0,
    status: CAPTURING_STATUS,
    latestTranscript: null,
  });
}

it("replaces the captured input selection after focus moves and submits its original form", async () => {
  const submit = vi.fn((event: React.FormEvent) => event.preventDefault());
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

it("submits existing content without erasing the selection when transcript text is empty and submit is true (RFC §5.4.4)", async () => {
  const inputSubmit = vi.fn((event: React.FormEvent) => event.preventDefault());
  const editorSubmit = vi.fn((event: React.FormEvent) => event.preventDefault());
  await using screen = await render(
    <>
      <form onSubmit={inputSubmit}>
        <input aria-label="plain" defaultValue="keep my selection" />
      </form>
      <form onSubmit={editorSubmit}>
        <div data-testid="editor" />
      </form>
    </>,
    { router: false },
  );
  const plain = screen.getByRole("textbox", { name: "plain" }).element() as HTMLInputElement;
  plain.focus();
  plain.setSelectionRange(5, 17);
  const plainTarget = captureDictationTarget(document)!;
  expect(plainTarget.apply("", true)).toBe(true);
  expect(plain.value).toBe("keep my selection");
  expect(inputSubmit).toHaveBeenCalledOnce();
  plainTarget.dispose();

  const editor = new Editor({
    element: screen.getByTestId("editor").element() as HTMLElement,
    extensions: [StarterKit],
    content: "<p>hello world</p>",
  });
  const unregister = registerDictationTiptap(editor);
  try {
    editor.commands.setTextSelection({ from: 7, to: 12 });
    editor.view.dom.focus();
    const tiptapTarget = captureDictationTarget(document)!;
    expect(tiptapTarget.apply("", true)).toBe(true);
    expect(editor.getText()).toBe("hello world");
    expect(editorSubmit).toHaveBeenCalledOnce();
    tiptapTarget.dispose();
  } finally {
    unregister();
    editor.destroy();
  }
});

it("fails if an ordinary input changed instead of replacing unrelated text", async () => {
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

it("renders non-destructive revisable LiveTranscript decorations in Tiptap without mutating doc, replaces earlier stable text, ignores stale revisions, and clears on transcript/ended/disconnected", async () => {
  await using screen = await render(<div data-testid="editor" />, { router: false });
  const editor = new Editor({
    element: screen.getByTestId("editor").element() as HTMLElement,
    extensions: [StarterKit],
    content: "<p>Draft</p>",
  });
  const unregister = registerDictationTiptap(editor);
  using bridge = installDictationBridge();
  const stop = startDictationTargets();
  try {
    editor.commands.setTextSelection(6);
    editor.view.dom.focus();
    await startActiveSession(bridge, "live-tiptap");

    await bridge.deliver({
      kind: "live_transcript",
      session: "live-tiptap",
      transcript: { revision: 2, stable: "We should ship ", tentative: "tonite" },
    });
    // Document MUST remain untouched while preview widget renders inline.
    expect(editor.getText()).toBe("Draft");
    const preview = screen.container.querySelector("[data-dictation-live-preview]")!;
    expect(preview).not.toBeNull();
    expect(preview.querySelector("[data-dictation-preview-stable]")?.textContent).toBe(
      "We should ship ",
    );
    expect(preview.querySelector("[data-dictation-preview-tentative]")?.textContent).toBe("tonite");

    // Out-of-order revision <= current MUST be ignored.
    await bridge.deliver({
      kind: "live_transcript",
      session: "live-tiptap",
      transcript: { revision: 1, stable: "stale", tentative: "" },
    });
    expect(preview.querySelector("[data-dictation-preview-stable]")?.textContent).toBe(
      "We should ship ",
    );

    // Higher revision completely replaces earlier stable text (can rewrite/shorten).
    await bridge.deliver({
      kind: "live_transcript",
      session: "live-tiptap",
      transcript: { revision: 3, stable: "Ship tonight.", tentative: "" },
    });
    expect(editor.getText()).toBe("Draft");
    const replaced = screen.container.querySelector("[data-dictation-live-preview]")!;
    expect(replaced.textContent).toBe("Ship tonight.");
    expect(replaced.querySelector("[data-dictation-preview-tentative]")).toBeNull();

    // Empty stable + tentative clears the widget.
    await bridge.deliver({
      kind: "live_transcript",
      session: "live-tiptap",
      transcript: { revision: 4, stable: "", tentative: "" },
    });
    expect(screen.container.querySelector("[data-dictation-live-preview]")).toBeNull();

    // Another preview followed by final transcript clears widget and commits authoritative text.
    await bridge.deliver({
      kind: "live_transcript",
      session: "live-tiptap",
      transcript: { revision: 5, stable: "temp", tentative: "..." },
    });
    expect(screen.container.querySelector("[data-dictation-live-preview]")).not.toBeNull();
    await bridge.deliver({
      kind: "transcript",
      session: "live-tiptap",
      transcript: { text: ": Final text.", submit: false },
    });
    expect(screen.container.querySelector("[data-dictation-live-preview]")).toBeNull();
    expect(editor.getText()).toBe("Draft: Final text.");
    expect(bridge.ack).toHaveBeenCalledWith("live-tiptap", true, null);

    // Abrupt disconnected event discards live preview without committing anything to doc.
    await startActiveSession(bridge, "live-disconnect");
    await bridge.deliver({
      kind: "live_transcript",
      session: "live-disconnect",
      transcript: { revision: 1, stable: "never commit", tentative: " this" },
    });
    expect(screen.container.querySelector("[data-dictation-live-preview]")).not.toBeNull();
    await bridge.deliver({ kind: "disconnected", code: "eof", message: "Broker crashed" });
    expect(screen.container.querySelector("[data-dictation-live-preview]")).toBeNull();
    expect(editor.getText()).toBe("Draft: Final text.");
    expect(dictationState.getState().sessions).toEqual([]);
  } finally {
    stop();
    unregister();
    editor.destroy();
  }
});

it("renders provisional LiveTranscript banner for plain input without mutating value until final transcript", async () => {
  await using screen = await render(
    <>
      <input aria-label="note" defaultValue="Base: " style={{ width: 280 }} />
      <DictationIndicators />
    </>,
    { router: false },
  );
  using bridge = installDictationBridge();
  const stop = startDictationTargets();
  try {
    const input = screen.getByRole("textbox", { name: "note" }).element() as HTMLInputElement;
    input.focus();
    input.setSelectionRange(6, 6);
    await startActiveSession(bridge, "plain-live");

    await bridge.deliver({
      kind: "live_transcript",
      session: "plain-live",
      transcript: { revision: 1, stable: "Hello ", tentative: "there" },
    });
    expect(input.value).toBe("Base: ");
    const banner = page.getByText("Hello there");
    await expect.element(banner).toBeVisible();

    await bridge.deliver({
      kind: "live_transcript",
      session: "plain-live",
      transcript: { revision: 2, stable: "Hi!", tentative: "" },
    });
    expect(input.value).toBe("Base: ");
    await expect.element(page.getByText("Hi!")).toBeVisible();

    await bridge.deliver({
      kind: "ended",
      session: "plain-live",
      code: "user_cancelled",
      message: null,
    });
    expect(input.value).toBe("Base: ");
    expect(document.querySelector("[data-dictation-live-preview-banner]")).toBeNull();
  } finally {
    stop();
  }
});

it("reattaches a pending selection to its own remounted draft and maps subsequent edits", async () => {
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

it("keeps long sessions alive indefinitely without local timeout and cleans up cleanly on broker ended(timeout) without calling ack", async () => {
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
  await startActiveSession(bridge, "long-session");

  // Even after 4 hours with zero local events, renderer MUST NOT auto-expire or call ack(false).
  await vi.advanceTimersByTimeAsync(4 * 60 * 60 * 1000);
  expect(target.dispose).not.toHaveBeenCalled();
  expect(bridge.ack).not.toHaveBeenCalled();

  // Broker PROVIDER_TIMEOUT / DELIVERY_TIMEOUT arrives as ended(code: "timeout").
  await bridge.deliver({
    kind: "ended",
    session: "long-session",
    code: "timeout",
    message: "Provider heartbeat timed out",
  });
  expect(target.dispose).toHaveBeenCalledOnce();
  expect(errors).toHaveBeenCalledOnce();
  await expect.element(page.getByText("Dictation timed out")).toBeVisible();
  // MUST NOT call ack outside Delivering (session already terminated at Broker).
  expect(bridge.ack).not.toHaveBeenCalled();
});

it.each(["completion", "cancellation", "rejection", "teardown"] as const)(
  "releases dictation cleanly on %s",
  async (ending) => {
    await using screen = await render(<input aria-label="dictation" />, { router: false });
    using _timers = fakeTimers();
    using errors = vi.spyOn(console, "error").mockImplementation(() => {});
    const input = screen.getByRole("textbox").element() as HTMLInputElement;
    const target = { apply: vi.fn(() => true), dispose: vi.fn() };
    const unregister = registerDictationEditor(input, () => target);
    using bridge = installDictationBridge({ rejectOffer: ending === "rejection" });
    const stop = startDictationTargets();
    using _cleanup = {
      [Symbol.dispose]() {
        stop();
        unregister();
      },
    };
    input.focus();
    await bridge.deliver({
      kind: "offer",
      session: "normal",
      provider: "Speech",
      features: ["visualization"],
    });
    if (ending === "completion")
      await bridge.deliver({
        kind: "transcript",
        session: "normal",
        transcript: { text: "finished", submit: false },
      });
    else if (ending === "cancellation")
      await bridge.deliver({ kind: "ended", session: "normal", code: "user_cancelled" });
    else if (ending === "teardown") stop();
    expect(target.dispose).toHaveBeenCalledOnce();
    expect(errors).not.toHaveBeenCalled();
    expect(target.apply).toHaveBeenCalledTimes(ending === "completion" ? 1 : 0);
  },
);

it("renders coarse visualization bands (up to 16) when available and falls back to level meter, and moves selection on click with fresh context", async () => {
  const submit = vi.fn((event: React.FormEvent) => event.preventDefault());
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
  await startActiveSession(bridge, "ui", ["visualization", "context"]);

  const originalBars = page.getByRole("status", { name: "Recording: first", exact: true });
  await expect.element(originalBars).toBeVisible();

  // Level-only fallback (bands: null)
  await bridge.deliver({
    kind: "visualization",
    session: "ui",
    frame: { level: 0.8, bands: null },
  });
  await vi.waitFor(() => {
    expect(
      originalBars.element().querySelector('[data-dictation-visualization="level"]'),
    ).not.toBeNull();
    const bars = originalBars.element().querySelectorAll<HTMLElement>("span");
    expect(bars[bars.length - 1]?.style.transform).toBe("scaleY(0.8)");
  });

  // Coarse bands (capped at 16)
  await bridge.deliver({
    kind: "visualization",
    session: "ui",
    frame: { level: 0.6, bands: [0.2, 0.4, 0.6, 0.8, 1.0] },
  });
  await vi.waitFor(() => {
    const bandEl = originalBars.element().querySelector('[data-dictation-visualization="bands"]');
    expect(bandEl).not.toBeNull();
    expect(bandEl?.querySelectorAll("span")).toHaveLength(5);
  });

  second.focus();
  second.setSelectionRange(6, 11);
  await expect.element(originalBars).toBeVisible();
  await page.getByRole("button", { name: "Move dictation here: second", exact: true }).click();
  // Move pushes fresh context for the new target!
  expect(bridge.move).toHaveBeenCalledWith(
    "ui",
    expect.objectContaining({
      field_kind: "plain_text",
      location: "second",
      before_cursor: "hello ",
      selected: "world",
      after_cursor: "",
    }),
  );
  await expect
    .element(page.getByRole("status", { name: "Recording: second", exact: true }))
    .toBeVisible();
  await expect
    .element(page.getByRole("button", { name: "Move dictation here: first", exact: true }))
    .toBeVisible();
  first.focus();
  await bridge.deliver({
    kind: "transcript",
    session: "ui",
    transcript: { text: "speech", submit: true },
  });
  expect(first.value).toBe("original");
  expect(second.value).toBe("hello speech");
  expect(document.activeElement).toBe(first);
  expect(submit).toHaveBeenCalledOnce();
  expect(bridge.ack).toHaveBeenCalledWith("ui", true, null);
  await expect
    .element(page.getByRole("button", { name: "Move dictation here: first", exact: true }))
    .not.toBeInTheDocument();
  await vi.waitFor(() => expect(second.style.paddingInlineEnd).toBe(originalPadding));
});

it("docks composer dictation with non-optimistic Finish button, status states (stalled/retrying countdown/uploading/error), and external claim button", async () => {
  await using screen = await render(
    <>
      <div data-chat-composer-surface="" style={{ width: 420 }}>
        <div data-dictation-composer-editor="">
          <textarea
            aria-label="thread composer"
            style={{ width: "100%", padding: 8 }}
            defaultValue="Draft prompt"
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
      </div>
      <DictationIndicators />
    </>,
    { router: false },
  );
  using bridge = installDictationBridge({
    claimSnapshot: makeSnapshot("claimed-ext", {
      provider: "External ASR",
      features: ["visualization", "live_transcript", "end_intent", "context"],
      latest_transcript: { revision: 1, stable: "External ", tentative: "preview" },
    }),
  });
  const stop = startDictationTargets();
  using _cleanup = { [Symbol.dispose]: stop };

  // 1. externalActive shows "Move dictation here" claim button; active_cleared hides it; re-shown then clicked claims session!
  await bridge.deliver({ kind: "external_active", active: true });
  const claimBtn = page.getByRole("button", {
    name: "Move dictation here: thread composer",
    exact: true,
  });
  await expect.element(claimBtn).toBeVisible();

  await bridge.deliver({ kind: "active_cleared" });
  await expect.element(claimBtn).not.toBeInTheDocument();

  await bridge.deliver({ kind: "external_active", active: true });
  await expect.element(claimBtn).toBeVisible();
  const textarea = screen
    .getByRole("textbox", { name: "thread composer" })
    .element() as HTMLTextAreaElement;
  textarea.setSelectionRange(textarea.value.length, textarea.value.length);
  await claimBtn.click();

  expect(bridge.claim).toHaveBeenCalledWith(
    expect.objectContaining({
      field_kind: "plain_text",
      location: "thread composer",
      before_cursor: "Draft prompt",
    }),
  );
  await expect.element(claimBtn).not.toBeInTheDocument();
  await expect
    .element(page.getByRole("status", { name: "Recording: thread composer", exact: true }))
    .toBeVisible();

  // 2. Stalled indicator
  await bridge.deliver({
    kind: "status",
    session: "claimed-ext",
    status: { phase: "capturing", state: "ok", stalled: true },
  });
  await expect
    .element(
      page.getByRole("status", {
        name: "Waiting for speech engine…: thread composer",
        exact: true,
      }),
    )
    .toBeVisible();

  // 3. Retrying with offline + retry_after_ms countdown
  await bridge.deliver({
    kind: "status",
    session: "claimed-ext",
    status: {
      phase: "capturing",
      state: "retrying",
      stalled: false,
      code: "offline",
      retry_after_ms: 4000,
    },
  });
  await expect
    .element(
      page.getByRole("status", {
        name: /Offline; retrying in \d+s…: thread composer/,
      }),
    )
    .toBeVisible();

  // 4. Error status
  await bridge.deliver({
    kind: "status",
    session: "claimed-ext",
    status: {
      phase: "capturing",
      state: "error",
      stalled: false,
      code: "mic_unavailable",
    },
  });
  await expect
    .element(
      page.getByRole("status", {
        name: "Microphone unavailable: thread composer",
        exact: true,
      }),
    )
    .toBeVisible();

  // Back to healthy ok -> test non-optimistic Finish button!
  await bridge.deliver({
    kind: "status",
    session: "claimed-ext",
    status: CAPTURING_STATUS,
  });

  // Rejected end (user_continuing) -> stays in capturing and shows brief rejection notice!
  bridge.end.mockResolvedValueOnce({
    accepted: false,
    code: "user_continuing",
    message: "PTT held",
  });
  const finishBtn = page.getByRole("button", { name: "Finish dictation", exact: true });
  await expect.element(finishBtn).toBeVisible();
  await finishBtn.click();
  expect(bridge.end).toHaveBeenCalledWith("claimed-ext");
  await expect
    .element(
      page.getByRole("status", {
        name: "Dictation is still active: thread composer",
        exact: true,
      }),
    )
    .toBeVisible();
  expect(dictationState.getState().sessions[0]?.phase).toBe("capturing");

  // Accepted end -> transitions to processing and hides Finish button!
  bridge.end.mockResolvedValueOnce({ accepted: true });
  await finishBtn.click();
  await expect
    .element(page.getByRole("status", { name: "Transcribing…: thread composer", exact: true }))
    .toBeVisible();
  await expect.element(finishBtn).not.toBeInTheDocument();

  // Uploading substate in processing
  await bridge.deliver({
    kind: "status",
    session: "claimed-ext",
    status: { phase: "processing", state: "ok", stalled: false, code: "uploading" },
  });
  await expect
    .element(page.getByRole("status", { name: "Uploading…: thread composer", exact: true }))
    .toBeVisible();

  // Cancel button
  await page.getByRole("button", { name: "Cancel dictation", exact: true }).click();
  expect(bridge.cancel).toHaveBeenCalledWith("claimed-ext");
});

it("never reads context from password, OTP, or credit-card DOM inputs (RFC §5.4.5)", async () => {
  await using screen = await render(
    <>
      <input type="password" aria-label="pw" defaultValue="hunter2" />
      <input type="text" autoComplete="one-time-code" aria-label="otp" defaultValue="123456" />
      <input type="text" autoComplete="cc-number" aria-label="card" defaultValue="4111" />
    </>,
    { router: false },
  );
  const pw = screen.container.querySelector<HTMLInputElement>('input[type="password"]')!;
  pw.focus();
  expect(captureDictationTarget(document)).toBeNull();

  const otp = screen.getByRole("textbox", { name: "otp" }).element() as HTMLInputElement;
  otp.focus();
  const otpTarget = captureDictationTarget(document)!;
  expect(otpTarget.readContext?.()).toBeNull();
  otpTarget.dispose();

  const card = screen.getByRole("textbox", { name: "card" }).element() as HTMLInputElement;
  card.focus();
  const cardTarget = captureDictationTarget(document)!;
  expect(cardTarget.readContext?.()).toBeNull();
  cardTarget.dispose();
});

it("debounces mid-session context updates by 300 ms during capturing", async () => {
  await using screen = await render(<div data-testid="editor" />, { router: false });
  using _timers = fakeTimers();
  const editor = new Editor({
    element: screen.getByTestId("editor").element() as HTMLElement,
    extensions: [StarterKit],
    content: "<p>Hello</p>",
  });
  const unregister = registerDictationTiptap(editor);
  using bridge = installDictationBridge();
  const stop = startDictationTargets();
  try {
    editor.commands.setTextSelection(6);
    editor.view.dom.focus();
    await startActiveSession(bridge, "ctx-debounce", ["context"]);

    // Rapid typing triggers only ONE debounced updateContext after 300 ms.
    editor.view.dispatch(editor.state.tr.insertText(" a", 6));
    editor.view.dispatch(editor.state.tr.insertText("b", 8));
    await vi.advanceTimersByTimeAsync(CONTEXT_DEBOUNCE_MS - 1);
    expect(bridge.updateContext).not.toHaveBeenCalled();

    await vi.advanceTimersByTimeAsync(1);
    expect(bridge.updateContext).toHaveBeenCalledTimes(1);
    expect(bridge.updateContext).toHaveBeenCalledWith(
      "ctx-debounce",
      expect.objectContaining({
        field_kind: "prompt",
        before_cursor: "Hello ab",
      }),
    );
  } finally {
    stop();
    unregister();
    editor.destroy();
  }
});

it("offers moves only for the new capturing session while the previous session is processing", async () => {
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
  first.focus();
  await startActiveSession(bridge, "old");
  await bridge.deliver({
    kind: "status",
    session: "old",
    status: { phase: "processing", state: "ok", stalled: false },
  });
  second.focus();
  await startActiveSession(bridge, "new");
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
    transcript: { text: "first transcript", submit: false },
  });
  expect(first.value).toBe("first transcript");
  expect(second.value).toBe("");
  expect(dictationState.getState().sessions.map((entry) => entry.session)).toEqual(["new"]);
  await bridge.deliver({ kind: "ended", session: "new", code: "user_cancelled" });
  expect(dictationState.getState().sessions).toEqual([]);
  await expect
    .element(page.getByRole("button", { name: /Move dictation here/ }))
    .not.toBeInTheDocument();
});

it.each(["rejected", "superseded", "cancelled", "finishing"] as const)(
  "releases pending move targets when %s",
  async (outcome) => {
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
    await startActiveSession(bridge, "race");
    const active = {
      kind: "active" as const,
      phase: "capturing" as const,
      session: "race",
      provider: "Speech",
      features: ["visualization"],
      owned: true,
      canMove: true,
      revision: 0,
      status: CAPTURING_STATUS,
      latestTranscript: null,
    };
    const pending = pendingMove();
    bridge.move.mockReturnValueOnce(pending.promise);
    const moved = dictationState.getState().move!("race", second);
    if (outcome === "rejected") pending.reject(new Error("Already finished"));
    else {
      if (outcome === "superseded") await bridge.deliver({ ...active, owned: false, revision: 2 });
      if (outcome === "cancelled")
        await bridge.deliver({ kind: "ended", session: "race", code: "user_cancelled" });
      if (outcome === "finishing") await bridge.deliver({ ...active, canMove: false });
      pending.resolve(1);
    }
    expect(await moved).toBe(false);
    if (outcome === "rejected" || outcome === "finishing") {
      expect(original.dispose).not.toHaveBeenCalled();
      await bridge.deliver({
        kind: "transcript",
        session: "race",
        transcript: { text: "speech", submit: false },
      });
      expect(original.apply).toHaveBeenCalledOnce();
    }
    expect(candidate.apply).not.toHaveBeenCalled();
    expect(original.dispose).toHaveBeenCalledOnce();
    expect(candidate.dispose).toHaveBeenCalledOnce();
  },
);

it("inserts into a transferred destination even if delivery arrives before its move receipt", async () => {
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
  await startActiveSession(bridge, "fast-delivery");
  const active = {
    kind: "active" as const,
    phase: "capturing" as const,
    session: "fast-delivery",
    provider: "Speech",
    features: [],
    owned: true,
    canMove: true,
    revision: 0,
    status: CAPTURING_STATUS,
    latestTranscript: null,
  };
  const pending = pendingMove();
  bridge.move.mockReturnValueOnce(pending.promise);
  const moved = dictationState.getState().move!("fast-delivery", second);
  await bridge.deliver({ ...active, revision: 1 });
  await bridge.deliver({ ...active, revision: 1, canMove: false });
  await bridge.deliver({
    kind: "transcript",
    session: "fast-delivery",
    transcript: { text: "speech", submit: true },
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
  await startActiveSession(bridge, "in-provider");
  await expect
    .element(page.getByRole("status", { name: "Recording: provider-field", exact: true }))
    .toBeVisible();
  await bridge.deliver({ kind: "ended", session: "in-provider", code: "user_cancelled" });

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
  await startActiveSession(bridge, "outside-provider");
  await expect.element(withoutProvider.getByText("App stays visible")).toBeVisible();
  expect(consoleError).toHaveBeenCalled();
  await bridge.deliver({ kind: "ended", session: "outside-provider", code: "user_cancelled" });
});

it("stays responsive and avoids oscillation with narrow, content-box, and overflow-clipped inputs", async () => {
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
  await startActiveSession(bridge, "narrow-loop");

  const composerStatus = page.getByRole("status", { name: "Recording: composer", exact: true });
  await expect.element(composerStatus).toBeVisible();
  await expect
    .element(page.getByRole("button", { name: "Move dictation here: Content box field" }))
    .toBeVisible();

  for (let i = 1; i <= 10; i += 1) {
    await bridge.deliver({
      kind: "visualization",
      session: "narrow-loop",
      frame: { level: i / 10, bands: null },
    });
  }
  window.dispatchEvent(new Event("resize"));
  await bridge.deliver({
    kind: "visualization",
    session: "narrow-loop",
    frame: { level: 0.7, bands: null },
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
    transcript: { text: "still responsive", submit: false },
  });
  expect(composer.value).toBe("still responsive");
  expect(bridge.ack).toHaveBeenCalledWith("narrow-loop", true, null);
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

it("delivers dictated text into the saved citation after clicking Save in Cite and Edit-Citation dialogs, and preserves comment on empty+submit", async () => {
  const { citation, Harness } = createCitationDictationFixture();
  await using screen = await render(<Harness />);
  using bridge = installDictationBridge();
  const stop = startDictationTargets();
  using _cleanup = { [Symbol.dispose]: stop };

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
    transcript: { text: "dictated after save", submit: false },
  });
  expect(bridge.ack).toHaveBeenCalledWith("save-cite", true, null);
  await expect
    .element(screen.getByTestId("prompt-output"))
    .toHaveAttribute(
      "data-prompt",
      `See ${serializeAssistantCitation(withAssistantCitationComment(citation, "dictated after save"))} `,
    );

  // Empty text + submit: true inside open citation dialog saves existing comment without erasing selection!
  await userEvent.click(page.getByRole("button", { name: "Edit citation comment" }));
  await expect.element(comment).toBeVisible();
  await expect.element(comment).toHaveValue("dictated after save");
  (comment.element() as HTMLTextAreaElement).setSelectionRange(0, 8);

  await startActiveSession(bridge, "empty-submit-cite");
  await bridge.deliver({
    kind: "transcript",
    session: "empty-submit-cite",
    transcript: { text: "", submit: true },
  });
  expect(bridge.ack).toHaveBeenCalledWith("empty-submit-cite", true, null);
  await expect.element(comment).not.toBeInTheDocument();
  await expect
    .element(screen.getByTestId("prompt-output"))
    .toHaveAttribute(
      "data-prompt",
      `See ${serializeAssistantCitation(withAssistantCitationComment(citation, "dictated after save"))} `,
    );
});

it("waits on Send without end_intent, and requires Broker end acceptance when end_intent is negotiated", async () => {
  const sentPrompts: string[] = [];
  const { citation, Harness } = createCitationDictationFixture({
    onSend: (prompt) => sentPrompts.push(prompt),
  });
  await using screen = await render(<Harness />);
  using bridge = installDictationBridge({ acceptFeatures: ["visualization", "context"] });
  const stop = startDictationTargets();
  using _cleanup = { [Symbol.dispose]: stop };

  await userEvent.click(screen.getByRole("button", { name: "Cite" }));
  const comment = page.getByLabelText("Comment on selected text");
  await expect.element(comment).toHaveFocus();
  await userEvent.keyboard("Note");

  await startActiveSession(bridge, "send-toggle", ["visualization", "context"]);

  const sendButton = page.getByRole("button", { name: /^Send/ });
  await userEvent.click(sendButton);

  await expect.element(comment).toBeVisible();
  await expect.element(sendButton).toHaveAttribute("aria-pressed", "true");
  await expect.element(page.getByText("Waiting for dictation to finish")).toBeVisible();
  expect(sentPrompts).toEqual([]);

  // Click Send again -> cancels wait
  await userEvent.click(sendButton);
  await expect.element(page.getByText("Waiting for dictation to finish")).not.toBeInTheDocument();

  await bridge.deliver({
    kind: "transcript",
    session: "send-toggle",
    transcript: { text: "inserted", submit: false },
  });
  expect(sentPrompts).toEqual([]);

  // With end_intent: Send calls bridge.end non-optimistically; rejection does NOT arm pendingSend!
  bridge.accept.mockResolvedValueOnce({
    ok: true,
    snapshot: makeSnapshot("send-end-intent", { features: [...DEFAULT_FEATURES] }),
  });
  await startActiveSession(bridge, "send-end-intent", [...DEFAULT_FEATURES]);

  bridge.end.mockResolvedValueOnce({ accepted: false, code: "user_continuing" });
  await userEvent.click(sendButton);
  expect(bridge.end).toHaveBeenCalledWith("send-end-intent");
  await expect.element(page.getByText("Waiting for dictation to finish")).not.toBeInTheDocument();

  bridge.end.mockResolvedValueOnce({ accepted: true });
  await userEvent.click(sendButton);
  await expect.element(page.getByText("Waiting for dictation to finish")).toBeVisible();

  await bridge.deliver({
    kind: "transcript",
    session: "send-end-intent",
    transcript: { text: "final", submit: false },
  });
  expect(sentPrompts).toEqual([
    `See ${serializeAssistantCitation(withAssistantCitationComment(citation, "Note inserted final"))} `,
  ]);
});
