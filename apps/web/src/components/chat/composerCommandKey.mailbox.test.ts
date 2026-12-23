import { describe, expect, it } from "vite-plus/test";
import { resolveMailboxEmptyComposerAction } from "./composerCommandKey";

function makeEnterEvent(
  overrides: Partial<
    Pick<
      KeyboardEvent,
      "metaKey" | "ctrlKey" | "shiftKey" | "altKey" | "isComposing" | "keyCode" | "repeat"
    >
  > = {},
) {
  return {
    metaKey: false,
    ctrlKey: false,
    shiftKey: false,
    altKey: false,
    isComposing: false,
    keyCode: 13,
    repeat: false,
    ...overrides,
  };
}

describe("resolveMailboxEmptyComposerAction", () => {
  it("maps plain Enter on an empty composer in mailbox mode to defer", () => {
    expect(
      resolveMailboxEmptyComposerAction({
        key: "Enter",
        event: makeEnterEvent(),
        mailboxMode: true,
        routeKind: "server",
        isLiteralPendingAnswer: false,
        menuIsActive: false,
        isComposerEmpty: true,
        isMac: true,
      }),
    ).toBe("defer");
  });

  it("maps Cmd+Enter on macOS and Ctrl+Enter on non-macOS to mark-read", () => {
    expect(
      resolveMailboxEmptyComposerAction({
        key: "Enter",
        event: makeEnterEvent({ metaKey: true }),
        mailboxMode: true,
        routeKind: "server",
        isLiteralPendingAnswer: false,
        menuIsActive: false,
        isComposerEmpty: true,
        isMac: true,
      }),
    ).toBe("mark-read");

    expect(
      resolveMailboxEmptyComposerAction({
        key: "Enter",
        event: makeEnterEvent({ ctrlKey: true }),
        mailboxMode: true,
        routeKind: "server",
        isLiteralPendingAnswer: false,
        menuIsActive: false,
        isComposerEmpty: true,
        isMac: false,
      }),
    ).toBe("mark-read");

    // Cross-platform mismatch does not trigger mark-read.
    expect(
      resolveMailboxEmptyComposerAction({
        key: "Enter",
        event: makeEnterEvent({ ctrlKey: true }),
        mailboxMode: true,
        routeKind: "server",
        isLiteralPendingAnswer: false,
        menuIsActive: false,
        isComposerEmpty: true,
        isMac: true,
      }),
    ).toBeNull();
  });

  it("maps Shift+Cmd+Enter on macOS and Shift+Ctrl+Enter on non-macOS to snooze-4h", () => {
    const base = {
      key: "Enter",
      mailboxMode: true,
      routeKind: "server" as const,
      isLiteralPendingAnswer: false,
      menuIsActive: false,
      isComposerEmpty: true,
    };

    expect(
      resolveMailboxEmptyComposerAction({
        ...base,
        event: makeEnterEvent({ shiftKey: true, metaKey: true }),
        isMac: true,
      }),
    ).toBe("snooze-4h");

    expect(
      resolveMailboxEmptyComposerAction({
        ...base,
        event: makeEnterEvent({ shiftKey: true, ctrlKey: true }),
        isMac: false,
      }),
    ).toBe("snooze-4h");

    // Cross-platform mismatch, extra modifiers, and non-empty composers do not trigger snooze-4h.
    expect(
      resolveMailboxEmptyComposerAction({
        ...base,
        event: makeEnterEvent({ shiftKey: true, ctrlKey: true }),
        isMac: true,
      }),
    ).toBeNull();
    expect(
      resolveMailboxEmptyComposerAction({
        ...base,
        event: makeEnterEvent({ shiftKey: true, metaKey: true }),
        isMac: false,
      }),
    ).toBeNull();
    expect(
      resolveMailboxEmptyComposerAction({
        ...base,
        event: makeEnterEvent({ shiftKey: true, metaKey: true, ctrlKey: true }),
        isMac: true,
      }),
    ).toBeNull();
    expect(
      resolveMailboxEmptyComposerAction({
        ...base,
        event: makeEnterEvent({ shiftKey: true, metaKey: true, altKey: true }),
        isMac: true,
      }),
    ).toBeNull();
    expect(
      resolveMailboxEmptyComposerAction({
        ...base,
        isComposerEmpty: false,
        event: makeEnterEvent({ shiftKey: true, metaKey: true }),
        isMac: true,
      }),
    ).toBeNull();
  });

  it("returns null outside mailbox mode, on non-empty composers, drafts, menus, or shifted Enter", () => {
    const base = {
      key: "Enter",
      event: makeEnterEvent(),
      mailboxMode: true,
      routeKind: "server" as const,
      isLiteralPendingAnswer: false,
      menuIsActive: false,
      isComposerEmpty: true,
      isMac: true,
    };
    expect(resolveMailboxEmptyComposerAction({ ...base, mailboxMode: false })).toBeNull();
    expect(resolveMailboxEmptyComposerAction({ ...base, isComposerEmpty: false })).toBeNull();
    expect(resolveMailboxEmptyComposerAction({ ...base, routeKind: "draft" })).toBeNull();
    expect(resolveMailboxEmptyComposerAction({ ...base, menuIsActive: true })).toBeNull();
    expect(resolveMailboxEmptyComposerAction({ ...base, isLiteralPendingAnswer: true })).toBeNull();
    expect(
      resolveMailboxEmptyComposerAction({ ...base, event: makeEnterEvent({ shiftKey: true }) }),
    ).toBeNull();
    expect(
      resolveMailboxEmptyComposerAction({ ...base, event: makeEnterEvent({ isComposing: true }) }),
    ).toBeNull();
  });
});
