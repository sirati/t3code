import { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { createRef, type Ref } from "react";
import { expect, it, vi } from "vite-plus/test";
import { userEvent } from "vite-plus/test/browser";

const persisted = vi.hoisted(() => ({ title: "", canOperate: true }));
const openMenu = vi.hoisted(() => vi.fn());
vi.mock(import("../../state/session"), async (importOriginal) => ({
  ...(await importOriginal()),
  useEnvironmentScope: () => persisted.canOperate,
  readEnvironmentScope: () => persisted.canOperate,
}));
vi.mock(import("../../state/use-orchestration-command"), async (importOriginal) => ({
  ...(await importOriginal()),
  useOrchestrationCommand: (() =>
    async ({ input }: { input: { title: string } }) => {
      persisted.title = input.title;
      return { _tag: "Success" };
    }) as never,
}));
vi.mock(import("~/hooks/useThreadActionMenu"), () => ({
  useThreadActionMenu: ({ threadRef }) => ({
    openMenu: () => openMenu(threadRef?.threadId),
    closeMenu: () => {},
    readMenu: () => null,
  }),
}));

import { render } from "../../../test/render";
import { ChatHeader, type ChatHeaderHandle } from "./ChatHeader";

function header(
  title: string,
  options?: {
    readonly ref?: Ref<ChatHeaderHandle>;
    readonly isServerThread?: boolean;
  },
) {
  return (
    <>
      <ChatHeader
        ref={options?.ref}
        activeThreadEnvironmentId={EnvironmentId.make("environment")}
        activeThreadId={ThreadId.make("thread")}
        activeThreadTitle={title}
        isServerThread={options?.isServerThread ?? true}
        activeProject={null}
        originTitle={null}
        originDescription={null}
        onOpenOrigin={() => {}}
        rightPanelOpen={false}
        onNewThreadInProject={() => {}}
      />
      <div tabIndex={0}>Outside rename</div>
    </>
  );
}

it.each(["blur", "Enter"] as const)(
  "preserves a concurrent title update when an untouched rename ends with %s",
  async (finish) => {
    persisted.title = "New thread";
    persisted.canOperate = true;
    await using screen = await render(header(persisted.title));
    await screen.getByRole("button", { name: "Thread actions for New thread" }).dblClick();
    const input = screen.getByRole("textbox", { name: "Thread title" });
    await expect.element(input).toHaveValue("New thread");

    persisted.title = "Fix login redirect";
    await screen.rerender(header(persisted.title));
    openMenu.mockClear();
    const outside = screen.getByText("Outside rename");
    if (finish === "Enter") await userEvent.keyboard("{Enter}");
    else await outside.click();

    await expect.element(input).not.toBeInTheDocument();
    await expect
      .element(
        finish === "Enter"
          ? screen.getByRole("button", { name: "Thread actions for Fix login redirect" })
          : outside,
      )
      .toHaveFocus();
    expect(openMenu).not.toHaveBeenCalled();
    expect(persisted.title).toBe("Fix login redirect");

    await screen.rerender(header(persisted.title));
    await screen.getByRole("button", { name: "Thread actions for Fix login redirect" }).dblClick();
    await screen.getByRole("textbox", { name: "Thread title" }).fill("My edited title");
    persisted.title = "Another concurrent title";
    await screen.rerender(header(persisted.title));
    await userEvent.keyboard("{Enter}");
    await expect
      .element(screen.getByRole("textbox", { name: "Thread title" }))
      .not.toBeInTheDocument();
    await expect
      .element(screen.getByRole("button", { name: "Thread actions for Another concurrent title" }))
      .toHaveFocus();
    expect(persisted.title).toBe("My edited title");
  },
);

it("does not open the current thread's menu when the parent is right-clicked", async () => {
  openMenu.mockClear();
  await using screen = await render(
    <ChatHeader
      activeThreadEnvironmentId={EnvironmentId.make("environment")}
      activeThreadId={ThreadId.make("thread")}
      activeThreadTitle="Child thread"
      isServerThread
      activeProject={null}
      originTitle="Parent thread"
      originDescription="Open parent thread: Parent thread"
      onOpenOrigin={() => {}}
      originThreadEnvironmentId={EnvironmentId.make("environment")}
      originThreadId={ThreadId.make("parent")}
      rightPanelOpen={false}
    />,
  );
  await screen
    .getByRole("button", { name: "Open parent thread: Parent thread" })
    .click({ button: "right" });
  expect(openMenu).not.toHaveBeenCalledWith("thread");
  expect(openMenu).toHaveBeenLastCalledWith("parent");

  await screen
    .getByRole("button", { name: "Thread actions for Child thread" })
    .click({ button: "right" });
  expect(openMenu).toHaveBeenLastCalledWith("thread");
});

it("starts inline rename via ChatHeaderHandle, guards re-entry/draft/read-only, and commits or cancels", async () => {
  persisted.title = "Initial thread";
  persisted.canOperate = true;
  const ref = createRef<ChatHeaderHandle>();
  await using screen = await render(header(persisted.title, { ref }));

  expect(ref.current?.startRename()).toBe(true);
  const input = screen.getByRole("textbox", { name: "Thread title" });
  await expect.element(input).toHaveFocus();
  await expect.element(input).toHaveValue("Initial thread");
  const inputElement = input.element() as HTMLInputElement;
  expect(inputElement.selectionStart).toBe(0);
  expect(inputElement.selectionEnd).toBe("Initial thread".length);
  expect(ref.current?.startRename()).toBe(false);

  await userEvent.keyboard("{Escape}");
  await expect.element(input).not.toBeInTheDocument();
  expect(persisted.title).toBe("Initial thread");

  expect(ref.current?.startRename()).toBe(true);
  await screen.getByRole("textbox", { name: "Thread title" }).fill("Renamed via F2");
  await userEvent.keyboard("{Enter}");
  await expect
    .element(screen.getByRole("textbox", { name: "Thread title" }))
    .not.toBeInTheDocument();
  expect(persisted.title).toBe("Renamed via F2");

  await screen.rerender(header(persisted.title, { ref, isServerThread: false }));
  expect(ref.current?.startRename()).toBe(false);

  persisted.canOperate = false;
  await screen.rerender(header(persisted.title, { ref, isServerThread: true }));
  expect(ref.current?.startRename()).toBe(false);
});
