import { RegistryContext } from "@effect/atom-react";
import {
  AVAILABLE_CONNECTION_STATE,
  PrimaryConnectionTarget,
} from "@t3tools/client-runtime/connection";
import { EMPTY_SHELL_STATE, type EnvironmentShellState } from "@t3tools/client-runtime/state/shell";
import {
  EnvironmentId,
  GitRefName,
  ProjectId,
  ProviderInstanceId,
  ThreadId,
  type OrchestrationV2ThreadShell,
} from "@t3tools/contracts";
import { DEFAULT_RESOLVED_KEYBINDINGS } from "@t3tools/shared/keybindings";
import * as DateTime from "effect/DateTime";
import * as Option from "effect/Option";
import { AsyncResult, type Atom, AtomRegistry } from "effect/reactivity";
import { describe, expect, it } from "vite-plus/test";
import { page, userEvent } from "vite-plus/test/browser";

import { render } from "../../test/render";
import { useCommandPaletteStore } from "../commandPaletteStore";
import { environmentCatalog } from "../connection/catalog";
import { installDoubleSpaceShortcut } from "../shortcuts/doubleSpaceShortcut";
import {
  primaryServerKeybindingsAtom,
  primaryServerProvidersAtom,
  serverEnvironment,
} from "../state/server";
import { environmentShell } from "../state/shell";
import { threadEnvironment } from "../state/threads";
import { CommandPalette } from "./CommandPalette";

const ENV_ID = EnvironmentId.make("local");
const PROJECT_ID = ProjectId.make("proj-1");
const PROVIDER_ID = ProviderInstanceId.make("codex");

function makeShellThread(input: {
  readonly id: string;
  readonly title: string;
  readonly branch?: string | null;
  readonly latestUserMessageAt: string;
}): OrchestrationV2ThreadShell {
  const id = ThreadId.make(input.id);
  const ts = DateTime.makeUnsafe(input.latestUserMessageAt);
  return {
    id,
    projectId: PROJECT_ID,
    title: input.title,
    providerInstanceId: PROVIDER_ID,
    modelSelection: { instanceId: PROVIDER_ID, model: "gpt-5.4" },
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: input.branch ? GitRefName.make(input.branch) : null,
    worktreePath: null,
    activeProviderThreadId: null,
    lineage: { rootThreadId: id, parentThreadId: null, relationshipToParent: null },
    forkedFrom: null,
    createdBy: "user",
    creationSource: "web",
    latestRunId: null,
    activeRunId: null,
    status: "idle",
    pendingRuntimeRequest: null,
    latestVisibleMessage: null,
    latestUserMessageAt: ts,
    hasActionableProposedPlan: false,
    itemCount: 0,
    visibleItemCount: 0,
    createdAt: ts,
    updatedAt: ts,
    archivedAt: null,
    settledOverride: null,
    settledAt: null,
    deletedAt: null,
  };
}

function createTestRegistry() {
  const projectCreated = "2026-03-01T00:00:00.000Z";
  const snapshot = {
    schemaVersion: 1,
    snapshotSequence: 1,
    projects: [
      {
        id: PROJECT_ID,
        title: "Core",
        workspaceRoot: "/work/core",
        repositoryIdentity: null,
        defaultModelSelection: null,
        createdAt: projectCreated,
        updatedAt: projectCreated,
        scripts: [],
      },
    ],
    threads: [
      makeShellThread({
        id: "thread-gpu-title",
        title: "Fix GPU watchman",
        latestUserMessageAt: "2026-03-02T10:00:00.000Z",
      }),
      makeShellThread({
        id: "thread-gpu-branch",
        title: "General maintenance",
        branch: "fix/gpu-watchman",
        latestUserMessageAt: "2026-03-05T10:00:00.000Z",
      }),
      makeShellThread({
        id: "thread-auth",
        title: "Refactor auth scopes",
        latestUserMessageAt: "2026-03-06T10:00:00.000Z",
      }),
    ],
    archivedThreads: [],
  };
  const shell: EnvironmentShellState = {
    ...EMPTY_SHELL_STATE,
    status: "live",
    snapshot: Option.some(snapshot),
    error: Option.none(),
  };

  const initialValues: Array<readonly [Atom.Atom<unknown>, unknown, Atom.InitialValueOptions]> = [];
  const mountSeeded: Array<(registry: AtomRegistry.AtomRegistry) => void> = [];
  const seed = <A,>(atom: Atom.Atom<A>, value: A) => {
    initialValues.push([atom, value, { skipInitialRun: true }]);
    mountSeeded.push((registry) => {
      registry.mount(atom);
    });
  };

  seed(
    environmentCatalog.catalogAtom,
    AsyncResult.success({
      isReady: true,
      entries: new Map([
        [
          ENV_ID,
          {
            target: new PrimaryConnectionTarget({
              environmentId: ENV_ID,
              label: "Local",
              httpBaseUrl: "http://127.0.0.1:0",
              wsBaseUrl: "ws://127.0.0.1:0",
            }),
            profile: Option.none(),
            enabled: true,
          },
        ],
      ]),
    }),
  );
  seed(environmentCatalog.networkStatusAtom, AsyncResult.success("online" as const));
  seed(environmentCatalog.stateAtom(ENV_ID), AsyncResult.success(AVAILABLE_CONNECTION_STATE));
  seed(environmentShell.stateAtom(ENV_ID), AsyncResult.success(shell));
  seed(environmentShell.stateValueAtom(ENV_ID), shell);
  seed(threadEnvironment.snapshotAtom(ENV_ID), snapshot);
  seed(serverEnvironment.configValueAtom(ENV_ID), null);
  seed(serverEnvironment.hiddenThreadTagsAtom(ENV_ID), null);
  seed(serverEnvironment.threadGroupsEnabledAtom(ENV_ID), false);
  seed(primaryServerKeybindingsAtom, DEFAULT_RESOLVED_KEYBINDINGS);
  seed(primaryServerProvidersAtom, []);

  const registry = AtomRegistry.make({ initialValues });
  for (const mount of mountSeeded) {
    mount(registry);
  }
  return registry;
}

describe("ThreadQuickSearch double-Space workflow", () => {
  it("opens on double-Space, filters live with title-first order, navigates with arrows and Enter, and closes on Escape", async () => {
    useCommandPaletteStore.setState(useCommandPaletteStore.getInitialState(), true);
    const registry = createTestRegistry();
    let clock = 1000;
    const dispose = installDoubleSpaceShortcut({ now: () => clock });
    using _cleanup = {
      [Symbol.dispose]() {
        dispose();
        registry.dispose();
      },
    };

    await using screen = await render(
      <RegistryContext value={registry}>
        <CommandPalette>
          <main tabIndex={0} data-testid="workspace">
            Workspace
          </main>
        </CommandPalette>
      </RegistryContext>,
    );

    (screen.getByTestId("workspace").element() as HTMLElement).focus();
    await userEvent.keyboard(" ");
    clock += 120;
    await userEvent.keyboard(" ");

    const dialog = page.getByTestId("thread-quick-search");
    await expect.element(dialog).toBeVisible();

    const searchInput = page.getByPlaceholder("Search threads");
    await expect.element(searchInput).toHaveFocus();
    await expect.element(searchInput).toHaveValue("");

    // Typing updates results live with direct title matches ahead of branch-only matches.
    await userEvent.keyboard("gpu watchman");
    await expect.element(page.getByText("Refactor auth scopes")).not.toBeInTheDocument();
    await expect.element(page.getByText("Fix GPU watchman")).toBeVisible();
    await expect.element(page.getByText("General maintenance")).toBeVisible();

    const options = [...document.querySelectorAll<HTMLElement>('[data-slot="command-item"]')];
    expect(options.map((option) => option.textContent)).toEqual([
      expect.stringContaining("Fix GPU watchman"),
      expect.stringContaining("General maintenance"),
    ]);

    // Arrow down selects the second row; Enter navigates to that thread and closes the dialog.
    await userEvent.keyboard("{ArrowDown}{Enter}");
    await expect.element(dialog).not.toBeInTheDocument();
    expect(screen.router?.state.location.pathname).toBe("/local/thread-gpu-branch");

    // Re-open with double-Space and confirm Escape closes directly without switching to Command Palette.
    clock += 500;
    (screen.getByTestId("workspace").element() as HTMLElement).focus();
    await userEvent.keyboard(" ");
    clock += 100;
    await userEvent.keyboard(" ");
    await expect.element(dialog).toBeVisible();

    await userEvent.keyboard("{Escape}");
    await expect.element(dialog).not.toBeInTheDocument();
    expect(useCommandPaletteStore.getState().open).toBe(false);
  });

  it("opens from the chat composer while stripping the stray space, and ignores non-composer inputs and terminals", async () => {
    useCommandPaletteStore.setState(useCommandPaletteStore.getInitialState(), true);
    const registry = createTestRegistry();
    let clock = 2000;
    const dispose = installDoubleSpaceShortcut({ now: () => clock });
    using _cleanup = {
      [Symbol.dispose]() {
        dispose();
        registry.dispose();
      },
    };

    await using screen = await render(
      <RegistryContext value={registry}>
        <CommandPalette>
          <div data-workspace-area="composer">
            <div contentEditable suppressContentEditableWarning data-testid="composer-editor">
              hello
            </div>
          </div>
          <input aria-label="Sidebar search" defaultValue="abc" />
          <div data-terminal-owner="drawer">
            <textarea aria-label="Terminal input" defaultValue="" />
          </div>
        </CommandPalette>
      </RegistryContext>,
    );

    // Non-composer input must not trigger quick thread search.
    const sidebarInput = screen
      .getByRole("textbox", { name: "Sidebar search" })
      .element() as HTMLInputElement;
    sidebarInput.focus();
    sidebarInput.setSelectionRange(3, 3);
    await userEvent.keyboard(" ");
    clock += 80;
    await userEvent.keyboard(" ");
    expect(useCommandPaletteStore.getState().open).toBe(false);
    expect(sidebarInput.value).toBe("abc  ");

    // Terminal input must not trigger quick thread search.
    clock += 500;
    const terminalInput = screen
      .getByRole("textbox", { name: "Terminal input" })
      .element() as HTMLTextAreaElement;
    terminalInput.focus();
    await userEvent.keyboard(" ");
    clock += 80;
    await userEvent.keyboard(" ");
    expect(useCommandPaletteStore.getState().open).toBe(false);

    // Chat composer triggers quick thread search and removes the single stray space from tap 1.
    clock += 500;
    const composer = screen.getByTestId("composer-editor").element() as HTMLElement;
    composer.focus();
    const range = document.createRange();
    range.selectNodeContents(composer);
    range.collapse(false);
    const selection = window.getSelection()!;
    selection.removeAllRanges();
    selection.addRange(range);

    await userEvent.keyboard(" ");
    clock += 90;
    await userEvent.keyboard(" ");

    await expect.element(page.getByTestId("thread-quick-search")).toBeVisible();
    expect(composer.textContent).toBe("hello");
  });
});
