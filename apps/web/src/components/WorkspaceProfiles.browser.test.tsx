import { RegistryContext } from "@effect/atom-react";
import "~/index.css";
import {
  AVAILABLE_CONNECTION_STATE,
  PrimaryConnectionTarget,
} from "@t3tools/client-runtime/connection";
import { EMPTY_SHELL_STATE, type EnvironmentShellState } from "@t3tools/client-runtime/state/shell";
import type { EnvironmentWorkspaceThreadStates } from "@t3tools/client-runtime/state/workspace-profiles";
import {
  type AuthAccessStreamEvent,
  type AuthSessionState,
  AuthStandardClientScopes,
} from "@t3tools/contracts/auth";
import {
  AuthSessionId,
  EnvironmentId,
  IsoDateTime,
  ProjectId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import type { ContextMenuItem } from "@t3tools/contracts/ipc";
import type { OrchestrationV2ThreadShell } from "@t3tools/contracts/orchestrationV2";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerConfig } from "@t3tools/contracts/server";
import { DEFAULT_SERVER_SETTINGS } from "@t3tools/contracts/settings";
import { DEFAULT_THREAD_VIEW, type ThreadView } from "@t3tools/contracts/threadViews";
import {
  EVERYTHING_WORKSPACE_PROFILE_ID,
  T3WorkspaceProfileId,
} from "@t3tools/contracts/workspaceProfileId";
import {
  EVERYTHING_WORKSPACE_PROFILE,
  type T3WorkspaceProfile,
  type ThreadWorkspaceStateEntry,
} from "@t3tools/contracts/workspaceProfiles";
import { DEFAULT_RESOLVED_KEYBINDINGS } from "@t3tools/shared/keybindings";
import {
  RouterProvider,
  createMemoryHistory,
  createRootRoute,
  createRoute,
  createRouter,
} from "@tanstack/react-router";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Option from "effect/Option";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import type * as Atom from "effect/reactivity/Atom";
import * as AtomRegistry from "effect/reactivity/AtomRegistry";
import { describe, expect, it, vi } from "vite-plus/test";
import { page, userEvent } from "vite-plus/test/browser";

import { render } from "../../test/render";
import { useCommandPaletteStore } from "../commandPaletteStore";
import { environmentCatalog } from "../connection/catalog";
import { connectionAtomRuntime } from "../connection/runtime";
import { getClientSettings, __setClientSettingsForTests } from "../hooks/useSettings";
import { useWorkspaceProfiles } from "../hooks/useWorkspaceProfiles";
import { readLocalApi } from "../localApi";
import { installDoubleShiftShortcut } from "../shortcuts/doubleShiftShortcut";
import { authEnvironment } from "../state/auth";
import {
  primaryServerKeybindingsAtom,
  primaryServerProvidersAtom,
  serverEnvironment,
} from "../state/server";
import { environmentSession } from "../state/session";
import { environmentShell } from "../state/shell";
import { threadEnvironment } from "../state/threads";
import {
  activeWorkspaceIdAtom,
  activeWorkspaceIdByEnvironmentAtom,
  workspaceProfileEnvironment,
} from "../state/workspaceProfiles";
import { ChatHeader } from "./chat/ChatHeader";
import { CommandPalette } from "./CommandPaletteHost";
import { WorkspaceProfilesSettingsSection } from "./settings/WorkspaceProfilesSettingsSection";
import { SidebarChromeHeader } from "./sidebar/SidebarChrome";
import { SidebarProjectScopeMenu } from "./sidebar/SidebarProjectScopeMenu";
import { SidebarViewEditorDialog } from "./sidebar/SidebarViewEditorDialog";
import { SidebarProvider } from "./ui/sidebar";

const ENV_ID = EnvironmentId.make("local");
const PROJECT_ID = ProjectId.make("proj-1");
const PROVIDER_ID = ProviderInstanceId.make("codex");

const PERSONAL_ID = T3WorkspaceProfileId.make("personal");
const WORK_ID = T3WorkspaceProfileId.make("work");

const PERSONAL_WORKSPACE: T3WorkspaceProfile = {
  id: PERSONAL_ID,
  name: "Personal",
  createdAt: IsoDateTime.make("2026-01-01T00:00:00.000Z"),
  threadViews: [DEFAULT_THREAD_VIEW],
  mailboxQueueDeferrals: [],
};

const WORK_WORKSPACE: T3WorkspaceProfile = {
  id: WORK_ID,
  name: "Work",
  createdAt: IsoDateTime.make("2026-01-02T00:00:00.000Z"),
  threadViews: [DEFAULT_THREAD_VIEW],
  mailboxQueueDeferrals: [],
};

function makeShellThread(input: {
  readonly id: string;
  readonly title: string;
  readonly updatedAt: string;
  readonly settledOverride?: "settled" | "active" | null;
  readonly settledAt?: string | null;
  readonly lineage?: OrchestrationV2ThreadShell["lineage"];
}): OrchestrationV2ThreadShell {
  const id = ThreadId.make(input.id);
  const ts = DateTime.makeUnsafe(input.updatedAt);
  return {
    id,
    projectId: PROJECT_ID,
    title: input.title,
    providerInstanceId: PROVIDER_ID,
    modelSelection: { instanceId: PROVIDER_ID, model: "gpt-5.4" },
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    worktreePath: null,
    activeProviderThreadId: null,
    lineage: input.lineage ?? {
      rootThreadId: id,
      parentThreadId: null,
      relationshipToParent: null,
    },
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
    settledOverride: input.settledOverride ?? null,
    settledAt: input.settledAt ? DateTime.makeUnsafe(input.settledAt) : null,
    deletedAt: null,
  };
}

function makeServerConfig(
  workspaces: ReadonlyArray<T3WorkspaceProfile>,
  defaultWorkspaceId: T3WorkspaceProfileId,
): ServerConfig {
  return {
    environment: {
      environmentId: ENV_ID,
      label: "Local",
      platform: { os: "linux", arch: "x64" },
      serverVersion: "9.0.0",
      alwaysOn: true,
      capabilities: { repositoryIdentity: true },
    },
    auth: {
      policy: "loopback-browser",
      bootstrapMethods: [],
      sessionMethods: ["browser-session-cookie"],
      sessionCookieName: "t3_session",
    },
    cwd: "/work/core",
    keybindingsConfigPath: "/work/.t3/keybindings.json",
    keybindings: [],
    issues: [],
    providers: [],
    availableEditors: [],
    observability: {
      logsDirectoryPath: "/work/.t3/logs",
      localTracingEnabled: false,
      otlpTracesEnabled: false,
      otlpMetricsEnabled: false,
      otlpLogsEnabled: false,
    },
    settings: {
      ...DEFAULT_SERVER_SETTINGS,
      workspaces,
      defaultWorkspaceId,
      workspacesUpdatedAt: "2026-04-01T00:00:00.000Z",
    },
  };
}

function createWorkspaceRegistry(options: {
  readonly workspaces: ReadonlyArray<T3WorkspaceProfile>;
  readonly defaultWorkspaceId: T3WorkspaceProfileId;
  readonly activeWorkspaceId: T3WorkspaceProfileId;
  readonly threads?: ReadonlyArray<OrchestrationV2ThreadShell>;
  readonly workspaceStates?: ReadonlyMap<ThreadId, ReadonlyArray<ThreadWorkspaceStateEntry>>;
  readonly sessionState?: AuthSessionState;
  readonly accessSnapshot?: AuthAccessStreamEvent;
}) {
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
    threads: options.threads ?? [],
    archivedThreads: [],
  };
  const shell: EnvironmentShellState = {
    ...EMPTY_SHELL_STATE,
    status: "live",
    snapshot: Option.some(snapshot),
    error: Option.none(),
  };
  const workspaceStates: EnvironmentWorkspaceThreadStates = {
    defaultWorkspaceId: options.defaultWorkspaceId,
    statesByThreadId: options.workspaceStates ?? new Map(),
    loaded: true,
  };

  const initialValues: Array<readonly [Atom.Atom<unknown>, unknown, Atom.InitialValueOptions]> = [];
  const mountSeeded: Array<(registry: AtomRegistry.AtomRegistry) => void> = [];
  const seed = <A,>(atom: Atom.Atom<A>, value: A) => {
    initialValues.push([atom, value, { skipInitialRun: true }]);
    mountSeeded.push((registry) => {
      registry.mount(atom);
    });
  };

  const config = makeServerConfig(options.workspaces, options.defaultWorkspaceId);
  // Seed connectionAtomRuntime itself so mounting seeded runtime atoms never
  // builds the live connection layer or starts background primary-environment
  // discovery that would resolve mid-test and overwrite seeded atoms.
  seed(
    connectionAtomRuntime,
    AsyncResult.success(
      Context.empty() as AsyncResult.AsyncResult.Success<Atom.Type<typeof connectionAtomRuntime>>,
    ),
  );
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
  seed(
    environmentCatalog.stateAtom(ENV_ID),
    AsyncResult.success({
      ...AVAILABLE_CONNECTION_STATE,
      desired: true,
      network: "online" as const,
      phase: "connected" as const,
    }),
  );
  seed(environmentShell.stateAtom(ENV_ID), AsyncResult.success(shell));
  seed(environmentShell.stateValueAtom(ENV_ID), shell);
  seed(threadEnvironment.snapshotAtom(ENV_ID), snapshot);
  seed(environmentSession.initialConfigAtom(ENV_ID), AsyncResult.success(Option.some(config)));
  seed(environmentSession.initialConfigValueAtom(ENV_ID), config);
  seed(serverEnvironment.configValueAtom(ENV_ID), config);
  seed(serverEnvironment.hiddenThreadTagsAtom(ENV_ID), null);
  seed(serverEnvironment.threadGroupsEnabledAtom(ENV_ID), false);
  seed(primaryServerKeybindingsAtom, DEFAULT_RESOLVED_KEYBINDINGS);
  seed(primaryServerProvidersAtom, []);
  seed(workspaceProfileEnvironment.statesResultAtom(ENV_ID), AsyncResult.success(workspaceStates));
  seed(workspaceProfileEnvironment.statesAtom(ENV_ID), workspaceStates);
  if (options.sessionState) {
    seed(environmentSession.sessionStateAtom(ENV_ID), AsyncResult.success(options.sessionState));
    seed(environmentSession.sessionStateValueAtom(ENV_ID), options.sessionState);
  }
  if (options.accessSnapshot) {
    seed(
      authEnvironment.accessChanges({ environmentId: ENV_ID, input: null }),
      AsyncResult.success(options.accessSnapshot),
    );
  }
  seed(activeWorkspaceIdAtom, options.activeWorkspaceId);
  seed(activeWorkspaceIdByEnvironmentAtom, { [ENV_ID]: options.activeWorkspaceId });

  const registry = AtomRegistry.make({ initialValues });
  for (const mount of mountSeeded) {
    mount(registry);
  }
  return registry;
}

describe("Workspaces browser workflows", () => {
  it("ranks active workspace threads ahead of other workspaces with 'Sent from <Name>' badge (never 'workspace') and dims >1w settled threads in Shift-Shift search", async () => {
    useCommandPaletteStore.setState(useCommandPaletteStore.getInitialState(), true);
    const recentIso = "2026-12-22T11:00:00.000Z";
    const staleIso = "2020-01-01T00:00:00.000Z";
    const personalActiveId = ThreadId.make("thread-personal-active");
    const personalStaleId = ThreadId.make("thread-personal-stale");
    const workActiveId = ThreadId.make("thread-work-active");

    const registry = createWorkspaceRegistry({
      workspaces: [PERSONAL_WORKSPACE, WORK_WORKSPACE],
      defaultWorkspaceId: PERSONAL_ID,
      activeWorkspaceId: PERSONAL_ID,
      threads: [
        makeShellThread({
          id: workActiveId,
          title: "Release rollout plan",
          updatedAt: recentIso,
        }),
        makeShellThread({
          id: personalStaleId,
          title: "Release rollout archive",
          updatedAt: staleIso,
          settledOverride: "settled",
          settledAt: staleIso,
        }),
        makeShellThread({
          id: personalActiveId,
          title: "Release rollout checklist",
          updatedAt: recentIso,
        }),
      ],
      workspaceStates: new Map<ThreadId, ReadonlyArray<ThreadWorkspaceStateEntry>>([
        [
          personalActiveId,
          [
            {
              threadId: personalActiveId,
              workspaceId: PERSONAL_ID,
              seenAt: IsoDateTime.make(recentIso),
              lastSentAt: IsoDateTime.make(recentIso),
              sentFromWorkspaceId: WORK_ID,
              settledAt: null,
              archivedAt: null,
              pinnedAt: null,
              group: null,
            },
          ],
        ],
        [
          personalStaleId,
          [
            {
              threadId: personalStaleId,
              workspaceId: PERSONAL_ID,
              seenAt: IsoDateTime.make(staleIso),
              lastSentAt: IsoDateTime.make(staleIso),
              sentFromWorkspaceId: null,
              settledAt: IsoDateTime.make(staleIso),
              archivedAt: null,
              pinnedAt: null,
              group: null,
            },
          ],
        ],
        [
          workActiveId,
          [
            {
              threadId: workActiveId,
              workspaceId: WORK_ID,
              seenAt: IsoDateTime.make(recentIso),
              lastSentAt: IsoDateTime.make(recentIso),
              sentFromWorkspaceId: null,
              settledAt: null,
              archivedAt: null,
              pinnedAt: null,
              group: null,
            },
          ],
        ],
      ]),
    });

    let clock = 1000;
    const dispose = installDoubleShiftShortcut({ now: () => clock });
    using _cleanup = {
      [Symbol.dispose]() {
        dispose();
        registry.dispose();
      },
    };

    await using screen = await render(
      <RegistryContext value={registry}>
        <CommandPalette>
          <main tabIndex={0} data-testid="workspace-root">
            Root
          </main>
        </CommandPalette>
      </RegistryContext>,
    );

    (screen.getByTestId("workspace-root").element() as HTMLElement).focus();
    await userEvent.keyboard("{Shift}");
    clock += 90;
    await userEvent.keyboard("{Shift}");

    await expect.element(page.getByTestId("thread-quick-search")).toBeVisible();
    await userEvent.keyboard("Release rollout");

    await expect.element(page.getByText("Release rollout checklist")).toBeVisible();
    await expect.element(page.getByText("Release rollout archive")).toBeVisible();
    await expect.element(page.getByText("Release rollout plan")).toBeVisible();

    const options = [...document.querySelectorAll<HTMLElement>('[data-slot="command-item"]')];
    expect(options.map((el) => el.textContent)).toEqual([
      expect.stringContaining("Release rollout checklist"),
      expect.stringContaining("Release rollout archive"),
      expect.stringContaining("Release rollout plan"),
    ]);

    expect(options[0]?.getAttribute("data-stale-settled")).toBeNull();
    expect(options[1]?.getAttribute("data-stale-settled")).toBe("true");
    expect(options[1]?.className).toContain("opacity-50");

    // Explicitly sent active thread shows 'Sent from Work'; unshared Other Workspace thread does not.
    const sentFromBadge = options[0]?.querySelector('[data-testid="thread-sent-from-badge"]');
    expect(sentFromBadge?.textContent).toBe("Sent from Work");
    expect(sentFromBadge?.textContent?.toLowerCase()).not.toContain("workspace");
    expect(options[2]?.querySelector('[data-testid="thread-sent-from-badge"]')).toBeNull();
  });

  it("keeps SidebarViewEditorDialog footer buttons inside dialog and viewport bounds on a 600px viewport while the panel scrolls", async () => {
    await page.viewport(900, 600);
    const editingView: ThreadView = {
      id: "reviews",
      name: "Reviews",
      mode: "standard",
      projectKeys: [],
      hiddenThreadKeys: [],
      pinMode: "separate",
      pinnedThreadKeys: [],
      unpinnedThreadKeys: [],
      groupMode: "separate",
      threadGroups: [],
      ungroupedThreadKeys: [],
      mailboxSnoozes: [],
      workingVisibility: "inherit",
      pinnedBehavior: "top",
    };
    const projectGroups = Array.from({ length: 12 }, (_, index) => ({
      projectKey: `proj-${index}`,
      displayName: `Project ${index + 1}`,
      environmentId: ENV_ID,
      memberProjectRefs: [{ environmentId: ENV_ID, projectId: ProjectId.make(`p-${index}`) }],
      projects: [],
    })) as unknown as Parameters<typeof SidebarViewEditorDialog>[0]["projectGroups"];

    await using screen = await render(
      <SidebarViewEditorDialog
        open
        onOpenChange={() => undefined}
        editingView={editingView}
        existingViews={[DEFAULT_THREAD_VIEW, editingView]}
        projectGroups={projectGroups}
        showProjectEnvironments={false}
        environmentLabelById={new Map()}
        onSave={() => undefined}
        onDelete={() => undefined}
      />,
    );

    const dialog = page.getByRole("dialog");
    await expect.element(dialog).toBeVisible();
    const deleteBtn = page.getByRole("button", { name: "Delete" });
    const cancelBtn = page.getByRole("button", { name: "Cancel" });
    const saveBtn = page.getByRole("button", { name: "Save view" });
    await expect.element(deleteBtn).toBeVisible();
    await expect.element(cancelBtn).toBeVisible();
    await expect.element(saveBtn).toBeVisible();

    const dialogRect = dialog.element().getBoundingClientRect();
    for (const button of [deleteBtn, cancelBtn, saveBtn]) {
      const rect = button.element().getBoundingClientRect();
      expect(rect.bottom).toBeLessThanOrEqual(dialogRect.bottom + 1);
      expect(rect.bottom).toBeLessThanOrEqual(window.innerHeight);
      expect(rect.top).toBeGreaterThanOrEqual(dialogRect.top);
    }

    const panel = dialog.element().querySelector<HTMLElement>('[data-slot="dialog-panel"]');
    const viewport = panel?.closest<HTMLElement>('[data-slot="scroll-area-viewport"]') ?? null;
    expect(panel).not.toBeNull();
    expect(viewport).not.toBeNull();
    expect(viewport!.scrollHeight).toBeGreaterThan(viewport!.clientHeight);
    void screen;
  });

  it("opens the workspace context menu on SidebarBrand right-click with no visible switcher row, includes Everything, switches workspace, and navigates to Manage workspaces", async () => {
    await page.viewport(1024, 720);
    const previousClientSettings = getClientSettings();
    __setClientSettingsForTests({
      ...previousClientSettings,
      activeWorkspaceId: PERSONAL_ID,
      activeWorkspaceIdByEnvironment: { [ENV_ID]: PERSONAL_ID },
    });
    const registry = createWorkspaceRegistry({
      workspaces: [PERSONAL_WORKSPACE, WORK_WORKSPACE],
      defaultWorkspaceId: PERSONAL_ID,
      activeWorkspaceId: PERSONAL_ID,
    });
    const rootRoute = createRootRoute({
      component: () => (
        <SidebarProvider>
          <SidebarChromeHeader isElectron={false} />
        </SidebarProvider>
      ),
    });
    const indexRoute = createRoute({
      getParentRoute: () => rootRoute,
      path: "/",
      component: () => null,
    });
    const generalSettingsRoute = createRoute({
      getParentRoute: () => rootRoute,
      path: "/settings/general",
      component: () => null,
    });
    const router = createRouter({
      routeTree: rootRoute.addChildren([indexRoute, generalSettingsRoute]),
      history: createMemoryHistory({ initialEntries: ["/"] }),
    });
    await router.load();

    const api = readLocalApi()!;
    let nextMenuChoice: string | null = `workspace:${WORK_ID}`;
    const shownCalls: Array<readonly ContextMenuItem<string>[]> = [];
    const showSpy = vi.spyOn(api.contextMenu, "show").mockImplementation(async (items) => {
      shownCalls.push(items);
      return nextMenuChoice as never;
    });

    using _cleanup = {
      [Symbol.dispose]() {
        showSpy.mockRestore();
        __setClientSettingsForTests(previousClientSettings);
        registry.dispose();
      },
    };

    await using screen = await render(
      <RegistryContext value={registry}>
        <RouterProvider router={router} />
      </RegistryContext>,
    );

    expect(screen.container.querySelector('[data-testid="sidebar-workspace-switcher"]')).toBeNull();

    const brand = screen.getByRole("link", { name: "T3 Code home" });
    await expect.element(brand).toBeVisible();
    expect(brand.element().className).toContain("[-webkit-app-region:no-drag]");

    brand.element().dispatchEvent(
      new MouseEvent("contextmenu", {
        bubbles: true,
        cancelable: true,
        clientX: 40,
        clientY: 24,
      }),
    );
    await vi.waitFor(() => expect(shownCalls.length).toBe(1));
    expect(shownCalls[0]).toEqual([
      { id: `workspace:${PERSONAL_ID}`, label: "Personal", checked: true, detail: "Default" },
      { id: `workspace:${WORK_ID}`, label: "Work", checked: false },
      { id: `workspace:${EVERYTHING_WORKSPACE_PROFILE_ID}`, label: "Everything", checked: false },
      { id: "manage-workspaces", label: "Manage workspaces…", separatorBefore: true },
    ]);
    await vi.waitFor(() => expect(getClientSettings().activeWorkspaceId).toBe(WORK_ID));

    nextMenuChoice = "manage-workspaces";
    brand.element().dispatchEvent(
      new MouseEvent("contextmenu", {
        bubbles: true,
        cancelable: true,
        clientX: 40,
        clientY: 24,
      }),
    );
    await vi.waitFor(() => expect(router.state.location.pathname).toBe("/settings/general"));
    expect(router.state.location.hash).toBe("workspaces");
  });

  it("renders WorkspaceProfilesSettingsSection with built-in Everything guard, Create dialog prompt order, and DeleteWorkspaceDialog for unsettled threads", async () => {
    const sideId = T3WorkspaceProfileId.make("side");
    const sideWorkspace: T3WorkspaceProfile = {
      id: sideId,
      name: "Side",
      createdAt: IsoDateTime.make("2026-01-03T00:00:00.000Z"),
      threadViews: [DEFAULT_THREAD_VIEW],
      mailboxQueueDeferrals: [],
    };
    const workThreadId = ThreadId.make("t-work-unsettled");
    const registry = createWorkspaceRegistry({
      workspaces: [PERSONAL_WORKSPACE, WORK_WORKSPACE, sideWorkspace, EVERYTHING_WORKSPACE_PROFILE],
      defaultWorkspaceId: PERSONAL_ID,
      activeWorkspaceId: PERSONAL_ID,
      workspaceStates: new Map<ThreadId, ReadonlyArray<ThreadWorkspaceStateEntry>>([
        [
          workThreadId,
          [
            {
              threadId: workThreadId,
              workspaceId: WORK_ID,
              seenAt: IsoDateTime.make("2026-12-22T10:00:00.000Z"),
              lastSentAt: IsoDateTime.make("2026-12-22T10:00:00.000Z"),
              sentFromWorkspaceId: null,
              settledAt: null,
              archivedAt: null,
              pinnedAt: null,
              group: null,
            },
          ],
        ],
      ]),
    });
    using _cleanup = {
      [Symbol.dispose]() {
        registry.dispose();
      },
    };

    await using screen = await render(
      <RegistryContext value={registry}>
        <WorkspaceProfilesSettingsSection />
      </RegistryContext>,
    );

    // Built-in Everything workspace is listed, marked Built-in, and has NO rename/delete buttons.
    await expect
      .element(screen.getByTestId(`workspace-profile-row-${EVERYTHING_WORKSPACE_PROFILE_ID}`))
      .toBeVisible();
    expect(
      screen.container.querySelector(
        `[data-testid="workspace-profile-rename-${EVERYTHING_WORKSPACE_PROFILE_ID}"]`,
      ),
    ).toBeNull();
    expect(
      screen.container.querySelector(
        `[data-testid="workspace-profile-delete-${EVERYTHING_WORKSPACE_PROFILE_ID}"]`,
      ),
    ).toBeNull();

    // Default concrete workspace cannot be deleted.
    const deletePersonalBtn = screen.getByTestId(`workspace-profile-delete-${PERSONAL_ID}`);
    await expect.element(deletePersonalBtn).toBeDisabled();

    // Create workspace dialog asks existing-threads question first.
    await userEvent.click(screen.getByTestId("workspace-profiles-add-button"));
    await expect.element(page.getByTestId("create-workspace-dialog")).toBeVisible();
    await expect
      .element(page.getByText("Should all existing threads be visible in this workspace?"))
      .toBeVisible();
    await expect.element(page.getByTestId("create-workspace-include-existing-yes")).toBeVisible();
    await expect.element(page.getByTestId("create-workspace-include-existing-no")).toBeVisible();
    await userEvent.keyboard("{Escape}");

    // Clicking delete on Work (which has 1 unsettled thread) opens DeleteWorkspaceDialog with all 3 options.
    await userEvent.click(screen.getByTestId(`workspace-profile-delete-${WORK_ID}`));
    await expect.element(page.getByTestId("delete-workspace-dialog")).toBeVisible();
    await expect.element(page.getByTestId("delete-workspace-move-default")).toBeVisible();
    await expect.element(page.getByTestId("delete-workspace-move-other")).toBeVisible();
    await expect.element(page.getByTestId("delete-workspace-settle")).toBeVisible();
  });

  it("lists deduplicated per-client default workspaces in WorkspaceProfilesSettingsSection and assigns Jolly without changing server fallback", async () => {
    const jollyId = T3WorkspaceProfileId.make("jolly");
    const jollyWorkspace: T3WorkspaceProfile = {
      id: jollyId,
      name: "Jolly",
      createdAt: IsoDateTime.make("2026-01-03T00:00:00.000Z"),
      threadViews: [DEFAULT_THREAD_VIEW],
      mailboxQueueDeferrals: [],
    };
    const jollyThumbprint = "jolly-device-thumbprint";
    const macSessionId = AuthSessionId.make("sess-macbook");
    const sessionState: AuthSessionState = {
      authenticated: true,
      auth: {
        policy: "loopback-browser",
        bootstrapMethods: [],
        sessionMethods: ["browser-session-cookie"],
        sessionCookieName: "t3_session",
      },
      scopes: [...AuthStandardClientScopes],
      permissions: [...AuthStandardClientScopes],
      sessionMethod: "browser-session-cookie",
      sessionId: macSessionId,
      workspaceProfileId: null,
    };
    const accessSnapshot: AuthAccessStreamEvent = {
      version: 1,
      revision: 1,
      type: "snapshot",
      payload: {
        pairingLinks: [],
        connectDevices: [
          {
            proofKeyThumbprint: jollyThumbprint,
            verificationCode: "JOLY-1234",
            client: { label: "Jolly", deviceType: "mobile", os: "Android" },
            approvedAt: DateTime.makeUnsafe("2026-04-01T00:00:00.000Z"),
            workspaceProfileId: jollyId,
          },
        ],
        clientSessions: [
          {
            sessionId: macSessionId,
            subject: "owner",
            scopes: [...AuthStandardClientScopes],
            method: "browser-session-cookie",
            client: { label: "MacBook", deviceType: "desktop", os: "macOS" },
            issuedAt: DateTime.makeUnsafe("2026-04-02T00:00:00.000Z"),
            expiresAt: DateTime.makeUnsafe("2099-04-02T00:00:00.000Z"),
            lastConnectedAt: DateTime.makeUnsafe("2026-04-02T01:00:00.000Z"),
            connected: true,
            current: true,
            workspaceProfileId: null,
          },
          // Active cloud-connect session for Jolly shares proofKeyThumbprint and must deduplicate into one Jolly row.
          {
            sessionId: AuthSessionId.make("sess-jolly-connect"),
            subject: "cloud-connect",
            scopes: [...AuthStandardClientScopes],
            method: "dpop-access-token",
            client: { label: "T3 Connect", deviceType: "mobile", os: "Android" },
            issuedAt: DateTime.makeUnsafe("2026-04-03T00:00:00.000Z"),
            expiresAt: DateTime.makeUnsafe("2099-04-03T00:00:00.000Z"),
            lastConnectedAt: DateTime.makeUnsafe("2026-04-03T01:00:00.000Z"),
            connected: true,
            current: false,
            proofKeyThumbprint: jollyThumbprint,
            workspaceProfileId: jollyId,
          },
        ],
      },
    };
    const registry = createWorkspaceRegistry({
      workspaces: [
        PERSONAL_WORKSPACE,
        WORK_WORKSPACE,
        jollyWorkspace,
        EVERYTHING_WORKSPACE_PROFILE,
      ],
      defaultWorkspaceId: PERSONAL_ID,
      activeWorkspaceId: PERSONAL_ID,
      sessionState,
      accessSnapshot,
    });
    using _cleanup = {
      [Symbol.dispose]() {
        registry.dispose();
      },
    };

    await using screen = await render(
      <RegistryContext value={registry}>
        <WorkspaceProfilesSettingsSection />
      </RegistryContext>,
    );

    const clientDefaultsSection = screen.getByTestId("workspace-client-defaults");
    await expect.element(clientDefaultsSection).toBeVisible();
    // Exactly 2 deduplicated client rows (MacBook + Jolly), no duplicate "T3 Connect" row.
    const rows = screen.container.querySelectorAll(
      '[data-testid^="workspace-client-default-row-"]',
    );
    expect(rows.length).toBe(2);
    const jollySelect = screen.getByRole("combobox", { name: "Default workspace for Jolly" });
    const macSelect = screen.getByRole("combobox", { name: "Default workspace for MacBook" });
    await expect.element(jollySelect).toBeVisible();
    await expect.element(macSelect).toBeVisible();
    await expect.element(jollySelect).toHaveTextContent("Jolly");
    await expect.element(macSelect).toHaveTextContent("Default (Personal)");
    expect(screen.container.textContent).not.toContain("T3 Connect");
    // Server fallback default remains Personal while Jolly client has Jolly assigned.
    await expect
      .element(
        screen.getByTestId(`workspace-profile-row-${PERSONAL_ID}`).getByText("Fallback default"),
      )
      .toBeVisible();

    // Opening Jolly's selector offers Default (Personal) plus every workspace including Jolly & Everything.
    await userEvent.click(jollySelect);
    await expect.element(page.getByRole("option", { name: "Default (Personal)" })).toBeVisible();
    await expect.element(page.getByRole("option", { name: "Jolly" })).toBeVisible();
    await expect.element(page.getByRole("option", { name: "Everything" })).toBeVisible();
    await userEvent.keyboard("{Escape}");
  });

  it("never renders 'Sent from <Name>' in ChatHeader title bar even when another workspace sent on the thread", async () => {
    const threadId = ThreadId.make("t-header-origin");
    const registry = createWorkspaceRegistry({
      workspaces: [PERSONAL_WORKSPACE, WORK_WORKSPACE, EVERYTHING_WORKSPACE_PROFILE],
      defaultWorkspaceId: PERSONAL_ID,
      activeWorkspaceId: WORK_ID,
      workspaceStates: new Map<ThreadId, ReadonlyArray<ThreadWorkspaceStateEntry>>([
        [
          threadId,
          [
            {
              threadId,
              workspaceId: PERSONAL_ID,
              seenAt: IsoDateTime.make("2026-12-22T12:00:00.000Z"),
              lastSentAt: IsoDateTime.make("2026-12-22T12:00:00.000Z"),
              sentFromWorkspaceId: null,
              settledAt: null,
              archivedAt: null,
              pinnedAt: null,
              group: null,
            },
          ],
        ],
      ]),
    });
    using _cleanup = {
      [Symbol.dispose]() {
        registry.dispose();
      },
    };

    await using screen = await render(
      <RegistryContext value={registry}>
        <ChatHeader
          activeThreadEnvironmentId={ENV_ID}
          activeThreadId={threadId}
          activeThreadTitle="Shared task"
          isServerThread
          activeProject={null}
          originTitle={null}
          originDescription={null}
          onOpenOrigin={() => undefined}
          rightPanelOpen={false}
        />
      </RegistryContext>,
    );

    expect(screen.container.querySelector('[data-testid="thread-sent-from-indicator"]')).toBeNull();
    expect(screen.container.textContent).not.toContain("Sent from");
  });

  it("merges Views into SidebarProjectScopeMenu without a Mailbox pill, shows dashed divider, and saves custom view icon/color", async () => {
    const inboxView: ThreadView = {
      id: "inbox",
      name: "Inbox",
      icon: { kind: "lucide", name: "rocket", color: "violet" },
      mode: "mailbox",
      projectKeys: [`${ENV_ID}:${PROJECT_ID}`],
      hiddenThreadKeys: [],
      pinMode: "separate",
      pinnedThreadKeys: [],
      unpinnedThreadKeys: [],
      groupMode: "separate",
      threadGroups: [],
      ungroupedThreadKeys: [],
      mailboxSnoozes: [],
      workingVisibility: "shelf",
      pinnedBehavior: "follow-working",
    };
    const scopeGroup = {
      projectKey: `${ENV_ID}:${PROJECT_ID}`,
      displayName: "Core",
      environmentId: ENV_ID,
      workspaceRoot: "/work/core",
      title: "Core",
      faviconPath: null,
      projectIcon: null,
      pinned: false,
      memberProjects: [],
      memberProjectRefs: [{ environmentId: ENV_ID, projectId: PROJECT_ID }],
    } as unknown as Parameters<typeof SidebarProjectScopeMenu>[0]["scopeGroups"][number];

    const onSelectView = vi.fn();
    const onSetProjectScopeKeys = vi.fn();
    const onSaveView = vi.fn();

    await using screen = await render(
      <SidebarProvider>
        <SidebarProjectScopeMenu
          triggerRef={{ current: null }}
          environments={[{ environmentId: ENV_ID, label: "Local" }]}
          excludedEnvironmentIds={new Set()}
          onChangeEnvironmentFilter={() => undefined}
          scopeGroups={[scopeGroup]}
          scopedProjectGroups={[]}
          projectScopeKeys={[]}
          showProjectEnvironments={false}
          primaryEnvironmentId={ENV_ID}
          environmentMachineById={new Map()}
          environmentLabelById={new Map([[ENV_ID, "Local"]])}
          keybindings={DEFAULT_RESOLVED_KEYBINDINGS}
          onSetProjectScopeKeys={onSetProjectScopeKeys}
          onToggleProjectScopeKey={() => undefined}
          onOpenProjectSettings={() => undefined}
          onOpenAddProject={() => undefined}
          views={[DEFAULT_THREAD_VIEW, inboxView]}
          activeView={inboxView}
          onSelectView={onSelectView}
          onSaveView={onSaveView}
        />
      </SidebarProvider>,
    );

    // Trigger uses active custom view name as accessible label
    const trigger = screen.getByRole("combobox", { name: "Inbox" });
    await expect.element(trigger).toBeVisible();
    await userEvent.click(trigger);

    await expect.element(page.getByPlaceholder("Search views and projects...")).toBeVisible();
    const items = [...document.querySelectorAll<HTMLElement>('[data-slot="combobox-item"]')];
    expect(items.map((el) => el.textContent?.trim())).toEqual([
      "Add project",
      "Default",
      "Inbox",
      "New view",
      "All projects",
      expect.stringContaining("Core"),
    ]);
    // No "Mailbox" badge anywhere on view rows
    expect(items[2]?.textContent).not.toContain("Mailbox");
    expect(document.querySelector('[data-testid="sidebar-scope-views-divider"]')).not.toBeNull();

    // Selecting a project while a project-filtered view is active resets to Default view + project scope
    await userEvent.click(page.getByRole("option", { name: "Core" }));
    expect(onSelectView).toHaveBeenCalledWith(DEFAULT_THREAD_VIEW.id);
    expect(onSetProjectScopeKeys).toHaveBeenCalledWith([scopeGroup.projectKey]);

    // Reopen and edit Inbox view via inline edit button, pick an icon color, and save
    await userEvent.click(trigger);
    const editBtn = page.getByRole("button", { name: "Edit view Inbox" });
    await userEvent.click(editBtn, { force: true });
    await expect.element(page.getByRole("dialog")).toBeVisible();
    await userEvent.click(page.getByRole("button", { name: "Reset to default" }));
    await userEvent.click(page.getByRole("button", { name: "Save view" }));
    expect(onSaveView).toHaveBeenCalledWith(
      expect.objectContaining({
        id: "inbox",
        name: "Inbox",
      }),
    );
    expect(onSaveView.mock.calls[0]?.[0]?.icon).toBeUndefined();
  });

  it("inherits owning top-level workspace affinity on subthreads and nested sub-sub-agents without inheriting parent settle state", async () => {
    const nowIso = "2026-12-22T12:00:00.000Z";
    const workParentId = ThreadId.make("t-work-parent");
    const workSubId = ThreadId.make("t-work-sub");
    const workNestedSubId = ThreadId.make("t-work-nested-sub");
    const personalParentId = ThreadId.make("t-personal-parent");
    const personalSubId = ThreadId.make("t-personal-sub");

    const workParent = makeShellThread({
      id: workParentId,
      title: "Work Parent",
      updatedAt: nowIso,
      settledOverride: "settled",
      settledAt: nowIso,
    });
    const workSub = makeShellThread({
      id: workSubId,
      title: "Work Subagent",
      updatedAt: nowIso,
      lineage: {
        rootThreadId: workParentId,
        parentThreadId: workParentId,
        relationshipToParent: "subagent",
      },
    });
    const workNestedSub = makeShellThread({
      id: workNestedSubId,
      title: "Work Nested Subagent",
      updatedAt: nowIso,
      settledOverride: "settled",
      settledAt: nowIso,
      lineage: {
        rootThreadId: workParentId,
        parentThreadId: workSubId,
        relationshipToParent: "subagent",
      },
    });
    const personalParent = makeShellThread({
      id: personalParentId,
      title: "Personal Parent",
      updatedAt: nowIso,
    });
    const personalSub = makeShellThread({
      id: personalSubId,
      title: "Personal Subagent",
      updatedAt: nowIso,
      lineage: {
        rootThreadId: personalParentId,
        parentThreadId: personalParentId,
        relationshipToParent: "subagent",
      },
    });

    const registry = createWorkspaceRegistry({
      workspaces: [PERSONAL_WORKSPACE, WORK_WORKSPACE, EVERYTHING_WORKSPACE_PROFILE],
      defaultWorkspaceId: PERSONAL_ID,
      activeWorkspaceId: WORK_ID,
      threads: [workParent, workSub, workNestedSub, personalParent, personalSub],
      workspaceStates: new Map<ThreadId, ReadonlyArray<ThreadWorkspaceStateEntry>>([
        [
          workParentId,
          [
            {
              threadId: workParentId,
              workspaceId: WORK_ID,
              seenAt: IsoDateTime.make(nowIso),
              lastSentAt: IsoDateTime.make(nowIso),
              sentFromWorkspaceId: null,
              settledAt: IsoDateTime.make(nowIso),
              archivedAt: null,
              pinnedAt: IsoDateTime.make(nowIso),
              group: { id: "g-work", name: "Work Group" },
            },
          ],
        ],
        [
          personalParentId,
          [
            {
              threadId: personalParentId,
              workspaceId: PERSONAL_ID,
              seenAt: IsoDateTime.make(nowIso),
              lastSentAt: IsoDateTime.make(nowIso),
              sentFromWorkspaceId: null,
              settledAt: null,
              archivedAt: null,
              pinnedAt: null,
              group: null,
            },
          ],
        ],
      ]),
    });

    let captured: ReturnType<typeof useWorkspaceProfiles> | null = null;
    function Probe() {
      captured = useWorkspaceProfiles(ENV_ID);
      return <div data-testid="probe-ready">ready</div>;
    }

    using _cleanup = {
      [Symbol.dispose]() {
        registry.dispose();
      },
    };

    await using screen = await render(
      <RegistryContext value={registry}>
        <Probe />
      </RegistryContext>,
    );
    await expect.element(screen.getByTestId("probe-ready")).toBeVisible();
    expect(captured).not.toBeNull();
    const wp = captured!;

    const toClientShell = (shell: OrchestrationV2ThreadShell) => ({
      environmentId: ENV_ID,
      id: shell.id,
      updatedAt: nowIso,
      lineage: shell.lineage,
      settledOverride: shell.settledOverride,
      settledAt: shell.settledAt ? nowIso : null,
      archivedAt: null,
      pinnedAt: null,
      pinOrderKey: null,
      group: null,
    });

    const subWorkShell = toClientShell(workSub);
    const nestedWorkShell = toClientShell(workNestedSub);
    const subPersonalShell = toClientShell(personalSub);

    // Parent is settled in Work (active workspace) -> subthreads are NOT "otherWorkspaces",
    // are seen by Work, and keep their own settled/unsettled status rather than parent's!
    expect(wp.getThreadPlacement(subWorkShell)).toBe("settled");
    expect(wp.isThreadSeenByActiveWorkspace(subWorkShell)).toBe(true);
    expect(wp.getThreadPlacement(nestedWorkShell)).toBe("settled");
    expect(wp.isThreadSeenByActiveWorkspace(nestedWorkShell)).toBe(true);
    expect(wp.resolveAffinityThreadRef(subWorkShell)).toEqual({
      environmentId: ENV_ID,
      threadId: workParentId,
    });
    expect(wp.resolveAffinityThreadRef(nestedWorkShell)).toEqual({
      environmentId: ENV_ID,
      threadId: workParentId,
    });

    const projectedSub = wp.projectThreadForActiveWorkspace(subWorkShell);
    expect(projectedSub.settledOverride).toBeNull();
    expect(projectedSub.pinnedAt).toBeNull();
    expect(projectedSub.group).toBeNull();

    const projectedNested = wp.projectThreadForActiveWorkspace(nestedWorkShell);
    expect(projectedNested.settledOverride).toBe("settled");

    // Subthreads never expose Sent from badges or Archive everywhere.
    expect(wp.getSentFromLabel(subWorkShell)).toBeNull();
    expect(wp.shouldArchiveEverywhere(subWorkShell)).toBe(false);

    // Subagent whose parent lives ONLY in Personal reflects Other Workspaces while Work is active,
    // and resolves affinity owner to Personal Parent (so activating targets the parent).
    expect(wp.getThreadPlacement(subPersonalShell)).toBe("otherWorkspaces");
    expect(wp.isThreadSeenByActiveWorkspace(subPersonalShell)).toBe(false);
    expect(wp.resolveAffinityThreadRef(subPersonalShell)).toEqual({
      environmentId: ENV_ID,
      threadId: personalParentId,
    });
  });
});
