import { RegistryContext } from "@effect/atom-react";
import {
  AVAILABLE_CONNECTION_STATE,
  PrimaryConnectionTarget,
} from "@t3tools/client-runtime/connection";
import { EMPTY_SHELL_STATE, type EnvironmentShellState } from "@t3tools/client-runtime/state/shell";
import type { EnvironmentWorkspaceThreadStates } from "@t3tools/client-runtime/state/workspace-profiles";
import {
  DEFAULT_SERVER_SETTINGS,
  DEFAULT_THREAD_VIEW,
  DEFAULT_WORKSPACE_PROFILE,
  EVERYTHING_WORKSPACE_PROFILE,
  EVERYTHING_WORKSPACE_PROFILE_ID,
  EnvironmentId,
  IsoDateTime,
  ProjectId,
  ProviderInstanceId,
  T3WorkspaceProfileId,
  ThreadId,
  type OrchestrationV2ThreadShell,
  type ServerConfig,
  type T3WorkspaceProfile,
  type ThreadWorkspaceStateEntry,
} from "@t3tools/contracts";
import { DEFAULT_RESOLVED_KEYBINDINGS } from "@t3tools/shared/keybindings";
import * as DateTime from "effect/DateTime";
import * as Option from "effect/Option";
import { AsyncResult, type Atom, AtomRegistry } from "effect/reactivity";
import { describe, expect, it, vi } from "vite-plus/test";
import { page, userEvent } from "vite-plus/test/browser";

import { render } from "../../test/render";
import { useCommandPaletteStore } from "../commandPaletteStore";
import { environmentCatalog } from "../connection/catalog";
import { installDoubleShiftShortcut } from "../shortcuts/doubleShiftShortcut";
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
import { CommandPalette } from "./CommandPalette";
import { WorkspaceProfilesSettingsSection } from "./settings/WorkspaceProfilesSettingsSection";
import { SidebarWorkspaceSwitcher } from "./sidebar/SidebarWorkspaceSwitcher";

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

    const sentFromBadge = options[2]?.querySelector('[data-testid="thread-sent-from-badge"]');
    expect(sentFromBadge?.textContent).toBe("Sent from Work");
    expect(sentFromBadge?.textContent?.toLowerCase()).not.toContain("workspace");
  });

  it("renders SidebarWorkspaceSwitcher only with multiple concrete workspaces and shows Everything", async () => {
    const onSelect = vi.fn();
    const onManage = vi.fn();

    await using singleScreen = await render(
      <SidebarWorkspaceSwitcher
        workspaces={[DEFAULT_WORKSPACE_PROFILE, EVERYTHING_WORKSPACE_PROFILE]}
        activeWorkspace={DEFAULT_WORKSPACE_PROFILE}
        defaultWorkspaceId={DEFAULT_WORKSPACE_PROFILE.id}
        onSelectWorkspace={onSelect}
        onManageWorkspaces={onManage}
      />,
    );
    expect(
      singleScreen.container.querySelector('[data-testid="sidebar-workspace-switcher"]'),
    ).toBeNull();

    await using multiScreen = await render(
      <SidebarWorkspaceSwitcher
        workspaces={[PERSONAL_WORKSPACE, WORK_WORKSPACE, EVERYTHING_WORKSPACE_PROFILE]}
        activeWorkspace={PERSONAL_WORKSPACE}
        defaultWorkspaceId={PERSONAL_ID}
        onSelectWorkspace={onSelect}
        onManageWorkspaces={onManage}
      />,
    );

    const trigger = multiScreen.getByTestId("sidebar-workspace-switcher-trigger");
    await expect.element(trigger).toBeVisible();
    await userEvent.click(trigger);

    const workOption = page.getByTestId(`sidebar-workspace-option-${WORK_ID}`);
    const everythingOption = page.getByTestId(
      `sidebar-workspace-option-${EVERYTHING_WORKSPACE_PROFILE_ID}`,
    );
    await expect.element(workOption).toBeVisible();
    await expect.element(everythingOption).toBeVisible();
    await userEvent.click(workOption);
    expect(onSelect).toHaveBeenCalledWith(WORK_ID);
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
          parentThreadLink={null}
          onOpenThread={() => undefined}
          rightPanelOpen={false}
        />
      </RegistryContext>,
    );

    expect(screen.container.querySelector('[data-testid="thread-sent-from-indicator"]')).toBeNull();
    expect(screen.container.textContent).not.toContain("Sent from");
  });
});
