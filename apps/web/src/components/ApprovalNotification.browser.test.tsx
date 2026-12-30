import type { AnyRouter } from "@tanstack/react-router";
import { EnvironmentId, RuntimeRequestId, ThreadId } from "@t3tools/contracts/baseSchemas";
import * as DateTime from "effect/DateTime";
import * as Exit from "effect/Exit";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Atom from "effect/reactivity/Atom";
import * as AtomRegistry from "effect/reactivity/AtomRegistry";
import { describe, expect, it, vi } from "vite-plus/test";
import { page, userEvent } from "vite-plus/test/browser";

import { act, fakeTimers, render, stubGlobal } from "../../test/render";

class ApprovalNetworkError extends Schema.TaggedError<ApprovalNetworkError>()(
  "ApprovalNetworkError",
  { message: Schema.String },
) {}

const coordinatorState = vi.hoisted(() => ({
  respondCalls: [] as Array<{ environmentId: string; input: unknown }>,
  respondResult: { _tag: "Success" as const, value: { sequence: 1 } },
  navigate: vi.fn(),
  shells: null as unknown as { set: (id: string, value: unknown) => void },
}));

// oxlint-disable-next-line t3code/no-mock-soup-in-tests -- startThreadNotifications reads module-level web state singletons; mirrors ThreadNotificationCoordinator.badge.browser.test.ts
vi.mock(import("@t3tools/client-runtime/state/runtime"), async (original) => ({
  ...(await original()),
  runAtomCommand: vi.fn(
    async (
      _registry: unknown,
      _command: unknown,
      target: { environmentId: string; input: unknown },
    ) => {
      coordinatorState.respondCalls.push(target);
      return coordinatorState.respondResult;
    },
  ) as never,
}));
// oxlint-disable-next-line t3code/no-mock-soup-in-tests -- startThreadNotifications reads module-level web state singletons; mirrors ThreadNotificationCoordinator.badge.browser.test.ts
vi.mock(import("../state/shell"), async (original) => {
  const actual = await original();
  return {
    ...actual,
    environmentShell: {
      ...actual.environmentShell,
      stateValueAtom: ((id: string) => shellAtom(id)) as never,
    },
  };
});
// oxlint-disable-next-line t3code/no-mock-soup-in-tests -- startThreadNotifications reads module-level web state singletons; mirrors ThreadNotificationCoordinator.badge.browser.test.ts
vi.mock(import("../state/presentation"), async (original) => {
  const actual = await original();
  return {
    ...actual,
    environmentSummaries: {
      ...actual.environmentSummaries,
      get environmentIdsAtom() {
        return environmentIdsAtom as never;
      },
    },
  };
});
// oxlint-disable-next-line t3code/no-mock-soup-in-tests -- startThreadNotifications reads module-level web state singletons; mirrors ThreadNotificationCoordinator.badge.browser.test.ts
vi.mock(import("../state/threads"), async (original) => {
  const actual = await original();
  return {
    ...actual,
    environmentThreadShells: {
      ...actual.environmentThreadShells,
      pendingSubagentRequestsAtom: (() => noRequestsAtom) as never,
      get delegatedUnderParentAtom() {
        return noDelegatedAtom as never;
      },
    },
    environmentThreadDetails: {
      ...actual.environmentThreadDetails,
      pendingRequestsAtom: (() => pendingDetailsAtom) as never,
    },
  };
});
// oxlint-disable-next-line t3code/no-mock-soup-in-tests -- startThreadNotifications reads module-level web state singletons; mirrors ThreadNotificationCoordinator.badge.browser.test.ts
vi.mock(import("../state/projects"), async (original) => {
  const actual = await original();
  return {
    ...actual,
    environmentProjects: {
      ...actual.environmentProjects,
      get projectsAtom() {
        return projectsAtom as never;
      },
    },
  };
});
// oxlint-disable-next-line t3code/no-mock-soup-in-tests -- startThreadNotifications reads module-level web state singletons; mirrors ThreadNotificationCoordinator.badge.browser.test.ts
vi.mock(import("../hooks/useSettings"), async (original) => ({
  ...(await original()),
  subscribeClientSettings: (() => () => {}) as never,
  getClientSettings: (() => ({
    notificationMode: "off",
    inAppNotificationsEnabled: false,
    notificationsOnlyWhenNeeded: false,
    sidebarProjectGroupingMode: "repository",
    sidebarProjectGroupingOverrides: {},
  })) as never,
}));

import { ApprovalNotificationHost } from "./ApprovalNotification";
import {
  approvalNotificationId,
  approvalNotificationStore,
  createApprovalNotificationStore,
  type PendingApprovalNotification,
} from "./ApprovalNotification.logic";
import { startThreadNotifications } from "./ThreadNotificationCoordinator";

let registry: AtomRegistry.AtomRegistry;
const shellAtom = Atom.family((_id: string) => Atom.keepAlive(Atom.make<unknown>(null)));
const environmentIdsAtom = Atom.keepAlive(Atom.make<ReadonlyArray<string>>([]));
const noRequestsAtom = Atom.keepAlive(
  Atom.make<ReadonlyMap<string, "approval" | "user_input">>(new Map()),
);
const noDelegatedAtom = Atom.keepAlive(Atom.make<ReadonlySet<string>>(new Set<string>()));
const pendingDetailsAtom = Atom.keepAlive(
  Atom.make({ approvals: [] as Array<unknown>, userInputs: [] }),
);
const projectsAtom = Atom.keepAlive(
  Atom.make([
    {
      id: "project-a",
      environmentId: "env-1",
      title: "Project A",
      workspaceRoot: "/repo/a",
      repositoryIdentity: null,
      defaultModelSelection: null,
      createdAt: "2026-09-13T07:00:00.000Z",
      updatedAt: "2026-09-13T07:00:00.000Z",
      scripts: [],
    },
  ]),
);
coordinatorState.shells = { set: (id, value) => registry.set(shellAtom(id), value) };

const SHELL_NOW = DateTime.makeUnsafe("2026-09-13T07:00:00.000Z");

function makeApprovalShell(input: {
  readonly id: string;
  readonly title: string;
  readonly requestId: string | null;
}) {
  return {
    status: "live",
    snapshot: Option.some({
      threads: [
        {
          id: input.id,
          projectId: "project-a",
          title: input.title,
          providerInstanceId: "codex",
          modelSelection: { instanceId: "codex", model: "gpt-5.4" },
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: null,
          activeProviderThreadId: null,
          lineage: { rootThreadId: input.id, parentThreadId: null, relationshipToParent: null },
          forkedFrom: null,
          createdBy: "user",
          creationSource: "web",
          latestRunId: "run-1",
          activeRunId: "run-1",
          status: "running",
          pendingRuntimeRequest:
            input.requestId === null
              ? null
              : {
                  id: input.requestId,
                  kind: "mcp-elicitation",
                  createdAt: SHELL_NOW,
                  blocking: true,
                },
          latestVisibleMessage: null,
          latestUserMessageAt: null,
          hasActionableProposedPlan: false,
          itemCount: 0,
          visibleItemCount: 0,
          createdAt: SHELL_NOW,
          updatedAt: SHELL_NOW,
          latestRunRequestedAt: SHELL_NOW,
          latestRunStartedAt: SHELL_NOW,
          archivedAt: null,
          settledOverride: null,
          settledAt: null,
          lastVisitedAt: null,
          deletedAt: null,
        },
      ],
    }),
  };
}

describe("ApprovalNotification UI", () => {
  it("stays visible indefinitely, resolves on Allow/Disallow without navigating, and navigates on clicking anywhere else", async () => {
    const store = createApprovalNotificationStore();
    const envId = EnvironmentId.make("env-ui");
    const threadId = ThreadId.make("thread-ui");
    const makeItem = (
      requestId: string,
      callbacks: Pick<PendingApprovalNotification, "onAllow" | "onDisallow" | "onOpenThread">,
    ): PendingApprovalNotification => ({
      id: approvalNotificationId({
        environmentId: envId,
        threadId,
        requestId: RuntimeRequestId.make(requestId),
      }),
      environmentId: envId,
      threadId,
      requestId: RuntimeRequestId.make(requestId),
      threadTitle: "Backend refactor",
      title: "Project change approval",
      description: "Backend refactor",
      detail: 'Move this thread from "Project A" to "Project B"?',
      isProjectChange: true,
      allowLabel: "Allow",
      disallowLabel: "Disallow",
      ...callbacks,
    });

    await using _screen = await render(<ApprovalNotificationHost store={store} />, {
      router: false,
    });

    // 1. Persists indefinitely and resolves via Allow.
    const onAllow1 = vi.fn();
    const onDisallow1 = vi.fn();
    const onOpen1 = vi.fn();
    {
      using _timers = fakeTimers();
      await act(() => {
        store.upsert(
          makeItem("project-change:thread-ui:1", {
            onAllow: onAllow1,
            onDisallow: onDisallow1,
            onOpenThread: onOpen1,
          }),
        );
      });
      await expect.element(page.getByText("Project change approval")).toBeVisible();
      await expect
        .element(page.getByText('Move this thread from "Project A" to "Project B"?'))
        .toBeVisible();

      // Advance 1 hour: notification must NEVER auto-dismiss.
      vi.advanceTimersByTime(60 * 60 * 1_000);
      await expect.element(page.getByText("Project change approval")).toBeVisible();
    }

    await userEvent.click(page.getByRole("button", { name: "Allow", exact: true }));
    expect(onAllow1).toHaveBeenCalledTimes(1);
    expect(onDisallow1).not.toHaveBeenCalled();
    expect(onOpen1).not.toHaveBeenCalled();
    await expect.element(page.getByText("Project change approval")).not.toBeInTheDocument();

    // 2. Resolves via Disallow without navigating.
    const onAllow2 = vi.fn();
    const onDisallow2 = vi.fn();
    const onOpen2 = vi.fn();
    await act(() => {
      store.upsert(
        makeItem("project-change:thread-ui:2", {
          onAllow: onAllow2,
          onDisallow: onDisallow2,
          onOpenThread: onOpen2,
        }),
      );
    });
    await expect.element(page.getByText("Project change approval")).toBeVisible();
    await userEvent.click(page.getByRole("button", { name: "Disallow", exact: true }));
    expect(onDisallow2).toHaveBeenCalledTimes(1);
    expect(onAllow2).not.toHaveBeenCalled();
    expect(onOpen2).not.toHaveBeenCalled();
    await expect.element(page.getByText("Project change approval")).not.toBeInTheDocument();

    // 3. Clicking anywhere else on the notification navigates to that thread and dismisses it.
    const onAllow3 = vi.fn();
    const onDisallow3 = vi.fn();
    const onOpen3 = vi.fn();
    await act(() => {
      store.upsert(
        makeItem("project-change:thread-ui:3", {
          onAllow: onAllow3,
          onDisallow: onDisallow3,
          onOpenThread: onOpen3,
        }),
      );
    });
    await expect.element(page.getByText("Backend refactor")).toBeVisible();
    await userEvent.click(page.getByText("Backend refactor"));
    expect(onOpen3).toHaveBeenCalledTimes(1);
    expect(onAllow3).not.toHaveBeenCalled();
    expect(onDisallow3).not.toHaveBeenCalled();
    await expect.element(page.getByText("Backend refactor")).not.toBeInTheDocument();
  });

  it("integrates with ThreadNotificationCoordinator for Allow, Disallow, click-to-thread, and remote resolution", async () => {
    coordinatorState.respondCalls = [];
    coordinatorState.navigate.mockReset();

    await using stack = new AsyncDisposableStack();
    registry = AtomRegistry.make();
    const testRegistry = registry;
    stack.defer(() => testRegistry.dispose());
    stack.use(vi.spyOn(document, "hasFocus").mockReturnValue(true));
    stack.use(vi.spyOn(document, "visibilityState", "get").mockReturnValue("visible"));
    stack.use(stubGlobal("Notification", undefined));

    const routeListeners = new Set<() => void>();
    const route = { params: {} as Record<string, string> };
    const router = {
      state: { matches: [route] },
      navigate: coordinatorState.navigate,
      subscribe: (_event: string, listener: () => void) => {
        routeListeners.add(listener);
        return () => routeListeners.delete(listener);
      },
    } as unknown as AnyRouter;

    await using _screen = await render(<ApprovalNotificationHost />, { router: false });
    registry.set(environmentIdsAtom, ["env-1"]);
    registry.set(pendingDetailsAtom, {
      approvals: [
        {
          requestId: RuntimeRequestId.make("project-change:thread-1:req-allow"),
          requestKind: "mcp-elicitation",
          detail: 'Move this thread from "Project A" to "Project B"?',
          createdAt: "2026-09-13T07:00:00.000Z",
          responseCapability: "live",
        },
      ],
      userInputs: [],
    });
    coordinatorState.shells.set(
      "env-1",
      makeApprovalShell({
        id: "thread-1",
        title: "Refactor thread",
        requestId: null,
      }),
    );
    stack.defer(startThreadNotifications(testRegistry, router));

    // Pending project-change approval appears with Allow and Disallow buttons.
    await act(() => {
      coordinatorState.shells.set(
        "env-1",
        makeApprovalShell({
          id: "thread-1",
          title: "Refactor thread",
          requestId: "project-change:thread-1:req-allow",
        }),
      );
    });
    expect(approvalNotificationStore.getSnapshot()).toHaveLength(1);
    await expect.element(page.getByText("Project change approval")).toBeVisible();
    await expect
      .element(page.getByText('Move this thread from "Project A" to "Project B"?'))
      .toBeVisible();

    // Clicking Allow dispatches respondToApproval with decision "accept" and dismisses immediately.
    await userEvent.click(page.getByRole("button", { name: "Allow", exact: true }));
    await expect.element(page.getByText("Project change approval")).not.toBeInTheDocument();
    expect(coordinatorState.respondCalls).toEqual([
      {
        environmentId: EnvironmentId.make("env-1"),
        input: {
          threadId: ThreadId.make("thread-1"),
          requestId: RuntimeRequestId.make("project-change:thread-1:req-allow"),
          decision: "accept",
        },
      },
    ]);
    expect(coordinatorState.navigate).not.toHaveBeenCalled();

    // Next pending approval: clicking Disallow dispatches decision "decline" and dismisses.
    await act(() => {
      coordinatorState.shells.set(
        "env-1",
        makeApprovalShell({
          id: "thread-1",
          title: "Refactor thread",
          requestId: "project-change:thread-1:req-deny",
        }),
      );
    });
    await expect.element(page.getByText("Project change approval")).toBeVisible();
    await userEvent.click(page.getByRole("button", { name: "Disallow", exact: true }));
    await expect.element(page.getByText("Project change approval")).not.toBeInTheDocument();
    expect(coordinatorState.respondCalls).toHaveLength(2);
    expect(coordinatorState.respondCalls[1]).toEqual({
      environmentId: EnvironmentId.make("env-1"),
      input: {
        threadId: ThreadId.make("thread-1"),
        requestId: RuntimeRequestId.make("project-change:thread-1:req-deny"),
        decision: "decline",
      },
    });

    // Third pending approval: clicking anywhere else navigates to the thread and dismisses.
    await act(() => {
      coordinatorState.shells.set(
        "env-1",
        makeApprovalShell({
          id: "thread-1",
          title: "Refactor thread",
          requestId: "project-change:thread-1:req-open",
        }),
      );
    });
    await expect.element(page.getByText("Refactor thread")).toBeVisible();
    await userEvent.click(page.getByText("Refactor thread"));
    await expect.element(page.getByText("Refactor thread")).not.toBeInTheDocument();
    expect(coordinatorState.navigate).toHaveBeenCalledWith({
      to: "/$environmentId/$threadId",
      params: { environmentId: EnvironmentId.make("env-1"), threadId: ThreadId.make("thread-1") },
    });
    expect(coordinatorState.respondCalls).toHaveLength(2);

    // Fourth pending approval: automatically dismisses when resolved elsewhere.
    await act(() => {
      coordinatorState.shells.set(
        "env-1",
        makeApprovalShell({
          id: "thread-1",
          title: "Refactor thread",
          requestId: "project-change:thread-1:req-remote",
        }),
      );
    });
    await expect.element(page.getByText("Project change approval")).toBeVisible();
    await act(() => {
      coordinatorState.shells.set(
        "env-1",
        makeApprovalShell({
          id: "thread-1",
          title: "Refactor thread",
          requestId: null,
        }),
      );
    });
    await expect.element(page.getByText("Project change approval")).not.toBeInTheDocument();
  });

  it("mounts the imperative body portal automatically without ApprovalNotificationHost and reopens on failure", async () => {
    coordinatorState.respondCalls = [];
    coordinatorState.respondResult = Exit.fail(
      new ApprovalNetworkError({ message: "network down" }),
    ) as never;
    coordinatorState.navigate.mockReset();

    await using stack = new AsyncDisposableStack();
    stack.defer(() => {
      coordinatorState.respondResult = { _tag: "Success" as const, value: { sequence: 1 } };
    });
    registry = AtomRegistry.make();
    const testRegistry = registry;
    stack.defer(() => testRegistry.dispose());
    stack.use(vi.spyOn(document, "hasFocus").mockReturnValue(true));
    stack.use(vi.spyOn(document, "visibilityState", "get").mockReturnValue("visible"));
    stack.use(stubGlobal("Notification", undefined));

    const router = {
      state: { matches: [{ params: {} }] },
      navigate: coordinatorState.navigate,
      subscribe: () => () => {},
    } as unknown as AnyRouter;

    registry.set(environmentIdsAtom, ["env-1"]);
    registry.set(pendingDetailsAtom, { approvals: [], userInputs: [] });
    coordinatorState.shells.set(
      "env-1",
      makeApprovalShell({
        id: "thread-portal",
        title: "Portal thread",
        requestId: "project-change:thread-portal:req-portal",
      }),
    );

    stack.defer(startThreadNotifications(testRegistry, router));

    // Portal renders directly into document.body without an explicit ApprovalNotificationHost.
    await expect.element(page.getByText("Project change approval")).toBeVisible();
    await expect.element(page.getByText("Portal thread")).toBeVisible();

    // Clicking Allow when the command fails reopens the pending approval so the user can retry.
    await userEvent.click(page.getByRole("button", { name: "Allow", exact: true }));
    expect(coordinatorState.respondCalls).toHaveLength(1);
    await expect.element(page.getByText("Project change approval")).toBeVisible();

    // Retrying after recovery resolves and unmounts the portal.
    coordinatorState.respondResult = { _tag: "Success" as const, value: { sequence: 2 } };
    await userEvent.click(page.getByRole("button", { name: "Allow", exact: true }));
    await expect.element(page.getByText("Project change approval")).not.toBeInTheDocument();
    expect(document.querySelector('[data-slot="approval-notification-portal"]')).toBeNull();
  });
});
