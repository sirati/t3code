import {
  DEFAULT_THREAD_VIEW,
  EnvironmentId,
  ProjectId,
  ProviderInstanceId,
  ThreadId,
  type ThreadView,
} from "@t3tools/contracts";
import { describe, expect, it, vi } from "vite-plus/test";
import { makeThreadFixture } from "../test-fixtures";
import type { Thread } from "../types";
import { buildThreadActionItems, type CommandPaletteActionItem } from "./CommandPalette.logic";
import {
  buildQuickThreadSearchGroups,
  buildQuickThreadSearchViewItems,
} from "./ThreadQuickSearch.logic";

const LOCAL_ENVIRONMENT_ID = EnvironmentId.make("environment-local");
const PROJECT_ID = ProjectId.make("project-1");
const OTHER_PROJECT_ID = ProjectId.make("project-2");

function makeThread(overrides: Partial<Thread> = {}): Thread {
  return makeThreadFixture({
    id: ThreadId.make("thread-1"),
    environmentId: LOCAL_ENVIRONMENT_ID,
    projectId: PROJECT_ID,
    title: "Thread",
    modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5" },
    runtimeMode: "full-access",
    interactionMode: "default",
    runtime: null,
    messages: [],
    proposedPlans: [],
    createdAt: "2026-03-01T00:00:00.000Z",
    archivedAt: null,
    settledOverride: null,
    settledAt: null,
    deletedAt: null,
    updatedAt: "2026-03-01T00:00:00.000Z",
    latestRun: null,
    branch: null,
    worktreePath: null,
    ...overrides,
  });
}

function makeItems(
  threads: ReadonlyArray<Thread>,
  activeThread?: Pick<Thread, "environmentId" | "id">,
  projectTitle = "Workspace",
) {
  return buildThreadActionItems({
    threads,
    ...(activeThread ? { activeThread } : {}),
    projectByKey: new Map([[`${LOCAL_ENVIRONMENT_ID}:${PROJECT_ID}`, { title: projectTitle }]]),
    icon: null,
    runThread: async () => undefined,
  });
}

describe("buildQuickThreadSearchGroups", () => {
  it("lists recent threads excluding the active thread when query is empty", () => {
    const active = makeThread({
      id: ThreadId.make("active"),
      title: "Current thread",
      latestUserMessageAt: "2026-03-10T10:00:00.000Z",
    });
    const newer = makeThread({
      id: ThreadId.make("newer"),
      title: "Newer thread",
      latestUserMessageAt: "2026-03-09T10:00:00.000Z",
    });
    const older = makeThread({
      id: ThreadId.make("older"),
      title: "Older thread",
      latestUserMessageAt: "2026-03-08T10:00:00.000Z",
    });
    const items = makeItems([older, active, newer], active);
    const { groups } = buildQuickThreadSearchGroups({
      threadItems: items,
      threadMessageItems: [],
      query: "",
      activeThreadValue: `thread:${LOCAL_ENVIRONMENT_ID}:active`,
    });

    expect(groups.map((group) => group.value)).toEqual(["recent-threads"]);
    expect(groups[0]?.items.map((item) => item.title)).toEqual(["Newer thread", "Older thread"]);
  });

  it("keeps the active thread visible when it is the only thread", () => {
    const only = makeThread({ id: ThreadId.make("only"), title: "Only thread" });
    const items = makeItems([only], only);
    const { groups } = buildQuickThreadSearchGroups({
      threadItems: items,
      threadMessageItems: [],
      query: "   ",
      activeThreadValue: `thread:${LOCAL_ENVIRONMENT_ID}:only`,
    });

    expect(groups[0]?.items.map((item) => item.title)).toEqual(["Only thread"]);
  });

  it("ranks direct thread title matches strictly ahead of metadata and exact transcript phrase matches", () => {
    const titleMatch = makeThread({
      id: ThreadId.make("title-hit"),
      title: "Investigate scheduler latency",
      updatedAt: "2026-03-01T00:00:00.000Z",
    });
    const branchOnlyMatch = makeThread({
      id: ThreadId.make("branch-hit"),
      title: "Unrelated cleanup",
      branch: "fix/scheduler-latency",
      updatedAt: "2026-03-10T00:00:00.000Z",
    });
    const transcriptOnly = makeThread({
      id: ThreadId.make("transcript-hit"),
      title: "Daily notes",
      updatedAt: "2026-03-10T00:00:00.000Z",
    });
    const items = makeItems([branchOnlyMatch, transcriptOnly, titleMatch]);
    const transcriptItem: CommandPaletteActionItem = {
      ...items.find((item) => item.value.endsWith(":transcript-hit"))!,
      threadContentMatch: {
        source: "user",
        snippet: "exact phrase scheduler latency in transcript",
        query: "scheduler latency",
        quality: 3,
      },
    };
    const duplicateTitleMessageItem: CommandPaletteActionItem = {
      ...items.find((item) => item.value.endsWith(":title-hit"))!,
      threadContentMatch: {
        source: "assistant",
        snippet: "scheduler latency repeated in transcript",
        query: "scheduler latency",
        quality: 3,
      },
    };

    const { groups, titleRangesByValue } = buildQuickThreadSearchGroups({
      threadItems: items,
      threadMessageItems: [transcriptItem, duplicateTitleMessageItem],
      query: "scheduler latency",
      now: Date.parse("2026-03-11T00:00:00.000Z"),
    });

    expect(groups.map((group) => group.value)).toEqual(["threads-search", "threads-messages"]);
    expect(groups[0]?.items.map((item) => item.title)).toEqual([
      "Investigate scheduler latency",
      "Unrelated cleanup",
    ]);
    expect(
      titleRangesByValue.get(`thread:${LOCAL_ENVIRONMENT_ID}:title-hit`)?.length,
    ).toBeGreaterThan(0);
    expect(titleRangesByValue.has(`thread:${LOCAL_ENVIRONMENT_ID}:branch-hit`)).toBe(false);
    expect(groups[0]?.items[1]?.matchHint?.field).toBe("branch");
    // Exact transcript phrase match stays in the transcript group below title/metadata matches,
    // and threads already shown in the title group are not duplicated.
    expect(groups[1]?.items.map((item) => item.title)).toEqual(["Daily notes"]);
  });

  it("prioritizes threads in the active view and heavily penalizes hidden, settled, and archived threads", () => {
    const activeInView = makeThread({
      id: ThreadId.make("in-view"),
      projectId: PROJECT_ID,
      title: "Release checklist",
      updatedAt: "2026-03-01T00:00:00.000Z",
    });
    const activeOutsideView = makeThread({
      id: ThreadId.make("out-of-view"),
      projectId: OTHER_PROJECT_ID,
      title: "Release checklist",
      updatedAt: "2026-03-10T00:00:00.000Z",
    });
    const settledInView = makeThread({
      id: ThreadId.make("settled"),
      projectId: PROJECT_ID,
      title: "Release checklist",
      settledOverride: "settled",
      updatedAt: "2026-03-10T00:00:00.000Z",
    });
    const hiddenInView = makeThread({
      id: ThreadId.make("hidden"),
      projectId: PROJECT_ID,
      title: "Release checklist",
      updatedAt: "2026-03-10T00:00:00.000Z",
    });

    const liveItems = buildThreadActionItems({
      threads: [hiddenInView, settledInView, activeOutsideView, activeInView],
      projectByKey: new Map([
        [`${LOCAL_ENVIRONMENT_ID}:${PROJECT_ID}`, { title: "Primary" }],
        [`${LOCAL_ENVIRONMENT_ID}:${OTHER_PROJECT_ID}`, { title: "Secondary" }],
      ]),
      icon: null,
      runThread: async () => undefined,
    });
    const archivedItem: CommandPaletteActionItem = {
      ...liveItems[0]!,
      value: `thread:${LOCAL_ENVIRONMENT_ID}:archived`,
      threadRef: { environmentId: LOCAL_ENVIRONMENT_ID, threadId: ThreadId.make("archived") },
      projectKey: `${LOCAL_ENVIRONMENT_ID}:${PROJECT_ID}`,
      archived: true,
      title: "Release checklist archived",
    };

    const { groups } = buildQuickThreadSearchGroups({
      threadItems: [...liveItems, archivedItem],
      threadMessageItems: [],
      viewContext: {
        projectKeys: new Set([`${LOCAL_ENVIRONMENT_ID}:${PROJECT_ID}`]),
        hiddenThreadKeys: new Set([`${LOCAL_ENVIRONMENT_ID}:hidden`]),
      },
      query: "Release checklist",
      now: Date.parse("2026-03-11T00:00:00.000Z"),
    });

    const rankedIds = groups[0]?.items.map((item) => item.threadRef?.threadId);
    expect(rankedIds).toEqual(["in-view", "out-of-view", "settled", "hidden", "archived"]);
  });

  it("matches and switches views directly by view name in the search overlay", async () => {
    const onSelectView = vi.fn();
    const inboxView: ThreadView = {
      id: "view-inbox",
      name: "Work Inbox",
      mode: "mailbox",
      projectKeys: [`${LOCAL_ENVIRONMENT_ID}:${PROJECT_ID}`],
      hiddenThreadKeys: [],
      workingVisibility: "shelf",
      pinnedBehavior: "follow-working",
    };
    const viewItems = buildQuickThreadSearchViewItems({
      views: [DEFAULT_THREAD_VIEW, inboxView],
      activeViewId: DEFAULT_THREAD_VIEW.id,
      renderIcon: () => null,
      onSelectView,
    });

    const emptyResult = buildQuickThreadSearchGroups({
      threadItems: [],
      threadMessageItems: [],
      viewItems,
      query: "",
    });
    expect(emptyResult.groups.map((group) => group.value)).toEqual(["views"]);

    const queryResult = buildQuickThreadSearchGroups({
      threadItems: makeItems([makeThread({ title: "Work item" })]),
      threadMessageItems: [],
      viewItems,
      query: "Work Inbox",
      now: Date.parse("2026-03-11T00:00:00.000Z"),
    });
    expect(queryResult.groups[0]?.value).toBe("views");
    expect(queryResult.groups[0]?.items[0]?.title).toBe("Work Inbox");

    const firstItem = queryResult.groups[0]?.items[0];
    expect(firstItem?.kind).toBe("action");
    if (firstItem?.kind === "action") {
      await firstItem.run();
    }
    expect(onSelectView).toHaveBeenCalledWith("view-inbox");
  });
});
