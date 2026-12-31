import "~/index.css";

import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import {
  MailboxMessageId,
  PostboxId,
  type PostboxMailItem,
  type PostboxThreadState,
} from "@t3tools/contracts/agentCity";
import {
  EnvironmentId,
  MessageId,
  ThreadId,
  TrimmedNonEmptyString,
} from "@t3tools/contracts/baseSchemas";
import type { PostboxMessageAttribution } from "@t3tools/contracts/composerContext";
import * as Atom from "effect/reactivity/Atom";
import { describe, expect, it, vi } from "vite-plus/test";
import { page } from "vite-plus/test/browser";

const state = vi.hoisted(() => ({
  postboxState: null as PostboxThreadState | null,
  openedThreads: [] as Array<{ threadId: ThreadId; environmentId?: EnvironmentId | undefined }>,
  shellTitles: new Map<string, string>(),
}));

// oxlint-disable-next-line t3code/no-mock-soup-in-tests -- browser component tests stub module-level web state singletons; mirrors ApprovalNotification.browser.test.tsx
vi.mock(import("../../state/agentCity"), async (original) => {
  const actual = await original();
  return {
    ...actual,
    postboxEnvironment: {
      ...actual.postboxEnvironment,
      stateAtom: () => Atom.make(state.postboxState),
    },
  };
});

// oxlint-disable-next-line t3code/no-mock-soup-in-tests -- browser component tests stub module-level web state singletons; mirrors ApprovalNotification.browser.test.tsx
vi.mock(import("../../state/entities"), async (original) => ({
  ...(await original()),
  useQuietThreadShellSelector: ((
    ref: { environmentId: EnvironmentId; threadId: ThreadId } | null,
    select: (shell: { title: string } | null) => unknown,
  ) => {
    if (!ref) return select(null);
    const title = state.shellTitles.get(`${ref.environmentId}:${ref.threadId}`);
    return select(title === undefined ? null : { title });
  }) as never,
  useProjects: () => [],
}));

// oxlint-disable-next-line t3code/no-mock-soup-in-tests -- browser component tests stub module-level web state singletons; mirrors ApprovalNotification.browser.test.tsx
vi.mock(import("../../state/environments"), async (original) => ({
  ...(await original()),
  useEnvironments: (() => []) as never,
  usePrimaryEnvironment: () => null,
  useEnvironmentLabel: () => "Local",
  useEnvironmentConnected: () => true,
  useEnvironmentProvidersIgnoringCheckedAt: () => new Map(),
}));

// oxlint-disable-next-line t3code/no-mock-soup-in-tests -- browser component tests stub module-level web state singletons; mirrors ApprovalNotification.browser.test.tsx
vi.mock(import("../../state/session"), async (original) => ({
  ...(await original()),
  readEnvironmentScope: () => true,
  useEnvironmentScope: () => true,
}));

// oxlint-disable-next-line t3code/no-mock-soup-in-tests -- browser component tests stub module-level web state singletons; mirrors ApprovalNotification.browser.test.tsx
vi.mock(import("../../state/projects"), async (original) => ({
  ...(await original()),
  useProjectIconFallbacks: () => [],
}));

// oxlint-disable-next-line t3code/no-mock-soup-in-tests -- browser component tests stub module-level web state singletons; mirrors ApprovalNotification.browser.test.tsx
vi.mock(import("./guestShareAvailability"), () => ({
  canShareWithGuestAtom: () => Atom.make(false),
}));

// oxlint-disable-next-line t3code/no-mock-soup-in-tests -- browser component tests stub module-level web state singletons; mirrors ApprovalNotification.browser.test.tsx
vi.mock(import("../../hooks/useThreadActionMenu"), () => ({
  useThreadActionMenu: (() => ({ openMenu: () => {}, closeMenu: () => {} })) as never,
}));

// oxlint-disable-next-line t3code/no-mock-soup-in-tests -- browser component tests stub module-level web state singletons; mirrors ApprovalNotification.browser.test.tsx
vi.mock(import("./GuestShareControls"), () => ({
  GuestShareIndicator: () => null,
}));

// oxlint-disable-next-line t3code/no-mock-soup-in-tests -- browser component tests stub module-level router hook without mounting full app router
vi.mock(import("@tanstack/react-router"), (async (
  original: () => Promise<Record<string, unknown>>,
) => ({
  ...(await original()),
  useNavigate: () => (opts: { params?: { threadId?: string; environmentId?: string } }) => {
    if (opts.params?.threadId) {
      state.openedThreads.push({
        threadId: ThreadId.make(opts.params.threadId),
        ...(opts.params.environmentId
          ? { environmentId: EnvironmentId.make(opts.params.environmentId) }
          : {}),
      });
    }
  },
})) as never);

import { render } from "../../../test/render";
import { selectThreadRightPanelState, useRightPanelStore } from "../../rightPanelStore";
import { TooltipProvider } from "../ui/tooltip";
import { ChatHeader } from "./ChatHeader";
import { PostboxDeliveredMessageRow, PostboxTimelineOverlayRows } from "./PostboxTimelineRows";
import { ThreadPostboxPanel } from "./ThreadPostboxPanel";
import {
  TimelineRowCtx,
  type TimelineRow,
  type TimelineRowSharedState,
} from "./timelineRowContext";

const ENV_ID = EnvironmentId.make("env-local");
const OWNER_ID = ThreadId.make("thread:owner");
const SENDER_ID = ThreadId.make("thread:sender-qa");
const FORK_ID = ThreadId.make("postbox-triage:fork-42");
const ESCALATION_ID = ThreadId.make("postbox-escalation:esc-7");

function makeTimelineCtx(): TimelineRowSharedState {
  return {
    activeThreadEnvironmentId: ENV_ID,
    markdownCwd: undefined,
    resolvedTheme: "light",
    timestampFormat: "12-hour",
    workspaceRoot: undefined,
    skills: [],
    findActive: false,
    supportsConversationRollback: false,
    isRevertingCheckpoint: false,
    canOperateThread: true,
    respondingRequestIds: [],
    onRespondToApproval: () => {},
    onRevertToTurnCount: () => {},
    onImageExpand: () => {},
    onFileOpen: () => {},
    onFileDownload: () => {},
    onOpenThread: (threadId: ThreadId, environmentId?: EnvironmentId) => {
      state.openedThreads.push({ threadId, environmentId });
    },
    onUseArtifactTemplate: () => {},
  } as unknown as TimelineRowSharedState;
}

function makeMessageRow(
  postbox: PostboxMessageAttribution,
): Extract<TimelineRow, { kind: "message" }> {
  return {
    kind: "message",
    key: `msg:${postbox.messageId}`,
    message: {
      id: MessageId.make(`m:${postbox.messageId}`),
      role: "user",
      text: `sent by ${postbox.senderLabel}, handled by Postbox\n\n${postbox.displayBody}`,
      createdAt: "2026-12-24T12:00:00.000Z",
      context: {
        version: 1,
        records: [],
        postbox,
      },
    },
    groupedWithPrevious: false,
    groupedWithNext: false,
  } as unknown as Extract<TimelineRow, { kind: "message" }>;
}

function makeMailItem(
  overrides: Omit<Partial<PostboxMailItem>, "id"> & { readonly id: string },
): PostboxMailItem {
  const { id, ...rest } = overrides;
  return {
    id: MailboxMessageId.make(id),
    postboxId: PostboxId.make("postbox:owner"),
    ownerThreadId: OWNER_ID,
    fromThreadId: SENDER_ID,
    senderTitle: "QA Agent",
    externalSource: null,
    subject: "Release verification",
    rawBody: "Full original message from QA Agent with all logs.",
    status: "delivered",
    deliveryMode: "summary",
    triageAction: "trim",
    triageReason: "Condensed verbose build logs into one summary.",
    compactSummary: "All checks green.",
    forwardedBody: "Release build passed every check.",
    quotedSpans: [],
    replyToSenderText: "Acknowledged and forwarded summary.",
    actions: [
      { kind: "tool", label: "git_diff", detail: "Checked 4 modified files", status: "completed" },
      {
        kind: "decision",
        label: "Delivered summary",
        detail: "Trimmed verbose logs",
        status: "completed",
      },
    ],
    triageForkThreadId: FORK_ID,
    escalationThreadId: null,
    redirectedToThreadId: null,
    deliveredMessageId: null,
    steered: false,
    livePreview: null,
    createdAt: "2026-12-24T12:00:00.000Z",
    deliveredAt: "2026-12-24T12:00:05.000Z",
    updatedAt: "2026-12-24T12:00:05.000Z",
    ...rest,
  };
}

describe("Postbox rich Web UI", () => {
  it("shows the Mailbox agent icon with processing badge in ChatHeader and invokes onOpen", async () => {
    const onOpen = vi.fn();
    await using screen = await render(
      <TooltipProvider>
        <ChatHeader
          activeThreadEnvironmentId={ENV_ID}
          activeThreadId={OWNER_ID}
          activeThreadTitle="Owner Thread"
          isServerThread
          activeProject={null}
          originTitle={null}
          originDescription={null}
          onOpenOrigin={() => {}}
          rightPanelOpen={false}
          postbox={{
            hasPostbox: true,
            processingCount: 2,
            totalCount: 5,
            active: false,
            onOpen,
          }}
        />
      </TooltipProvider>,
    );

    const button = screen.getByRole("button", { name: "Mailbox agent" });
    await expect.element(button).toBeVisible();
    const badge = document.querySelector("[data-postbox-processing-indicator]");
    expect(badge?.textContent).toBe("2");
    await button.click();
    expect(onOpen).toHaveBeenCalledTimes(1);
  });

  it("renders Native Postbox View with collapsed-by-default handling details, actions, and triage fork link", async () => {
    state.openedThreads = [];
    state.shellTitles.clear();
    useRightPanelStore.setState(useRightPanelStore.getInitialState());
    state.shellTitles.set(`${ENV_ID}:${SENDER_ID}`, "QA Agent Live");
    state.postboxState = {
      ownerThreadId: OWNER_ID,
      hasPostbox: true,
      postboxId: PostboxId.make("postbox:owner"),
      baseThreadId: ThreadId.make("postbox-base:owner"),
      enabled: true,
      processingCount: 0,
      totalCount: 1,
      updatedAt: "2026-12-24T12:00:05.000Z",
      items: [makeMailItem({ id: "mail-1" })],
    };

    const ownerRef = scopeThreadRef(ENV_ID, OWNER_ID);
    await using screen = await render(
      <TooltipProvider>
        <ThreadPostboxPanel threadRef={ownerRef} />
      </TooltipProvider>,
    );

    // Original received message & clickable sender shown; handling details collapsed by default.
    await expect
      .element(page.getByText("Full original message from QA Agent with all logs."))
      .toBeVisible();
    await expect.element(page.getByText("QA Agent Live")).toBeVisible();
    expect(document.querySelector("[data-postbox-handling-details]")).toBeNull();

    // Clicking sender opens the sender thread in the panel.
    const senderBtn = document.querySelector<HTMLButtonElement>("[data-postbox-feed-sender]");
    expect(senderBtn).not.toBeNull();
    senderBtn!.click();
    expect(
      selectThreadRightPanelState(useRightPanelStore.getState().byThreadKey, ownerRef)
        .activeSurfaceId,
    ).toBe(`thread:${SENDER_ID}`);

    // Expanding handling details reveals decision, sent-to-agent, reply-to-sender, actions, and triage fork link.
    await screen.getByRole("button", { name: /Handling details/i }).click();
    await expect.element(page.getByText("Release build passed every check.")).toBeVisible();
    await expect.element(page.getByText("Acknowledged and forwarded summary.")).toBeVisible();
    await expect.element(page.getByText("git_diff")).toBeVisible();

    const forkBtn = document.querySelector<HTMLButtonElement>("[data-postbox-open-triage-fork]");
    expect(forkBtn).not.toBeNull();
    forkBtn!.click();
    expect(
      selectThreadRightPanelState(useRightPanelStore.getState().byThreadKey, ownerRef)
        .activeSurfaceId,
    ).toBe(`thread:${FORK_ID}`);
  });

  it("renders distinct summary, quoted, and full pass-through delivered bubbles with sender and triage fork links", async () => {
    state.openedThreads = [];
    const ctx = makeTimelineCtx();
    const summaryRow = makeMessageRow({
      messageId: MailboxMessageId.make("m-sum"),
      postboxId: PostboxId.make("postbox:owner"),
      deliveryMode: "summary",
      senderThreadId: SENDER_ID,
      senderLabel: TrimmedNonEmptyString.make("QA Agent"),
      triageForkThreadId: FORK_ID,
      displayBody: "Summarized CI result.",
    });
    const quotedRow = makeMessageRow({
      messageId: MailboxMessageId.make("m-quote"),
      postboxId: PostboxId.make("postbox:owner"),
      deliveryMode: "quoted",
      senderThreadId: SENDER_ID,
      senderLabel: TrimmedNonEmptyString.make("QA Agent"),
      triageForkThreadId: FORK_ID,
      displayBody: "Quoted note.",
      quotedSpans: ["Exact sentence from sender"],
      compactSummary: "One key question.",
    });
    const passthroughRow = makeMessageRow({
      messageId: MailboxMessageId.make("m-pass"),
      postboxId: PostboxId.make("postbox:owner"),
      deliveryMode: "passthrough",
      senderThreadId: SENDER_ID,
      senderLabel: TrimmedNonEmptyString.make("QA Agent"),
      triageForkThreadId: FORK_ID,
      displayBody: "Verbatim full message body.",
    });

    await using _screen = await render(
      <TooltipProvider>
        <TimelineRowCtx value={ctx}>
          <PostboxDeliveredMessageRow row={summaryRow} note={null} />
          <PostboxDeliveredMessageRow row={quotedRow} note={null} />
          <PostboxDeliveredMessageRow row={passthroughRow} note={null} />
        </TimelineRowCtx>
      </TooltipProvider>,
    );

    expect(document.querySelector('[data-postbox-mode-badge="summary"]')?.textContent).toContain(
      "Summary",
    );
    expect(document.querySelector('[data-postbox-mode-badge="quoted"]')?.textContent).toContain(
      "Quoted",
    );
    expect(
      document.querySelector('[data-postbox-mode-badge="passthrough"]')?.textContent,
    ).toContain("Full pass-through");
    await expect.element(page.getByText("Exact sentence from sender")).toBeVisible();
    await expect.element(page.getByText("Verbatim full message body.")).toBeVisible();

    document.querySelector<HTMLButtonElement>("[data-postbox-sender-link]")?.click();
    document.querySelector<HTMLButtonElement>("[data-postbox-triage-link]")?.click();
    expect(state.openedThreads.map((entry) => entry.threadId)).toEqual([SENDER_ID, FORK_ID]);
  });

  it("renders live expandable processing bubble and clickable escalation card in owner timeline", async () => {
    state.openedThreads = [];
    const ctx = makeTimelineCtx();
    const processingItem = makeMailItem({
      id: "proc-1",
      status: "processing",
      deliveryMode: null,
      deliveredAt: null,
      livePreview: {
        summary: "Inspecting release diff",
        activeToolLabel: "git_diff",
        updatedAt: "2026-12-24T12:01:00.000Z",
      },
    });
    const escalatedItem = makeMailItem({
      id: "esc-1",
      status: "escalated",
      deliveryMode: "escalated",
      triageReason: "Requires owner architecture sign-off.",
      escalationThreadId: ESCALATION_ID,
    });

    const onOpenThread = (threadId: ThreadId, environmentId?: EnvironmentId) => {
      state.openedThreads.push({ threadId, environmentId });
    };

    await using screen = await render(
      <TooltipProvider>
        <TimelineRowCtx value={ctx}>
          <PostboxTimelineOverlayRows
            environmentId={ENV_ID}
            processingItems={[processingItem]}
            escalatedItems={[escalatedItem]}
            onOpenThread={onOpenThread}
          />
        </TimelineRowCtx>
      </TooltipProvider>,
    );

    // Processing bubble starts collapsed; expanding reveals live preview + triage fork button.
    expect(document.querySelector("[data-postbox-processing-details]")).toBeNull();
    document.querySelector<HTMLButtonElement>("[data-postbox-processing-toggle]")?.click();
    await expect.element(page.getByText("Inspecting release diff")).toBeVisible();
    document.querySelector<HTMLButtonElement>("[data-postbox-processing-open-fork]")?.click();

    // Escalation card opens the escalation thread when clicked.
    document.querySelector<HTMLButtonElement>("[data-postbox-open-escalation]")?.click();
    expect(state.openedThreads.map((entry) => entry.threadId)).toEqual([FORK_ID, ESCALATION_ID]);

    // Clearing processingItems removes the live processing bubble cleanly.
    await screen.rerender(
      <TooltipProvider>
        <TimelineRowCtx value={ctx}>
          <PostboxTimelineOverlayRows
            environmentId={ENV_ID}
            processingItems={[]}
            escalatedItems={[escalatedItem]}
            onOpenThread={onOpenThread}
          />
        </TimelineRowCtx>
      </TooltipProvider>,
    );
    expect(document.querySelector("[data-postbox-processing]")).toBeNull();
  });
});
