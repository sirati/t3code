import {
  MailboxMessageId,
  PostboxId,
  type PostboxMailItem,
  type PostboxThreadState,
} from "@t3tools/contracts/agentCity";
import { EnvironmentId, ThreadId, TrimmedNonEmptyString } from "@t3tools/contracts/baseSchemas";
import type { PostboxMessageAttribution } from "@t3tools/contracts/composerContext";
import * as Atom from "effect/reactivity/Atom";
import type { ReactNode } from "react";
import { act } from "react";
import { createRoot } from "react-dom/client";
import { beforeEach, describe, expect, it, vi } from "vite-plus/test";

const harness = vi.hoisted(() => ({
  openedThreads: [] as Array<{ environmentId: string; threadId: string }>,
  postboxState: null as PostboxThreadState | null,
}));

// oxlint-disable-next-line t3code/no-mock-soup-in-tests -- mobile jsdom component test stubs React Native primitives; mirrors NewTaskDraftRouteScreen.test.tsx
vi.mock("react-native", () => ({
  View: ({ children, testID }: { children?: ReactNode; testID?: string }) => (
    <div data-testid={testID}>{children}</div>
  ),
  ScrollView: ({ children }: { children?: ReactNode }) => <div>{children}</div>,
  Pressable: ({
    children,
    onPress,
    accessibilityLabel,
    testID,
  }: {
    children?: ReactNode;
    onPress?: () => void;
    accessibilityLabel?: string;
    testID?: string;
  }) => (
    <button type="button" aria-label={accessibilityLabel} data-testid={testID} onClick={onPress}>
      {children}
    </button>
  ),
  StyleSheet: {
    create: <T,>(styles: T) => styles,
    hairlineWidth: 1,
  },
}));
// oxlint-disable-next-line t3code/no-mock-soup-in-tests -- mobile jsdom component test stubs native safe area module
vi.mock("react-native-safe-area-context", () => ({
  useSafeAreaInsets: () => ({ top: 0, right: 0, bottom: 0, left: 0 }),
}));
// oxlint-disable-next-line t3code/no-mock-soup-in-tests -- mobile jsdom component test stubs native symbol component
vi.mock("../../components/ui/AppSymbol", () => ({
  SymbolView: ({ name }: { name: string }) => <span data-symbol={name} />,
}));
// oxlint-disable-next-line t3code/no-mock-soup-in-tests -- mobile jsdom component test stubs React Native text component
vi.mock("../../components/ui/AppText", () => ({
  AppText: ({ children }: { children?: ReactNode }) => <span>{children}</span>,
}));
// oxlint-disable-next-line t3code/no-mock-soup-in-tests -- mobile jsdom component test stubs native navigation header
vi.mock("../../components/ui/AppBar", () => ({
  AppBar: ({ title }: { title: string }) => <h1>{title}</h1>,
}));
// oxlint-disable-next-line t3code/no-mock-soup-in-tests -- mobile jsdom component test stubs native sheet header
vi.mock("../../components/ui/SheetHeader", () => ({
  SheetHeader: ({ title }: { title: string }) => <h1>{title}</h1>,
}));
// oxlint-disable-next-line t3code/no-mock-soup-in-tests -- mobile jsdom component test stubs React Native sheet pane
vi.mock("../../components/ui/SheetPane", () => ({
  SheetPane: ({ children }: { children?: ReactNode }) => <div>{children}</div>,
}));
// oxlint-disable-next-line t3code/no-mock-soup-in-tests -- mobile jsdom component test stubs React Native screen container
vi.mock("../../components/ui/ScreenContent", () => ({
  ScreenContent: ({ children }: { children?: ReactNode }) => <div>{children}</div>,
}));
// oxlint-disable-next-line t3code/no-mock-soup-in-tests -- mobile jsdom component test stubs module-level entity store
vi.mock("../../state/entities", () => ({
  useQuietThreadShell: () => null,
}));
// oxlint-disable-next-line t3code/no-mock-soup-in-tests -- mobile jsdom component test stubs module-level postbox state atom
vi.mock("../../state/agent-city", () => ({
  postboxEnvironment: {
    stateAtom: () => Atom.make(harness.postboxState),
  },
}));
// oxlint-disable-next-line t3code/no-mock-soup-in-tests -- mobile jsdom component test avoids importing Flow react-native sheet module
vi.mock("../layout/workspace-inspector-sheet", async () => {
  const { createContext } = await import("react");
  return { InspectorSheetContext: createContext<(() => void) | null>(null) };
});
// oxlint-disable-next-line t3code/no-mock-soup-in-tests -- mobile jsdom component test captures thread navigation targets
vi.mock("./useOpenLinkedThread", () => ({
  useOpenLinkedThread: () => (target: { environmentId: string; threadId: string }) => {
    harness.openedThreads.push(target);
  },
}));

import { MobilePostboxDeliveredBubble, MobilePostboxTimelineOverlay } from "./PostboxFeedItems";
import { ThreadPostboxSheet } from "./ThreadPostboxSheet";

const ENV_ID = EnvironmentId.make("env-mobile");
const OWNER_ID = ThreadId.make("thread:owner");
const SENDER_ID = ThreadId.make("thread:sender");
const FORK_ID = ThreadId.make("postbox-triage:fork-1");
const ESC_ID = ThreadId.make("postbox-escalation:esc-1");

function makeMailItem(
  overrides: Omit<Partial<PostboxMailItem>, "id"> & { readonly id: string },
): PostboxMailItem {
  const { id, ...rest } = overrides;
  return {
    id: MailboxMessageId.make(id),
    postboxId: PostboxId.make("postbox:owner"),
    ownerThreadId: OWNER_ID,
    fromThreadId: SENDER_ID,
    senderTitle: "Worker Mobile",
    externalSource: null,
    subject: "Release check",
    rawBody: "Original mobile payload from Worker Mobile.",
    status: "delivered",
    deliveryMode: "summary",
    triageAction: "trim",
    triageReason: "Condensed logs",
    compactSummary: "Checks green",
    forwardedBody: "Release checks passed.",
    quotedSpans: [],
    replyToSenderText: "Forwarded summary to owner.",
    actions: [
      { kind: "tool", label: "git_status", detail: "Clean working tree", status: "completed" },
    ],
    triageForkThreadId: FORK_ID,
    escalationThreadId: null,
    redirectedToThreadId: null,
    deliveredMessageId: null,
    steered: false,
    livePreview: null,
    createdAt: "2026-12-24T12:00:00.000Z",
    deliveredAt: "2026-12-24T12:00:04.000Z",
    updatedAt: "2026-12-24T12:00:04.000Z",
    ...rest,
  };
}

describe("Mobile Postbox UI", () => {
  beforeEach(() => {
    harness.openedThreads = [];
    harness.postboxState = null;
  });

  it("renders delivered bubble with mode badge, clickable sender, and triage fork button", () => {
    const container = document.createElement("div");
    document.body.appendChild(container);
    const root = createRoot(container);
    const postbox: PostboxMessageAttribution = {
      messageId: MailboxMessageId.make("m-1"),
      postboxId: PostboxId.make("postbox:owner"),
      deliveryMode: "quoted",
      senderThreadId: SENDER_ID,
      senderLabel: TrimmedNonEmptyString.make("Worker Mobile"),
      triageForkThreadId: FORK_ID,
      displayBody: "Quoted note",
      quotedSpans: ["Exact quote line"],
      compactSummary: "Summary lead",
    };

    act(() => {
      root.render(
        <MobilePostboxDeliveredBubble
          environmentId={ENV_ID}
          postbox={postbox}
          fallbackText="fallback"
          timestampLabel="12:00"
          bubbleMaxWidth={320}
        />,
      );
    });

    expect(container.textContent).toContain("Worker Mobile");
    expect(container.textContent).toContain("Quoted");
    expect(container.textContent).toContain("Exact quote line");

    const forkBtn = container.querySelector<HTMLButtonElement>(
      'button[aria-label="Open Postbox triage fork"]',
    );
    expect(forkBtn).not.toBeNull();
    act(() => {
      forkBtn!.click();
    });
    expect(harness.openedThreads).toEqual([{ environmentId: ENV_ID, threadId: FORK_ID }]);

    act(() => root.unmount());
    container.remove();
  });

  it("renders expandable live processing bubble, clickable escalation card, and native postbox sheet", () => {
    const container = document.createElement("div");
    document.body.appendChild(container);
    const root = createRoot(container);

    const processingItem = makeMailItem({
      id: "proc-1",
      status: "processing",
      deliveryMode: null,
      livePreview: {
        summary: "Checking CI test output",
        activeToolLabel: "shell",
        updatedAt: "2026-12-24T12:01:00.000Z",
      },
    });
    const escalatedItem = makeMailItem({
      id: "esc-1",
      status: "escalated",
      deliveryMode: "escalated",
      escalationThreadId: ESC_ID,
    });
    harness.postboxState = {
      ownerThreadId: OWNER_ID,
      hasPostbox: true,
      postboxId: PostboxId.make("postbox:owner"),
      baseThreadId: ThreadId.make("postbox-base:owner"),
      enabled: true,
      processingCount: 1,
      totalCount: 2,
      updatedAt: "2026-12-24T12:01:00.000Z",
      items: [makeMailItem({ id: "mail-1" }), processingItem],
    };

    act(() => {
      root.render(
        <>
          <MobilePostboxTimelineOverlay
            environmentId={ENV_ID}
            processingItems={[processingItem]}
            escalatedItems={[escalatedItem]}
          />
          <ThreadPostboxSheet environmentId={ENV_ID} threadId={OWNER_ID} presentation="inspector" />
        </>,
      );
    });

    expect(container.textContent).toContain("Postbox escalated from");
    expect(container.textContent).toContain("Original mobile payload from Worker Mobile.");
    expect(container.querySelector('[data-testid="postbox-handling-details-mail-1"]')).toBeNull();

    // Expand handling details in Native Postbox Sheet
    const toggle = container.querySelector<HTMLButtonElement>(
      '[data-testid="postbox-handling-toggle-mail-1"]',
    );
    expect(toggle).not.toBeNull();
    act(() => {
      toggle!.click();
    });
    expect(
      container.querySelector('[data-testid="postbox-handling-details-mail-1"]'),
    ).not.toBeNull();
    expect(container.textContent).toContain("Release checks passed.");
    expect(container.textContent).toContain("Forwarded summary to owner.");
    expect(container.textContent).toContain("git_status");

    act(() => root.unmount());
    container.remove();
  });
});
