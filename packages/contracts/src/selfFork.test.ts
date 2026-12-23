import { expect, it } from "@effect/vitest";
import * as Schema from "effect/Schema";

import { RunId, ThreadId } from "./baseSchemas.ts";
import {
  buildSelfForkParentResumeMessage,
  deriveSelfForkTitle,
  SELF_FORK_DEFAULT_PARENT_CONTINUE_PROMPT,
  SELF_FORK_DEFAULT_TITLE_SNIPPET_LENGTH,
  SELF_FORK_FORK_PROMPT_MAX_LENGTH,
  SELF_FORK_PENDING_MESSAGE,
  SELF_FORK_TITLE_MAX_LENGTH,
  SelfForkRequestId,
  SelfForkToolInput,
  SelfForkToolResult,
} from "./selfFork.ts";

const decodeInput = Schema.decodeSync(SelfForkToolInput);
const decodeResult = Schema.decodeSync(SelfForkToolResult);

it("decodes valid self-fork tool inputs and enforces length bounds", () => {
  const decoded = decodeInput({
    forkPrompt: "  Investigate approach B  ",
    parentContinuePrompt: "  Continue with approach A  ",
    title: "  Approach B  ",
    mode: "after_turn",
    autoResumeParent: true,
  });
  expect(decoded.forkPrompt).toBe("Investigate approach B");
  expect(decoded.parentContinuePrompt).toBe("Continue with approach A");
  expect(decoded.title).toBe("Approach B");
  expect(decoded.mode).toBe("after_turn");

  expect(() =>
    decodeInput({
      forkPrompt: "   ",
    }),
  ).toThrow();

  expect(() =>
    decodeInput({
      forkPrompt: "x".repeat(SELF_FORK_FORK_PROMPT_MAX_LENGTH + 1),
    }),
  ).toThrow();

  expect(() =>
    decodeInput({
      forkPrompt: "valid",
      title: "t".repeat(SELF_FORK_TITLE_MAX_LENGTH + 1),
    }),
  ).toThrow();
});

it("decodes pending_turn_end and forked results", () => {
  const pending = decodeResult({
    status: "pending_turn_end",
    forkRequestId: SelfForkRequestId.make("sf:1"),
    sourceThreadId: ThreadId.make("thread:parent"),
    sourceRunId: RunId.make("run:1"),
    pendingCount: 1,
    autoResumeParent: true,
    message: SELF_FORK_PENDING_MESSAGE,
  });
  expect(pending.status).toBe("pending_turn_end");

  const forked = decodeResult({
    status: "forked",
    forkRequestId: SelfForkRequestId.make("sf:2"),
    sourceThreadId: ThreadId.make("thread:parent"),
    sourceRunId: RunId.make("run:1"),
    targetThreadId: ThreadId.make("self-fork:sf:2"),
    targetRunId: RunId.make("run:child-1"),
    title: "Branch B",
    link: "[Branch B](t3-thread://v2/env-1/self-fork:sf:2)",
    message: "Forked thread and started branch.",
  });
  expect(forked.status).toBe("forked");
});

it("derives clean single-line fork titles from explicit title or fork prompt", () => {
  expect(deriveSelfForkTitle("\n  First line  \nSecond line", "ignored", "Main")).toBe(
    "First line",
  );
  expect(deriveSelfForkTitle(undefined, "  Audit   cache   behavior\nMore details", "Main")).toBe(
    "Audit cache behavior",
  );
  const longPrompt = "word ".repeat(30);
  const derived = deriveSelfForkTitle(undefined, longPrompt, "Main");
  expect(Array.from(derived).length).toBeLessThanOrEqual(SELF_FORK_DEFAULT_TITLE_SNIPPET_LENGTH);
  expect(derived.endsWith("…")).toBe(true);
});

it("formats parent resume messages for single, multiple, and failed forks", () => {
  const single = buildSelfForkParentResumeMessage({
    forks: [
      {
        targetThreadId: ThreadId.make("self-fork:1"),
        title: "Branch B",
        link: "[Branch B](t3-thread://v2/env-1/self-fork:1)",
        targetRunId: RunId.make("run:b1"),
      },
    ],
  });
  expect(single).toContain(SELF_FORK_DEFAULT_PARENT_CONTINUE_PROMPT);
  expect(single).toContain("[Branch B](t3-thread://v2/env-1/self-fork:1)");
  expect(single).toContain("`self-fork:1`");

  const multi = buildSelfForkParentResumeMessage({
    parentContinuePrompt: "Continue with approach A.",
    forks: [
      {
        targetThreadId: ThreadId.make("self-fork:1"),
        title: "Branch B",
        link: "[Branch B](t3-thread://v2/env-1/self-fork:1)",
        targetRunId: RunId.make("run:b1"),
      },
      {
        targetThreadId: ThreadId.make("self-fork:2"),
        title: "Branch C",
        targetRunId: null,
        error: "Disk full",
      },
    ],
  });
  expect(multi).toContain("Continue with approach A.");
  expect(multi).toContain("[Branch B](t3-thread://v2/env-1/self-fork:1)");
  expect(multi).toContain('Branch C": Disk full');
});
