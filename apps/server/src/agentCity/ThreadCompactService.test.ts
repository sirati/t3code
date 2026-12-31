import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { describe, expect, it } from "@effect/vitest";
import { ContextTransferId, ProjectId, RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { CachePreservingForkInput } from "@t3tools/contracts/forkCacheMonitor";
import { IDLE_COMPACTION_TEXT } from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProvider } from "@t3tools/contracts/server";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as SideChatCacheForkService from "../orchestration-v2/SideChatCacheForkService.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as WorkspaceProfileService from "../workspaceProfiles/WorkspaceProfileService.ts";
import * as ThreadCompactService from "./ThreadCompactService.ts";

interface RecordedSend {
  readonly threadId: ThreadId;
  readonly text: string;
}

function makeTestHarness(options: {
  readonly driver: string;
  readonly reflectionOutput?: { readonly hasNewInfo: boolean; readonly note?: string };
  readonly replyByThreadText?: (threadId: ThreadId, text: string) => string;
  readonly useCachePreservingFork?: boolean;
}) {
  const sent: Array<RecordedSend> = [];
  const dispatched: Array<{ readonly type: string; readonly payload: Record<string, unknown> }> =
    [];
  const cacheForkCalls: Array<CachePreservingForkInput> = [];
  const inheritedWorkspaceCalls: Array<{
    readonly sourceThreadId: ThreadId | null | undefined;
    readonly targetThreadId: ThreadId;
  }> = [];
  let runSeq = 0;

  const instanceId = ProviderInstanceId.make("provider-test");
  const shells = new Map<
    ThreadId,
    {
      readonly id: ThreadId;
      readonly projectId: ProjectId;
      readonly title: string;
      readonly providerInstanceId: ProviderInstanceId;
      readonly deletedAt: null;
    }
  >();

  const registerThread = (threadId: ThreadId, title: string) => {
    shells.set(threadId, {
      id: threadId,
      projectId: ProjectId.make("project:test"),
      title,
      providerInstanceId: instanceId,
      deletedAt: null,
    });
  };

  const runReplies = new Map<RunId, string>();
  const runOutputs = new Map<RunId, unknown>();

  const threadMgmt = {
    getThreadShell: (threadId: ThreadId) => Effect.succeed(shells.get(threadId) ?? null),
    dispatch: (command: Record<string, unknown>) =>
      Effect.sync(() => {
        dispatched.push({ type: String(command.type), payload: command });
        if (command.type === "thread.fork") {
          const targetId = command.targetThreadId as ThreadId;
          registerThread(targetId, String(command.title ?? "Forked thread"));
        }
        return {
          sequence: dispatched.length,
          storedEvents: [],
        };
      }),
    sendToThread: (input: {
      readonly threadId: ThreadId;
      readonly text: string;
      readonly outputSchema?: unknown;
    }) =>
      Effect.sync(() => {
        sent.push({ threadId: input.threadId, text: input.text });
        runSeq += 1;
        const id = RunId.make(`run:${runSeq}`);
        const reply = options.replyByThreadText?.(input.threadId, input.text) ?? "OK";
        runReplies.set(id, reply);
        if (input.outputSchema !== undefined && options.reflectionOutput !== undefined) {
          runOutputs.set(id, options.reflectionOutput);
        }
        return {
          run: {
            id,
            status: "completed" as const,
            activeAttemptId: null,
            ...(runOutputs.has(id) ? { output: { value: runOutputs.get(id) } } : {}),
          },
        };
      }),
    waitForThread: (input: { readonly runId: RunId }) =>
      Effect.succeed({
        run: {
          id: input.runId,
          status: "completed" as const,
          activeAttemptId: null,
          ...(runOutputs.has(input.runId)
            ? { output: { value: runOutputs.get(input.runId) } }
            : {}),
        },
      }),
    getThreadRecords: (
      _threadId: ThreadId,
      _tables: unknown,
      filter: { messageRunIds?: RunId[] },
    ) => {
      const runId = filter?.messageRunIds?.[0];
      const text = runId ? (runReplies.get(runId) ?? "") : "";
      return Effect.succeed({
        messages: text ? [{ id: "m1", role: "assistant", text, runId }] : [],
        turnItems: [],
        providerTurns: [],
      });
    },
  } as unknown as ThreadManagement.ThreadManagementService["Service"];

  const providerRegistry = {
    getProviders: Effect.succeed([
      {
        instanceId,
        driver: ProviderDriverKind.make(options.driver),
        status: "ready",
        enabled: true,
        models: [],
      } as unknown as ServerProvider,
    ]),
  } as unknown as ProviderRegistry.ProviderRegistry["Service"];

  const cacheForkLayer = options.useCachePreservingFork
    ? Layer.succeed(SideChatCacheForkService.SideChatCacheForkService, {
        forkPreservingCache: (input) =>
          Effect.sync(() => {
            cacheForkCalls.push(input);
            const targetThreadId = input.targetThreadId ?? ThreadId.make("thread:cache-forked");
            registerThread(targetThreadId, input.title ?? "Cache forked");
            return {
              sourceThreadId: input.threadId,
              targetThreadId,
              transferId: ContextTransferId.make(`transfer:${targetThreadId}`),
              forkKind: input.forkKind ?? "fork",
              driver: ProviderDriverKind.make(options.driver),
              strategy: "busy_native_direct" as const,
              sourceWasBusy: true,
              preferredAccount: null,
              yieldedRunId: null,
              resumedMainThread: false,
              continueSkippedReason: "not_yielded" as const,
              initialRunId: null,
            };
          }),
        dispatchMessage: (_cmd, inner) => inner(),
        dispatchMessageWithOutcome: () => Effect.die("unused"),
      })
    : Layer.empty;

  const workspaceProfilesLayer = Layer.succeed(WorkspaceProfileService.WorkspaceProfileService, {
    inheritThreadWorkspaces: (
      input: Parameters<
        WorkspaceProfileService.WorkspaceProfileService["Service"]["inheritThreadWorkspaces"]
      >[0],
    ) =>
      Effect.sync(() => {
        inheritedWorkspaceCalls.push({
          sourceThreadId: input.sourceThreadId,
          targetThreadId: input.targetThreadId,
        });
        return [];
      }),
  } as unknown as WorkspaceProfileService.WorkspaceProfileService["Service"]);

  const layer = ThreadCompactService.layer.pipe(
    Layer.provide(
      Layer.mergeAll(
        Layer.succeed(ThreadManagement.ThreadManagementService, threadMgmt),
        Layer.succeed(ProviderRegistry.ProviderRegistry, providerRegistry),
        cacheForkLayer,
        workspaceProfilesLayer,
        NodeCrypto.layer,
      ),
    ),
  );

  return { layer, sent, dispatched, cacheForkCalls, inheritedWorkspaceCalls, registerThread };
}

describe("ThreadCompactService", () => {
  it.effect(
    "uses native /compact <instructions> on Claude/Antigravity and guided+native on Codex",
    () =>
      Effect.gen(function* () {
        const claudeHarness = makeTestHarness({ driver: "claudeAgent" });
        const threadA = ThreadId.make("thread:claude-1");
        claudeHarness.registerThread(threadA, "Planning thread");

        const claudeRes = yield* Effect.flatMap(ThreadCompactService.ThreadCompactService, (svc) =>
          svc.compactThread({
            threadId: threadA,
            instructions: "Keep file paths and API invariants",
          }),
        ).pipe(Effect.provide(claudeHarness.layer));

        expect(claudeRes.strategy).toBe("native_with_instructions");
        expect(claudeHarness.sent).toEqual([
          { threadId: threadA, text: `${IDLE_COMPACTION_TEXT} Keep file paths and API invariants` },
        ]);

        const codexHarness = makeTestHarness({ driver: "codex" });
        const threadB = ThreadId.make("thread:codex-1");
        codexHarness.registerThread(threadB, "Codex thread");

        const codexRes = yield* Effect.flatMap(ThreadCompactService.ThreadCompactService, (svc) =>
          svc.compactThread({
            threadId: threadB,
            instructions: "Preserve architecture notes",
          }),
        ).pipe(Effect.provide(codexHarness.layer));

        expect(codexRes.strategy).toBe("guided_then_native");
        expect(codexHarness.sent).toHaveLength(2);
        expect(codexHarness.sent[0]?.text).toContain("Preserve architecture notes");
        expect(codexHarness.sent[1]?.text).toBe(IDLE_COMPACTION_TEXT);
      }),
  );

  it.effect(
    "forkWithHandoff asks source to list preserved items, forks, compacts, and sends role prelude",
    () =>
      Effect.gen(function* () {
        const harness = makeTestHarness({
          driver: "antigravity",
          replyByThreadText: (_threadId, text) =>
            text.includes("Write a concise bullet list")
              ? "- Keep packages/contracts/src/agentCity.ts\n- Keep SQLite schema"
              : "OK",
        });
        const sourceThread = ThreadId.make("thread:plan-1");
        harness.registerThread(sourceThread, "Auth refactor plan");

        const result = yield* Effect.flatMap(ThreadCompactService.ThreadCompactService, (svc) =>
          svc.forkWithHandoff({
            sourceThreadId: sourceThread,
            role: "implementation",
            sourceRole: "planning",
            compact: true,
            askSourceToListPreserved: true,
            message: "Start implementing step 1.",
          }),
        ).pipe(Effect.provide(harness.layer));

        expect(result.compacted).toBe(true);
        expect(result.targetThreadId).not.toBe(sourceThread);
        expect(harness.sent[0]?.threadId).toBe(sourceThread);
        expect(harness.sent[1]?.threadId).toBe(result.targetThreadId);
        expect(harness.sent[1]?.text).toContain("Keep packages/contracts/src/agentCity.ts");
        expect(harness.sent[2]?.threadId).toBe(result.targetThreadId);
        expect(harness.sent[2]?.text).toContain("You just got forked.");
        expect(harness.sent[2]?.text).toContain("Start implementing step 1.");
      }),
  );

  it.effect("runForkLoop leaves base thread completely untouched when hasNewInfo is false", () =>
    Effect.gen(function* () {
      const harness = makeTestHarness({
        driver: "antigravity",
        reflectionOutput: { hasNewInfo: false },
        replyByThreadText: () => "Checked status: no changes needed.",
      });
      const baseThread = ThreadId.make("thread:loop-base-1");
      harness.registerThread(baseThread, "Recurrent Monitor");

      const result = yield* Effect.flatMap(ThreadCompactService.ThreadCompactService, (svc) =>
        svc.runForkLoop({
          baseThreadId: baseThread,
          taskPrompt: "Check CI status and fix any failure.",
        }),
      ).pipe(Effect.provide(harness.layer));

      expect(result.hasNewInfo).toBe(false);
      expect(result.appendedNote).toBeNull();
      // Crucial invariant: zero messages were ever dispatched to baseThread!
      expect(harness.sent.filter((s) => s.threadId === baseThread)).toHaveLength(0);
      expect(harness.sent.filter((s) => s.threadId === result.forkThreadId)).toHaveLength(2);
      // Implicit job fork is created as a subagent (never sideChat/fork), then settled (never archived).
      expect(
        harness.dispatched.find((entry) => entry.type === "thread.fork")?.payload,
      ).toMatchObject({
        sourceThreadId: baseThread,
        targetThreadId: result.forkThreadId,
        asSubagent: true,
      });
      expect(
        harness.dispatched.find((entry) => entry.type === "thread.fork")?.payload.sideChat,
      ).toBeUndefined();
      expect(
        harness.dispatched.filter(
          (entry) =>
            entry.type === "thread.settle" && entry.payload.threadId === result.forkThreadId,
        ),
      ).toHaveLength(1);
      expect(
        harness.dispatched.some(
          (entry) =>
            entry.type === "thread.archive" && entry.payload.threadId === result.forkThreadId,
        ),
      ).toBe(false);
    }),
  );

  it.effect(
    "runForkLoop appends concise durable note to pre-fork base when hasNewInfo is true",
    () =>
      Effect.gen(function* () {
        const harness = makeTestHarness({
          driver: "antigravity",
          reflectionOutput: {
            hasNewInfo: true,
            note: "Staging API now requires header X-Tenant-Id on health checks.",
          },
          replyByThreadText: () => "Discovered new header requirement.",
        });
        const baseThread = ThreadId.make("thread:loop-base-2");
        harness.registerThread(baseThread, "Recurrent Monitor");

        const result = yield* Effect.flatMap(ThreadCompactService.ThreadCompactService, (svc) =>
          svc.runForkLoop({
            baseThreadId: baseThread,
            taskPrompt: "Check staging health.",
          }),
        ).pipe(Effect.provide(harness.layer));

        expect(result.hasNewInfo).toBe(true);
        expect(result.appendedNote).toBe(
          "Staging API now requires header X-Tenant-Id on health checks.",
        );
        const baseMessages = harness.sent.filter((s) => s.threadId === baseThread);
        expect(baseMessages).toHaveLength(1);
        expect(baseMessages[0]?.text).toContain("X-Tenant-Id");
        expect(
          harness.dispatched.filter(
            (entry) =>
              entry.type === "thread.settle" && entry.payload.threadId === result.forkThreadId,
          ),
        ).toHaveLength(1);
        expect(
          harness.dispatched.some(
            (entry) =>
              entry.type === "thread.archive" && entry.payload.threadId === result.forkThreadId,
          ),
        ).toBe(false);
      }),
  );

  it.effect(
    "forwards busyForkStrategy and busyForkPolicy from forkWithHandoff and runForkLoop into CachePreservingForkService",
    () =>
      Effect.gen(function* () {
        const harness = makeTestHarness({
          driver: "claudeAgent",
          useCachePreservingFork: true,
          reflectionOutput: { hasNewInfo: false },
          replyByThreadText: () => "Done.",
        });
        const sourceThread = ThreadId.make("thread:busy-claude-source");
        harness.registerThread(sourceThread, "Busy Claude Thread");

        yield* Effect.flatMap(ThreadCompactService.ThreadCompactService, (svc) =>
          Effect.gen(function* () {
            yield* svc.forkWithHandoff({
              sourceThreadId: sourceThread,
              role: "reviewer",
              busyForkStrategy: "yield_current_turn",
              busyForkPolicy: { maxNewTokensForDirectFork: 2_500 },
              message: "Review active work at T = now.",
            });

            yield* svc.runForkLoop({
              baseThreadId: sourceThread,
              taskPrompt: "Check CI status without interrupting main.",
              busyForkStrategy: "last_completed_turn",
              busyForkPolicy: { maxActiveTurnAgeMsForDirectFork: 600_000 },
            });
          }),
        ).pipe(Effect.provide(harness.layer));

        expect(harness.cacheForkCalls).toHaveLength(2);
        expect(harness.cacheForkCalls[0]).toMatchObject({
          threadId: sourceThread,
          forkKind: "fork",
          busyForkStrategy: "yield_current_turn",
          busyForkPolicy: { maxNewTokensForDirectFork: 2_500 },
        });
        expect(harness.cacheForkCalls[1]).toMatchObject({
          threadId: sourceThread,
          forkKind: "compact_loop",
          asSubagent: true,
          busyForkStrategy: "last_completed_turn",
          busyForkPolicy: { maxActiveTurnAgeMsForDirectFork: 600_000 },
        });
        expect(harness.cacheForkCalls[1]?.sideChat).toBeUndefined();
      }),
  );

  it.effect(
    "inherits workspace affinity only for listed forkWithHandoff calls and never for sideChat forks or runForkLoop",
    () =>
      Effect.gen(function* () {
        const harness = makeTestHarness({
          driver: "antigravity",
          reflectionOutput: { hasNewInfo: false },
          replyByThreadText: () => "Done.",
        });
        const sourceThread = ThreadId.make("thread:compact-ws-source");
        harness.registerThread(sourceThread, "Source Thread");

        const listed = yield* Effect.flatMap(ThreadCompactService.ThreadCompactService, (svc) =>
          svc.forkWithHandoff({
            sourceThreadId: sourceThread,
            role: "implementation",
          }),
        ).pipe(Effect.provide(harness.layer));

        yield* Effect.flatMap(ThreadCompactService.ThreadCompactService, (svc) =>
          svc.forkWithHandoff({
            sourceThreadId: sourceThread,
            sideChat: true,
          }),
        ).pipe(Effect.provide(harness.layer));

        yield* Effect.flatMap(ThreadCompactService.ThreadCompactService, (svc) =>
          svc.runForkLoop({
            baseThreadId: sourceThread,
            taskPrompt: "Check CI.",
          }),
        ).pipe(Effect.provide(harness.layer));

        expect(harness.inheritedWorkspaceCalls).toEqual([
          { sourceThreadId: sourceThread, targetThreadId: listed.targetThreadId },
        ]);
      }),
  );
});
