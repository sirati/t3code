// Durable workflow DSL helpers for thread forking, on-demand compaction,
// context-preserving recurrent fork loops, and postbox-triaged messaging.
import type { BusyForkPolicy, BusyForkStrategy } from "@t3tools/contracts/forkCacheMonitor";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

import { type InRun, step } from "./workflow.ts";
import { type AgentModel, WorkflowAgentError, WorkflowAgents } from "./WorkflowAgents.ts";
import type { AgentThread } from "./workflowAgent.ts";

const ForkStepResult = Schema.Struct({
  threadId: Schema.String,
  compacted: Schema.Boolean,
  turnId: Schema.optional(Schema.String),
});

const CompactStepResult = Schema.Struct({
  threadId: Schema.String,
  compacted: Schema.Boolean,
  strategy: Schema.String,
});

const ForkLoopStepResult = Schema.Struct({
  baseThreadId: Schema.String,
  forkThreadId: Schema.String,
  taskReply: Schema.String,
  hasNewInfo: Schema.Boolean,
  appendedNote: Schema.NullOr(Schema.String),
});

const PostboxStepResult = Schema.Struct({
  messageId: Schema.String,
  delivered: Schema.Boolean,
  triageAction: Schema.NullOr(Schema.String),
  triageSummary: Schema.NullOr(Schema.String),
});

export interface ForkStepOptions {
  readonly from: AgentThread | string;
  readonly title?: string;
  readonly role?: string;
  readonly sourceRole?: string;
  readonly prelude?: string;
  readonly brief?: string;
  readonly compact?:
    | boolean
    | {
        readonly instructions?: string;
        readonly askSourceToListPreserved?: boolean;
      };
  readonly sideChat?: boolean;
  readonly model?: AgentModel;
  readonly busyForkStrategy?: BusyForkStrategy;
  readonly busyForkPolicy?: Partial<BusyForkPolicy>;
}

/**
 * Forks an existing workflow thread into a new thread with an optional role handoff
 * prelude and optional immediate compaction (with custom preservation instructions).
 */
export const fork = Effect.fn("workflow.fork")(function* (
  name: string,
  options: ForkStepOptions,
): Effect.fn.Return<{ readonly thread: AgentThread; readonly compacted: boolean }, never, InRun> {
  const agents = yield* WorkflowAgents;
  const result = yield* step(
    name,
    { returns: ForkStepResult },
    Effect.gen(function* () {
      if (agents.fork === undefined) {
        return yield* new WorkflowAgentError({
          reason: "This workflow runtime does not support thread forking.",
        });
      }
      const sourceThreadId =
        typeof options.from === "string" ? options.from : options.from.threadId;
      const compactConfig =
        typeof options.compact === "object"
          ? {
              compact: true,
              compactInstructions: options.compact.instructions,
              askSourceToListPreserved: options.compact.askSourceToListPreserved,
            }
          : { compact: options.compact === true };

      return yield* agents.fork({
        sourceThreadId,
        title: options.title,
        role: options.role,
        sourceRole: options.sourceRole,
        prelude: options.prelude,
        message: options.brief,
        ...compactConfig,
        sideChat: options.sideChat,
        model: options.model,
        busyForkStrategy: options.busyForkStrategy,
        busyForkPolicy: options.busyForkPolicy,
      });
    }),
  );
  return {
    thread: { threadId: result.threadId },
    compacted: result.compacted,
  };
});

export interface CompactStepOptions {
  readonly thread: AgentThread | string;
  readonly instructions?: string;
}

/** Compacts a thread on demand, optionally guided by custom preservation instructions. */
export const compact = Effect.fn("workflow.compact")(function* (
  name: string,
  options: CompactStepOptions,
): Effect.fn.Return<typeof CompactStepResult.Type, never, InRun> {
  const agents = yield* WorkflowAgents;
  return yield* step(
    name,
    { returns: CompactStepResult },
    Effect.gen(function* () {
      if (agents.compact === undefined) {
        return yield* new WorkflowAgentError({
          reason: "This workflow runtime does not support on-demand compaction.",
        });
      }
      const threadId =
        typeof options.thread === "string" ? options.thread : options.thread.threadId;
      return yield* agents.compact({
        threadId,
        instructions: options.instructions,
      });
    }),
  );
});

export interface ForkLoopStepOptions {
  readonly baseThread: AgentThread | string;
  readonly brief: string;
  readonly reflectionPrompt?: string;
  readonly title?: string;
  readonly model?: AgentModel;
  readonly busyForkStrategy?: BusyForkStrategy;
  readonly busyForkPolicy?: Partial<BusyForkPolicy>;
}

/**
 * Runs a recurrent task by forking `baseThread`, executing `brief` in the fork,
 * asking for genuinely new durable learnings (forbidding action diaries), and
 * appending a note to `baseThread` ONLY when new durable information was found.
 */
export const forkLoop = Effect.fn("workflow.forkLoop")(function* (
  name: string,
  options: ForkLoopStepOptions,
): Effect.fn.Return<typeof ForkLoopStepResult.Type, never, InRun> {
  const agents = yield* WorkflowAgents;
  return yield* step(
    name,
    { returns: ForkLoopStepResult },
    Effect.gen(function* () {
      if (agents.forkLoop === undefined) {
        return yield* new WorkflowAgentError({
          reason: "This workflow runtime does not support recurrent fork loops.",
        });
      }
      const baseThreadId =
        typeof options.baseThread === "string" ? options.baseThread : options.baseThread.threadId;
      return yield* agents.forkLoop({
        baseThreadId,
        taskPrompt: options.brief,
        reflectionPrompt: options.reflectionPrompt,
        title: options.title,
        model: options.model,
        busyForkStrategy: options.busyForkStrategy,
        busyForkPolicy: options.busyForkPolicy,
      });
    }),
  );
});

export interface PostboxStepOptions {
  readonly to: AgentThread | string;
  readonly from?: AgentThread | string;
  readonly postboxId?: string;
  readonly subject?: string;
  readonly body: string;
  readonly bypassTriage?: boolean;
  readonly busyForkStrategy?: BusyForkStrategy;
  readonly busyForkPolicy?: Partial<BusyForkPolicy>;
}

/**
 * Routes a message through a recipient's Postbox triage agent so incoming mail is
 * evaluated in a read-only fork (forward, trim, escalate, redirect, or withhold)
 * with a mandatory compact summary and UUID reference to fetch the original on demand.
 */
export const postbox = Effect.fn("workflow.postbox")(function* (
  name: string,
  options: PostboxStepOptions,
): Effect.fn.Return<typeof PostboxStepResult.Type, never, InRun> {
  const agents = yield* WorkflowAgents;
  return yield* step(
    name,
    { returns: PostboxStepResult },
    Effect.gen(function* () {
      if (agents.postbox === undefined) {
        return yield* new WorkflowAgentError({
          reason: "This workflow runtime does not support postbox messaging.",
        });
      }
      const toThreadId = typeof options.to === "string" ? options.to : options.to.threadId;
      const fromThreadId =
        options.from === undefined
          ? undefined
          : typeof options.from === "string"
            ? options.from
            : options.from.threadId;
      return yield* agents.postbox({
        toThreadId,
        fromThreadId,
        postboxId: options.postboxId,
        subject: options.subject,
        body: options.body,
        bypassTriage: options.bypassTriage,
        busyForkStrategy: options.busyForkStrategy,
        busyForkPolicy: options.busyForkPolicy,
      });
    }),
  );
});
