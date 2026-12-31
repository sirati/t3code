import * as Schema from "effect/Schema";

import { PositiveInt, RunId, ThreadId, TrimmedNonEmptyString } from "./baseSchemas.ts";
import {
  OrchestratorMcpClientRequestId,
  OrchestratorMcpModelSelection,
} from "./orchestratorMcp.ts";
import { ProviderInteractionMode } from "./providerPolicy.ts";

export const SELF_FORK_TOOL_NAME = "t3_thread_fork_self";

export const SELF_FORK_MAX_PENDING_PER_RUN = 5;
export const SELF_FORK_FORK_PROMPT_MAX_LENGTH = 16_000;
export const SELF_FORK_PARENT_CONTINUE_PROMPT_MAX_LENGTH = 4_000;
export const SELF_FORK_TITLE_MAX_LENGTH = 200;
export const SELF_FORK_DEFAULT_TITLE_SNIPPET_LENGTH = 72;

export const SELF_FORK_DEFAULT_PARENT_CONTINUE_PROMPT = "Continue.";

export const SELF_FORK_PENDING_MESSAGE =
  "Fork request has been noticed. Please end your turn now. You will be forked and automatically resumed on both branches.";

export const SELF_FORK_PENDING_NO_RESUME_MESSAGE =
  "Fork request has been noticed. Please end your turn now. The forked branch will be created and started automatically; this thread will not be auto-resumed.";

export const SelfForkRequestId = TrimmedNonEmptyString.pipe(Schema.brand("SelfForkRequestId"));
export type SelfForkRequestId = typeof SelfForkRequestId.Type;

export const SelfForkMode = Schema.Literals(["after_turn", "immediate_from_last_completed"]);
export type SelfForkMode = typeof SelfForkMode.Type;

export const SelfForkDeferralReason = Schema.Literals([
  "provider_cannot_fork_while_running",
  "no_prior_stable_run",
  "no_native_turn_boundary",
  "weak_native_thread",
]);
export type SelfForkDeferralReason = typeof SelfForkDeferralReason.Type;

export const SelfForkToolInput = Schema.Struct({
  forkPrompt: TrimmedNonEmptyString.check(
    Schema.isMaxLength(SELF_FORK_FORK_PROMPT_MAX_LENGTH),
  ).annotate({
    description: "Initial prompt sent to the newly forked thread once created.",
  }),
  parentContinuePrompt: Schema.optional(
    TrimmedNonEmptyString.check(
      Schema.isMaxLength(SELF_FORK_PARENT_CONTINUE_PROMPT_MAX_LENGTH),
    ).annotate({
      description:
        "Prompt used to automatically resume this parent thread after the fork completes in after_turn mode. Default: 'Continue.'.",
    }),
  ),
  title: Schema.optional(
    TrimmedNonEmptyString.check(Schema.isMaxLength(SELF_FORK_TITLE_MAX_LENGTH)).annotate({
      description: "Optional title for the forked thread.",
    }),
  ),
  mode: Schema.optional(
    SelfForkMode.annotate({
      description:
        "Default 'after_turn': queues fork until this turn ends so all harnesses preserve current-turn work and prompt cache. 'immediate_from_last_completed': forks immediately from the last completed turn only when natively supported mid-turn, else defers to 'after_turn'.",
    }),
  ),
  clientRequestId: Schema.optional(OrchestratorMcpClientRequestId),
  autoResumeParent: Schema.optional(
    Schema.Boolean.annotate({
      description:
        "Default true. Set false to hand off to the forked branch without automatically resuming this parent thread.",
    }),
  ),
  modelSelection: Schema.optional(
    OrchestratorMcpModelSelection.annotate({
      description:
        "Optional model selection for the forked branch. Omit to keep this thread's provider and model for prompt cache hits.",
    }),
  ),
  interactionMode: Schema.optional(
    ProviderInteractionMode.annotate({
      description:
        "Optional interaction mode for the forked branch. Cannot exceed this thread's interaction mode.",
    }),
  ),
});
export type SelfForkToolInput = typeof SelfForkToolInput.Type;

export const SelfForkPendingTurnEndResult = Schema.Struct({
  status: Schema.Literal("pending_turn_end"),
  forkRequestId: SelfForkRequestId,
  sourceThreadId: ThreadId,
  sourceRunId: RunId,
  pendingCount: PositiveInt,
  autoResumeParent: Schema.Boolean,
  deferredFromMode: Schema.optional(Schema.Literal("immediate_from_last_completed")),
  deferredReason: Schema.optional(SelfForkDeferralReason),
  note: Schema.optional(Schema.String),
  message: Schema.String,
});
export type SelfForkPendingTurnEndResult = typeof SelfForkPendingTurnEndResult.Type;

export const SelfForkForkedResult = Schema.Struct({
  status: Schema.Literal("forked"),
  forkRequestId: SelfForkRequestId,
  sourceThreadId: ThreadId,
  sourceRunId: RunId,
  targetThreadId: ThreadId,
  targetRunId: Schema.NullOr(RunId),
  title: Schema.String,
  link: Schema.optional(Schema.String),
  preferredAccount: Schema.optional(Schema.NullOr(Schema.String)),
  message: Schema.String,
});
export type SelfForkForkedResult = typeof SelfForkForkedResult.Type;

export const SelfForkToolResult = Schema.Union([
  SelfForkPendingTurnEndResult,
  SelfForkForkedResult,
]);
export type SelfForkToolResult = typeof SelfForkToolResult.Type;

function firstNonEmptyLine(value: string | undefined): string | undefined {
  return value
    ?.split(/[\r\n\u2028\u2029]/)
    .find((line) => line.trim().length > 0)
    ?.trim();
}

function truncateCodePoints(value: string, maxLength: number, suffix = ""): string {
  const chars = Array.from(value);
  if (chars.length <= maxLength) return value;
  const keep = Math.max(1, maxLength - Array.from(suffix).length);
  return `${chars.slice(0, keep).join("").trimEnd()}${suffix}`;
}

export function deriveSelfForkTitle(
  title: string | undefined,
  forkPrompt: string,
  sourceTitle: string,
): string {
  const explicit = firstNonEmptyLine(title);
  if (explicit !== undefined) {
    return truncateCodePoints(explicit, SELF_FORK_TITLE_MAX_LENGTH);
  }
  const promptLine = firstNonEmptyLine(forkPrompt)?.replace(/\s+/g, " ").trim();
  if (promptLine !== undefined && promptLine.length > 0) {
    return truncateCodePoints(promptLine, SELF_FORK_DEFAULT_TITLE_SNIPPET_LENGTH, "…");
  }
  const baseSource = firstNonEmptyLine(sourceTitle) ?? "Thread";
  return truncateCodePoints(`${baseSource} fork`, SELF_FORK_TITLE_MAX_LENGTH);
}

export interface SelfForkResumeBranchOutcome {
  readonly targetThreadId: ThreadId;
  readonly title: string;
  readonly link?: string | undefined;
  readonly targetRunId: RunId | null;
  readonly error?: string | undefined;
}

function formatForkBranchReference(branch: SelfForkResumeBranchOutcome): string {
  if (branch.link !== undefined) {
    return `${branch.link} (\`${branch.targetThreadId}\`)`;
  }
  return `"${branch.title}" (\`${branch.targetThreadId}\`)`;
}

export function buildSelfForkParentResumeMessage(input: {
  readonly parentContinuePrompt?: string | undefined;
  readonly forks: ReadonlyArray<SelfForkResumeBranchOutcome>;
}): string {
  const base = input.parentContinuePrompt?.trim() || SELF_FORK_DEFAULT_PARENT_CONTINUE_PROMPT;
  const succeeded = input.forks.filter((fork) => fork.error === undefined);
  const failed = input.forks.filter((fork) => fork.error !== undefined);

  if (succeeded.length === 1 && failed.length === 0) {
    return `${base}\n\nSelf-fork completed: created and started fork branch ${formatForkBranchReference(succeeded[0]!)}.`;
  }

  const lines: Array<string> = [];
  if (succeeded.length > 0) {
    lines.push(
      `Self-fork completed: created and started ${succeeded.length} fork ${succeeded.length === 1 ? "branch" : "branches"}:`,
    );
    for (const fork of succeeded) {
      lines.push(`- ${formatForkBranchReference(fork)}`);
    }
  }
  if (failed.length > 0) {
    lines.push(
      succeeded.length === 0
        ? "Self-fork failed before creating a fork branch:"
        : "Some requested self-forks failed:",
    );
    for (const fork of failed) {
      lines.push(`- "${fork.title}": ${fork.error}`);
    }
  }

  return lines.length === 0 ? base : `${base}\n\n${lines.join("\n")}`;
}
