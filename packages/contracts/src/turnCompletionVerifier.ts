import * as Schema from "effect/Schema";

import {
  NonNegativeInt,
  PlanId,
  PositiveInt,
  RunId,
  ThreadId,
  TrimmedNonEmptyString,
} from "./baseSchemas.ts";

export const TURN_COMPLETION_VERIFIER_DONE_TOOL = "t3_verifier_done";
export const TURN_COMPLETION_VERIFIER_TASK_LIST_TOOL = "t3_verifier_update_task_list";
export const TURN_COMPLETION_VERIFIER_MESSAGE_PARENT_TOOL = "t3_verifier_message_parent";

export const TURN_COMPLETION_VERIFIER_TOOL_NAMES = [
  TURN_COMPLETION_VERIFIER_DONE_TOOL,
  TURN_COMPLETION_VERIFIER_TASK_LIST_TOOL,
  TURN_COMPLETION_VERIFIER_MESSAGE_PARENT_TOOL,
] as const;

export const TURN_COMPLETION_VERIFIER_TOOL_NAME_SET: ReadonlySet<string> = new Set(
  TURN_COMPLETION_VERIFIER_TOOL_NAMES,
);

export const TURN_COMPLETION_VERIFIER_THREAD_ID_PREFIX = "t3-verifier:";

export {
  ANTIGRAVITY_RELAY_PIN_ACCOUNT_ENV,
  buildCliproxyPinHeaders,
  CLIPROXY_AUTH_ID_HEADER,
  CLIPROXY_PARENT_SESSION_ID_HEADER,
  CLIPROXY_PIN_ACCOUNT_HEADER,
  CLIPROXY_PREFERRED_ACCOUNT_HEADER,
  readCliproxyAuthIdFromHeaders,
  sanitizeCliproxyPinAccount,
  sanitizeCliproxySessionId,
} from "./cliproxyAccountAffinity.ts";

export const TURN_COMPLETION_VERIFIER_ENABLED_ENV = "T3CODE_TURN_COMPLETION_VERIFIER_ENABLED";
export const TURN_COMPLETION_VERIFIER_MAX_FOLLOWUPS_ENV =
  "T3CODE_TURN_COMPLETION_VERIFIER_MAX_FOLLOWUPS";
export const TURN_COMPLETION_VERIFIER_MAX_CONTINUATIONS_ENV =
  "T3CODE_TURN_COMPLETION_VERIFIER_MAX_CONTINUATIONS";

export function isTurnCompletionVerifierThreadId(threadId: string): boolean {
  return threadId.startsWith(TURN_COMPLETION_VERIFIER_THREAD_ID_PREFIX);
}

export interface TurnCompletionVerifierPromptToolNames {
  readonly doneTool?: string;
  readonly taskListTool?: string;
  readonly messageParentTool?: string;
}

export function buildTurnCompletionVerifierInitialPrompt(
  tools: TurnCompletionVerifierPromptToolNames = {},
): string {
  const doneTool = tools.doneTool ?? TURN_COMPLETION_VERIFIER_DONE_TOOL;
  const taskListTool = tools.taskListTool ?? TURN_COMPLETION_VERIFIER_TASK_LIST_TOOL;
  const messageParentTool = tools.messageParentTool ?? TURN_COMPLETION_VERIFIER_MESSAGE_PARENT_TOOL;
  return (
    "In most cases the user expects you to finish all outstanding work, and most questions, side tasks, or other distractions do not justify ending your turn while the main work is unfinished, if you forgot spawn a t3 subthread to reread your own transcript. Make sure you adhere to work ethic. If you judge that there really is no work left and there is also no work implied by previous user messages, said whether the user doesn't just want to answer your question but actually do some work via polite formulation, only then call " +
    doneTool +
    ", otherwise, please call " +
    taskListTool +
    " to update the task list and then " +
    messageParentTool +
    " to write a message to your past self about the outstanding work (do not include any content of this message or your action just the open tasks details that are not documented via the task list as well as what caused the mistake to end the turn prematurely, be as brief as possible, avoid any hard language like must/required/obliged ."
  );
}

export function buildTurnCompletionVerifierReminderPrompt(input: {
  readonly taskListUpdated: boolean;
  readonly tools?: TurnCompletionVerifierPromptToolNames;
}): string {
  const doneTool = input.tools?.doneTool ?? TURN_COMPLETION_VERIFIER_DONE_TOOL;
  const taskListTool = input.tools?.taskListTool ?? TURN_COMPLETION_VERIFIER_TASK_LIST_TOOL;
  const messageParentTool =
    input.tools?.messageParentTool ?? TURN_COMPLETION_VERIFIER_MESSAGE_PARENT_TOOL;
  if (input.taskListUpdated) {
    return `You updated the task list via ${taskListTool}. Call ${messageParentTool} now with a brief note to your past self covering only open task details not in the task list and what caused the premature turn end, or call ${doneTool} if nothing remains.`;
  }
  return `Complete the verification now: call ${doneTool} if no work remains or is implied, or call ${taskListTool} followed by ${messageParentTool} with a brief continuation note for your past self.`;
}

export const TurnCompletionVerifierConfig = Schema.Struct({
  enabled: Schema.Boolean,
  maxFollowUps: NonNegativeInt,
  maxContinuationsPerUserTurn: PositiveInt,
});
export type TurnCompletionVerifierConfig = typeof TurnCompletionVerifierConfig.Type;

export const DEFAULT_TURN_COMPLETION_VERIFIER_CONFIG: TurnCompletionVerifierConfig = {
  enabled: false,
  maxFollowUps: 2,
  maxContinuationsPerUserTurn: 5,
};

export const TurnCompletionVerifierTaskStepInput = Schema.Struct({
  id: Schema.optional(TrimmedNonEmptyString),
  text: TrimmedNonEmptyString,
  status: Schema.Literals(["pending", "running", "completed"]),
});
export type TurnCompletionVerifierTaskStepInput = typeof TurnCompletionVerifierTaskStepInput.Type;

export const TurnCompletionVerifierDoneInput = Schema.Struct({
  summary: Schema.optional(TrimmedNonEmptyString),
});
export type TurnCompletionVerifierDoneInput = typeof TurnCompletionVerifierDoneInput.Type;

export const TurnCompletionVerifierDoneResult = Schema.Struct({
  status: Schema.Literals(["done", "already_resolved"]),
  parentThreadId: ThreadId,
  verifierThreadId: ThreadId,
});
export type TurnCompletionVerifierDoneResult = typeof TurnCompletionVerifierDoneResult.Type;

export const TurnCompletionVerifierUpdateTaskListInput = Schema.Struct({
  steps: Schema.Array(TurnCompletionVerifierTaskStepInput).check(Schema.isMinLength(1)),
  explanation: Schema.optional(Schema.String),
});
export type TurnCompletionVerifierUpdateTaskListInput =
  typeof TurnCompletionVerifierUpdateTaskListInput.Type;

export const TurnCompletionVerifierUpdateTaskListResult = Schema.Struct({
  status: Schema.Literal("updated"),
  parentThreadId: ThreadId,
  planId: PlanId,
  stepCount: PositiveInt,
});
export type TurnCompletionVerifierUpdateTaskListResult =
  typeof TurnCompletionVerifierUpdateTaskListResult.Type;

export const TurnCompletionVerifierMessageParentInput = Schema.Struct({
  message: TrimmedNonEmptyString,
});
export type TurnCompletionVerifierMessageParentInput =
  typeof TurnCompletionVerifierMessageParentInput.Type;

export const TurnCompletionVerifierMessageParentResult = Schema.Struct({
  status: Schema.Literals(["sent", "already_sent", "superseded"]),
  parentThreadId: ThreadId,
  parentRunId: Schema.NullOr(RunId),
});
export type TurnCompletionVerifierMessageParentResult =
  typeof TurnCompletionVerifierMessageParentResult.Type;
