// oxlint-disable-next-line effecttsgo/node-builtin-import -- Pure CSPRNG delay sampler outside an Effect runtime.
import * as NodeCrypto from "node:crypto";
import {
  ORCHESTRATION_V2_WORKSPACE_PREPARATION_FAILURE_CODE,
  type OrchestrationV2ProviderFailure,
  type OrchestrationV2ProviderFailureClass,
  type OrchestrationV2Run,
  WORKSPACE_MISSING_ERROR_CODE,
} from "@t3tools/contracts/orchestrationV2";
import { isRequestTooLargeFailureText } from "@t3tools/provider-core/server/failure";
import {
  CHATGPT_USAGE_LIMIT_CODE,
  CHATGPT_WORKSPACE_USAGE_LIMIT_CODE,
} from "@t3tools/shared/usageLimits";

export const PROVIDER_ERROR_RETRY_MIN_MICROS = 20_000_000;
export const PROVIDER_ERROR_RETRY_MAX_MICROS = 40_000_000;
export const PROVIDER_ERROR_RETRY_STEP_MICROS = 100;
export const PROVIDER_ERROR_RETRY_STEP_COUNT =
  (PROVIDER_ERROR_RETRY_MAX_MICROS - PROVIDER_ERROR_RETRY_MIN_MICROS) /
    PROVIDER_ERROR_RETRY_STEP_MICROS +
  1;
export const PROVIDER_ERROR_RETRY_MAX_OVERDUE_MS = 5 * 60_000;
export const PROVIDER_ERROR_RETRY_PROMPT = "Continue where you left off.";
export const PROVIDER_ERROR_RETRY_DETACH_REASON =
  "Restarting provider session after transient error.";

const QUALIFYING_FAILURE_CLASSES: ReadonlySet<OrchestrationV2ProviderFailureClass> = new Set([
  "provider_error",
  "transport_error",
  "unknown",
]);

const NON_TRANSIENT_FAILURE_CODES: ReadonlySet<string> = new Set([
  WORKSPACE_MISSING_ERROR_CODE,
  ORCHESTRATION_V2_WORKSPACE_PREPARATION_FAILURE_CODE,
  CHATGPT_USAGE_LIMIT_CODE,
  CHATGPT_WORKSPACE_USAGE_LIMIT_CODE,
]);

const CONTEXT_LENGTH_CODE_PATTERN =
  /\b(?:context_length_exceeded|context_window_exceeded|max_tokens_exceeded|prompt_too_long|request_too_large|payload_too_large)\b/iu;

const CONTEXT_LENGTH_MESSAGE_PATTERN =
  /\b(?:maximum context length|context window (?:exceeded|full|limit)|prompt is too long|input is too long|request is too large|too many tokens)\b/iu;

const MODEL_OR_CREDENTIAL_INELIGIBLE_CODE_PATTERN =
  /\b(?:model_not_supported(?:_by_plan)?|no_eligible_credentials|unverified_credentials|all_disabled)\b/iu;

const MODEL_OR_CREDENTIAL_INELIGIBLE_MESSAGE_PATTERN =
  /\b(?:model(?: ['"`][^'"`]+['"`])? is not supported|not supported by (?:your )?plan|no eligible credentials)\b/iu;

export function sampleProviderErrorRetryDelayMicros(
  randomIntFn: (min: number, max: number) => number = NodeCrypto.randomInt,
): number {
  const step = randomIntFn(0, PROVIDER_ERROR_RETRY_STEP_COUNT);
  if (!Number.isInteger(step) || step < 0 || step >= PROVIDER_ERROR_RETRY_STEP_COUNT) {
    throw new RangeError(
      `Provider error retry random step ${String(step)} out of range [0, ${PROVIDER_ERROR_RETRY_STEP_COUNT - 1}]`,
    );
  }
  return PROVIDER_ERROR_RETRY_MIN_MICROS + step * PROVIDER_ERROR_RETRY_STEP_MICROS;
}

export function isQualifyingProviderErrorFailure(
  failure: OrchestrationV2ProviderFailure | null | undefined,
): boolean {
  if (failure == null) return false;
  if (!QUALIFYING_FAILURE_CLASSES.has(failure.class)) return false;
  if (failure.verificationUrl !== undefined) return false;
  if (failure.code != null) {
    if (NON_TRANSIENT_FAILURE_CODES.has(failure.code)) return false;
    if (CONTEXT_LENGTH_CODE_PATTERN.test(failure.code)) return false;
    if (MODEL_OR_CREDENTIAL_INELIGIBLE_CODE_PATTERN.test(failure.code)) return false;
  }
  if (isRequestTooLargeFailureText(failure.message)) return false;
  if (CONTEXT_LENGTH_MESSAGE_PATTERN.test(failure.message)) return false;
  if (MODEL_OR_CREDENTIAL_INELIGIBLE_MESSAGE_PATTERN.test(failure.message)) return false;
  return true;
}

export function hasNewerNonCancelledRun(
  runs: ReadonlyArray<OrchestrationV2Run>,
  run: Pick<OrchestrationV2Run, "id" | "ordinal">,
): boolean {
  return runs.some(
    (other) =>
      other.id !== run.id &&
      other.ordinal > run.ordinal &&
      !(other.status === "cancelled" && other.startedAt === null),
  );
}
