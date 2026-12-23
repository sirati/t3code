import { makeProviderFailure } from "@t3tools/provider-core/server/failure";
import * as Cause from "effect/Cause";
import type * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import { AcpProcessExitedError, AcpRequestError, AcpTransportError } from "effect-acp/errors";

import { classifyAntigravityApiFailureText } from "./AntigravityTurnOutcome.ts";

const isStorageFullExit = Schema.is(
  Schema.TaggedStruct("AcpProcessExitedError", {
    cause: Schema.Struct({ reason: Schema.Literal("storageFull") }),
  }),
);
const isAcpRequestError = Schema.is(AcpRequestError);
const isAcpTransportError = Schema.is(AcpTransportError);

// agy redirects diagnostics to its per-process log. A Go stack dump can follow the abort, and
// when the log shares the full disk, writes stop before the abort is recorded.
const diskFullBeforeExit = Effect.fnUntraced(
  function* (logFile: string) {
    const fs = yield* FileSystem.FileSystem;
    const file = yield* fs.open(logFile);
    const size = Number((yield* file.stat).size);
    const limit = 256 * 1024;
    const bytes = yield* file.readAlloc(limit, { position: BigInt(Math.max(0, size - limit)) });
    if (Option.isNone(bytes)) return false;
    const log = new TextDecoder().decode(bytes.value);
    const abort = log.lastIndexOf("\nSIGABRT: abort");
    const end = abort >= 0 ? abort : log.length;
    return /^[EW]\d{4} .*\.go:\d+\] .*: (?:no space left on device|database or disk is full)$/mu.test(
      log.slice(Math.max(0, end - 8192), end),
    );
  },
  Effect.scoped,
  Effect.orElseSucceed(() => false),
);

export const diagnoseAntigravityExit = Effect.fnUntraced(function* (
  error: AcpProcessExitedError,
  logFile: string | undefined,
) {
  if (error.code !== 2 || !logFile || !(yield* diskFullBeforeExit(logFile))) return yield* error;
  return yield* new AcpProcessExitedError({
    ...error,
    cause: { reason: "storageFull", cause: error.cause },
  });
});

function antigravityCauseText(cause: unknown): string | undefined {
  const parts: Array<string> = [];
  const seen = new Set<unknown>();
  for (let depth = 0; depth < 8 && cause != null && !seen.has(cause); depth++) {
    seen.add(cause);
    if (Cause.isCause(cause)) {
      cause = Cause.squash(cause);
      continue;
    }
    if (isAcpRequestError(cause)) {
      if (cause.errorMessage.length > 0) parts.push(cause.errorMessage);
      if (cause.data !== undefined) {
        try {
          parts.push(typeof cause.data === "string" ? cause.data : JSON.stringify(cause.data));
        } catch {
          // ignore unserializable error data
        }
      }
      cause = cause.cause;
      continue;
    }
    if (isAcpTransportError(cause)) {
      if (cause.detail !== undefined && cause.detail.length > 0) parts.push(cause.detail);
      cause = cause.cause;
      continue;
    }
    if (cause instanceof Error && cause.message.length > 0) {
      parts.push(cause.message);
    }
    if (typeof cause === "object" && "cause" in cause) {
      cause = (cause as Record<string, unknown>).cause;
    } else {
      break;
    }
  }
  return parts.length === 0 ? undefined : parts.join("\n");
}

export const antigravityPromptFailure = (cause: unknown, now?: DateTime.Utc) => {
  if (isStorageFullExit(cause)) {
    return makeProviderFailure({
      class: "provider_error",
      code: "provider_storage_full",
      message:
        "Antigravity could not save the turn because its disk or database was full. Check free space on the machine running T3 Code before retrying.",
      retryable: false,
    });
  }
  const text = antigravityCauseText(cause);
  return text === undefined ? undefined : classifyAntigravityApiFailureText(text, now);
};
