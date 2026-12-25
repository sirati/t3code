import {
  CommandId,
  latestProviderTurnForAttempt,
  type OrchestrationV2ProviderThread,
  type OrchestrationV2ProviderTurn,
  type OrchestrationV2Run,
  type OrchestrationV2RunAttempt,
  type OrchestrationV2ServerCommand,
  type OrchestrationV2ThreadShell,
  type ProviderDriverKind,
  type ProviderInstanceId,
  type ThreadId,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";

import type { CliproxyAccountPinStoreShape } from "../provider/antigravityAuthSupport.ts";
import type * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import { isForkableSourceRunStatus } from "./ThreadForkService.ts";

export function isThreadBusy(
  shell: Pick<OrchestrationV2ThreadShell, "activeRunId" | "status" | "activityRunStatus">,
): boolean {
  if (shell.activeRunId !== null) return true;
  if (shell.status === "running") return true;
  return (
    shell.activityRunStatus === "preparing" ||
    shell.activityRunStatus === "starting" ||
    shell.activityRunStatus === "running" ||
    shell.activityRunStatus === "waiting"
  );
}

export function clearThreadAccountPin(
  pinStore: Pick<CliproxyAccountPinStoreShape, "clearPinnedAccount" | "forgetThread"> | undefined,
  threadId: ThreadId,
): void {
  if (pinStore === undefined) return;
  pinStore.clearPinnedAccount(threadId);
  pinStore.forgetThread(threadId);
}

export const settleAndArchiveEphemeralFork = Effect.fn("forkHelpers.settleAndArchiveEphemeralFork")(
  function* <E>(input: {
    readonly dispatch: (command: OrchestrationV2ServerCommand) => Effect.Effect<unknown, E>;
    readonly pinStore?:
      | Pick<CliproxyAccountPinStoreShape, "clearPinnedAccount" | "forgetThread">
      | undefined;
    readonly forkThreadId: ThreadId;
    readonly commandPrefix: string;
    readonly stopIfActive?: boolean | undefined;
    readonly stopReason?: string | undefined;
    readonly stopCommandId?: CommandId | undefined;
    readonly settleCommandId?: CommandId | undefined;
    readonly archiveCommandId?: CommandId | undefined;
  }) {
    clearThreadAccountPin(input.pinStore, input.forkThreadId);
    if (input.stopIfActive === true) {
      yield* input
        .dispatch({
          type: "thread.stop",
          commandId: input.stopCommandId ?? CommandId.make(`${input.commandPrefix}:stop`),
          threadId: input.forkThreadId,
          reason: input.stopReason ?? "Ephemeral fork run ended.",
        })
        .pipe(Effect.ignore);
    }
    yield* input
      .dispatch({
        type: "thread.settle",
        commandId: input.settleCommandId ?? CommandId.make(`${input.commandPrefix}:settle`),
        threadId: input.forkThreadId,
      })
      .pipe(Effect.ignore);
    yield* input
      .dispatch({
        type: "thread.archive",
        commandId: input.archiveCommandId ?? CommandId.make(`${input.commandPrefix}:archive`),
        threadId: input.forkThreadId,
      })
      .pipe(Effect.ignore);
  },
);

export const resolveDriverKind = Effect.fn("forkHelpers.resolveDriverKind")(function* (
  providerRegistry: Option.Option<ProviderRegistry.ProviderRegistry["Service"]>,
  providerInstanceId: ProviderInstanceId,
  fallbackDriver?: ProviderDriverKind | undefined,
) {
  if (Option.isSome(providerRegistry)) {
    const list = yield* providerRegistry.value.getProviders.pipe(Effect.orElseSucceed(() => []));
    const found = list.find((provider) => provider.instanceId === providerInstanceId);
    if (found !== undefined) return found.driver;
  }
  return fallbackDriver ?? null;
});

export function latestForkableRun(
  runs: ReadonlyArray<OrchestrationV2Run>,
): OrchestrationV2Run | undefined {
  return runs
    .filter((run) => isForkableSourceRunStatus(run.status))
    .toSorted((left, right) => right.ordinal - left.ordinal)[0];
}

export function parentContextTokensFromTurn(
  turn: OrchestrationV2ProviderTurn | undefined,
): number | null {
  if (turn === undefined) return null;
  if (turn.turnTokenUsage !== undefined && turn.turnTokenUsage.inputTokens !== undefined) {
    return turn.turnTokenUsage.inputTokens;
  }
  if (turn.tokenUsage !== undefined) {
    return turn.tokenUsage.inputTokens ?? turn.tokenUsage.usedTokens;
  }
  return null;
}

export function providerThreadForRun(
  records: {
    readonly providerThreads: ReadonlyArray<OrchestrationV2ProviderThread>;
    readonly attempts: ReadonlyArray<OrchestrationV2RunAttempt>;
  },
  run: OrchestrationV2Run,
): OrchestrationV2ProviderThread | undefined {
  if (run.providerThreadId !== null) {
    const direct = records.providerThreads.find((pt) => pt.id === run.providerThreadId);
    if (direct !== undefined) return direct;
  }
  const attempt =
    run.activeAttemptId === null
      ? undefined
      : records.attempts.find((candidate) => candidate.id === run.activeAttemptId);
  if (attempt?.providerThreadId != null) {
    return records.providerThreads.find((pt) => pt.id === attempt.providerThreadId);
  }
  return undefined;
}

export function providerTurnForRun(
  records: {
    readonly providerTurns: ReadonlyArray<OrchestrationV2ProviderTurn>;
    readonly attempts: ReadonlyArray<OrchestrationV2RunAttempt>;
  },
  run: OrchestrationV2Run,
): OrchestrationV2ProviderTurn | undefined {
  if (run.activeAttemptId === null) return undefined;
  const latest = latestProviderTurnForAttempt(records.providerTurns, run.activeAttemptId);
  if (latest !== undefined) return latest;
  const namedTurnId = records.attempts.find(
    (candidate) => candidate.id === run.activeAttemptId,
  )?.providerTurnId;
  return namedTurnId === undefined || namedTurnId === null
    ? undefined
    : records.providerTurns.find((turn) => turn.id === namedTurnId);
}
