import type {
  EnvironmentId as EnvironmentIdType,
  ThreadId as ThreadIdType,
} from "@t3tools/contracts/baseSchemas";
import type { ScopedThreadRef } from "@t3tools/contracts/environment";
import type * as Cause from "effect/Cause";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Stream from "effect/Stream";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as Atom from "effect/reactivity/Atom";
import type * as AtomRegistry from "effect/reactivity/AtomRegistry";

import { parseThreadKey, threadKey } from "./entities.ts";
import * as EnvironmentThreads from "./environmentThreads.ts";
import { EMPTY_ENVIRONMENT_THREAD_STATE, type EnvironmentThreadState } from "./threadState.ts";

export function createEnvironmentThreadStateAtoms<R, E>(
  runtime: Atom.AtomRuntime<EnvironmentThreads.EnvironmentThreads | R, E>,
) {
  const pendingPrefetchByRegistry = new WeakMap<
    AtomRegistry.AtomRegistry,
    {
      refs: ReadonlyArray<ScopedThreadRef>;
      unsubscribe: () => void;
    }
  >();

  const makeFamily = (label: string, options?: { readonly background: boolean }) =>
    Atom.family((key: string) => {
      const ref = parseThreadKey(key);
      const streamAtom = runtime
        .atom(
          Stream.unwrap(
            Effect.map(EnvironmentThreads.EnvironmentThreads, (threads) =>
              threads.changes(ref, options),
            ),
          ),
        )
        .pipe(Atom.setIdleTTL(0), Atom.withLabel(`${label}-stream:${key}`));

      return Atom.make(
        (get): AsyncResult.AsyncResult<EnvironmentThreadState, E | Cause.NoSuchElementError> => {
          const result = get(streamAtom);
          if (!AsyncResult.isInitial(result)) {
            return result;
          }
          const runtimeResult = get(runtime);
          const warm = AsyncResult.isSuccess(runtimeResult)
            ? Context.get(runtimeResult.value, EnvironmentThreads.EnvironmentThreads).peekWarmState(
                ref,
              )
            : undefined;
          return AsyncResult.success(warm ?? EMPTY_ENVIRONMENT_THREAD_STATE, { waiting: true });
        },
      ).pipe(Atom.setIdleTTL(0), Atom.withLabel(`${label}:${key}`));
    });
  const family = makeFamily("environment-thread-state");
  const backgroundFamily = makeFamily("environment-thread-background-state", { background: true });

  const peekWarmState = (
    registry: AtomRegistry.AtomRegistry,
    ref: ScopedThreadRef,
  ): EnvironmentThreadState | undefined => {
    const runtimeResult = registry.get(runtime);
    if (!AsyncResult.isSuccess(runtimeResult)) return undefined;
    return Context.get(runtimeResult.value, EnvironmentThreads.EnvironmentThreads).peekWarmState(
      ref,
    );
  };

  const setPrefetchedThreads = (
    registry: AtomRegistry.AtomRegistry,
    refs: ReadonlyArray<ScopedThreadRef>,
  ): void => {
    const runtimeResult = registry.get(runtime);
    if (AsyncResult.isSuccess(runtimeResult)) {
      const pending = pendingPrefetchByRegistry.get(registry);
      if (pending !== undefined) {
        pending.unsubscribe();
        pendingPrefetchByRegistry.delete(registry);
      }
      Effect.runForkWith(runtimeResult.value)(
        Context.get(
          runtimeResult.value,
          EnvironmentThreads.EnvironmentThreads,
        ).setPrefetchedThreads(refs),
      );
      return;
    }
    const existing = pendingPrefetchByRegistry.get(registry);
    if (existing !== undefined) {
      existing.refs = refs;
      return;
    }
    const entry: { refs: ReadonlyArray<ScopedThreadRef>; unsubscribe: () => void } = {
      refs,
      unsubscribe: () => {},
    };
    pendingPrefetchByRegistry.set(registry, entry);
    entry.unsubscribe = registry.subscribe(runtime, (next) => {
      if (!AsyncResult.isSuccess(next)) return;
      entry.unsubscribe();
      if (pendingPrefetchByRegistry.get(registry) === entry) {
        pendingPrefetchByRegistry.delete(registry);
      }
      Effect.runForkWith(next.value)(
        Context.get(next.value, EnvironmentThreads.EnvironmentThreads).setPrefetchedThreads(
          entry.refs,
        ),
      );
    });
  };

  return {
    stateAtom: (environmentId: EnvironmentIdType, threadId: ThreadIdType) =>
      family(threadKey({ environmentId, threadId })),
    /** The same state for a reader that shows it to nobody, such as a keep-alive. */
    backgroundStateAtom: (environmentId: EnvironmentIdType, threadId: ThreadIdType) =>
      backgroundFamily(threadKey({ environmentId, threadId })),
    peekWarmState,
    setPrefetchedThreads,
  };
}

export { threadErrorText } from "./environmentThreads.ts";
export * as EnvironmentThreads from "./environmentThreads.ts";
export * as ThreadCommandQueue from "./threadCommandQueue.ts";
export * as ThreadShellUpdates from "./threadShellUpdates.ts";
export * from "./archivedThreads.ts";
export * from "./checkpointDiff.ts";
export * as BoundedThreadSnapshotLoader from "./boundedThreadSnapshotHttp.ts";
export * as ThreadHistoryController from "./threadHistoryController.ts";
export type { ThreadHistoryLoadEarlierResult } from "./threadHistoryController.ts";
export * from "./threadHistoryAutoLoad.ts";
export * from "./threadHistoryMerge.ts";
export * from "./threadSnapshotHttp.ts";
export * from "./composerPathSearch.ts";
export * from "./threadCommands.ts";
export * from "./threadFeedback.ts";
export * from "./threadDetail.ts";
export * from "./threadFamilies.ts";
export * from "./olderSettledThreads.ts";
export * from "./threadShell.ts";
export * from "./threadState.ts";
export * from "./threadTagFilter.ts";
export * from "./idleThreadPages.ts";
