import type { ThreadId } from "@t3tools/contracts/baseSchemas";
import {
  OrchestrationV2GetThreadProjectionError,
  type OrchestrationV2ThreadProjection,
  type OrchestrationV2ThreadStreamItem,
} from "@t3tools/contracts/orchestrationV2";
import { dedupeSnapshotBodies } from "@t3tools/shared/orchestrationV2DedupedBodies";
import type * as Arr from "effect/Array";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Stream from "effect/Stream";

import * as ServerEnvironment from "./environment/ServerEnvironment.ts";
import {
  REMOTE_THREAD_HISTORY_PAGE_POLICY,
  REMOTE_THREAD_HISTORY_SNAPSHOT_ROW_LIMIT,
  THREAD_HISTORY_PAGE_POLICY,
  THREAD_HISTORY_SNAPSHOT_ROW_LIMIT,
  type ThreadHistoryPagePolicy,
} from "./orchestration-v2/threadHistoryPaging.ts";
import type * as ThreadManagementService from "./orchestration-v2/ThreadManagementService.ts";
import { buildBoundedThreadStreamSnapshot } from "./orchestration-v2/ThreadStream.ts";
import { userFacingDatabaseErrorMessage } from "./orchestration-v2/UserFacingErrors.ts";
import { projectThreadProjectionForWire } from "./orchestration-v2/WireProjection.ts";
import type * as ProviderRegistry from "./provider/ProviderRegistry.ts";
import type { ClientLinkProfile } from "./terminal/OutputProtocol.ts";

export class CurrentClientLinkProfile extends Context.Reference<ClientLinkProfile | undefined>(
  "t3/ws/CurrentClientLinkProfile",
  { defaultValue: () => undefined },
) {}

function shouldUseBoundedThreadSnapshot(input: {
  readonly acceptBoundedSnapshot?: boolean;
  readonly acceptDeferredWork?: boolean;
}): boolean {
  return input.acceptBoundedSnapshot === true;
}

export const resolveHostEnvironmentId = Effect.fn("ws.resolveHostEnvironmentId")(function* () {
  const serverEnvOption = yield* Effect.serviceOption(ServerEnvironment.ServerEnvironment);
  const serverEnvIdentityOption = yield* Effect.serviceOption(
    ServerEnvironment.ServerEnvironmentIdentity,
  );
  return Option.isSome(serverEnvOption)
    ? yield* serverEnvOption.value.getEnvironmentId
    : Option.isSome(serverEnvIdentityOption)
      ? yield* serverEnvIdentityOption.value.getEnvironmentId
      : null;
});

export function withCompactThreadSnapshotPolicy<
  T extends Record<string, unknown>,
  Extras extends Record<string, unknown> = {},
>(
  input: T,
  options: {
    readonly linkProfile: ClientLinkProfile | undefined;
  } & Extras,
): T &
  Omit<Extras, "linkProfile"> & {
    readonly snapshotPolicy?: ThreadHistoryPagePolicy;
    readonly snapshotRowLimit?: number;
  } {
  const { linkProfile, ...extraOptions } = options;
  return (
    linkProfile?.shouldUseCompactSnapshots()
      ? {
          ...input,
          ...extraOptions,
          snapshotPolicy: REMOTE_THREAD_HISTORY_PAGE_POLICY,
          snapshotRowLimit: REMOTE_THREAD_HISTORY_SNAPSHOT_ROW_LIMIT,
        }
      : {
          ...input,
          ...extraOptions,
        }
  ) as T &
    Omit<Extras, "linkProfile"> & {
      readonly snapshotPolicy?: ThreadHistoryPagePolicy;
      readonly snapshotRowLimit?: number;
    };
}

export const makeThreadSnapshotLoader = <E = never, R = never>(deps: {
  readonly threadManagement: ThreadManagementService.ThreadManagementService["Service"];
  readonly input: {
    readonly threadId: ThreadId;
    readonly acceptBoundedSnapshot?: boolean;
    readonly acceptDeferredWork?: boolean;
    readonly acceptDeferredTurns?: boolean;
    readonly acceptCompactTurnItems?: boolean;
    readonly acceptDedupedBodies?: boolean;
    readonly acceptCompactIds?: boolean;
    readonly acceptCompactItemBodies?: boolean;
    readonly acceptPrunedOffWindowMessages?: boolean;
    readonly acceptHistoryGap?: boolean;
    readonly snapshotPolicy?: ThreadHistoryPagePolicy;
    readonly snapshotRowLimit?: number;
  };
  readonly preloadAdapter?: ProviderRegistry.ProviderRegistry["Service"]["preloadAdapter"];
  readonly transformProjection?: (
    projection: OrchestrationV2ThreadProjection,
  ) => Effect.Effect<OrchestrationV2ThreadProjection, E, R>;
}) => {
  const { input } = deps;
  const dedupeBodies = input.acceptDedupedBodies === true;
  const compactItemBodies = input.acceptCompactItemBodies === true;
  const pruneOffWindowMessages =
    input.acceptBoundedSnapshot === true && input.acceptPrunedOffWindowMessages === true;

  return Effect.fn("ws.orchestrationV2.loadThreadSnapshotItem")(function* () {
    const useBoundedSnapshot = shouldUseBoundedThreadSnapshot(input);
    const snapshotPolicy = input.snapshotPolicy ?? THREAD_HISTORY_PAGE_POLICY;
    const snapshotRowLimit = input.snapshotRowLimit ?? THREAD_HISTORY_SNAPSHOT_ROW_LIMIT;
    const snapshot = yield* (
      useBoundedSnapshot
        ? deps.threadManagement.getThreadSnapshotWindow(input.threadId, {
            rowLimit: snapshotRowLimit,
            deferWork:
              input.acceptDeferredWork === true
                ? input.acceptDeferredTurns === true
                  ? "turn"
                  : true
                : false,
            pruneOffWindowMessages,
            detachPrompt: input.acceptHistoryGap === true,
            userTurnLimit: snapshotPolicy.maxUserTurns,
          })
        : deps.threadManagement.getThreadSnapshot(input.threadId)
    ).pipe(
      Effect.mapError(
        (cause) =>
          new OrchestrationV2GetThreadProjectionError({
            threadId: input.threadId,
            message:
              userFacingDatabaseErrorMessage(cause) ??
              `Failed to load orchestration V2 thread ${input.threadId}`,
            cause,
          }),
      ),
    );
    if (deps.preloadAdapter) {
      yield* deps.preloadAdapter(snapshot.projection.thread.modelSelection.instanceId);
    }
    const normalizedProjection = deps.transformProjection
      ? yield* deps.transformProjection(snapshot.projection)
      : snapshot.projection;
    const { snapshotSequence } = snapshot;
    const snapshotItem: OrchestrationV2ThreadStreamItem = useBoundedSnapshot
      ? buildBoundedThreadStreamSnapshot({
          ...snapshot,
          projection: normalizedProjection,
          compactTurnItems: input.acceptCompactTurnItems === true,
          dedupeBodies,
          compactIds: input.acceptCompactIds === true,
          compactItemBodies,
          pruneOffWindowMessages,
          policy: snapshotPolicy,
        })
      : (() => {
          const projection = projectThreadProjectionForWire(normalizedProjection, {
            compactItemBodies,
          });
          return {
            kind: "snapshot" as const,
            snapshotSequence,
            projection: dedupeBodies ? dedupeSnapshotBodies(projection) : projection,
          };
        })();
    return { snapshotSequence, snapshotItem };
  });
};

// Preserve chunk boundaries so downstream text-delta coalescing keeps chunking intact.
export const withSnapshotReplacement =
  <E = never, RLoad = never>(
    loadThreadSnapshotItem: () => Effect.Effect<
      { readonly snapshotItem: OrchestrationV2ThreadStreamItem },
      OrchestrationV2GetThreadProjectionError | E,
      RLoad
    >,
    needsReplacement: (item: OrchestrationV2ThreadStreamItem) => boolean,
  ) =>
  <R>(
    stream: Stream.Stream<
      OrchestrationV2ThreadStreamItem,
      OrchestrationV2GetThreadProjectionError,
      R
    >,
  ) =>
    stream.pipe(
      Stream.mapArrayEffect(
        (
          items,
        ): Effect.Effect<
          Arr.NonEmptyReadonlyArray<OrchestrationV2ThreadStreamItem>,
          OrchestrationV2GetThreadProjectionError | E,
          RLoad
        > =>
          items.some(needsReplacement)
            ? Effect.forEach(
                items,
                (
                  item,
                ): Effect.Effect<
                  OrchestrationV2ThreadStreamItem,
                  OrchestrationV2GetThreadProjectionError | E,
                  RLoad
                > =>
                  needsReplacement(item)
                    ? loadThreadSnapshotItem().pipe(Effect.map(({ snapshotItem }) => snapshotItem))
                    : Effect.succeed(item),
              ).pipe(
                Effect.map(
                  (mapped) => mapped as Arr.NonEmptyReadonlyArray<OrchestrationV2ThreadStreamItem>,
                ),
              )
            : Effect.succeed(items),
      ),
    );
