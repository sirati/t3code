import {
  OrchestrationV2GetThreadProjectionError,
  type OrchestrationV2ThreadStreamItem,
  type ThreadId,
} from "@t3tools/contracts";
import { dedupeSnapshotBodies } from "@t3tools/shared/orchestrationV2DedupedBodies";
import type * as Arr from "effect/Array";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Stream from "effect/Stream";

import * as AgentCityService from "./agentCity/AgentCityService.ts";
import * as PostboxVanillaProjection from "./agentCity/PostboxVanillaProjection.ts";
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
import { decorateProjectionForVanillaAgentSenderIfNeeded } from "./orchestration-v2/VanillaAgentSenderWire.ts";
import { projectThreadProjectionForWire } from "./orchestration-v2/WireProjection.ts";
import type * as ProviderRegistry from "./provider/ProviderRegistry.ts";
import type { ClientLinkProfile } from "./terminal/OutputProtocol.ts";
import { loadPostboxBaseThreadsMap } from "./workspaceProfiles/vanillaWsProjection.ts";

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

export function withCompactThreadSnapshotPolicy<T extends Record<string, unknown>>(
  input: T,
  options: {
    readonly linkProfile: ClientLinkProfile | undefined;
    readonly decorateVanillaAgentSender: boolean;
    readonly postboxUi: boolean;
    readonly providerErrorRecovery?: boolean;
  },
): T & {
  readonly decorateVanillaAgentSender: boolean;
  readonly postboxUi: boolean;
  readonly providerErrorRecovery?: boolean;
  readonly snapshotPolicy?: ThreadHistoryPagePolicy;
  readonly snapshotRowLimit?: number;
} {
  const providerErrorRecoveryOpt =
    options.providerErrorRecovery === undefined
      ? {}
      : { providerErrorRecovery: options.providerErrorRecovery };
  return options.linkProfile?.shouldUseCompactSnapshots()
    ? {
        ...input,
        decorateVanillaAgentSender: options.decorateVanillaAgentSender,
        postboxUi: options.postboxUi,
        ...providerErrorRecoveryOpt,
        snapshotPolicy: REMOTE_THREAD_HISTORY_PAGE_POLICY,
        snapshotRowLimit: REMOTE_THREAD_HISTORY_SNAPSHOT_ROW_LIMIT,
      }
    : {
        ...input,
        decorateVanillaAgentSender: options.decorateVanillaAgentSender,
        postboxUi: options.postboxUi,
        ...providerErrorRecoveryOpt,
      };
}

export const makeThreadSnapshotLoader = (deps: {
  readonly threadManagement: ThreadManagementService.ThreadManagementService["Service"];
  readonly agentCityOption: Option.Option<AgentCityService.AgentCityServiceShape>;
  readonly hostEnvironmentId: ReturnType<typeof resolveHostEnvironmentId> extends Effect.Effect<
    infer A,
    never,
    never
  >
    ? A
    : never;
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
    readonly decorateVanillaAgentSender?: boolean;
    readonly snapshotPolicy?: ThreadHistoryPagePolicy;
    readonly snapshotRowLimit?: number;
    readonly postboxUi?: boolean;
  };
  readonly preloadAdapter?: ProviderRegistry.ProviderRegistry["Service"]["preloadAdapter"];
}) => {
  const { input } = deps;
  const decorateVanillaAgentSender = input.decorateVanillaAgentSender === true;
  const projectPostboxVanilla = input.postboxUi !== true;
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
            message: `Failed to load orchestration V2 thread ${input.threadId}`,
            cause,
          }),
      ),
    );
    if (deps.preloadAdapter) {
      yield* deps.preloadAdapter(snapshot.projection.thread.modelSelection.instanceId);
    }
    const decoratedProjection = yield* decorateProjectionForVanillaAgentSenderIfNeeded(
      snapshot.projection,
      {
        enabled: decorateVanillaAgentSender,
        hostEnvironmentId: deps.hostEnvironmentId,
        getThreadShell: deps.threadManagement.getThreadShell,
      },
    );
    const baseThreads = projectPostboxVanilla
      ? yield* loadPostboxBaseThreadsMap(deps.agentCityOption, true)
      : undefined;
    const normalizedProjection = projectPostboxVanilla
      ? PostboxVanillaProjection.projectThreadProjectionForVanillaPostbox(
          decoratedProjection,
          baseThreads,
        )
      : decoratedProjection;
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

// Subagent reparenting removes/inserts parent records that have no incremental delete
// wire event; emit a standard snapshot so vanilla clients replace the projection cleanly.
// Preserve chunk boundaries so downstream text-delta coalescing keeps chunking intact.
export const withReparentSnapshotReplacement =
  (
    loadThreadSnapshotItem: () => Effect.Effect<
      { readonly snapshotItem: OrchestrationV2ThreadStreamItem },
      OrchestrationV2GetThreadProjectionError
    >,
    options?: { readonly replaceOnProviderErrorRecovery?: boolean },
  ) =>
  <R>(
    stream: Stream.Stream<
      OrchestrationV2ThreadStreamItem,
      OrchestrationV2GetThreadProjectionError,
      R
    >,
  ) => {
    const needsSnapshotReplacement = (item: OrchestrationV2ThreadStreamItem) =>
      item.kind === "event" &&
      (item.event.type === "subagent.reparented" ||
        (options?.replaceOnProviderErrorRecovery === true &&
          item.event.type === "thread.metadata-updated" &&
          item.event.payload.limitRecovery?.source === "provider_error"));
    return stream.pipe(
      Stream.mapArrayEffect(
        (
          items,
        ): Effect.Effect<
          Arr.NonEmptyReadonlyArray<OrchestrationV2ThreadStreamItem>,
          OrchestrationV2GetThreadProjectionError
        > =>
          items.some(needsSnapshotReplacement)
            ? Effect.forEach(
                items,
                (
                  item,
                ): Effect.Effect<
                  OrchestrationV2ThreadStreamItem,
                  OrchestrationV2GetThreadProjectionError
                > =>
                  needsSnapshotReplacement(item)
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
  };
