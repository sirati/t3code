import {
  type MailboxDeliveryId,
  type MailboxInboxDelivery,
  MailboxMessageId,
  type MailboxReceiveResult,
  type MailboxTriageAction,
  PostboxId,
} from "@t3tools/contracts/agentCity";
import { IsoDateTime, NonNegativeInt, type ThreadId } from "@t3tools/contracts/baseSchemas";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import type * as Scope from "effect/Scope";

export const DEFAULT_STEER_FALLBACK_TIMEOUT_MS = 60_000;
export const DEFAULT_LISTENER_LEASE_MS = 60_000;
export const MAX_RECEIVE_WAIT_MS = 300_000;

export type AsyncInboxSourceKind = "mailbox" | "thread_send" | "external_tool" | "reminder";

export interface AsyncInboxDelivery extends MailboxInboxDelivery {
  readonly sourceKind: AsyncInboxSourceKind;
  readonly fromLink: string | null;
  /** Alias of `deliveredText` for non-postbox incoming messages. */
  readonly message: string;
}

export interface MailboxInboxConfig {
  /** How long an urgent or fallback-armed delivery waits in an active async inbox before falling back to chat steer. */
  readonly steerFallbackTimeoutMs: number;
  /** How long a thread remains marked as an active poller after calling legacy receive. */
  readonly listenerLeaseMs: number;
  /**
   * Optional shared broker instance so `AgentCityService` and `AsyncInboxService`
   * share a single delivery queue and verified-listener table without editing `AgentCityService.ts`.
   */
  readonly sharedBroker?: MailboxInboxBrokerShape | undefined;
}

export class MailboxInboxConfigOverride extends Context.Reference<
  Partial<MailboxInboxConfig> | undefined
>("t3/agentCity/MailboxInboxConfigOverride", {
  defaultValue: () => undefined,
}) {}

export interface EnqueueDeliveryInput {
  readonly deliveryId: MailboxDeliveryId;
  readonly messageId: MailboxMessageId;
  readonly postboxId: PostboxId;
  readonly fromThreadId: ThreadId | null;
  readonly externalSource: string | null;
  readonly fromLabel: string;
  readonly toThreadId: ThreadId;
  readonly subject: string | null;
  readonly compactSummary: string | null;
  readonly deliveredText: string;
  readonly triageAction: MailboxTriageAction;
  readonly urgent: boolean;
  readonly onSteerFallback: (delivery: AsyncInboxDelivery) => Effect.Effect<void, never>;
  readonly sourceKind?: AsyncInboxSourceKind | undefined;
  readonly fromLink?: string | null | undefined;
  /** When true, only enqueue if a verified async-terminal HTTP waiter is currently open. */
  readonly requireVerifiedWaiter?: boolean | undefined;
  /** When true, arm the 1-minute fallback timer even when `urgent` is false. */
  readonly armFallbackForNonUrgent?: boolean | undefined;
  /** When true, immediately invoke `onSteerFallback` if the last verified waiter disconnects before reading this delivery. */
  readonly fallbackOnDisconnect?: boolean | undefined;
}

export interface EnqueueIncomingMessageInput {
  readonly deliveryId: MailboxDeliveryId;
  readonly sourceKind: AsyncInboxSourceKind;
  readonly fromThreadId: ThreadId | null;
  readonly externalSource: string | null;
  readonly fromLabel: string;
  readonly fromLink: string | null;
  readonly toThreadId: ThreadId;
  readonly subject: string | null;
  readonly compactSummary: string | null;
  readonly message: string;
  readonly urgent: boolean;
  readonly messageId?: MailboxMessageId | undefined;
  readonly postboxId?: PostboxId | undefined;
  readonly triageAction?: MailboxTriageAction | undefined;
  readonly requireVerifiedWaiter?: boolean | undefined;
  readonly armFallbackForNonUrgent?: boolean | undefined;
  readonly fallbackOnDisconnect?: boolean | undefined;
  readonly onSteerFallback: (delivery: AsyncInboxDelivery) => Effect.Effect<void, never>;
}

export type EnqueueDeliveryOutcome =
  | {
      readonly mode: "async_inbox";
      readonly delivery: AsyncInboxDelivery;
      readonly fallbackArmed: boolean;
    }
  | {
      readonly mode: "requires_direct_steer";
    }
  | {
      readonly mode: "requires_chat_queue";
    };

export interface ReceiveDeliveriesInput {
  readonly threadId: ThreadId;
  readonly waitMs?: number | undefined;
  readonly limit?: number | undefined;
  readonly autoAck?: boolean | undefined;
  readonly ackDeliveryIds?: ReadonlyArray<MailboxDeliveryId> | undefined;
  readonly ackMessageIds?: ReadonlyArray<MailboxMessageId> | undefined;
  readonly unregister?: boolean | undefined;
}

export interface DrainImmediateInput {
  readonly threadId: ThreadId;
  readonly limit?: number | undefined;
  readonly autoAck?: boolean | undefined;
  readonly ackDeliveryIds?: ReadonlyArray<MailboxDeliveryId> | undefined;
  readonly ackMessageIds?: ReadonlyArray<MailboxMessageId> | undefined;
  readonly unregister?: boolean | undefined;
  /**
   * When true, draining does not enable the legacy poller lease.
   * Non-blocking MCP calls use this so only a verified HTTP long-poll activates the listener.
   */
  readonly preserveListenerState?: boolean | undefined;
}

export interface DrainImmediateResult {
  readonly messages: ReadonlyArray<AsyncInboxDelivery>;
  readonly acknowledgedCount: typeof NonNegativeInt.Type;
  readonly listenerActive: boolean;
  readonly verifiedListenerActive: boolean;
  readonly steerFallbackTimeoutMs: typeof NonNegativeInt.Type;
}

export interface WaitForDeliveriesInput<StopReason = string> {
  readonly threadId: ThreadId;
  readonly limit?: number | undefined;
  readonly autoAck?: boolean | undefined;
  readonly timeoutMs?: number | undefined;
  readonly markVerifiedWaiter?: boolean | undefined;
  readonly onVerifiedWaiterChange?: ((active: boolean) => void) | undefined;
  readonly stopSignal?: Deferred.Deferred<StopReason> | undefined;
  /**
   * Re-checked immediately before draining pending messages to catch races where a subagent
   * command item is recorded right after the wait request arrives.
   */
  readonly beforeDrain?: (() => Effect.Effect<StopReason | undefined>) | undefined;
}

export type WaitForDeliveriesResult<StopReason = string> =
  | {
      readonly status: "messages";
      readonly messages: ReadonlyArray<AsyncInboxDelivery>;
      readonly acknowledgedCount: typeof NonNegativeInt.Type;
      readonly steerFallbackTimeoutMs: typeof NonNegativeInt.Type;
    }
  | {
      readonly status: "stopped";
      readonly reason: StopReason;
      readonly steerFallbackTimeoutMs: typeof NonNegativeInt.Type;
    }
  | {
      readonly status: "timeout";
      readonly steerFallbackTimeoutMs: typeof NonNegativeInt.Type;
    };

interface InternalDelivery {
  readonly payload: AsyncInboxDelivery;
  readonly fallbackOnDisconnect: boolean;
  readonly onSteerFallback: (delivery: AsyncInboxDelivery) => Effect.Effect<void, never>;
  status: "pending" | "delivered_unacked" | "acknowledged" | "steered_fallback";
  fallbackFiber: Fiber.Fiber<void, never> | undefined;
}

interface ThreadInboxState {
  readonly deliveries: Map<MailboxDeliveryId, InternalDelivery>;
  readonly waiters: Set<Deferred.Deferred<void>>;
  readonly verifiedWaiters: Set<symbol>;
  lastListenerActivityMs: number | null;
  explicitlyActive: boolean;
}

export interface MailboxInboxBrokerShape {
  readonly steerFallbackTimeoutMs: number;
  readonly hasActiveListener: (threadId: ThreadId) => Effect.Effect<boolean>;
  readonly hasVerifiedWaiter: (threadId: ThreadId) => Effect.Effect<boolean>;
  readonly pendingCount: (threadId: ThreadId) => Effect.Effect<number>;
  readonly getPendingDeliveries: (
    threadId: ThreadId,
  ) => Effect.Effect<ReadonlyArray<AsyncInboxDelivery>>;
  readonly enqueueOrClassify: (
    input: EnqueueDeliveryInput,
  ) => Effect.Effect<EnqueueDeliveryOutcome>;
  readonly enqueueIncoming: (
    input: EnqueueIncomingMessageInput,
  ) => Effect.Effect<EnqueueDeliveryOutcome>;
  readonly receive: (input: ReceiveDeliveriesInput) => Effect.Effect<MailboxReceiveResult>;
  readonly drainImmediate: (input: DrainImmediateInput) => Effect.Effect<DrainImmediateResult>;
  readonly waitForDeliveries: <StopReason = string>(
    input: WaitForDeliveriesInput<StopReason>,
  ) => Effect.Effect<WaitForDeliveriesResult<StopReason>>;
  readonly acknowledge: (input: {
    readonly threadId: ThreadId;
    readonly deliveryIds?: ReadonlyArray<MailboxDeliveryId> | undefined;
    readonly messageIds?: ReadonlyArray<MailboxMessageId> | undefined;
  }) => Effect.Effect<number>;
  readonly flushFallbackOnDisconnect: (
    threadId: ThreadId,
    options?: { readonly force?: boolean | undefined },
  ) => Effect.Effect<number>;
  readonly unregisterListener: (threadId: ThreadId) => Effect.Effect<void>;
}

/**
 * Coordinates async inbox delivery with a 1-minute steer fallback and separate tracking
 * for verified background-terminal waiters vs legacy poller leases.
 */
export function makeMailboxInboxBroker(
  scope: Scope.Scope,
  overrides?: Partial<MailboxInboxConfig>,
): MailboxInboxBrokerShape {
  if (overrides?.sharedBroker !== undefined) {
    return overrides.sharedBroker;
  }

  const steerFallbackTimeoutMs =
    overrides?.steerFallbackTimeoutMs ?? DEFAULT_STEER_FALLBACK_TIMEOUT_MS;
  const listenerLeaseMs = overrides?.listenerLeaseMs ?? DEFAULT_LISTENER_LEASE_MS;
  const states = new Map<ThreadId, ThreadInboxState>();

  const getOrCreateState = (threadId: ThreadId): ThreadInboxState => {
    let state = states.get(threadId);
    if (state === undefined) {
      state = {
        deliveries: new Map(),
        waiters: new Set(),
        verifiedWaiters: new Set(),
        lastListenerActivityMs: null,
        explicitlyActive: false,
      };
      states.set(threadId, state);
    }
    return state;
  };

  const hasVerifiedWaiterSync = (state: ThreadInboxState | undefined): boolean =>
    state !== undefined && state.verifiedWaiters.size > 0;

  const isListenerActiveAt = (state: ThreadInboxState | undefined, nowMs: number): boolean => {
    if (state === undefined) return false;
    if (state.verifiedWaiters.size > 0 || state.waiters.size > 0) return true;
    if (!state.explicitlyActive || state.lastListenerActivityMs === null) return false;
    return nowMs - state.lastListenerActivityMs <= listenerLeaseMs;
  };

  const hasPendingDeliverySync = (state: ThreadInboxState): boolean => {
    for (const entry of state.deliveries.values()) {
      if (entry.status === "pending") return true;
    }
    return false;
  };

  const cancelFallbackFiber = (entry: InternalDelivery): Effect.Effect<void> => {
    const fiber = entry.fallbackFiber;
    entry.fallbackFiber = undefined;
    return fiber === undefined ? Effect.void : Fiber.interrupt(fiber);
  };

  const wakeWaiters = (state: ThreadInboxState): Effect.Effect<void> => {
    if (state.waiters.size === 0) return Effect.void;
    const current = Array.from(state.waiters);
    state.waiters.clear();
    return Effect.forEach(current, (waiter) => Deferred.succeed(waiter, undefined), {
      discard: true,
    });
  };

  const acknowledgeEntries = Effect.fn("MailboxInboxBroker.acknowledgeEntries")(function* (
    threadId: ThreadId,
    deliveryIds?: ReadonlyArray<MailboxDeliveryId>,
    messageIds?: ReadonlyArray<MailboxMessageId>,
  ) {
    const state = states.get(threadId);
    if (state === undefined) return 0;
    const deliveryIdSet = new Set(deliveryIds ?? []);
    const messageIdSet = new Set(messageIds ?? []);
    if (deliveryIdSet.size === 0 && messageIdSet.size === 0) return 0;

    let count = 0;
    for (const [id, entry] of state.deliveries) {
      if (
        (deliveryIdSet.has(id) || messageIdSet.has(entry.payload.messageId)) &&
        entry.status !== "acknowledged" &&
        entry.status !== "steered_fallback"
      ) {
        entry.status = "acknowledged";
        yield* cancelFallbackFiber(entry);
        state.deliveries.delete(id);
        count += 1;
      }
    }
    return count;
  });

  const drainPending = Effect.fn("MailboxInboxBroker.drainPending")(function* (
    state: ThreadInboxState,
    limit: number,
    autoAck: boolean,
  ) {
    const pulled: AsyncInboxDelivery[] = [];
    let acked = 0;
    for (const [id, entry] of state.deliveries) {
      if (pulled.length >= limit) break;
      if (entry.status !== "pending") continue;
      if (autoAck) {
        entry.status = "acknowledged";
        yield* cancelFallbackFiber(entry);
        state.deliveries.delete(id);
        acked += 1;
        pulled.push({ ...entry.payload, acknowledged: true });
      } else {
        entry.status = "delivered_unacked";
        pulled.push({ ...entry.payload, acknowledged: false });
      }
    }
    return { pulled, acked };
  });

  const enqueueOrClassify: MailboxInboxBrokerShape["enqueueOrClassify"] = Effect.fn(
    "MailboxInboxBroker.enqueueOrClassify",
  )(function* (input) {
    const nowMs = yield* Clock.currentTimeMillis;
    const state = states.get(input.toThreadId);
    const active = input.requireVerifiedWaiter
      ? hasVerifiedWaiterSync(state)
      : isListenerActiveAt(state, nowMs);

    if (!active) {
      return input.urgent
        ? ({ mode: "requires_direct_steer" } as const)
        : ({ mode: "requires_chat_queue" } as const);
    }

    const targetState = getOrCreateState(input.toThreadId);
    const enqueuedAt = IsoDateTime.make(DateTime.formatIso(yield* DateTime.now));
    const sourceKind: AsyncInboxSourceKind = input.sourceKind ?? "mailbox";
    const payload: AsyncInboxDelivery = {
      deliveryId: input.deliveryId,
      messageId: input.messageId,
      postboxId: input.postboxId,
      fromThreadId: input.fromThreadId,
      externalSource: input.externalSource,
      fromLabel: input.fromLabel,
      fromLink: input.fromLink ?? null,
      toThreadId: input.toThreadId,
      subject: input.subject,
      compactSummary: input.compactSummary,
      deliveredText: input.deliveredText,
      message: input.deliveredText,
      sourceKind,
      triageAction: input.triageAction,
      urgent: input.urgent,
      enqueuedAt,
      acknowledged: false,
    };
    const entry: InternalDelivery = {
      payload,
      fallbackOnDisconnect: input.fallbackOnDisconnect ?? false,
      onSteerFallback: input.onSteerFallback,
      status: "pending",
      fallbackFiber: undefined,
    };
    targetState.deliveries.set(input.deliveryId, entry);

    const shouldArmFallback = input.urgent || input.armFallbackForNonUrgent === true;
    let fallbackArmed = false;
    if (shouldArmFallback) {
      fallbackArmed = true;
      const timerEffect = Effect.sleep(Duration.millis(steerFallbackTimeoutMs)).pipe(
        Effect.andThen(
          Effect.suspend(() => {
            if (entry.status === "acknowledged" || entry.status === "steered_fallback") {
              return Effect.void;
            }
            entry.status = "steered_fallback";
            entry.fallbackFiber = undefined;
            targetState.deliveries.delete(input.deliveryId);
            return input.onSteerFallback(payload);
          }),
        ),
      );
      entry.fallbackFiber = yield* Effect.forkIn(timerEffect, scope);
    }

    yield* wakeWaiters(targetState);

    return {
      mode: "async_inbox",
      delivery: payload,
      fallbackArmed,
    } as const;
  });

  const enqueueIncoming: MailboxInboxBrokerShape["enqueueIncoming"] = (input) =>
    enqueueOrClassify({
      deliveryId: input.deliveryId,
      messageId: input.messageId ?? MailboxMessageId.make(input.deliveryId),
      postboxId: input.postboxId ?? PostboxId.make(`inbox:${input.sourceKind}:${input.toThreadId}`),
      fromThreadId: input.fromThreadId,
      externalSource: input.externalSource,
      fromLabel: input.fromLabel,
      fromLink: input.fromLink,
      toThreadId: input.toThreadId,
      subject: input.subject,
      compactSummary: input.compactSummary,
      deliveredText: input.message,
      triageAction: input.triageAction ?? (input.urgent ? "forward" : "digest"),
      urgent: input.urgent,
      sourceKind: input.sourceKind,
      requireVerifiedWaiter: input.requireVerifiedWaiter,
      armFallbackForNonUrgent: input.armFallbackForNonUrgent,
      fallbackOnDisconnect: input.fallbackOnDisconnect,
      onSteerFallback: input.onSteerFallback,
    });

  const drainImmediate: MailboxInboxBrokerShape["drainImmediate"] = Effect.fn(
    "MailboxInboxBroker.drainImmediate",
  )(function* (input) {
    const state = getOrCreateState(input.threadId);
    const nowMs = yield* Clock.currentTimeMillis;

    const explicitlyAcked = yield* acknowledgeEntries(
      input.threadId,
      input.ackDeliveryIds,
      input.ackMessageIds,
    );

    if (input.unregister === true) {
      state.explicitlyActive = false;
      state.lastListenerActivityMs = null;
      return {
        messages: [],
        acknowledgedCount: NonNegativeInt.make(explicitlyAcked),
        listenerActive: hasVerifiedWaiterSync(state),
        verifiedListenerActive: hasVerifiedWaiterSync(state),
        steerFallbackTimeoutMs: NonNegativeInt.make(steerFallbackTimeoutMs),
      };
    }

    if (input.preserveListenerState !== true) {
      state.explicitlyActive = true;
      state.lastListenerActivityMs = nowMs;
    }

    const limit = Math.max(1, Math.min(100, input.limit ?? 20));
    const autoAck = input.autoAck ?? true;
    const immediate = yield* drainPending(state, limit, autoAck);
    const afterNowMs = yield* Clock.currentTimeMillis;
    if (immediate.pulled.length > 0 && input.preserveListenerState !== true) {
      state.lastListenerActivityMs = afterNowMs;
    }

    return {
      messages: immediate.pulled,
      acknowledgedCount: NonNegativeInt.make(explicitlyAcked + immediate.acked),
      listenerActive: isListenerActiveAt(state, afterNowMs),
      verifiedListenerActive: hasVerifiedWaiterSync(state),
      steerFallbackTimeoutMs: NonNegativeInt.make(steerFallbackTimeoutMs),
    };
  });

  const waitForDeliveries: MailboxInboxBrokerShape["waitForDeliveries"] = Effect.fn(
    "MailboxInboxBroker.waitForDeliveries",
  )(function* <StopReason = string>(
    input: WaitForDeliveriesInput<StopReason>,
  ): Effect.fn.Return<WaitForDeliveriesResult<StopReason>> {
    const state = getOrCreateState(input.threadId);
    const limit = Math.max(1, Math.min(100, input.limit ?? 20));
    const autoAck = input.autoAck ?? false;
    const hasTimeout = input.timeoutMs !== undefined;
    const clampedTimeoutMs = hasTimeout
      ? Math.max(0, Math.min(MAX_RECEIVE_WAIT_MS, input.timeoutMs ?? 0))
      : undefined;
    const startMs = yield* Clock.currentTimeMillis;
    const deadlineMs = clampedTimeoutMs === undefined ? undefined : startMs + clampedTimeoutMs;

    const verifiedHandle = input.markVerifiedWaiter === true ? Symbol("verifiedWaiter") : undefined;
    if (verifiedHandle !== undefined) {
      state.verifiedWaiters.add(verifiedHandle);
      input.onVerifiedWaiterChange?.(true);
    }

    return yield* Effect.gen(function* () {
      while (true) {
        if (input.stopSignal !== undefined && (yield* Deferred.isDone(input.stopSignal))) {
          const reason = yield* Deferred.await(input.stopSignal);
          return {
            status: "stopped" as const,
            reason,
            steerFallbackTimeoutMs: NonNegativeInt.make(steerFallbackTimeoutMs),
          };
        }

        if (hasPendingDeliverySync(state)) {
          if (input.beforeDrain !== undefined) {
            const stopReason = yield* input.beforeDrain();
            if (stopReason !== undefined) {
              return {
                status: "stopped" as const,
                reason: stopReason,
                steerFallbackTimeoutMs: NonNegativeInt.make(steerFallbackTimeoutMs),
              };
            }
          }
          const drained = yield* drainPending(state, limit, autoAck);
          if (drained.pulled.length > 0) {
            return {
              status: "messages" as const,
              messages: drained.pulled,
              acknowledgedCount: NonNegativeInt.make(drained.acked),
              steerFallbackTimeoutMs: NonNegativeInt.make(steerFallbackTimeoutMs),
            };
          }
        }

        let remainingMs: number | undefined;
        if (deadlineMs !== undefined) {
          const nowMs = yield* Clock.currentTimeMillis;
          remainingMs = deadlineMs - nowMs;
          if (remainingMs <= 0) {
            return {
              status: "timeout" as const,
              steerFallbackTimeoutMs: NonNegativeInt.make(steerFallbackTimeoutMs),
            };
          }
        }

        const waiter = yield* Deferred.make<void>();
        state.waiters.add(waiter);

        type RaceOutcome =
          | { readonly _tag: "message" }
          | { readonly _tag: "stopped"; readonly reason: StopReason }
          | { readonly _tag: "timeout" };

        const messageWait: Effect.Effect<RaceOutcome> = Deferred.await(waiter).pipe(
          Effect.as<RaceOutcome>({ _tag: "message" }),
        );
        const stopWait: Effect.Effect<RaceOutcome> =
          input.stopSignal === undefined
            ? Effect.never
            : Deferred.await(input.stopSignal).pipe(
                Effect.map((reason): RaceOutcome => ({ _tag: "stopped", reason })),
              );
        const timeoutWait: Effect.Effect<RaceOutcome> =
          remainingMs === undefined
            ? Effect.never
            : Effect.sleep(Duration.millis(remainingMs)).pipe(
                Effect.as<RaceOutcome>({ _tag: "timeout" }),
              );

        const raceResult = yield* Effect.raceFirst(
          messageWait,
          Effect.raceFirst(stopWait, timeoutWait),
        ).pipe(
          Effect.ensuring(
            Effect.sync(() => {
              state.waiters.delete(waiter);
            }),
          ),
        );

        if (raceResult._tag === "stopped") {
          return {
            status: "stopped" as const,
            reason: raceResult.reason,
            steerFallbackTimeoutMs: NonNegativeInt.make(steerFallbackTimeoutMs),
          };
        }
        if (raceResult._tag === "timeout") {
          if (hasPendingDeliverySync(state)) continue;
          return {
            status: "timeout" as const,
            steerFallbackTimeoutMs: NonNegativeInt.make(steerFallbackTimeoutMs),
          };
        }
      }
    }).pipe(
      Effect.ensuring(
        Effect.sync(() => {
          if (verifiedHandle !== undefined) {
            state.verifiedWaiters.delete(verifiedHandle);
            input.onVerifiedWaiterChange?.(false);
          }
        }),
      ),
    );
  });

  const flushFallbackOnDisconnect: MailboxInboxBrokerShape["flushFallbackOnDisconnect"] = Effect.fn(
    "MailboxInboxBroker.flushFallbackOnDisconnect",
  )(function* (threadId, options) {
    const state = states.get(threadId);
    if (state === undefined) return 0;
    if (options?.force !== true && state.verifiedWaiters.size > 0) return 0;

    const toFlush: Array<[MailboxDeliveryId, InternalDelivery]> = [];
    for (const [id, entry] of state.deliveries) {
      if (entry.status === "pending" && entry.fallbackOnDisconnect) {
        toFlush.push([id, entry]);
      }
    }
    let flushed = 0;
    for (const [id, entry] of toFlush) {
      if (entry.status !== "pending") continue;
      entry.status = "steered_fallback";
      yield* cancelFallbackFiber(entry);
      state.deliveries.delete(id);
      yield* entry.onSteerFallback(entry.payload);
      flushed += 1;
    }
    return flushed;
  });

  return {
    steerFallbackTimeoutMs,

    hasActiveListener: (threadId) =>
      Clock.currentTimeMillis.pipe(
        Effect.map((nowMs) => isListenerActiveAt(states.get(threadId), nowMs)),
      ),

    hasVerifiedWaiter: (threadId) => Effect.sync(() => hasVerifiedWaiterSync(states.get(threadId))),

    pendingCount: (threadId) =>
      Effect.sync(() => {
        const state = states.get(threadId);
        if (state === undefined) return 0;
        let count = 0;
        for (const entry of state.deliveries.values()) {
          if (entry.status === "pending" || entry.status === "delivered_unacked") {
            count += 1;
          }
        }
        return count;
      }),

    getPendingDeliveries: (threadId) =>
      Effect.sync(() => {
        const state = states.get(threadId);
        if (state === undefined) return [];
        const items: AsyncInboxDelivery[] = [];
        for (const entry of state.deliveries.values()) {
          if (entry.status === "pending" || entry.status === "delivered_unacked") {
            items.push(entry.payload);
          }
        }
        return items;
      }),

    enqueueOrClassify,
    enqueueIncoming,

    receive: Effect.fn("MailboxInboxBroker.receive")(function* (input) {
      const state = getOrCreateState(input.threadId);
      const nowMs = yield* Clock.currentTimeMillis;

      const explicitlyAcked = yield* acknowledgeEntries(
        input.threadId,
        input.ackDeliveryIds,
        input.ackMessageIds,
      );

      if (input.unregister === true) {
        state.explicitlyActive = false;
        state.lastListenerActivityMs = null;
        return {
          messages: [],
          acknowledgedCount: NonNegativeInt.make(explicitlyAcked),
          listenerActive: false,
          timedOut: false,
          steerFallbackTimeoutMs: NonNegativeInt.make(steerFallbackTimeoutMs),
        };
      }

      state.explicitlyActive = true;
      state.lastListenerActivityMs = nowMs;

      const limit = Math.max(1, Math.min(100, input.limit ?? 20));
      const autoAck = input.autoAck ?? true;

      const immediate = yield* drainPending(state, limit, autoAck);
      if (immediate.pulled.length > 0) {
        state.lastListenerActivityMs = yield* Clock.currentTimeMillis;
        return {
          messages: immediate.pulled,
          acknowledgedCount: NonNegativeInt.make(explicitlyAcked + immediate.acked),
          listenerActive: true,
          timedOut: false,
          steerFallbackTimeoutMs: NonNegativeInt.make(steerFallbackTimeoutMs),
        };
      }

      const waitMs = Math.max(0, Math.min(MAX_RECEIVE_WAIT_MS, input.waitMs ?? 0));
      if (waitMs === 0) {
        return {
          messages: [],
          acknowledgedCount: NonNegativeInt.make(explicitlyAcked),
          listenerActive: true,
          timedOut: false,
          steerFallbackTimeoutMs: NonNegativeInt.make(steerFallbackTimeoutMs),
        };
      }

      const waiter = yield* Deferred.make<void>();
      state.waiters.add(waiter);
      const woke = yield* Effect.raceFirst(
        Deferred.await(waiter).pipe(Effect.as(true)),
        Effect.sleep(Duration.millis(waitMs)).pipe(Effect.as(false)),
      ).pipe(
        Effect.ensuring(
          Effect.sync(() => {
            state.waiters.delete(waiter);
          }),
        ),
      );

      state.lastListenerActivityMs = yield* Clock.currentTimeMillis;
      const afterWait = yield* drainPending(state, limit, autoAck);
      return {
        messages: afterWait.pulled,
        acknowledgedCount: NonNegativeInt.make(explicitlyAcked + afterWait.acked),
        listenerActive: true,
        timedOut: !woke && afterWait.pulled.length === 0,
        steerFallbackTimeoutMs: NonNegativeInt.make(steerFallbackTimeoutMs),
      };
    }),

    drainImmediate,
    waitForDeliveries,

    acknowledge: ({ threadId, deliveryIds, messageIds }) =>
      acknowledgeEntries(threadId, deliveryIds, messageIds),

    flushFallbackOnDisconnect,

    unregisterListener: (threadId) =>
      Effect.sync(() => {
        const state = states.get(threadId);
        if (state !== undefined) {
          state.explicitlyActive = false;
          state.lastListenerActivityMs = null;
        }
      }),
  };
}
