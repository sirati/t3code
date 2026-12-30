import { describe, expect, it } from "@effect/vitest";
import {
  MailboxDeliveryId,
  type MailboxInboxDelivery,
  MailboxMessageId,
  PostboxId,
} from "@t3tools/contracts/agentCity";
import { ThreadId } from "@t3tools/contracts/baseSchemas";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as TestClock from "effect/testing/TestClock";

import { DEFAULT_STEER_FALLBACK_TIMEOUT_MS, makeMailboxInboxBroker } from "./MailboxInboxBroker.ts";

describe("MailboxInboxBroker", () => {
  it.effect("requires direct steer/queue when no async receiver is active", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const scope = yield* Effect.scope;
        const broker = makeMailboxInboxBroker(scope);
        const owner = ThreadId.make("thread:main-1");

        const urgentOutcome = yield* broker.enqueueOrClassify({
          deliveryId: MailboxDeliveryId.make("del:1"),
          messageId: MailboxMessageId.make("msg:1"),
          postboxId: PostboxId.make("postbox:1"),
          fromThreadId: ThreadId.make("thread:sender"),
          externalSource: null,
          fromLabel: "Worker",
          toThreadId: owner,
          subject: "Urgent",
          compactSummary: "Worker hit a blocker.",
          deliveredText: "Blocker details",
          triageAction: "forward",
          urgent: true,
          onSteerFallback: () => Effect.void,
        });
        expect(urgentOutcome.mode).toBe("requires_direct_steer");

        const nonUrgentOutcome = yield* broker.enqueueOrClassify({
          deliveryId: MailboxDeliveryId.make("del:2"),
          messageId: MailboxMessageId.make("msg:2"),
          postboxId: PostboxId.make("postbox:1"),
          fromThreadId: ThreadId.make("thread:sender"),
          externalSource: null,
          fromLabel: "Worker",
          toThreadId: owner,
          subject: "FYI",
          compactSummary: "Worker made progress.",
          deliveredText: "Progress details",
          triageAction: "trim",
          urgent: false,
          onSteerFallback: () => Effect.void,
        });
        expect(nonUrgentOutcome.mode).toBe("requires_chat_queue");
      }),
    ),
  );

  it.effect(
    "delivers urgent mail to an active blocking receiver non-disruptively and cancels 1-minute steer fallback",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const scope = yield* Effect.scope;
          const broker = makeMailboxInboxBroker(scope);
          const owner = ThreadId.make("thread:main-2");
          const steeredFallbacks: MailboxInboxDelivery[] = [];

          // Start an active blocking receive waiter.
          const waiterFiber = yield* Effect.forkChild(
            broker.receive({
              threadId: owner,
              waitMs: 30_000,
              autoAck: true,
            }),
          );
          yield* Effect.yieldNow;

          expect(yield* broker.hasActiveListener(owner)).toBe(true);

          const outcome = yield* broker.enqueueOrClassify({
            deliveryId: MailboxDeliveryId.make("del:urgent-1"),
            messageId: MailboxMessageId.make("msg:urgent-1"),
            postboxId: PostboxId.make("postbox:2"),
            fromThreadId: ThreadId.make("thread:sender"),
            externalSource: null,
            fromLabel: "Implementer",
            toThreadId: owner,
            subject: "Blocker",
            compactSummary: "Implementer needs clarification on schema.",
            deliveredText: "Raw urgent message",
            triageAction: "forward",
            urgent: true,
            onSteerFallback: (delivery) =>
              Effect.sync(() => {
                steeredFallbacks.push(delivery);
              }),
          });

          expect(outcome.mode).toBe("async_inbox");
          const received = yield* Fiber.join(waiterFiber);
          expect(received.timedOut).toBe(false);
          expect(received.messages).toHaveLength(1);
          expect(received.messages[0]?.messageId).toBe(MailboxMessageId.make("msg:urgent-1"));
          expect(received.messages[0]?.acknowledged).toBe(true);
          expect(received.steerFallbackTimeoutMs).toBe(DEFAULT_STEER_FALLBACK_TIMEOUT_MS);

          // Advance well past 1 minute: fallback MUST NOT fire because message was already handled.
          yield* TestClock.adjust(Duration.seconds(90));
          yield* Effect.yieldNow;
          expect(steeredFallbacks).toHaveLength(0);
        }),
      ),
  );

  it.effect(
    "falls back to steering into chat after 1 minute if an active poller does not handle an urgent delivery",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const scope = yield* Effect.scope;
          const broker = makeMailboxInboxBroker(scope);
          const owner = ThreadId.make("thread:main-3");
          const steeredFallbacks: MailboxInboxDelivery[] = [];

          // Register active poller lease via immediate receive poll.
          const initialPoll = yield* broker.receive({ threadId: owner, waitMs: 0 });
          expect(initialPoll.listenerActive).toBe(true);
          expect(initialPoll.messages).toHaveLength(0);

          const outcome = yield* broker.enqueueOrClassify({
            deliveryId: MailboxDeliveryId.make("del:urgent-unhandled"),
            messageId: MailboxMessageId.make("msg:urgent-unhandled"),
            postboxId: PostboxId.make("postbox:3"),
            fromThreadId: ThreadId.make("thread:sender"),
            externalSource: null,
            fromLabel: "Implementer",
            toThreadId: owner,
            subject: "Crash",
            compactSummary: "Server crashed during migration.",
            deliveredText: "Full crash details",
            triageAction: "forward",
            urgent: true,
            onSteerFallback: (delivery) =>
              Effect.sync(() => {
                steeredFallbacks.push(delivery);
              }),
          });
          expect(outcome.mode).toBe("async_inbox");
          if (outcome.mode === "async_inbox") {
            expect(outcome.fallbackArmed).toBe(true);
          }

          // At 59 seconds, still waiting in inbox (not steered yet).
          yield* TestClock.adjust(Duration.seconds(59));
          yield* Effect.yieldNow;
          expect(steeredFallbacks).toHaveLength(0);

          // At 60 seconds (1 minute), fallback fires and steers directly into chat!
          yield* TestClock.adjust(Duration.seconds(1));
          yield* Effect.yieldNow;
          expect(steeredFallbacks).toHaveLength(1);
          expect(steeredFallbacks[0]?.messageId).toBe(
            MailboxMessageId.make("msg:urgent-unhandled"),
          );
          expect(yield* broker.pendingCount(owner)).toBe(0);
        }),
      ),
  );

  it.effect(
    "respects explicit ack mode (autoAck: false) and never falls back to steer for non-urgent deliveries",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const scope = yield* Effect.scope;
          const broker = makeMailboxInboxBroker(scope);
          const owner = ThreadId.make("thread:main-4");
          const steeredFallbacks: MailboxInboxDelivery[] = [];

          // Register poller.
          yield* broker.receive({ threadId: owner, waitMs: 0 });

          // Enqueue one urgent + one non-urgent delivery.
          yield* broker.enqueueOrClassify({
            deliveryId: MailboxDeliveryId.make("del:ack-1"),
            messageId: MailboxMessageId.make("msg:ack-1"),
            postboxId: PostboxId.make("postbox:4"),
            fromThreadId: null,
            externalSource: "ci-bot",
            fromLabel: "ci-bot",
            toThreadId: owner,
            subject: "Alert",
            compactSummary: "Deployment check failed.",
            deliveredText: "Deployment alert",
            triageAction: "forward",
            urgent: true,
            onSteerFallback: (delivery) =>
              Effect.sync(() => {
                steeredFallbacks.push(delivery);
              }),
          });
          yield* broker.enqueueOrClassify({
            deliveryId: MailboxDeliveryId.make("del:non-urgent-1"),
            messageId: MailboxMessageId.make("msg:non-urgent-1"),
            postboxId: PostboxId.make("postbox:4"),
            fromThreadId: null,
            externalSource: "ci-bot",
            fromLabel: "ci-bot",
            toThreadId: owner,
            subject: "Digest",
            compactSummary: "Nightly summary ready.",
            deliveredText: "Digest body",
            triageAction: "trim",
            urgent: false,
            onSteerFallback: (delivery) =>
              Effect.sync(() => {
                steeredFallbacks.push(delivery);
              }),
          });

          // Pull without autoAck, then explicitly acknowledge urgent one at 30s.
          const pulled = yield* broker.receive({
            threadId: owner,
            waitMs: 0,
            autoAck: false,
          });
          expect(pulled.messages).toHaveLength(2);
          expect(pulled.messages.every((m) => !m.acknowledged)).toBe(true);

          yield* TestClock.adjust(Duration.seconds(30));
          const ackRes = yield* broker.receive({
            threadId: owner,
            waitMs: 0,
            ackMessageIds: [MailboxMessageId.make("msg:ack-1")],
          });
          expect(ackRes.acknowledgedCount).toBe(1);

          // Advance past 2 minutes: urgent was acked, non-urgent never falls back to steer.
          yield* TestClock.adjust(Duration.minutes(2));
          yield* Effect.yieldNow;
          expect(steeredFallbacks).toHaveLength(0);

          // Unregistering immediately switches urgent deliveries back to direct steer.
          const unreg = yield* broker.receive({ threadId: owner, unregister: true });
          expect(unreg.listenerActive).toBe(false);
          const afterUnreg = yield* broker.enqueueOrClassify({
            deliveryId: MailboxDeliveryId.make("del:after-unreg"),
            messageId: MailboxMessageId.make("msg:after-unreg"),
            postboxId: PostboxId.make("postbox:4"),
            fromThreadId: null,
            externalSource: "ci-bot",
            fromLabel: "ci-bot",
            toThreadId: owner,
            subject: "Now urgent",
            compactSummary: "Immediate issue.",
            deliveredText: "Immediate details",
            triageAction: "forward",
            urgent: true,
            onSteerFallback: () => Effect.void,
          });
          expect(afterUnreg.mode).toBe("requires_direct_steer");
        }),
      ),
  );

  it.effect(
    "supports general incoming messages requiring a verified waiter, beforeDrain guards, and disconnect fallback",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const scope = yield* Effect.scope;
          const broker = makeMailboxInboxBroker(scope);
          const owner = ThreadId.make("thread:main-general");
          const fallbacks: MailboxInboxDelivery[] = [];

          // Legacy poll alone must NOT satisfy requireVerifiedWaiter.
          yield* broker.receive({ threadId: owner, waitMs: 0 });
          expect(yield* broker.hasActiveListener(owner)).toBe(true);
          expect(yield* broker.hasVerifiedWaiter(owner)).toBe(false);

          const rejectedWithoutVerified = yield* broker.enqueueIncoming({
            deliveryId: MailboxDeliveryId.make("inbx:no-verified"),
            sourceKind: "thread_send",
            fromThreadId: ThreadId.make("thread:peer"),
            externalSource: null,
            fromLabel: "Peer Agent",
            fromLink: "[Peer Agent](t3-thread://env/thread:peer)",
            toThreadId: owner,
            subject: null,
            compactSummary: null,
            message: "Needs a verified HTTP listener",
            urgent: true,
            requireVerifiedWaiter: true,
            fallbackOnDisconnect: true,
            onSteerFallback: (delivery) =>
              Effect.sync(() => {
                fallbacks.push(delivery);
              }),
          });
          expect(rejectedWithoutVerified.mode).toBe("requires_direct_steer");

          // Start a verified waiter with autoAck: false.
          const waitFiber = yield* Effect.forkChild(
            broker.waitForDeliveries({
              threadId: owner,
              markVerifiedWaiter: true,
              autoAck: false,
            }),
          );
          yield* Effect.yieldNow;
          expect(yield* broker.hasVerifiedWaiter(owner)).toBe(true);

          const accepted = yield* broker.enqueueIncoming({
            deliveryId: MailboxDeliveryId.make("inbx:thread-send-1"),
            sourceKind: "thread_send",
            fromThreadId: ThreadId.make("thread:peer"),
            externalSource: null,
            fromLabel: "Peer Agent",
            fromLink: "[Peer Agent](t3-thread://env/thread:peer)",
            toThreadId: owner,
            subject: null,
            compactSummary: null,
            message: "Sync up on API change",
            urgent: false,
            requireVerifiedWaiter: true,
            armFallbackForNonUrgent: true,
            fallbackOnDisconnect: true,
            onSteerFallback: (delivery) =>
              Effect.sync(() => {
                fallbacks.push(delivery);
              }),
          });
          expect(accepted.mode).toBe("async_inbox");
          if (accepted.mode === "async_inbox") {
            expect(accepted.fallbackArmed).toBe(true);
            expect(accepted.delivery.sourceKind).toBe("thread_send");
            expect(accepted.delivery.fromLink).toBe("[Peer Agent](t3-thread://env/thread:peer)");
            expect(accepted.delivery.message).toBe("Sync up on API change");
          }

          const waitResult = yield* Fiber.join(waitFiber);
          expect(waitResult.status).toBe("messages");
          if (waitResult.status === "messages") {
            expect(waitResult.messages).toHaveLength(1);
            expect(waitResult.messages[0]?.sourceKind).toBe("thread_send");
            expect(waitResult.messages[0]?.acknowledged).toBe(false);
          }

          // Acknowledge cancels the armed fallback timer.
          const acked = yield* broker.acknowledge({
            threadId: owner,
            deliveryIds: [MailboxDeliveryId.make("inbx:thread-send-1")],
          });
          expect(acked).toBe(1);
          yield* TestClock.adjust(Duration.seconds(70));
          yield* Effect.yieldNow;
          expect(fallbacks).toHaveLength(0);

          // Test beforeDrain guard blocking delivery + flushFallbackOnDisconnect.
          const blockedWaiter = yield* Effect.forkChild(
            broker.waitForDeliveries({
              threadId: owner,
              markVerifiedWaiter: true,
              autoAck: false,
              beforeDrain: () => Effect.succeed("subagent_rejected" as const),
            }),
          );
          yield* Effect.yieldNow;

          const queuedForDisconnect = yield* broker.enqueueIncoming({
            deliveryId: MailboxDeliveryId.make("inbx:disconnect-1"),
            sourceKind: "external_tool",
            fromThreadId: null,
            externalSource: "ci-mcp",
            fromLabel: "ci-mcp",
            fromLink: null,
            toThreadId: owner,
            subject: "Build alert",
            compactSummary: null,
            message: "Build failed on main",
            urgent: true,
            requireVerifiedWaiter: true,
            fallbackOnDisconnect: true,
            onSteerFallback: (delivery) =>
              Effect.sync(() => {
                fallbacks.push(delivery);
              }),
          });
          expect(queuedForDisconnect.mode).toBe("async_inbox");

          const blockedResult = yield* Fiber.join(blockedWaiter);
          expect(blockedResult.status).toBe("stopped");
          if (blockedResult.status === "stopped") {
            expect(blockedResult.reason).toBe("subagent_rejected");
          }
          // Message was NOT drained to the blocked waiter.
          expect(yield* broker.pendingCount(owner)).toBe(1);

          // Flushing on disconnect dispatches the unread message immediately and prevents duplicate timer fire.
          const flushed = yield* broker.flushFallbackOnDisconnect(owner);
          expect(flushed).toBe(1);
          expect(fallbacks).toHaveLength(1);
          expect(fallbacks[0]?.deliveryId).toBe(MailboxDeliveryId.make("inbx:disconnect-1"));

          yield* TestClock.adjust(Duration.seconds(70));
          yield* Effect.yieldNow;
          expect(fallbacks).toHaveLength(1);

          // sharedBroker config override returns the exact same broker instance.
          const bridged = makeMailboxInboxBroker(scope, { sharedBroker: broker });
          expect(bridged).toBe(broker);
        }),
      ),
  );
});
