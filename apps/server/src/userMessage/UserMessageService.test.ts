import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { expect, it } from "@effect/vitest";
import { EventId, MessageId, ProjectId, RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2AppThread,
  OrchestrationV2DomainEvent,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as TestClock from "effect/testing/TestClock";

import {
  isUserMessageId,
  type UserMessageRecord,
} from "../../../../packages/contracts/src/userMessage.ts";
import * as EventSink from "../orchestration-v2/EventSink.ts";
import { runMigrations } from "../persistence/Migrations.ts";
import * as OrchestrationEventStore from "../persistence/OrchestrationEventStore.ts";
import * as UserMessageService from "./UserMessageService.ts";

function words(count: number, prefix = "word"): string {
  return Array.from({ length: count }, (_, index) => `${prefix}${index + 1}`).join(" ");
}

function makeHarness(options?: {
  readonly config?: Partial<UserMessageService.UserMessageServiceConfig>;
}) {
  const writtenEvents: Array<OrchestrationV2DomainEvent> = [];
  const notified: Array<UserMessageRecord> = [];
  const dismissedNotifications: Array<{
    readonly messageId: MessageId;
    readonly threadId: ThreadId;
  }> = [];

  const fakeEventSink = EventSink.EventSinkV2.of({
    write: (input: Parameters<EventSink.EventSinkV2Shape["write"]>[0]) =>
      Effect.sync(() => {
        writtenEvents.push(...input.events);
        return input.events.map((event, index) => ({
          sequence: writtenEvents.length + index,
          commandId: null,
          event,
        }));
      }),
  } as unknown as EventSink.EventSinkV2Shape);

  let serviceLayer = UserMessageService.layer.pipe(
    Layer.provide(Layer.succeed(EventSink.EventSinkV2, fakeEventSink)),
    Layer.provide(NodeCrypto.layer),
    Layer.provide(
      Layer.succeed(UserMessageService.UserMessageNotifier, {
        notify: (record) =>
          Effect.sync(() => {
            notified.push(record);
          }),
        onUrgentDismissed: (entry) =>
          Effect.sync(() => {
            dismissedNotifications.push(entry);
          }),
      }),
    ),
  );

  if (options?.config !== undefined) {
    serviceLayer = serviceLayer.pipe(
      Layer.provide(
        Layer.succeed(UserMessageService.UserMessageServiceConfigOverride, options.config),
      ),
    );
  }

  return {
    writtenEvents,
    notified,
    dismissedNotifications,
    layer: serviceLayer,
  };
}

it.effect(
  "sends status_update, requesting_feedback, and urgent messages directly and emits notifications",
  () => {
    const harness = makeHarness();
    const threadId = ThreadId.make("thread:user-msg-direct");
    const runId = RunId.make("run:anchor-1");

    return Effect.gen(function* () {
      const service = yield* UserMessageService.UserMessageService;

      // 1. status_update
      const statusResult = yield* service.submitMessage({
        threadId,
        threadTitle: "Checkout reliability",
        anchorRunId: runId,
        kind: "status_update",
        executiveSummary: "Checkout retries now recover without duplicate charges.",
        mainAchievement:
          "Payments now retry transient gateway outages safely and keep the customer cart intact.",
      });
      expect(statusResult.status).toBe("sent");
      if (statusResult.status !== "sent") return;
      expect(statusResult.kind).toBe("status_update");
      expect(statusResult.urgent).toBe(false);
      expect(isUserMessageId(statusResult.messageId)).toBe(true);
      expect(statusResult.softLimitWarnings).toBeUndefined();
      expect(yield* service.isThreadUrgent(threadId)).toBe(false);

      // 2. requesting_feedback with soft-limit overage (12 words summary, accepted with soft warning)
      const feedbackResult = yield* service.submitMessage({
        threadId,
        threadTitle: "Checkout reliability",
        anchorRunId: runId,
        kind: "requesting_feedback",
        executiveSummary:
          "We found two payment retry options and need your choice before shipping.",
        problem: "Fallback payment gateways have different settlement delays.",
        why: "Choosing the wrong default affects daily payout timing.",
        suggestedSolution: "Use Gateway A as primary and Gateway B only after two failures.",
        details: words(350, "analysis"),
      });
      expect(feedbackResult.status).toBe("sent");
      if (feedbackResult.status !== "sent") return;
      expect(feedbackResult.kind).toBe("requesting_feedback");
      expect(feedbackResult.urgent).toBe(false);
      expect(feedbackResult.softLimitWarnings?.map((warning) => warning.field)).toEqual([
        "executiveSummary",
      ]);

      // 3. urgent
      const urgentResult = yield* service.submitMessage({
        threadId,
        threadTitle: "Checkout reliability",
        anchorRunId: runId,
        kind: "urgent",
        executiveSummary: "Production payment webhook signing key expired.",
        problem: "Incoming payment confirmations are failing signature checks.",
        why: "Orders remain stuck in pending until the key is rotated.",
        suggestedSolution: "Rotate the webhook secret now and replay failed events.",
        details: "First failure observed at 10:14 UTC across all checkout regions.",
      });
      expect(urgentResult.status).toBe("sent");
      if (urgentResult.status !== "sent") return;
      expect(urgentResult.kind).toBe("urgent");
      expect(urgentResult.urgent).toBe(true);

      // Persisted 2 events (message.updated + turn-item.updated) per sent message = 6 events total.
      expect(harness.writtenEvents).toHaveLength(6);
      expect(
        harness.writtenEvents.filter((event) => event.type === "message.updated"),
      ).toHaveLength(3);
      expect(
        harness.writtenEvents.filter((event) => event.type === "turn-item.updated"),
      ).toHaveLength(3);
      expect(harness.notified).toHaveLength(3);
      expect(harness.notified[2]?.urgent).toBe(true);
      expect(harness.notified[2]?.threadTitle).toBe("Checkout reliability");

      // Urgent tracking + dismissal.
      expect(yield* service.isThreadUrgent(threadId)).toBe(true);
      expect((yield* service.listUrgentMessages()).map((item) => item.messageId)).toEqual([
        urgentResult.messageId,
      ]);
      expect(
        (yield* service.listUrgentMessagesForThread(threadId)).map((item) => item.messageId),
      ).toEqual([urgentResult.messageId]);

      const dismissed = yield* service.dismissUrgentMessage(urgentResult.messageId);
      expect(dismissed).toBe(true);
      expect(yield* service.isThreadUrgent(threadId)).toBe(false);
      expect(yield* service.listUrgentMessages()).toEqual([]);
      expect(harness.dismissedNotifications).toEqual([
        { messageId: urgentResult.messageId, threadId },
      ]);
      // Dismissing again returns false.
      expect(yield* service.dismissUrgentMessage(urgentResult.messageId)).toBe(false);
    }).pipe(Effect.provide(harness.layer));
  },
);

it.effect(
  "saves draft on >2x overlimit, patches ONLY rejected fields via editDraft, and auto-sends once valid",
  () => {
    const harness = makeHarness();
    const threadId = ThreadId.make("thread:draft-flow");
    const otherThreadId = ThreadId.make("thread:other");

    return Effect.gen(function* () {
      const service = yield* UserMessageService.UserMessageService;

      const longDetails = words(450, "trace");
      const initial = yield* service.submitMessage({
        threadId,
        threadTitle: "Database migration",
        kind: "urgent",
        executiveSummary: words(25, "summary"),
        problem: words(85, "problem"),
        why: "Customer signups will fail during cutover.",
        suggestedSolution: "Pause writes for 30 seconds and run the backfill script.",
        details: longDetails,
      });

      expect(initial.status).toBe("needs_edit");
      if (initial.status !== "needs_edit") return;
      expect(initial.rejectedFields.map((item) => item.field)).toEqual([
        "executiveSummary",
        "problem",
      ]);
      expect(initial.acceptedFields).toEqual(["why", "suggestedSolution", "details"]);
      expect(initial.message).toContain(initial.draftMessageId);
      expect(initial.message).toContain("t3_message_user_edit");

      // Must NOT have persisted or notified yet!
      expect(harness.writtenEvents).toHaveLength(0);
      expect(harness.notified).toHaveLength(0);
      expect(yield* service.isThreadUrgent(threadId)).toBe(false);

      // Cross-thread edit must be refused.
      const crossThreadExit = yield* Effect.exit(
        service.editDraft({
          threadId: otherThreadId,
          draftMessageId: initial.draftMessageId,
          executiveSummary: "Short summary.",
        }),
      );
      expect(Exit.isFailure(crossThreadExit)).toBe(true);
      if (Exit.isFailure(crossThreadExit)) {
        const error = crossThreadExit.cause.reasons.find((reason) => reason._tag === "Fail");
        expect(error?._tag).toBe("Fail");
      }

      // Partial edit fixing ONLY executiveSummary leaves problem still rejected -> returns needs_edit again.
      const partialEdit = yield* service.editDraft({
        threadId,
        draftMessageId: initial.draftMessageId,
        executiveSummary: "Database migration needs approval.",
      });
      expect(partialEdit.status).toBe("needs_edit");
      if (partialEdit.status !== "needs_edit") return;
      expect(partialEdit.draftMessageId).toBe(initial.draftMessageId);
      expect(partialEdit.rejectedFields.map((item) => item.field)).toEqual(["problem"]);
      expect(partialEdit.acceptedFields).toEqual([
        "executiveSummary",
        "why",
        "suggestedSolution",
        "details",
      ]);
      expect(harness.writtenEvents).toHaveLength(0);

      // Final edit fixing ONLY problem preserves all earlier fields (including longDetails!) and sends immediately!
      const finalEdit = yield* service.editDraft({
        threadId,
        draftMessageId: initial.draftMessageId,
        problem: "Backfill query locks the users table under load.",
      });
      expect(finalEdit.status).toBe("sent");
      if (finalEdit.status !== "sent") return;
      expect(finalEdit.kind).toBe("urgent");
      expect(finalEdit.urgent).toBe(true);
      expect(finalEdit.threadId).toBe(threadId);

      // Draft removed after sending.
      expect(yield* service.getPendingDraft(initial.draftMessageId)).toBeUndefined();

      // Full message persisted and notified with untouched fields intact.
      expect(harness.writtenEvents).toHaveLength(2);
      expect(harness.notified).toHaveLength(1);
      const sentRecord = harness.notified[0]!;
      expect(sentRecord.content).toEqual({
        kind: "urgent",
        executiveSummary: "Database migration needs approval.",
        problem: "Backfill query locks the users table under load.",
        why: "Customer signups will fail during cutover.",
        suggestedSolution: "Pause writes for 30 seconds and run the backfill script.",
        details: longDetails,
      });
      expect(yield* service.isThreadUrgent(threadId)).toBe(true);
    }).pipe(Effect.provide(harness.layer));
  },
);

it.effect("enforces required fields per kind and expires stale drafts after TTL", () => {
  const harness = makeHarness({
    config: {
      draftTtlMs: 60_000,
      maxPendingDrafts: 2,
    },
  });
  const threadId = ThreadId.make("thread:ttl");

  return Effect.gen(function* () {
    const service = yield* UserMessageService.UserMessageService;

    // Missing details on requesting_feedback fails cleanly.
    const missingDetails = yield* Effect.exit(
      service.submitMessage({
        threadId,
        kind: "requesting_feedback",
        executiveSummary: "Need sign-off.",
        problem: "API response shape changed.",
        why: "Clients need migration guidance.",
        suggestedSolution: "Keep v1 endpoint for 30 days.",
      }),
    );
    expect(Exit.isFailure(missingDetails)).toBe(true);

    // Save a draft and advance TestClock past TTL -> draft expires cleanly.
    const saved = yield* service.submitMessage({
      threadId,
      kind: "status_update",
      executiveSummary: words(25, "over"),
      mainAchievement: "Shipped feature cleanly.",
    });
    expect(saved.status).toBe("needs_edit");
    if (saved.status !== "needs_edit") return;

    expect(yield* service.getPendingDraft(saved.draftMessageId)).toBeDefined();
    yield* TestClock.adjust(Duration.seconds(61));
    expect(yield* service.getPendingDraft(saved.draftMessageId)).toBeUndefined();

    const expiredEdit = yield* Effect.exit(
      service.editDraft({
        threadId,
        draftMessageId: saved.draftMessageId,
        executiveSummary: "Feature shipped.",
      }),
    );
    expect(Exit.isFailure(expiredEdit)).toBe(true);
  }).pipe(Effect.provide(harness.layer));
});

it.effect(
  "automatically dismisses urgent messages when thread.settled, thread.archived, or thread.deleted commits",
  () => {
    const sqliteLayer = NodeSqliteClient.layer({ filename: ":memory:" });
    const migratedLayer = Layer.effectDiscard(runMigrations()).pipe(
      Layer.provideMerge(sqliteLayer),
    );
    const eventStoreLayer = OrchestrationEventStore.layer.pipe(Layer.provideMerge(migratedLayer));
    const fakeEventSink = EventSink.EventSinkV2.of({
      write: (input: Parameters<EventSink.EventSinkV2Shape["write"]>[0]) =>
        Effect.succeed(
          input.events.map((event, index) => ({
            sequence: index + 1,
            commandId: null,
            event,
          })),
        ),
    } as unknown as EventSink.EventSinkV2Shape);

    return Effect.gen(function* () {
      const dismissedQueue = yield* Queue.unbounded<{
        readonly messageId: MessageId;
        readonly threadId: ThreadId;
      }>();

      const serviceLayer = UserMessageService.layer.pipe(
        Layer.provide(Layer.succeed(EventSink.EventSinkV2, fakeEventSink)),
        Layer.provide(NodeCrypto.layer),
        Layer.provide(eventStoreLayer),
        Layer.provide(
          Layer.succeed(UserMessageService.UserMessageNotifier, {
            notify: () => Effect.void,
            onUrgentDismissed: (entry) => Queue.offer(dismissedQueue, entry).pipe(Effect.asVoid),
          }),
        ),
      );
      const fullLayer = Layer.mergeAll(eventStoreLayer, serviceLayer);

      const makeThreadPayload = (
        threadId: ThreadId,
        overrides: Partial<OrchestrationV2AppThread> = {},
      ): OrchestrationV2AppThread => ({
        id: threadId,
        projectId: ProjectId.make("proj-urgent"),
        title: `Thread ${threadId}`,
        providerInstanceId: ProviderInstanceId.make("codex"),
        modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5" },
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        activeProviderThreadId: null,
        lineage: { rootThreadId: threadId, parentThreadId: null, relationshipToParent: null },
        forkedFrom: null,
        createdBy: "user",
        creationSource: "web",
        createdAt: DateTime.makeUnsafe("2026-04-20T10:00:00.000Z"),
        updatedAt: DateTime.makeUnsafe("2026-04-20T10:00:00.000Z"),
        archivedAt: null,
        settledOverride: null,
        settledAt: null,
        deletedAt: null,
        lastVisitedAt: null,
        pinnedAt: null,
        group: null,
        ...overrides,
      });

      return yield* Effect.gen(function* () {
        const service = yield* UserMessageService.UserMessageService;
        const eventStore = yield* OrchestrationEventStore.OrchestrationEventStore;

        const cases: ReadonlyArray<
          readonly [ThreadId, "thread.settled" | "thread.archived" | "thread.deleted"]
        > = [
          [ThreadId.make("thread:urgent-settle"), "thread.settled"],
          [ThreadId.make("thread:urgent-archive"), "thread.archived"],
          [ThreadId.make("thread:urgent-delete"), "thread.deleted"],
        ];

        let eventIndex = 0;
        for (const [threadId, eventType] of cases) {
          const sent = yield* service.submitMessage({
            threadId,
            kind: "urgent",
            executiveSummary: "Production issue needs action.",
            problem: "Critical worker stalled.",
            why: "Jobs are backing up.",
            suggestedSolution: "Restart the worker now.",
            details: "Full logs attached.",
          });
          expect(sent.status).toBe("sent");
          if (sent.status !== "sent") return;
          expect(yield* service.isThreadUrgent(threadId)).toBe(true);

          const occurredAt = DateTime.makeUnsafe("2026-04-20T10:30:00.000Z");
          const stored = yield* eventStore.appendAgentEvents({
            events: [
              {
                id: EventId.make(`evt-urgent-${++eventIndex}`),
                type: eventType,
                threadId,
                occurredAt,
                payload: makeThreadPayload(threadId, {
                  ...(eventType === "thread.settled"
                    ? { settledOverride: "settled", settledAt: occurredAt }
                    : {}),
                  ...(eventType === "thread.archived" ? { archivedAt: occurredAt } : {}),
                  ...(eventType === "thread.deleted" ? { deletedAt: occurredAt } : {}),
                }),
              },
            ],
          });
          yield* eventStore.publishCommitted(stored);

          const dismissed = yield* Queue.take(dismissedQueue);
          expect(dismissed).toEqual({ messageId: sent.messageId, threadId });
          expect(yield* service.isThreadUrgent(threadId)).toBe(false);
        }

        expect(yield* service.listUrgentMessages()).toEqual([]);
      }).pipe(Effect.provide(fullLayer));
    });
  },
);
