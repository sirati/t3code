import { expect, it } from "@effect/vitest";
import { AgentCityId, MailboxMessageId, PostboxId } from "@t3tools/contracts/agentCity";
import {
  IsoDateTime,
  ProjectId,
  RunId,
  ThreadId,
  TrimmedNonEmptyString,
} from "@t3tools/contracts/baseSchemas";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as AgentCityStore from "./AgentCityStore.ts";

const layerTest = AgentCityStore.layer.pipe(
  Layer.provide(NodeSqliteClient.layer({ filename: ":memory:" })),
);

it.layer(layerTest)("AgentCityStore", (it) => {
  it.effect("persists and queries cities, workers, postbox routes, and mailbox UUIDs", () =>
    Effect.gen(function* () {
      const store = yield* AgentCityStore.AgentCityStore;
      const now = IsoDateTime.make("2026-12-13T18:00:00.000Z");
      const cityId = AgentCityId.make("city:test-1");
      const projectId = ProjectId.make("project:alpha");
      const mainThread = ThreadId.make("thread:main-1");
      const researchThread = ThreadId.make("thread:research-1");
      const keepOnTrackThread = ThreadId.make("thread:kot-1");
      const postboxThread = ThreadId.make("thread:postbox-1");
      const postboxId = PostboxId.make("postbox:city:test-1:keep_on_track");

      yield* store.createCity({
        id: cityId,
        name: "Alpha City",
        projectId,
        rootThreadId: mainThread,
        triageModelSelection: null,
        now,
        workers: [
          {
            role: "main",
            label: TrimmedNonEmptyString.make("[Main] Alpha City"),
            threadId: mainThread,
            parentThreadId: null,
            createdAt: now,
          },
          {
            role: "research",
            label: TrimmedNonEmptyString.make("[Research] Alpha City"),
            threadId: researchThread,
            parentThreadId: mainThread,
            createdAt: now,
          },
          {
            role: "keep_on_track",
            label: TrimmedNonEmptyString.make("[Keep-on-Track] Alpha City"),
            threadId: keepOnTrackThread,
            parentThreadId: mainThread,
            postboxId,
            createdAt: now,
          },
          {
            role: "postbox",
            label: TrimmedNonEmptyString.make("[Postbox] Alpha City"),
            threadId: postboxThread,
            parentThreadId: mainThread,
            createdAt: now,
          },
        ],
        routes: [
          {
            postboxId,
            cityId,
            fromRole: "implementer",
            toRole: "keep_on_track",
            toThreadId: keepOnTrackThread,
            baseThreadId: postboxThread,
            enabled: true,
            createdAt: now,
          },
        ],
      });

      const byId = yield* store.getCityById(cityId);
      expect(byId?.name).toBe("Alpha City");
      expect(byId?.workers).toHaveLength(4);
      expect(byId?.routes).toHaveLength(1);

      const byWorkerThread = yield* store.getCityByThreadId(researchThread);
      expect(byWorkerThread?.id).toBe(cityId);

      const listed = yield* store.listCities(projectId);
      expect(listed.map((c) => c.id)).toEqual([cityId]);

      const route = yield* store.findRouteForRecipient(keepOnTrackThread);
      expect(route?.postboxId).toBe(postboxId);

      const messageId = MailboxMessageId.make("550e8400-e29b-41d4-a716-446655440001");
      yield* store.insertMailboxMessage({
        id: messageId,
        postboxId,
        cityId,
        fromThreadId: mainThread,
        toThreadId: keepOnTrackThread,
        subject: "Roadmap sync",
        rawBody: "Detailed multi-paragraph status report about milestone 2.",
        createdAt: now,
      });

      yield* store.updateMailboxTriage({
        id: messageId,
        triageAction: "digest",
        triageSummary: "Milestone 2 on schedule.",
        triageReason: "Routine progress digest.",
        deliveredAt: now,
        deliveredRunId: RunId.make("run:delivered-1"),
      });

      const fetched = yield* store.getMailboxMessage(messageId);
      expect(fetched?.triageAction).toBe("digest");
      expect(fetched?.triageSummary).toBe("Milestone 2 on schedule.");
      expect(fetched?.rawBody).toContain("Detailed multi-paragraph status report");

      const messages = yield* store.listMailboxMessages({ cityId, limit: 10 });
      expect(messages.map((m) => m.id)).toEqual([messageId]);
    }),
  );
});
