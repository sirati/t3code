import { ThreadId } from "@t3tools/contracts/baseSchemas";
import { describe, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";

import { PrimaryConnectionTarget, type PreparedConnection } from "../connection/model.ts";
import * as RpcHttp from "../rpc/http.ts";
import { fetchEnvironmentThreadDiff } from "./threadDiffHttp.ts";

const TARGET = new PrimaryConnectionTarget({
  environmentId: "environment-diff" as never,
  label: "Diff",
  httpBaseUrl: "https://environment.example.test",
  wsBaseUrl: "wss://environment.example.test",
});

const PREPARED: PreparedConnection = {
  environmentId: TARGET.environmentId,
  label: TARGET.label,
  httpBaseUrl: TARGET.httpBaseUrl,
  socketUrl: TARGET.wsBaseUrl,
  httpAuthorization: null,
  target: TARGET,
};

const THREAD_ID = ThreadId.make("thread-diff-1");

describe("fetchEnvironmentThreadDiff", () => {
  it.effect("fetches turn-range and full-thread diffs over HTTP", () => {
    const requestedUrls: string[] = [];
    const fetchFn = ((input: RequestInfo | URL) => {
      requestedUrls.push(String(input));
      const url = new URL(String(input));
      const fromTurnCount = Number(url.searchParams.get("fromTurnCount") ?? "0");
      const toTurnCount = Number(url.searchParams.get("toTurnCount") ?? "0");
      return Promise.resolve(
        Response.json({
          threadId: String(THREAD_ID),
          fromTurnCount,
          toTurnCount,
          diff: `diff --git a/file.ts b/file.ts\n+${fromTurnCount}->${toTurnCount}\n`,
        }),
      );
    }) satisfies typeof fetch;

    return Effect.gen(function* () {
      const turn = yield* fetchEnvironmentThreadDiff({
        prepared: PREPARED,
        threadId: THREAD_ID,
        fromTurnCount: 2,
        toTurnCount: 5,
        ignoreWhitespace: true,
        signer: Option.none(),
      });
      expect(turn.fromTurnCount).toBe(2);
      expect(turn.toTurnCount).toBe(5);
      expect(turn.diff).toContain("+2->5");

      const full = yield* fetchEnvironmentThreadDiff({
        prepared: PREPARED,
        threadId: THREAD_ID,
        toTurnCount: 5,
        signer: Option.none(),
      });
      expect(full.fromTurnCount).toBe(0);
      expect(full.toTurnCount).toBe(5);
      expect(new URL(requestedUrls[0]!).searchParams.get("fromTurnCount")).toBe("2");
      expect(new URL(requestedUrls[0]!).searchParams.get("ignoreWhitespace")).toBe("1");
      expect(new URL(requestedUrls[1]!).searchParams.get("fromTurnCount")).toBeNull();
    }).pipe(Effect.provide(RpcHttp.layerRemoteHttpClient(fetchFn)));
  });
});
