import { assert, describe, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import type * as RpcServer from "effect/rpc/RpcServer";

import * as ProxyLimitRecoveryWire from "./ProxyLimitRecoveryWire.ts";

const timed = { runId: "run:timed", resetAt: "2026-11-26T20:00:00.000Z", autoResume: false };
const waiting = {
  runId: "run:proxy",
  resetAt: null,
  proxyRecoveryId: "VPtGt5Jw_bjye8rJ",
  autoResume: true,
};
// Encoded wire data: a shell, a thread event with a recovery update, and a provider failure.
const wire = () => ({
  threads: [
    { id: "timed", limitRecovery: timed },
    { id: "waiting", limitRecovery: waiting, proxyRecoveryId: "VPtGt5Jw_bjye8rJ" },
  ],
  events: [{ type: "thread.updated", payload: { thread: { limitRecovery: { ...waiting } } } }],
  failure: { class: "usage_limit", resetAt: null },
});

it("replaces only recoveries that wait for a proxy and copies only the path to them", () => {
  const input = wire();
  const before = structuredClone(input);
  const output = ProxyLimitRecoveryWire.withoutProxyLimitRecoveries(input);

  expect(input).toEqual(before);
  expect(output.threads[0]).toBe(input.threads[0]);
  expect(output.threads[1]).toEqual({
    id: "waiting",
    limitRecovery: null,
    proxyRecoveryId: "VPtGt5Jw_bjye8rJ",
  });
  expect(output.events[0]?.payload.thread.limitRecovery).toBeNull();
  // A provider failure without a reset time is upstream's own shape.
  expect(output.failure).toBe(input.failure);

  const plain = { threads: [{ id: "timed", limitRecovery: timed }] };
  expect(ProxyLimitRecoveryWire.withoutProxyLimitRecoveries(plain)).toBe(plain);
});

it("rewrites JSON text only when it holds such a recovery", () => {
  const failureOnly = JSON.stringify({ failure: { resetAt: null } });
  expect(ProxyLimitRecoveryWire.withoutProxyLimitRecoveriesInJson(failureOnly)).toBe(failureOnly);
  expect(
    JSON.parse(ProxyLimitRecoveryWire.withoutProxyLimitRecoveriesInJson(JSON.stringify(wire()))),
  ).toEqual(ProxyLimitRecoveryWire.withoutProxyLimitRecoveries(wire()));
});

it("reads the capability from a socket URL or a request path", () => {
  expect(ProxyLimitRecoveryWire.declaresProxyLimitRecovery("/api/orchestration/shell")).toBe(false);
  expect(
    ProxyLimitRecoveryWire.declaresProxyLimitRecovery(
      "/api/orchestration/shell?omitIdleSubagents=1&clientCapabilities=proxyLimitRecovery",
    ),
  ).toBe(true);
  expect(
    ProxyLimitRecoveryWire.declaresProxyLimitRecovery(
      new URL(
        "ws://localhost/ws?orchestrationProtocol=2&clientCapabilities=settingsSecretReferences,proxyLimitRecovery",
      ),
    ),
  ).toBe(true);
  expect(
    ProxyLimitRecoveryWire.declaresProxyLimitRecovery(
      new URL(
        "ws://localhost/ws?clientCapabilities=settingsSecretReferences,httpUsageLimitSources",
      ),
    ),
  ).toBe(false);
});

it.effect("a socket strips its frames unless its URL declares the capability", () =>
  Effect.gen(function* () {
    const sent: Array<unknown> = [];
    const protocol = {
      send: (_clientId: number, response: unknown) => Effect.sync(() => void sent.push(response)),
    } as unknown as RpcServer.Protocol["Service"];
    const chunk = { _tag: "Chunk", requestId: "1", values: [wire()] } as const;
    const send = (url: string) =>
      ProxyLimitRecoveryWire.forClientUrl(new URL(url), protocol).send(
        0,
        chunk as unknown as Parameters<RpcServer.Protocol["Service"]["send"]>[1],
      );

    yield* send("ws://localhost/ws?orchestrationProtocol=2");
    yield* send("ws://localhost/ws?orchestrationProtocol=2&clientCapabilities=proxyLimitRecovery");
    expect(sent[0]).toEqual({
      ...chunk,
      values: [ProxyLimitRecoveryWire.withoutProxyLimitRecoveries(wire())],
    });
    expect(sent[1]).toBe(chunk);
  }),
);

it.effect("API answers lose such recoveries in whole and streamed JSON bodies only", () =>
  Effect.gen(function* () {
    const body = JSON.stringify(wire());
    const routes = Layer.mergeAll(
      HttpRouter.add("GET", "/whole", Effect.succeed(HttpServerResponse.jsonUnsafe(wire()))),
      HttpRouter.add(
        "GET",
        "/streamed",
        Effect.succeed(
          HttpServerResponse.stream(
            Stream.make(body.slice(0, 40), body.slice(40)).pipe(Stream.encodeText),
            {
              contentType: "application/json",
            },
          ),
        ),
      ),
      HttpRouter.add("GET", "/text", Effect.succeed(HttpServerResponse.text(body))),
    ).pipe(Layer.provide(ProxyLimitRecoveryWire.layerApiResponses));
    const { handler, dispose } = HttpRouter.toWebHandler(routes, { disableLogger: true });
    yield* Effect.addFinalizer(() => Effect.promise(dispose));
    const read = (path: string) =>
      Effect.promise(async () => (await handler(new Request(`http://localhost${path}`))).text());
    const stripped = ProxyLimitRecoveryWire.withoutProxyLimitRecoveries(wire());

    for (const path of ["/whole", "/streamed"]) {
      expect(JSON.parse(yield* read(path))).toEqual(stripped);
      expect(JSON.parse(yield* read(`${path}?clientCapabilities=proxyLimitRecovery`))).toEqual(
        wire(),
      );
    }
    assert.strictEqual(yield* read("/text"), body);
  }).pipe(Effect.scoped),
);

it("skips heavy transcript subtrees by reference while still stripping thread limitRecovery", () => {
  const turnItems = [{ id: "item-1", content: "large payload", limitRecovery: waiting }];
  const messages = [{ id: "msg-1", text: "assistant reply", limitRecovery: waiting }];
  const projects = [{ id: "proj-1", title: "repo", limitRecovery: waiting }];
  const payload = {
    thread: { id: "thread-1", limitRecovery: { ...waiting } },
    turnItems,
    messages,
    projects,
  };
  const output = ProxyLimitRecoveryWire.withoutProxyLimitRecoveries(payload);

  expect(output.thread.limitRecovery).toBeNull();
  expect(output.turnItems).toBe(turnItems);
  expect(output.messages).toBe(messages);
  expect(output.projects).toBe(projects);
});

describe("providerErrorRecovery vanilla wire projection", () => {
  const resetAt = "2026-11-26T20:00:30.000Z";
  const armedRecovery = {
    runId: "run:err-1",
    resetAt,
    source: "provider_error",
    autoResume: true,
    snooze: false,
  };
  const cancelledRecovery = {
    ...armedRecovery,
    autoResume: false,
  };

  it("projects armed provider_error shells and projections to vanilla usage_limit/backoff and preserves them for capable clients", () => {
    const shell = {
      id: "thread:1",
      status: "failed",
      latestRunId: "run:err-1",
      lastErrorClass: "provider_error",
      usageLimitResetAt: null,
      limitRecovery: armedRecovery,
    };
    const compactShellSnapshot = {
      compactShell: true,
      ids: ["thread:1", "run:err-1"],
      threads: [
        {
          id: 0,
          status: "failed",
          latestRunId: 1,
          lastErrorClass: "provider_error",
          limitRecovery: armedRecovery,
        },
      ],
    };
    const projection = {
      thread: { id: "thread:1", limitRecovery: armedRecovery },
      runs: [{ id: "run:err-1", rootNodeId: "node:1", status: "failed" }],
      turnItems: [
        {
          id: "item:err",
          type: "error",
          status: "failed",
          runId: "run:err-1",
          nodeId: "node:1",
          ordinal: 1,
          updatedAt: "2026-11-26T20:00:00.000Z",
          failure: {
            class: "provider_error",
            message: "Antigravity thought signature ownership could not be verified",
            code: "ZINVALID_ARGUMENT",
            retryable: false,
          },
        },
      ],
      visibleTurnItems: [
        {
          item: {
            id: "item:err",
            type: "error",
            status: "failed",
            runId: "run:err-1",
            nodeId: "node:1",
            ordinal: 1,
            updatedAt: "2026-11-26T20:00:00.000Z",
            failure: {
              class: "provider_error",
              message: "Antigravity thought signature ownership could not be verified",
              code: "ZINVALID_ARGUMENT",
              retryable: false,
            },
          },
        },
      ],
    };
    const compactProjectionSnapshot = {
      kind: "snapshot",
      ids: ["run:err-1", "node:1", "item:err"],
      projection: {
        thread: { id: "thread:1", limitRecovery: armedRecovery },
        runs: [{ id: 0, rootNodeId: 1, status: "failed" }],
        turnItems: [
          {
            id: 2,
            type: "error",
            status: "failed",
            runId: 0,
            nodeId: 1,
            ordinal: 1,
            updatedAt: "2026-11-26T20:00:00.000Z",
            failure: { class: "provider_error", message: "Transient" },
          },
        ],
      },
    };

    const capable = { proxyLimitRecovery: true, providerErrorRecovery: true };
    const vanilla = { proxyLimitRecovery: false, providerErrorRecovery: false };

    expect(ProxyLimitRecoveryWire.projectWireValue(shell, capable)).toBe(shell);
    expect(ProxyLimitRecoveryWire.projectWireValue(projection, capable)).toBe(projection);

    expect(ProxyLimitRecoveryWire.projectWireValue(shell, vanilla)).toEqual({
      ...shell,
      lastErrorClass: "usage_limit",
      usageLimitResetAt: resetAt,
      limitRecovery: { ...armedRecovery, source: "backoff" },
    });

    const projectedCompactShell = ProxyLimitRecoveryWire.projectWireValue(
      compactShellSnapshot,
      vanilla,
    );
    expect(projectedCompactShell.threads[0]).toEqual({
      id: 0,
      status: "failed",
      latestRunId: 1,
      lastErrorClass: "usage_limit",
      usageLimitResetAt: resetAt,
      limitRecovery: { ...armedRecovery, source: "backoff" },
    });

    const projected = ProxyLimitRecoveryWire.projectWireValue(projection, vanilla);
    expect(projected.thread.limitRecovery).toEqual({ ...armedRecovery, source: "backoff" });
    expect(projected.turnItems[0]?.failure).toEqual({
      ...projection.turnItems[0]!.failure,
      class: "usage_limit",
      resetAt,
    });
    expect(projected.visibleTurnItems[0]?.item.failure).toEqual({
      ...projection.visibleTurnItems[0]!.item.failure,
      class: "usage_limit",
      resetAt,
    });

    const projectedCompact = ProxyLimitRecoveryWire.projectWireValue(
      compactProjectionSnapshot,
      vanilla,
    );
    expect(projectedCompact.projection.thread.limitRecovery).toEqual({
      ...armedRecovery,
      source: "backoff",
    });
    expect(projectedCompact.projection.turnItems[0]?.failure).toEqual({
      class: "usage_limit",
      message: "Transient",
      resetAt,
    });
  });

  it("replaces cancelled/disarmed provider_error recoveries with null for vanilla clients", () => {
    const vanilla = { proxyLimitRecovery: false, providerErrorRecovery: false };
    const shell = {
      id: "thread:1",
      status: "failed",
      latestRunId: "run:err-1",
      lastErrorClass: "provider_error",
      usageLimitResetAt: null,
      limitRecovery: cancelledRecovery,
    };
    const projectedShell = ProxyLimitRecoveryWire.projectWireValue(shell, vanilla);
    expect(projectedShell).toEqual({
      ...shell,
      limitRecovery: null,
    });

    const json = JSON.stringify({ threads: [shell] });
    expect(JSON.parse(ProxyLimitRecoveryWire.projectWireJson(json, vanilla))).toEqual({
      threads: [{ ...shell, limitRecovery: null }],
    });
  });

  it.effect(
    "socket wrapper preserves provider_error only when providerErrorRecovery is declared",
    () =>
      Effect.gen(function* () {
        const sent: Array<unknown> = [];
        const protocol = {
          send: (_clientId: number, response: unknown) =>
            Effect.sync(() => void sent.push(response)),
        } as unknown as RpcServer.Protocol["Service"];
        const payload = {
          id: "thread:1",
          status: "failed",
          latestRunId: "run:err-1",
          lastErrorClass: "provider_error",
          usageLimitResetAt: null,
          limitRecovery: armedRecovery,
        };
        const chunk = { _tag: "Chunk", requestId: "1", values: [payload] } as const;
        const send = (url: string) =>
          ProxyLimitRecoveryWire.forClientUrl(new URL(url), protocol).send(
            0,
            chunk as unknown as Parameters<RpcServer.Protocol["Service"]["send"]>[1],
          );

        yield* send("ws://localhost/ws?clientCapabilities=proxyLimitRecovery");
        yield* send(
          "ws://localhost/ws?clientCapabilities=proxyLimitRecovery,providerErrorRecovery",
        );
        expect((sent[0] as { values: Array<typeof payload> }).values[0]).toEqual({
          ...payload,
          lastErrorClass: "usage_limit",
          usageLimitResetAt: resetAt,
          limitRecovery: { ...armedRecovery, source: "backoff" },
        });
        expect(sent[1]).toBe(chunk);
      }),
  );
});
