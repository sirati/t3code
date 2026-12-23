import { assert, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as TestClock from "effect/testing/TestClock";
import { make, RecoveryFetch, routeAvailableInAuthFiles } from "./CliproxyRecovery.ts";

const id = "K5wVx3M9Sq1zAx7B";
const config = {
  kind: "cliproxy",
  enabled: true,
  url: "https://hub.test/v0/management",
  managementKey: "test-key",
} as const;

it.effect(
  "uses v8 bearer authentication and parses fragmented SSE without a 15 second watch timeout",
  () =>
    Effect.gen(function* () {
      let connected!: () => void;
      const connection = new Promise<void>((resolve) => {
        connected = resolve;
      });
      let controller!: ReadableStreamDefaultController<Uint8Array>;
      const encoder = new TextEncoder();
      const service = yield* make.pipe(
        Effect.provideService(RecoveryFetch, async (input, init) => {
          assert.equal(
            String(input),
            `https://hub.test/v8/management/routing/recovery/${id}?watch=true`,
          );
          assert.equal(new Headers(init?.headers).get("authorization"), "Bearer test-key");
          assert.equal(init?.redirect, "error");
          const body = new ReadableStream<Uint8Array>({
            start: (value) => {
              controller = value;
            },
          });
          connected();
          return new Response(body, { headers: { "content-type": "text/event-stream" } });
        }),
      );
      const watcher = yield* service.watch(config, id).pipe(Effect.forkChild);
      yield* Effect.promise(() => connection);
      yield* Effect.sync(() => {
        controller.enqueue(
          encoder.encode(
            `: heartbeat\r\nevent: waiting\r\ndata: {"id":"${id}","state":"waiting"}\r\n\r\n`,
          ),
        );
      });
      yield* TestClock.adjust("30 seconds");
      yield* Effect.sync(() => {
        controller.enqueue(encoder.encode(`event: available\ndata: {"id":"${id}",`));
        controller.enqueue(encoder.encode('"state":"available"}\n\n'));
      });
      assert.equal(yield* Fiber.join(watcher), "available");
    }),
);

it.effect("treats missing tickets as timed fallback and rejects mismatched session events", () =>
  Effect.gen(function* () {
    const missing = yield* make.pipe(
      Effect.provideService(RecoveryFetch, async () => new Response(null, { status: 404 })),
    );
    assert.equal(yield* missing.lookup(config, id), "expired");
    assert.equal(yield* missing.watch(config, id), "expired");
    const wrong = yield* make.pipe(
      Effect.provideService(
        RecoveryFetch,
        async () =>
          new Response('event: available\ndata: {"id":"other","state":"available"}\n\n', {
            headers: { "content-type": "text/event-stream" },
          }),
      ),
    );
    assert.equal((yield* wrong.watch(config, id).pipe(Effect.result))._tag, "Failure");
  }),
);

it.effect("matches the issuing hub and reconnects notifications after transport failure", () =>
  Effect.gen(function* () {
    let disconnected!: () => void;
    const disconnection = new Promise<void>((resolve) => {
      disconnected = resolve;
    });
    const requests: string[] = [];
    let subscriptions = 0;
    const service = yield* make.pipe(
      Effect.provideService(RecoveryFetch, async (input) => {
        const url = new URL(String(input));
        requests.push(url.host + url.search);
        if (url.host === "other.test") return new Response(null, { status: 404 });
        if (!url.search) return Response.json({ id, state: "waiting" });
        subscriptions += 1;
        if (subscriptions === 1) {
          disconnected();
          throw new Error("Connection reset");
        }
        return new Response(`event: available\ndata: {"id":"${id}","state":"available"}\n\n`, {
          headers: { "content-type": "text/event-stream" },
        });
      }),
    );
    const waiting = yield* service
      .wait([{ ...config, url: "https://other.test" }, config], id)
      .pipe(Effect.forkChild);
    yield* Effect.promise(() => disconnection);
    yield* TestClock.adjust("5 seconds");
    assert.equal(yield* Fiber.join(waiting), "available");
    assert.equal(subscriptions, 2);
    assert.notInclude(requests, "other.test?watch=true");
  }),
);

it("finds a free route in the proxy's account cooldowns", () => {
  const now = Date.parse("2026-11-19T07:00:00Z");
  const route = { provider: "claude", model: "claude-opus-5-5" };
  const later = "2026-11-19T09:00:00Z";
  const earlier = "2026-11-19T06:00:00Z";
  const listing = (files: ReadonlyArray<unknown>) => ({ files });
  assert.isFalse(
    routeAvailableInAuthFiles(
      listing([{ provider: "claude", cooldowns: [{ scope: "credential", retry_at: later }] }]),
      route,
      now,
    ),
  );
  assert.isTrue(
    routeAvailableInAuthFiles(
      listing([{ provider: "claude", cooldowns: [{ scope: "credential", retry_at: earlier }] }]),
      route,
      now,
    ),
  );
  // A cooldown on another model leaves this one free; one on this model does not.
  const modelCooldown = (model: string) =>
    listing([
      { provider: "claude", cooldowns: [{ scope: "model", model_key: model, retry_at: later }] },
    ]);
  assert.isTrue(routeAvailableInAuthFiles(modelCooldown("claude-fable-5-2"), route, now));
  assert.isFalse(routeAvailableInAuthFiles(modelCooldown("claude-opus-5-5"), route, now));
  assert.isFalse(
    routeAvailableInAuthFiles(
      modelCooldown("claude-opus-5-5"),
      { ...route, model: "claude-opus-5-5[1m]" },
      now,
    ),
  );
  // Other providers, disabled and unavailable accounts never count.
  assert.isFalse(
    routeAvailableInAuthFiles(listing([{ provider: "codex", cooldowns: [] }]), route, now),
  );
  assert.isFalse(
    routeAvailableInAuthFiles(
      listing([{ provider: "claude", disabled: true, cooldowns: [] }]),
      route,
      now,
    ),
  );
  assert.isFalse(
    routeAvailableInAuthFiles(listing([{ provider: "claude", unavailable: true }]), route, now),
  );
  assert.isTrue(
    routeAvailableInAuthFiles(
      listing([
        { provider: "claude", cooldowns: [{ scope: "credential", retry_at: later }] },
        { provider: "claude", status: "active", cooldowns: [] },
      ]),
      route,
      now,
    ),
  );
  assert.throws(() => routeAvailableInAuthFiles({ error: "nope" }, route, now));
});

it.effect("waits on the account listing once the proxy has forgotten a ticket", () =>
  Effect.gen(function* () {
    let reads = 0;
    const service = yield* make.pipe(
      Effect.provideService(RecoveryFetch, async (input, init) => {
        assert.equal(String(input), "https://hub.test/v0/management/auth-files");
        assert.equal(new Headers(init?.headers).get("authorization"), "Bearer test-key");
        reads++;
        const cooling = reads < 2;
        return Response.json({
          files: [
            {
              provider: "claude",
              cooldowns: cooling ? [{ scope: "credential", retry_at: "2999-01-01T00:00:00Z" }] : [],
            },
          ],
        });
      }),
    );
    const fiber = yield* service
      .waitForRoute([config], { provider: "claude", model: "claude-opus-5-5" })
      .pipe(Effect.forkChild);
    yield* Effect.yieldNow;
    yield* TestClock.adjust("16 seconds");
    assert.equal(yield* Fiber.join(fiber), "available");
    assert.equal(reads, 2);
  }),
);

it.effect(
  "queries /v8/management/routing/availability directly with session and preferred account params",
  () =>
    Effect.gen(function* () {
      const urls: string[] = [];
      const service = yield* make.pipe(
        Effect.provideService(RecoveryFetch, async (input, init) => {
          const url = new URL(String(input));
          urls.push(url.pathname + url.search);
          assert.equal(new Headers(init?.headers).get("authorization"), "Bearer test-key");
          if (url.searchParams.get("model") === "gemini-4-neon-high") {
            return Response.json({
              provider: "antigravity",
              model: "gemini-4-neon-high",
              state: "waiting",
              available: false,
              retry_at: "2026-12-23T20:00:00Z",
              retry_after_seconds: 3600,
              reason: "pool_exhausted",
              bucket: "gemini-weekly",
              switchover: false,
              eligible_credentials: 2,
              available_credentials: 0,
              bound_auth_id: "acct-1",
              bound_available: false,
              checked_at: "2026-12-23T19:00:00Z",
            });
          }
          return Response.json({
            provider: "antigravity",
            model: "claude-opus-5-5-high",
            state: "available",
            available: true,
            retry_at: null,
            retry_after_seconds: null,
            reason: "available",
            bucket: "claude",
            switchover: true,
            eligible_credentials: 2,
            available_credentials: 1,
            bound_auth_id: "acct-2",
            bound_available: true,
            checked_at: "2026-12-23T19:00:00Z",
          });
        }),
      );
      const gemini = yield* service.checkRouteAvailability([config], {
        provider: "antigravity",
        model: "gemini-4-neon-high",
        sessionId: "cascade-123",
        preferredAccount: "acct-1",
      });
      assert.equal(gemini.status, "unavailable");
      assert.equal(gemini.retryAt, "2026-12-23T20:00:00.000Z");
      assert.equal(gemini.budgetBucket, "gemini-weekly");
      assert.equal(gemini.reason, "pool_exhausted");
      assert.equal(gemini.eligibleCredentials, 2);
      assert.equal(gemini.boundAuthId, "acct-1");

      const claude = yield* service.checkRouteAvailability([config], {
        provider: "antigravity",
        model: "claude-opus-5-5-high",
      });
      assert.equal(claude.status, "available");
      assert.equal(claude.budgetBucket, "claude");
      assert.isTrue(claude.switchover);
      assert.deepEqual(urls, [
        "/v8/management/routing/availability?provider=antigravity&model=gemini-4-neon-high&session_id=cascade-123&preferred_account=acct-1",
        "/v8/management/routing/availability?provider=antigravity&model=claude-opus-5-5-high",
      ]);
    }),
);

it.effect(
  "streams /v8/management/routing/availability?watch=true updates and wakes immediately on available",
  () =>
    Effect.gen(function* () {
      let connected!: () => void;
      const connection = new Promise<void>((resolve) => {
        connected = resolve;
      });
      let controller!: ReadableStreamDefaultController<Uint8Array>;
      const encoder = new TextEncoder();
      const updates: Array<{ retryAt: string | null; bucket: string | null | undefined }> = [];
      const service = yield* make.pipe(
        Effect.provideService(RecoveryFetch, async (input, init) => {
          const url = new URL(String(input));
          assert.equal(url.pathname, "/v8/management/routing/availability");
          assert.equal(url.searchParams.get("provider"), "antigravity");
          assert.equal(url.searchParams.get("model"), "gemini-4-neon-high");
          assert.equal(url.searchParams.get("watch"), "true");
          assert.equal(new Headers(init?.headers).get("authorization"), "Bearer test-key");
          const body = new ReadableStream<Uint8Array>({
            start: (value) => {
              controller = value;
            },
          });
          connected();
          return new Response(body, { headers: { "content-type": "text/event-stream" } });
        }),
      );
      const fiber = yield* service
        .watchRouteAvailability(
          [config],
          { provider: "antigravity", model: "gemini-4-neon-high" },
          (update) =>
            Effect.sync(() => {
              updates.push({ retryAt: update.retryAt, bucket: update.budgetBucket });
            }),
        )
        .pipe(Effect.forkChild);
      yield* Effect.promise(() => connection);
      yield* Effect.sync(() => {
        controller.enqueue(
          encoder.encode(
            'event: waiting\ndata: {"provider":"antigravity","model":"gemini-4-neon-high","state":"waiting","available":false,"retry_at":"2026-12-23T21:00:00Z","reason":"pool_exhausted","bucket":"gemini-weekly","eligible_credentials":2,"available_credentials":0}\n\n',
          ),
        );
      });
      yield* TestClock.adjust("20 seconds");
      yield* Effect.sync(() => {
        controller.enqueue(
          encoder.encode(
            'event: available\ndata: {"provider":"antigravity","model":"gemini-4-neon-high","state":"available","available":true,"retry_at":null,"reason":"available","bucket":"gemini-weekly","eligible_credentials":2,"available_credentials":1}\n\n',
          ),
        );
        controller.close();
      });
      assert.equal(yield* Fiber.join(fiber), "available");
      assert.deepEqual(updates, [{ retryAt: "2026-12-23T21:00:00.000Z", bucket: "gemini-weekly" }]);

      const unsupported = yield* make.pipe(
        Effect.provideService(RecoveryFetch, async () => new Response(null, { status: 404 })),
      );
      assert.equal(
        yield* unsupported.watchRouteAvailability([config], {
          provider: "antigravity",
          model: "gemini-4-neon-high",
        }),
        "unsupported",
      );
    }),
);

it.effect(
  "falls back to antigravity quota & auth-files on 404, separates Gemini vs 3P Claude budgets, and excludes free-tier accounts for paid models",
  () =>
    Effect.gen(function* () {
      const nowMs = Date.parse("2026-12-23T18:00:00Z");
      yield* TestClock.setTime(nowMs);
      const service = yield* make.pipe(
        Effect.provideService(RecoveryFetch, async (input) => {
          const url = new URL(String(input));
          if (url.pathname === "/v8/management/routing/availability") {
            return new Response(null, { status: 404 });
          }
          if (url.pathname === "/v0/management/auth-files") {
            return Response.json({
              files: [
                {
                  id: "ag-free",
                  provider: "antigravity",
                  status: "active",
                  metadata: { tier: "free" },
                  cooldowns: [],
                },
                {
                  id: "ag-paid",
                  provider: "antigravity",
                  status: "active",
                  metadata: { tier: "pro" },
                  cooldowns: [],
                },
                {
                  id: "claude-1",
                  provider: "claude",
                  status: "active",
                  cooldowns: [{ scope: "credential", retry_at: "2026-12-23T20:30:00Z" }],
                },
              ],
            });
          }
          if (url.pathname === "/v8/management/antigravity/quota") {
            return Response.json({
              credentials: [
                {
                  auth_index: "idx-free",
                  auth_name: "ag-free",
                  tier: "free",
                  models: {
                    items: [
                      // Free account does NOT list gemini-4-neon or claude-opus-5-5.
                      {
                        model: "gemini-3-flash",
                        remaining_fraction: 1,
                        reset_time: null,
                      },
                    ],
                  },
                },
                {
                  auth_index: "idx-paid",
                  auth_name: "ag-paid",
                  tier: "pro",
                  models: {
                    items: [
                      // Gemini Neon quota exhausted until 22:00Z.
                      {
                        model: "gemini-4-neon",
                        remaining_fraction: 0,
                        reset_time: "2026-12-23T22:00:00Z",
                      },
                      // 3P Claude quota on the same account is still healthy!
                      {
                        model: "claude-opus-5-5",
                        remaining_fraction: 0.75,
                        reset_time: "2026-12-23T23:00:00Z",
                      },
                    ],
                  },
                },
              ],
            });
          }
          return new Response(null, { status: 404 });
        }),
      );

      // Paid Gemini Neon is exhausted; free-tier account must NOT count as available!
      const neon = yield* service.checkRouteAvailability([config], {
        provider: "antigravity",
        model: "gemini-4-neon-high",
      });
      assert.equal(neon.status, "unavailable");
      assert.equal(neon.retryAt, "2026-12-23T22:00:00.000Z");
      assert.equal(neon.budgetBucket, "gemini");

      // Separate 3P Claude budget on Antigravity is available.
      const agClaude = yield* service.checkRouteAvailability([config], {
        provider: "antigravity",
        model: "claude-opus-5-5-high",
      });
      assert.equal(agClaude.status, "available");
      assert.equal(agClaude.budgetBucket, "3p");

      // Claude native auth-files cooldown reports earliest retry_at.
      const claude = yield* service.checkRouteAvailability([config], {
        provider: "claude",
        model: "claude-opus-5-5",
      });
      assert.equal(claude.status, "unavailable");
      assert.equal(claude.retryAt, "2026-12-23T20:30:00.000Z");

      // Unreachable proxy returns status: "unknown" so caller falls back safely to timer.
      const offline = yield* make.pipe(
        Effect.provideService(RecoveryFetch, async () => {
          throw new Error("ECONNREFUSED");
        }),
      );
      const unknown = yield* offline.checkRouteAvailability([config], {
        provider: "antigravity",
        model: "gemini-4-neon",
      });
      assert.equal(unknown.status, "unknown");
      assert.isNull(unknown.retryAt);
    }),
);
