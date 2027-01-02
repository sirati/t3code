import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { describe, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Schema from "effect/Schema";
import * as TestClock from "effect/testing/TestClock";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientResponse from "effect/http/HttpClientResponse";

import {
  CliproxyProviderModelsFetch,
  CliproxySessionAffinityFetch,
  cliproxyEndpointMatchesSource,
  fetchCliproxyProviderModels,
  fetchCliproxyProviderModelsFromSettings,
  isConfiguredCliproxyEndpoint,
  lookupCliproxySessionAffinity,
  lookupCliproxySessionAffinityFromSettings,
  makeCliproxyApi,
} from "./cliproxyApi.ts";
import { SecretProviderId, SecretReference } from "@t3tools/contracts/secretReference";
import * as SecretResolver from "@t3tools/secret-provider-core/server/SecretResolver";

const config = {
  kind: "cliproxy",
  url: "http://hub.test:8317",
  managementKey: "management-secret",
  enabled: true,
} as const;
const accounts = [
  {
    id: "first.json",
    auth_index: "a",
    provider: "codex",
    email: "first@example.com",
    id_token: { chatgpt_account_id: "account-a" },
  },
  {
    id: "second.json",
    auth_index: "b",
    provider: "codex",
    email: "second@example.com",
    id_token: { chatgpt_account_id: "account-b" },
  },
];
const credit = (id: string, expires_at = "2099-01-01T00:00:00Z") => ({
  id,
  expires_at,
  status: "available",
  reset_type: "codex_rate_limits",
});
const RequestBody = Schema.Struct({
  auth_index: Schema.String,
  method: Schema.optional(Schema.String),
  url: Schema.optional(Schema.String),
  header: Schema.optional(Schema.Record(Schema.String, Schema.String)),
  data: Schema.optional(Schema.String),
});
type RequestBody = typeof RequestBody.Type;
const decodeRequest = Schema.decodeUnknownSync(Schema.fromJsonString(RequestBody));
const encodeJson = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));

// CLIProxyAPI 8.2.0 serves the same handlers only under these routes.
const V8_TO_V0_ROUTES: Record<string, string> = {
  "/v8/management/credentials": "/v0/management/auth-files",
  "/v8/management/credentials/models": "/v0/management/auth-files/models",
  "/v8/management/requests/api-call": "/v0/management/api-call",
  "/v8/management/routing/cooldown/reset": "/v0/management/reset-quota",
};

function fixture(
  options: {
    accounts?: Array<{
      id: string;
      auth_index: string;
      provider: string;
      email?: string;
      disabled?: boolean;
      project_id?: string;
      id_token?: { chatgpt_account_id: string; plan_type?: string; chatgpt_plan_type?: string };
    }>;
    upstream?: (request: RequestBody) => { status: number; body: unknown; delayMs?: number };
    cooldownStatus?: number;
    models?: (name: string) => Response;
    v8Only?: boolean;
    antigravityQuota?: () => Response;
    refreshQuota?: () => Response;
  } = {},
) {
  const requests: Array<{ path: string; body?: RequestBody }> = [];
  const http = HttpClient.make((request) =>
    Effect.gen(function* () {
      expect(request.headers.authorization).toBe("Bearer management-secret");
      const requested = new URL(request.url).pathname;
      if (requested === "/v8/management/antigravity/quota/refresh") {
        expect(request.method).toBe("POST");
        requests.push({ path: requested });
        return HttpClientResponse.fromWeb(
          request,
          options.refreshQuota?.() ?? Response.json({}, { status: 404 }),
        );
      }
      const body =
        request.body._tag === "Uint8Array"
          ? decodeRequest(new TextDecoder().decode(request.body.body))
          : undefined;
      requests.push({ path: requested, ...(body ? { body } : {}) });
      if (requested === "/v8/management/antigravity/quota")
        return HttpClientResponse.fromWeb(
          request,
          options.antigravityQuota?.() ?? Response.json({}, { status: 404 }),
        );
      const path = options.v8Only ? V8_TO_V0_ROUTES[requested] : requested;
      if (path === undefined)
        return HttpClientResponse.fromWeb(
          request,
          new Response("404 page not found", { status: 404 }),
        );
      if (path.endsWith("/auth-files/models"))
        return HttpClientResponse.fromWeb(
          request,
          options.models?.(new URL(request.url).searchParams.get("name")!) ??
            Response.json({}, { status: 404 }),
        );
      if (path.endsWith("/auth-files"))
        return HttpClientResponse.fromWeb(
          request,
          Response.json({ files: options.accounts ?? accounts }),
        );
      if (path.endsWith("/reset-quota"))
        return HttpClientResponse.fromWeb(
          request,
          Response.json({}, { status: options.cooldownStatus ?? 200 }),
        );
      expect(path).toMatch(/\/v0\/management\/api-call$/);
      expect(body?.header?.Authorization).toBe("Bearer $TOKEN$");
      const upstream = options.upstream?.(body!) ?? {
        status: 200,
        body: body?.url?.endsWith("/consume")
          ? { code: "reset" }
          : body?.url?.endsWith("/rate-limit-reset-credits")
            ? {
                credits: [
                  credit("later", "2099-02-01T00:00:00Z"),
                  credit("first"),
                  credit("expired", "2000-01-01T00:00:00Z"),
                  { ...credit("used"), status: "redeemed" },
                ],
              }
            : {
                plan_type: "pro",
                rate_limit: {
                  secondary_window: {
                    used_percent: 78,
                    reset_at: 4070908800,
                    reset_after_seconds: 60,
                    limit_window_seconds: 604800,
                  },
                },
              },
      };
      if (upstream.delayMs) yield* Effect.sleep(upstream.delayMs);
      return HttpClientResponse.fromWeb(
        request,
        Response.json({ status_code: upstream.status, body: encodeJson(upstream.body) }),
      );
    }),
  );
  return {
    requests,
    api: makeCliproxyApi.pipe(
      Effect.provideService(HttpClient.HttpClient, http),
      Effect.provide(NodeCrypto.layer),
    ),
  };
}

describe("CLIProxyAPI hub failures", () => {
  it.effect("does not follow a redirect from the hub", () =>
    Effect.gen(function* () {
      const redirectModes: Array<string | undefined> = [];
      // Stands in for fetch: following the hub's redirect would reach a host that answers.
      const fetch: typeof globalThis.fetch = async (_url, init) => {
        redirectModes.push(init?.redirect);
        if (init?.redirect === "error") throw new TypeError("fetch failed");
        return Response.json({ files: [] });
      };
      const api = yield* makeCliproxyApi.pipe(
        Effect.provide(FetchHttpClient.layer),
        Effect.provideService(FetchHttpClient.Fetch, fetch),
        Effect.provide(NodeCrypto.layer),
      );
      yield* Effect.flip(api.readAccounts(config));
      expect(redirectModes).toEqual(["error"]);
    }),
  );
});

describe("CLIProxyAPI built-in management API", () => {
  it.effect(
    "reads both accounts and their earliest unexpired credits without plugin endpoints",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(1788710400000);
        const test = fixture();
        const api = yield* test.api;
        const { accounts: result } = yield* api.readAccounts(config);
        expect(result.map((account) => account.usageLimits.resetCredits)).toEqual([
          { availableCount: 2, nextCreditId: "first", nextExpiresAt: "2099-01-01T00:00:00.000Z" },
          { availableCount: 2, nextCreditId: "first", nextExpiresAt: "2099-01-01T00:00:00.000Z" },
        ]);
        expect(result[0]?.usageLimits.windows).toMatchObject([
          {
            id: "secondary",
            usedPercent: 78,
            kind: "weekly",
            resetsAt: "2099-01-01T00:00:00.000Z",
          },
        ]);
        const calls = test.requests.filter((request) => request.body?.url);
        expect(calls.map((request) => request.body?.auth_index).sort()).toEqual([
          "a",
          "a",
          "b",
          "b",
        ]);
        expect(
          calls.find((request) => request.body?.auth_index === "b")?.body?.header?.[
            "Chatgpt-Account-Id"
          ],
        ).toBe("account-b");
      }),
  );

  it.effect("names the models the hub routes to each account, when the hub lists them", () =>
    Effect.gen(function* () {
      const test = fixture({
        accounts: [...accounts, { ...accounts[1]!, id: "third.json", auth_index: "c" }],
        models: (name) =>
          name === "first.json"
            ? Response.json({ models: [{ id: "gpt-5.6-sol" }, { id: " " }] })
            : name === "third.json"
              ? Response.json({ models: [] })
              : Response.json({}, { status: 404 }),
      });
      const api = yield* test.api;
      const { accounts: result } = yield* api.readAccounts(config);
      expect(result.map((account) => account.models)).toEqual([["gpt-5.6-sol"], undefined, []]);
      expect(result[1]?.usageLimits.windows).toHaveLength(1);
    }),
  );

  it.effect.each([
    "https://tools.test/cliproxy",
    "https://tools.test/cliproxy/management.html",
    "https://tools.test/cliproxy/management.html?tab=accounts",
  ])("keeps the path of a hub served under a prefix: %s", (url) =>
    Effect.gen(function* () {
      const test = fixture();
      const api = yield* test.api;
      yield* api.readAccounts({ ...config, url });
      expect(test.requests.length).toBeGreaterThan(0);
      expect(
        test.requests.every((request) => request.path.startsWith("/cliproxy/v0/management/")),
      ).toBe(true);
    }),
  );

  it.effect("anchors relative resets to the usage response even when credits fail later", () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(1788710400000);
      const test = fixture({
        upstream: (request) =>
          request.url?.endsWith("rate-limit-reset-credits")
            ? { status: 503, delayMs: 1500, body: { token: "do-not-publish" } }
            : {
                status: 200,
                delayMs: 375,
                body: {
                  rate_limit: {
                    primary_window: { used_percent: 12, reset_after_seconds: 3600 },
                    secondary_window: {
                      used_percent: 45,
                      reset_at: null,
                      reset_after_seconds: 86400,
                    },
                  },
                },
              },
      });
      const api = yield* test.api;
      const read = yield* Effect.forkChild(api.readAccounts(config));
      yield* TestClock.adjust(1500);
      const { accounts: result } = yield* Fiber.join(read);
      expect(result[0]?.usageLimits.checkedAt).toBe("2026-09-06T16:00:00.000Z");
      expect(result[0]?.usageLimits.windows).toMatchObject([
        { id: "primary", usedPercent: 12, resetsAt: "2026-09-06T17:00:00.375Z" },
        { id: "secondary", usedPercent: 45, resetsAt: "2026-09-07T16:00:00.375Z" },
      ]);
      expect(result[0]?.usageLimits.resetCredits).toBeUndefined();
    }),
  );

  it.effect("isolates a failed account and never publishes upstream error bodies", () =>
    Effect.gen(function* () {
      const test = fixture({
        upstream: (request) =>
          request.auth_index === "a"
            ? { status: 401, body: { token: "do-not-publish" } }
            : {
                status: 200,
                body: request.url?.endsWith("rate-limit-reset-credits")
                  ? { credits: [] }
                  : {
                      rate_limit: {
                        primary_window: { used_percent: 12, reset_after_seconds: "bad" },
                      },
                    },
              },
      });
      const api = yield* test.api;
      const { accounts: result } = yield* api.readAccounts(config);
      expect(result[0]?.usageLimits.unavailable).toEqual({
        reason: "probeFailed",
        message: "The provider refused the hub request (HTTP 401).",
      });
      expect(result[1]?.usageLimits.windows[0]?.usedPercent).toBe(12);
      expect(result[1]?.usageLimits.windows[0]?.resetsAt).toBeUndefined();
      expect(encodeJson(result)).not.toContain("do-not-publish");
    }),
  );

  it.effect("maps Claude scoped windows without a scheduler plugin", () =>
    Effect.gen(function* () {
      const test = fixture({
        accounts: [{ ...accounts[0]!, provider: "claude" }],
        // The usage endpoint answers 429 to requests without a Claude Code user agent.
        upstream: (request) => ({
          status: request.header?.["User-Agent"]?.startsWith("claude-code/") ? 200 : 429,
          body: {
            five_hour: { utilization: 10, resets_at: null },
            seven_day: { utilization: 50, resets_at: "2099-01-01T00:00:00Z" },
            limits: [
              {
                kind: "weekly_scoped",
                percent: 80,
                resets_at: null,
                scope: { model: { display_name: "Fable" } },
              },
            ],
          },
        }),
      });
      const api = yield* test.api;
      const { accounts: result } = yield* api.readAccounts(config);
      expect(
        result[0]?.usageLimits.windows.map((window) => [window.id, window.usedPercent]),
      ).toEqual([
        ["five_hour", 10],
        ["seven_day", 50],
        ["seven_day_fable", 80],
      ]);
    }),
  );

  it.effect("reads an xAI account as Grok with Grok CLI headers", () =>
    Effect.gen(function* () {
      const test = fixture({
        accounts: [{ id: "xai.json", auth_index: "x", provider: "xai", email: "x@example.com" }],
        upstream: () => ({
          status: 200,
          body: {
            config: {
              creditUsagePercent: 40,
              currentPeriod: { type: "USAGE_PERIOD_TYPE_WEEKLY", end: "2099-01-01T00:00:00Z" },
            },
          },
        }),
      });
      const {
        accounts: [account],
      } = yield* (yield* test.api).readAccounts(config);
      expect(account).toMatchObject({ driver: "cursor", email: "x@example.com" });
      expect(account?.usageLimits.windows).toMatchObject([
        { id: "subscription", kind: "weekly", usedPercent: 40 },
      ]);
      const call = test.requests.find((request) => request.body?.url)?.body;
      expect(call?.method).toBe("GET");
      expect(call?.url).toBe("https://cli-chat-proxy.grok.com/v1/billing?format=credits");
      expect(call?.header).toMatchObject({
        "x-xai-token-auth": "xai-grok-cli",
        "x-grok-client-version": expect.any(String),
        "User-Agent": expect.stringMatching(/^grok-cli\//),
      });
    }),
  );

  const antigravityAccount = {
    id: "antigravity-g@example.com.json",
    auth_index: "g",
    provider: "antigravity",
    email: "g@example.com",
  };
  const relayed = (credential: Record<string, unknown>) => () =>
    Response.json({
      credentials: [
        {
          auth_index: "g",
          auth_name: antigravityAccount.id,
          email: "g@example.com",
          models: { queried_at: null, items: [] },
          summary: { queried_at: null, groups: [] },
          credits: { queried_at: null, tier: null, available_credits: null },
          ...credential,
        },
      ],
    });

  it.effect.each([200, 404, 503])(
    "requests one manual AGY refresh before reading both accounts, status %s",
    (status) =>
      Effect.gen(function* () {
        const test = fixture({
          accounts: [
            antigravityAccount,
            { ...antigravityAccount, id: "other.json", auth_index: "other" },
          ],
          antigravityQuota: relayed({}),
          refreshQuota: () => Response.json({}, { status }),
        });
        const api = yield* test.api;
        yield* api.readAccounts(config);
        const quotaPaths = () =>
          test.requests.map(({ path }) => path).filter((path) => path.includes("/antigravity/"));
        const path = "/v8/management/antigravity/quota";
        expect(quotaPaths()).toEqual([path]);
        const result = yield* api.readAccounts({ ...config, freshAntigravity: true });
        expect(result.accounts).toHaveLength(2);
        expect(quotaPaths()).toEqual([path, path + "/refresh", path]);
      }),
  );

  it.effect(
    "reads Antigravity limits the hub relayed, as of the client's request, without api-call",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(Date.parse("2026-11-28T12:30:00Z"));
        const test = fixture({
          accounts: [antigravityAccount, { ...antigravityAccount, id: "other.json" }],
          antigravityQuota: relayed({
            summary: {
              queried_at: "2026-11-28T10:00:00Z",
              groups: [
                {
                  display_name: "Gemini Models",
                  description: "Models within this group: Gemini 3 Pro",
                  buckets: [
                    {
                      bucket_id: "gemini-5h",
                      display_name: "Five Hour Limit Remaining",
                      window: "5h",
                      remaining_fraction: 0.75,
                      remaining_amount: null,
                      reset_time: "2026-11-28T12:00:00Z",
                      disabled: false,
                    },
                    // Untouched: its reset is a full window from the request, not a real refill.
                    {
                      bucket_id: "gemini-weekly",
                      display_name: "Weekly Limit Remaining",
                      window: "WEEKLY",
                      remaining_fraction: 1,
                      remaining_amount: null,
                      reset_time: "2026-12-05T10:00:30Z",
                      disabled: false,
                    },
                  ],
                },
                {
                  display_name: "Claude and GPT Models",
                  description: "",
                  buckets: [
                    // Google leaves out a zero fraction, so a spent bucket has only its reset.
                    {
                      bucket_id: "3p-5h",
                      display_name: "Five Hour Limit Remaining",
                      window: "5H",
                      remaining_fraction: null,
                      remaining_amount: null,
                      reset_time: "2026-11-28T11:00:00Z",
                      disabled: false,
                    },
                    {
                      bucket_id: "3p-weekly",
                      display_name: "Weekly Limit Remaining",
                      window: "weekly",
                      remaining_fraction: 1,
                      remaining_amount: null,
                      reset_time: null,
                      disabled: true,
                    },
                  ],
                },
              ],
            },
          }),
        });
        const {
          accounts: [account, other],
          unreadProviders,
        } = yield* (yield* test.api).readAccounts(config);
        expect(unreadProviders).toEqual([]);
        expect(account).toMatchObject({ driver: "antigravity", email: "g@example.com" });
        expect(account?.usageLimits).toEqual({
          checkedAt: "2026-11-28T10:00:00.000Z",
          windows: [
            {
              id: "3p-5h",
              label: "Claude & GPT (shared) · 5-hour",
              kind: "session",
              usedPercent: 100,
              resetsAt: "2026-11-28T11:00:00.000Z",
              windowDurationMins: 300,
            },
            {
              id: "gemini-5h",
              label: "Gemini · 5-hour",
              kind: "session",
              usedPercent: 25,
              resetsAt: "2026-11-28T12:00:00.000Z",
              windowDurationMins: 300,
            },
            {
              id: "gemini-weekly",
              label: "Gemini · Weekly",
              kind: "weekly",
              usedPercent: 0,
              windowDurationMins: 10080,
            },
          ],
        });
        expect(other?.usageLimits.windows).toEqual(account?.usageLimits.windows);
        const paths = test.requests.map((request) => request.path);
        expect(paths.filter((path) => path === "/v8/management/antigravity/quota")).toHaveLength(1);
        expect(paths).not.toContain("/v0/management/api-call");
      }),
  );

  it.effect("falls back to per-model Antigravity quotas when the summary has none", () =>
    Effect.gen(function* () {
      const test = fixture({
        accounts: [antigravityAccount],
        antigravityQuota: relayed({
          summary: { queried_at: "2026-11-28T09:00:00Z", groups: [] },
          models: {
            queried_at: "2026-11-28T10:06:00Z",
            items: [
              { model: "gemini-3-pro-high", display_name: null, remaining_fraction: 0.8 },
              { model: "gemini-3-flash", remaining_fraction: 0.5, reset_time: null },
              { model: "claude-sonnet-4-5", reset_time: "2026-11-28T15:00:00Z" },
              { model: "chat_internal", remaining_fraction: 0 },
            ],
          },
        }),
      });
      const {
        accounts: [account],
      } = yield* (yield* test.api).readAccounts(config);
      expect(account?.usageLimits.checkedAt).toBe("2026-11-28T10:06:00.000Z");
      expect(account?.usageLimits.windows).toEqual([
        {
          id: "claude-quota",
          label: "Claude · Reported quota",
          kind: "other",
          usedPercent: 100,
          resetsAt: "2026-11-28T15:00:00.000Z",
        },
        { id: "gemini-quota", label: "Gemini · Reported quota", kind: "other", usedPercent: 50 },
      ]);
    }),
  );

  it.effect.each([
    {
      name: "a credential the Antigravity client has not used yet",
      quota: relayed({}),
      message: "Antigravity limits appear once Antigravity runs a session through this hub.",
    },
    {
      name: "a credential missing from the relay",
      quota: () => Response.json({ credentials: [] }),
      message: "Antigravity limits appear once Antigravity runs a session through this hub.",
    },
    {
      name: "a hub without the Antigravity relay",
      quota: () => Response.json({}, { status: 404 }),
      message: "Update the hub's CLIProxyAPI to show Antigravity limits.",
    },
    {
      name: "a failing quota read",
      quota: () => Response.json({ error: "secret detail" }, { status: 500 }),
      message: "The hub answered with HTTP 500.",
    },
    {
      name: "a malformed quota answer",
      quota: () => Response.json({ credentials: "x" }),
      message: "The hub returned an unexpected Antigravity quota response.",
    },
  ])("shows no Antigravity limits for $name", ({ quota, message }) =>
    Effect.gen(function* () {
      yield* TestClock.setTime(Date.parse("2026-11-28T12:30:00Z"));
      const test = fixture({ accounts: [antigravityAccount], antigravityQuota: quota });
      const {
        accounts: [account],
      } = yield* (yield* test.api).readAccounts(config);
      expect(account).toMatchObject({ driver: "antigravity", email: "g@example.com" });
      expect(account?.usageLimits).toEqual({
        checkedAt: "2026-11-28T12:30:00.000Z",
        windows: [],
        unavailable: { reason: "probeFailed", message },
      });
    }),
  );

  it.effect.each([
    { name: "a refused xAI call", provider: "xai", status: 403, body: { error: "denied" } },
    { name: "a malformed xAI answer", provider: "xai", status: 200, body: { config: "x" } },
  ])("reports $name as unreadable", ({ provider, status, body }) =>
    Effect.gen(function* () {
      const test = fixture({
        accounts: [{ id: `${provider}.json`, auth_index: "a", provider }],
        upstream: () => ({ status, body }),
      });
      const {
        accounts: [account],
      } = yield* (yield* test.api).readAccounts(config);
      expect(account?.usageLimits.unavailable?.reason).toBe("probeFailed");
    }),
  );

  it.effect("skips accounts of providers the hub table does not know", () =>
    Effect.gen(function* () {
      const test = fixture({
        accounts: [
          { id: "kiro.json", auth_index: "k", provider: "kiro", email: "k@example.com" },
          // Antigravity only allows ACP clients, so its internal quota API is never called.
          { id: "antigravity.json", auth_index: "g", provider: "antigravity", project_id: "p" },
          { ...accounts[0]!, provider: "claude" },
        ],
        upstream: () => ({ status: 200, body: { five_hour: { utilization: 1, resets_at: null } } }),
      });
      const { accounts: result, unreadProviders } = yield* (yield* test.api).readAccounts(config);
      expect(result.map((account) => account.driver)).toEqual(["antigravity", "claudeAgent"]);
      expect(unreadProviders).toEqual(["kiro"]);
      expect(test.requests.map((request) => request.body?.auth_index)).not.toContain("k");
      expect(test.requests.map((request) => request.body?.auth_index)).not.toContain("g");
    }),
  );
  it.effect("pins redemption to the displayed credit and clears only that account's cooldown", () =>
    Effect.gen(function* () {
      const test = fixture();
      const api = yield* test.api;
      expect(yield* api.consume(config, "second.json", "credit-b")).toEqual({ outcome: "reset" });
      expect(yield* api.consume(config, "second.json", "credit-b")).toEqual({ outcome: "reset" });
      const redemptions = test.requests.filter((request) =>
        request.body?.url?.endsWith("/consume"),
      );
      expect(redemptions).toHaveLength(2);
      expect(redemptions[0]?.body?.data).toBe(redemptions[1]?.body?.data);
      expect(redemptions[0]?.body?.data).toBe(
        encodeJson({
          redeem_request_id: "519d5243-011a-5b7b-91f3-44d85f095705",
          credit_id: "credit-b",
        }),
      );
      expect(
        test.requests
          .filter((request) => request.path.endsWith("/reset-quota"))
          .map((request) => request.body?.auth_index),
      ).toEqual(["b", "b"]);
    }),
  );

  it.effect("reads and redeems over the v8 routes of a hub that retired v0", () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(1788710400000);
      const test = fixture({
        v8Only: true,
        accounts: [...accounts, antigravityAccount],
        models: () => Response.json({ models: [{ id: "gpt-6.3-astra" }] }),
        antigravityQuota: relayed({
          summary: {
            queried_at: "2026-09-06T15:55:00Z",
            groups: [
              {
                display_name: "Gemini Models",
                buckets: [
                  {
                    bucket_id: "gemini-5h",
                    window: "5h",
                    remaining_fraction: 0.75,
                    reset_time: "2026-09-06T20:00:00Z",
                    disabled: false,
                  },
                ],
              },
            ],
          },
        }),
        refreshQuota: () => Response.json({}, { status: 200 }),
      });
      const api = yield* test.api;
      const { accounts: result } = yield* api.readAccounts({ ...config, freshAntigravity: true });
      expect(result[0]?.usageLimits.windows).toMatchObject([
        { id: "secondary", usedPercent: 78, kind: "weekly" },
      ]);
      expect(result[0]?.models).toEqual(["gpt-6.3-astra"]);
      expect(result[2]).toMatchObject({
        driver: "antigravity",
        email: "g@example.com",
        models: ["gpt-6.3-astra"],
      });
      expect(result[2]?.usageLimits.windows).toMatchObject([
        { id: "gemini-5h", usedPercent: 25, kind: "session" },
      ]);
      expect(test.requests.map((request) => request.path)).toContain(
        "/v8/management/antigravity/quota/refresh",
      );
      expect(yield* api.consume(config, "second.json", "credit-b")).toEqual({ outcome: "reset" });
      expect(test.requests.at(-1)).toEqual({
        path: "/v8/management/routing/cooldown/reset",
        body: { auth_index: "b" },
      });
    }),
  );

  it.effect("skips disabled accounts and rejects redemption on them", () =>
    Effect.gen(function* () {
      const test = fixture({ accounts: [{ ...accounts[0]!, disabled: true }] });
      const api = yield* test.api;
      expect(yield* api.readAccounts(config)).toEqual({ accounts: [], unreadProviders: [] });
      expect((yield* api.consume(config, "first.json", "credit").pipe(Effect.result))._tag).toBe(
        "Failure",
      );
      expect(test.requests.every((request) => request.path.endsWith("/auth-files"))).toBe(true);
    }),
  );

  it.effect("names the providers of enabled accounts it cannot read", () =>
    Effect.gen(function* () {
      const test = fixture({
        accounts: [
          { id: "kimi.json", auth_index: "k", provider: "kimi-ai" },
          { id: "gemini.json", auth_index: "g", provider: "gemini-cli" },
          { id: "other.json", auth_index: "o", provider: "kimi-ai" },
          { id: "off.json", auth_index: "x", provider: "qwen", disabled: true },
        ],
      });
      const api = yield* test.api;
      expect(yield* api.readAccounts(config)).toEqual({
        accounts: [],
        unreadProviders: ["gemini-cli", "kimi-ai"],
      });
      expect(test.requests.every((request) => request.path.endsWith("/auth-files"))).toBe(true);
    }),
  );

  it.effect("looks up session affinity via zero-upstream management endpoint", () =>
    Effect.gen(function* () {
      const seenUrls: Array<string> = [];
      const http = HttpClient.make((request) =>
        Effect.sync(() => {
          expect(request.method).toBe("GET");
          expect(request.headers.authorization).toBe("Bearer management-secret");
          seenUrls.push(request.url);
          const url = new URL(request.url);
          const sessionId = url.searchParams.get("session_id");
          const provider = url.searchParams.get("provider");
          if (sessionId === "sess-bound" && provider === "claude") {
            return HttpClientResponse.fromWeb(
              request,
              Response.json({
                bound: true,
                session_id: "sess-bound",
                auth_id: "auth-claude-1",
                email: "alice@example.com",
              }),
            );
          }
          if (sessionId === "sess-email-only") {
            return HttpClientResponse.fromWeb(
              request,
              Response.json({
                bound: true,
                session_id: "sess-email-only",
                email: "codex@example.com",
              }),
            );
          }
          if (sessionId === "sess-invalid-email") {
            return HttpClientResponse.fromWeb(
              request,
              Response.json({
                bound: true,
                session_id: "sess-invalid-email",
                email: "account@local.invalid",
              }),
            );
          }
          if (sessionId === "sess-unbound") {
            return HttpClientResponse.fromWeb(
              request,
              Response.json({
                bound: false,
                session_id: "sess-unbound",
                auth_id: "should-ignore",
              }),
            );
          }
          return HttpClientResponse.fromWeb(request, Response.json({}, { status: 404 }));
        }),
      );
      const api = yield* makeCliproxyApi.pipe(
        Effect.provideService(HttpClient.HttpClient, http),
        Effect.provide(NodeCrypto.layer),
      );
      expect(
        yield* api.lookupSessionAffinity(
          { ...config, url: "http://hub.test:8317/v0/management" },
          { sessionId: "sess-bound", provider: "claude" },
        ),
      ).toBe("auth-claude-1");
      expect(
        yield* api.lookupSessionAffinity(
          { ...config, url: "http://hub.test:8317/prefix/management.html" },
          { sessionId: "sess-email-only", provider: "codex" },
        ),
      ).toBe("codex@example.com");
      expect(
        yield* api.lookupSessionAffinity(config, {
          sessionId: "sess-invalid-email",
          provider: "antigravity",
        }),
      ).toBeUndefined();
      expect(
        yield* api.lookupSessionAffinity(config, {
          sessionId: "sess-unbound",
          provider: "claude",
        }),
      ).toBeUndefined();
      expect(
        yield* api.lookupSessionAffinity(config, {
          sessionId: "sess-missing",
          provider: "claude",
        }),
      ).toBeUndefined();
      expect(seenUrls[0]).toBe(
        "http://hub.test:8317/v8/management/routing/session-affinity?session_id=sess-bound&provider=claude",
      );
      expect(seenUrls[1]).toBe(
        "http://hub.test:8317/prefix/v8/management/routing/session-affinity?session_id=sess-email-only&provider=codex",
      );

      // Direct fetch helper and settings-based hub selection prefer matching endpoint origin.
      const fetchCalls: Array<string> = [];
      const mockFetch: typeof fetch = async (input, init) => {
        fetchCalls.push(String(input));
        expect((init?.headers as Record<string, string>)?.Authorization).toMatch(/^Bearer key-/);
        if (String(input).startsWith("http://127.0.0.1:8317/")) {
          return Response.json({ bound: true, auth_id: "auth-local-hub" });
        }
        return Response.json({ bound: true, auth_id: "auth-other-hub" });
      };
      expect(
        yield* lookupCliproxySessionAffinity(
          { url: "http://127.0.0.1:8317", managementKey: "key-local" },
          { sessionId: "sess-1", provider: "codex" },
          mockFetch,
        ),
      ).toBe("auth-local-hub");
      fetchCalls.length = 0;
      const fromSettings = yield* lookupCliproxySessionAffinityFromSettings({
        getSettings: Effect.succeed({
          usageLimitSources: {
            "a-remote": {
              kind: "cliproxy",
              url: "https://remote.example:8317",
              managementKey: "key-remote",
              enabled: true,
            },
            "z-local": {
              kind: "cliproxy",
              url: "http://127.0.0.1:8317",
              managementKey: "key-local",
              enabled: true,
            },
          },
        }),
        input: {
          sessionId: "sess-1",
          provider: "claude",
          endpointUrl: "http://127.0.0.1:8317/v1",
        },
      }).pipe(Effect.provideService(CliproxySessionAffinityFetch, mockFetch));
      expect(fromSettings).toBe("auth-local-hub");
      expect(fetchCalls).toEqual([
        "http://127.0.0.1:8317/v8/management/routing/session-affinity?session_id=sess-1&provider=claude",
      ]);
    }),
  );

  it.effect(
    "fetches aggregated per-provider models with URL normalization, secret resolution, and graceful fallback",
    () =>
      Effect.gen(function* () {
        const seen: Array<{ readonly url: string; readonly auth: string | undefined }> = [];
        const mockFetch: typeof fetch = async (input, init) => {
          const url = String(input);
          const auth = (init?.headers as Record<string, string> | undefined)?.Authorization;
          seen.push({ url, auth });
          if (url.includes("/providers/antigravity/models") && url.includes("hub-ok")) {
            return Response.json({
              provider: "antigravity",
              observed_at: "2026-12-23T16:10:00Z",
              credentials_total: 6,
              credentials_enabled: 6,
              tiers: ["free-tier", "g1-pro-tier", "g1-ultra-tier"],
              models: [
                {
                  id: "gemini-4-neon-high",
                  display_name: "Gemini 4 Neon (High)",
                  bucket: "gemini-weekly",
                  available: true,
                  retry_at: null,
                  supporting_credentials: 5,
                  available_credentials: 2,
                  tiers: ["g1-pro-tier", "g1-ultra-tier"],
                  free_tier_supported: false,
                },
                {
                  id: "gemini-3.5-flash-lite",
                  display_name: "Gemini 3.5 Flash Lite",
                  bucket: "gemini-weekly",
                  available: true,
                  retry_at: null,
                  supporting_credentials: 6,
                  available_credentials: 6,
                  tiers: ["free-tier", "g1-pro-tier", "g1-ultra-tier"],
                  free_tier_supported: true,
                },
              ],
            });
          }
          if (url.includes("hub-mismatch")) {
            return Response.json({
              provider: "claude",
              models: [{ id: "claude-opus-5-6" }],
            });
          }
          if (url.includes("hub-404")) return Response.json({}, { status: 404 });
          if (url.includes("hub-503")) return Response.json({}, { status: 503 });
          if (url.includes("hub-offline")) throw new TypeError("fetch failed");
          return Response.json({ invalid: true }, { status: 200 });
        };

        const resolvedSecret = SecretResolver.SecretResolver.of({
          read: (references) =>
            Effect.succeed(
              references.map((reference) =>
                reference.reference === "op://Vault/CLIProxy/key"
                  ? "resolved-secret-key"
                  : undefined,
              ),
            ),
          invalidate: () => Effect.void,
          label: (provider) => Effect.succeed(String(provider)),
        });

        const catalog = yield* fetchCliproxyProviderModels(
          {
            kind: "cliproxy",
            url: "https://hub-ok.test/cliproxy/management.html?tab=accounts",
            managementKey: SecretReference.make({
              provider: SecretProviderId.make("1password"),
              reference: "op://Vault/CLIProxy/key",
            }),
            enabled: true,
          },
          "antigravity",
          { secretResolver: resolvedSecret, fetchFn: mockFetch },
        );
        expect(catalog).toEqual({
          provider: "antigravity",
          observedAt: "2026-12-23T16:10:00Z",
          credentialsTotal: 6,
          credentialsEnabled: 6,
          tiers: ["free-tier", "g1-pro-tier", "g1-ultra-tier"],
          models: [
            {
              id: "gemini-4-neon-high",
              displayName: "Gemini 4 Neon (High)",
              bucket: "gemini-weekly",
              available: true,
              supportingCredentials: 5,
              availableCredentials: 2,
              tiers: ["g1-pro-tier", "g1-ultra-tier"],
              freeTierSupported: false,
            },
            {
              id: "gemini-3.5-flash-lite",
              displayName: "Gemini 3.5 Flash Lite",
              bucket: "gemini-weekly",
              available: true,
              supportingCredentials: 6,
              availableCredentials: 6,
              tiers: ["free-tier", "g1-pro-tier", "g1-ultra-tier"],
              freeTierSupported: true,
            },
          ],
        });
        expect(seen[0]).toEqual({
          url: "https://hub-ok.test/cliproxy/v8/management/routing/providers/antigravity/models",
          auth: "Bearer resolved-secret-key",
        });

        // 404, 503, network failure, cross-provider mismatch, disabled, and malformed JSON return null cleanly.
        for (const badUrl of [
          "http://hub-404.test:8317/v0/management",
          "http://hub-503.test:8317",
          "http://hub-offline.test:8317",
          "http://hub-mismatch.test:8317",
          "http://hub-badjson.test:8317",
        ]) {
          expect(
            yield* fetchCliproxyProviderModels({ url: badUrl, managementKey: "k" }, "antigravity", {
              fetchFn: mockFetch,
            }),
          ).toBeNull();
        }
        expect(
          yield* fetchCliproxyProviderModels(
            {
              kind: "cliproxy",
              url: "https://hub-ok.test/cliproxy",
              managementKey: "k",
              enabled: false,
            },
            "antigravity",
            { fetchFn: mockFetch },
          ),
        ).toBeNull();

        // Settings lookup unions across enabled hubs when endpointUrl is omitted, and scopes to matching origin when set.
        const multiFetchCalls: Array<string> = [];
        const multiFetch: typeof fetch = async (input) => {
          const url = String(input);
          multiFetchCalls.push(url);
          if (url.startsWith("http://127.0.0.1:8317/")) {
            return Response.json({
              provider: "antigravity",
              credentials_total: 2,
              credentials_enabled: 2,
              tiers: ["g1-pro-tier"],
              models: [
                {
                  id: "gemini-4-neon-high",
                  display_name: "Gemini 4 Neon (High)",
                  available: false,
                  retry_at: "2026-12-23T18:00:00Z",
                  supporting_credentials: 2,
                  available_credentials: 0,
                  tiers: ["g1-pro-tier"],
                  free_tier_supported: false,
                },
              ],
            });
          }
          return Response.json({
            provider: "antigravity",
            credentials_total: 1,
            credentials_enabled: 1,
            tiers: ["free-tier"],
            models: [
              {
                id: "gemini-3.5-flash-lite",
                display_name: "Gemini 3.5 Flash Lite",
                available: true,
                supporting_credentials: 1,
                available_credentials: 1,
                tiers: ["free-tier"],
                free_tier_supported: true,
              },
            ],
          });
        };
        const settings = {
          usageLimitSources: {
            "hub-local": {
              kind: "cliproxy" as const,
              url: "http://127.0.0.1:8317",
              managementKey: "key-local",
              enabled: true,
            },
            "hub-remote": {
              kind: "cliproxy" as const,
              url: "https://hub-remote.test:8317",
              managementKey: "key-remote",
              enabled: true,
            },
          },
        };
        const unioned = yield* fetchCliproxyProviderModelsFromSettings({
          getSettings: Effect.succeed(settings),
          provider: "antigravity",
        }).pipe(Effect.provideService(CliproxyProviderModelsFetch, multiFetch));
        expect(unioned?.credentialsEnabled).toBe(3);
        expect(unioned?.models.map((m) => m.id)).toEqual([
          "gemini-4-neon-high",
          "gemini-3.5-flash-lite",
        ]);

        multiFetchCalls.length = 0;
        const scoped = yield* fetchCliproxyProviderModelsFromSettings({
          getSettings: Effect.succeed(settings),
          provider: "antigravity",
          endpointUrl: "http://localhost:8317/agy/inst-1",
        }).pipe(Effect.provideService(CliproxyProviderModelsFetch, multiFetch));
        expect(scoped?.models.map((m) => m.id)).toEqual(["gemini-4-neon-high"]);
        expect(multiFetchCalls).toEqual([
          "http://127.0.0.1:8317/v8/management/routing/providers/antigravity/models",
        ]);
      }),
  );

  it("matches configured CLIProxyAPI endpoints without false positives on local custom servers", () => {
    expect(cliproxyEndpointMatchesSource("http://127.0.0.1:8317/v1", "http://127.0.0.1:8317")).toBe(
      true,
    );
    expect(cliproxyEndpointMatchesSource("http://localhost:8317/v1", "http://127.0.0.1:8317")).toBe(
      true,
    );
    expect(
      cliproxyEndpointMatchesSource(
        "https://tools.test/cliproxy/v1",
        "https://tools.test/cliproxy/management.html",
      ),
    ).toBe(true);
    expect(
      cliproxyEndpointMatchesSource(
        "https://tools.test/other/v1",
        "https://tools.test/cliproxy/management.html",
      ),
    ).toBe(false);
    expect(cliproxyEndpointMatchesSource("http://127.0.0.1:8080/v1", "http://127.0.0.1:8317")).toBe(
      false,
    );
    const sources = {
      local: {
        kind: "cliproxy" as const,
        url: "http://127.0.0.1:8317",
        managementKey: "secret",
        enabled: true,
      },
      disabled: {
        kind: "cliproxy" as const,
        url: "http://127.0.0.1:8318",
        managementKey: "secret",
        enabled: false,
      },
      otherKind: {
        kind: "http" as const,
        url: "http://127.0.0.1:8319",
        managementKey: "secret",
        enabled: true,
      },
    };
    expect(isConfiguredCliproxyEndpoint("http://127.0.0.1:8317", sources)).toBe(true);
    expect(isConfiguredCliproxyEndpoint("http://localhost:8317/v1", sources)).toBe(true);
    expect(isConfiguredCliproxyEndpoint("http://127.0.0.1:8080/v1", sources)).toBe(false);
    expect(isConfiguredCliproxyEndpoint("http://127.0.0.1:8318/v1", sources)).toBe(false);
    expect(isConfiguredCliproxyEndpoint("http://127.0.0.1:8319/v1", sources)).toBe(false);
    expect(isConfiguredCliproxyEndpoint("https://api.anthropic.com", sources)).toBe(false);
  });
});
