import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type {
  ServerProviderUsageLimits,
  UsageLimitSourceSnapshot,
} from "@t3tools/contracts/providerUsageLimits";
import type { ServerProvider } from "@t3tools/contracts/server";
import { UsageLimitSourceId } from "@t3tools/contracts/usageLimitSourceId";
import { describe, expect, it } from "vite-plus/test";

import { poolSources, resolveThreadDetailsLimits } from "./ThreadDetailsUsage.logic";

const now = Date.parse("2026-10-30T12:00:00.000Z");
const checkedAt = "2026-10-30T11:59:00.000Z";
const claude = ProviderDriverKind.make("claudeAgent");
const codex = ProviderDriverKind.make("codex");
const instanceId = ProviderInstanceId.make("claudeAgent");

function limitsAt(usedPercent: number): ServerProviderUsageLimits {
  return {
    checkedAt,
    windows: [
      {
        id: "five_hour",
        kind: "session",
        label: "Session",
        usedPercent,
        windowDurationMins: 300,
        resetsAt: "2026-10-30T13:17:00.000Z",
      },
    ],
  };
}

const unsupported: ServerProviderUsageLimits = {
  checkedAt,
  windows: [],
  unavailable: { reason: "unsupported" },
};

function claudeInstance(usageLimits: ServerProviderUsageLimits): ServerProvider {
  return {
    instanceId,
    driver: claude,
    enabled: true,
    installed: true,
    version: null,
    status: "ready",
    auth: {
      status: "authenticated",
      type: "customEndpoint",
      label: "Custom API endpoint",
      endpoint: "http://127.0.0.1:8317",
    },
    checkedAt,
    models: [],
    slashCommands: [],
    skills: [],
    usageLimits,
  };
}

interface HubAccountInput {
  readonly id: string;
  readonly driver?: ProviderDriverKind;
  readonly models?: readonly string[];
  readonly limits: ServerProviderUsageLimits;
}

function hub(
  label: string,
  accounts: readonly HubAccountInput[],
  origin = "http://127.0.0.1:8317",
): UsageLimitSourceSnapshot {
  return {
    id: UsageLimitSourceId.make(label),
    kind: "cliproxy",
    label,
    origin,
    checkedAt,
    accounts: accounts.map((account) => ({
      id: account.id,
      driver: account.driver ?? claude,
      ...(account.models ? { models: account.models } : {}),
      usageLimits: account.limits,
    })),
  };
}

function shown(
  own: ServerProviderUsageLimits,
  sources: readonly UsageLimitSourceSnapshot[],
  model: string | null,
) {
  const resolved = resolveThreadDetailsLimits(
    instanceId,
    model,
    [claudeInstance(own)],
    sources,
    now,
  );
  if (resolved?.kind !== "pool") return resolved;
  return {
    kind: resolved.kind,
    rows: resolved.windows.map((window) => ({
      label: window.label,
      left: window.remainingPercent,
      accounts: window.members.length,
      from: poolSources(window),
    })),
  };
}

describe("resolveThreadDetailsLimits", () => {
  it("pools only the accounts the hub routes the model to, even of another driver", () => {
    const sources = [
      hub("Hub", [
        { id: "a.json", models: ["claude-opus-5-5"], limits: limitsAt(10) },
        { id: "c.json", driver: codex, models: ["gpt-5.6-sol"], limits: limitsAt(30) },
      ]),
    ];
    expect(shown(unsupported, sources, "gpt-5.6-sol[1m]")).toEqual({
      kind: "pool",
      rows: [{ label: "Session", left: 70, accounts: 1, from: { hubs: ["Hub"], signedIn: false } }],
    });
  });

  it("orders pooled Thread Details columns by main weekly next reset and separates Antigravity buckets", () => {
    const at = (days: number, hours = 0) =>
      new Date(now + (days * 24 + hours) * 60 * 60_000).toISOString();
    const claudeSources = [
      hub("Hub", [
        {
          id: "late.json",
          limits: {
            checkedAt,
            windows: [
              {
                id: "five_hour",
                kind: "session",
                label: "Session",
                usedPercent: 10,
                resetsAt: at(0, 1),
              },
              {
                id: "seven_day",
                kind: "weekly",
                label: "Weekly",
                usedPercent: 20,
                resetsAt: at(4),
              },
            ],
          },
        },
        {
          id: "early.json",
          limits: {
            checkedAt,
            windows: [
              {
                id: "five_hour",
                kind: "session",
                label: "Session",
                usedPercent: 30,
                resetsAt: at(0, 4),
              },
              {
                id: "seven_day",
                kind: "weekly",
                label: "Weekly",
                usedPercent: 50,
                resetsAt: at(1, 7),
              },
            ],
          },
        },
      ]),
    ];
    const claudeResolved = resolveThreadDetailsLimits(
      instanceId,
      "claude-opus-5-5",
      [claudeInstance(unsupported)],
      claudeSources,
      now,
    );
    expect(claudeResolved?.kind).toBe("pool");
    if (claudeResolved?.kind === "pool") {
      expect(
        claudeResolved.windows
          .find((window) => window.kind === "weekly")
          ?.columns.map((column) => column.account.displayName),
      ).toEqual(["early", "late"]);
    }

    const antigravity = ProviderDriverKind.make("antigravity");
    const agyInstanceId = ProviderInstanceId.make("antigravity");
    const agyInstance: ServerProvider = {
      ...claudeInstance(unsupported),
      instanceId: agyInstanceId,
      driver: antigravity,
    };
    const agySources = [
      hub("Hub", [
        {
          id: "a.json",
          driver: antigravity,
          limits: {
            checkedAt,
            windows: [
              {
                id: "gemini-weekly",
                kind: "weekly",
                label: "Gemini · Weekly",
                usedPercent: 10,
                resetsAt: at(5),
              },
              {
                id: "3p-weekly",
                kind: "weekly",
                label: "Claude & GPT (shared) · Weekly",
                usedPercent: 20,
                resetsAt: at(1),
              },
            ],
          },
        },
        {
          id: "b.json",
          driver: antigravity,
          limits: {
            checkedAt,
            windows: [
              {
                id: "gemini-weekly",
                kind: "weekly",
                label: "Gemini · Weekly",
                usedPercent: 30,
                resetsAt: at(2),
              },
              {
                id: "3p-weekly",
                kind: "weekly",
                label: "Claude & GPT (shared) · Weekly",
                usedPercent: 40,
                resetsAt: at(4),
              },
            ],
          },
        },
      ]),
    ];
    const agyAll = resolveThreadDetailsLimits(agyInstanceId, null, [agyInstance], agySources, now);
    expect(agyAll?.kind).toBe("pool");
    if (agyAll?.kind === "pool") {
      expect(
        agyAll.pools.map((pool) => ({
          id: pool.id,
          accounts: pool.accounts.map((account) => account.displayName),
        })),
      ).toEqual([
        { id: "antigravity:gemini", accounts: ["b", "a"] },
        { id: "antigravity:claude", accounts: ["a", "b"] },
      ]);
    }
  });
});
