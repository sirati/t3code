import { describe, expect, it } from "@effect/vitest";
import { RunId } from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProviderUsageWindow } from "@t3tools/contracts/providerUsageLimits";
import type { ServerProvider } from "@t3tools/contracts/server";
import { DEFAULT_SERVER_SETTINGS } from "@t3tools/contracts/settings";

import {
  DEFAULT_MAILBOX_HARNESS_CONFIGS,
  isUsageLimitRunFailure,
  readMailboxHarnessConfigsFromSettings,
  resolveMailboxModelPlan,
  selectAvailableMailboxModel,
} from "./MailboxModelPolicy.ts";

const makeProvider = (options: {
  readonly instanceId: string;
  readonly driver: string;
  readonly models: ReadonlyArray<{ slug: string; name: string; aliases?: ReadonlyArray<string> }>;
  readonly enabled?: boolean;
  readonly installed?: boolean;
  readonly status?: "ready" | "error" | "disabled";
  readonly authStatus?: "authenticated" | "unauthenticated";
  readonly usageWindows?: ReadonlyArray<ServerProviderUsageWindow>;
}): ServerProvider =>
  ({
    instanceId: ProviderInstanceId.make(options.instanceId),
    driver: ProviderDriverKind.make(options.driver),
    status: options.status ?? "ready",
    enabled: options.enabled ?? true,
    installed: options.installed ?? true,
    auth: { status: options.authStatus ?? "authenticated" },
    models: options.models.map((m) => ({
      slug: m.slug,
      name: m.name,
      ...(m.aliases ? { aliases: m.aliases } : {}),
      isCustom: false,
      capabilities: null,
    })),
    ...(options.usageWindows ? { usageLimits: { windows: options.usageWindows } } : {}),
  }) as unknown as ServerProvider;

describe("MailboxModelPolicy", () => {
  it("defaults Antigravity mailbox model to gemini-helium with configurable fallback entries", () => {
    expect(DEFAULT_MAILBOX_HARNESS_CONFIGS.antigravity?.model).toBe("gemini-helium");

    const antigravity = makeProvider({
      instanceId: "antigravity",
      driver: "antigravity",
      models: [
        { slug: "gemini-4-neon", name: "Gemini 4 Neon" },
        { slug: "gemini-helium", name: "Gemini Helium" },
        { slug: "gemini-4-hydrogen", name: "Gemini 4 Hydrogen" },
      ],
    });

    const plan = resolveMailboxModelPlan({
      ownerProviderInstanceId: ProviderInstanceId.make("antigravity"),
      ownerModelFallback: {
        instanceId: ProviderInstanceId.make("antigravity"),
        model: "gemini-4-neon",
      },
      settings: DEFAULT_SERVER_SETTINGS,
      providers: [antigravity],
    });

    expect(plan.harness).toBe("antigravity");
    expect(plan.primary).toEqual({
      instanceId: ProviderInstanceId.make("antigravity"),
      model: "gemini-helium",
    });
    expect(plan.fallbackChain).toEqual([
      {
        providerInstanceId: ProviderInstanceId.make("antigravity"),
        model: "gemini-4-hydrogen",
      },
    ]);
  });

  it("reads per-harness mailbox model and ordered fallback chains structurally from ServerSettings", () => {
    const customSettings = {
      ...DEFAULT_SERVER_SETTINGS,
      mailboxHarnessConfigs: {
        antigravity: {
          model: "gemini-helium",
          options: { reasoningEffort: "low" },
          fallbacks: [
            {
              providerInstanceId: "antigravity",
              model: "gemini-4-hydrogen",
            },
            {
              providerInstanceId: "claudeAgent",
              model: "claude-haiku-5-5",
              options: { reasoningEffort: "low" },
            },
          ],
        },
        codex: {
          model: "gpt-6-luna",
          fallbacks: [
            {
              providerInstanceId: "antigravity",
              model: "gemini-helium",
            },
          ],
        },
      },
    };

    const parsed = readMailboxHarnessConfigsFromSettings(customSettings);
    expect(parsed.antigravity?.model).toBe("gemini-helium");
    expect(parsed.antigravity?.fallbacks).toHaveLength(2);
    expect(parsed.codex?.model).toBe("gpt-6-luna");

    const antigravity = makeProvider({
      instanceId: "antigravity",
      driver: "antigravity",
      models: [
        { slug: "gemini-4-helium", name: "Gemini 4 Helium", aliases: ["gemini-helium"] },
        { slug: "gemini-4-hydrogen", name: "Gemini 4 Hydrogen" },
      ],
    });
    const claude = makeProvider({
      instanceId: "claudeAgent",
      driver: "claudeAgent",
      models: [{ slug: "claude-haiku-5-5", name: "Claude Haiku 5.5" }],
    });

    const plan = resolveMailboxModelPlan({
      ownerProviderInstanceId: ProviderInstanceId.make("antigravity"),
      ownerModelFallback: {
        instanceId: ProviderInstanceId.make("antigravity"),
        model: "gemini-4-neon",
      },
      settings: customSettings,
      providers: [antigravity, claude],
    });

    // Resolves alias to catalog slug and preserves options + cross-harness fallback order.
    expect(plan.primary).toEqual({
      instanceId: ProviderInstanceId.make("antigravity"),
      model: "gemini-4-helium",
      options: [{ id: "reasoningEffort", value: "low" }],
    });
    expect(plan.fallbackChain).toEqual([
      {
        providerInstanceId: ProviderInstanceId.make("antigravity"),
        model: "gemini-4-hydrogen",
      },
      {
        providerInstanceId: ProviderInstanceId.make("claudeAgent"),
        model: "claude-haiku-5-5",
        options: [{ id: "reasoningEffort", value: "low" }],
      },
    ]);
  });

  it("skips quota-exhausted and disabled entries to select the next available fallback in order", () => {
    const nowMs = Date.parse("2026-12-23T12:00:00.000Z");
    const futureReset = "2026-12-23T15:00:00.000Z";

    const antigravity = makeProvider({
      instanceId: "antigravity",
      driver: "antigravity",
      models: [
        { slug: "gemini-helium", name: "Gemini Helium" },
        { slug: "gemini-4-hydrogen", name: "Gemini 4 Hydrogen" },
      ],
      usageWindows: [
        {
          id: "gemini-daily",
          label: "Gemini",
          usedPercent: 100,
          resetsAt: futureReset,
        } as unknown as ServerProviderUsageWindow,
      ],
    });
    const disabledCodex = makeProvider({
      instanceId: "codex",
      driver: "codex",
      enabled: false,
      models: [{ slug: "gpt-6-luna", name: "GPT-6 Luna" }],
    });
    const claude = makeProvider({
      instanceId: "claudeAgent",
      driver: "claudeAgent",
      models: [{ slug: "claude-haiku-5-5", name: "Claude Haiku 5.5" }],
      usageWindows: [
        {
          id: "five_hour",
          label: "5h",
          usedPercent: 25,
          resetsAt: futureReset,
        } as unknown as ServerProviderUsageWindow,
      ],
    });

    const selected = selectAvailableMailboxModel({
      candidates: [
        { instanceId: ProviderInstanceId.make("antigravity"), model: "gemini-helium" },
        { instanceId: ProviderInstanceId.make("codex"), model: "gpt-6-luna" },
        { instanceId: ProviderInstanceId.make("claudeAgent"), model: "claude-haiku-5-5" },
      ],
      providers: [antigravity, disabledCodex, claude],
      nowMs,
    });

    expect(selected).not.toBeNull();
    expect(selected?.switched).toBe(true);
    expect(selected?.candidateIndex).toBe(2);
    expect(selected?.selection).toEqual({
      instanceId: ProviderInstanceId.make("claudeAgent"),
      model: "claude-haiku-5-5",
    });
    expect(selected?.skippedReasons.map((r) => r.reason)).toEqual([
      "quota_exhausted",
      "provider_disabled",
    ]);
  });

  it("detects usage-limit run failures from structured failure classes and 429 error text", () => {
    const run = {
      id: RunId.make("run:fail-1"),
      status: "failed" as const,
      rootNodeId: "node:root" as never,
    };

    expect(
      isUsageLimitRunFailure({
        run,
        shell: { lastErrorClass: "usage_limit", lastError: null, limitRecovery: null },
      }),
    ).toBe(true);

    expect(
      isUsageLimitRunFailure({
        run,
        shell: {
          lastErrorClass: null,
          lastError: "Error 429, Status: RESOURCE_EXHAUSTED, QUOTA_EXHAUSTED",
          limitRecovery: null,
        },
      }),
    ).toBe(true);

    expect(
      isUsageLimitRunFailure({
        run,
        shell: {
          lastErrorClass: null,
          lastError: "SyntaxError: unexpected token",
          limitRecovery: null,
        },
      }),
    ).toBe(false);
  });
});
