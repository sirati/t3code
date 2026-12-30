import { describe, expect, it } from "@effect/vitest";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProvider } from "@t3tools/contracts/server";
import { DEFAULT_SERVER_SETTINGS } from "@t3tools/contracts/settings";

import {
  buildForkHandoffPrelude,
  buildPostboxDeliveredText,
  resolveLightweightModelSelection,
} from "./AgentCityPresets.ts";
import { classifyUserMessageDestination, heuristicMailboxTriage } from "./AgentCityService.ts";
import { supportsNativeCompactInstructions } from "./ThreadCompactService.ts";

const makeProvider = (
  instanceId: string,
  driver: string,
  models: ReadonlyArray<{ slug: string; name: string }>,
): ServerProvider =>
  ({
    instanceId: ProviderInstanceId.make(instanceId),
    driver: ProviderDriverKind.make(driver),
    status: "ready",
    enabled: true,
    installed: true,
    models: models.map((m) => ({
      slug: m.slug,
      name: m.name,
      isCustom: false,
      capabilities: null,
    })),
  }) as unknown as ServerProvider;

describe("AgentCityPresets & routing", () => {
  it("resolves hidden lightweight model gemini-4-hydrogen from the full provider catalog", () => {
    const antigravity = makeProvider("antigravity", "antigravity", [
      { slug: "gemini-4-neon", name: "Gemini 4 Neon" },
      { slug: "gemini-4-hydrogen", name: "Gemini 4 Hydrogen" },
    ]);
    const fallback = {
      instanceId: ProviderInstanceId.make("antigravity"),
      model: "gemini-4-neon",
    };

    const resolved = resolveLightweightModelSelection({
      providers: [antigravity],
      settings: {
        ...DEFAULT_SERVER_SETTINGS,
        triageModelSelection: null,
      },
      fallback,
    });

    expect(resolved).toEqual({
      instanceId: ProviderInstanceId.make("antigravity"),
      model: "gemini-4-hydrogen",
    });
  });

  it("prefers explicit override and settings.triageModelSelection over catalog heuristics", () => {
    const claude = makeProvider("claudeAgent", "claudeAgent", [
      { slug: "claude-haiku-5-5", name: "Claude Haiku 5.5" },
    ]);
    const customOverride = {
      instanceId: ProviderInstanceId.make("claudeAgent"),
      model: "claude-custom-fast",
    };
    const settingsSelection = {
      instanceId: ProviderInstanceId.make("claudeAgent"),
      model: "claude-haiku-5-5",
    };

    expect(
      resolveLightweightModelSelection({
        override: customOverride,
        providers: [claude],
        settings: { ...DEFAULT_SERVER_SETTINGS, triageModelSelection: settingsSelection },
        fallback: settingsSelection,
      }),
    ).toEqual(customOverride);

    expect(
      resolveLightweightModelSelection({
        providers: [claude],
        settings: { ...DEFAULT_SERVER_SETTINGS, triageModelSelection: settingsSelection },
        fallback: {
          instanceId: ProviderInstanceId.make("claudeAgent"),
          model: "claude-opus-5-5",
        },
      }),
    ).toEqual(settingsSelection);
  });

  it("builds default and custom fork handoff preludes", () => {
    const defaultPrelude = buildForkHandoffPrelude({
      role: "implementation",
      sourceRole: "planning",
    });
    expect(defaultPrelude).toContain("You just got forked.");
    expect(defaultPrelude).toContain("implementation agent for the planning agent");

    const custom = buildForkHandoffPrelude({
      role: "implementation",
      prelude: "Custom transition note.",
    });
    expect(custom).toBe("Custom transition note.");
  });

  it("formats postbox delivered messages with vanilla attribution and UUID reference", () => {
    const delivered = buildPostboxDeliveredText({
      messageId: "550e8400-e29b-41d4-a716-446655440000",
      action: "digest",
      fromLabel: "[Implementer] Core",
      fromLink: "[[Implementer] Core](t3://thread/env-1/thread-impl)",
      subject: "Milestone 1",
      summary: "Finished contracts and SQLite store; moving to RPC layer.",
    });

    expect(delivered).toContain(
      "sent by [[Implementer] Core](t3://thread/env-1/thread-impl), handled by Postbox",
    );
    expect(delivered.toLowerCase()).not.toContain("sent by the postbox agent");
    expect(delivered).toContain("550e8400-e29b-41d4-a716-446655440000");
    expect(delivered).toContain('Call t3_mailbox with action "read"');
  });

  it("heuristically drops routine no-action heartbeats and flags blockers as urgent", () => {
    expect(
      heuristicMailboxTriage({
        subject: "Heartbeat",
        body: "All clear, no action needed, nothing to report.",
      }).action,
    ).toBe("drop");

    expect(
      heuristicMailboxTriage({
        subject: "Scope warning",
        body: "Urgent: implementation drifted off-track and introduced a test regression.",
      }).action,
    ).toBe("urgent");

    expect(
      heuristicMailboxTriage({
        subject: "Progress",
        body: "Completed schema definitions for mailbox messages and verified round-trip persistence.",
      }).action,
    ).toBe("digest");
  });

  it("routes open-ended discussion to research and concrete execution to main", () => {
    expect(
      classifyUserMessageDestination(
        "Let's brainstorm and explore the trade-offs between two approaches before deciding.",
      ).destination,
    ).toBe("research");

    expect(
      classifyUserMessageDestination(
        "Implement the postbox RPC endpoints and ship the PR once tests pass.",
      ).destination,
    ).toBe("main");
  });

  it("detects providers supporting native /compact instructions", () => {
    expect(supportsNativeCompactInstructions(ProviderDriverKind.make("claudeAgent"))).toBe(true);
    expect(supportsNativeCompactInstructions(ProviderDriverKind.make("antigravity"))).toBe(true);
    expect(supportsNativeCompactInstructions(ProviderDriverKind.make("pi"))).toBe(true);
    expect(supportsNativeCompactInstructions(ProviderDriverKind.make("opencode2"))).toBe(true);
    expect(supportsNativeCompactInstructions(ProviderDriverKind.make("codex"))).toBe(false);
    expect(supportsNativeCompactInstructions(null)).toBe(false);
  });
});
