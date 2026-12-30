import { RegistryContext } from "@effect/atom-react";
import { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProvider } from "@t3tools/contracts/server";
import { expect, it } from "vite-plus/test";
import { page } from "vite-plus/test/browser";

import "~/index.css";
import { render } from "../../../test/render";
import {
  deriveProviderInstanceEntries,
  resolveProviderInstanceInitials,
} from "~/providerInstances";
import { appAtomRegistry } from "../../rpc/atomRegistry";
import { UsageLimitsPooled } from "./UsageLimitsPooled";

const now = Date.parse("2026-01-01T00:00:00.000Z");

function claude(instanceId: string, usedPercent: number, resetsAt: string): ServerProvider {
  return {
    instanceId: ProviderInstanceId.make(instanceId),
    driver: ProviderDriverKind.make("claudeAgent"),
    displayName: "Claude",
    enabled: true,
    installed: true,
    version: null,
    status: "ready",
    auth: { status: "authenticated", email: `${instanceId}@example.com` },
    checkedAt: "2026-01-01T00:00:00.000Z",
    models: [],
    slashCommands: [],
    skills: [],
    usageLimits: {
      checkedAt: "2026-01-01T00:00:00.000Z",
      windows: [
        {
          id: "seven_day",
          kind: "weekly",
          label: "Weekly",
          usedPercent,
          resetsAt,
          windowDurationMins: 7 * 24 * 60,
        },
      ],
    },
  };
}

it.each([
  ["default account resets first", "2026-01-03T00:00:00.000Z", "2026-01-07T00:00:00.000Z"],
  ["second account resets first", "2026-01-07T00:00:00.000Z", "2026-01-03T00:00:00.000Z"],
])("popover badges match the model picker when the %s", async (_, defaultReset, secondReset) => {
  const providers = [
    claude("claudeAgent", 88, defaultReset),
    claude("claudeAgent_2", 0, secondReset),
  ];
  const entries = deriveProviderInstanceEntries(providers);
  const [defaultBadge, secondBadge] = entries.map((entry) =>
    resolveProviderInstanceInitials(entry, entries),
  );
  expect(defaultBadge).not.toBe(secondBadge);

  await using screen = await render(
    <RegistryContext.Provider value={appAtomRegistry}>
      <UsageLimitsPooled
        now={now}
        presentations={
          new Map([
            [
              EnvironmentId.make("primary"),
              { entry: { target: { label: "Local" } }, serverConfig: { providers } },
            ],
          ])
        }
      />
    </RegistryContext.Provider>,
  );

  const popoverBadge = async (segment: RegExp, left: string) => {
    await screen.getByRole("button", { name: segment }).first().hover();
    // The outgoing segment's panel stays mounted while the shared popover moves.
    const panel = () => page.getByRole("dialog").query()?.querySelector("[data-current]");
    await expect.poll(() => panel()?.textContent).toContain(left);
    return panel()?.querySelector("[aria-hidden]:not(svg)")?.textContent;
  };
  expect({
    default: await popoverBadge(/12% left/, "12%"),
    second: await popoverBadge(/100% left/, "100%"),
  }).toEqual({ default: defaultBadge, second: secondBadge });
});

it("separates Antigravity Gemini and Claude sections with independent weekly reset orders and keeps monthly after weekly", async () => {
  const antigravity = ProviderDriverKind.make("antigravity");
  const codex = ProviderDriverKind.make("codex");
  const at = (days: number, hours = 0) =>
    new Date(now + (days * 24 + hours) * 60 * 60_000).toISOString();
  const makeProvider = (
    instanceId: string,
    driver: ProviderDriverKind,
    displayName: string,
    windows: NonNullable<ServerProvider["usageLimits"]>["windows"],
    extra?: Partial<NonNullable<ServerProvider["usageLimits"]>>,
  ): ServerProvider => ({
    instanceId: ProviderInstanceId.make(instanceId),
    driver,
    displayName,
    enabled: true,
    installed: true,
    version: null,
    status: "ready",
    auth: { status: "authenticated", email: `${instanceId}@example.com` },
    checkedAt: "2026-01-01T00:00:00.000Z",
    models: [],
    slashCommands: [],
    skills: [],
    usageLimits: {
      checkedAt: "2026-01-01T00:00:00.000Z",
      windows,
      ...extra,
    },
  });

  const providers = [
    makeProvider(
      "agy-a",
      antigravity,
      "Alpha",
      [
        {
          id: "gemini-weekly",
          kind: "weekly",
          label: "Gemini · Weekly",
          usedPercent: 20,
          resetsAt: at(5),
        },
        {
          id: "3p-weekly",
          kind: "weekly",
          label: "Claude & GPT (shared) · Weekly",
          usedPercent: 30,
          resetsAt: at(1),
        },
      ],
      { externalUsage: { label: "Antigravity external", url: "https://example.com/agy" } },
    ),
    makeProvider("agy-b", antigravity, "Beta", [
      {
        id: "gemini-weekly",
        kind: "weekly",
        label: "Gemini · Weekly",
        usedPercent: 40,
        resetsAt: at(2),
      },
      {
        id: "3p-weekly",
        kind: "weekly",
        label: "Claude & GPT (shared) · Weekly",
        usedPercent: 50,
        resetsAt: at(4),
      },
    ]),
    makeProvider("codex-monthly", codex, "Go Monthly", [
      {
        id: "primary",
        kind: "monthly",
        label: "Monthly",
        usedPercent: 10,
        resetsAt: at(0, 6),
      },
    ]),
    makeProvider("codex-weekly", codex, "Plus Weekly", [
      {
        id: "secondary",
        kind: "weekly",
        label: "Weekly",
        usedPercent: 25,
        resetsAt: at(5),
      },
    ]),
  ];

  await using screen = await render(
    <RegistryContext.Provider value={appAtomRegistry}>
      <UsageLimitsPooled
        now={now}
        presentations={
          new Map([
            [
              EnvironmentId.make("primary"),
              { entry: { target: { label: "Local" } }, serverConfig: { providers } },
            ],
          ])
        }
      />
    </RegistryContext.Provider>,
  );

  const sectionSegmentLabels = (heading: string) => {
    const element = screen.getByRole("heading", { name: heading }).element();
    const section = element.closest("section");
    return [...(section?.querySelectorAll("button[aria-label]") ?? [])]
      .map((button) => button.getAttribute("aria-label") ?? "")
      .filter((label) => label.includes("% left"));
  };

  expect(sectionSegmentLabels("Antigravity · Gemini").map((label) => label.split(":")[0])).toEqual([
    "Beta",
    "Alpha",
  ]);
  expect(sectionSegmentLabels("Antigravity · Claude").map((label) => label.split(":")[0])).toEqual([
    "Alpha",
    "Beta",
  ]);
  expect(screen.getByRole("button", { name: "Antigravity external" }).all()).toHaveLength(1);
  // Codex weekly account appears before Codex monthly-only account even though monthly resets sooner.
  const codexSection = screen.getByRole("heading", { name: "Codex" }).element().closest("section");
  const codexHeadings = [...(codexSection?.querySelectorAll("span.text-sm.font-medium") ?? [])].map(
    (node) => node.textContent,
  );
  expect(codexHeadings).toEqual(["Weekly", "Monthly"]);
  const weeklySegment = codexSection
    ?.querySelectorAll("button[aria-label]")
    .item(0)
    ?.getAttribute("aria-label");
  expect(weeklySegment).toContain("Plus Weekly");
});
