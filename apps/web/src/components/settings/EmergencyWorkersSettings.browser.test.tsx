import { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import { DEFAULT_EMERGENCY_GPU_SWITCH_SOCKET_PATH } from "@t3tools/contracts/emergency";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProvider } from "@t3tools/contracts/server";
import {
  DEFAULT_UNIFIED_SETTINGS,
  type EmergencySettingsPatch,
  type UnifiedSettings,
} from "@t3tools/contracts/settings";
import { applyServerSettingsPatch } from "@t3tools/shared/serverSettings";
import { useState } from "react";
import { describe, expect, it } from "vite-plus/test";
import { page, userEvent } from "vite-plus/test/browser";

import "~/index.css";
import { render } from "../../../test/render";
import { EmergencyWorkersSettingsView } from "./EmergencyWorkersSettings";

const ENV_ID = EnvironmentId.make("env-emergency");
const CODEX_ID = ProviderInstanceId.make("codex");
const CLAUDE_ID = ProviderInstanceId.make("claudeAgent");
const NINFER_ID = ProviderInstanceId.make("opencode-ninfer");

function makeProviders(): ReadonlyArray<ServerProvider> {
  return [
    {
      driver: ProviderDriverKind.make("codex"),
      instanceId: CODEX_ID,
      displayName: "Codex",
      enabled: true,
      installed: true,
      version: "1.0.0",
      status: "ready",
      auth: { status: "authenticated" },
      checkedAt: "2026-01-01T00:00:00.000Z",
      slashCommands: [],
      skills: [],
      models: [{ slug: "gpt-5.4", name: "GPT-5.4", isCustom: false, capabilities: null }],
    },
    {
      driver: ProviderDriverKind.make("claudeAgent"),
      instanceId: CLAUDE_ID,
      displayName: "Claude",
      enabled: true,
      installed: true,
      version: "1.0.0",
      status: "ready",
      auth: { status: "authenticated" },
      checkedAt: "2026-01-01T00:00:00.000Z",
      slashCommands: [],
      skills: [],
      models: [{ slug: "claude-opus-4-6", name: "Opus 4.6", isCustom: false, capabilities: null }],
    },
    {
      driver: ProviderDriverKind.make("opencode"),
      instanceId: NINFER_ID,
      displayName: "Local NInfer",
      enabled: true,
      installed: true,
      version: "1.0.0",
      status: "warning",
      auth: { status: "unknown" },
      checkedAt: "2026-01-01T00:00:00.000Z",
      slashCommands: [],
      skills: [],
      models: [{ slug: "qwen-local", name: "Qwen 3 Local", isCustom: true, capabilities: null }],
    },
  ];
}

function makeHarness(options?: {
  readonly initialSettings?: UnifiedSettings;
  readonly writable?: boolean;
}) {
  let latest: UnifiedSettings =
    options?.initialSettings ?? structuredClone(DEFAULT_UNIFIED_SETTINGS);
  const providers = makeProviders();
  const writable = options?.writable ?? true;

  function Harness() {
    const [settings, setSettings] = useState<UnifiedSettings>(latest);
    const applyPatch = (emergency: EmergencySettingsPatch) => {
      setSettings((current) => {
        const merged = applyServerSettingsPatch(current, { emergency });
        const next: UnifiedSettings = { ...current, emergency: merged.emergency };
        latest = next;
        return next;
      });
    };
    return (
      <EmergencyWorkersSettingsView
        environmentId={ENV_ID}
        providers={providers}
        settings={settings}
        mixedEmergency={false}
        writable={writable}
        serverScoped={false}
        hasConnectedEnvironments
        onUpdateEmergency={applyPatch}
        onOpenProviderSetup={() => {}}
      />
    );
  }

  return {
    Harness,
    readSettings: () => latest,
  };
}

describe("EmergencyWorkersSettingsView", () => {
  it("adds, reorders, toggles, updates timeout and socket path, and removes workers", async () => {
    const { Harness, readSettings } = makeHarness();
    await using _screen = await render(<Harness />);

    await expect.element(page.getByText("No emergency workers configured")).toBeVisible();

    await userEvent.click(page.getByRole("button", { name: "Add worker" }));
    expect(readSettings().emergency.workers).toEqual([
      {
        id: "worker-1",
        modelSelection: { instanceId: CODEX_ID, model: "gpt-5.4" },
        enabled: true,
      },
    ]);
    await expect.element(page.getByText("Tier 2 · Remote")).toBeVisible();

    await userEvent.click(page.getByRole("switch", { name: "Add as Local NInfer fallback" }));
    await userEvent.click(page.getByRole("button", { name: "Add worker" }));
    expect(readSettings().emergency.workers).toHaveLength(2);
    expect(readSettings().emergency.workers[1]).toMatchObject({
      id: "worker-2",
      localNinferFallback: true,
    });
    await expect.element(page.getByText("Tier 3 · Local NInfer fallback")).toBeVisible();

    await userEvent.click(page.getByRole("switch", { name: "Enable emergency worker 1" }));
    expect(readSettings().emergency.workers[0]?.enabled).toBe(false);

    await userEvent.click(page.getByRole("switch", { name: "Local NInfer fallback for worker 2" }));
    expect(readSettings().emergency.workers[1]?.localNinferFallback).toBeUndefined();

    await userEvent.click(page.getByRole("button", { name: "Move worker 2 up" }));
    expect(readSettings().emergency.workers.map((worker) => worker.id)).toEqual([
      "worker-2",
      "worker-1",
    ]);

    await userEvent.click(page.getByRole("button", { name: "Remove emergency worker 1" }));
    expect(readSettings().emergency.workers.map((worker) => worker.id)).toEqual(["worker-1"]);

    const timeoutInput = page.getByRole("textbox", { name: "Default ack timeout in seconds" });
    await userEvent.clear(timeoutInput);
    await userEvent.type(timeoutInput, "180{Enter}");
    expect(readSettings().emergency.defaultAckTimeoutSecs).toBe(180);

    const socketInput = page.getByRole("textbox", { name: "gpu-switch socket path" });
    await userEvent.clear(socketInput);
    await userEvent.type(socketInput, "/tmp/custom-gpu-switch.sock");
    await userEvent.tab();
    expect(readSettings().emergency.gpuSwitchSocketPath).toBe("/tmp/custom-gpu-switch.sock");

    await userEvent.click(
      page.getByRole("button", { name: "Reset gpu-switch socket path to default" }),
    );
    expect(readSettings().emergency.gpuSwitchSocketPath).toBe(
      DEFAULT_EMERGENCY_GPU_SWITCH_SOCKET_PATH,
    );
  });

  it("disables editing on read-only sessions", async () => {
    const initialSettings: UnifiedSettings = {
      ...structuredClone(DEFAULT_UNIFIED_SETTINGS),
      emergency: {
        ...DEFAULT_UNIFIED_SETTINGS.emergency,
        workers: [
          {
            id: "worker-1",
            modelSelection: { instanceId: CODEX_ID, model: "gpt-5.4" },
            enabled: true,
          },
        ],
      },
    };
    const { Harness } = makeHarness({ initialSettings, writable: false });
    await using _screen = await render(<Harness />);

    await expect
      .element(page.getByRole("button", { name: "Remove emergency worker 1" }))
      .toBeDisabled();
    await expect
      .element(page.getByRole("switch", { name: "Enable emergency worker 1" }))
      .toBeDisabled();
    await expect.element(page.getByRole("button", { name: "Add worker" })).toBeDisabled();
  });
});
