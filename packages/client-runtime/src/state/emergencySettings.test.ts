import {
  DEFAULT_EMERGENCY_ACK_TIMEOUT_SECS,
  DEFAULT_EMERGENCY_GPU_SWITCH_SOCKET_PATH,
} from "@t3tools/contracts/emergency";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProvider } from "@t3tools/contracts/server";
import { DEFAULT_EMERGENCY_SETTINGS, type EmergencyWorkerEntry } from "@t3tools/contracts/settings";
import { describe, expect, it } from "vite-plus/test";

import {
  MAX_EMERGENCY_ACK_TIMEOUT_SECS,
  MIN_EMERGENCY_ACK_TIMEOUT_SECS,
  addEmergencyWorker,
  areEmergencySettingsEqual,
  buildEmergencySettingsPatch,
  canMoveEmergencyWorker,
  clampEmergencyAckTimeoutSecs,
  collectEmergencySelectableModels,
  formatEmergencyWorkerSelection,
  moveEmergencyWorker,
  normalizeEmergencyGpuSwitchSocketPath,
  orderedEmergencyWorkers,
  partitionEmergencyWorkers,
  removeEmergencyWorker,
  toggleEmergencyWorkerEnabled,
  toggleEmergencyWorkerLocalNinfer,
  updateEmergencyWorkerModel,
} from "./emergencySettings.ts";

const CODEX_ID = ProviderInstanceId.make("codex");
const CLAUDE_ID = ProviderInstanceId.make("claudeAgent");
const LOCAL_NINFER_ID = ProviderInstanceId.make("opencode-ninfer");

function selection(
  instanceId: ProviderInstanceId,
  model: string,
  options?: ModelSelection["options"],
): ModelSelection {
  return options ? { instanceId, model, options } : { instanceId, model };
}

function makeProvider(
  overrides: {
    readonly driver?: ServerProvider["driver"];
    readonly instanceId?: ServerProvider["instanceId"];
    readonly displayName?: string;
    readonly enabled?: boolean;
    readonly installed?: boolean;
    readonly models?: ServerProvider["models"];
  } = {},
): ServerProvider {
  return {
    driver: overrides.driver ?? ProviderDriverKind.make("codex"),
    instanceId: overrides.instanceId ?? CODEX_ID,
    ...(overrides.displayName !== undefined ? { displayName: overrides.displayName } : {}),
    enabled: overrides.enabled ?? true,
    installed: overrides.installed ?? true,
    version: "1.0.0",
    status: "ready",
    auth: { status: "authenticated" },
    checkedAt: "2026-01-01T00:00:00.000Z",
    slashCommands: [],
    skills: [],
    models: overrides.models ?? [
      {
        slug: "gpt-5.4",
        name: "GPT-5.4",
        isCustom: false,
        capabilities: {
          optionDescriptors: [
            {
              id: "reasoningEffort",
              label: "Effort",
              type: "select",
              options: [
                { id: "medium", label: "Medium" },
                { id: "high", label: "High" },
              ],
              currentValue: "medium",
            },
          ],
        },
      },
    ],
  };
}

describe("emergencySettings", () => {
  it("adds workers with unique ids and keeps remote Tier 2 workers before local NInfer Tier 3", () => {
    let workers: ReadonlyArray<EmergencyWorkerEntry> = [];
    workers = addEmergencyWorker(workers, selection(CODEX_ID, "gpt-5.4"));
    workers = addEmergencyWorker(workers, selection(LOCAL_NINFER_ID, "qwen-local"), {
      localNinferFallback: true,
    });
    workers = addEmergencyWorker(workers, selection(CLAUDE_ID, "claude-opus-4-6"));

    expect(workers.map((worker) => worker.id)).toEqual(["worker-1", "worker-3", "worker-2"]);
    expect(workers.every((worker) => worker.enabled)).toBe(true);

    const partitioned = partitionEmergencyWorkers(workers);
    expect(partitioned.remoteWorkers.map((worker) => worker.id)).toEqual(["worker-1", "worker-3"]);
    expect(partitioned.localNinferWorkers.map((worker) => worker.id)).toEqual(["worker-2"]);

    const afterRemove = removeEmergencyWorker(workers, "worker-1");
    const afterReAdd = addEmergencyWorker(afterRemove, selection(CODEX_ID, "gpt-5.4-mini"));
    expect(afterReAdd.map((worker) => worker.id)).toEqual(["worker-3", "worker-1", "worker-2"]);
  });

  it("moves workers within their tier and reports movement bounds accurately", () => {
    const initial: ReadonlyArray<EmergencyWorkerEntry> = [
      { id: "r1", modelSelection: selection(CODEX_ID, "gpt-5.4"), enabled: true },
      {
        id: "l1",
        modelSelection: selection(LOCAL_NINFER_ID, "qwen-local"),
        enabled: true,
        localNinferFallback: true,
      },
      { id: "r2", modelSelection: selection(CLAUDE_ID, "claude-opus-4-6"), enabled: true },
      {
        id: "l2",
        modelSelection: selection(LOCAL_NINFER_ID, "llama-local"),
        enabled: true,
        localNinferFallback: true,
      },
    ];

    expect(orderedEmergencyWorkers(initial).map((worker) => worker.id)).toEqual([
      "r1",
      "r2",
      "l1",
      "l2",
    ]);
    expect(canMoveEmergencyWorker(initial, "r1", "up")).toBe(false);
    expect(canMoveEmergencyWorker(initial, "r1", "down")).toBe(true);
    expect(canMoveEmergencyWorker(initial, "r2", "up")).toBe(true);
    expect(canMoveEmergencyWorker(initial, "r2", "down")).toBe(false);
    expect(canMoveEmergencyWorker(initial, "l1", "up")).toBe(false);
    expect(canMoveEmergencyWorker(initial, "l2", "up")).toBe(true);

    const movedRemote = moveEmergencyWorker(initial, "r2", "up");
    expect(movedRemote.map((worker) => worker.id)).toEqual(["r2", "r1", "l1", "l2"]);

    const movedLocal = moveEmergencyWorker(movedRemote, "l2", "up");
    expect(movedLocal.map((worker) => worker.id)).toEqual(["r2", "r1", "l2", "l1"]);

    expect(moveEmergencyWorker(movedLocal, "r2", "up")).toEqual(movedLocal);
    expect(moveEmergencyWorker(movedLocal, "missing", "down")).toBe(movedLocal);
  });

  it("toggles enabled, toggles localNinferFallback with tier reordering, and updates model", () => {
    const initial: ReadonlyArray<EmergencyWorkerEntry> = [
      { id: "worker-1", modelSelection: selection(CODEX_ID, "gpt-5.4"), enabled: true },
      { id: "worker-2", modelSelection: selection(CLAUDE_ID, "claude-sonnet-4-6"), enabled: true },
    ];

    const disabled = toggleEmergencyWorkerEnabled(initial, "worker-1");
    expect(disabled[0]?.enabled).toBe(false);
    expect(disabled[1]?.enabled).toBe(true);

    const promotedToLocal = toggleEmergencyWorkerLocalNinfer(disabled, "worker-1");
    expect(promotedToLocal.map((worker) => worker.id)).toEqual(["worker-2", "worker-1"]);
    expect(promotedToLocal[1]?.localNinferFallback).toBe(true);

    const demotedToRemote = toggleEmergencyWorkerLocalNinfer(promotedToLocal, "worker-1");
    expect(demotedToRemote.map((worker) => worker.id)).toEqual(["worker-2", "worker-1"]);
    expect("localNinferFallback" in demotedToRemote[1]!).toBe(false);

    const updated = updateEmergencyWorkerModel(
      demotedToRemote,
      "worker-2",
      selection(CLAUDE_ID, "claude-opus-4-6", [{ id: "effort", value: "high" }]),
    );
    expect(updated[0]?.modelSelection).toEqual({
      instanceId: CLAUDE_ID,
      model: "claude-opus-4-6",
      options: [{ id: "effort", value: "high" }],
    });
    expect(updated[0]?.id).toBe("worker-2");
    expect(updated[0]?.enabled).toBe(true);
  });

  it("clamps ack timeout, normalizes socket path, builds patches, and checks equality", () => {
    expect(clampEmergencyAckTimeoutSecs(5)).toBe(MIN_EMERGENCY_ACK_TIMEOUT_SECS);
    expect(clampEmergencyAckTimeoutSecs(999)).toBe(MAX_EMERGENCY_ACK_TIMEOUT_SECS);
    expect(clampEmergencyAckTimeoutSecs(90.6)).toBe(91);
    expect(clampEmergencyAckTimeoutSecs(Number.NaN)).toBe(DEFAULT_EMERGENCY_ACK_TIMEOUT_SECS);

    expect(normalizeEmergencyGpuSwitchSocketPath("  /tmp/gpu.sock  ")).toBe("/tmp/gpu.sock");
    expect(normalizeEmergencyGpuSwitchSocketPath("   ")).toBe(
      DEFAULT_EMERGENCY_GPU_SWITCH_SOCKET_PATH,
    );

    const patch = buildEmergencySettingsPatch({
      defaultAckTimeoutSecs: 10,
      gpuSwitchSocketPath: "  ",
    });
    expect(patch).toEqual({
      defaultAckTimeoutSecs: 15,
      gpuSwitchSocketPath: DEFAULT_EMERGENCY_GPU_SWITCH_SOCKET_PATH,
    });

    const a = {
      ...DEFAULT_EMERGENCY_SETTINGS,
      workers: [
        {
          id: "worker-1",
          modelSelection: selection(CODEX_ID, "gpt-5.4", [
            { id: "reasoningEffort", value: "high" },
          ]),
          enabled: true,
        },
      ],
    };
    const b = {
      ...DEFAULT_EMERGENCY_SETTINGS,
      workers: [
        {
          id: "worker-1",
          modelSelection: selection(CODEX_ID, "gpt-5.4", [
            { id: "reasoningEffort", value: "high" },
          ]),
          enabled: true,
        },
      ],
    };
    expect(areEmergencySettingsEqual(a, b)).toBe(true);
    expect(
      areEmergencySettingsEqual(a, {
        ...b,
        workers: [{ ...b.workers[0]!, localNinferFallback: true }],
      }),
    ).toBe(false);
  });

  it("formats worker selection labels and collects enabled provider and custom NInfer models", () => {
    const providers: ReadonlyArray<ServerProvider> = [
      makeProvider(),
      makeProvider({
        driver: ProviderDriverKind.make("opencode"),
        instanceId: LOCAL_NINFER_ID,
        displayName: "Local NInfer",
        enabled: true,
        installed: true,
        models: [
          {
            slug: "qwen-local",
            name: "Qwen 3 Local",
            isCustom: true,
            capabilities: null,
          },
        ],
      }),
      makeProvider({
        driver: ProviderDriverKind.make("claudeAgent"),
        instanceId: CLAUDE_ID,
        enabled: false,
      }),
    ];

    expect(
      formatEmergencyWorkerSelection(
        selection(CODEX_ID, "gpt-5.4", [{ id: "reasoningEffort", value: "high" }]),
        providers,
      ),
    ).toEqual({
      providerLabel: "Codex",
      modelLabel: "GPT-5.4",
      optionsSummary: "High",
    });

    expect(
      formatEmergencyWorkerSelection(selection(LOCAL_NINFER_ID, "qwen-local"), providers),
    ).toEqual({
      providerLabel: "Local NInfer",
      modelLabel: "Qwen 3 Local",
      optionsSummary: null,
    });

    const collected = collectEmergencySelectableModels(providers);
    expect(collected.map((entry) => entry.key)).toEqual([
      "codex:gpt-5.4",
      "opencode-ninfer:qwen-local",
    ]);
  });
});
