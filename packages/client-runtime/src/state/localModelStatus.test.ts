import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type {
  LocalModelServingDetail,
  LocalModelServingState,
  ServerProviderModel,
} from "@t3tools/contracts/server";
import { describe, expect, it } from "vite-plus/test";

import {
  findActiveLocalModelRun,
  findLocalModelInfo,
  formatActiveLocalModelBannerCopy,
  formatLocalModelServingStateLabel,
  resolveActiveLocalModelBanner,
  type LocalModelProviderLookup,
} from "./localModelStatus.ts";

const INSTANCE_ID = ProviderInstanceId.make("antigravity");

function makeLocalModel(overrides?: {
  readonly slug?: string;
  readonly name?: string;
  readonly aliases?: ReadonlyArray<string>;
  readonly provider?: string;
  readonly servingState?: LocalModelServingState;
  readonly servingDetail?: LocalModelServingDetail;
}): ServerProviderModel {
  return {
    slug: overrides?.slug ?? "qwen3.8-27b-quasar",
    name: overrides?.name ?? "Qwen 3.8 27B Quasar",
    ...(overrides?.aliases ? { aliases: overrides.aliases } : {}),
    isCustom: false,
    capabilities: null,
    localModel: {
      provider: overrides?.provider ?? "ninfer",
      servingState: overrides?.servingState ?? "inactive",
      ...(overrides?.servingDetail ? { servingDetail: overrides.servingDetail } : {}),
    },
  };
}

function makeProviders(
  models: ReadonlyArray<ServerProviderModel>,
): ReadonlyArray<LocalModelProviderLookup> {
  return [{ instanceId: INSTANCE_ID, models }];
}

describe("localModelStatus", () => {
  it("resolves local model info by exact slug and alias", () => {
    const providers = makeProviders([
      makeLocalModel({
        aliases: ["qwen-local-default"],
        servingState: "serving",
      }),
      {
        slug: "claude-sonnet-5",
        name: "Claude Sonnet 5",
        isCustom: false,
        capabilities: null,
      },
    ]);

    expect(
      findLocalModelInfo(providers, {
        instanceId: INSTANCE_ID,
        model: "qwen3.8-27b-quasar",
      }),
    ).toEqual({
      modelName: "Qwen 3.8 27B Quasar",
      localModel: {
        provider: "ninfer",
        servingState: "serving",
      },
    });

    expect(
      findLocalModelInfo(providers, {
        instanceId: INSTANCE_ID,
        model: "qwen-local-default",
      }),
    ).toEqual({
      modelName: "Qwen 3.8 27B Quasar",
      localModel: {
        provider: "ninfer",
        servingState: "serving",
      },
    });

    expect(
      findLocalModelInfo(providers, {
        instanceId: INSTANCE_ID,
        model: "claude-sonnet-5",
      }),
    ).toBeNull();
  });

  it("returns null banner when servingState is serving", () => {
    const providers = makeProviders([makeLocalModel({ servingState: "serving" })]);

    expect(
      resolveActiveLocalModelBanner({
        providers,
        modelSelection: { instanceId: INSTANCE_ID, model: "qwen3.8-27b-quasar" },
        isRunning: true,
      }),
    ).toBeNull();
  });

  it("returns a queued banner with queuePosition, phase, reason, and estimatedStartAt while running", () => {
    const providers = makeProviders([
      makeLocalModel({
        servingState: "queued",
        servingDetail: {
          phase: "STARTING",
          reason: "Waiting for GPU slot",
          queuePosition: 2,
          estimatedStartAt: "2026-12-28T10:01:30Z",
        },
      }),
    ]);

    const banner = resolveActiveLocalModelBanner({
      providers,
      modelSelection: { instanceId: INSTANCE_ID, model: "qwen3.8-27b-quasar" },
      isRunning: true,
    });

    expect(banner).toEqual({
      servingState: "queued",
      provider: "ninfer",
      modelName: "Qwen 3.8 27B Quasar",
      phase: "STARTING",
      reason: "Waiting for GPU slot",
      queuePosition: 2,
      estimatedStartAt: "2026-12-28T10:01:30Z",
    });

    expect(formatActiveLocalModelBannerCopy(banner!)).toEqual({
      title: "Local model queued · Queue #2",
      body: "This model is currently queued. No progress is happening while it waits to be served.",
      description:
        "This model is currently queued. No progress is happening while it waits to be served. Waiting for GPU slot",
    });
  });

  it("returns an inactive banner while running and resolves aliases", () => {
    const providers = makeProviders([
      makeLocalModel({
        aliases: ["antigravity-default"],
        servingState: "inactive",
        servingDetail: {
          phase: "OFF",
          reason: "No active requests; model will queue on demand",
          queuePosition: null,
          estimatedStartAt: null,
        },
      }),
    ]);

    const banner = resolveActiveLocalModelBanner({
      providers,
      modelSelection: { instanceId: INSTANCE_ID, model: "antigravity-default" },
      isRunning: true,
    });

    expect(banner).toEqual({
      servingState: "inactive",
      provider: "ninfer",
      modelName: "Qwen 3.8 27B Quasar",
      phase: "OFF",
      reason: "No active requests; model will queue on demand",
      queuePosition: null,
      estimatedStartAt: null,
    });

    expect(formatActiveLocalModelBannerCopy(banner!)).toEqual({
      title: "Local model inactive",
      body: "Waiting for local model to start. No progress is happening until it is served.",
      description:
        "Waiting for local model to start. No progress is happening until it is served. No active requests; model will queue on demand",
    });
  });

  it("returns null banner when not running or when model is non-local", () => {
    const providers = makeProviders([
      makeLocalModel({ servingState: "queued", servingDetail: { queuePosition: 1 } }),
      {
        slug: "cloud-model",
        name: "Cloud Model",
        isCustom: false,
        capabilities: null,
      },
    ]);

    expect(
      resolveActiveLocalModelBanner({
        providers,
        modelSelection: { instanceId: INSTANCE_ID, model: "qwen3.8-27b-quasar" },
        isRunning: false,
      }),
    ).toBeNull();

    expect(
      resolveActiveLocalModelBanner({
        providers,
        modelSelection: { instanceId: INSTANCE_ID, model: "cloud-model" },
        isRunning: true,
      }),
    ).toBeNull();
  });

  it("formats picker serving state labels and finds active local model runs", () => {
    expect(formatLocalModelServingStateLabel("serving")).toBe("Serving");
    expect(formatLocalModelServingStateLabel("queued")).toBe("Queued");
    expect(formatLocalModelServingStateLabel("inactive")).toBe("Inactive");

    const queuedRun = {
      status: "queued" as const,
      modelSelection: { instanceId: INSTANCE_ID, model: "queued-model" },
    };
    const startingRun = {
      status: "starting" as const,
      modelSelection: { instanceId: INSTANCE_ID, model: "qwen3.8-27b-quasar" },
    };
    const completedRun = {
      status: "completed" as const,
      modelSelection: { instanceId: INSTANCE_ID, model: "older-model" },
    };

    expect(findActiveLocalModelRun([completedRun, queuedRun])).toBeNull();
    expect(findActiveLocalModelRun([completedRun, startingRun, queuedRun])).toBe(startingRun);
  });
});
