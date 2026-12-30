import {
  DEFAULT_EMERGENCY_ACK_TIMEOUT_SECS,
  DEFAULT_EMERGENCY_GPU_SWITCH_SOCKET_PATH,
} from "@t3tools/contracts/emergency";
import type { ProviderOptionSelection } from "@t3tools/contracts/model";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type { ServerProvider } from "@t3tools/contracts/server";
import {
  type EmergencySettings,
  type EmergencySettingsPatch,
  type EmergencyWorkerEntry,
  resolveReportedProviderEnabled,
  type ServerSettings,
} from "@t3tools/contracts/settings";
import { getProviderOptionDescriptors, readCustomModelEntries } from "@t3tools/shared/model";

import { resolveProviderInstanceDisplayName } from "./providerInstanceDisplay.ts";

export const MIN_EMERGENCY_ACK_TIMEOUT_SECS = 15;
export const MAX_EMERGENCY_ACK_TIMEOUT_SECS = 600;

export interface EmergencyWorkersPartition {
  readonly remoteWorkers: ReadonlyArray<EmergencyWorkerEntry>;
  readonly localNinferWorkers: ReadonlyArray<EmergencyWorkerEntry>;
}

export interface EmergencyWorkerSelectionDisplay {
  readonly providerLabel: string;
  readonly modelLabel: string;
  readonly optionsSummary: string | null;
}

export interface EmergencySelectableModel {
  readonly key: string;
  readonly providerLabel: string;
  readonly modelLabel: string;
  readonly selection: ModelSelection;
}

export function partitionEmergencyWorkers(
  workers: ReadonlyArray<EmergencyWorkerEntry>,
): EmergencyWorkersPartition {
  const remoteWorkers: EmergencyWorkerEntry[] = [];
  const localNinferWorkers: EmergencyWorkerEntry[] = [];
  for (const worker of workers) {
    if (worker.localNinferFallback === true) {
      localNinferWorkers.push(worker);
    } else {
      remoteWorkers.push(worker);
    }
  }
  return { remoteWorkers, localNinferWorkers };
}

/** Remote Tier 2 workers run in list order before Tier 3 local NInfer fallback workers. */
export function orderedEmergencyWorkers(
  workers: ReadonlyArray<EmergencyWorkerEntry>,
): ReadonlyArray<EmergencyWorkerEntry> {
  const { remoteWorkers, localNinferWorkers } = partitionEmergencyWorkers(workers);
  return [...remoteWorkers, ...localNinferWorkers];
}

function nextEmergencyWorkerId(workers: ReadonlyArray<EmergencyWorkerEntry>): string {
  const existing = new Set(workers.map((worker) => worker.id));
  let index = 1;
  while (existing.has(`worker-${index}`)) {
    index += 1;
  }
  return `worker-${index}`;
}

export function addEmergencyWorker(
  workers: ReadonlyArray<EmergencyWorkerEntry>,
  selection: ModelSelection,
  options?: { readonly localNinferFallback?: boolean },
): ReadonlyArray<EmergencyWorkerEntry> {
  const { remoteWorkers, localNinferWorkers } = partitionEmergencyWorkers(workers);
  const entry: EmergencyWorkerEntry = {
    id: nextEmergencyWorkerId(workers),
    modelSelection: selection,
    enabled: true,
    ...(options?.localNinferFallback === true ? { localNinferFallback: true } : {}),
  };
  return entry.localNinferFallback === true
    ? [...remoteWorkers, ...localNinferWorkers, entry]
    : [...remoteWorkers, entry, ...localNinferWorkers];
}

export function removeEmergencyWorker(
  workers: ReadonlyArray<EmergencyWorkerEntry>,
  id: string,
): ReadonlyArray<EmergencyWorkerEntry> {
  const next = workers.filter((worker) => worker.id !== id);
  return next.length === workers.length ? workers : next;
}

function moveWithinList(
  list: ReadonlyArray<EmergencyWorkerEntry>,
  id: string,
  direction: "up" | "down",
): ReadonlyArray<EmergencyWorkerEntry> | null {
  const index = list.findIndex((worker) => worker.id === id);
  if (index === -1) return null;
  const target = direction === "up" ? index - 1 : index + 1;
  if (target < 0 || target >= list.length) return null;
  const next = [...list];
  const [moved] = next.splice(index, 1);
  next.splice(target, 0, moved!);
  return next;
}

export function canMoveEmergencyWorker(
  workers: ReadonlyArray<EmergencyWorkerEntry>,
  id: string,
  direction: "up" | "down",
): boolean {
  const { remoteWorkers, localNinferWorkers } = partitionEmergencyWorkers(workers);
  const bucket = remoteWorkers.some((worker) => worker.id === id)
    ? remoteWorkers
    : localNinferWorkers;
  const index = bucket.findIndex((worker) => worker.id === id);
  if (index === -1) return false;
  return direction === "up" ? index > 0 : index < bucket.length - 1;
}

export function moveEmergencyWorker(
  workers: ReadonlyArray<EmergencyWorkerEntry>,
  id: string,
  direction: "up" | "down",
): ReadonlyArray<EmergencyWorkerEntry> {
  const { remoteWorkers, localNinferWorkers } = partitionEmergencyWorkers(workers);
  const movedRemote = moveWithinList(remoteWorkers, id, direction);
  if (movedRemote !== null) {
    return [...movedRemote, ...localNinferWorkers];
  }
  const movedLocal = moveWithinList(localNinferWorkers, id, direction);
  if (movedLocal !== null) {
    return [...remoteWorkers, ...movedLocal];
  }
  return workers;
}

export function toggleEmergencyWorkerEnabled(
  workers: ReadonlyArray<EmergencyWorkerEntry>,
  id: string,
): ReadonlyArray<EmergencyWorkerEntry> {
  if (!workers.some((worker) => worker.id === id)) return workers;
  return workers.map((worker) =>
    worker.id === id ? { ...worker, enabled: !worker.enabled } : worker,
  );
}

export function toggleEmergencyWorkerLocalNinfer(
  workers: ReadonlyArray<EmergencyWorkerEntry>,
  id: string,
): ReadonlyArray<EmergencyWorkerEntry> {
  if (!workers.some((worker) => worker.id === id)) return workers;
  const toggled = workers.map((worker): EmergencyWorkerEntry => {
    if (worker.id !== id) return worker;
    const { localNinferFallback, ...rest } = worker;
    return localNinferFallback === true ? rest : { ...rest, localNinferFallback: true };
  });
  return orderedEmergencyWorkers(toggled);
}

export function updateEmergencyWorkerModel(
  workers: ReadonlyArray<EmergencyWorkerEntry>,
  id: string,
  modelSelection: ModelSelection,
): ReadonlyArray<EmergencyWorkerEntry> {
  if (!workers.some((worker) => worker.id === id)) return workers;
  return workers.map((worker) => (worker.id === id ? { ...worker, modelSelection } : worker));
}

export function clampEmergencyAckTimeoutSecs(value: number): number {
  if (!Number.isFinite(value)) return DEFAULT_EMERGENCY_ACK_TIMEOUT_SECS;
  return Math.min(
    MAX_EMERGENCY_ACK_TIMEOUT_SECS,
    Math.max(MIN_EMERGENCY_ACK_TIMEOUT_SECS, Math.round(value)),
  );
}

export function normalizeEmergencyGpuSwitchSocketPath(value: string): string {
  const trimmed = value.trim();
  return trimmed.length > 0 ? trimmed : DEFAULT_EMERGENCY_GPU_SWITCH_SOCKET_PATH;
}

export function buildEmergencySettingsPatch(input: {
  readonly workers?: ReadonlyArray<EmergencyWorkerEntry>;
  readonly defaultAckTimeoutSecs?: number;
  readonly gpuSwitchSocketPath?: string;
}): EmergencySettingsPatch {
  return {
    ...(input.workers !== undefined ? { workers: input.workers } : {}),
    ...(input.defaultAckTimeoutSecs !== undefined
      ? { defaultAckTimeoutSecs: clampEmergencyAckTimeoutSecs(input.defaultAckTimeoutSecs) }
      : {}),
    ...(input.gpuSwitchSocketPath !== undefined
      ? { gpuSwitchSocketPath: normalizeEmergencyGpuSwitchSocketPath(input.gpuSwitchSocketPath) }
      : {}),
  };
}

function sameOptionSelections(
  left: ReadonlyArray<ProviderOptionSelection> | undefined,
  right: ReadonlyArray<ProviderOptionSelection> | undefined,
): boolean {
  const a = left ?? [];
  const b = right ?? [];
  if (a.length !== b.length) return false;
  return a.every((entry, index) => entry.id === b[index]?.id && entry.value === b[index]?.value);
}

export function areEmergencySettingsEqual(
  left: EmergencySettings,
  right: EmergencySettings,
): boolean {
  if (
    left.defaultAckTimeoutSecs !== right.defaultAckTimeoutSecs ||
    left.gpuSwitchSocketPath !== right.gpuSwitchSocketPath ||
    left.workers.length !== right.workers.length
  ) {
    return false;
  }
  return left.workers.every((worker, index) => {
    const other = right.workers[index];
    if (!other) return false;
    return (
      worker.id === other.id &&
      worker.enabled === other.enabled &&
      (worker.localNinferFallback === true) === (other.localNinferFallback === true) &&
      worker.modelSelection.instanceId === other.modelSelection.instanceId &&
      worker.modelSelection.model === other.modelSelection.model &&
      sameOptionSelections(worker.modelSelection.options, other.modelSelection.options)
    );
  });
}

function formatSelectionOptionsSummary(
  selection: ModelSelection,
  model: ServerProvider["models"][number] | undefined,
): string | null {
  const rawOptions = selection.options ?? [];
  if (rawOptions.length === 0) return null;
  if (model?.capabilities) {
    const descriptors = getProviderOptionDescriptors({
      caps: model.capabilities,
      selections: rawOptions,
    });
    const descriptorById = new Map(descriptors.map((descriptor) => [descriptor.id, descriptor]));
    const parts: string[] = [];
    for (const option of rawOptions) {
      const descriptor = descriptorById.get(option.id);
      if (descriptor?.type === "select") {
        const match = descriptor.options.find((choice) => choice.id === option.value);
        parts.push(match?.label ?? String(option.value));
      } else if (descriptor?.type === "boolean") {
        if (option.value === true) parts.push(descriptor.label);
      } else if (typeof option.value === "string" && option.value.trim().length > 0) {
        parts.push(option.value.trim());
      } else if (option.value === true) {
        parts.push(option.id);
      }
    }
    return parts.length > 0 ? parts.join(" · ") : null;
  }
  const parts = rawOptions.flatMap((option) => {
    if (typeof option.value === "string" && option.value.trim().length > 0) {
      return [option.value.trim()];
    }
    return option.value === true ? [option.id] : [];
  });
  return parts.length > 0 ? parts.join(" · ") : null;
}

export function formatEmergencyWorkerSelection(
  selection: ModelSelection,
  providers: ReadonlyArray<ServerProvider>,
  settings?: Pick<ServerSettings, "providerInstances">,
): EmergencyWorkerSelectionDisplay {
  const provider = providers.find((candidate) => candidate.instanceId === selection.instanceId);
  const configured = settings?.providerInstances?.[selection.instanceId];
  const providerLabel = provider
    ? resolveProviderInstanceDisplayName(provider)
    : configured
      ? resolveProviderInstanceDisplayName({
          instanceId: selection.instanceId,
          driver: configured.driver,
          displayName: configured.displayName,
        })
      : String(selection.instanceId);
  const model =
    provider?.models.find((candidate) => candidate.slug === selection.model) ??
    provider?.models.find((candidate) => candidate.aliases?.includes(selection.model));
  return {
    providerLabel,
    modelLabel: model?.name ?? selection.model,
    optionsSummary: formatSelectionOptionsSummary(selection, model),
  };
}

/** Collects models across every enabled provider instance, including custom local NInfer models. */
export function collectEmergencySelectableModels(
  providers: ReadonlyArray<ServerProvider>,
  settings?: Pick<
    ServerSettings,
    "providerInstances" | "providerModelPreferences" | "projectSettingsOverrides"
  >,
): ReadonlyArray<EmergencySelectableModel> {
  const results: EmergencySelectableModel[] = [];
  const seen = new Set<string>();
  for (const provider of providers) {
    const enabled = settings
      ? resolveReportedProviderEnabled(settings, null, provider)
      : provider.enabled;
    if (!enabled) continue;
    const providerLabel = resolveProviderInstanceDisplayName(provider);
    const preferences = settings?.providerModelPreferences?.[provider.instanceId];
    const hidden = new Set(preferences?.hiddenModels ?? []);
    const order = new Map((preferences?.modelOrder ?? []).map((slug, index) => [slug, index]));
    const visibleModels = provider.models.filter(
      (model) => model.isCustom || !hidden.has(model.slug),
    );
    if (order.size > 0) {
      visibleModels.sort(
        (left, right) => (order.get(left.slug) ?? Infinity) - (order.get(right.slug) ?? Infinity),
      );
    }
    for (const model of visibleModels) {
      const key = `${provider.instanceId}:${model.slug}`;
      if (seen.has(key)) continue;
      seen.add(key);
      results.push({
        key,
        providerLabel,
        modelLabel: model.name || model.slug,
        selection: { instanceId: provider.instanceId, model: model.slug },
      });
    }
    const configured = settings?.providerInstances?.[provider.instanceId];
    const config = configured?.config;
    const customEntries =
      config !== null && typeof config === "object" && "customModels" in config
        ? readCustomModelEntries((config as { customModels?: unknown }).customModels)
        : [];
    for (const custom of customEntries) {
      const key = `${provider.instanceId}:${custom.slug}`;
      if (seen.has(key)) continue;
      seen.add(key);
      results.push({
        key,
        providerLabel,
        modelLabel: custom.name || custom.slug,
        selection: { instanceId: provider.instanceId, model: custom.slug },
      });
    }
  }
  return results;
}
