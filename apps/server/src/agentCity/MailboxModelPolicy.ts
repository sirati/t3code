import {
  MailboxHarnessConfig,
  MailboxHarnessConfigMap,
  type MailboxModelFallbackEntry,
} from "@t3tools/contracts/agentCity";
import type { ProjectId } from "@t3tools/contracts/baseSchemas";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type {
  OrchestrationV2Run,
  OrchestrationV2ThreadShell,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { isProviderAvailable, type ServerProvider } from "@t3tools/contracts/server";
import type { ServerSettings } from "@t3tools/contracts/settings";
import { latestRootProviderFailure } from "@t3tools/shared/orchestrationV2ThreadError";
import { exhaustedUsageWindow } from "@t3tools/shared/usageLimits";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

import { resolveLightweightModelSelection } from "./AgentCityPresets.ts";

/**
 * Default per-harness mailbox model configuration.
 * On Antigravity, defaults to `gemini-helium` with configurable fallback entries.
 */
export const DEFAULT_MAILBOX_HARNESS_CONFIGS: Readonly<Record<string, MailboxHarnessConfig>> = {
  antigravity: {
    model: "gemini-helium",
    fallbacks: [
      {
        providerInstanceId: ProviderInstanceId.make("antigravity"),
        model: "gemini-4-hydrogen",
      },
    ],
  },
  claudeAgent: {
    model: "claude-haiku-5-5",
    fallbacks: [],
  },
  codex: {
    model: "gpt-6-luna",
    fallbacks: [],
  },
};

/**
 * Structural ServerSettings view so `AgentCityService` can read per-harness mailbox config
 * once `mailboxHarnessConfigs` is wired into `packages/contracts/src/settings.ts` (without
 * requiring this module to edit `settings.ts`).
 */
export interface ServerSettingsWithMailboxConfigs extends Pick<
  ServerSettings,
  "triageModelSelection" | "textGenerationModelSelection"
> {
  readonly mailboxHarnessConfigs?: Readonly<Record<string, unknown>> | undefined;
  readonly agentCityMailbox?:
    | {
        readonly byHarness?: Readonly<Record<string, unknown>> | undefined;
      }
    | undefined;
}

const decodeHarnessConfigMap = Schema.decodeUnknownOption(MailboxHarnessConfigMap);
const decodeSingleHarnessConfig = Schema.decodeUnknownOption(MailboxHarnessConfig);

export function readMailboxHarnessConfigsFromSettings(
  settings: unknown,
): Readonly<Record<string, MailboxHarnessConfig>> {
  if (settings === null || typeof settings !== "object") return {};
  const record = settings as Record<string, unknown>;
  const raw =
    record.mailboxHarnessConfigs ??
    (record.agentCityMailbox !== null && typeof record.agentCityMailbox === "object"
      ? (record.agentCityMailbox as Record<string, unknown>).byHarness
      : undefined);
  if (raw === undefined || raw === null || typeof raw !== "object") return {};

  const full = decodeHarnessConfigMap(raw);
  if (Option.isSome(full)) return full.value;

  const partial: Record<string, MailboxHarnessConfig> = {};
  for (const [key, value] of Object.entries(raw as Record<string, unknown>)) {
    const decoded = decodeSingleHarnessConfig(value);
    if (Option.isSome(decoded)) {
      partial[key] = decoded.value;
    }
  }
  return partial;
}

export function mailboxModelSelectionKey(selection: {
  readonly instanceId: string;
  readonly model: string;
  readonly options?: ModelSelection["options"] | undefined;
}): string {
  const optionsPart =
    selection.options === undefined ? "" : `:${JSON.stringify(selection.options)}`;
  return `${selection.instanceId}::${selection.model}${optionsPart}`;
}

export function fallbackEntryToModelSelection(entry: MailboxModelFallbackEntry): ModelSelection {
  return {
    instanceId: entry.providerInstanceId,
    model: entry.model,
    ...(entry.options === undefined ? {} : { options: entry.options }),
  };
}

export function modelSelectionToFallbackEntry(
  selection: ModelSelection,
): MailboxModelFallbackEntry {
  return {
    providerInstanceId: selection.instanceId,
    model: selection.model,
    ...(selection.options === undefined ? {} : { options: selection.options }),
  };
}

/**
 * Matches a configured model slug against the provider's advertised models (including aliases),
 * falling back to the configured slug itself if the provider catalog is sparse or unprobed.
 */
function resolveCatalogModelSlug(
  provider: ServerProvider | undefined,
  configuredModel: string,
): string {
  if (provider === undefined || provider.models.length === 0) return configuredModel;
  const exact = provider.models.find((m) => m.slug === configuredModel);
  if (exact !== undefined) return exact.slug;
  const byAlias = provider.models.find((m) => m.aliases?.includes(configuredModel));
  if (byAlias !== undefined) return byAlias.slug;
  if (configuredModel === "gemini-helium") {
    const heliumVariant = provider.models.find((m) =>
      /(?:^|\/)gemini-(?:\d+-)?helium$/i.test(m.slug),
    );
    if (heliumVariant !== undefined) return heliumVariant.slug;
  }
  return configuredModel;
}

function dedupeSelections(
  selections: ReadonlyArray<ModelSelection>,
): ReadonlyArray<ModelSelection> {
  const seen = new Set<string>();
  const out: ModelSelection[] = [];
  for (const selection of selections) {
    const key = mailboxModelSelectionKey(selection);
    if (seen.has(key)) continue;
    seen.add(key);
    out.push(selection);
  }
  return out;
}

export interface ResolvedMailboxModelPlan {
  readonly harness: ProviderDriverKind | null;
  readonly primary: ModelSelection;
  readonly fallbackChain: ReadonlyArray<MailboxModelFallbackEntry>;
  readonly orderedCandidates: ReadonlyArray<ModelSelection>;
}

/**
 * Resolves the primary mailbox model and ordered fallback chain for an owner harness.
 */
export function resolveMailboxModelPlan(input: {
  readonly ownerProviderInstanceId: ProviderInstanceId;
  readonly ownerModelFallback: ModelSelection;
  readonly settings: ServerSettingsWithMailboxConfigs;
  readonly providers: ReadonlyArray<ServerProvider>;
  readonly overrideModelSelection?: ModelSelection | undefined;
  readonly overrideFallbacks?: ReadonlyArray<MailboxModelFallbackEntry> | undefined;
}): ResolvedMailboxModelPlan {
  const ownerProvider = input.providers.find(
    (provider) => provider.instanceId === input.ownerProviderInstanceId,
  );
  const harness: ProviderDriverKind | null = ownerProvider?.driver ?? null;

  const configuredByHarness = readMailboxHarnessConfigsFromSettings(input.settings);
  const configuredEntry = harness !== null ? configuredByHarness[harness] : undefined;
  const defaultEntry = harness !== null ? DEFAULT_MAILBOX_HARNESS_CONFIGS[harness] : undefined;
  const effectiveEntry = configuredEntry ?? defaultEntry;

  let primary: ModelSelection;
  if (input.overrideModelSelection !== undefined) {
    primary = input.overrideModelSelection;
  } else if (effectiveEntry !== undefined) {
    const targetInstanceId = effectiveEntry.providerInstanceId ?? input.ownerProviderInstanceId;
    const targetProvider = input.providers.find(
      (provider) => provider.instanceId === targetInstanceId,
    );
    primary = {
      instanceId: targetInstanceId,
      model: resolveCatalogModelSlug(targetProvider, effectiveEntry.model),
      ...(effectiveEntry.options === undefined ? {} : { options: effectiveEntry.options }),
    };
  } else {
    primary = resolveLightweightModelSelection({
      settings: {
        triageModelSelection: input.settings.triageModelSelection ?? null,
        textGenerationModelSelection: input.settings.textGenerationModelSelection ?? null,
      },
      providers: input.providers,
      fallback: input.ownerModelFallback,
    });
  }

  const rawFallbacks: ReadonlyArray<MailboxModelFallbackEntry> =
    input.overrideFallbacks ?? configuredEntry?.fallbacks ?? defaultEntry?.fallbacks ?? [];

  const normalizedFallbacks = rawFallbacks.map((entry) => {
    const provider = input.providers.find(
      (candidate) => candidate.instanceId === entry.providerInstanceId,
    );
    return {
      providerInstanceId: entry.providerInstanceId,
      model: resolveCatalogModelSlug(provider, entry.model),
      ...(entry.options === undefined ? {} : { options: entry.options }),
    } satisfies MailboxModelFallbackEntry;
  });

  const primaryKey = mailboxModelSelectionKey(primary);
  const dedupedCandidates = dedupeSelections([
    primary,
    ...normalizedFallbacks.map(fallbackEntryToModelSelection),
  ]);
  const fallbackChain = dedupedCandidates
    .filter((selection) => mailboxModelSelectionKey(selection) !== primaryKey)
    .map(modelSelectionToFallbackEntry);

  return {
    harness,
    primary,
    fallbackChain,
    orderedCandidates: dedupedCandidates,
  };
}

export interface MailboxCandidateAvailability {
  readonly available: boolean;
  readonly reason:
    | "ok"
    | "excluded"
    | "provider_missing"
    | "provider_disabled"
    | "provider_uninstalled"
    | "provider_unauthenticated"
    | "provider_unavailable"
    | "project_disabled"
    | "quota_exhausted";
}

export function checkMailboxCandidateAvailability(input: {
  readonly selection: ModelSelection;
  readonly providers: ReadonlyArray<ServerProvider>;
  readonly nowMs: number;
  readonly settings?: ServerSettings | undefined;
  readonly projectId?: ProjectId | null | undefined;
  readonly excludedKeys?: ReadonlySet<string> | undefined;
}): MailboxCandidateAvailability {
  if (input.excludedKeys?.has(mailboxModelSelectionKey(input.selection))) {
    return { available: false, reason: "excluded" };
  }
  const provider = input.providers.find((entry) => entry.instanceId === input.selection.instanceId);
  if (provider === undefined) {
    return { available: false, reason: "provider_missing" };
  }
  if (!provider.enabled) {
    return { available: false, reason: "provider_disabled" };
  }
  if (!provider.installed) {
    return { available: false, reason: "provider_uninstalled" };
  }
  if (provider.auth?.status === "unauthenticated") {
    return { available: false, reason: "provider_unauthenticated" };
  }
  if (!isProviderAvailable(provider)) {
    return { available: false, reason: "provider_unavailable" };
  }
  if (input.settings !== undefined && input.projectId !== undefined && input.projectId !== null) {
    const projectOverride =
      input.settings.projectSettingsOverrides?.[input.projectId]?.providerInstances?.[
        provider.instanceId
      ]?.enabled;
    if (projectOverride === false) {
      return { available: false, reason: "project_disabled" };
    }
    const instanceConfig = Object.hasOwn(input.settings.providerInstances, provider.instanceId)
      ? input.settings.providerInstances[provider.instanceId]
      : undefined;
    if (instanceConfig?.enabled === false) {
      return { available: false, reason: "provider_disabled" };
    }
  }
  if (exhaustedUsageWindow(provider, input.nowMs, input.selection.model) !== undefined) {
    return { available: false, reason: "quota_exhausted" };
  }
  return { available: true, reason: "ok" };
}

export interface SelectedMailboxModel {
  readonly selection: ModelSelection;
  readonly candidateIndex: number;
  readonly switched: boolean;
  readonly skippedReasons: ReadonlyArray<{
    readonly selection: ModelSelection;
    readonly reason: MailboxCandidateAvailability["reason"];
  }>;
}

/**
 * Picks the first available (non-exhausted, non-excluded, enabled) model from the ordered
 * candidate list `[current, ...fallbacks]`. Returns `null` only if every candidate is
 * unavailable or quota-exhausted.
 */
export function selectAvailableMailboxModel(input: {
  readonly candidates: ReadonlyArray<ModelSelection>;
  readonly providers: ReadonlyArray<ServerProvider>;
  readonly nowMs: number;
  readonly settings?: ServerSettings | undefined;
  readonly projectId?: ProjectId | null | undefined;
  readonly excludedKeys?: ReadonlySet<string> | undefined;
}): SelectedMailboxModel | null {
  const deduped = dedupeSelections(input.candidates);
  const skippedReasons: Array<{
    readonly selection: ModelSelection;
    readonly reason: MailboxCandidateAvailability["reason"];
  }> = [];

  for (let index = 0; index < deduped.length; index += 1) {
    const candidate = deduped[index]!;
    const check = checkMailboxCandidateAvailability({
      selection: candidate,
      providers: input.providers,
      nowMs: input.nowMs,
      settings: input.settings,
      projectId: input.projectId,
      excludedKeys: input.excludedKeys,
    });
    if (check.available) {
      return {
        selection: candidate,
        candidateIndex: index,
        switched: index > 0,
        skippedReasons,
      };
    }
    skippedReasons.push({ selection: candidate, reason: check.reason });
  }
  return null;
}

const USAGE_LIMIT_MESSAGE_RE =
  /\b(?:usage[_ -]?limit|quota[_ -]?exhausted|resource_exhausted|rate[_ -]?limit(?:ed|_error)?|cooling down|too many requests|429|exhausted its quota|credit balance|limit reached)\b/i;

export function isUsageLimitErrorMessage(text: string | null | undefined): boolean {
  return typeof text === "string" && text.length > 0 && USAGE_LIMIT_MESSAGE_RE.test(text);
}

/**
 * Detects whether a finished mailbox run failed due to a usage limit / quota exhaustion,
 * inspecting structured failure classes, limit-recovery metadata, and error turn item text.
 */
export function isUsageLimitRunFailure(input: {
  readonly run: Pick<OrchestrationV2Run, "id" | "status" | "rootNodeId">;
  readonly turnItems?: ReadonlyArray<OrchestrationV2TurnItem> | undefined;
  readonly shell?:
    | Pick<OrchestrationV2ThreadShell, "lastErrorClass" | "lastError" | "limitRecovery">
    | null
    | undefined;
}): boolean {
  if (input.run.status !== "failed") return false;
  if (input.shell?.lastErrorClass === "usage_limit") return true;
  if (
    input.shell?.limitRecovery?.runId === input.run.id &&
    input.shell.limitRecovery.source !== "provider_error"
  ) {
    return true;
  }
  if (isUsageLimitErrorMessage(input.shell?.lastError)) return true;

  if (input.turnItems !== undefined && input.turnItems.length > 0) {
    const rootFailure = latestRootProviderFailure(input.run as OrchestrationV2Run, input.turnItems);
    if (rootFailure?.class === "usage_limit") return true;
    if (isUsageLimitErrorMessage(rootFailure?.message)) return true;

    for (const item of input.turnItems) {
      if (item.type === "error" && item.runId === input.run.id) {
        if (item.failure?.class === "usage_limit") return true;
        if (isUsageLimitErrorMessage(item.failure?.message)) return true;
        if (
          "message" in item &&
          typeof item.message === "string" &&
          isUsageLimitErrorMessage(item.message)
        ) {
          return true;
        }
      }
    }
  }
  return false;
}
