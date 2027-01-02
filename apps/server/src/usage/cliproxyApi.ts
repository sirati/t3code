import type { ProviderOptionDescriptor } from "@t3tools/contracts/model";
import { ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import {
  UsageLimitSourceError,
  type ProviderConsumeResetCreditResult,
  type ServerProviderUsageWindow,
  type UsageLimitSourceAccount,
} from "@t3tools/contracts/providerUsageLimits";
import type {
  LocalModelServingDetail,
  LocalModelServingState,
  ServerProviderLocalModelInfo,
  ServerProviderModel,
} from "@t3tools/contracts/server";
import { UsageLimitSourceConfig, type ServerSettings } from "@t3tools/contracts/settings";
import { settingsSecretLiteral } from "@t3tools/contracts/settingsSecretValue";
import { isLocalLoopbackHost } from "@t3tools/shared/hostClassification";
import { createModelCapabilities } from "@t3tools/shared/model";
import type * as SecretResolver from "@t3tools/secret-provider-core/server/SecretResolver";
import * as Cause from "effect/Cause";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Digest from "effect/crypto/Digest";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Hex from "effect/encoding/Hex";
import * as Option from "effect/Option";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientError from "effect/http/HttpClientError";
import * as HttpClientRequest from "effect/http/HttpClientRequest";
import * as HttpClientResponse from "effect/http/HttpClientResponse";

import { transportErrorCode, UNTRUSTED_CERTIFICATE_CODES } from "../httpClientErrors.ts";
import { resolveSettingsSecrets } from "../secrets/settingsSecretValue.ts";
import { codexPlanLabel } from "../provider/CodexProvider.ts";
import { codexRateLimitsToLimits } from "../provider/codexUsageLimits.ts";
import { claudeUsageResponseToLimits } from "../provider/claudeUsageLimits.ts";
import {
  clampPercent,
  makeUnavailableUsageLimits,
  makeUsageLimits,
} from "@t3tools/provider-core/server/usageLimits";
import { AntigravityHubQuota, antigravityHubLimits } from "./antigravityHubLimits.ts";
import {
  sanitizeCliproxyPinAccount,
  sanitizeCliproxyProvider,
  sanitizeCliproxySessionId,
} from "./cliproxyAccountAffinity.ts";

/** A hub with its management key already read from wherever the setting keeps it. */
export interface CliproxyHub {
  readonly url: UsageLimitSourceConfig["url"];
  readonly managementKey: string;
  readonly freshAntigravity?: boolean;
}

export type CliproxySessionAffinityProvider = "claude" | "codex" | "antigravity";

export interface CliproxySessionAffinityInput {
  readonly sessionId: string;
  readonly provider?: CliproxySessionAffinityProvider | undefined;
}

export interface CliproxySessionAffinityLookupInput {
  readonly sessionId: string;
  readonly provider: CliproxySessionAffinityProvider;
  readonly endpointUrl?: string | undefined;
}

export interface CliproxySessionAffinityLookupShape {
  readonly lookupSessionAffinity: (
    input: CliproxySessionAffinityLookupInput,
  ) => Effect.Effect<string | undefined>;
}

export class CliproxySessionAffinityLookup extends Context.Reference<
  CliproxySessionAffinityLookupShape | undefined
>("t3/usage/CliproxySessionAffinityLookup", {
  defaultValue: () => undefined,
}) {}

export const CliproxySessionAffinityFetch = Context.Reference<typeof fetch>(
  "t3/usage/CliproxySessionAffinityFetch",
  {
    defaultValue: () => globalThis.fetch,
  },
);

export interface CliproxyProviderModelEntry {
  readonly id: string;
  readonly displayName?: string | undefined;
  readonly bucket?: string | undefined;
  readonly available: boolean;
  readonly retryAt?: string | undefined;
  readonly supportingCredentials: number;
  readonly availableCredentials: number;
  readonly tiers: ReadonlyArray<string>;
  readonly freeTierSupported: boolean;
  readonly isLocal?: boolean | undefined;
}

export interface CliproxyProviderModelsCatalog {
  readonly provider: string;
  readonly observedAt?: string | undefined;
  readonly credentialsTotal: number;
  readonly credentialsEnabled: number;
  readonly tiers: ReadonlyArray<string>;
  readonly models: ReadonlyArray<CliproxyProviderModelEntry>;
}

export interface CliproxyProviderModelsLookupInput {
  readonly provider: string;
  readonly endpointUrl?: string | undefined;
}

export interface CliproxyProviderModelsLookupShape {
  readonly fetchProviderModels: (
    input: CliproxyProviderModelsLookupInput,
  ) => Effect.Effect<CliproxyProviderModelsCatalog | null>;
}

export class CliproxyProviderModelsLookup extends Context.Reference<
  CliproxyProviderModelsLookupShape | undefined
>("t3/usage/CliproxyProviderModelsLookup", {
  defaultValue: () => undefined,
}) {}

export const CliproxyProviderModelsFetch = Context.Reference<typeof fetch>(
  "t3/usage/CliproxyProviderModelsFetch",
  {
    defaultValue: () => globalThis.fetch,
  },
);
export type CliproxySourceLike =
  | CliproxyHub
  | (Pick<UsageLimitSourceConfig, "url" | "managementKey"> & {
      readonly kind?: UsageLimitSourceConfig["kind"] | undefined;
      readonly enabled?: boolean | undefined;
      readonly label?: UsageLimitSourceConfig["label"] | undefined;
    });

const SESSION_AFFINITY_TIMEOUT_MS = 2_000;
const PROVIDER_MODELS_TIMEOUT_MS = 3_000;

const CliproxyProviderModelSummaryWire = Schema.Struct({
  id: Schema.String,
  display_name: Schema.optional(Schema.NullOr(Schema.String)),
  bucket: Schema.optional(Schema.NullOr(Schema.String)),
  available: Schema.optional(Schema.Boolean),
  retry_at: Schema.optional(Schema.NullOr(Schema.String)),
  supporting_credentials: Schema.optional(Schema.Number),
  available_credentials: Schema.optional(Schema.Number),
  tiers: Schema.optional(Schema.NullOr(Schema.Array(Schema.String))),
  free_tier_supported: Schema.optional(Schema.Boolean),
  is_local: Schema.optional(Schema.Boolean),
});

const CliproxyProviderModelsResponseWire = Schema.Struct({
  provider: Schema.String,
  observed_at: Schema.optional(Schema.NullOr(Schema.String)),
  credentials_total: Schema.optional(Schema.Number),
  credentials_enabled: Schema.optional(Schema.Number),
  tiers: Schema.optional(Schema.NullOr(Schema.Array(Schema.String))),
  models: Schema.optional(Schema.NullOr(Schema.Array(CliproxyProviderModelSummaryWire))),
});
const decodeProviderModelsResponse = Schema.decodeUnknownOption(CliproxyProviderModelsResponseWire);

const SessionAffinityResponse = Schema.Struct({
  bound: Schema.optional(Schema.NullOr(Schema.Boolean)),
  session_id: Schema.optional(Schema.NullOr(Schema.String)),
  auth_id: Schema.optional(Schema.NullOr(Schema.String)),
  auth_index: Schema.optional(Schema.NullOr(Schema.String)),
  auth_name: Schema.optional(Schema.NullOr(Schema.String)),
  provider: Schema.optional(Schema.NullOr(Schema.String)),
  email: Schema.optional(Schema.NullOr(Schema.String)),
});
const decodeSessionAffinityResponse = Schema.decodeUnknownOption(SessionAffinityResponse);

function cliproxyBaseUrl(hubUrl: string): URL | undefined {
  const base = URL.parse(hubUrl);
  if (base === null || (base.protocol !== "http:" && base.protocol !== "https:")) {
    return undefined;
  }
  // Users may paste the web panel URL (management.html) or /v0/management / /v8/management.
  base.pathname = base.pathname.replace(/(?:\/(?:v[08]\/management|management\.html))?\/?$/i, "/");
  base.search = "";
  base.hash = "";
  return base;
}

function effectiveUrlPort(url: URL): string {
  return url.port || (url.protocol === "https:" ? "443" : "80");
}

export function cliproxyEndpointMatchesSource(endpointUrl: string, sourceUrl: string): boolean {
  const endpoint = URL.parse(endpointUrl);
  const source = cliproxyBaseUrl(sourceUrl);
  if (
    endpoint === null ||
    source === undefined ||
    (endpoint.protocol !== "http:" && endpoint.protocol !== "https:") ||
    endpoint.protocol !== source.protocol ||
    effectiveUrlPort(endpoint) !== effectiveUrlPort(source)
  ) {
    return false;
  }
  const endpointHost = endpoint.hostname.toLowerCase().replace(/\.+$/, "");
  const sourceHost = source.hostname.toLowerCase().replace(/\.+$/, "");
  const hostsMatch =
    endpointHost === sourceHost ||
    (isLocalLoopbackHost(endpointHost) && isLocalLoopbackHost(sourceHost));
  if (!hostsMatch) return false;
  const prefix = source.pathname.replace(/\/+$/, "");
  if (!prefix) return true;
  const endpointPath = endpoint.pathname.replace(/\/+$/, "");
  return endpointPath === prefix || endpointPath.startsWith(`${prefix}/`);
}

export function isConfiguredCliproxyEndpoint(
  endpointUrl: string | null | undefined,
  usageLimitSources: ServerSettings["usageLimitSources"] | undefined,
): boolean {
  const trimmed = endpointUrl?.trim();
  if (!trimmed || !usageLimitSources) return false;
  return Object.values(usageLimitSources).some(
    (source) =>
      source.enabled &&
      source.kind === "cliproxy" &&
      cliproxyEndpointMatchesSource(trimmed, source.url),
  );
}

export function cliproxyManagementEndpointUrl(hubUrl: string, path: string): string | undefined {
  const base = cliproxyBaseUrl(hubUrl);
  if (base === undefined) return undefined;
  return URL.parse(path, base.toString())?.toString();
}

export function cliproxyHubOrigin(hubUrl: string): string | undefined {
  return cliproxyBaseUrl(hubUrl)?.origin;
}

export type CliproxyLocalModelHarness = "antigravity" | "claude-code" | "codex";

export interface CliproxyLocalModelCapabilities {
  readonly thinking?: boolean | undefined;
  readonly toolSearch?: boolean | undefined;
  readonly vision?: boolean | undefined;
  readonly reasoningEfforts: ReadonlyArray<string>;
}

export interface CliproxyLocalModelAntigravityLaunch {
  readonly mode: string;
  readonly gatewayUrlPath: string;
  readonly wireProtocol?: string | undefined;
  readonly modelId: string;
  /** Server-only scoped gateway key. Never expose in client-facing contracts or logs. */
  readonly apiKey?: string | undefined;
  readonly disableIdleTimeout?: boolean | undefined;
  readonly queueWaitTimeoutMs?: number | undefined;
}

export interface CliproxyLocalModelClaudeCodeLaunch {
  readonly baseUrlPath: string;
  readonly modelId: string;
  readonly proxyProvider?: string | undefined;
  readonly disableToolSearch?: boolean | undefined;
  readonly maxContextTokens?: number | undefined;
  readonly disableIdleTimeout?: boolean | undefined;
  readonly queueWaitTimeoutMs?: number | undefined;
}

export interface CliproxyLocalModelCodexLaunch {
  readonly baseUrlPath: string;
  readonly modelId: string;
  readonly proxyProvider?: string | undefined;
  readonly disableIdleTimeout?: boolean | undefined;
  readonly queueWaitTimeoutMs?: number | undefined;
}

export interface CliproxyLocalModelLaunchMap {
  readonly antigravity?: CliproxyLocalModelAntigravityLaunch | undefined;
  readonly "claude-code"?: CliproxyLocalModelClaudeCodeLaunch | undefined;
  readonly codex?: CliproxyLocalModelCodexLaunch | undefined;
}

export interface CliproxyLocalModelEntry {
  readonly id: string;
  readonly displayName: string;
  readonly provider: string;
  readonly isLocal: true;
  readonly harnesses: ReadonlyArray<string>;
  readonly contextLength?: number | undefined;
  readonly maxOutputTokens?: number | undefined;
  readonly capabilities: CliproxyLocalModelCapabilities;
  readonly servingState: LocalModelServingState;
  readonly servingDetail?: LocalModelServingDetail | undefined;
  readonly launch: CliproxyLocalModelLaunchMap;
}

export interface CliproxyLocalModelsSnapshot {
  readonly revision: bigint;
  readonly observedAt?: string | undefined;
  readonly providers: ReadonlyArray<unknown>;
  readonly models: ReadonlyArray<CliproxyLocalModelEntry>;
}

export function cliproxyLocalModelsEndpointUrl(
  hubUrl: string,
  options?: {
    readonly endpoint?: "management" | "client" | undefined;
    readonly harness?: string | undefined;
    readonly watch?: boolean | undefined;
  },
): string | undefined {
  const path = options?.endpoint === "client" ? "v1/local/models" : "v8/management/local/models";
  const resolved = cliproxyManagementEndpointUrl(hubUrl, path);
  if (resolved === undefined) return undefined;
  const url = URL.parse(resolved);
  if (url === null) return undefined;
  const harness = options?.harness?.trim();
  if (harness) url.searchParams.set("harness", harness);
  if (options?.watch === true) url.searchParams.set("watch", "true");
  return url.toString();
}

function isPlainObjectRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function optionalTrimmedString(value: unknown): string | undefined {
  if (typeof value !== "string") return undefined;
  const trimmed = value.trim();
  return trimmed.length > 0 ? trimmed : undefined;
}

function optionalPositiveInt(value: unknown): number | undefined {
  if (typeof value !== "number" || !Number.isFinite(value)) return undefined;
  const truncated = Math.trunc(value);
  return truncated >= 1 ? truncated : undefined;
}

function optionalNonNegativeInt(value: unknown): number | undefined {
  if (typeof value !== "number" || !Number.isFinite(value)) return undefined;
  const truncated = Math.trunc(value);
  return truncated >= 0 ? truncated : undefined;
}

export function parseCliproxyLocalModelsRevision(value: unknown): bigint | undefined {
  if (typeof value === "bigint") {
    return value >= 0n ? value : undefined;
  }
  if (typeof value === "number" && Number.isFinite(value) && value >= 0) {
    return BigInt(Math.trunc(value));
  }
  if (typeof value === "string") {
    const trimmed = value.trim();
    if (/^\d+$/.test(trimmed)) {
      return BigInt(trimmed);
    }
  }
  return undefined;
}

function parseServingState(value: unknown): LocalModelServingState {
  if (typeof value === "string") {
    const normalized = value.trim().toLowerCase();
    if (normalized === "serving" || normalized === "queued" || normalized === "inactive") {
      return normalized;
    }
  }
  return "inactive";
}

function parseServingDetail(value: unknown): LocalModelServingDetail | undefined {
  if (!isPlainObjectRecord(value)) return undefined;
  const phase =
    typeof value.phase === "string" ? value.phase : value.phase === null ? null : undefined;
  const reason =
    typeof value.reason === "string" ? value.reason : value.reason === null ? null : undefined;
  const queuePosition =
    value.queue_position === null ? null : optionalNonNegativeInt(value.queue_position);
  const inFlightRequests =
    value.in_flight_requests === null ? null : optionalNonNegativeInt(value.in_flight_requests);
  const heldRequests =
    value.held_requests === null ? null : optionalNonNegativeInt(value.held_requests);
  const estimatedStartAt =
    typeof value.estimated_start_at === "string"
      ? value.estimated_start_at
      : value.estimated_start_at === null
        ? null
        : undefined;
  const detail: LocalModelServingDetail = {
    ...(phase === undefined ? {} : { phase }),
    ...(reason === undefined ? {} : { reason }),
    ...(queuePosition === undefined ? {} : { queuePosition }),
    ...(inFlightRequests === undefined ? {} : { inFlightRequests }),
    ...(heldRequests === undefined ? {} : { heldRequests }),
    ...(estimatedStartAt === undefined ? {} : { estimatedStartAt }),
  };
  return Object.keys(detail).length > 0 ? detail : undefined;
}

function parseLocalModelCapabilities(value: unknown): CliproxyLocalModelCapabilities {
  if (!isPlainObjectRecord(value)) {
    return { reasoningEfforts: [] };
  }
  const reasoningEfforts = Array.isArray(value.reasoning_efforts)
    ? [
        ...new Set(
          value.reasoning_efforts
            .map((entry) => (typeof entry === "string" ? entry.trim().toLowerCase() : ""))
            .filter((entry) => entry.length > 0),
        ),
      ]
    : [];
  return {
    ...(typeof value.thinking === "boolean" ? { thinking: value.thinking } : {}),
    ...(typeof value.tool_search === "boolean" ? { toolSearch: value.tool_search } : {}),
    ...(typeof value.vision === "boolean" ? { vision: value.vision } : {}),
    reasoningEfforts,
  };
}

function parseAntigravityLaunch(
  value: unknown,
  fallbackModelId: string,
): CliproxyLocalModelAntigravityLaunch | undefined {
  if (!isPlainObjectRecord(value)) return undefined;
  const gatewayUrlPath = optionalTrimmedString(value.gateway_url_path);
  if (gatewayUrlPath === undefined) return undefined;
  const mode = optionalTrimmedString(value.mode) ?? "gateway";
  const wireProtocol = optionalTrimmedString(value.wire_protocol);
  const modelId = optionalTrimmedString(value.model_id) ?? fallbackModelId;
  const apiKey = optionalTrimmedString(value.api_key);
  const disableIdleTimeout =
    typeof value.disable_idle_timeout === "boolean" ? value.disable_idle_timeout : undefined;
  const queueWaitTimeoutMs = optionalPositiveInt(value.queue_wait_timeout_ms);
  return {
    mode,
    gatewayUrlPath,
    ...(wireProtocol === undefined ? {} : { wireProtocol }),
    modelId,
    ...(apiKey === undefined ? {} : { apiKey }),
    ...(disableIdleTimeout === undefined ? {} : { disableIdleTimeout }),
    ...(queueWaitTimeoutMs === undefined ? {} : { queueWaitTimeoutMs }),
  };
}

function parseClaudeCodeLaunch(
  value: unknown,
  fallbackModelId: string,
): CliproxyLocalModelClaudeCodeLaunch | undefined {
  if (!isPlainObjectRecord(value)) return undefined;
  const baseUrlPath = typeof value.base_url_path === "string" ? value.base_url_path.trim() : "";
  const modelId = optionalTrimmedString(value.model_id) ?? fallbackModelId;
  const proxyProvider = sanitizeCliproxyProvider(
    typeof value.proxy_provider === "string" ? value.proxy_provider : undefined,
  );
  const disableToolSearch =
    typeof value.disable_tool_search === "boolean" ? value.disable_tool_search : undefined;
  const maxContextTokens = optionalPositiveInt(value.max_context_tokens);
  const disableIdleTimeout =
    typeof value.disable_idle_timeout === "boolean" ? value.disable_idle_timeout : undefined;
  const queueWaitTimeoutMs = optionalPositiveInt(value.queue_wait_timeout_ms);
  return {
    baseUrlPath,
    modelId,
    ...(proxyProvider === undefined ? {} : { proxyProvider }),
    ...(disableToolSearch === undefined ? {} : { disableToolSearch }),
    ...(maxContextTokens === undefined ? {} : { maxContextTokens }),
    ...(disableIdleTimeout === undefined ? {} : { disableIdleTimeout }),
    ...(queueWaitTimeoutMs === undefined ? {} : { queueWaitTimeoutMs }),
  };
}

function parseCodexLaunch(
  value: unknown,
  fallbackModelId: string,
): CliproxyLocalModelCodexLaunch | undefined {
  if (!isPlainObjectRecord(value)) return undefined;
  const baseUrlPath = typeof value.base_url_path === "string" ? value.base_url_path.trim() : "/v1";
  const modelId = optionalTrimmedString(value.model_id) ?? fallbackModelId;
  const proxyProvider = sanitizeCliproxyProvider(
    typeof value.proxy_provider === "string" ? value.proxy_provider : undefined,
  );
  const disableIdleTimeout =
    typeof value.disable_idle_timeout === "boolean" ? value.disable_idle_timeout : undefined;
  const queueWaitTimeoutMs = optionalPositiveInt(value.queue_wait_timeout_ms);
  return {
    baseUrlPath,
    modelId,
    ...(proxyProvider === undefined ? {} : { proxyProvider }),
    ...(disableIdleTimeout === undefined ? {} : { disableIdleTimeout }),
    ...(queueWaitTimeoutMs === undefined ? {} : { queueWaitTimeoutMs }),
  };
}

export function parseCliproxyLocalModelsPayload(
  body: unknown,
  fallbackRevision?: bigint,
): CliproxyLocalModelsSnapshot | null {
  if (!isPlainObjectRecord(body)) return null;
  if (!Array.isArray(body.models) && body.models !== null && body.models !== undefined) {
    return null;
  }
  const revision = parseCliproxyLocalModelsRevision(body.revision) ?? fallbackRevision ?? 0n;
  const observedAt = optionalTrimmedString(body.observed_at);
  const providers = Array.isArray(body.providers) ? body.providers : [];
  const rawModels = Array.isArray(body.models) ? body.models : [];
  const seen = new Set<string>();
  const models: Array<CliproxyLocalModelEntry> = [];
  for (const raw of rawModels) {
    if (!isPlainObjectRecord(raw)) continue;
    if (raw.is_local === false) continue;
    const id = optionalTrimmedString(raw.id);
    if (id === undefined) continue;
    const key = id.toLowerCase();
    if (seen.has(key)) continue;
    seen.add(key);
    const displayName = optionalTrimmedString(raw.display_name) ?? id;
    const provider = optionalTrimmedString(raw.provider) ?? "local";
    const harnesses = Array.isArray(raw.harnesses)
      ? [
          ...new Set(
            raw.harnesses
              .map((entry) => (typeof entry === "string" ? entry.trim().toLowerCase() : ""))
              .filter((entry) => entry.length > 0),
          ),
        ]
      : [];
    const contextLength = optionalPositiveInt(raw.context_length);
    const maxOutputTokens = optionalPositiveInt(raw.max_output_tokens);
    const capabilities = parseLocalModelCapabilities(raw.capabilities);
    const servingState = parseServingState(raw.serving_state);
    const servingDetail = parseServingDetail(raw.serving_detail);
    const rawLaunch = isPlainObjectRecord(raw.launch) ? raw.launch : undefined;
    const antigravity = parseAntigravityLaunch(rawLaunch?.antigravity, id);
    const claudeCode = parseClaudeCodeLaunch(rawLaunch?.["claude-code"], id);
    const codex = parseCodexLaunch(rawLaunch?.codex, id);
    models.push({
      id,
      displayName,
      provider,
      isLocal: true,
      harnesses,
      ...(contextLength === undefined ? {} : { contextLength }),
      ...(maxOutputTokens === undefined ? {} : { maxOutputTokens }),
      capabilities,
      servingState,
      ...(servingDetail === undefined ? {} : { servingDetail }),
      launch: {
        ...(antigravity === undefined ? {} : { antigravity }),
        ...(claudeCode === undefined ? {} : { "claude-code": claudeCode }),
        ...(codex === undefined ? {} : { codex }),
      },
    });
  }
  return {
    revision,
    ...(observedAt === undefined ? {} : { observedAt }),
    providers,
    models,
  };
}

const LOCAL_MODEL_EFFORT_LABELS: Readonly<Record<string, string>> = {
  none: "None",
  minimal: "Minimal",
  low: "Low",
  medium: "Medium",
  high: "High",
  xhigh: "Extra High",
  max: "Max",
};

const ANTIGRAVITY_LOCAL_EFFORT_PREFERENCE = [
  "high",
  "medium",
  "xhigh",
  "low",
  "minimal",
  "max",
] as const;

const STANDARD_LOCAL_EFFORT_PREFERENCE = [
  "medium",
  "high",
  "low",
  "xhigh",
  "minimal",
  "max",
] as const;

function formatEffortLabel(effort: string): string {
  return (
    LOCAL_MODEL_EFFORT_LABELS[effort] ??
    (effort.length > 0 ? `${effort[0]!.toUpperCase()}${effort.slice(1)}` : effort)
  );
}

function pickDefaultLocalEffort(
  efforts: ReadonlyArray<string>,
  preference: ReadonlyArray<string>,
): string | undefined {
  for (const preferred of preference) {
    if (efforts.includes(preferred)) return preferred;
  }
  return efforts[0];
}

/**
 * Converts a discovered CLIProxyAPI local model into a client-safe `ServerProviderModel`.
 * Strictly omits server-only `launch` details (including `launch.antigravity.apiKey`).
 */
export function localModelToServerProviderModel(
  harness: CliproxyLocalModelHarness,
  entry: CliproxyLocalModelEntry,
): ServerProviderModel {
  const localModel: ServerProviderLocalModelInfo = {
    provider: entry.provider,
    servingState: entry.servingState,
    ...(entry.servingDetail === undefined ? {} : { servingDetail: entry.servingDetail }),
    ...(entry.contextLength === undefined ? {} : { contextLength: entry.contextLength }),
    ...(entry.maxOutputTokens === undefined ? {} : { maxOutputTokens: entry.maxOutputTokens }),
  };
  const efforts = entry.capabilities.reasoningEfforts;
  const optionDescriptors: Array<ProviderOptionDescriptor> = [];

  if (harness === "antigravity") {
    if (efforts.length > 0) {
      const defaultEffort = pickDefaultLocalEffort(efforts, ANTIGRAVITY_LOCAL_EFFORT_PREFERENCE);
      optionDescriptors.push({
        id: "thought_level",
        label: "Thinking Level",
        type: "select",
        role: "reasoning",
        options: efforts.map((effort) => ({
          id: effort,
          label: formatEffortLabel(effort),
          ...(effort === defaultEffort ? { isDefault: true } : {}),
        })),
        ...(defaultEffort === undefined ? {} : { currentValue: defaultEffort }),
      });
    } else if (entry.capabilities.thinking === true) {
      optionDescriptors.push({
        id: "thinking",
        label: "Thinking",
        type: "boolean",
        currentValue: true,
      });
    }
  } else if (harness === "claude-code") {
    if (efforts.length > 0) {
      const defaultEffort = pickDefaultLocalEffort(efforts, STANDARD_LOCAL_EFFORT_PREFERENCE);
      optionDescriptors.push({
        id: "effort",
        label: "Reasoning",
        type: "select",
        role: "reasoning",
        options: efforts.map((effort) => ({
          id: effort,
          label: formatEffortLabel(effort),
          ...(effort === defaultEffort ? { isDefault: true } : {}),
        })),
        ...(defaultEffort === undefined ? {} : { currentValue: defaultEffort }),
      });
    }
    if (entry.capabilities.thinking === true) {
      optionDescriptors.push({
        id: "thinking",
        label: "Thinking",
        type: "boolean",
        currentValue: true,
      });
    }
  } else if (harness === "codex") {
    if (efforts.length > 0) {
      const defaultEffort = pickDefaultLocalEffort(efforts, STANDARD_LOCAL_EFFORT_PREFERENCE);
      optionDescriptors.push({
        id: "reasoningEffort",
        label: "Reasoning",
        type: "select",
        options: efforts.map((effort) => ({
          id: effort,
          label: formatEffortLabel(effort),
          ...(effort === defaultEffort ? { isDefault: true } : {}),
        })),
        ...(defaultEffort === undefined ? {} : { currentValue: defaultEffort }),
      });
    }
  }

  return {
    slug: entry.id,
    name: entry.displayName,
    subProvider: entry.provider,
    isCustom: false,
    capabilities: createModelCapabilities({ optionDescriptors }),
    localModel,
  };
}

/**
 * Overlays discovered CLIProxyAPI local models onto a provider's model list, replacing stale local
 * entries and enriching any overlapping slug without duplicating entries.
 */
export function mergeLocalModelsIntoProviderModels(
  harness: CliproxyLocalModelHarness,
  baseModels: ReadonlyArray<ServerProviderModel>,
  localModels: ReadonlyArray<CliproxyLocalModelEntry>,
): ReadonlyArray<ServerProviderModel> {
  const localBySlug = new Map<string, ServerProviderModel>();
  const orderedLocal: Array<ServerProviderModel> = [];
  for (const entry of localModels) {
    const key = entry.id.toLowerCase();
    if (localBySlug.has(key)) continue;
    const converted = localModelToServerProviderModel(harness, entry);
    localBySlug.set(key, converted);
    orderedLocal.push(converted);
  }

  const emitted = new Set<string>();
  const result: Array<ServerProviderModel> = [];
  for (const model of baseModels) {
    const key = model.slug.toLowerCase();
    const replacement = localBySlug.get(key);
    if (replacement !== undefined) {
      if (!emitted.has(key)) {
        emitted.add(key);
        result.push({
          ...replacement,
          ...(model.isDefault === true ? { isDefault: true } : {}),
          ...(model.aliases === undefined ? {} : { aliases: model.aliases }),
        });
      }
      continue;
    }
    if (model.localModel !== undefined) {
      continue;
    }
    if (!emitted.has(key)) {
      emitted.add(key);
      result.push(model);
    }
  }
  for (const model of orderedLocal) {
    const key = model.slug.toLowerCase();
    if (!emitted.has(key)) {
      emitted.add(key);
      result.push(model);
    }
  }
  return result;
}

export function cliproxyManagementKeyOf(config: UsageLimitSourceConfig): string {
  return typeof config.managementKey === "string" ? config.managementKey.trim() : "";
}

export function isEnabledCliproxySource(source: UsageLimitSourceConfig): boolean {
  return source.kind === "cliproxy" && source.enabled && cliproxyManagementKeyOf(source) !== "";
}

function normalizeCliproxyProviderModelsResponse(
  body: unknown,
  expectedProvider: string,
): CliproxyProviderModelsCatalog | null {
  const decoded = Option.getOrUndefined(decodeProviderModelsResponse(body));
  if (decoded === undefined) return null;
  const responseProvider = sanitizeCliproxyProvider(decoded.provider);
  if (responseProvider !== expectedProvider) return null;
  const tiers = [
    ...new Set((decoded.tiers ?? []).map((tier) => tier.trim()).filter(Boolean)),
  ].toSorted();
  const seenModels = new Set<string>();
  const models: Array<CliproxyProviderModelEntry> = [];
  for (const item of decoded.models ?? []) {
    const id = item.id.trim();
    if (!id) continue;
    const key = id.toLowerCase();
    if (seenModels.has(key)) continue;
    seenModels.add(key);
    const displayName = item.display_name?.trim() || undefined;
    const bucket = item.bucket?.trim() || undefined;
    const retryAt = item.retry_at?.trim() || undefined;
    const itemTiers = [
      ...new Set((item.tiers ?? []).map((tier) => tier.trim()).filter(Boolean)),
    ].toSorted();
    models.push({
      id,
      ...(displayName === undefined ? {} : { displayName }),
      ...(bucket === undefined ? {} : { bucket }),
      available: item.available === true,
      ...(retryAt === undefined ? {} : { retryAt }),
      supportingCredentials:
        typeof item.supporting_credentials === "number" &&
        Number.isFinite(item.supporting_credentials)
          ? Math.max(0, Math.trunc(item.supporting_credentials))
          : 0,
      availableCredentials:
        typeof item.available_credentials === "number" &&
        Number.isFinite(item.available_credentials)
          ? Math.max(0, Math.trunc(item.available_credentials))
          : 0,
      tiers: itemTiers,
      freeTierSupported: item.free_tier_supported === true,
      ...(item.is_local === true ? { isLocal: true } : {}),
    });
  }
  const observedAt = decoded.observed_at?.trim() || undefined;
  return {
    provider: responseProvider,
    ...(observedAt === undefined ? {} : { observedAt }),
    credentialsTotal:
      typeof decoded.credentials_total === "number" && Number.isFinite(decoded.credentials_total)
        ? Math.max(0, Math.trunc(decoded.credentials_total))
        : 0,
    credentialsEnabled:
      typeof decoded.credentials_enabled === "number" &&
      Number.isFinite(decoded.credentials_enabled)
        ? Math.max(0, Math.trunc(decoded.credentials_enabled))
        : 0,
    tiers,
    models,
  };
}

function mergeCliproxyProviderModelCatalogs(
  catalogs: ReadonlyArray<CliproxyProviderModelsCatalog>,
): CliproxyProviderModelsCatalog | null {
  const first = catalogs[0];
  if (first === undefined) return null;
  if (catalogs.length === 1) return first;
  const tiers = new Set<string>();
  let credentialsTotal = 0;
  let credentialsEnabled = 0;
  let latestObservedAt: string | undefined;
  const byModel = new Map<string, CliproxyProviderModelEntry>();

  for (const catalog of catalogs) {
    credentialsTotal += catalog.credentialsTotal;
    credentialsEnabled += catalog.credentialsEnabled;
    for (const tier of catalog.tiers) tiers.add(tier);
    if (
      catalog.observedAt !== undefined &&
      (latestObservedAt === undefined || catalog.observedAt > latestObservedAt)
    ) {
      latestObservedAt = catalog.observedAt;
    }
    for (const model of catalog.models) {
      const key = model.id.toLowerCase();
      const existing = byModel.get(key);
      if (existing === undefined) {
        byModel.set(key, model);
        continue;
      }
      const available = existing.available || model.available;
      const mergedTiers = [...new Set([...existing.tiers, ...model.tiers])].toSorted();
      const retryAt = available
        ? undefined
        : existing.retryAt !== undefined && model.retryAt !== undefined
          ? Date.parse(existing.retryAt) <= Date.parse(model.retryAt)
            ? existing.retryAt
            : model.retryAt
          : (existing.retryAt ?? model.retryAt);
      const displayName = existing.displayName ?? model.displayName;
      const bucket = existing.bucket ?? model.bucket;
      byModel.set(key, {
        id: existing.id,
        ...(displayName === undefined ? {} : { displayName }),
        ...(bucket === undefined ? {} : { bucket }),
        available,
        ...(retryAt === undefined ? {} : { retryAt }),
        supportingCredentials: existing.supportingCredentials + model.supportingCredentials,
        availableCredentials: existing.availableCredentials + model.availableCredentials,
        tiers: mergedTiers,
        freeTierSupported: existing.freeTierSupported || model.freeTierSupported,
        ...(existing.isLocal || model.isLocal ? { isLocal: true } : {}),
      });
    }
  }
  return {
    provider: first.provider,
    ...(latestObservedAt === undefined ? {} : { observedAt: latestObservedAt }),
    credentialsTotal,
    credentialsEnabled,
    tiers: [...tiers].toSorted(),
    models: [...byModel.values()],
  };
}

const resolveCliproxyManagementKey = Effect.fn("CliproxyApi.resolveManagementKey")(function* (
  config: CliproxySourceLike,
  secretResolver?: SecretResolver.SecretResolver["Service"] | undefined,
): Effect.fn.Return<string> {
  if (typeof config.managementKey === "string") {
    return config.managementKey.trim();
  }
  if (secretResolver === undefined) {
    return "";
  }
  const source: UsageLimitSourceConfig = {
    kind: ("kind" in config ? config.kind : undefined) ?? "cliproxy",
    url: config.url,
    managementKey: config.managementKey,
    enabled: ("enabled" in config ? config.enabled : undefined) ?? true,
    ...("label" in config && config.label !== undefined ? { label: config.label } : {}),
  };
  return yield* resolveSettingsSecrets(secretResolver, UsageLimitSourceConfig, source).pipe(
    Effect.map((resolved) => settingsSecretLiteral(resolved.managementKey).trim()),
    Effect.orElseSucceed(() => ""),
  );
});

function providerModelsRelativePath(provider: string): string | undefined {
  const safeProvider = sanitizeCliproxyProvider(provider);
  if (safeProvider === undefined) return undefined;
  return `v8/management/routing/providers/${encodeURIComponent(safeProvider)}/models`;
}

export const fetchCliproxyProviderModels = Effect.fn("CliproxyApi.fetchProviderModels")(function* (
  config: CliproxySourceLike,
  provider: string,
  options?: {
    readonly secretResolver?: SecretResolver.SecretResolver["Service"] | undefined;
    readonly fetchFn?: typeof fetch | undefined;
    readonly timeoutMs?: number | undefined;
  },
): Effect.fn.Return<CliproxyProviderModelsCatalog | null> {
  if ("enabled" in config && config.enabled === false) return null;
  if ("kind" in config && config.kind !== undefined && config.kind !== "cliproxy") return null;
  const safeProvider = sanitizeCliproxyProvider(provider);
  const relativePath =
    safeProvider === undefined ? undefined : providerModelsRelativePath(safeProvider);
  if (safeProvider === undefined || relativePath === undefined) return null;
  const managementKey = yield* resolveCliproxyManagementKey(config, options?.secretResolver);
  if (!managementKey) return null;
  const url = cliproxyManagementEndpointUrl(config.url, relativePath);
  if (url === undefined) return null;
  const fetchImpl = options?.fetchFn ?? (yield* CliproxyProviderModelsFetch);
  const timeoutMs = options?.timeoutMs ?? PROVIDER_MODELS_TIMEOUT_MS;
  return yield* Effect.tryPromise({
    try: async (signal) => {
      const response = await fetchImpl(url, {
        method: "GET",
        headers: { Authorization: `Bearer ${managementKey}` },
        signal: AbortSignal.any([signal, AbortSignal.timeout(timeoutMs)]),
        redirect: "error",
      });
      if (!response.ok) {
        await response.body?.cancel().catch(() => {});
        return null;
      }
      const body: unknown = await response.json().catch(() => undefined);
      return normalizeCliproxyProviderModelsResponse(body, safeProvider);
    },
    catch: () => null,
  }).pipe(Effect.orElseSucceed(() => null));
});

export const fetchCliproxyProviderModelsFromSettings = Effect.fn(
  "CliproxyApi.fetchProviderModelsFromSettings",
)(function* (options: {
  readonly getSettings: Effect.Effect<Pick<ServerSettings, "usageLimitSources"> | undefined>;
  readonly secretResolver?: SecretResolver.SecretResolver["Service"] | undefined;
  readonly provider: string;
  readonly endpointUrl?: string | undefined;
  readonly fetchFn?: typeof fetch | undefined;
}): Effect.fn.Return<CliproxyProviderModelsCatalog | null> {
  const safeProvider = sanitizeCliproxyProvider(options.provider);
  if (safeProvider === undefined) return null;
  const override = yield* CliproxyProviderModelsLookup;
  if (override !== undefined) {
    return yield* override
      .fetchProviderModels({
        provider: safeProvider,
        ...(options.endpointUrl === undefined ? {} : { endpointUrl: options.endpointUrl }),
      })
      .pipe(
        Effect.map((catalog) =>
          catalog !== null && sanitizeCliproxyProvider(catalog.provider) === safeProvider
            ? catalog
            : null,
        ),
        Effect.orElseSucceed(() => null),
      );
  }
  const settings = yield* options.getSettings;
  const entries = Object.entries(settings?.usageLimitSources ?? {})
    .filter(([, config]) => config.enabled && config.kind === "cliproxy")
    .toSorted(([left], [right]) => left.localeCompare(right));
  if (entries.length === 0) return null;

  const matchingEntries =
    options.endpointUrl === undefined
      ? []
      : entries.filter(([, config]) =>
          cliproxyEndpointMatchesSource(options.endpointUrl!, config.url),
        );
  const targets = matchingEntries.length > 0 ? matchingEntries : entries;
  const catalogs = yield* Effect.forEach(
    targets,
    ([, config]) =>
      fetchCliproxyProviderModels(config, safeProvider, {
        secretResolver: options.secretResolver,
        fetchFn: options.fetchFn,
      }),
    { concurrency: 4 },
  );
  const valid = catalogs.filter(
    (catalog): catalog is CliproxyProviderModelsCatalog => catalog !== null,
  );
  return mergeCliproxyProviderModelCatalogs(valid);
});

function extractCliproxySessionAffinityAccount(body: unknown): string | undefined {
  const decoded = Option.getOrUndefined(decodeSessionAffinityResponse(body));
  if (decoded?.bound !== true) return undefined;
  return (
    sanitizeCliproxyPinAccount(decoded.auth_id) ??
    sanitizeCliproxyPinAccount(decoded.email) ??
    sanitizeCliproxyPinAccount(decoded.auth_name) ??
    sanitizeCliproxyPinAccount(decoded.auth_index)
  );
}

function sessionAffinityRelativePath(input: CliproxySessionAffinityInput): string | undefined {
  const sessionId = sanitizeCliproxySessionId(input.sessionId);
  if (sessionId === undefined) return undefined;
  const query = new URLSearchParams({ session_id: sessionId });
  if (input.provider !== undefined) {
    query.set("provider", input.provider);
  }
  return `v8/management/routing/session-affinity?${query.toString()}`;
}

export const lookupCliproxySessionAffinity = Effect.fn("CliproxyApi.lookupSessionAffinity")(
  function* (
    hub: CliproxyHub,
    input: CliproxySessionAffinityInput,
    fetchFn?: typeof fetch,
  ): Effect.fn.Return<string | undefined> {
    const managementKey = hub.managementKey.trim();
    const relativePath = sessionAffinityRelativePath(input);
    if (!managementKey || relativePath === undefined) return undefined;
    const url = cliproxyManagementEndpointUrl(hub.url, relativePath);
    if (url === undefined) return undefined;
    const fetchImpl = fetchFn ?? (yield* CliproxySessionAffinityFetch);
    return yield* Effect.tryPromise({
      try: async (signal) => {
        const response = await fetchImpl(url, {
          method: "GET",
          headers: { Authorization: `Bearer ${managementKey}` },
          signal: AbortSignal.any([signal, AbortSignal.timeout(SESSION_AFFINITY_TIMEOUT_MS)]),
          redirect: "error",
        });
        if (!response.ok) {
          await response.body?.cancel().catch(() => {});
          return undefined;
        }
        const body: unknown = await response.json().catch(() => undefined);
        return extractCliproxySessionAffinityAccount(body);
      },
      catch: () => undefined,
    }).pipe(Effect.orElseSucceed(() => undefined));
  },
);

export const lookupCliproxySessionAffinityFromSettings = Effect.fn(
  "CliproxyApi.lookupSessionAffinityFromSettings",
)(function* (options: {
  readonly getSettings: Effect.Effect<Pick<ServerSettings, "usageLimitSources"> | undefined>;
  readonly secretResolver?: SecretResolver.SecretResolver["Service"] | undefined;
  readonly input: CliproxySessionAffinityLookupInput;
  readonly fetchFn?: typeof fetch;
}): Effect.fn.Return<string | undefined> {
  const override = yield* CliproxySessionAffinityLookup;
  if (override !== undefined) {
    return yield* override.lookupSessionAffinity(options.input).pipe(
      Effect.map(sanitizeCliproxyPinAccount),
      Effect.orElseSucceed(() => undefined),
    );
  }
  const settings = yield* options.getSettings;
  const entries = Object.entries(settings?.usageLimitSources ?? {})
    .filter(([, config]) => config.enabled && config.kind === "cliproxy")
    .toSorted(([left], [right]) => left.localeCompare(right));
  if (entries.length === 0) return undefined;

  const targetOrigin = options.input.endpointUrl
    ? URL.parse(options.input.endpointUrl)?.origin
    : undefined;
  const ordered =
    targetOrigin === undefined
      ? entries
      : [
          ...entries.filter(([, config]) => URL.parse(config.url)?.origin === targetOrigin),
          ...entries.filter(([, config]) => URL.parse(config.url)?.origin !== targetOrigin),
        ];

  for (const [, config] of ordered) {
    const managementKey = yield* resolveCliproxyManagementKey(config, options.secretResolver);
    if (!managementKey) continue;
    const account = yield* lookupCliproxySessionAffinity(
      { url: config.url, managementKey },
      { sessionId: options.input.sessionId, provider: options.input.provider },
      options.fetchFn,
    );
    if (account !== undefined) return account;
  }
  return undefined;
});

export const makeCliproxyAffinityLookup = Effect.fn("CliproxyApi.makeAffinityLookup")(
  function* (options: {
    readonly getSettings: Effect.Effect<Pick<ServerSettings, "usageLimitSources"> | undefined>;
    readonly secretResolver?: SecretResolver.SecretResolver["Service"] | undefined;
  }) {
    const capturedLookup = yield* CliproxySessionAffinityLookup;
    const capturedFetch = yield* CliproxySessionAffinityFetch;

    // Runs inside caller spans to pick up request-scoped test overrides over captured defaults.
    const resolveOverrides = Effect.fnUntraced(function* () {
      const currentLookup = (yield* CliproxySessionAffinityLookup) ?? capturedLookup;
      const currentFetch = yield* CliproxySessionAffinityFetch;
      const fetchFn = currentFetch === globalThis.fetch ? capturedFetch : currentFetch;
      return { currentLookup, fetchFn };
    });

    const lookup = Effect.fn("CliproxyApi.lookupAffinity")(function* (
      input: CliproxySessionAffinityLookupInput,
    ): Effect.fn.Return<string | undefined> {
      const { currentLookup, fetchFn } = yield* resolveOverrides();
      return yield* lookupCliproxySessionAffinityFromSettings({
        getSettings: options.getSettings,
        secretResolver: options.secretResolver,
        input,
        fetchFn,
      }).pipe(
        Effect.provideService(CliproxySessionAffinityLookup, currentLookup),
        Effect.map(sanitizeCliproxyPinAccount),
      );
    });

    const resolveFetch = Effect.fnUntraced(function* () {
      return (yield* resolveOverrides()).fetchFn;
    });

    return { lookup, resolveFetch };
  },
);

const AuthFile = Schema.Struct({
  id: Schema.String,
  auth_index: Schema.String,
  provider: Schema.String,
  email: Schema.optional(Schema.String),
  disabled: Schema.optional(Schema.Boolean),
  id_token: Schema.optional(
    Schema.Struct({
      chatgpt_account_id: Schema.optional(Schema.String),
      chatgpt_plan_type: Schema.optional(Schema.String),
      plan_type: Schema.optional(Schema.String),
    }),
  ),
});
const AuthFiles = Schema.Struct({ files: Schema.Array(AuthFile) });
const AuthFileModels = Schema.Struct({
  models: Schema.Array(Schema.Struct({ id: Schema.String })),
});
const ApiResponse = Schema.Struct({ status_code: Schema.Number, body: Schema.String });
const isResetDelay = Schema.is(Schema.Int.check(Schema.isGreaterThan(0)));
const CodexWindow = Schema.Struct({
  used_percent: Schema.Number,
  reset_at: Schema.optional(Schema.NullOr(Schema.Number)),
  reset_after_seconds: Schema.optional(Schema.Unknown),
  limit_window_seconds: Schema.optional(Schema.Number),
});
const CodexUsage = Schema.Struct({
  plan_type: Schema.optional(Schema.String),
  rate_limit: Schema.NullOr(
    Schema.Struct({
      primary_window: Schema.optional(Schema.NullOr(CodexWindow)),
      secondary_window: Schema.optional(Schema.NullOr(CodexWindow)),
    }),
  ),
});
const OPTIONAL_HUB_CALL_TIMEOUT = "2 seconds";
// The usage endpoint can report a window without a utilization, as the CLI's own schema allows.
const ClaudeWindow = Schema.Struct({
  utilization: Schema.NullOr(Schema.Number),
  resets_at: Schema.NullOr(Schema.String),
});
const ClaudeUsage = Schema.Struct({
  five_hour: Schema.optional(Schema.NullOr(ClaudeWindow)),
  seven_day: Schema.optional(Schema.NullOr(ClaudeWindow)),
  spend: Schema.optional(Schema.Unknown),
  extra_usage: Schema.optional(
    Schema.NullOr(
      Schema.Struct({
        is_enabled: Schema.Boolean,
        monthly_limit: Schema.NullOr(Schema.Number),
        used_credits: Schema.NullOr(Schema.Number),
        utilization: Schema.NullOr(Schema.Number),
      }),
    ),
  ),
  limits: Schema.optional(
    Schema.Array(
      Schema.Struct({
        kind: Schema.String,
        percent: Schema.optional(Schema.NullOr(Schema.Number)),
        resets_at: Schema.optional(Schema.NullOr(Schema.String)),
        scope: Schema.optional(
          Schema.NullOr(
            Schema.Struct({
              model: Schema.optional(Schema.NullOr(Schema.Struct({ display_name: Schema.String }))),
            }),
          ),
        ),
      }),
    ),
  ),
});
const CreditList = Schema.Struct({
  credits: Schema.Array(
    Schema.Struct({
      id: Schema.String,
      status: Schema.String,
      reset_type: Schema.String,
      expires_at: Schema.String,
    }),
  ),
});

const decodeAuthFiles = Schema.decodeUnknownEffect(AuthFiles);
const decodeAuthFileModels = Schema.decodeUnknownEffect(AuthFileModels);
const encodeJson = Schema.encodeEffect(Schema.fromJsonString(Schema.Unknown));
const decodeApiResponse = Schema.decodeUnknownEffect(ApiResponse);
const decodeCreditList = Schema.decodeUnknownEffect(Schema.fromJsonString(CreditList));
const decodeClaudeUsage = Schema.decodeUnknownEffect(Schema.fromJsonString(ClaudeUsage));
const decodeCodexUsage = Schema.decodeUnknownEffect(Schema.fromJsonString(CodexUsage));
const GROK_USAGE_URL = "https://cli-chat-proxy.grok.com/v1/billing?format=credits";
const GrokUsageResponse = Schema.Struct({
  config: Schema.optional(
    Schema.Struct({
      creditUsagePercent: Schema.optional(Schema.Number),
      currentPeriod: Schema.optional(
        Schema.Struct({
          type: Schema.optional(Schema.String),
          start: Schema.optional(Schema.Unknown),
          end: Schema.optional(Schema.String),
        }),
      ),
    }),
  ),
});

function parsePeriodBoundary(value: string | undefined) {
  if (
    !value ||
    value !== value.trim() ||
    !/^(?:\d{4}|[+-]\d{6})-(?:0[1-9]|1[0-2])-(?:0[1-9]|[12]\d|3[01])T(?:(?:[01]\d|2[0-3]):[0-5]\d(?::[0-5]\d(?:\.\d+)?)?|24:00(?::00(?:\.0+)?)?)(?:Z|[+-](?:[01]\d|2[0-3]):[0-5]\d)$/.test(
      value,
    )
  ) {
    return Number.NaN;
  }
  // Date parsing can normalize impossible calendar dates instead of rejecting them.
  const datePart = value.slice(0, value.indexOf("T"));
  const date = DateTime.make(`${datePart}T00:00:00.000Z`);
  if (Option.isNone(date)) return Number.NaN;
  const parts = DateTime.toPartsUtc(date.value);
  if (parts.month !== Number(datePart.slice(-5, -3)) || parts.day !== Number(datePart.slice(-2))) {
    return Number.NaN;
  }
  return Date.parse(value);
}

function grokUsageResponseToLimits(response: typeof GrokUsageResponse.Type, checkedAt: string) {
  const period = response.config?.currentPeriod;
  const periodType = period?.type?.replace(/^USAGE_PERIOD_TYPE_/, "");
  const kind = periodType === "WEEKLY" ? "weekly" : periodType === "MONTHLY" ? "monthly" : "other";
  const start = typeof period?.start === "string" ? parsePeriodBoundary(period.start) : NaN;
  const end = parsePeriodBoundary(period?.end);
  const windowDurationMins = Math.round((end - start) / 60_000);
  let usedPercent = response.config?.creditUsagePercent;
  if (usedPercent === undefined && (kind === "weekly" || kind === "monthly") && start < end) {
    // Grok omits a zero percentage while retaining the complete subscription period.
    usedPercent = 0;
  }
  if (usedPercent === undefined || !Number.isFinite(usedPercent)) {
    return makeUsageLimits({ checkedAt, windows: [] });
  }
  const reset = period?.end ? DateTime.make(period.end) : Option.none();
  const window: ServerProviderUsageWindow = {
    id: "subscription",
    kind,
    label: kind === "weekly" ? "Weekly" : kind === "monthly" ? "Monthly" : "Subscription",
    usedPercent: clampPercent(usedPercent),
    ...(Option.isSome(reset) ? { resetsAt: DateTime.formatIso(reset.value) } : {}),
    ...(windowDurationMins > 0 ? { windowDurationMins } : {}),
  };
  return makeUsageLimits({ checkedAt, windows: [window] });
}

const decodeGrokUsage = Schema.decodeUnknownEffect(Schema.fromJsonString(GrokUsageResponse));
const decodeAntigravityQuota = Schema.decodeUnknownEffect(AntigravityHubQuota);
const isUsageLimitSourceError = Schema.is(UsageLimitSourceError);

// Hub responses can contain credentials; expose only failure kind, HTTP status or Node code.
const describeManagementFailure = (error: unknown) => {
  if (Cause.isTimeoutError(error)) return "The hub did not answer within 15 seconds.";
  if (HttpClientError.isHttpClientError(error)) {
    const reason = error.reason;
    if (reason._tag === "StatusCodeError") {
      return `The hub answered with HTTP ${reason.response.status}.`;
    }
    const code = transportErrorCode(error);
    if (code !== undefined && UNTRUSTED_CERTIFICATE_CODES.has(code)) {
      return `The hub's TLS certificate is not trusted (${code}). If it comes from a private CA, add that CA to NODE_EXTRA_CA_CERTS.`;
    }
    if (code !== undefined) return `The hub request failed (${code}).`;
  }
  return "The hub management request failed.";
};
const toSourceError = (error: unknown) =>
  isUsageLimitSourceError(error)
    ? error
    : new UsageLimitSourceError({ detail: describeManagementFailure(error) });

// Both APIs take the same requests and give the same answers.
const V0_ROUTES = {
  accounts: "v0/management/auth-files",
  accountModels: "v0/management/auth-files/models",
  apiCall: "v0/management/api-call",
  clearCooldown: "v0/management/reset-quota",
};
const V8_ROUTES: typeof V0_ROUTES = {
  accounts: "v8/management/credentials",
  accountModels: "v8/management/credentials/models",
  apiCall: "v8/management/requests/api-call",
  clearCooldown: "v8/management/routing/cooldown/reset",
};
/** A hub with the API its account list answered on, which the rest of the operation keeps. */
type ConnectedHub = CliproxyHub & { readonly routes: typeof V0_ROUTES };

const isMissingRoute = (error: unknown) =>
  HttpClientError.isHttpClientError(error) &&
  error.reason._tag === "StatusCodeError" &&
  error.reason.response.status === 404;
const decodeConsumeResponse = Schema.decodeUnknownEffect(
  Schema.fromJsonString(
    Schema.Struct({
      code: Schema.Literals(["reset", "nothing_to_reset", "no_credit", "already_redeemed"]),
    }),
  ),
);

const CODEX_BASE = "https://chatgpt.com/backend-api/wham";
const CREDIT_URL = `${CODEX_BASE}/rate-limit-reset-credits`;

const CREDIT_REDEEM_NAMESPACE = new Uint8Array([
  0x6f, 0x1c, 0x2a, 0x9e, 0x2d, 0x4b, 0x4c, 0x1e, 0x9a, 0x7f, 0x3b, 0x8d, 0x5e, 0x0c, 0x1a, 0x42,
]);

// UUIDv5 per account and credit also deduplicates retries across T3 environments.
const creditRedeemRequestId = Effect.fn("CliproxyApi.creditRedeemRequestId")(function* (
  accountId: string,
  creditId: string,
) {
  const digest = yield* Digest.Digest;
  const name = new TextEncoder().encode(`${accountId}:${creditId}`);
  const input = new Uint8Array(CREDIT_REDEEM_NAMESPACE.length + name.length);
  input.set(CREDIT_REDEEM_NAMESPACE);
  input.set(name, CREDIT_REDEEM_NAMESPACE.length);
  const bytes = (yield* digest.digest(Digest.sha1, input).pipe(Effect.orDie)).slice(0, 16);
  bytes[6] = (bytes[6]! & 0x0f) | 0x50;
  bytes[8] = (bytes[8]! & 0x3f) | 0x80;
  const hex = Hex.encode(bytes);
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
});

type AuthFile = typeof AuthFile.Type;
/** Sends one upstream request with the account's token, as GET or as a JSON POST of `data`. */
type HubCall = (
  url: string,
  data?: unknown,
) => Effect.Effect<string, UsageLimitSourceError | Schema.SchemaError>;
type HubReading = Omit<UsageLimitSourceAccount, "id" | "driver">;
interface HubProvider {
  readonly driver: ProviderDriverKind;
  readonly header: (account: AuthFile) => Record<string, string>;
  readonly read: (input: {
    readonly account: AuthFile;
    readonly call: HubCall;
    readonly checkedAt: string;
  }) => Effect.Effect<HubReading, UsageLimitSourceError | Schema.SchemaError>;
}

const listedIdentity = (account: AuthFile) => ({
  ...(account.email ? { email: account.email } : {}),
  ...(account.id_token?.chatgpt_account_id?.trim()
    ? { workspaceId: account.id_token.chatgpt_account_id.trim() }
    : {}),
});

const credits = Effect.fn("CliproxyApi.credits")(function* (call: HubCall) {
  const response = yield* decodeCreditList(yield* call(CREDIT_URL));
  const now = DateTime.toEpochMillis(yield* DateTime.now);
  return response.credits
    .filter(
      (credit) =>
        credit.reset_type === "codex_rate_limits" &&
        credit.status === "available" &&
        Date.parse(credit.expires_at) > now,
    )
    .toSorted((a, b) => Date.parse(a.expires_at) - Date.parse(b.expires_at));
});

const CODEX_HUB: HubProvider = {
  driver: ProviderDriverKind.make("codex"),
  header: (account) => ({
    Authorization: "Bearer $TOKEN$",
    "Content-Type": "application/json",
    "OpenAI-Beta": "codex-1",
    Originator: "Codex Desktop",
    ...(account.id_token?.chatgpt_account_id
      ? { "Chatgpt-Account-Id": account.id_token.chatgpt_account_id }
      : {}),
  }),
  read: Effect.fnUntraced(function* ({ account, call, checkedAt }) {
    const [[usage, receivedAtMs], available] = yield* Effect.all(
      [
        call(`${CODEX_BASE}/usage`).pipe(
          Effect.flatMap(decodeCodexUsage),
          Effect.zip(Clock.currentTimeMillis),
        ),
        credits(call).pipe(
          Effect.timeoutOption(OPTIONAL_HUB_CALL_TIMEOUT),
          Effect.map(Option.getOrUndefined),
          Effect.orElseSucceed(() => undefined),
        ),
      ],
      { concurrency: 2 },
    );
    const toWindow = (window: typeof CodexWindow.Type | null | undefined) =>
      window
        ? {
            usedPercent: window.used_percent,
            resetsAt:
              window.reset_at ??
              (isResetDelay(window.reset_after_seconds)
                ? receivedAtMs / 1000 + window.reset_after_seconds
                : null),
            ...(window.limit_window_seconds === undefined
              ? {}
              : { windowDurationMins: window.limit_window_seconds / 60 }),
          }
        : null;
    const next = available?.[0];
    const planType =
      usage.plan_type ?? account.id_token?.plan_type ?? account.id_token?.chatgpt_plan_type;
    return {
      ...listedIdentity(account),
      plan: codexPlanLabel(planType),
      usageLimits: {
        ...codexRateLimitsToLimits({
          checkedAt,
          snapshot: {
            planType: planType ?? null,
            primary: toWindow(usage.rate_limit?.primary_window),
            secondary: toWindow(usage.rate_limit?.secondary_window),
          },
        }),
        ...(available
          ? {
              resetCredits: {
                availableCount: available.length,
                ...(next
                  ? {
                      nextCreditId: next.id,
                      nextExpiresAt: DateTime.formatIso(DateTime.makeUnsafe(next.expires_at)),
                    }
                  : {}),
              },
            }
          : {}),
      },
    };
  }),
};

const GROK_CLI_VERSION = "1.0.77";

// Keyed by the auth-files `provider`; accounts of any other provider are skipped.
const HUB_PROVIDERS = new Map<string, HubProvider>([
  ["codex", CODEX_HUB],
  [
    "claude",
    {
      driver: ProviderDriverKind.make("claudeAgent"),
      header: () => ({
        Authorization: "Bearer $TOKEN$",
        "anthropic-beta": "oauth-2025-04-20",
        // The OAuth usage endpoint can return 429 without a Claude Code user agent.
        "User-Agent": "claude-code/2.1.273",
      }),
      read: Effect.fnUntraced(function* ({ account, call, checkedAt }) {
        const usage = yield* decodeClaudeUsage(
          yield* call("https://api.anthropic.com/api/oauth/usage"),
        );
        const model_scoped = (usage.limits ?? []).flatMap((limit) =>
          limit.kind === "weekly_scoped" && limit.scope?.model && typeof limit.percent === "number"
            ? [
                {
                  display_name: limit.scope.model.display_name,
                  utilization: limit.percent,
                  resets_at: limit.resets_at ?? null,
                },
              ]
            : [],
        );
        const rateLimits = {
          five_hour: usage.five_hour ?? null,
          seven_day: usage.seven_day ?? null,
          model_scoped,
          spend: usage.spend,
          extra_usage: usage.extra_usage ?? null,
        };
        return {
          ...listedIdentity(account),
          plan: "Claude Subscription",
          usageLimits: claudeUsageResponseToLimits({
            checkedAt,
            response: { rate_limits_available: true, rate_limits: rateLimits },
          }).limits,
        };
      }),
    },
  ],
  [
    "xai",
    {
      // Grok Build logins report as the cursor driver; the legacy grok driver is retired.
      driver: ProviderDriverKind.make("cursor"),
      header: () => ({
        Authorization: "Bearer $TOKEN$",
        "x-xai-token-auth": "xai-grok-cli",
        "x-grok-client-version": GROK_CLI_VERSION,
        "User-Agent": `grok-cli/${GROK_CLI_VERSION}`,
      }),
      read: Effect.fnUntraced(function* ({ account, call, checkedAt }) {
        const usage = yield* decodeGrokUsage(yield* call(GROK_USAGE_URL));
        return {
          ...listedIdentity(account),
          usageLimits: grokUsageResponseToLimits(usage, checkedAt),
        };
      }),
    },
  ],
]);

export const makeCliproxyApi = Effect.gen(function* () {
  const client = yield* HttpClient.HttpClient;
  const digest = yield* Digest.Digest;

  const send = Effect.fn("CliproxyApi.management")(function* (
    hub: CliproxyHub,
    path: string,
    body?: unknown,
  ) {
    const url = cliproxyManagementEndpointUrl(hub.url, path);
    if (url === undefined) {
      return yield* new UsageLimitSourceError({ detail: "The hub URL is not valid." });
    }
    const request = (
      body === undefined ? HttpClientRequest.get(url) : HttpClientRequest.post(url)
    ).pipe(HttpClientRequest.setHeader("Authorization", `Bearer ${hub.managementKey}`));
    return yield* client
      .execute(body === undefined ? request : request.pipe(HttpClientRequest.bodyJsonUnsafe(body)))
      .pipe(
        Effect.flatMap(HttpClientResponse.filterStatusOk),
        Effect.flatMap((response) => response.json),
        Effect.provideService(FetchHttpClient.RequestInit, { redirect: "error" }),
        Effect.timeout("15 seconds"),
      );
  });

  const lookupSessionAffinity = Effect.fn("CliproxyApi.lookupSessionAffinity")(function* (
    hub: CliproxyHub,
    input: CliproxySessionAffinityInput,
  ): Effect.fn.Return<string | undefined> {
    if (!hub.managementKey.trim()) return undefined;
    const path = sessionAffinityRelativePath(input);
    if (path === undefined) return undefined;
    return yield* send(hub, path).pipe(
      Effect.timeout(OPTIONAL_HUB_CALL_TIMEOUT),
      Effect.map(extractCliproxySessionAffinityAccount),
      Effect.orElseSucceed(() => undefined),
    );
  });

  const fetchProviderModels = Effect.fn("CliproxyApi.fetchProviderModels")(function* (
    hub: CliproxyHub,
    provider: string,
  ): Effect.fn.Return<CliproxyProviderModelsCatalog | null> {
    if (!hub.managementKey.trim()) return null;
    const safeProvider = sanitizeCliproxyProvider(provider);
    const path = safeProvider === undefined ? undefined : providerModelsRelativePath(safeProvider);
    if (safeProvider === undefined || path === undefined) return null;
    return yield* send(hub, path).pipe(
      Effect.timeout(OPTIONAL_HUB_CALL_TIMEOUT),
      Effect.map((body) => normalizeCliproxyProviderModelsResponse(body, safeProvider)),
      Effect.orElseSucceed(() => null),
    );
  });

  const management = (hub: CliproxyHub, path: string, body?: unknown) =>
    send(hub, path, body).pipe(Effect.mapError(toSourceError));

  // Google may flag accounts whose internal APIs other clients call, so Antigravity never goes
  // through api-call: the hub keeps the quota the official client fetched through its relay.
  const antigravityQuota = Effect.fn("CliproxyApi.antigravityQuota")(function* (hub: CliproxyHub) {
    if (hub.freshAntigravity) {
      // Older hubs only serve cached readings. A failed CLI must not erase the last good sample.
      yield* send(hub, "v8/management/antigravity/quota/refresh", {}).pipe(
        Effect.catch(() =>
          Effect.logDebug("Antigravity refresh unavailable. Reading cached quota."),
        ),
      );
    }
    const response = yield* send(hub, "v8/management/antigravity/quota").pipe(
      Effect.asSome,
      Effect.catchIf(isMissingRoute, () => Effect.succeedNone),
      Effect.mapError(toSourceError),
    );
    if (Option.isNone(response)) return Option.none();
    return Option.some((yield* decodeAntigravityQuota(response.value)).credentials);
  });

  // v0 goes first: CLIProxyAPI 8.2.0+ answers its retired v0 routes with 404, while gateways that
  // copy only the v0 API refuse v8 in many ways (Magpie's read-only keys get 403).
  const authFiles = Effect.fn("CliproxyApi.authFiles")(function* (hub: CliproxyHub) {
    const list = (routes: typeof V0_ROUTES) =>
      send(hub, routes.accounts).pipe(Effect.map((response) => ({ routes, response })));
    const { routes, response } = yield* list(V0_ROUTES).pipe(
      Effect.catchIf(isMissingRoute, () => list(V8_ROUTES)),
      Effect.mapError(toSourceError),
    );
    const connected: ConnectedHub = { ...hub, routes };
    return { hub: connected, files: (yield* decodeAuthFiles(response)).files };
  });

  // Older hubs lack this endpoint; the account then counts for every model of its driver.
  const routedModels = Effect.fn("CliproxyApi.routedModels")(function* (
    hub: ConnectedHub,
    account: AuthFile,
  ) {
    const response = yield* management(
      hub,
      `${hub.routes.accountModels}?name=${encodeURIComponent(account.id)}`,
    );
    return (yield* decodeAuthFileModels(response)).models.flatMap(({ id }) =>
      id.trim() ? [id.trim()] : [],
    );
  });

  const apiCall = Effect.fn("CliproxyApi.apiCall")(function* (
    hub: ConnectedHub,
    account: AuthFile,
    header: Record<string, string>,
    url: string,
    rateLimitDetail: string,
    data?: unknown,
  ) {
    const raw = yield* management(hub, hub.routes.apiCall, {
      auth_index: account.auth_index,
      method: data === undefined ? "GET" : "POST",
      url,
      header,
      ...(data === undefined ? {} : { data: yield* encodeJson(data) }),
    });
    const response = yield* decodeApiResponse(raw);
    if (response.status_code < 200 || response.status_code >= 300) {
      return yield* new UsageLimitSourceError({
        detail:
          response.status_code === 429
            ? rateLimitDetail
            : `The provider refused the hub request (HTTP ${response.status_code}).`,
      });
    }
    return response.body;
  });

  const readAccount = Effect.fn("CliproxyApi.readAccount")(function* (
    hub: ConnectedHub,
    account: AuthFile,
    provider: HubProvider,
  ) {
    const checkedAt = DateTime.formatIso(yield* DateTime.now);
    const call: HubCall = (url, data) =>
      apiCall(
        hub,
        account,
        provider.header(account),
        url,
        "The provider is rate-limiting usage checks for this account. T3 Code retries on the next refresh.",
        data,
      );
    const reading = yield* provider.read({ account, call, checkedAt }).pipe(
      Effect.catch((error) =>
        Effect.succeed({
          ...listedIdentity(account),
          usageLimits: makeUnavailableUsageLimits({
            checkedAt,
            reason: "probeFailed",
            // Source-error details are already credential-free (status codes only).
            message: isUsageLimitSourceError(error)
              ? error.detail
              : "The hub could not read this account's usage.",
          }),
        }),
      ),
    );
    return { id: account.id, driver: provider.driver, ...reading };
  });

  const readAntigravityAccount = Effect.fn("CliproxyApi.readAntigravityAccount")(function* (
    account: AuthFile,
    quota: Effect.Effect<
      Option.Option<(typeof AntigravityHubQuota.Type)["credentials"]>,
      UsageLimitSourceError | Schema.SchemaError
    >,
  ) {
    const readAt = DateTime.formatIso(yield* DateTime.now);
    const unreadable = (message: string) =>
      makeUnavailableUsageLimits({ checkedAt: readAt, reason: "probeFailed", message });
    const result = yield* Effect.result(quota);
    const usageLimits = Result.isFailure(result)
      ? unreadable(
          isUsageLimitSourceError(result.failure)
            ? result.failure.detail
            : "The hub returned an unexpected Antigravity quota response.",
        )
      : Option.isNone(result.success)
        ? unreadable("Update the hub's CLIProxyAPI to show Antigravity limits.")
        : antigravityHubLimits(
            result.success.value.find((credential) => credential.auth_index === account.auth_index),
            readAt,
          );
    return {
      id: account.id,
      driver: ProviderDriverKind.make("antigravity"),
      ...listedIdentity(account),
      usageLimits,
    };
  });

  const readAccounts = Effect.fn("CliproxyApi.readAccounts")(function* (
    config: CliproxyHub,
  ): Effect.fn.Return<
    {
      readonly accounts: ReadonlyArray<UsageLimitSourceAccount>;
      readonly unreadProviders: ReadonlyArray<string>;
    },
    UsageLimitSourceError
  > {
    const { hub, files: accounts } = yield* authFiles(config).pipe(
      Effect.mapError((error) =>
        isUsageLimitSourceError(error)
          ? error
          : new UsageLimitSourceError({ detail: "The hub could not list accounts." }),
      ),
    );
    // One quota read serves every Antigravity account, and runs only when the hub lists one.
    const antigravity = yield* Effect.cached(antigravityQuota(hub));
    const readable = accounts.flatMap((account) => {
      if (account.disabled) return [];
      if (account.provider === "antigravity") {
        return [{ account, read: readAntigravityAccount(account, antigravity) }];
      }
      const provider = HUB_PROVIDERS.get(account.provider);
      return provider ? [{ account, read: readAccount(hub, account, provider) }] : [];
    });
    const unreadProviders = [
      ...new Set(
        accounts.flatMap((account) =>
          account.disabled ||
          account.provider === "antigravity" ||
          HUB_PROVIDERS.has(account.provider) ||
          !account.provider.trim()
            ? []
            : [account.provider.trim()],
        ),
      ),
    ].toSorted();
    // Model lists are optional, so their lookups run apart from the quota reads and stop at one
    // short deadline; a slow lookup must not push a refresh past its budget.
    const [readings, models] = yield* Effect.all(
      [
        Effect.forEach(readable, ({ read }) => read, { concurrency: 16 }),
        Effect.forEach(
          readable,
          ({ account }) =>
            routedModels(hub, account).pipe(
              Effect.timeoutOption("2 seconds"),
              Effect.orElseSucceed(() => Option.none()),
            ),
          { concurrency: "unbounded" },
        ),
      ],
      { concurrency: 2 },
    );
    return {
      accounts: readings.map((reading, index) => {
        const listed = models[index];
        return listed && Option.isSome(listed) ? { ...reading, models: listed.value } : reading;
      }),
      unreadProviders,
    };
  });

  const consume = Effect.fn("CliproxyApi.consume")(function* (
    config: CliproxyHub,
    accountId: string,
    creditId: string,
  ): Effect.fn.Return<ProviderConsumeResetCreditResult, UsageLimitSourceError> {
    const operation = Effect.gen(function* () {
      const { hub, files } = yield* authFiles(config);
      const account = files.find((account) => account.id === accountId);
      if (!account || account.disabled || account.provider !== "codex") {
        return yield* new UsageLimitSourceError({
          detail: "The Codex hub account is missing or disabled.",
        });
      }
      const body = yield* apiCall(
        hub,
        account,
        CODEX_HUB.header(account),
        `${CREDIT_URL}/consume`,
        "The provider is rate-limiting reset-credit redemptions for this account. Try again later.",
        {
          redeem_request_id: yield* creditRedeemRequestId(
            account.id_token?.chatgpt_account_id ?? account.id,
            creditId,
          ).pipe(Effect.provideService(Digest.Digest, digest)),
          credit_id: creditId,
        },
      );
      const response = yield* decodeConsumeResponse(body);
      const outcome = (
        {
          reset: "reset",
          nothing_to_reset: "nothingToReset",
          no_credit: "noCredit",
          already_redeemed: "alreadyRedeemed",
        } as const
      )[response.code];
      if (outcome !== "reset" && outcome !== "alreadyRedeemed") return { outcome };
      const cleared = yield* management(hub, hub.routes.clearCooldown, {
        auth_index: account.auth_index,
      }).pipe(Effect.result);
      return {
        outcome,
        ...(cleared._tag === "Failure"
          ? {
              warning:
                "Credit redeemed, but the hub cooldown could not be cleared. Routing may resume after its cooldown expires.",
            }
          : {}),
      } as const;
    });
    return yield* operation.pipe(
      Effect.mapError((error) =>
        isUsageLimitSourceError(error)
          ? error
          : new UsageLimitSourceError({
              detail: "The hub returned an unexpected reset-credit response.",
            }),
      ),
    );
  });
  return { readAccounts, consume, lookupSessionAffinity, fetchProviderModels };
});
