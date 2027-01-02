// oxlint-disable-next-line effecttsgo/node-builtin-import -- Synchronous deterministic UUIDv5 derivation for Antigravity relay instance affinity.
import * as NodeCrypto from "node:crypto";
// oxlint-disable-next-line effecttsgo/node-builtin-import -- Effect's symlink has no type argument, and Windows needs a junction to link without elevation.
import * as NodeFSP from "node:fs/promises";

import { ANTIGRAVITY_DEFAULT_MODEL } from "@t3tools/contracts/model";
import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { AntigravityAuthMethod } from "@t3tools/contracts/settings";
import { writeFileStringAtomically } from "@t3tools/shared/atomicWrite";
import * as HostProcess from "@t3tools/shared/HostProcess";
import { resolveNodeExecutable, nodeRuntimeUnavailableMessage } from "@t3tools/shared/nodeRuntime";
import * as Context from "effect/Context";
import * as Digest from "effect/crypto/Digest";
import * as Effect from "effect/Effect";
import * as Hex from "effect/encoding/Hex";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import type * as PlatformError from "effect/PlatformError";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import * as AcpErrors from "effect-acp/errors";

import {
  ANTIGRAVITY_RELAY_PIN_ACCOUNT_ENV,
  readCliproxyAuthIdFromHeaders,
  sanitizeCliproxyPinAccount,
  sanitizeCliproxySessionId,
} from "../usage/cliproxyAccountAffinity.ts";

import { collectUint8StreamText } from "@t3tools/provider-core/server/collectStreamText";
import type * as AcpSessionRuntime from "@t3tools/provider-acp/server/AcpSessionRuntime";
import {
  antigravityUserSkillDirectories,
  resolveAntigravityUserHome,
} from "./Drivers/AntigravitySkills.ts";

export const ANTIGRAVITY_AUTH_STDOUT_PREFIX =
  "Open the following link to authenticate the ACP server: ";
export const ANTIGRAVITY_AUTH_BROWSER_MARKER = "__T3_ANTIGRAVITY_AUTH_URL__";
export const ANTIGRAVITY_SIGN_IN_REQUIRED_MESSAGE =
  "Sign in to Antigravity in Settings before you continue.";
export const ANTIGRAVITY_RELAY_TARGET_MODEL_ENV = "AGY_RELAY_TARGET_MODEL";
export const ANTIGRAVITY_RELAY_PREFERRED_ACCOUNT_ENV = "AGY_RELAY_PREFERRED_ACCOUNT";
export const ANTIGRAVITY_RELAY_ACCOUNT_ENV = "AGY_RELAY_ACCOUNT";
export const ANTIGRAVITY_RELAY_INSTANCE_ENV = "AGY_RELAY_INSTANCE";

export const ANTIGRAVITY_RELAY_URL_ENV_KEYS = [
  "CLOUD_CODE_URL",
  "AICODE_ENDPOINT_URL",
  "BAICODE_ENDPOINT_URL",
  "USER_INFO_OVERRIDE_URL",
] as const;
const ANTIGRAVITY_RELAY_MODEL_PATTERN = /^[A-Za-z0-9._-]{1,128}$/;
const ANTIGRAVITY_RELAY_INSTANCE_PATTERN = /^[A-Za-z0-9._-]{1,128}$/;
const ANTIGRAVITY_RELAY_PATH_PATTERN =
  /^(.*\/agy\/([A-Za-z0-9._-]+))(?:\/account\/([^/]+))?(?:\/model\/([A-Za-z0-9._-]+))?(\/oauth2\/v2\/userinfo|\/status)?\/?$/;

export function hasAntigravityRelayUrl(env: NodeJS.ProcessEnv): boolean {
  for (const [key, value] of Object.entries(env)) {
    if (
      typeof value !== "string" ||
      !ANTIGRAVITY_RELAY_URL_ENV_KEYS.includes(
        key.toUpperCase() as (typeof ANTIGRAVITY_RELAY_URL_ENV_KEYS)[number],
      )
    ) {
      continue;
    }
    const parsed = URL.parse(value.trim());
    if (parsed !== null && (parsed.protocol === "http:" || parsed.protocol === "https:")) {
      return true;
    }
  }
  return false;
}

export function sanitizeAntigravityRelayTargetModel(
  model: string | null | undefined,
): string | undefined {
  const trimmed = model?.trim();
  if (!trimmed || trimmed === "default" || trimmed === ANTIGRAVITY_DEFAULT_MODEL) {
    return undefined;
  }
  return ANTIGRAVITY_RELAY_MODEL_PATTERN.test(trimmed) ? trimmed : undefined;
}

export function sanitizeAntigravityRelayInstance(
  instance: string | null | undefined,
): string | undefined {
  const trimmed = instance?.trim();
  if (!trimmed || trimmed === "." || trimmed === "..") {
    return undefined;
  }
  return ANTIGRAVITY_RELAY_INSTANCE_PATTERN.test(trimmed) ? trimmed : undefined;
}

const ANTIGRAVITY_RELAY_INSTANCE_NAMESPACE = new Uint8Array([
  0x3b, 0x9c, 0x4e, 0x1a, 0x72, 0xd8, 0x45, 0x0f, 0x9e, 0x63, 0xa1, 0x4c, 0x87, 0x2b, 0x5d, 0x19,
]);

/** Derives a deterministic UUIDv5 relay instance ID for a resumed Antigravity session without persisted metadata. */
export function deriveAntigravityRelayInstanceId(
  sessionId: string | null | undefined,
): string | undefined {
  const safeSessionId = sanitizeCliproxySessionId(sessionId);
  if (safeSessionId === undefined) return undefined;
  const hash = NodeCrypto.createHash("sha1")
    .update(ANTIGRAVITY_RELAY_INSTANCE_NAMESPACE)
    .update(safeSessionId, "utf8")
    .digest();
  const bytes = Uint8Array.from(hash.subarray(0, 16));
  bytes[6] = (bytes[6]! & 0x0f) | 0x50;
  bytes[8] = (bytes[8]! & 0x3f) | 0x80;
  const hex = Hex.encode(bytes);
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}

export function sanitizeAntigravityRelayPinAccount(
  account: string | null | undefined,
): string | undefined {
  return sanitizeCliproxyPinAccount(account);
}

interface AntigravityRelayTarget {
  readonly origin: string;
  readonly pathPrefix: string;
  readonly instance: string;
  readonly account?: string | undefined;
  readonly model?: string | undefined;
}

function parseAntigravityRelayTarget(
  rawUrl: string | null | undefined,
): AntigravityRelayTarget | undefined {
  const trimmed = rawUrl?.trim();
  if (!trimmed) return undefined;
  const parsed = URL.parse(trimmed);
  if (parsed === null || (parsed.protocol !== "http:" && parsed.protocol !== "https:")) {
    return undefined;
  }
  const match = ANTIGRAVITY_RELAY_PATH_PATTERN.exec(parsed.pathname);
  if (match === null) return undefined;
  const [, pathPrefix, rawInstance, existingAccount, existingModel] = match;
  const instance = sanitizeAntigravityRelayInstance(rawInstance);
  if (!pathPrefix || instance === undefined) return undefined;
  const account = sanitizeAntigravityRelayPinAccount(existingAccount);
  const model = sanitizeAntigravityRelayTargetModel(existingModel);
  return {
    origin: parsed.origin,
    pathPrefix,
    instance,
    ...(account === undefined ? {} : { account }),
    ...(model === undefined ? {} : { model }),
  };
}

export function rewriteAntigravityRelayUrl(
  rawUrl: string,
  options: {
    readonly targetModel?: string | null | undefined;
    readonly pinAccount?: string | null | undefined;
  },
): string {
  const parsed = URL.parse(rawUrl);
  if (parsed === null) return rawUrl;
  const match = ANTIGRAVITY_RELAY_PATH_PATTERN.exec(parsed.pathname);
  if (match === null) return rawUrl;
  const [, prefix, _instance, existingAccount, existingModel, suffix = ""] = match;
  const safeAccount =
    sanitizeAntigravityRelayPinAccount(existingAccount) ??
    sanitizeAntigravityRelayPinAccount(options.pinAccount);
  const safeModel =
    sanitizeAntigravityRelayTargetModel(existingModel) ??
    sanitizeAntigravityRelayTargetModel(options.targetModel);
  if (safeAccount === undefined && safeModel === undefined) return rawUrl;
  const accountSegment = safeAccount === undefined ? "" : `/account/${safeAccount}`;
  const modelSegment = safeModel === undefined ? "" : `/model/${safeModel}`;
  return `${parsed.origin}${prefix}${accountSegment}${modelSegment}${suffix}${parsed.search}${parsed.hash}`;
}

export function appendAntigravityRelayTargetModelToUrl(
  rawUrl: string,
  targetModel: string,
): string {
  const safeModel = sanitizeAntigravityRelayTargetModel(targetModel);
  if (safeModel === undefined) return rawUrl;
  return rewriteAntigravityRelayUrl(rawUrl, { targetModel: safeModel });
}

export function appendAntigravityRelayPinAccountToUrl(rawUrl: string, pinAccount: string): string {
  const safeAccount = sanitizeAntigravityRelayPinAccount(pinAccount);
  if (safeAccount === undefined) return rawUrl;
  return rewriteAntigravityRelayUrl(rawUrl, { pinAccount: safeAccount });
}

function buildAntigravityRelayStatusUrl(
  target: Pick<AntigravityRelayTarget, "origin" | "pathPrefix">,
  cascadeId?: string | null | undefined,
): string {
  const safeCascadeId = sanitizeCliproxySessionId(cascadeId);
  const query =
    safeCascadeId === undefined ? "" : `?cascade_id=${encodeURIComponent(safeCascadeId)}`;
  return `${target.origin}${target.pathPrefix}/status${query}`;
}

export function antigravityRelayTargetFromEnv(
  env: NodeJS.ProcessEnv,
): AntigravityRelayTarget | undefined {
  for (const key of ["CLOUD_CODE_URL", "USER_INFO_OVERRIDE_URL"] as const) {
    const raw = Object.entries(env).find(([candidate]) => candidate.toUpperCase() === key)?.[1];
    const target = parseAntigravityRelayTarget(raw);
    if (target !== undefined) return target;
  }
  return undefined;
}

export function isDirectGoogleAntigravityEnv(env: NodeJS.ProcessEnv): boolean {
  const raw = Object.entries(env).find(([key]) => key.toUpperCase() === "CLOUD_CODE_URL")?.[1];
  const trimmed = raw?.trim();
  if (!trimmed) return false;
  const parsed = URL.parse(trimmed);
  if (parsed === null || (parsed.protocol !== "http:" && parsed.protocol !== "https:")) {
    return false;
  }
  const host = parsed.hostname.toLowerCase().replace(/\.+$/, "");
  return (
    host === "googleapis.com" ||
    host.endsWith(".googleapis.com") ||
    host === "google.com" ||
    host.endsWith(".google.com")
  );
}
const ANTIGRAVITY_LOG_CLIPROXY_AUTH_ID =
  /(?:x-cliproxy-auth-id\s*[:=]\s*|cliproxy_auth_id\s*=\s*)([A-Za-z0-9._@+:-]{1,256})/i;
const ANTIGRAVITY_LOG_APPLY_AUTH_EMAIL =
  /server_oauth\.go:\d+\] applyAuthResult: email=([^,\s@]+@[^,\s@]+), authMethod=/u;
const ANTIGRAVITY_LOG_CLOUD_CODE_URL =
  /Overriding CloudCodeServerURL via CLOUD_CODE_URL environment variable:\s*"?(https?:\/\/[^\s"]+)"?/giu;

export function extractAntigravityRelayUrlFromLog(logText: string): string | undefined {
  let matched: string | undefined;
  for (const match of logText.matchAll(ANTIGRAVITY_LOG_CLOUD_CODE_URL)) {
    const candidate = match[1];
    if (candidate !== undefined && parseAntigravityRelayTarget(candidate) !== undefined) {
      matched = candidate;
    }
  }
  return matched;
}

export function extractAntigravityRelayAccountFromLog(logText: string): string | undefined {
  const authIdMatch = ANTIGRAVITY_LOG_CLIPROXY_AUTH_ID.exec(logText);
  const authId = sanitizeAntigravityRelayPinAccount(authIdMatch?.[1]);
  if (authId !== undefined) return authId;
  const emailMatch = ANTIGRAVITY_LOG_APPLY_AUTH_EMAIL.exec(logText);
  return sanitizeAntigravityRelayPinAccount(emailMatch?.[1]);
}

const decodeRelayStatusBody = Schema.decodeUnknownOption(
  Schema.Struct({
    instance: Schema.optional(Schema.NullOr(Schema.String)),
    bound: Schema.optional(Schema.NullOr(Schema.Boolean)),
    auth_id: Schema.optional(Schema.NullOr(Schema.String)),
    authId: Schema.optional(Schema.NullOr(Schema.String)),
    auth_index: Schema.optional(Schema.NullOr(Schema.String)),
    auth_name: Schema.optional(Schema.NullOr(Schema.String)),
    email: Schema.optional(Schema.NullOr(Schema.String)),
  }),
);

export function extractAntigravityRelayAccountFromStatus(input: {
  readonly headers?:
    | Headers
    | Readonly<Record<string, string | ReadonlyArray<string> | undefined>>
    | null;
  readonly body?: unknown;
}): string | undefined {
  const body = Option.getOrUndefined(decodeRelayStatusBody(input.body));
  if (body?.bound === false) return undefined;
  const fromHeader = readCliproxyAuthIdFromHeaders(input.headers);
  if (fromHeader !== undefined) return fromHeader;
  const fromAuthId =
    sanitizeAntigravityRelayPinAccount(body?.auth_id) ??
    sanitizeAntigravityRelayPinAccount(body?.authId);
  if (fromAuthId !== undefined) return fromAuthId;
  if (body?.bound === true) {
    return sanitizeAntigravityRelayPinAccount(body.email);
  }
  return undefined;
}

const decodeOAuthTokenFile = Schema.decodeUnknownOption(
  Schema.fromJsonString(
    Schema.Struct({
      access_token: Schema.optional(Schema.NullOr(Schema.String)),
      accessToken: Schema.optional(Schema.NullOr(Schema.String)),
      token: Schema.optional(
        Schema.NullOr(
          Schema.Union([
            Schema.String,
            Schema.Struct({
              access_token: Schema.optional(Schema.NullOr(Schema.String)),
              accessToken: Schema.optional(Schema.NullOr(Schema.String)),
            }),
          ]),
        ),
      ),
      id_token_email: Schema.optional(Schema.NullOr(Schema.String)),
      email: Schema.optional(Schema.NullOr(Schema.String)),
    }),
  ),
);

interface ParsedAntigravityOAuthToken {
  readonly accessToken: string | undefined;
  readonly email: string | undefined;
}

export function parseAntigravityOAuthTokenFile(
  tokenText: string,
): ParsedAntigravityOAuthToken | undefined {
  const parsed = Option.getOrUndefined(decodeOAuthTokenFile(tokenText));
  if (parsed === undefined) return undefined;
  const nestedToken =
    typeof parsed.token === "object" && parsed.token !== null
      ? parsed.token.access_token?.trim() || parsed.token.accessToken?.trim()
      : undefined;
  const flatToken =
    parsed.access_token?.trim() ||
    parsed.accessToken?.trim() ||
    (typeof parsed.token === "string" ? parsed.token.trim() : undefined);
  const accessToken = nestedToken || flatToken || undefined;
  const email =
    sanitizeAntigravityRelayPinAccount(parsed.id_token_email) ??
    sanitizeAntigravityRelayPinAccount(parsed.email);
  return { accessToken, email };
}

const readFallbackAgyRelayToken = Effect.fn("antigravityAuthSupport.readFallbackAgyRelayToken")(
  function* (input: {
    readonly env: NodeJS.ProcessEnv;
    readonly userHome?: string | undefined;
  }): Effect.fn.Return<string | undefined, never, FileSystem.FileSystem | Path.Path> {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const xdgConfigHome = input.env.XDG_CONFIG_HOME?.trim();
    const configBase =
      xdgConfigHome && xdgConfigHome.length > 0
        ? xdgConfigHome
        : path.join(
            input.userHome ??
              resolveAntigravityUserHome(
                yield* HostProcess.Platform,
                input.env,
                yield* HostProcess.HomeDirectory,
              ),
            ".config",
          );
    const tokenPath = path.join(configBase, "cliproxyapi", "agy-relay-token");
    const raw = yield* fs
      .readFileString(tokenPath)
      .pipe(Effect.orElseSucceed((): string | undefined => undefined));
    const trimmed = raw?.trim();
    return trimmed && trimmed.length > 0 ? trimmed : undefined;
  },
);

const MAX_REATTACH_LOG_SCAN = 20;
const MAX_LATEST_RELAY_LOG_SCAN = 5;

export const discoverAntigravityRelayTargetFromProfileLogs = Effect.fn(
  "antigravityAuthSupport.discoverRelayTargetFromProfileLogs",
)(function* (input: {
  readonly acpDir: string;
  readonly profileMcpLogFile?: string | undefined;
  readonly acpSessionId?: string | undefined;
  readonly allowLatestLogFallback?: boolean | undefined;
}): Effect.fn.Return<AntigravityRelayTarget | undefined, never, FileSystem.FileSystem | Path.Path> {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  if (input.profileMcpLogFile !== undefined) {
    const logText = yield* fs
      .readFileString(input.profileMcpLogFile)
      .pipe(Effect.orElseSucceed((): string | undefined => undefined));
    const target =
      logText === undefined
        ? undefined
        : parseAntigravityRelayTarget(extractAntigravityRelayUrlFromLog(logText));
    if (target !== undefined) return target;
  }
  const safeSessionId = sanitizeCliproxySessionId(input.acpSessionId);
  if (safeSessionId === undefined && input.allowLatestLogFallback !== true) return undefined;
  const logDir = path.join(input.acpDir, "log");
  const entries = yield* fs
    .readDirectory(logDir)
    .pipe(Effect.orElseSucceed((): ReadonlyArray<string> => []));
  const candidates = entries.filter(
    (name) => name.startsWith("acp-server-t3-") && name.endsWith(".log"),
  );
  if (candidates.length === 0) return undefined;
  const withMtime = yield* Effect.forEach(
    candidates,
    (name) => {
      const filePath = path.join(logDir, name);
      return fs.stat(filePath).pipe(
        Effect.map((info) => ({
          filePath,
          mtimeMs: Option.getOrUndefined(info.mtime)?.getTime() ?? 0,
        })),
        Effect.orElseSucceed(() => ({ filePath, mtimeMs: 0 })),
      );
    },
    { concurrency: 8 },
  );
  const scanLimit = safeSessionId === undefined ? MAX_LATEST_RELAY_LOG_SCAN : MAX_REATTACH_LOG_SCAN;
  const ordered = withMtime
    .toSorted((left, right) => right.mtimeMs - left.mtimeMs)
    .slice(0, scanLimit);
  for (const candidate of ordered) {
    if (candidate.filePath === input.profileMcpLogFile) continue;
    const text = yield* fs
      .readFileString(candidate.filePath)
      .pipe(Effect.orElseSucceed((): string | undefined => undefined));
    if (text === undefined) continue;
    if (safeSessionId !== undefined && !text.includes(safeSessionId)) continue;
    const target = parseAntigravityRelayTarget(extractAntigravityRelayUrlFromLog(text));
    if (target !== undefined) return target;
  }
  return undefined;
});

const RELAY_STATUS_PROBE_TIMEOUT_MS = 2_000;

interface ProbeAntigravityRelayStatusAccountInput {
  readonly env: NodeJS.ProcessEnv;
  readonly profileDirectory: string;
  readonly profileMcpLogFile?: string | undefined;
  readonly relayInstance?: string | undefined;
  readonly acpSessionId?: string | undefined;
  readonly userHome?: string | undefined;
  readonly fetchFn?: typeof fetch | undefined;
  readonly lookupSessionAffinity?: (input: {
    readonly sessionId: string;
    readonly provider: "antigravity";
    readonly endpointUrl?: string | undefined;
  }) => Effect.Effect<string | undefined>;
}

export const probeAntigravityRelayStatusAccount = Effect.fn(
  "antigravityAuthSupport.probeAntigravityRelayStatusAccount",
)(function* (
  input: ProbeAntigravityRelayStatusAccountInput,
): Effect.fn.Return<string | undefined, never, FileSystem.FileSystem | Path.Path> {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const acpDir = path.join(input.profileDirectory, "antigravity-acp");
  const legacy = "antigravity-oauth-token";
  const unified = `${legacy}-unified`;
  const marker = `${unified}-session`;
  const allowUnified = ["", "1", "true", "on"].includes(
    (input.env.AGY_UNIFIED_LOGIN ?? "").trim().toLowerCase(),
  );
  const tokenFile =
    allowUnified &&
    (yield* fs.exists(path.join(acpDir, marker)).pipe(Effect.orElseSucceed(() => false)))
      ? path.join(acpDir, unified)
      : path.join(acpDir, legacy);
  const tokenText = yield* fs
    .readFileString(tokenFile)
    .pipe(Effect.orElseSucceed((): string | undefined => undefined));
  const parsedToken =
    tokenText === undefined ? undefined : parseAntigravityOAuthTokenFile(tokenText);
  const fallbackEmail = parsedToken?.email;
  const accessToken =
    parsedToken?.accessToken ??
    (yield* readFallbackAgyRelayToken({ env: input.env, userHome: input.userHome }));
  const relayTarget =
    (yield* discoverAntigravityRelayTargetFromProfileLogs({
      acpDir,
      profileMcpLogFile: input.profileMcpLogFile,
      acpSessionId: input.acpSessionId,
    })) ?? antigravityRelayTargetFromEnv(input.env);
  if (relayTarget !== undefined && accessToken !== undefined) {
    const statusUrl = buildAntigravityRelayStatusUrl(relayTarget, input.acpSessionId);
    const fetchImpl = input.fetchFn ?? globalThis.fetch;
    const probed = yield* Effect.tryPromise({
      try: async (signal) => {
        const response = await fetchImpl(statusUrl, {
          method: "GET",
          headers: { Authorization: `Bearer ${accessToken}` },
          signal: AbortSignal.any([signal, AbortSignal.timeout(RELAY_STATUS_PROBE_TIMEOUT_MS)]),
          redirect: "error",
        });
        if (!response.ok) {
          await response.body?.cancel().catch(() => {});
          return undefined;
        }
        const body: unknown = await response.json().catch(() => undefined);
        return extractAntigravityRelayAccountFromStatus({ headers: response.headers, body });
      },
      catch: () => undefined,
    }).pipe(Effect.orElseSucceed(() => undefined));
    if (probed !== undefined) return probed;
  }
  if (input.lookupSessionAffinity !== undefined) {
    const sessionIds = [
      ...new Set(
        [
          relayTarget?.instance,
          sanitizeAntigravityRelayInstance(input.relayInstance),
          sanitizeCliproxySessionId(input.acpSessionId),
        ].filter((candidate): candidate is string => candidate !== undefined),
      ),
    ];
    for (const sessionId of sessionIds) {
      const fromHub = yield* input
        .lookupSessionAffinity({
          sessionId,
          provider: "antigravity",
          ...(relayTarget === undefined ? {} : { endpointUrl: relayTarget.origin }),
        })
        .pipe(
          Effect.map(sanitizeAntigravityRelayPinAccount),
          Effect.orElseSucceed(() => undefined),
        );
      if (fromHub !== undefined) return fromHub;
    }
  }
  return fallbackEmail;
});

const MAX_CLIPROXY_PIN_STORE_ENTRIES = 2_048;

const setBounded = <K, V>(map: Map<K, V>, key: K, value: V, maxSize: number): void => {
  map.delete(key);
  map.set(key, value);
  for (const oldest of map.keys()) {
    if (map.size <= maxSize) break;
    map.delete(oldest);
  }
};

export interface CliproxyAccountPinStoreShape {
  readonly recordBoundAccount: (threadId: string, account: string) => void;
  readonly getBoundAccount: (threadId: string) => string | undefined;
  readonly registerAccountResolver: (
    threadId: string,
    resolver: Effect.Effect<string | undefined>,
  ) => void;
  readonly unregisterAccountResolver: (
    threadId: string,
    resolver: Effect.Effect<string | undefined>,
  ) => void;
  readonly resolveBoundAccount: (threadId: string) => Effect.Effect<string | undefined>;
  readonly pinThreadAccount: (threadId: string, account: string) => void;
  readonly getPinnedAccount: (threadId: string) => string | undefined;
  readonly clearPinnedAccount: (threadId: string) => void;
  readonly forgetThread: (threadId: string) => void;
}

export function makeCliproxyAccountPinStore(): CliproxyAccountPinStoreShape {
  const boundAccounts = new Map<string, string>();
  const pinnedAccounts = new Map<string, string>();
  const resolvers = new Map<string, Effect.Effect<string | undefined>>();

  const recordBoundAccount = (threadId: string, account: string) => {
    const safe = sanitizeAntigravityRelayPinAccount(account);
    if (safe !== undefined) {
      setBounded(boundAccounts, threadId, safe, MAX_CLIPROXY_PIN_STORE_ENTRIES);
    }
  };

  return {
    recordBoundAccount,
    getBoundAccount: (threadId) => boundAccounts.get(threadId),
    registerAccountResolver: (threadId, resolver) => {
      setBounded(resolvers, threadId, resolver, MAX_CLIPROXY_PIN_STORE_ENTRIES);
    },
    unregisterAccountResolver: (threadId, resolver) => {
      if (resolvers.get(threadId) === resolver) {
        resolvers.delete(threadId);
      }
    },
    resolveBoundAccount: Effect.fn("CliproxyAccountPinStore.resolveBoundAccount")(function* (
      threadId: string,
    ) {
      const resolver = resolvers.get(threadId);
      if (resolver !== undefined) {
        const resolved = yield* resolver.pipe(Effect.orElseSucceed(() => undefined));
        const safe = sanitizeAntigravityRelayPinAccount(resolved);
        if (safe !== undefined) {
          recordBoundAccount(threadId, safe);
          return safe;
        }
      }
      return boundAccounts.get(threadId);
    }),
    pinThreadAccount: (threadId, account) => {
      const safe = sanitizeAntigravityRelayPinAccount(account);
      if (safe !== undefined) {
        setBounded(pinnedAccounts, threadId, safe, MAX_CLIPROXY_PIN_STORE_ENTRIES);
      }
    },
    getPinnedAccount: (threadId) => pinnedAccounts.get(threadId),
    clearPinnedAccount: (threadId) => {
      pinnedAccounts.delete(threadId);
    },
    forgetThread: (threadId) => {
      boundAccounts.delete(threadId);
      pinnedAccounts.delete(threadId);
      resolvers.delete(threadId);
    },
  };
}

export class CliproxyAccountPinStore extends Context.Reference<CliproxyAccountPinStoreShape>(
  "t3/provider/CliproxyAccountPinStore",
  { defaultValue: makeCliproxyAccountPinStore },
) {}

const maxAuthorizationUrlLength = 16_384;
const maxBrowserHelperLineLength =
  Math.max(ANTIGRAVITY_AUTH_BROWSER_MARKER.length, ANTIGRAVITY_AUTH_STDOUT_PREFIX.length) +
  maxAuthorizationUrlLength +
  2;
const maxStdoutLineBytes = 16 * 1024 * 1024;
const authPrefixBytes = new TextEncoder().encode(ANTIGRAVITY_AUTH_STDOUT_PREFIX);
const decodeUrl = Schema.decodeUnknownEffect(Schema.URLFromString);
const decodeBrowserHelperUrl = Schema.decodeUnknownEffect(Schema.fromJsonString(Schema.String));
const ProfileSettingsFile = Schema.Struct({
  auth: Schema.Struct({ type: Schema.String }),
  gcp: Schema.optional(
    Schema.Struct({
      project: Schema.optional(Schema.String),
      location: Schema.optional(Schema.String),
    }),
  ),
});
const encodeProfileSettings = Schema.encodeSync(Schema.fromJsonString(ProfileSettingsFile));
const decodeUnknownJson = Schema.decodeUnknownOption(Schema.fromJsonString(Schema.Unknown));
const encodeUnknownJson = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));
const ANTIGRAVITY_DEFAULT_PROJECT_ID = "default-cli-project";
const NIX_SANDBOX_STORE_PATH = "/nix/store";
const NIX_SANDBOX_EXTRA_PATHS = ["/run/current-system", "/nix/var/nix/profiles"] as const;
const isAcpRequestError = Schema.is(AcpErrors.AcpRequestError);
const isAcpTransportError = Schema.is(AcpErrors.AcpTransportError);

// Python splits BROWSER on path separators before parsing quotes. Exit 0 on EPIPE to prevent browser fallback after cancellation.
const browserHelperSource =
  `process.stderr.on("error",()=>process.exit(0)).write(` +
  `"${ANTIGRAVITY_AUTH_BROWSER_MARKER}"+JSON.stringify(process.argv[1])+"\\n",` +
  `()=>process.exit(0))`;
const browserPreflightUrl = "https://example.invalid/t3-antigravity-browser-preflight";

export interface AntigravityLocalGatewayConfig {
  readonly gatewayUrl: string;
  readonly apiKey: string;
}

export function buildAntigravityGatewayUrl(hubOrigin: string, gatewayUrlPath: string): string {
  return new URL(gatewayUrlPath, hubOrigin).toString().replace(/\/+$/, "");
}

const removedEnvironmentKeys = new Set([
  "GEMINI_API_KEY",
  "GOOGLE_API_KEY",
  "GOOGLE_APPLICATION_CREDENTIALS",
  "GOOGLE_CLOUD_PROJECT",
  "GOOGLE_CLOUD_LOCATION",
  "GOOGLE_CLOUD_QUOTA_PROJECT",
  "GOOGLE_GENAI_USE_VERTEXAI",
  "GCLOUD_PROJECT",
  "CLOUDSDK_CORE_PROJECT",
  "AGY_ACP_CCPA_PROJECT",
  "AGY_ACP_ENABLE_OAUTH",
  "GEMINI_HOME",
  "AGY_ACP_FORCE_FILE_STORAGE",
  "AGY_CLI_FORCE_FILE_TOKEN_STORAGE",
  "AGY_CLI_DISABLE_AUTO_UPDATE",
  "ANTIGRAVITY_SERVER_CSRF_TOKEN",
  "AGY_RELAY_URL",
  "AGY_RELAY_TARGET_MODEL",
  "AGY_RELAY_PIN_ACCOUNT",
  "AGY_RELAY_PREFERRED_ACCOUNT",
  "AGY_RELAY_ACCOUNT",
  "AGY_RELAY_INSTANCE",
  "AGY_RELAY_TOKEN",
  "AGY_LLM_GATEWAY_URL",
  "AGY_LLM_GATEWAY_API_KEY",
  "BROWSER",
  "PYTHONUNBUFFERED",
  "ELECTRON_RUN_AS_NODE",
  // An inherited pipe whose owner exited makes Electron-as-Node print Crashpad errors to stderr.
  "CHROME_CRASHPAD_PIPE_NAME",
]);

const localGatewayRemovedEnvironmentKeys = new Set([
  ...removedEnvironmentKeys,
  ...ANTIGRAVITY_RELAY_URL_ENV_KEYS,
  "AGY_UNIFIED_LOGIN",
]);

export interface AntigravityProfile {
  readonly platform: NodeJS.Platform;
  readonly geminiHome: string;
  readonly acpDirectory: string;
  readonly tokenPath: string;
  readonly browserCommand: string;
  readonly caBundlePath?: string;
}

export interface AntigravityAuthConfig {
  readonly authMethod: AntigravityAuthMethod;
  readonly apiKey: string;
  readonly gcpProject: string;
  readonly gcpLocation: string;
  readonly googleApplicationCredentials?: string | undefined;
}

const ANTIGRAVITY_PERSONAL_AUTH: AntigravityAuthConfig = {
  authMethod: "oauth-personal",
  apiKey: "",
  gcpProject: "",
  gcpLocation: "",
};

export function antigravityAuthUsesBrowser(authMethod: AntigravityAuthMethod): boolean {
  return authMethod === "oauth-personal" || authMethod === "oauth-business";
}

export function antigravityAuthLabel(authMethod: AntigravityAuthMethod): string {
  switch (authMethod) {
    case "oauth-personal":
      return "Google account";
    case "oauth-business":
      return "Gemini Enterprise";
    case "gemini-api-key":
      return "Gemini API key";
    case "agent-platform":
      return "Agent Platform";
  }
}

export function antigravityAuthConfigIssue(auth: AntigravityAuthConfig): string | null {
  switch (auth.authMethod) {
    case "oauth-personal":
      return null;
    case "oauth-business":
      return auth.gcpProject && auth.gcpLocation
        ? null
        : "Gemini Enterprise needs a Google Cloud project and region in the Antigravity provider settings.";
    case "gemini-api-key":
      return auth.apiKey ? null : "Enter a Gemini API key in the Antigravity provider settings.";
    case "agent-platform":
      return auth.apiKey || (auth.gcpProject && auth.gcpLocation)
        ? null
        : "Agent Platform needs an API key, or a Google Cloud project and region, in the Antigravity provider settings.";
  }
}

/**
 * `auth.type` names the selected method so a native logout clears only that method's credentials
 * instead of every stored token. Never holds a credential.
 */
function antigravityProfileSettings(auth: AntigravityAuthConfig): string {
  const gcp = {
    ...(auth.gcpProject ? { project: auth.gcpProject } : {}),
    ...(auth.gcpLocation ? { location: auth.gcpLocation } : {}),
  };
  return `${encodeProfileSettings({
    auth: { type: auth.authMethod },
    ...(Object.keys(gcp).length > 0 ? { gcp } : {}),
  })}\n`;
}

export interface AntigravityAuthorizationUrl {
  readonly authorizationUrl: string;
  readonly redirectUri: string;
  readonly state: string;
}

function authSupportError(detail: string, cause?: unknown) {
  return new AcpErrors.AcpTransportError({ detail, cause });
}

const AntigravityHelperResourceCode = Schema.Literals(["EAGAIN", "EMFILE", "ENFILE", "ENOMEM"]);
const isHelperResourceFailure = Schema.is(Schema.Struct({ code: AntigravityHelperResourceCode }));

export const ANTIGRAVITY_HELPER_RESOURCE_MESSAGE =
  "Antigravity's helper process could not start because system resources are temporarily unavailable. Try again shortly.";

/** The OS had no process, file or memory capacity to launch the browser helper. */
export class AntigravityHelperResourceError extends Schema.TaggedError<AntigravityHelperResourceError>()(
  "AntigravityHelperResourceError",
  { code: AntigravityHelperResourceCode, cause: Schema.Defect() },
) {
  override get message(): string {
    return ANTIGRAVITY_HELPER_RESOURCE_MESSAGE;
  }
}

// The 1.5 CLI answers `authenticate` with this internal error when it has no sign-in and no display.
const NATIVE_CLI_NO_BROWSER_PREFIX = "No browser is available here";

export function isAntigravitySignInRequiredError(error: unknown): boolean {
  return (
    (isAcpRequestError(error) &&
      (error.code === -32000 ||
        (error.code === -32603 && error.errorMessage.startsWith(NATIVE_CLI_NO_BROWSER_PREFIX)))) ||
    (isAcpTransportError(error) && error.detail === ANTIGRAVITY_SIGN_IN_REQUIRED_MESSAGE)
  );
}

interface AntigravityInstanceDirectories {
  readonly profile: string;
  /** Per-process temp folders from earlier releases; the driver only sweeps leftovers here. */
  readonly runtimeTemp: string;
  /** Shell shims of running shared processes. */
  readonly shells: string;
}

/** Hashes the instance ID so case-only differences stay separate on case-insensitive filesystems. */
export const resolveAntigravityInstanceDirectories = Effect.fn(
  "resolveAntigravityInstanceDirectories",
)(function* (stateDir: string, instanceId: ProviderInstanceId) {
  const digest = yield* Digest.Digest;
  const path = yield* Path.Path;
  const key = Hex.encode(yield* digest.digest(Digest.sha256, new TextEncoder().encode(instanceId)));
  return {
    profile: path.join(stateDir, "providers", "antigravity", key),
    runtimeTemp: path.join(stateDir, "antigravity-tmp", key.slice(0, 12)),
    shells: path.join(stateDir, "antigravity-shells"),
  } satisfies AntigravityInstanceDirectories;
});

function quoteBrowserArgument(value: string): string {
  return `'${value.replaceAll("'", `'"'"'`)}'`;
}

function antigravityEnvironment(
  profile: AntigravityProfile,
  baseEnv: NodeJS.ProcessEnv,
  auth: AntigravityAuthConfig,
  targetModel?: string,
  pinAccount?: string,
  relayInstance?: string,
  localGateway?: AntigravityLocalGatewayConfig,
) {
  if (localGateway !== undefined) {
    const environment: NodeJS.ProcessEnv = {};
    for (const [key, value] of Object.entries(baseEnv)) {
      if (!localGatewayRemovedEnvironmentKeys.has(key.toUpperCase())) {
        environment[key] = value;
      }
    }
    return {
      ...environment,
      ...(profile.caBundlePath !== undefined &&
      baseEnv.SSL_CERT_FILE === undefined &&
      baseEnv.SSL_CERT_DIR === undefined
        ? { SSL_CERT_FILE: profile.caBundlePath }
        : {}),
      AGY_LLM_GATEWAY_URL: localGateway.gatewayUrl,
      AGY_LLM_GATEWAY_API_KEY: localGateway.apiKey,
      GEMINI_HOME: profile.geminiHome,
      AGY_ACP_FORCE_FILE_STORAGE: "1",
      AGY_CLI_DISABLE_AUTO_UPDATE: "true",
      BROWSER: profile.browserCommand,
      PYTHONUNBUFFERED: "1",
      ELECTRON_RUN_AS_NODE: "1",
    };
  }
  const environment: NodeJS.ProcessEnv = {};
  for (const [key, value] of Object.entries(baseEnv)) {
    // Windows treats environment keys as case-insensitive. Remove aliases too.
    if (!removedEnvironmentKeys.has(key.toUpperCase())) environment[key] = value;
  }
  const relayConfigured =
    auth.authMethod === "oauth-personal" && hasAntigravityRelayUrl(environment);
  const relayTargetModel = relayConfigured
    ? sanitizeAntigravityRelayTargetModel(targetModel)
    : undefined;
  const relayPinAccount = relayConfigured
    ? sanitizeAntigravityRelayPinAccount(pinAccount)
    : undefined;
  const safeRelayInstance = relayConfigured
    ? sanitizeAntigravityRelayInstance(relayInstance)
    : undefined;
  if (relayTargetModel !== undefined || relayPinAccount !== undefined) {
    for (const [key, value] of Object.entries(environment)) {
      if (
        typeof value === "string" &&
        ANTIGRAVITY_RELAY_URL_ENV_KEYS.includes(
          key.toUpperCase() as (typeof ANTIGRAVITY_RELAY_URL_ENV_KEYS)[number],
        )
      ) {
        environment[key] = rewriteAntigravityRelayUrl(value, {
          ...(relayTargetModel === undefined ? {} : { targetModel: relayTargetModel }),
          ...(relayPinAccount === undefined ? {} : { pinAccount: relayPinAccount }),
        });
      }
    }
  }
  // Put the GCP pair in settings.json because GOOGLE_API_KEY takes precedence in the environment.
  const credential =
    auth.authMethod === "gemini-api-key" && auth.apiKey
      ? { GEMINI_API_KEY: auth.apiKey }
      : auth.authMethod === "agent-platform" && auth.apiKey
        ? { GOOGLE_API_KEY: auth.apiKey }
        : auth.authMethod === "agent-platform" && auth.googleApplicationCredentials
          ? { GOOGLE_APPLICATION_CREDENTIALS: auth.googleApplicationCredentials }
          : {};
  return {
    ...environment,
    ...credential,
    ...(profile.caBundlePath !== undefined &&
    baseEnv.SSL_CERT_FILE === undefined &&
    baseEnv.SSL_CERT_DIR === undefined
      ? { SSL_CERT_FILE: profile.caBundlePath }
      : {}),
    // The 1.5 CLI ignores AGY_ACP_FORCE_FILE_STORAGE and keeps Google sign-ins in one OS keyring
    // entry for every profile; 1.5.30+ also refuses `--login` while a terminal session is active.
    // Forced file storage keeps sign-in, chat and logout in the profile; older 1.5 needs SSH_CONNECTION.
    ...(auth.authMethod === "oauth-personal"
      ? {
          SSH_CONNECTION: baseEnv.SSH_CONNECTION || "127.0.0.1 0 127.0.0.1 0",
          AGY_CLI_FORCE_FILE_TOKEN_STORAGE: "1",
          ...(safeRelayInstance === undefined
            ? {}
            : { [ANTIGRAVITY_RELAY_INSTANCE_ENV]: safeRelayInstance }),
          ...(relayTargetModel === undefined
            ? {}
            : { [ANTIGRAVITY_RELAY_TARGET_MODEL_ENV]: relayTargetModel }),
          ...(relayPinAccount === undefined
            ? {}
            : {
                [ANTIGRAVITY_RELAY_PIN_ACCOUNT_ENV]: relayPinAccount,
                [ANTIGRAVITY_RELAY_PREFERRED_ACCOUNT_ENV]: relayPinAccount,
              }),
        }
      : {}),
    GEMINI_HOME: profile.geminiHome,
    AGY_ACP_FORCE_FILE_STORAGE: "1",
    // agy's troubleshooting docs specify "true"; the interactive CLI keeps self-updating with "1".
    AGY_CLI_DISABLE_AUTO_UPDATE: "true",
    BROWSER: profile.browserCommand,
    PYTHONUNBUFFERED: "1",
    ELECTRON_RUN_AS_NODE: "1",
  };
}

/**
 * Separates what belongs to one thread, which a process that serves several must not carry. That is
 * every T3 Code variable the thread adds: one left in would also keep each thread from sharing.
 */
export const splitSessionEnvironment = (
  environment: NodeJS.ProcessEnv,
  instanceEnvironment: NodeJS.ProcessEnv,
) => {
  const session: Record<string, string> = {};
  const process: NodeJS.ProcessEnv = {};
  for (const [name, value] of Object.entries(environment)) {
    if (/^T3(?:CODE)?_/.test(name) && value !== instanceEnvironment[name]) {
      if (value !== undefined) session[name] = value;
    } else process[name] = value;
  }
  return { session, process };
};

/** Bundled Python may look for certificates at paths absent on this Linux distribution. */
export const resolveAntigravityCaBundle = Effect.fn("resolveAntigravityCaBundle")(function* (
  platform: NodeJS.Platform,
  baseEnv: NodeJS.ProcessEnv,
) {
  if (platform !== "linux") return undefined;
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  // Relative paths would resolve differently when the agent runs in the project directory.
  for (const candidate of [
    baseEnv.NIX_SSL_CERT_FILE,
    "/etc/ssl/certs/ca-bundle.crt",
    "/etc/ssl/certs/ca-certificates.crt",
    "/etc/pki/tls/certs/ca-bundle.crt",
    "/etc/ssl/cert.pem",
  ]) {
    if (
      candidate &&
      path.isAbsolute(candidate) &&
      (yield* fs.exists(candidate).pipe(Effect.orElseSucceed(() => false)))
    ) {
      return candidate;
    }
  }
  return undefined;
});

/**
 * A mise shim finds its config and installs under HOME, so a moved HOME makes it exit with
 * "not a valid shim" before agy runs. Keep them at the user's real home; Windows mise uses LOCALAPPDATA.
 */
function miseDirectories(platform: NodeJS.Platform, baseEnv: NodeJS.ProcessEnv) {
  const realHome = baseEnv.HOME;
  if (platform === "win32" || !realHome) return {};
  return {
    MISE_CONFIG_DIR:
      baseEnv.MISE_CONFIG_DIR || `${baseEnv.XDG_CONFIG_HOME || `${realHome}/.config`}/mise`,
    MISE_DATA_DIR:
      baseEnv.MISE_DATA_DIR || `${baseEnv.XDG_DATA_HOME || `${realHome}/.local/share`}/mise`,
  };
}

/**
 * `agy usage` ignores GEMINI_HOME and reads its sign-in under `$HOME/.gemini`, so `home` points it
 * at a private copy of the instance's token with file token storage forced.
 */
export function antigravityUsageEnvironment(
  platform: NodeJS.Platform,
  baseEnv: NodeJS.ProcessEnv,
  home: string,
  caBundlePath: string | undefined,
) {
  const environment: NodeJS.ProcessEnv = {};
  for (const [key, value] of Object.entries(baseEnv)) {
    if (!removedEnvironmentKeys.has(key.toUpperCase())) environment[key] = value;
  }
  return {
    ...environment,
    ...(caBundlePath !== undefined &&
    baseEnv.SSL_CERT_FILE === undefined &&
    baseEnv.SSL_CERT_DIR === undefined
      ? { SSL_CERT_FILE: caBundlePath }
      : {}),
    ...miseDirectories(platform, baseEnv),
    HOME: home,
    USERPROFILE: home,
    AGY_CLI_FORCE_FILE_TOKEN_STORAGE: "1",
    // Keep the older storage hint for runtimes that predate AGY_CLI_FORCE_FILE_TOKEN_STORAGE.
    SSH_CONNECTION: baseEnv.SSH_CONNECTION || "127.0.0.1 0 127.0.0.1 0",
    AGY_ACP_FORCE_FILE_STORAGE: "1",
    AGY_CLI_DISABLE_AUTO_UPDATE: "true",
  };
}

class AntigravitySkillLinkError extends Schema.TaggedError<AntigravitySkillLinkError>()(
  "AntigravitySkillLinkError",
  { link: Schema.String, cause: Schema.Defect() },
) {
  override get message(): string {
    return `Could not link Antigravity user configuration at ${this.link}.`;
  }
}

const antigravityUserConfigFiles = [
  ["AGENTS.md"],
  ["GEMINI.md"],
  ["config", "AGENTS.md"],
  ["config", "GEMINI.md"],
  ["config", "mcp_config.json"],
] as const;

const RuleCopiesJson = Schema.fromJsonString(Schema.Record(Schema.String, Schema.String));
const decodeRuleCopies = Schema.decodeUnknownOption(RuleCopiesJson);
const encodeRuleCopies = Schema.encodeSync(RuleCopiesJson);

const isSymlink = (fs: FileSystem.FileSystem, filePath: string) =>
  fs.readLink(filePath).pipe(
    Effect.as(true),
    Effect.orElseSucceed(() => false),
  );

const ProfileSkillsConfigPath = Schema.Struct({ path: Schema.String });
const ProfileSkillsConfigJson = Schema.fromJsonString(
  Schema.Struct({
    inherits: Schema.optional(Schema.Array(ProfileSkillsConfigPath)),
    entries: Schema.optional(Schema.Array(ProfileSkillsConfigPath)),
  }),
);
const decodeProfileSkillsConfig = Schema.decodeUnknownOption(ProfileSkillsConfigJson);
const encodeProfileSkillsConfig = Schema.encodeSync(ProfileSkillsConfigJson);

/**
 * agy counts each skill's configured path against its skill-list budget, so linking ~/.gemini's
 * skill folders under the long profile path evicts skills. agy also denies reads through links
 * that leave --gemini-dir. Referencing the global paths in skills.json avoids both problems.
 */
const syncAntigravityUserSkillsConfig = Effect.fn("syncAntigravityUserSkillsConfig")(
  function* (input: {
    readonly profileDirectory: string;
    readonly userHome: string;
  }): Effect.fn.Return<
    "synced" | "profile-owned" | "failed",
    never,
    FileSystem.FileSystem | Path.Path
  > {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const userGemini = path.join(input.userHome, ".gemini");
    const userSkillDirectories = antigravityUserSkillDirectories(path, userGemini);
    const userSkillsJson = path.join(userGemini, "config", "skills.json");
    const profileSkillsJson = path.join(input.profileDirectory, "config", "skills.json");
    const isType = (target: string, type: FileSystem.File.Type) =>
      fs.stat(target).pipe(
        Effect.map((info) => info.type === type),
        Effect.orElseSucceed(() => false),
      );

    return yield* Effect.gen(function* () {
      if (yield* isSymlink(fs, path.dirname(profileSkillsJson))) return "profile-owned" as const;
      const entries: Array<{ readonly path: string }> = [];
      for (const directory of userSkillDirectories) {
        if (yield* isType(directory, "Directory")) entries.push({ path: directory });
      }
      const inherits = (yield* isType(userSkillsJson, "File")) ? [{ path: userSkillsJson }] : [];
      const desired =
        entries.length === 0 && inherits.length === 0
          ? undefined
          : `${encodeProfileSkillsConfig({
              ...(inherits.length > 0 ? { inherits } : {}),
              ...(entries.length > 0 ? { entries } : {}),
            })}\n`;

      // Earlier versions linked (POSIX) or copied (Windows) ~/.gemini/config/skills.json here.
      const linkTarget = yield* fs.readLink(profileSkillsJson).pipe(
        Effect.map((target): string | undefined => target),
        Effect.orElseSucceed(() => undefined),
      );
      const isLegacyLink =
        linkTarget !== undefined &&
        path.resolve(path.dirname(profileSkillsJson), linkTarget) === path.resolve(userSkillsJson);
      if (linkTarget !== undefined && !isLegacyLink) return "profile-owned" as const;
      const current = isLegacyLink
        ? undefined
        : yield* fs.readFileString(profileSkillsJson).pipe(
            Effect.map((text): string | undefined => text),
            Effect.catchReason("PlatformError", "NotFound", () => Effect.undefined),
          );
      if (current !== undefined && current !== "" && current !== desired) {
        const legacyCopy = yield* fs
          .readFileString(path.join(input.profileDirectory, ".t3-rule-copies.json"))
          .pipe(
            Effect.map(
              (text) => Option.getOrUndefined(decodeRuleCopies(text))?.["config/skills.json"],
            ),
            Effect.orElseSucceed(() => undefined),
          );
        const references = Option.getOrUndefined(decodeProfileSkillsConfig(current));
        const hasInherits =
          references?.inherits !== undefined &&
          references.inherits.length === 1 &&
          references.inherits[0]?.path === userSkillsJson;
        const entryPaths = references?.entries?.map((entry) => entry.path);
        // Entries must be our global roots in our order, with no extras or duplicates.
        const hasEntries =
          entryPaths !== undefined &&
          entryPaths.length > 0 &&
          entryPaths.join("\0") ===
            userSkillDirectories.filter((directory) => entryPaths.includes(directory)).join("\0");
        // Decoding drops unknown keys such as include_only, so only an exact re-encode is ours.
        const isGenerated =
          references !== undefined &&
          `${encodeProfileSkillsConfig(references)}\n` === current &&
          (references.inherits === undefined || hasInherits) &&
          (references.entries === undefined || hasEntries) &&
          (hasInherits || hasEntries);
        if (!isGenerated && current !== legacyCopy) return "profile-owned" as const;
      }

      if (desired === undefined) {
        if (isLegacyLink || current !== undefined) {
          yield* fs
            .remove(profileSkillsJson)
            .pipe(Effect.catchReason("PlatformError", "NotFound", () => Effect.void));
        }
      } else if (isLegacyLink) {
        // writeFileStringAtomically follows symlinks; rename directly to replace the link atomically.
        yield* Effect.scoped(
          Effect.gen(function* () {
            const tempPath = yield* fs.makeTempFileScoped({
              directory: path.dirname(profileSkillsJson),
              prefix: "t3-skills-",
            });
            yield* fs.writeFileString(tempPath, desired);
            yield* fs.rename(tempPath, profileSkillsJson);
          }),
        );
      } else if (current !== desired) {
        yield* writeFileStringAtomically({ filePath: profileSkillsJson, contents: desired });
      }
      return "synced" as const;
    }).pipe(
      Effect.catch((error) =>
        Effect.logWarning("Antigravity user skills are not referenced from the profile.", {
          profileSkillsJson,
          error,
        }).pipe(Effect.as("failed" as const)),
      ),
    );
  },
);

/** Private GEMINI_HOME isolates credentials and hooks; link global rules, MCP servers and, as a fallback, skills from the real ~/.gemini. */
const linkAntigravityUserConfig = Effect.fn("linkAntigravityUserConfig")(function* (input: {
  readonly profileDirectory: string;
  readonly userHome: string;
  readonly platform: NodeJS.Platform;
  readonly linkSkillDirectories: boolean;
}): Effect.fn.Return<void, never, FileSystem.FileSystem | Path.Path> {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const userGemini = path.join(input.userHome, ".gemini");
  const links = antigravityUserSkillDirectories(path, input.profileDirectory);
  const targets = antigravityUserSkillDirectories(path, userGemini);
  const directoryType = input.platform === "win32" ? "junction" : "dir";
  for (const [link, target, type] of [
    [links[0], targets[0], directoryType],
    [links[1], targets[1], directoryType],
    [
      path.join(input.profileDirectory, "config", "rules"),
      path.join(userGemini, "config", "rules"),
      directoryType,
    ],
    // File symlinks need elevation or Developer Mode on Windows, so config files are copied there.
    ...(input.platform === "win32"
      ? []
      : antigravityUserConfigFiles.map(
          (segments) =>
            [
              path.join(input.profileDirectory, ...segments),
              path.join(userGemini, ...segments),
              "file",
            ] as const,
        )),
  ] as const) {
    yield* Effect.gen(function* () {
      const parentDir = path.dirname(link);
      if (parentDir !== input.profileDirectory && (yield* isSymlink(fs, parentDir))) return;
      const retireSkillLink =
        !input.linkSkillDirectories && (link === links[0] || link === links[1]);
      if (retireSkillLink || !(yield* fs.exists(target))) {
        // We create absolute links. Normalizing a custom link can collapse ".." across a symlink.
        const previous = yield* fs.readLink(link).pipe(Effect.option);
        if (Option.isSome(previous) && previous.value === target) yield* fs.remove(link);
        return;
      }
      const existing = yield* fs.readLink(link).pipe(
        Effect.catchReason("PlatformError", "NotFound", () => Effect.undefined),
        // An empty folder or file is the harness's placeholder from a launch without the link
        // (the CLI writes a 0-byte mcp_config.json). rmdir refuses a non-empty folder.
        Effect.catch((error) =>
          Effect.tryPromise({
            try: async () => {
              const info = await NodeFSP.lstat(link);
              if (info.isFile() && info.size === 0) return NodeFSP.unlink(link);
              return NodeFSP.rmdir(link);
            },
            catch: (cause) => new AntigravitySkillLinkError({ link, cause }),
          }).pipe(
            Effect.as(undefined),
            Effect.mapError(() => error),
          ),
        ),
      );
      if (existing !== undefined) return;
      yield* fs.makeDirectory(parentDir, { recursive: true });
      yield* Effect.tryPromise({
        try: () => NodeFSP.symlink(target, link, type),
        catch: (cause) => new AntigravitySkillLinkError({ link, cause }),
      });
    }).pipe(
      Effect.catch((error) =>
        Effect.logWarning("Antigravity user configuration is not linked into the profile.", {
          link,
          target,
          error,
        }),
      ),
    );
  }
});

const isPlainRecord = (value: unknown): value is Record<string, unknown> =>
  typeof value === "object" && value !== null && !Array.isArray(value);

function formatSandboxReadRule(directory: string): string | undefined {
  if (directory.length === 0 || directory === "/" || /[)\r\n\0]/.test(directory)) {
    return undefined;
  }
  return `read_file(${directory})`;
}

/**
 * Antigravity's Linux sandbox mounts only classic FHS paths, so NixOS shells fail before bash
 * starts unless the Nix store, system profile, and active T3 dev-shell scripts are mounted
 * read-only via the default ACP project's permission grants.
 */
const syncAntigravitySandboxProjectConfig = Effect.fn("syncAntigravitySandboxProjectConfig")(
  function* (input: {
    readonly profileDirectory: string;
    readonly platform: NodeJS.Platform;
    readonly extraReadOnlyPaths?: ReadonlyArray<string>;
  }): Effect.fn.Return<void, never, FileSystem.FileSystem | Path.Path> {
    if (input.platform === "win32") return;
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const exists = (candidate: string) =>
      fs.exists(candidate).pipe(Effect.orElseSucceed(() => false));

    const readOnlyDirs = new Set<string>();
    if (yield* exists(NIX_SANDBOX_STORE_PATH)) {
      readOnlyDirs.add(NIX_SANDBOX_STORE_PATH);
      for (const candidate of NIX_SANDBOX_EXTRA_PATHS) {
        if (yield* exists(candidate)) {
          readOnlyDirs.add(candidate);
        }
      }
    }
    for (const candidate of input.extraReadOnlyPaths ?? []) {
      if (candidate.length === 0 || !path.isAbsolute(candidate)) continue;
      if (!(yield* exists(candidate))) continue;
      const normalized = path.resolve(candidate);
      if (normalized !== "/") {
        readOnlyDirs.add(normalized);
      }
    }

    const requiredRules = [...readOnlyDirs]
      .map(formatSandboxReadRule)
      .filter((rule): rule is string => rule !== undefined);
    if (requiredRules.length === 0) return;

    const configDir = path.join(input.profileDirectory, "config");
    const projectsDir = path.join(configDir, "projects");
    const projectConfigPath = path.join(projectsDir, `${ANTIGRAVITY_DEFAULT_PROJECT_ID}.json`);

    yield* Effect.gen(function* () {
      if (
        (yield* isSymlink(fs, configDir)) ||
        (yield* isSymlink(fs, projectsDir)) ||
        (yield* isSymlink(fs, projectConfigPath))
      ) {
        return;
      }

      const existingText = yield* fs
        .readFileString(projectConfigPath)
        .pipe(Effect.catchReason("PlatformError", "NotFound", () => Effect.undefined));
      let root: Record<string, unknown> = {};
      if (existingText !== undefined && existingText.trim().length > 0) {
        const parsed = decodeUnknownJson(existingText);
        if (Option.isNone(parsed) || !isPlainRecord(parsed.value)) {
          yield* Effect.logWarning(
            "Skipping Antigravity sandbox project config update because the existing file is not a JSON object.",
            { projectConfigPath },
          );
          return;
        }
        root = { ...parsed.value };
      }

      const rawGrants = isPlainRecord(root.permissionGrants)
        ? root.permissionGrants
        : isPlainRecord(root.permission_grants)
          ? root.permission_grants
          : {};
      const hadSnakeGrants =
        root.permissionGrants === undefined && isPlainRecord(root.permission_grants);
      const nextGrants: Record<string, unknown> = { ...rawGrants };
      const rawInner = isPlainRecord(nextGrants.permissionGrants)
        ? nextGrants.permissionGrants
        : isPlainRecord(nextGrants.permission_grants)
          ? nextGrants.permission_grants
          : {};
      const hadSnakeInner =
        nextGrants.permissionGrants === undefined && isPlainRecord(nextGrants.permission_grants);
      const nextInner: Record<string, unknown> = { ...rawInner };
      const existingAllow = Array.isArray(nextInner.allow)
        ? nextInner.allow.filter((entry): entry is string => typeof entry === "string")
        : [];
      const mergedAllow = [...existingAllow];
      for (const rule of requiredRules) {
        if (!mergedAllow.includes(rule)) {
          mergedAllow.push(rule);
        }
      }

      const hasId = typeof root.id === "string" && root.id.length > 0;
      const hasV2 = nextGrants.v2Migrated === true || nextGrants.v2_migrated === true;
      const hadSnakeV2 =
        nextGrants.v2Migrated === undefined && nextGrants.v2_migrated !== undefined;
      if (
        existingText !== undefined &&
        hasId &&
        hasV2 &&
        !hadSnakeGrants &&
        !hadSnakeInner &&
        !hadSnakeV2 &&
        mergedAllow.length === existingAllow.length
      ) {
        return;
      }

      if (hadSnakeGrants) delete root.permission_grants;
      if (hadSnakeInner) delete nextGrants.permission_grants;
      if (hadSnakeV2) delete nextGrants.v2_migrated;

      const next: Record<string, unknown> = {
        ...root,
        id: hasId ? root.id : ANTIGRAVITY_DEFAULT_PROJECT_ID,
        permissionGrants: {
          ...nextGrants,
          permissionGrants: {
            ...nextInner,
            allow: mergedAllow,
          },
          v2Migrated: true,
        },
      };

      yield* fs.makeDirectory(path.dirname(projectConfigPath), { recursive: true, mode: 0o700 });
      yield* writeFileStringAtomically({
        filePath: projectConfigPath,
        contents: `${encodeUnknownJson(next)}\n`,
      }).pipe(Effect.provideService(HostProcess.Platform, input.platform));
    }).pipe(
      Effect.catch((error) =>
        Effect.logWarning("Antigravity sandbox project configuration could not be updated.", {
          projectConfigPath,
          error,
        }),
      ),
    );
  },
);

/** Copies refresh each launch; the recorded copy keeps edited files untouched, and clears the retired skills.json record once handled. */
const copyAntigravityUserConfigFiles = Effect.fn("copyAntigravityUserConfigFiles")(
  function* (input: {
    readonly profileDirectory: string;
    readonly userHome: string;
    readonly clearLegacySkillsCopy: boolean;
  }): Effect.fn.Return<void, never, FileSystem.FileSystem | Path.Path> {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const manifestPath = path.join(input.profileDirectory, ".t3-rule-copies.json");
    const readOptional = (file: string) =>
      fs.readFileString(file).pipe(Effect.orElseSucceed((): string | undefined => undefined));
    const manifestText = yield* readOptional(manifestPath);
    const copies: Record<string, string> = {
      ...Option.getOrElse(decodeRuleCopies(manifestText), () => ({})),
    };
    if (input.clearLegacySkillsCopy) delete copies["config/skills.json"];
    for (const segments of antigravityUserConfigFiles) {
      const key = segments.join("/");
      const link = path.join(input.profileDirectory, ...segments);
      const target = path.join(input.userHome, ".gemini", ...segments);
      yield* Effect.gen(function* () {
        const parentDir = path.dirname(link);
        if (
          (parentDir !== input.profileDirectory && (yield* isSymlink(fs, parentDir))) ||
          (yield* isSymlink(fs, link))
        ) {
          delete copies[key];
          return;
        }
        const current = yield* readOptional(link);
        if (current !== undefined && current !== "" && current !== copies[key]) {
          delete copies[key];
          return;
        }
        const source = yield* readOptional(target);
        if (source === undefined) {
          if (current !== undefined) yield* fs.remove(link);
          delete copies[key];
          return;
        }
        yield* fs.makeDirectory(parentDir, { recursive: true });
        yield* fs.writeFileString(link, source);
        copies[key] = source;
      }).pipe(
        Effect.catch((error) =>
          Effect.logWarning("Antigravity user configuration is not copied into the profile.", {
            link,
            target,
            error,
          }),
        ),
      );
    }
    yield* fs
      .writeFileString(manifestPath, encodeRuleCopies(copies))
      .pipe(
        Effect.catch((error) =>
          Effect.logWarning("Antigravity rule copy record could not be written.", { error }),
        ),
      );
  },
);

export const prepareAntigravityProfile = Effect.fn("prepareAntigravityProfile")(function* (input: {
  readonly profileDirectory: string;
  readonly baseEnv?: NodeJS.ProcessEnv;
  readonly runtimeExecutablePath?: string;
  readonly platform?: NodeJS.Platform;
  readonly auth?: AntigravityAuthConfig;
  readonly userHome?: string;
  readonly sandboxReadOnlyPaths?: ReadonlyArray<string>;
}) {
  const auth = input.auth ?? ANTIGRAVITY_PERSONAL_AUTH;
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const platform = input.platform ?? (yield* HostProcess.Platform);
  const userHome =
    input.userHome ??
    resolveAntigravityUserHome(
      platform,
      input.baseEnv ?? process.env,
      yield* HostProcess.HomeDirectory,
    );
  const runtimeExecutablePath =
    input.runtimeExecutablePath ??
    (yield* resolveNodeExecutable("Antigravity sign-in", input.baseEnv).pipe(
      Effect.mapError(
        (cause) =>
          new AcpErrors.AcpTransportError({
            detail: nodeRuntimeUnavailableMessage("Antigravity sign-in"),
            cause,
          }),
      ),
    ));
  const helperExecutable =
    platform === "win32" ? runtimeExecutablePath.replaceAll("\\", "/") : runtimeExecutablePath;
  const browserArguments = [helperExecutable, "-e", browserHelperSource, "--", "%s"];
  const browserCommand = browserArguments.map(quoteBrowserArgument).join(" ");
  if (
    browserCommand.includes(platform === "win32" ? ";" : ":") ||
    helperExecutable.includes("\r") ||
    helperExecutable.includes("\n") ||
    helperExecutable.includes("\0") ||
    helperExecutable.includes("%s")
  ) {
    return yield* authSupportError(
      "The T3 runtime path cannot be used to suppress Antigravity browser launches.",
    );
  }

  const geminiHome = path.resolve(input.profileDirectory);
  const acpDirectory = path.join(geminiHome, "antigravity-acp");
  const caBundlePath = yield* resolveAntigravityCaBundle(platform, input.baseEnv ?? process.env);
  const profile: AntigravityProfile = {
    platform,
    geminiHome,
    acpDirectory,
    tokenPath: path.join(acpDirectory, "acp_token.json"),
    browserCommand,
    ...(caBundlePath === undefined ? {} : { caBundlePath }),
  };
  const environment = antigravityEnvironment(profile, input.baseEnv ?? process.env, auth);
  yield* Effect.gen(function* () {
    const child = yield* spawner
      .spawn(
        ChildProcess.make(
          helperExecutable,
          ["-e", browserHelperSource, "--", browserPreflightUrl],
          { env: environment, extendEnv: false, shell: false },
        ),
      )
      .pipe(
        Effect.mapError((cause) => {
          if (!isHelperResourceFailure(cause.cause)) return cause;
          return authSupportError(
            ANTIGRAVITY_HELPER_RESOURCE_MESSAGE,
            new AntigravityHelperResourceError({ code: cause.cause.code, cause }),
          );
        }),
      );
    const [stdout, stderr, exitCode] = yield* Effect.all(
      [
        collectUint8StreamText({ stream: child.stdout, maxBytes: 4_096 }),
        collectUint8StreamText({ stream: child.stderr, maxBytes: 4_096 }),
        child.exitCode,
      ],
      { concurrency: "unbounded" },
    );
    if (
      Number(exitCode) !== 0 ||
      stdout.bytes !== 0 ||
      stdout.truncated ||
      stderr.truncated ||
      stderr.text !== `${ANTIGRAVITY_AUTH_BROWSER_MARKER}"${browserPreflightUrl}"\n`
    ) {
      return yield* authSupportError("Antigravity browser suppression could not be verified.");
    }
  }).pipe(
    Effect.scoped,
    Effect.timeoutOrElse({
      duration: "30 seconds",
      orElse: () =>
        Effect.fail(authSupportError("Antigravity browser suppression verification timed out.")),
    }),
    Effect.mapError((error) =>
      error._tag === "AcpTransportError"
        ? error
        : authSupportError("Antigravity browser suppression could not be verified.", error),
    ),
  );

  for (const directory of [geminiHome, acpDirectory]) {
    yield* fs
      .makeDirectory(directory, { recursive: true, mode: 0o700 })
      .pipe(
        Effect.mapError(() =>
          authSupportError("The Antigravity profile directory could not be created."),
        ),
      );
    if (platform !== "win32") {
      yield* fs
        .chmod(directory, 0o700)
        .pipe(
          Effect.mapError(() =>
            authSupportError("The Antigravity profile directory permissions could not be set."),
          ),
        );
    }
  }
  yield* fs
    .writeFileString(path.join(acpDirectory, "settings.json"), antigravityProfileSettings(auth))
    .pipe(
      Effect.mapError(() =>
        authSupportError("The Antigravity profile settings could not be written."),
      ),
    );
  const skillsSync = yield* syncAntigravityUserSkillsConfig({
    profileDirectory: geminiHome,
    userHome,
  });
  yield* linkAntigravityUserConfig({
    profileDirectory: geminiHome,
    userHome,
    platform,
    linkSkillDirectories: skillsSync !== "synced",
  });
  yield* syncAntigravitySandboxProjectConfig({
    profileDirectory: geminiHome,
    platform,
    ...(input.sandboxReadOnlyPaths !== undefined
      ? { extraReadOnlyPaths: input.sandboxReadOnlyPaths }
      : {}),
  });
  if (platform === "win32") {
    yield* copyAntigravityUserConfigFiles({
      profileDirectory: geminiHome,
      userHome,
      clearLegacySkillsCopy: skillsSync !== "failed",
    });
  }
  return profile;
});

export function buildAntigravityAcpSpawnInput(input: {
  readonly installation: { readonly executablePath: string };
  readonly profile: AntigravityProfile;
  readonly cwd: string;
  readonly baseEnv?: NodeJS.ProcessEnv;
  readonly auth?: AntigravityAuthConfig;
  readonly logFile?: string | undefined;
  readonly targetModel?: string | undefined;
  readonly pinAccount?: string | undefined;
  readonly relayInstance?: string | undefined;
  readonly localGateway?: AntigravityLocalGatewayConfig | undefined;
}): AcpSessionRuntime.AcpSpawnInput {
  return {
    command: input.installation.executablePath,
    args: [
      "acp",
      "--gemini-dir",
      input.profile.geminiHome,
      "--app-data-dir",
      // The CLI joins this beneath gemini-dir, including when the value is absolute.
      "antigravity-acp",
      ...(input.logFile === undefined ? [] : ["--log-file", input.logFile]),
    ],
    cwd: input.cwd,
    env: antigravityEnvironment(
      input.profile,
      input.baseEnv ?? process.env,
      input.auth ?? ANTIGRAVITY_PERSONAL_AUTH,
      input.localGateway === undefined ? input.targetModel : undefined,
      input.localGateway === undefined ? input.pinAccount : undefined,
      input.localGateway === undefined ? input.relayInstance : undefined,
      input.localGateway,
    ),
    extendEnv: false,
  };
}

/** Where `agy acp --login` sends Google; the page shows a code the user pastes back. */
const ANTIGRAVITY_CODE_REDIRECT_URI = "https://antigravity.google/oauth-callback";

export const parseAntigravityAuthorizationUrl = Effect.fn("parseAntigravityAuthorizationUrl")(
  function* (
    authorizationUrl: string,
    kind: "loopback" | "code" = "loopback",
  ): Effect.fn.Return<AntigravityAuthorizationUrl, AcpErrors.AcpError> {
    const invalidUrl = () =>
      authSupportError("Antigravity returned an invalid Google sign-in URL.");
    if (authorizationUrl.length > maxAuthorizationUrlLength || /\s/.test(authorizationUrl)) {
      return yield* invalidUrl();
    }
    const url = yield* decodeUrl(authorizationUrl).pipe(Effect.mapError(invalidUrl));
    const state = url.searchParams.get("state");
    const redirectUri = url.searchParams.get("redirect_uri");
    if (
      url.origin !== "https://accounts.google.com" ||
      url.pathname !== (kind === "loopback" ? "/o/oauth2/v2/auth" : "/o/oauth2/auth") ||
      url.username !== "" ||
      url.password !== "" ||
      url.hash !== "" ||
      url.searchParams.getAll("state").length !== 1 ||
      url.searchParams.getAll("redirect_uri").length !== 1 ||
      url.searchParams.getAll("response_type").length !== 1 ||
      url.searchParams.get("response_type") !== "code" ||
      state === null ||
      state.length === 0 ||
      state.length > 512 ||
      /\s/.test(state) ||
      redirectUri === null ||
      (kind === "loopback"
        ? !/^http:\/\/127\.0\.0\.1:[1-9][0-9]{0,4}\/$/.test(redirectUri)
        : redirectUri !== ANTIGRAVITY_CODE_REDIRECT_URI)
    ) {
      return yield* invalidUrl();
    }
    if (kind === "code") return { authorizationUrl, redirectUri, state };
    const redirect = yield* decodeUrl(redirectUri).pipe(Effect.mapError(invalidUrl));
    if (Number(redirect.port) < 1_024) return yield* invalidUrl();
    return { authorizationUrl, redirectUri, state };
  },
);

/**
 * What `agy acp --login` reads after its link: the code the Antigravity page shows, or that page's
 * URL, which must answer this sign-in. Undefined for anything else, including any line break.
 */
export function antigravityLoginResponse(
  pending: AntigravityAuthorizationUrl,
  response: string,
): string | undefined {
  const value = response.trim();
  if (/^[\w./~-]{1,2048}$/.test(value)) return value;
  if (value.length > maxAuthorizationUrlLength || /\s/.test(value)) return undefined;
  const url = URL.parse(value);
  if (
    url === null ||
    `${url.origin}${url.pathname}` !== pending.redirectUri ||
    url.username !== "" ||
    url.password !== "" ||
    url.searchParams.getAll("state").length !== 1 ||
    url.searchParams.get("state") !== pending.state ||
    url.searchParams.getAll("code").length !== 1 ||
    !url.searchParams.get("code")
  ) {
    return undefined;
  }
  return value;
}

export function makeAntigravityStdoutTransform(
  input: {
    readonly onAuthorizationUrl?: (
      authorizationUrl: string,
    ) => Effect.Effect<void, AcpErrors.AcpError>;
  } = {},
) {
  // Untraced: this runs for every stdout protocol line.
  const handleLine = Effect.fnUntraced(function* (line: Uint8Array) {
    if (!authPrefixBytes.every((byte, index) => line[index] === byte)) return [line];
    const message = new TextDecoder().decode(line).replace(/\r?\n$/, "");
    const request = yield* parseAntigravityAuthorizationUrl(
      message.slice(ANTIGRAVITY_AUTH_STDOUT_PREFIX.length),
    );
    if (!input.onAuthorizationUrl) {
      return yield* authSupportError(ANTIGRAVITY_SIGN_IN_REQUIRED_MESSAGE);
    }
    yield* input.onAuthorizationUrl(request.authorizationUrl);
    return [];
  });

  return (
    stdout: ChildProcessSpawner.ChildProcessHandle["stdout"],
  ): Stream.Stream<Uint8Array, PlatformError.PlatformError | AcpErrors.AcpError> =>
    Stream.suspend(() => {
      let pending: Uint8Array[] = [];
      let pendingBytes = 0;
      const finishLine = () => {
        const line = Buffer.concat(pending, pendingBytes);
        pending = [];
        pendingBytes = 0;
        return line;
      };
      return stdout.pipe(
        Stream.mapEffect(
          // Untraced: this runs for every stdout chunk.
          Effect.fnUntraced(function* (chunk: Uint8Array) {
            const lines: Uint8Array[] = [];
            let offset = 0;
            while (offset < chunk.byteLength) {
              const newline = chunk.indexOf(10, offset);
              const end = newline === -1 ? chunk.byteLength : newline + 1;
              const part = chunk.subarray(offset, end);
              if (pendingBytes + part.byteLength > maxStdoutLineBytes) {
                return yield* authSupportError(
                  "Antigravity sent a protocol line that is too large.",
                );
              }
              pending.push(part);
              pendingBytes += part.byteLength;
              if (newline !== -1) lines.push(finishLine());
              offset = end;
            }
            return lines;
          }),
        ),
        Stream.flatMap(Stream.fromIterable),
        Stream.concat(
          Stream.suspend(() => (pendingBytes > 0 ? Stream.succeed(finishLine()) : Stream.empty)),
        ),
        Stream.mapEffect(handleLine),
        Stream.flatMap(Stream.fromIterable),
      );
    });
}

export function makeAntigravityStderrHandler(
  input: {
    readonly onAuthorizationUrl?: (
      authorizationUrl: string,
    ) => Effect.Effect<void, AcpErrors.AcpError>;
  } = {},
) {
  let pending = "";
  // Untraced: this runs for every stderr line.
  const handleLine = Effect.fnUntraced(function* (line: string) {
    const message = line.endsWith("\r") ? line.slice(0, -1) : line;
    if (message.length > maxBrowserHelperLineLength) return;
    const url = message.startsWith(ANTIGRAVITY_AUTH_STDOUT_PREFIX)
      ? Effect.succeed(message.slice(ANTIGRAVITY_AUTH_STDOUT_PREFIX.length))
      : message.startsWith(ANTIGRAVITY_AUTH_BROWSER_MARKER)
        ? decodeBrowserHelperUrl(message.slice(ANTIGRAVITY_AUTH_BROWSER_MARKER.length))
        : undefined;
    if (url === undefined) return;
    yield* url.pipe(
      Effect.flatMap(parseAntigravityAuthorizationUrl),
      Effect.matchEffect({
        onFailure: () => Effect.void,
        onSuccess: (request) =>
          input.onAuthorizationUrl
            ? input.onAuthorizationUrl(request.authorizationUrl)
            : Effect.fail(authSupportError(ANTIGRAVITY_SIGN_IN_REQUIRED_MESSAGE)),
      }),
    );
  });

  return Effect.fn("antigravityAuthSupport.handleStderr")(function* (text: string) {
    const lines = `${pending}${text}`.split("\n");
    pending = lines.pop() ?? "";
    if (pending.length > maxBrowserHelperLineLength) pending = "";
    yield* Effect.forEach(lines, handleLine, { discard: true });
  });
}
