import {
  CLIENT_CAPABILITIES_HEADER,
  CLIENT_CAPABILITIES_QUERY_PARAM,
  PROVIDER_ERROR_RECOVERY_CAPABILITY,
  PROXY_LIMIT_RECOVERY_CAPABILITY,
} from "@t3tools/contracts/environment";
import * as Effect from "effect/Effect";
import * as Stream from "effect/Stream";
import * as HttpBody from "effect/http/HttpBody";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import type * as RpcServer from "effect/rpc/RpcServer";

// Legacy clients fail schema decode on `resetAt: null` or `source: "provider_error"`; project
// active provider-error retries to upstream `"backoff"` usage-limit shapes and strip disarmed ones.

export interface WireRecoveryCapabilities {
  readonly proxyLimitRecovery: boolean;
  readonly providerErrorRecovery: boolean;
}

function declaresCapability(
  url: string | URL,
  capability: string,
  headers?: Readonly<Record<string, string | undefined>> | undefined,
): boolean {
  const headerValue = headers?.[CLIENT_CAPABILITIES_HEADER];
  if (
    headerValue !== undefined &&
    headerValue
      .split(",")
      .map((entry) => entry.trim())
      .includes(capability)
  ) {
    return true;
  }
  const parsed = typeof url === "string" ? URL.parse(url, "http://localhost") : url;
  const capabilities = parsed?.searchParams.getAll(CLIENT_CAPABILITIES_QUERY_PARAM) ?? [];
  return capabilities.some((value) =>
    value
      .split(",")
      .map((entry) => entry.trim())
      .includes(capability),
  );
}

export function declaresProxyLimitRecovery(
  url: string | URL,
  headers?: Readonly<Record<string, string | undefined>> | undefined,
): boolean {
  return declaresCapability(url, PROXY_LIMIT_RECOVERY_CAPABILITY, headers);
}

function declaresProviderErrorRecovery(
  url: string | URL,
  headers?: Readonly<Record<string, string | undefined>> | undefined,
): boolean {
  return declaresCapability(url, PROVIDER_ERROR_RECOVERY_CAPABILITY, headers);
}

export function readWireCapabilities(
  url: string | URL,
  headers?: Readonly<Record<string, string | undefined>> | undefined,
): WireRecoveryCapabilities {
  return {
    proxyLimitRecovery: declaresProxyLimitRecovery(url, headers),
    providerErrorRecovery: declaresProviderErrorRecovery(url, headers),
  };
}

const isPlainObject = (value: unknown): value is Readonly<Record<string, unknown>> => {
  if (value === null || typeof value !== "object") return false;
  const prototype = Object.getPrototypeOf(value);
  return prototype === Object.prototype || prototype === null;
};

// Both a thread's recovery and a recovery update name the stopped run.
const waitsForProxy = (value: unknown) =>
  isPlainObject(value) && value.resetAt === null && typeof value.runId === "string";

const isProviderErrorRecovery = (value: unknown): value is Readonly<Record<string, unknown>> =>
  isPlainObject(value) && value.source === "provider_error" && typeof value.runId === "string";

const isArmedProviderErrorRecovery = (
  value: unknown,
): value is Readonly<Record<string, unknown>> & {
  readonly runId: string;
  readonly resetAt: string;
  readonly autoResume: true;
} =>
  isProviderErrorRecovery(value) && value.autoResume === true && typeof value.resetAt === "string";

const resolveInternedId = (value: unknown, ids: ReadonlyArray<unknown> | undefined): unknown =>
  typeof value === "number" &&
  ids !== undefined &&
  Number.isInteger(value) &&
  value >= 0 &&
  value < ids.length
    ? ids[value]
    : value;

// Subtrees that never hold a thread's `limitRecovery`; skipping them avoids recursively walking
// multi-MB turn-item timelines, diffs, and server config objects for legacy clients.
const SKIP_STRIP_KEYS: ReadonlySet<string> = new Set([
  "turnItems",
  "visibleTurnItems",
  "messages",
  "runs",
  "attempts",
  "nodes",
  "subagents",
  "checkpoints",
  "artifacts",
  "providerThreads",
  "providerSessions",
  "projects",
  "keybindings",
  "settings",
  "sparseSettings",
  "providers",
  "modelCapabilityProfiles",
  "files",
  "hunks",
  "entries",
  "diff",
  "content",
  "output",
  "stdout",
  "stderr",
  "body",
  "text",
  "reasoning",
  "attachments",
  "pullRequests",
  "issues",
  "worktrees",
  "branches",
  "refs",
  "workspaceSnapshots",
]);

function compareErrorItems(
  left: Readonly<Record<string, unknown>>,
  right: Readonly<Record<string, unknown>>,
  ids: ReadonlyArray<unknown> | undefined,
): number {
  const leftMs = typeof left.updatedAt === "string" ? Date.parse(left.updatedAt) : Number.NaN;
  const rightMs = typeof right.updatedAt === "string" ? Date.parse(right.updatedAt) : Number.NaN;
  if (Number.isFinite(leftMs) && Number.isFinite(rightMs) && leftMs !== rightMs) {
    return leftMs - rightMs;
  }
  const leftOrd = typeof left.ordinal === "number" ? left.ordinal : 0;
  const rightOrd = typeof right.ordinal === "number" ? right.ordinal : 0;
  if (leftOrd !== rightOrd) return leftOrd - rightOrd;
  const leftId = String(resolveInternedId(left.id, ids) ?? "");
  const rightId = String(resolveInternedId(right.id, ids) ?? "");
  return leftId.localeCompare(rightId);
}

function projectErrorItemForVanilla(
  item: Readonly<Record<string, unknown>>,
  resetAt: string,
): Record<string, unknown> {
  if (!isPlainObject(item.failure)) return item;
  return {
    ...item,
    failure: {
      ...item.failure,
      class: "usage_limit",
      resetAt,
    },
  };
}

function projectThreadProjectionForVanilla(
  container: Readonly<Record<string, unknown>>,
  ids: ReadonlyArray<unknown> | undefined,
): Readonly<Record<string, unknown>> {
  const thread = container.thread;
  if (!isPlainObject(thread) || !isProviderErrorRecovery(thread.limitRecovery)) {
    return container;
  }
  const recovery = thread.limitRecovery;
  if (!isArmedProviderErrorRecovery(recovery)) {
    return {
      ...container,
      thread: {
        ...thread,
        limitRecovery: null,
      },
    };
  }

  const targetRunId = recovery.runId;
  const targetResetAt = recovery.resetAt;
  const runs = Array.isArray(container.runs) ? container.runs : undefined;
  let matchingRun: Readonly<Record<string, unknown>> | undefined;
  if (runs !== undefined) {
    for (const candidate of runs) {
      if (isPlainObject(candidate) && resolveInternedId(candidate.id, ids) === targetRunId) {
        matchingRun = candidate;
        break;
      }
    }
  }
  if (runs !== undefined && (matchingRun === undefined || matchingRun.status !== "failed")) {
    return {
      ...container,
      thread: {
        ...thread,
        limitRecovery: null,
      },
    };
  }
  const targetRootNodeId =
    matchingRun !== undefined ? resolveInternedId(matchingRun.rootNodeId, ids) : undefined;

  let nextTurnItems = container.turnItems;
  let matchedItemId: unknown;
  if (Array.isArray(container.turnItems)) {
    let latestIndex = -1;
    let latestItem: Readonly<Record<string, unknown>> | undefined;
    for (let index = 0; index < container.turnItems.length; index++) {
      const candidate: unknown = container.turnItems[index];
      if (!isPlainObject(candidate)) continue;
      if (
        candidate.type !== "error" ||
        candidate.status !== "failed" ||
        resolveInternedId(candidate.runId, ids) !== targetRunId ||
        !isPlainObject(candidate.failure)
      ) {
        continue;
      }
      if (
        targetRootNodeId !== undefined &&
        resolveInternedId(candidate.nodeId, ids) !== targetRootNodeId
      ) {
        continue;
      }
      if (latestItem === undefined || compareErrorItems(candidate, latestItem, ids) > 0) {
        latestItem = candidate;
        latestIndex = index;
      }
    }
    if (latestIndex !== -1 && latestItem !== undefined) {
      matchedItemId = resolveInternedId(latestItem.id, ids);
      const copy = container.turnItems.slice();
      copy[latestIndex] = projectErrorItemForVanilla(latestItem, targetResetAt);
      nextTurnItems = copy;
    }
  }

  let nextVisibleTurnItems = container.visibleTurnItems;
  if (Array.isArray(container.visibleTurnItems)) {
    let copy: Array<unknown> | undefined;
    for (let index = 0; index < container.visibleTurnItems.length; index++) {
      const entry: unknown = container.visibleTurnItems[index];
      if (!isPlainObject(entry) || !isPlainObject(entry.item)) continue;
      const item = entry.item;
      const matches =
        matchedItemId !== undefined
          ? resolveInternedId(item.id, ids) === matchedItemId
          : item.type === "error" &&
            item.status === "failed" &&
            resolveInternedId(item.runId, ids) === targetRunId &&
            (targetRootNodeId === undefined ||
              resolveInternedId(item.nodeId, ids) === targetRootNodeId) &&
            isPlainObject(item.failure);
      if (!matches) continue;
      (copy ??= container.visibleTurnItems.slice())[index] = {
        ...entry,
        item: projectErrorItemForVanilla(item, targetResetAt),
      };
    }
    if (copy !== undefined) nextVisibleTurnItems = copy;
  }

  return {
    ...container,
    thread: {
      ...thread,
      limitRecovery: {
        ...recovery,
        source: "backoff",
      },
    },
    ...(nextTurnItems !== container.turnItems ? { turnItems: nextTurnItems } : {}),
    ...(nextVisibleTurnItems !== container.visibleTurnItems
      ? { visibleTurnItems: nextVisibleTurnItems }
      : {}),
  };
}

function projectThreadOrShellForVanilla(
  value: Readonly<Record<string, unknown>>,
  ids: ReadonlyArray<unknown> | undefined,
): Readonly<Record<string, unknown>> {
  const recovery = value.limitRecovery;
  if (!isProviderErrorRecovery(recovery)) return value;
  const isShell = typeof value.status === "string";
  if (!isArmedProviderErrorRecovery(recovery)) {
    return {
      ...value,
      limitRecovery: null,
    };
  }
  if (!isShell) {
    return {
      ...value,
      limitRecovery: {
        ...recovery,
        source: "backoff",
      },
    };
  }
  const latestRunId = resolveInternedId(value.latestRunId, ids);
  if (
    value.status !== "failed" ||
    (latestRunId !== undefined && latestRunId !== null && latestRunId !== recovery.runId)
  ) {
    return {
      ...value,
      limitRecovery: null,
    };
  }
  return {
    ...value,
    limitRecovery: {
      ...recovery,
      source: "backoff",
    },
    lastErrorClass: "usage_limit",
    usageLimitResetAt: recovery.resetAt,
  };
}

interface TransformOptions {
  readonly stripProxy: boolean;
  readonly projectProviderError: boolean;
}

function transform(
  value: unknown,
  options: TransformOptions,
  ids?: ReadonlyArray<unknown>,
): unknown {
  if (Array.isArray(value)) {
    let copy: Array<unknown> | undefined;
    for (let index = 0; index < value.length; index++) {
      const item: unknown = value[index];
      if (item === null || typeof item !== "object") continue;
      const next = transform(item, options, ids);
      if (next !== item) (copy ??= value.slice())[index] = next;
    }
    return copy ?? value;
  }
  if (!isPlainObject(value)) return value;

  const nextIds = Array.isArray(value.ids) ? value.ids : ids;
  let current: Readonly<Record<string, unknown>> = value;
  let handledThreadChild = false;
  let handledLimitRecovery = false;

  if (options.projectProviderError) {
    if (isPlainObject(current.thread) && isProviderErrorRecovery(current.thread.limitRecovery)) {
      current = projectThreadProjectionForVanilla(current, nextIds);
      handledThreadChild = true;
    } else if (isProviderErrorRecovery(current.limitRecovery)) {
      current = projectThreadOrShellForVanilla(current, nextIds);
      handledLimitRecovery = true;
    }
  }

  let copy: Record<string, unknown> | undefined =
    current === value ? undefined : ({ ...current } as Record<string, unknown>);

  for (const key of Object.keys(current)) {
    if (SKIP_STRIP_KEYS.has(key)) continue;
    if (handledThreadChild && key === "thread") continue;
    if (handledLimitRecovery && key === "limitRecovery") continue;
    const item = current[key];
    if (item === null || typeof item !== "object") continue;
    const next =
      options.stripProxy && key === "limitRecovery" && waitsForProxy(item)
        ? null
        : transform(item, options, nextIds);
    if (next !== item) (copy ??= { ...current })[key] = next;
  }
  return copy ?? current;
}

export function projectWireValue<A>(value: A, capabilities: WireRecoveryCapabilities): A {
  const stripProxy = !capabilities.proxyLimitRecovery;
  const projectProviderError = !capabilities.providerErrorRecovery;
  if (!stripProxy && !projectProviderError) return value;
  return transform(value, { stripProxy, projectProviderError }) as A;
}

/**
 * Replaces every `limitRecovery` that waits for a proxy route with `null`, in encoded wire data.
 * It copies only the objects on the way to one, so shared encoded values stay untouched.
 */
export function withoutProxyLimitRecoveries<A>(value: A): A {
  return projectWireValue(value, {
    proxyLimitRecovery: false,
    providerErrorRecovery: true,
  });
}

const NULL_RESET_AT = /"resetAt"\s*:\s*null/;
const PROVIDER_ERROR_SOURCE = /"source"\s*:\s*"provider_error"/;

export function projectWireJson(json: string, capabilities: WireRecoveryCapabilities): string {
  const stripProxy = !capabilities.proxyLimitRecovery;
  const projectProviderError = !capabilities.providerErrorRecovery;
  if (!stripProxy && !projectProviderError) return json;
  const needsRewrite =
    (stripProxy && NULL_RESET_AT.test(json)) ||
    (projectProviderError && PROVIDER_ERROR_SOURCE.test(json));
  if (!needsRewrite) return json;
  const value: unknown = JSON.parse(json);
  const next = transform(value, { stripProxy, projectProviderError });
  return next === value ? json : JSON.stringify(next);
}

/** The same, for JSON text; text without a null reset time is returned as is. */
export function withoutProxyLimitRecoveriesInJson(json: string): string {
  return projectWireJson(json, {
    proxyLimitRecovery: false,
    providerErrorRecovery: true,
  });
}

/** The socket protocol for one connection: rewrites recoveries unless its URL declares them. */
export function forClientUrl(
  url: URL,
  protocol: RpcServer.Protocol["Service"],
): RpcServer.Protocol["Service"] {
  const capabilities = readWireCapabilities(url);
  if (capabilities.proxyLimitRecovery && capabilities.providerErrorRecovery) return protocol;
  return {
    ...protocol,
    send: (clientId, response, transferables) =>
      Effect.suspend(() => {
        if (response._tag !== "Chunk" && response._tag !== "Exit") {
          return protocol.send(clientId, response, transferables);
        }
        return protocol.send(clientId, projectWireValue(response, capabilities), transferables);
      }),
  };
}

const isJson = (contentType: string) =>
  contentType.split(";", 1)[0]?.trim().toLowerCase() === "application/json";

const withJsonText = (
  response: HttpServerResponse.HttpServerResponse,
  text: string,
  contentType: string,
  capabilities: WireRecoveryCapabilities,
) => {
  const next = projectWireJson(text, capabilities);
  return next === text
    ? response
    : HttpServerResponse.setBody(response, HttpBody.text(next, contentType));
};

const projectWireResponse = (
  response: HttpServerResponse.HttpServerResponse,
  capabilities: WireRecoveryCapabilities,
): Effect.Effect<HttpServerResponse.HttpServerResponse> => {
  const body = response.body;
  if (body._tag === "Uint8Array" && isJson(body.contentType)) {
    const text = body.text ?? new TextDecoder().decode(body.body);
    return Effect.sync(() => withJsonText(response, text, body.contentType, capabilities));
  }
  // A JSON body ends, unlike an event stream, so it can be read whole; the thread snapshot streams one.
  if (body._tag === "Stream" && isJson(body.contentType)) {
    return body.stream.pipe(
      Stream.decodeText,
      Stream.mkString,
      Effect.map((text) => withJsonText(response, text, body.contentType, capabilities)),
      Effect.orDie,
    );
  }
  return Effect.succeed(response);
};

/** For the HTTP API routes: projects recoveries in JSON answers unless the request declares them. */
export const layerApiResponses = HttpRouter.middleware((httpEffect) =>
  Effect.flatMap(HttpServerRequest.HttpServerRequest, (request) => {
    const capabilities = readWireCapabilities(request.url, request.headers);
    return capabilities.proxyLimitRecovery && capabilities.providerErrorRecovery
      ? httpEffect
      : Effect.flatMap(httpEffect, (response) => projectWireResponse(response, capabilities));
  }),
).layer;
