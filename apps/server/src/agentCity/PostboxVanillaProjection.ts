import type { ThreadId } from "@t3tools/contracts/baseSchemas";
import {
  CLIENT_CAPABILITIES_HEADER,
  CLIENT_CAPABILITIES_QUERY_PARAM,
  POSTBOX_UI_CAPABILITY,
} from "@t3tools/contracts/environment";
import type {
  OrchestrationV2ThreadProjection,
  OrchestrationV2ThreadShell,
} from "@t3tools/contracts/orchestrationV2";
import {
  isImplicitJobForkThreadId,
  isPostboxEscalationThreadId,
} from "@t3tools/contracts/orchestratorMcp";
import * as Effect from "effect/Effect";
import * as Stream from "effect/Stream";
import * as HttpBody from "effect/http/HttpBody";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import type * as RpcServer from "effect/rpc/RpcServer";

export const VANILLA_POSTBOX_TITLE = "[postbox]";
export const POSTBOX_BASE_THREAD_ID_PREFIX = "postbox-base:";
export const POSTBOX_TRIAGE_THREAD_ID_PREFIX = "postbox-triage:";

export function declaresPostboxUi(
  url: string | URL,
  headers?: Readonly<Record<string, string | undefined>> | undefined,
): boolean {
  const headerValue = headers?.[CLIENT_CAPABILITIES_HEADER];
  if (
    headerValue !== undefined &&
    headerValue
      .split(",")
      .map((entry) => entry.trim())
      .includes(POSTBOX_UI_CAPABILITY)
  ) {
    return true;
  }
  const parsed = typeof url === "string" ? URL.parse(url, "http://localhost") : url;
  const capabilities = parsed?.searchParams.getAll(CLIENT_CAPABILITIES_QUERY_PARAM) ?? [];
  return capabilities.some((value) =>
    value
      .split(",")
      .map((entry) => entry.trim())
      .includes(POSTBOX_UI_CAPABILITY),
  );
}

export function isPostboxBaseThreadId(
  threadId: ThreadId,
  baseThreads?: ReadonlyMap<ThreadId, ThreadId> | undefined,
): boolean {
  return (
    threadId.startsWith(POSTBOX_BASE_THREAD_ID_PREFIX) ||
    (baseThreads !== undefined && baseThreads.has(threadId))
  );
}

export function isPostboxTriageThread(
  shell: Pick<OrchestrationV2ThreadShell, "id" | "lineage">,
  baseThreads?: ReadonlyMap<ThreadId, ThreadId> | undefined,
): boolean {
  if (
    shell.id.startsWith(POSTBOX_TRIAGE_THREAD_ID_PREFIX) ||
    isPostboxEscalationThreadId(shell.id)
  ) {
    return true;
  }
  const parentId = shell.lineage.parentThreadId;
  return parentId !== null && isPostboxBaseThreadId(parentId, baseThreads);
}

function normalizeImplicitJobForkThread<
  T extends Pick<OrchestrationV2ThreadShell, "id" | "lineage">,
>(thread: T): T {
  if (!isImplicitJobForkThreadId(thread.id)) return thread;
  if (thread.lineage.relationshipToParent === "subagent" && thread.lineage.sideChat !== true) {
    return thread;
  }
  const { sideChat: _removedSideChat, ...restLineage } = thread.lineage;
  return {
    ...thread,
    lineage: {
      ...restLineage,
      relationshipToParent: "subagent" as const,
    },
  };
}

function ownerThreadIdOfPostboxBase(
  shell: Pick<OrchestrationV2ThreadShell, "id" | "lineage">,
  baseThreads?: ReadonlyMap<ThreadId, ThreadId> | undefined,
): ThreadId | null {
  return baseThreads?.get(shell.id) ?? shell.lineage.parentThreadId;
}

/**
 * Vanilla client projection: renames postbox bases to `[postbox]`, scopes sub-agent postboxes to
 * their owner's family, and keeps triage forks scoped inside `[postbox]`.
 */
export function projectShellsForVanillaPostbox(input: {
  readonly shells: ReadonlyArray<OrchestrationV2ThreadShell>;
  readonly requestedFamilyThreadId?: ThreadId | undefined;
  readonly baseThreads?: ReadonlyMap<ThreadId, ThreadId> | undefined;
  readonly subagentOwnerThreadIds?: ReadonlySet<ThreadId> | undefined;
}): ReadonlyArray<OrchestrationV2ThreadShell> {
  const shellsById = new Map<ThreadId, OrchestrationV2ThreadShell>(
    input.shells.map((shell) => [shell.id, shell] as const),
  );
  const requestedId = input.requestedFamilyThreadId;
  const requestedShell = requestedId === undefined ? undefined : shellsById.get(requestedId);
  const requestedParentId = requestedShell?.lineage.parentThreadId ?? null;

  const isOwnerSubagent = (ownerId: ThreadId | null): boolean => {
    if (ownerId === null) return false;
    if (input.subagentOwnerThreadIds?.has(ownerId) === true) return true;
    const ownerShell = shellsById.get(ownerId);
    return ownerShell?.lineage.relationshipToParent === "subagent";
  };

  const requestedBaseOwnerId =
    requestedId !== undefined && isPostboxBaseThreadId(requestedId, input.baseThreads)
      ? (input.baseThreads?.get(requestedId) ?? requestedParentId)
      : null;

  const result: OrchestrationV2ThreadShell[] = [];
  for (const shell of input.shells) {
    if (isPostboxTriageThread(shell, input.baseThreads)) {
      const allowedInRequestedFamily =
        requestedId !== undefined &&
        (shell.id === requestedId ||
          (shell.lineage.parentThreadId === requestedId &&
            (isPostboxBaseThreadId(requestedId, input.baseThreads) ||
              (!shell.id.startsWith(POSTBOX_TRIAGE_THREAD_ID_PREFIX) &&
                !isPostboxEscalationThreadId(shell.id)))) ||
          (isPostboxEscalationThreadId(shell.id) &&
            requestedBaseOwnerId !== null &&
            shell.lineage.parentThreadId === requestedBaseOwnerId));
      if (allowedInRequestedFamily) {
        result.push(normalizeImplicitJobForkThread(shell));
      }
      continue;
    }

    if (isImplicitJobForkThreadId(shell.id)) {
      if (
        requestedId !== undefined &&
        (shell.lineage.parentThreadId === requestedId || shell.id === requestedId)
      ) {
        result.push(normalizeImplicitJobForkThread(shell));
      }
      continue;
    }

    if (isPostboxBaseThreadId(shell.id, input.baseThreads)) {
      const ownerId = ownerThreadIdOfPostboxBase(shell, input.baseThreads);
      const subagentOwned = isOwnerSubagent(ownerId);
      if (subagentOwned) {
        const allowInRequestedFamily =
          requestedId !== undefined &&
          (ownerId === requestedId || shell.id === requestedId || requestedParentId === shell.id);
        if (!allowInRequestedFamily) {
          continue;
        }
      }
      result.push(
        shell.title === VANILLA_POSTBOX_TITLE ? shell : { ...shell, title: VANILLA_POSTBOX_TITLE },
      );
      continue;
    }

    result.push(shell);
  }
  return result;
}

export function projectSingleShellForVanillaPostbox(input: {
  readonly shell: OrchestrationV2ThreadShell;
  readonly baseThreads?: ReadonlyMap<ThreadId, ThreadId> | undefined;
  readonly ownerIsSubagent?: boolean | undefined;
}):
  | { readonly visible: false }
  | { readonly visible: true; readonly shell: OrchestrationV2ThreadShell } {
  if (isPostboxTriageThread(input.shell, input.baseThreads)) {
    return { visible: false };
  }
  if (isImplicitJobForkThreadId(input.shell.id)) {
    return { visible: false };
  }
  if (isPostboxBaseThreadId(input.shell.id, input.baseThreads)) {
    if (input.ownerIsSubagent === true) {
      return { visible: false };
    }
    return {
      visible: true,
      shell:
        input.shell.title === VANILLA_POSTBOX_TITLE
          ? input.shell
          : { ...input.shell, title: VANILLA_POSTBOX_TITLE },
    };
  }
  return { visible: true, shell: input.shell };
}

export function projectThreadTitlesForVanillaPostbox(
  titles: Readonly<Record<ThreadId, string>>,
  baseThreads?: ReadonlyMap<ThreadId, ThreadId> | undefined,
): Record<ThreadId, string> {
  let changed = false;
  const next: Record<string, string> = {};
  for (const [id, title] of Object.entries(titles)) {
    if (isPostboxBaseThreadId(id as ThreadId, baseThreads) && title !== VANILLA_POSTBOX_TITLE) {
      next[id] = VANILLA_POSTBOX_TITLE;
      changed = true;
    } else {
      next[id] = title;
    }
  }
  return (changed ? next : titles) as Record<ThreadId, string>;
}

export function projectThreadProjectionForVanillaPostbox(
  projection: OrchestrationV2ThreadProjection,
  baseThreads?: ReadonlyMap<ThreadId, ThreadId> | undefined,
): OrchestrationV2ThreadProjection {
  const normalizedThread = normalizeImplicitJobForkThread(projection.thread);
  const renamedThread =
    isPostboxBaseThreadId(normalizedThread.id, baseThreads) &&
    normalizedThread.title !== VANILLA_POSTBOX_TITLE
      ? {
          ...normalizedThread,
          title: VANILLA_POSTBOX_TITLE,
        }
      : normalizedThread;
  return renamedThread === projection.thread
    ? projection
    : {
        ...projection,
        thread: renamedThread,
      };
}

const isPlainObject = (value: unknown): value is Readonly<Record<string, unknown>> => {
  if (value === null || typeof value !== "object") return false;
  const prototype = Object.getPrototypeOf(value);
  return prototype === Object.prototype || prototype === null;
};

const SKIP_POSTBOX_STRIP_KEYS: ReadonlySet<string> = new Set([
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

function stripPostboxContext(value: unknown): unknown {
  if (Array.isArray(value)) {
    let copy: Array<unknown> | undefined;
    for (let index = 0; index < value.length; index++) {
      const item: unknown = value[index];
      if (item === null || typeof item !== "object") continue;
      const next = stripPostboxContext(item);
      if (next !== item) (copy ??= value.slice())[index] = next;
    }
    return copy ?? value;
  }
  if (!isPlainObject(value)) return value;
  if (Object.hasOwn(value, "postbox") && value.version === 1 && Array.isArray(value.records)) {
    const { postbox: _removed, ...rest } = value;
    return rest;
  }
  let copy: Record<string, unknown> | undefined;
  for (const key of Object.keys(value)) {
    if (SKIP_POSTBOX_STRIP_KEYS.has(key)) continue;
    const item = value[key];
    if (item === null || typeof item !== "object") continue;
    if (key === "context" && isPlainObject(item) && Object.hasOwn(item, "postbox")) {
      const { postbox: _removed, ...rest } = item;
      const records = rest.records;
      const onlyEmptyRecords =
        Array.isArray(records) && records.length === 0 && !Object.hasOwn(rest, "guest");
      copy ??= { ...value };
      if (onlyEmptyRecords) {
        delete copy.context;
      } else {
        copy.context = rest;
      }
      continue;
    }
    const next = stripPostboxContext(item);
    if (next !== item) (copy ??= { ...value })[key] = next;
  }
  return copy ?? value;
}

/** Strips `context.postbox` from wire payloads for vanilla clients. */
export function withoutPostboxMessageContext<A>(value: A): A {
  return stripPostboxContext(value) as A;
}

const POSTBOX_KEY_PATTERN = /"postbox"\s*:/;

export function withoutPostboxMessageContextInJson(json: string): string {
  if (!POSTBOX_KEY_PATTERN.test(json)) return json;
  const value: unknown = JSON.parse(json);
  const next = stripPostboxContext(value);
  return next === value ? json : JSON.stringify(next);
}

/** Socket protocol wrapper stripping `context.postbox` when the client does not declare `postboxUi`. */
export function forClientUrl(
  url: URL,
  protocol: RpcServer.Protocol["Service"],
): RpcServer.Protocol["Service"] {
  if (declaresPostboxUi(url)) return protocol;
  return {
    ...protocol,
    send: (clientId, response, transferables) =>
      Effect.suspend(() => {
        if (response._tag !== "Chunk" && response._tag !== "Exit") {
          return protocol.send(clientId, response, transferables);
        }
        return protocol.send(clientId, withoutPostboxMessageContext(response), transferables);
      }),
  };
}

const isJsonContentType = (contentType: string) =>
  contentType.split(";", 1)[0]?.trim().toLowerCase() === "application/json";

const withPostboxStrippedJson = (
  response: HttpServerResponse.HttpServerResponse,
  text: string,
  contentType: string,
) => {
  const next = withoutPostboxMessageContextInJson(text);
  return next === text
    ? response
    : HttpServerResponse.setBody(response, HttpBody.text(next, contentType));
};

const withoutPostboxMessageContextInResponse = (
  response: HttpServerResponse.HttpServerResponse,
): Effect.Effect<HttpServerResponse.HttpServerResponse> => {
  const body = response.body;
  if (body._tag === "Uint8Array" && isJsonContentType(body.contentType)) {
    const text = body.text ?? new TextDecoder().decode(body.body);
    return Effect.sync(() => withPostboxStrippedJson(response, text, body.contentType));
  }
  if (body._tag === "Stream" && isJsonContentType(body.contentType)) {
    return body.stream.pipe(
      Stream.decodeText,
      Stream.mkString,
      Effect.map((text) => withPostboxStrippedJson(response, text, body.contentType)),
      Effect.orDie,
    );
  }
  return Effect.succeed(response);
};

/** HTTP API middleware stripping `context.postbox` unless the request declares `postboxUi`. */
export const layerApiResponses = HttpRouter.middleware((httpEffect) =>
  Effect.flatMap(HttpServerRequest.HttpServerRequest, (request) =>
    declaresPostboxUi(request.url, request.headers)
      ? httpEffect
      : Effect.flatMap(httpEffect, withoutPostboxMessageContextInResponse),
  ),
).layer;
