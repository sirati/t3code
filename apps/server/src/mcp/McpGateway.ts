// oxlint-disable effecttsgo/node-builtin-import -- Kept gateway state and stdio keeper sockets live on the local filesystem.
// Agents reach the HTTP MCP servers T3 signed in to through T3's own endpoint,
// /mcp/up/<name>. Provider config holds only that URL and the session's T3 bearer; T3 adds
// the upstream's token on the last hop (McpGatewayHttp).
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";

import {
  type McpHttpTransport,
  mcpServerVariableRecord,
  type ResolvedMcpServer,
  type ThreadToolOverrides,
} from "@t3tools/contracts/agentTools";
import { type ProjectId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerSettings } from "@t3tools/contracts/settings";
import { LISTENER_OWNER_ENV, listenerOwner } from "@t3tools/provider-core/server/listenerOwner";
import type { McpProviderSessionTools } from "@t3tools/provider-core/server/mcpSession";
import * as AgentScope from "@t3tools/shared/AgentScope";
import * as HostProcess from "@t3tools/shared/HostProcess";
import { resolveSpawnCommand } from "@t3tools/shared/shell";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";

import * as ServerConfig from "../config.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as PortScanner from "../preview/PortScanner.ts";
import * as LaunchedChild from "../process/launchedChild.ts";
import { isKeeperSocketAlive, SessionKeeper, stopKeeperSocket } from "../provider/SessionKeeper.ts";
import * as McpClientOAuth from "./McpClientOAuth.ts";
import { expandEnvironmentReferences } from "./mcpEnvironmentReferences.ts";
import { gatewayStillAllows } from "./mcpGatewayPolicy.ts";
import type { McpThreadInvocationScope } from "./McpInvocationContext.ts";
import { parseCredentialDestination } from "./mcpUpstreamDestination.ts";
import {
  Catalog,
  connectStdio,
  makeSharedStdioRoute,
  makeStdioRoute,
  type StdioRoute,
  StdioRoutes,
  type StdioServer,
} from "./StdioMcp.ts";
import { agentTools, resolveAgentTools } from "./resolveAgentTools.ts";

export const MCP_GATEWAY_PATH_PREFIX = "/mcp/up/";

const MCP_GATEWAY_STATE_FILE = "mcp-gateway.json";

const PersistedStdioRoute = Schema.Struct({
  id: Schema.String,
  server: Schema.Struct({
    name: Schema.String,
    fromClaude: Schema.optionalKey(Schema.Boolean),
  }),
  socket: Schema.NullOr(Schema.String),
  unit: Schema.NullOr(Schema.String),
  sessionId: Schema.String,
  initialized: Schema.Boolean,
  catalog: Schema.optionalKey(Catalog),
  handshake: Schema.optionalKey(Schema.Record(Schema.String, Schema.Unknown)),
  stateless: Schema.Boolean,
  pages: Schema.Record(Schema.String, Schema.Record(Schema.String, Schema.Unknown)),
  pending: Schema.Array(Schema.String),
});
type PersistedStdioRoute = typeof PersistedStdioRoute.Type;

const PersistedSharedStdioClient = Schema.Struct({
  socket: Schema.NullOr(Schema.String),
  unit: Schema.NullOr(Schema.String),
  sessionId: Schema.String,
  initialized: Schema.Boolean,
  catalog: Schema.optionalKey(Catalog),
  handshake: Schema.optionalKey(Schema.Record(Schema.String, Schema.Unknown)),
  stateless: Schema.Boolean,
  pages: Schema.Record(Schema.String, Schema.Record(Schema.String, Schema.Unknown)),
  pending: Schema.Array(Schema.String),
});
type PersistedSharedStdioClient = typeof PersistedSharedStdioClient.Type;

const PersistedSharedStdioRoute = Schema.Struct({
  id: Schema.String,
  server: Schema.Struct({
    name: Schema.String,
  }),
  cwd: Schema.optionalKey(Schema.String),
  newestSessionId: Schema.optionalKey(Schema.String),
  clients: Schema.Array(PersistedSharedStdioClient),
});
type PersistedSharedStdioRoute = typeof PersistedSharedStdioRoute.Type;

const PersistedGatewayBinding = Schema.Struct({
  threadId: ThreadId,
  credentialId: Schema.String,
  providerInstanceId: ProviderInstanceId,
  routed: Schema.Array(Schema.String),
  sessions: Schema.Record(Schema.String, Schema.Array(Schema.String)),
  signInRequired: Schema.Array(Schema.String),
  stdio: Schema.Array(PersistedStdioRoute),
  sharedStdio: Schema.optionalKey(Schema.Array(PersistedSharedStdioRoute)),
});
type PersistedGatewayBinding = typeof PersistedGatewayBinding.Type;

const PersistedMcpGatewayState = Schema.Struct({
  version: Schema.Literal(1),
  bindings: Schema.Array(PersistedGatewayBinding),
});
const decodePersistedState = Schema.decodeUnknownOption(
  Schema.fromJsonString(PersistedMcpGatewayState),
);
const encodePersistedState = Schema.encodeSync(Schema.fromJsonString(PersistedMcpGatewayState));

const hashKey = (value: string) =>
  NodeCrypto.createHash("sha256").update(value).digest("hex").slice(0, 12);

function safeUnlinkSync(filePath: string) {
  try {
    NodeFS.unlinkSync(filePath);
  } catch {}
}

function safeRemoveSync(filePath: string) {
  try {
    NodeFS.rmSync(filePath, { force: true });
  } catch {}
}

function safeReadFileSync(filePath: string): string | undefined {
  try {
    return NodeFS.readFileSync(filePath, "utf8");
  } catch {
    return undefined;
  }
}

function safeReaddirSync(dirPath: string): ReadonlyArray<string> {
  try {
    return NodeFS.readdirSync(dirPath);
  } catch {
    return [];
  }
}

function safeWriteAtomicSync(dirPath: string, filePath: string, content: string) {
  try {
    NodeFS.mkdirSync(dirPath, { recursive: true, mode: 0o700 });
    const tmpFile = `${filePath}.${process.pid}.tmp`;
    NodeFS.writeFileSync(tmpFile, content, { mode: 0o600 });
    NodeFS.renameSync(tmpFile, filePath);
  } catch {}
}

export interface HydrateKeptMcpGatewayInput {
  readonly settings: ServerSettings;
  readonly getThreadShell: (threadId: ThreadId) => Effect.Effect<{
    readonly projectId: ProjectId | null;
    readonly toolOverrides?: ThreadToolOverrides | undefined;
  } | null>;
  readonly env?: NodeJS.ProcessEnv | undefined;
  readonly spawn?: LaunchedChild.Spawn | undefined;
}

export interface McpGatewayUpstream {
  readonly name: ResolvedMcpServer["name"];
  readonly transport: McpHttpTransport;
}

interface ThreadBinding {
  readonly threadId: ThreadId;
  /** The provider session credential the routed URLs were issued with. */
  readonly credentialId: string;
  readonly providerInstanceId: ProviderInstanceId;
  readonly stdio: StdioRoutes;
  /** HTTP servers the gateway may sign in to, as configured, secrets materialized. */
  readonly candidates: ReadonlyMap<string, McpGatewayUpstream>;
  /** The subset the session was pointed at the gateway for. */
  readonly routed: ReadonlySet<string>;
  /** Upstream MCP session ids each routed server issued to this credential. */
  readonly sessions: Map<string, Set<string>>;
  /** Routed servers T3 holds no usable grant for, as the relay last found. */
  readonly signInRequired: Set<string>;
  /** Done once the binding is replaced or revoked; open relays end with it. */
  readonly revoked: Deferred.Deferred<void>;
}

export interface McpGatewayRouteInput {
  readonly enabled: boolean;
  readonly providerInstanceId: ProviderInstanceId;
  readonly threadId: ThreadId;
  readonly credentialId: string;
  /** T3's own MCP endpoint, `…/mcp`, as the session reaches it. */
  readonly endpoint: string;
  readonly authorizationHeader: string;
  readonly tools: McpProviderSessionTools;
}

export interface McpGatewayRoute {
  readonly upstream: McpGatewayUpstream;
  /** Completes when the route stops being authorized: revoked, replaced, or settings changed. */
  readonly ended: Effect.Effect<void>;
  /** False once `ended` has completed. */
  readonly active: Effect.Effect<boolean>;
  readonly ownsSession: (sessionId: string) => boolean;
  readonly claimSession: (sessionId: string) => void;
  /** Records whether the upstream needs T3 to sign it in again. */
  readonly setSignInRequired: (required: boolean) => void;
  readonly dropSession: (sessionId: string) => void;
}

export class McpGateway extends Context.Service<
  McpGateway,
  {
    /**
     * Records the thread's upstreams and returns its tools with every server T3 holds a sign-in
     * for pointed at the gateway. Off, or for another provider, the tools come back unchanged.
     */
    readonly route: (input: McpGatewayRouteInput) => Effect.Effect<McpProviderSessionTools>;
    /** Command servers join once their adapter knows what environment the agent gives them. */
    readonly stdio: (
      threadId: ThreadId,
      credentialId: string,
    ) => Effect.Effect<StdioRoutes | undefined>;
    /** A server T3 itself signs in to for this thread's gateway sessions on this provider. */
    readonly signInTarget: (
      threadId: ThreadId,
      providerInstanceId: ProviderInstanceId,
      name: string,
    ) => Effect.Effect<McpGatewayUpstream | undefined>;
    /** The route a session credential holds to a server; undefined refuses the request. */
    readonly upstream: (
      scope: McpThreadInvocationScope,
      name: string,
    ) => Effect.Effect<McpGatewayRoute | undefined>;
    /** Whether the thread's routed server waits on a T3 sign-in. */
    readonly signInRequired: (threadId: ThreadId, name: string) => Effect.Effect<boolean>;
    /** Whether the thread's current route sends this server through the gateway. */
    readonly routes: (threadId: ThreadId, name: string) => Effect.Effect<boolean>;
    readonly forgetThread: (
      threadId: ThreadId,
      options?: { readonly preserveKept?: boolean },
    ) => Effect.Effect<void>;
    readonly revokeCredential: (credentialId: string) => Effect.Effect<void>;
    /** Ends open HTTP relays and stops commands the thread can no longer use. */
    readonly policyChanged: (
      settings: ServerSettings,
    ) => Effect.Effect<void, never, ProjectionStore.ProjectionStoreV2>;
    /** Ends open relays to one server, such as after T3 signs out of it; others keep running. */
    readonly serverChanged: (name: string) => Effect.Effect<void>;
    /** Threads whose current route offers this server, routed through T3 or not yet. */
    readonly threadsOffering: (name: string) => Effect.Effect<ReadonlyArray<ThreadId>>;
    /** Socket path generator for keeper-backed stdio MCP servers owned by this gateway. */
    readonly stdioSocketFor?: (key: string) => string;
    /** Whether kept bindings loaded from disk still await hydration with current settings. */
    readonly hasPendingKept?: () => boolean;
    /** Reconstructs HTTP candidates and reattaches live keeper-backed stdio routes after reload. */
    readonly hydrateKept?: (input: HydrateKeptMcpGatewayInput) => Effect.Effect<void>;
    /** Detaches keeper-backed stdio servers and persists non-secret gateway bindings for reload. */
    readonly detachForReload?: (keptThreadIds: ReadonlySet<ThreadId>) => Effect.Effect<void>;
    /** Removes consumed startup gateway state and stops unrecorded orphan stdio keeper sockets after startup completes. */
    readonly reapOrphanKeepers?: Effect.Effect<void>;
  }
>()("t3/mcp/McpGateway") {}

const asUpstream = (server: ResolvedMcpServer): McpGatewayUpstream | undefined =>
  server.transport.type === "http" && parseCredentialDestination(server.transport.url) !== undefined
    ? { name: server.name, transport: server.transport }
    : undefined;

/**
 * With the gateway on, every server the provider keeps for itself still loses a client secret
 * from settings: T3 alone decides where that may be sent, whatever the address or sign-in state.
 */
const withoutConfiguredSecret = (server: ResolvedMcpServer): ResolvedMcpServer => {
  if (server.transport.type !== "http" || server.transport.oauth?.clientSecret === undefined) {
    return server;
  }
  const { clientSecret: _secret, ...publicClient } = server.transport.oauth;
  return { name: server.name, transport: { ...server.transport, oauth: publicClient } };
};

const make = Effect.gen(function* () {
  const oauth = yield* McpClientOAuth.McpClientOAuth;
  const configOpt = yield* Effect.serviceOption(ServerConfig.ServerConfig);
  const sessionKeeperOpt = yield* Effect.serviceOption(SessionKeeper);
  const agentScopeOpt = yield* Effect.serviceOption(AgentScope.AgentScope);
  const fileSystemOpt = yield* Effect.serviceOption(FileSystem.FileSystem);
  const pathOpt = yield* Effect.serviceOption(Path.Path);
  const environment = yield* HostProcess.Environment;
  const platform = yield* HostProcess.Platform;
  const context = yield* Effect.context<never>();
  const runFork = Effect.runForkWith(context);
  const runPromise = Effect.runPromiseWith(context);

  const keeperPath = Option.isSome(sessionKeeperOpt)
    ? sessionKeeperOpt.value.keeperPath
    : undefined;
  const agentScope = Option.getOrUndefined(agentScopeOpt);
  const stateDir = Option.isSome(configOpt) ? configOpt.value.stateDir : undefined;
  const recordsDir = stateDir === undefined ? undefined : NodePath.join(stateDir, "kept-sessions");
  const gatewayFile =
    recordsDir === undefined ? undefined : NodePath.join(recordsDir, MCP_GATEWAY_STATE_FILE);
  const socketDir =
    recordsDir === undefined ? undefined : environment.XDG_RUNTIME_DIR || recordsDir;
  const stdioSocketPrefix =
    stateDir === undefined ? undefined : `t3-mcp-stdio-${hashKey(stateDir)}-`;

  const issuedStdioSockets = new Set<string>();
  const hydratedStdioSockets = new Set<string>();
  const staleStartupStdioEntries: Array<{
    readonly socket: string | null;
    readonly unit: string | null;
  }> = [];
  let hasStartupGatewayFile = false;
  let detachedForReload = false;
  let orphanReapCompleted = false;

  const stdioSocketFor =
    socketDir !== undefined && stdioSocketPrefix !== undefined
      ? (key: string) => {
          try {
            NodeFS.mkdirSync(socketDir, { recursive: true, mode: 0o700 });
          } catch {}
          const sock = NodePath.join(
            socketDir,
            `${stdioSocketPrefix}${hashKey(key).slice(0, 8)}-${NodeCrypto.randomBytes(4).toString("hex")}.sock`,
          );
          if (!orphanReapCompleted) {
            issuedStdioSockets.add(sock);
          }
          return sock;
        }
      : undefined;

  const bindings = yield* Ref.make(new Map<ThreadId, ThreadBinding>());
  /** Restored pre-restart bindings keyed by credentialId so reattaching a thread never breaks its kept bearer. */
  const keptBindings = yield* Ref.make(new Map<string, ThreadBinding>());
  const pendingKeptBindings = new Map<string, PersistedGatewayBinding>();
  const preservedSockets = new Set<string>();
  const hydrateLock = yield* Semaphore.make(1);
  const policyEpoch = yield* Ref.make(yield* Deferred.make<void>());
  const serverEpochs = yield* Ref.make(new Map<string, Deferred.Deferred<void>>());
  const serverEpoch = Effect.fnUntraced(function* (name: string) {
    const known = (yield* Ref.get(serverEpochs)).get(name);
    if (known !== undefined) return known;
    const fresh = yield* Deferred.make<void>();
    return yield* Ref.modify(serverEpochs, (current) => {
      const raced = current.get(name);
      return raced !== undefined ? [raced, current] : [fresh, new Map(current).set(name, fresh)];
    });
  });

  const stopPersistedStdio = Effect.fnUntraced(function* (entry: {
    readonly socket: string | null;
    readonly unit: string | null;
  }) {
    if (entry.socket !== null && preservedSockets.has(entry.socket)) return;
    if (entry.socket !== null) {
      if (keeperPath !== undefined) {
        yield* Effect.promise(() => stopKeeperSocket(keeperPath, entry.socket!));
      }
      safeUnlinkSync(entry.socket);
    }
    if (entry.unit !== null && agentScope !== undefined) {
      yield* agentScope.stop(entry.unit).pipe(Effect.ignore);
    }
  });

  const pendingStdioEntries = (
    pending: PersistedGatewayBinding,
  ): ReadonlyArray<{ readonly socket: string | null; readonly unit: string | null }> => [
    ...pending.stdio,
    ...(pending.sharedStdio ?? []).flatMap((shared) => shared.clients),
  ];

  // Read persisted gateway bindings into memory without deleting mcp-gateway.json or stopping
  // stdio keeper sockets. File removal and orphan reaping run only after startup succeeds.
  if (gatewayFile !== undefined && socketDir !== undefined && stdioSocketPrefix !== undefined) {
    const raw = safeReadFileSync(gatewayFile);
    if (raw !== undefined) {
      hasStartupGatewayFile = true;
      const decoded = Option.getOrUndefined(decodePersistedState(raw));
      if (decoded !== undefined) {
        for (const entry of decoded.bindings) {
          const liveStdio: Array<PersistedStdioRoute> = [];
          for (const stdioEntry of entry.stdio) {
            if (stdioEntry.socket !== null) {
              const alive = yield* Effect.promise(() => isKeeperSocketAlive(stdioEntry.socket!));
              if (alive) {
                liveStdio.push(stdioEntry);
                continue;
              }
              staleStartupStdioEntries.push({
                socket: stdioEntry.socket,
                unit: stdioEntry.unit,
              });
              if (stdioEntry.server.fromClaude || !stdioEntry.initialized) continue;
              liveStdio.push({ ...stdioEntry, socket: null, unit: null });
              continue;
            }
            if (!stdioEntry.server.fromClaude && stdioEntry.initialized) {
              liveStdio.push(stdioEntry);
            }
          }
          const liveSharedStdio: Array<PersistedSharedStdioRoute> = [];
          for (const sharedEntry of entry.sharedStdio ?? []) {
            const liveClients: Array<PersistedSharedStdioClient> = [];
            for (const client of sharedEntry.clients) {
              if (client.socket !== null) {
                const alive = yield* Effect.promise(() => isKeeperSocketAlive(client.socket!));
                if (alive) {
                  liveClients.push(client);
                  continue;
                }
                staleStartupStdioEntries.push({
                  socket: client.socket,
                  unit: client.unit,
                });
                if (!client.initialized) continue;
                liveClients.push({ ...client, socket: null, unit: null });
                continue;
              }
              if (client.initialized) {
                liveClients.push(client);
              }
            }
            const newestSessionId =
              sharedEntry.newestSessionId !== undefined &&
              liveClients.some((client) => client.sessionId === sharedEntry.newestSessionId)
                ? sharedEntry.newestSessionId
                : undefined;
            liveSharedStdio.push({
              id: sharedEntry.id,
              server: sharedEntry.server,
              ...(sharedEntry.cwd === undefined ? {} : { cwd: sharedEntry.cwd }),
              ...(newestSessionId === undefined ? {} : { newestSessionId }),
              clients: liveClients,
            });
          }
          if (entry.routed.length > 0 || liveStdio.length > 0 || liveSharedStdio.length > 0) {
            const { sharedStdio: _sharedStdio, ...entryRest } = entry;
            pendingKeptBindings.set(entry.credentialId, {
              ...entryRest,
              stdio: liveStdio,
              ...(liveSharedStdio.length === 0 ? {} : { sharedStdio: liveSharedStdio }),
            });
          }
        }
      }
    }
  }

  const revoke = (binding: ThreadBinding) => {
    binding.stdio.closeWhere(() => true);
    return Deferred.succeed(binding.revoked, undefined);
  };

  /** Removes bindings matching `drop` and ends their relays. */
  const removeWhere = Effect.fn("McpGateway.removeWhere")(function* (
    drop: (threadId: ThreadId, binding: ThreadBinding) => boolean,
    options?: { readonly includeKept?: boolean },
  ) {
    const removedActive = yield* Ref.modify(bindings, (map) => {
      const removed: Array<ThreadBinding> = [];
      const next = new Map(map);
      for (const [threadId, binding] of map) {
        if (!drop(threadId, binding)) continue;
        next.delete(threadId);
        removed.push(binding);
      }
      return [removed, removed.length === 0 ? map : next] as const;
    });
    const removedKept =
      options?.includeKept === true
        ? yield* Ref.modify(keptBindings, (map) => {
            const removed: Array<ThreadBinding> = [];
            const next = new Map(map);
            for (const [credentialId, binding] of map) {
              if (!drop(binding.threadId, binding)) continue;
              next.delete(credentialId);
              removed.push(binding);
            }
            return [removed, removed.length === 0 ? map : next] as const;
          })
        : [];
    if (options?.includeKept === true) {
      for (const [credentialId, pending] of pendingKeptBindings) {
        const fakeBinding: Pick<ThreadBinding, "threadId" | "credentialId"> = {
          threadId: pending.threadId,
          credentialId: pending.credentialId,
        };
        if (!drop(pending.threadId, fakeBinding as ThreadBinding)) continue;
        pendingKeptBindings.delete(credentialId);
        for (const stdioEntry of pendingStdioEntries(pending)) {
          yield* stopPersistedStdio(stdioEntry);
        }
      }
    }
    yield* Effect.forEach([...removedActive, ...removedKept], revoke, {
      discard: true,
    });
  });

  yield* Effect.addFinalizer(() =>
    Effect.gen(function* () {
      const active = [...(yield* Ref.get(bindings)).values()];
      const kept = [...(yield* Ref.get(keptBindings)).values()];
      for (const binding of [...active, ...kept]) {
        binding.stdio.closeWhere(() => true);
      }
      // Only stop unhydrated pending stdio keepers if reload handover ran; on a boot crash
      // before startup completes, leave them alive for the next healthy server.
      if (detachedForReload) {
        for (const pending of pendingKeptBindings.values()) {
          for (const stdioEntry of pendingStdioEntries(pending)) {
            yield* stopPersistedStdio(stdioEntry);
          }
        }
      }
      pendingKeptBindings.clear();
    }),
  );

  const route = Effect.fn("McpGateway.route")(function* (input: McpGatewayRouteInput) {
    if (!input.enabled) {
      yield* removeWhere((threadId) => threadId === input.threadId, { includeKept: true });
      return input.tools;
    }
    const candidates = new Map<string, McpGatewayUpstream>();
    const routed = new Set<string>();
    const servers: Array<ResolvedMcpServer> = [];
    for (const server of input.tools.servers) {
      const upstream = asUpstream(server);
      if (upstream === undefined) {
        servers.push(withoutConfiguredSecret(server));
        continue;
      }
      candidates.set(server.name, upstream);
      if (!(yield* oauth.holdsToken(server))) {
        servers.push(withoutConfiguredSecret(server));
        continue;
      }
      routed.add(server.name);
      servers.push({
        name: server.name,
        transport: {
          type: "http",
          url: `${input.endpoint}/up/${server.name}`,
          headers: [{ name: "Authorization", value: input.authorizationHeader, sensitive: true }],
        },
      });
    }
    const freshRevoked = yield* Deferred.make<void>();
    const currentActive = (yield* Ref.get(bindings)).get(input.threadId);
    const alreadySameActive =
      currentActive?.credentialId === input.credentialId &&
      currentActive.providerInstanceId === input.providerInstanceId;
    const promotedKept = alreadySameActive
      ? undefined
      : yield* Ref.modify(keptBindings, (map) => {
          const candidate = map.get(input.credentialId);
          if (
            candidate === undefined ||
            candidate.threadId !== input.threadId ||
            candidate.providerInstanceId !== input.providerInstanceId
          ) {
            return [undefined, map] as const;
          }
          const next = new Map(map);
          next.delete(input.credentialId);
          return [candidate, next] as const;
        });
    const displaced = yield* Ref.modify(bindings, (map) => {
      const previous = map.get(input.threadId);
      const sameSession =
        previous?.credentialId === input.credentialId &&
        previous.providerInstanceId === input.providerInstanceId;
      if (sameSession && promotedKept === undefined && sameUpstreams(previous, candidates, routed))
        return [undefined, map] as const;
      if (
        !sameSession &&
        promotedKept !== undefined &&
        sameUpstreams(promotedKept, candidates, routed)
      )
        return [
          { previous, sameSession: false, promotedRevoked: undefined },
          new Map(map).set(input.threadId, promotedKept),
        ] as const;
      const binding: ThreadBinding = {
        threadId: input.threadId,
        credentialId: input.credentialId,
        providerInstanceId: input.providerInstanceId,
        candidates,
        routed,
        stdio:
          promotedKept !== undefined
            ? promotedKept.stdio
            : sameSession
              ? previous.stdio
              : new StdioRoutes(),
        sessions: promotedKept !== undefined ? promotedKept.sessions : new Map(),
        signInRequired: promotedKept !== undefined ? promotedKept.signInRequired : new Set(),
        revoked: freshRevoked,
      };
      return [
        { previous, sameSession, promotedRevoked: promotedKept?.revoked },
        new Map(map).set(input.threadId, binding),
      ] as const;
    });
    if (displaced?.promotedRevoked) {
      yield* Deferred.succeed(displaced.promotedRevoked, undefined);
    }
    if (displaced?.previous) {
      // An HTTP sign-in can change mid-query. The CLI still has its original command URLs.
      yield* displaced.sameSession
        ? Deferred.succeed(displaced.previous.revoked, undefined)
        : revoke(displaced.previous);
    }
    return agentTools(servers, input.tools.disabledSkills, input.tools.disabledAgentMcpServers);
  });

  const findBindingForCredential = Effect.fnUntraced(function* (
    threadId: ThreadId,
    credentialId: string,
  ) {
    const active = (yield* Ref.get(bindings)).get(threadId);
    if (active?.credentialId === credentialId) return active;
    const kept = (yield* Ref.get(keptBindings)).get(credentialId);
    if (kept?.threadId === threadId) return kept;
    return undefined;
  });

  const allBindingsForThread = Effect.fnUntraced(function* (threadId: ThreadId) {
    const result: Array<ThreadBinding> = [];
    const active = (yield* Ref.get(bindings)).get(threadId);
    if (active !== undefined) result.push(active);
    for (const kept of (yield* Ref.get(keptBindings)).values()) {
      if (kept.threadId === threadId && kept.credentialId !== active?.credentialId) {
        result.push(kept);
      }
    }
    return result;
  });

  const signInTarget = Effect.fn("McpGateway.signInTarget")(function* (
    threadId: ThreadId,
    providerInstanceId: ProviderInstanceId,
    name: string,
  ) {
    for (const binding of yield* allBindingsForThread(threadId)) {
      if (binding.providerInstanceId !== providerInstanceId) continue;
      const target = binding.candidates.get(name);
      if (target !== undefined) return target;
    }
    return undefined;
  });

  const upstream = Effect.fn("McpGateway.upstream")(function* (
    scope: McpThreadInvocationScope,
    name: string,
  ) {
    const binding = yield* findBindingForCredential(
      scope.thread.threadId,
      scope.thread.providerSessionId,
    );
    if (binding === undefined) return undefined;
    if (!binding.routed.has(name)) return undefined;
    const target = binding.candidates.get(name);
    if (target === undefined) return undefined;
    const epoch = yield* Ref.get(policyEpoch);
    const serverEnded = yield* serverEpoch(name);
    const sessions = binding.sessions.get(name) ?? new Set<string>();
    binding.sessions.set(name, sessions);
    return {
      upstream: target,
      ended: Effect.raceAll([
        Deferred.await(binding.revoked),
        Deferred.await(epoch),
        Deferred.await(serverEnded),
      ]),
      active: Effect.all([
        Deferred.isDone(binding.revoked),
        Deferred.isDone(epoch),
        Deferred.isDone(serverEnded),
      ]).pipe(Effect.map((done) => !done.some(Boolean))),
      ownsSession: (sessionId: string) => sessions.has(sessionId),
      claimSession: (sessionId: string) => void sessions.add(sessionId),
      setSignInRequired: (required: boolean) =>
        void (required ? binding.signInRequired.add(name) : binding.signInRequired.delete(name)),
      dropSession: (sessionId: string) => void sessions.delete(sessionId),
    } satisfies McpGatewayRoute;
  });

  const policyChanged = Effect.fn("McpGateway.policyChanged")(function* (settings: ServerSettings) {
    const fresh = yield* Deferred.make<void>();
    const ended = yield* Ref.getAndSet(policyEpoch, fresh);
    yield* Deferred.succeed(ended, undefined);
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const allEntries: Array<ThreadBinding> = [
      ...(yield* Ref.get(bindings)).values(),
      ...(yield* Ref.get(keptBindings)).values(),
    ];
    for (const { threadId, stdio } of allEntries) {
      if (!stdio.size) continue;
      const thread = yield* projections
        .getThreadShell(threadId)
        .pipe(Effect.orElseSucceed(() => undefined));
      if (thread === undefined) {
        // Stop current work. Each new request checks the projection again.
        for (const route of stdio.values()) yield* route.reset;
        continue;
      }
      const refused = (command: StdioServer) => !gatewayStillAllows(settings, thread, command);
      stdio.closeWhere((route) => !route.shared && refused(route));
      // Claude restarts without a route it lost. Other agents keep theirs, so only the process
      // stops: requests are refused until the server is switched on again.
      for (const route of stdio.values()) if (refused(route)) yield* route.reset;
    }
  });

  const makeRestoredStdioConnect = (
    stdioServer: StdioServer,
    routeId: string,
    env: NodeJS.ProcessEnv,
    spawnOverride?: LaunchedChild.Spawn,
    fromClaude = false,
    options?: {
      readonly cwd?: string | undefined;
      readonly threadId?: ThreadId | undefined;
      readonly providerSessionId?: string | undefined;
    },
  ) => {
    if (fromClaude) {
      return () => {
        throw new Error("MCP server stopped after reload");
      };
    }
    return async (push: Parameters<typeof connectStdio>[1]) => {
      const childEnv: NodeJS.ProcessEnv = {
        ...env,
        ...mcpServerVariableRecord(stdioServer.transport.env),
        ...(options?.threadId === undefined
          ? {}
          : { [PortScanner.AGENT_THREAD_ENV]: options.threadId }),
        ...(options?.providerSessionId === undefined
          ? {}
          : { [LISTENER_OWNER_ENV]: listenerOwner(options.providerSessionId) }),
        ...(options?.threadId === undefined && options?.providerSessionId === undefined
          ? {}
          : { [PortScanner.AGENT_MCP_SERVER_ENV]: "1" }),
      };
      const cwdOption = options?.cwd === undefined ? {} : { cwd: options.cwd };
      const resolved =
        Option.isSome(fileSystemOpt) && Option.isSome(pathOpt)
          ? await runPromise(
              resolveSpawnCommand(stdioServer.transport.command, stdioServer.transport.args, {
                env: childEnv,
              }).pipe(
                Effect.provideService(FileSystem.FileSystem, fileSystemOpt.value),
                Effect.provideService(Path.Path, pathOpt.value),
                Effect.provideService(HostProcess.Platform, platform),
              ),
            )
          : { command: stdioServer.transport.command, args: stdioServer.transport.args };
      if (keeperPath !== undefined && platform !== "win32" && stdioSocketFor !== undefined) {
        const socket = stdioSocketFor(`${routeId}-${NodeCrypto.randomUUID().slice(0, 8)}`);
        const serveArgs = ["serve", socket, "--", resolved.command, ...resolved.args];
        const wrapped =
          agentScope !== undefined
            ? await runPromise(
                agentScope.wrap({
                  command: keeperPath,
                  args: serveArgs,
                  name: "mcp-stdio",
                  env: childEnv,
                  survivesRestart: true,
                  shared: true,
                }),
              )
            : { command: keeperPath, args: serveArgs, unit: undefined };
        const child = (spawnOverride ?? LaunchedChild.spawnNative)(
          keeperPath,
          ["launch", socket, "--", wrapped.command, ...wrapped.args],
          {
            ...cwdOption,
            env: childEnv,
            detached: true,
            stdio: ["pipe", "pipe", "ignore"],
          },
        );
        return connectStdio(child, push, {
          socket,
          unit: wrapped.unit ?? null,
          onExit: (detached) => {
            if (!detached && wrapped.unit !== undefined && agentScope !== undefined) {
              runFork(agentScope.stop(wrapped.unit).pipe(Effect.ignore));
            }
          },
        });
      }
      const child = (spawnOverride ?? LaunchedChild.spawnNative)(resolved.command, resolved.args, {
        ...cwdOption,
        env: childEnv,
        detached: true,
        stdio: ["pipe", "pipe", "ignore"],
      });
      return connectStdio(child, push);
    };
  };

  const hydrateKept = Effect.fn("McpGateway.hydrateKept")(function* (
    input: HydrateKeptMcpGatewayInput,
  ) {
    if (pendingKeptBindings.size === 0) return;
    yield* hydrateLock.withPermits(1)(
      Effect.gen(function* () {
        if (pendingKeptBindings.size === 0) return;
        const entries = [...pendingKeptBindings.values()];
        pendingKeptBindings.clear();
        const env = input.env ?? environment;
        for (const entry of entries) {
          const thread = yield* input
            .getThreadShell(entry.threadId)
            .pipe(Effect.orElseSucceed(() => null));
          if (thread === null) {
            for (const stdioEntry of pendingStdioEntries(entry)) {
              yield* stopPersistedStdio(stdioEntry);
            }
            continue;
          }
          const resolvedTools = resolveAgentTools(
            input.settings,
            thread.projectId,
            thread.toolOverrides,
          );
          const expanded = expandEnvironmentReferences(resolvedTools.servers, (name) => env[name]);
          const candidates = new Map<string, McpGatewayUpstream>();
          for (const server of expanded.servers) {
            const target = asUpstream(server);
            if (target !== undefined) candidates.set(server.name, target);
          }
          const routed = new Set(entry.routed.filter((name) => candidates.has(name)));
          const sessions = new Map<string, Set<string>>();
          for (const [serverName, ids] of Object.entries(entry.sessions)) {
            if (routed.has(serverName) && ids.length > 0) {
              sessions.set(serverName, new Set(ids));
            }
          }
          const signInRequired = new Set(entry.signInRequired.filter((name) => routed.has(name)));
          const stdio = new StdioRoutes();
          for (const persistedRoute of entry.stdio) {
            const isFromClaude = persistedRoute.server.fromClaude === true;
            let stdioServer: StdioServer | undefined;
            if (isFromClaude) {
              if (
                resolvedTools.disabledAgentMcpServers?.includes(persistedRoute.server.name) ||
                persistedRoute.socket === null ||
                keeperPath === undefined
              ) {
                yield* stopPersistedStdio(persistedRoute);
                continue;
              }
              stdioServer = {
                name: persistedRoute.server.name,
                transport: { type: "stdio", command: "", args: [], env: [] },
              };
            } else {
              const found = expanded.servers.find(
                (candidate) =>
                  candidate.name === persistedRoute.server.name &&
                  candidate.transport.type === "stdio",
              );
              if (found === undefined || found.transport.type !== "stdio") {
                yield* stopPersistedStdio(persistedRoute);
                continue;
              }
              const candidateServer: StdioServer = {
                name: found.name,
                transport: found.transport,
              };
              if (!gatewayStillAllows(input.settings, thread, candidateServer)) {
                yield* stopPersistedStdio(persistedRoute);
                continue;
              }
              if (persistedRoute.socket === null && !persistedRoute.initialized) {
                continue;
              }
              stdioServer = candidateServer;
            }
            const socket = persistedRoute.socket;
            const unit = persistedRoute.unit;
            const attach =
              socket !== null && keeperPath !== undefined
                ? (push: Parameters<typeof connectStdio>[1]) => {
                    const child = (input.spawn ?? LaunchedChild.spawnNative)(
                      keeperPath,
                      ["attach", socket],
                      {
                        detached: true,
                        stdio: ["pipe", "pipe", "ignore"],
                      },
                    );
                    return connectStdio(child, push, {
                      socket,
                      unit,
                      onExit: (detached) => {
                        if (!detached && unit !== null && agentScope !== undefined) {
                          runFork(agentScope.stop(unit).pipe(Effect.ignore));
                        }
                      },
                    });
                  }
                : undefined;
            const restoredRoute = yield* makeStdioRoute(
              stdioServer,
              makeRestoredStdioConnect(
                stdioServer,
                persistedRoute.id,
                env,
                input.spawn,
                isFromClaude,
              ),
              persistedRoute.catalog,
              () => NodeCrypto.randomUUID(),
              Effect.void,
              30_000,
              undefined,
              false,
              {
                sessionId: persistedRoute.sessionId,
                initialized: persistedRoute.initialized,
                stateless: persistedRoute.stateless,
                ...(isFromClaude ? { fromClaude: true } : {}),
                ...(persistedRoute.handshake === undefined
                  ? {}
                  : { handshake: persistedRoute.handshake }),
                pages: persistedRoute.pages,
                pending: persistedRoute.pending,
                ...(attach === undefined ? {} : { attach }),
              },
            );
            if (socket !== null) {
              hydratedStdioSockets.add(socket);
            }
            stdio.set(persistedRoute.id, restoredRoute);
          }
          for (const persistedShared of entry.sharedStdio ?? []) {
            const found = expanded.servers.find(
              (candidate) =>
                candidate.name === persistedShared.server.name &&
                candidate.transport.type === "stdio",
            );
            if (found === undefined || found.transport.type !== "stdio") {
              for (const client of persistedShared.clients) {
                yield* stopPersistedStdio(client);
              }
              continue;
            }
            const candidateServer: StdioServer = {
              name: found.name,
              transport: found.transport,
            };
            if (!gatewayStillAllows(input.settings, thread, candidateServer)) {
              for (const client of persistedShared.clients) {
                yield* stopPersistedStdio(client);
              }
              continue;
            }
            const connect = makeRestoredStdioConnect(
              candidateServer,
              persistedShared.id,
              env,
              input.spawn,
              false,
              {
                cwd: persistedShared.cwd,
                threadId: entry.threadId,
                providerSessionId: entry.credentialId,
              },
            );
            const restoredClients: Array<{
              readonly sessionId: string;
              readonly route: StdioRoute;
            }> = [];
            for (const client of persistedShared.clients) {
              if (client.socket === null && !client.initialized) continue;
              const socket = client.socket;
              const unit = client.unit;
              const attach =
                socket !== null && keeperPath !== undefined
                  ? (push: Parameters<typeof connectStdio>[1]) => {
                      const child = (input.spawn ?? LaunchedChild.spawnNative)(
                        keeperPath,
                        ["attach", socket],
                        {
                          detached: true,
                          stdio: ["pipe", "pipe", "ignore"],
                        },
                      );
                      return connectStdio(child, push, {
                        socket,
                        unit,
                        onExit: (detached) => {
                          if (!detached && unit !== null && agentScope !== undefined) {
                            runFork(agentScope.stop(unit).pipe(Effect.ignore));
                          }
                        },
                      });
                    }
                  : undefined;
              const clientRoute = yield* makeStdioRoute(
                candidateServer,
                connect,
                client.catalog,
                () => NodeCrypto.randomUUID(),
                Effect.void,
                30_000,
                undefined,
                false,
                {
                  sessionId: client.sessionId,
                  initialized: client.initialized,
                  stateless: client.stateless,
                  ...(client.handshake === undefined ? {} : { handshake: client.handshake }),
                  pages: client.pages,
                  pending: client.pending,
                  ...(attach === undefined ? {} : { attach }),
                },
              );
              if (socket !== null) {
                hydratedStdioSockets.add(socket);
              }
              restoredClients.push({ sessionId: client.sessionId, route: clientRoute });
            }
            const sharedCatalog = persistedShared.clients.find(
              (client) => client.catalog !== undefined,
            )?.catalog;
            const open = makeStdioRoute(
              candidateServer,
              connect,
              sharedCatalog,
              () => NodeCrypto.randomUUID(),
              Effect.void,
              30_000,
              undefined,
              false,
            );
            const restoredShared = yield* makeSharedStdioRoute(candidateServer, open, {
              cwd: persistedShared.cwd,
              newestSessionId: persistedShared.newestSessionId,
              restored: restoredClients,
            });
            stdio.set(persistedShared.id, restoredShared);
          }
          if (routed.size === 0 && stdio.size === 0 && candidates.size === 0) continue;
          const restoredBinding: ThreadBinding = {
            threadId: entry.threadId,
            credentialId: entry.credentialId,
            providerInstanceId: entry.providerInstanceId,
            candidates,
            routed,
            stdio,
            sessions,
            signInRequired,
            revoked: yield* Deferred.make<void>(),
          };
          yield* Ref.update(keptBindings, (map) =>
            new Map(map).set(entry.credentialId, restoredBinding),
          );
        }
      }),
    );
  });

  const detachForReload = Effect.fn("McpGateway.detachForReload")(function* (
    keptThreadIds: ReadonlySet<ThreadId>,
  ) {
    detachedForReload = true;
    const byCredential = new Map<string, ThreadBinding>();
    for (const binding of (yield* Ref.get(bindings)).values()) {
      byCredential.set(binding.credentialId, binding);
    }
    for (const binding of (yield* Ref.get(keptBindings)).values()) {
      if (!byCredential.has(binding.credentialId)) {
        byCredential.set(binding.credentialId, binding);
      }
    }
    const persistedBindings: Array<PersistedGatewayBinding> = [];
    for (const binding of byCredential.values()) {
      if (!keptThreadIds.has(binding.threadId)) continue;
      const { stdio: stdioSnapshots, sharedStdio: sharedStdioSnapshots } = yield* Effect.promise(
        () => binding.stdio.detachAllForReload(),
      );
      for (const { snapshot } of stdioSnapshots) {
        if (snapshot.socket !== null) preservedSockets.add(snapshot.socket);
      }
      for (const { snapshot } of sharedStdioSnapshots) {
        for (const client of snapshot.clients) {
          if (client.socket !== null) preservedSockets.add(client.socket);
        }
      }
      const sessions: Record<string, Array<string>> = {};
      for (const [serverName, ids] of binding.sessions) {
        if (ids.size > 0) sessions[serverName] = [...ids];
      }
      if (
        binding.routed.size === 0 &&
        stdioSnapshots.length === 0 &&
        sharedStdioSnapshots.length === 0
      )
        continue;
      persistedBindings.push({
        threadId: binding.threadId,
        credentialId: binding.credentialId,
        providerInstanceId: binding.providerInstanceId,
        routed: [...binding.routed],
        sessions,
        signInRequired: [...binding.signInRequired],
        stdio: stdioSnapshots.map(({ id, snapshot }) => ({
          id,
          server: snapshot.server,
          socket: snapshot.socket,
          unit: snapshot.unit,
          sessionId: snapshot.sessionId,
          initialized: snapshot.initialized,
          ...(snapshot.catalog === undefined ? {} : { catalog: snapshot.catalog }),
          ...(snapshot.handshake === undefined ? {} : { handshake: snapshot.handshake }),
          stateless: snapshot.stateless,
          pages: snapshot.pages,
          pending: [...snapshot.pending],
        })),
        ...(sharedStdioSnapshots.length === 0
          ? {}
          : {
              sharedStdio: sharedStdioSnapshots.map(({ id, snapshot }) => ({
                id,
                server: snapshot.server,
                ...(snapshot.cwd === undefined ? {} : { cwd: snapshot.cwd }),
                ...(snapshot.newestSessionId === undefined
                  ? {}
                  : { newestSessionId: snapshot.newestSessionId }),
                clients: snapshot.clients.map((client) => ({
                  socket: client.socket,
                  unit: client.unit,
                  sessionId: client.sessionId,
                  initialized: client.initialized,
                  ...(client.catalog === undefined ? {} : { catalog: client.catalog }),
                  ...(client.handshake === undefined ? {} : { handshake: client.handshake }),
                  stateless: client.stateless,
                  pages: client.pages,
                  pending: [...client.pending],
                })),
              })),
            }),
      });
    }
    // Carry forward any unhydrated pending bindings whose threads remain kept across back-to-back reloads.
    for (const pending of pendingKeptBindings.values()) {
      if (!keptThreadIds.has(pending.threadId) || byCredential.has(pending.credentialId)) {
        continue;
      }
      const liveStdio: Array<PersistedStdioRoute> = [];
      for (const stdioEntry of pending.stdio) {
        if (stdioEntry.socket === null) {
          liveStdio.push(stdioEntry);
          continue;
        }
        const alive = yield* Effect.promise(() => isKeeperSocketAlive(stdioEntry.socket!));
        if (alive) {
          preservedSockets.add(stdioEntry.socket);
          liveStdio.push(stdioEntry);
        }
      }
      const liveSharedStdio: Array<PersistedSharedStdioRoute> = [];
      for (const sharedEntry of pending.sharedStdio ?? []) {
        const liveClients: Array<PersistedSharedStdioClient> = [];
        for (const client of sharedEntry.clients) {
          if (client.socket === null) {
            if (client.initialized) liveClients.push(client);
            continue;
          }
          const alive = yield* Effect.promise(() => isKeeperSocketAlive(client.socket!));
          if (alive) {
            preservedSockets.add(client.socket);
            liveClients.push(client);
          } else if (client.initialized) {
            liveClients.push({ ...client, socket: null, unit: null });
          }
        }
        const newestSessionId =
          sharedEntry.newestSessionId !== undefined &&
          liveClients.some((client) => client.sessionId === sharedEntry.newestSessionId)
            ? sharedEntry.newestSessionId
            : undefined;
        liveSharedStdio.push({
          id: sharedEntry.id,
          server: sharedEntry.server,
          ...(sharedEntry.cwd === undefined ? {} : { cwd: sharedEntry.cwd }),
          ...(newestSessionId === undefined ? {} : { newestSessionId }),
          clients: liveClients,
        });
      }
      if (pending.routed.length > 0 || liveStdio.length > 0 || liveSharedStdio.length > 0) {
        const { sharedStdio: _sharedStdio, ...pendingRest } = pending;
        persistedBindings.push({
          ...pendingRest,
          stdio: liveStdio,
          ...(liveSharedStdio.length === 0 ? {} : { sharedStdio: liveSharedStdio }),
        });
      }
    }
    if (recordsDir !== undefined && gatewayFile !== undefined) {
      hasStartupGatewayFile = false;
      if (persistedBindings.length === 0) {
        safeRemoveSync(gatewayFile);
      } else {
        safeWriteAtomicSync(
          recordsDir,
          gatewayFile,
          encodePersistedState({ version: 1, bindings: persistedBindings }),
        );
      }
    }
  });

  const reapOrphanKeepers = Effect.gen(function* () {
    if (detachedForReload) return;
    if (gatewayFile !== undefined && hasStartupGatewayFile && pendingKeptBindings.size === 0) {
      hasStartupGatewayFile = false;
      safeRemoveSync(gatewayFile);
    }
    while (staleStartupStdioEntries.length > 0) {
      if (detachedForReload) return;
      const stale = staleStartupStdioEntries.pop()!;
      yield* stopPersistedStdio(stale);
    }
    if (socketDir === undefined || stdioSocketPrefix === undefined || detachedForReload) return;
    const isProtectedSocket = (sock: string): boolean => {
      if (
        issuedStdioSockets.has(sock) ||
        hydratedStdioSockets.has(sock) ||
        preservedSockets.has(sock)
      ) {
        return true;
      }
      for (const pending of pendingKeptBindings.values()) {
        for (const stdioEntry of pendingStdioEntries(pending)) {
          if (stdioEntry.socket === sock) return true;
        }
      }
      return false;
    };
    for (const file of safeReaddirSync(socketDir)) {
      if (detachedForReload) return;
      if (!file.startsWith(stdioSocketPrefix) || !file.endsWith(".sock")) continue;
      const sock = NodePath.join(socketDir, file);
      if (isProtectedSocket(sock)) continue;
      if (keeperPath !== undefined) {
        yield* Effect.promise(() => stopKeeperSocket(keeperPath, sock));
      }
      safeUnlinkSync(sock);
    }
    orphanReapCompleted = true;
    issuedStdioSockets.clear();
  }).pipe(Effect.withSpan("McpGateway.reapOrphanKeepers"));

  return McpGateway.of({
    route,
    stdio: Effect.fn("McpGateway.stdio")(function* (threadId, credentialId) {
      return (yield* findBindingForCredential(threadId, credentialId))?.stdio;
    }),
    signInTarget,
    upstream,
    signInRequired: Effect.fn("McpGateway.signInRequired")(function* (
      threadId: ThreadId,
      name: string,
    ) {
      const list = yield* allBindingsForThread(threadId);
      return list.some((binding) => binding.routed.has(name) && binding.signInRequired.has(name));
    }),
    routes: Effect.fn("McpGateway.routes")(function* (threadId: ThreadId, name: string) {
      const list = yield* allBindingsForThread(threadId);
      return list.some((binding) => binding.routed.has(name));
    }),
    forgetThread: Effect.fn("McpGateway.forgetThread")(function* (
      threadId: ThreadId,
      options?: { readonly preserveKept?: boolean },
    ) {
      yield* removeWhere((candidate) => candidate === threadId, {
        includeKept: options?.preserveKept !== true,
      });
    }),
    revokeCredential: Effect.fn("McpGateway.revokeCredential")(function* (credentialId: string) {
      yield* removeWhere((_, binding) => binding.credentialId === credentialId, {
        includeKept: true,
      });
    }),
    policyChanged,
    serverChanged: Effect.fn("McpGateway.serverChanged")(function* (name: string) {
      const ended = yield* Ref.modify(serverEpochs, (current) => {
        const next = new Map(current);
        next.delete(name);
        return [current.get(name), next] as const;
      });
      if (ended !== undefined) yield* Deferred.succeed(ended, undefined);
    }),
    threadsOffering: Effect.fn("McpGateway.threadsOffering")(function* (name: string) {
      const offered = new Set<ThreadId>();
      for (const [threadId, binding] of yield* Ref.get(bindings)) {
        if (binding.candidates.has(name)) offered.add(threadId);
      }
      for (const binding of (yield* Ref.get(keptBindings)).values()) {
        if (binding.candidates.has(name)) offered.add(binding.threadId);
      }
      return [...offered];
    }),
    ...(stdioSocketFor === undefined ? {} : { stdioSocketFor }),
    hasPendingKept: () => pendingKeptBindings.size > 0,
    hydrateKept,
    detachForReload,
    reapOrphanKeepers,
  });
});

function sameUpstreams(
  binding: ThreadBinding,
  candidates: ReadonlyMap<string, McpGatewayUpstream>,
  routed: ReadonlySet<string>,
) {
  if (binding.routed.size !== routed.size || binding.candidates.size !== candidates.size) {
    return false;
  }
  for (const name of routed) if (!binding.routed.has(name)) return false;
  for (const [name, upstream] of candidates) {
    const known = binding.candidates.get(name);
    if (known === undefined || JSON.stringify(known) !== JSON.stringify(upstream)) return false;
  }
  return true;
}

export const layer = Layer.effect(McpGateway, make);
