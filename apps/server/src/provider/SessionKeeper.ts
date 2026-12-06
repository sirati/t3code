// @effect-diagnostics nodeBuiltinImport:off - Kept sessions are native processes found through unix sockets and record files.
// @effect-diagnostics globalTimers:off -- A detach waits on a native child's exit and clears its deadline on every path.
/**
 * Opt-in: Claude and Codex run under `t3-session-keeper`, which owns the CLI and only copies its
 * stdio. At shutdown a busy session detaches instead of stopping; its keeper holds the output until
 * the next server reattaches it through a continuation run.
 */
import * as NodeChildProcess from "node:child_process";
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodeNet from "node:net";
import * as NodePath from "node:path";

import {
  ProviderDriverKind,
  ProviderSessionId,
  ProviderThreadId,
  ThreadId,
} from "@t3tools/contracts";
import * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";
import * as Context from "effect/Context";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

import * as ServerConfig from "../config.ts";
import {
  exportActiveThreadCredentials,
  PersistedMcpCredential,
} from "../mcp/McpSessionRegistry.ts";

const KEEP_SESSIONS_ENV = "T3CODE_KEEP_SESSIONS";
const SESSION_KEEPER_PATH_ENV = "T3CODE_SESSION_KEEPER_PATH";
/** The keeper's exit code after letting go of a session that keeps running. */
const DETACHED_EXIT_CODE = 75;
const DETACH_DEADLINE_MS = 10_000;
const SHUTDOWN_SIGNALS = ["SIGTERM", "SIGINT"] as const;

/** Whether a launcher exit was a detach, after which its session lives on in the keeper. */
export const isDetachedExit = (code: number | null, signal: NodeJS.Signals | null) =>
  code === DETACHED_EXIT_CODE || signal === "SIGUSR1";

/**
 * Remembers JSON-RPC requests a provider still waits on, so a successor can show them again.
 * It only reads the stream. Claude needs none: its CLI re-sends open prompts on `initialize`.
 * With `replyMethods`, it also tracks the client's own open requests and the results of those
 * methods, for a successor that answers a handshake itself instead of repeating it (ACP).
 */
export class PendingRequests {
  private readonly open = new Map<string, string>();
  private readonly clientOpen = new Map<string, string>();
  private readonly replies = new Map<string, string>();
  private outputTail = "";
  private inputTail = "";
  private inputFrozen = false;

  private readonly replyMethods: ReadonlySet<string> | undefined;

  constructor(replyMethods?: ReadonlySet<string>) {
    this.replyMethods = replyMethods;
  }

  output(chunk: Buffer | string): void {
    this.outputTail = this.scan(this.outputTail + chunk.toString(), (line, message) => {
      if ("method" in message && "id" in message) {
        this.open.set(String(message.id), line);
        return;
      }
      if (this.replyMethods === undefined || !("id" in message)) return;
      const id = String(message.id);
      const method = this.clientOpen.get(id);
      if (method === undefined) return;
      this.clientOpen.delete(id);
      if (this.replyMethods.has(method) && "result" in message) {
        this.replies.set(method, JSON.stringify(message.result));
      }
    });
  }

  /** Answers written after a detach request never reach the provider, so they no longer count. */
  freezeInput(): void {
    this.inputFrozen = true;
  }

  input(chunk: Buffer | string): void {
    if (this.inputFrozen) return;
    this.inputTail = this.scan(this.inputTail + chunk.toString(), (_line, message) => {
      if (!("id" in message)) return;
      if (!("method" in message)) this.open.delete(String(message.id));
      else if (this.replyMethods !== undefined) {
        this.clientOpen.set(String(message.id), String(message.method));
      }
    });
  }

  lines(): ReadonlyArray<string> {
    return [...this.open.values()];
  }

  /** Takes over what a predecessor left open, so another restart keeps it as well. */
  restore(record: {
    readonly replies?: ReadonlyArray<{ readonly method: string; readonly result: string }>;
    readonly clientRequests?: ReadonlyArray<{ readonly id: string; readonly method: string }>;
  }): void {
    for (const { method, result } of record.replies ?? []) this.replies.set(method, result);
    for (const { id, method } of record.clientRequests ?? []) this.clientOpen.set(id, method);
  }

  /** The client's own requests the provider has not answered yet. */
  clientRequests(): ReadonlyArray<{ readonly id: string; readonly method: string }> {
    return [...this.clientOpen].map(([id, method]) => ({ id, method }));
  }

  /** The latest result of each tracked method, as JSON. */
  replyResults(): ReadonlyArray<{ readonly method: string; readonly result: string }> {
    return [...this.replies].map(([method, result]) => ({ method, result }));
  }

  private scan(text: string, visit: (line: string, message: Record<string, unknown>) => void) {
    const lines = text.split("\n");
    const tail = lines.pop() ?? "";
    for (const line of lines) {
      // Cheap filter before parsing: only requests and responses carry an id.
      if (!line.includes('"id"')) continue;
      const message = Option.getOrUndefined(decodeLine(line));
      if (typeof message === "object" && message !== null) {
        visit(line, message as Record<string, unknown>);
      }
    }
    return tail;
  }
}

/** What a busy session needs to continue on the next server. */
const KeptConsumer = Schema.Struct({
  threadId: ThreadId,
  providerThreadId: ProviderThreadId,
  nativeTurnIds: Schema.Array(Schema.String),
});
type KeptConsumer = typeof KeptConsumer.Type;

const KeptSession = Schema.Struct({
  providerSessionId: ProviderSessionId,
  driver: ProviderDriverKind,
  threadId: ThreadId,
  providerThreadId: ProviderThreadId,
  socket: Schema.String,
  unit: Schema.NullOr(Schema.String),
  /** Provider requests that were waiting for an answer when the session detached. */
  pending: Schema.Array(Schema.String),
  /** Native turns in flight, for providers that must be told which turn they continue. */
  nativeTurnIds: Schema.Array(Schema.String),
  consumers: Schema.optionalKey(Schema.Array(KeptConsumer)),
  /** Whether a continuation run picks the session up, or its next turn reattaches it. */
  continueRun: Schema.Boolean,
  /** Handshake results a successor answers itself instead of repeating the handshake (ACP). */
  replies: Schema.optionalKey(
    Schema.Array(Schema.Struct({ method: Schema.String, result: Schema.String })),
  ),
  /** The client's own requests still open at the detach, such as an ACP prompt in flight. */
  clientRequests: Schema.optionalKey(
    Schema.Array(Schema.Struct({ id: Schema.String, method: Schema.String })),
  ),
  /** SHA-256 hashes and scopes of MCP bearer tokens still held by the kept subprocess. */
  mcpCredentials: Schema.optionalKey(Schema.Array(PersistedMcpCredential)),
});
export type KeptSession = typeof KeptSession.Type;
const decodeKeptSession = Schema.decodeUnknownOption(Schema.fromJsonString(KeptSession));
const encodeKeptSession = Schema.encodeSync(Schema.fromJsonString(KeptSession));
const decodeLine = Schema.decodeUnknownOption(Schema.fromJsonString(Schema.Unknown));

export interface SessionActivity {
  readonly busy: boolean;
  readonly threadId: ThreadId;
  readonly providerThreadId: ProviderThreadId;
  readonly nativeTurnIds?: ReadonlyArray<string>;
  readonly consumers?: ReadonlyArray<KeptConsumer>;
  /** False when no turn could carry what the provider does next; its next turn reattaches. */
  readonly continueRun?: boolean;
}

/** A provider process running under a keeper on this server. */
export interface KeeperBackedSession {
  readonly providerSessionId: ProviderSessionId;
  readonly driver: ProviderDriverKind;
  readonly pid: number;
  readonly socket: string;
  readonly unit: string | undefined;
  /** Unanswered JSON-RPC requests, for providers that do not re-send them to a new client. */
  readonly pending: PendingRequests | undefined;
  /** Read synchronously, so a shutdown can decide before anything is interrupted. */
  readonly activity: () => SessionActivity | undefined;
  readonly exited: Promise<void>;
}

export interface SessionKeeperShape {
  /** The keeper binary, when this server keeps sessions across restarts. */
  readonly keeperPath: string | undefined;
  readonly socketFor: (providerSessionId: ProviderSessionId) => string;
  readonly register: (session: KeeperBackedSession) => () => void;
  /** The kept session the next spawn for this provider session reattaches, taken once. */
  readonly takeReattach: (providerSessionId: ProviderSessionId) => KeptSession | undefined;
  /** Detaches every busy session at shutdown and returns their threads. */
  readonly detachBusy: Effect.Effect<ReadonlySet<ThreadId>>;
  readonly keptThreadIds: () => ReadonlySet<ThreadId>;
  /** MCP credentials saved by the previous server for still-alive kept sessions. */
  readonly keptMcpCredentials?: () => ReadonlyArray<PersistedMcpCredential>;
  /** Starts a continuation run for each session kept by the previous server. */
  readonly resumeKept: Effect.Effect<void>;
  /** Holds a reattached session's provider output until its adapter registers the kept turns. */
  readonly holdReattached: (
    providerSessionId: ProviderSessionId,
    nativeTurnIds: ReadonlyArray<string>,
    consumers?: ReadonlyArray<KeptConsumer>,
  ) => Promise<void>;
  /** Settles once a reattached session's continuation turn is attached; undefined otherwise. */
  readonly whenReattached: (providerSessionId: ProviderSessionId) => Promise<void> | undefined;
  /** The kept native turns a reattached session continues, taken once, and the release. */
  readonly reattachedTurns: (
    providerSessionId: ProviderSessionId,
    providerThreadId?: ProviderThreadId,
  ) =>
    | { readonly nativeTurnIds: ReadonlyArray<string>; readonly release: Effect.Effect<void> }
    | undefined;
  /** Whether a registered session's keeper pass-through is still alive and answering probes. */
  readonly isSessionAlive: (providerSessionId: ProviderSessionId) => Effect.Effect<boolean>;
}

export class SessionKeeper extends Context.Service<SessionKeeper, SessionKeeperShape>()(
  "t3/provider/SessionKeeper",
) {}

const hash = (value: string) =>
  NodeCrypto.createHash("sha256").update(value).digest("hex").slice(0, 12);

// A probe frame gets an answer without taking over the session or its held output.
const PROBE_FRAME = Buffer.from([8, 0, 0, 0, 0]);
const PROBE_TIMEOUT_MS = 2_000;

const isAlive = (socket: string) =>
  new Promise<boolean>((resolve) => {
    let settled = false;
    const probe = NodeNet.connect(socket);
    let timer: ReturnType<typeof setTimeout> | undefined;
    const finish = (alive: boolean) => {
      if (settled) return;
      settled = true;
      if (timer !== undefined) clearTimeout(timer);
      probe.destroy();
      resolve(alive);
    };
    timer = setTimeout(() => finish(false), PROBE_TIMEOUT_MS);
    timer.unref?.();
    probe.once("connect", () => probe.write(PROBE_FRAME));
    probe.once("data", () => finish(true));
    probe.once("error", () => finish(false));
    probe.once("close", () => finish(false));
  });

const stopKeeper = (keeperPath: string, socket: string) =>
  new Promise<void>((resolve) => {
    NodeChildProcess.execFile(keeperPath, ["stop", socket], () => resolve());
  });

const make = Effect.gen(function* () {
  const config = yield* ServerConfig.ServerConfig;
  const continuations = yield* ProviderContinuationRequests.ProviderContinuationRequests;
  const environment = yield* HostProcess.Environment;
  const keeperPath =
    environment[KEEP_SESSIONS_ENV] === "1" ? environment[SESSION_KEEPER_PATH_ENV] : undefined;
  const recordsDir = NodePath.join(config.stateDir, "kept-sessions");
  const socketDir = environment.XDG_RUNTIME_DIR || recordsDir;
  const socketPrefix = `t3-keeper-${hash(config.stateDir)}-`;
  // Each fresh launch gets its own socket so replacement runtimes and rapid reopenings never
  // collide with a previous keeper finishing teardown; reattach uses KeptSession.socket.
  const socketFor = (providerSessionId: ProviderSessionId) =>
    NodePath.join(
      socketDir,
      `${socketPrefix}${hash(providerSessionId).slice(0, 8)}-${NodeCrypto.randomBytes(4).toString("hex")}.sock`,
    );
  const sessions = new Map<ProviderSessionId, KeeperBackedSession>();
  const reattached = new Map<
    ProviderSessionId,
    Map<
      ProviderThreadId | undefined,
      { readonly nativeTurnIds: ReadonlyArray<string>; readonly release: Effect.Effect<void> }
    >
  >();
  const kept = new Map<ProviderSessionId, KeptSession>();
  const keptCredentials: Array<PersistedMcpCredential> = [];
  const awaitingTurn = new Map<ProviderSessionId, Promise<void>>();
  const keptThreads = new Set<ThreadId>();

  // Sessions the previous server kept wait here; keepers nobody recorded end like on a restart.
  if (keeperPath !== undefined) {
    yield* Effect.promise(async () => {
      NodeFS.mkdirSync(recordsDir, { recursive: true, mode: 0o700 });
      const recorded = new Set<string>();
      for (const name of NodeFS.readdirSync(recordsDir)) {
        if (!name.endsWith(".json")) continue;
        const file = NodePath.join(recordsDir, name);
        const session = Option.getOrUndefined(decodeKeptSession(NodeFS.readFileSync(file, "utf8")));
        NodeFS.rmSync(file, { force: true });
        if (session !== undefined && (await isAlive(session.socket))) {
          kept.set(session.providerSessionId, session);
          recorded.add(session.socket);
          if (session.mcpCredentials !== undefined) {
            keptCredentials.push(...session.mcpCredentials);
          }
        }
      }
      for (const name of NodeFS.existsSync(socketDir) ? NodeFS.readdirSync(socketDir) : []) {
        const socket = NodePath.join(socketDir, name);
        if (name.startsWith(socketPrefix) && !recorded.has(socket)) {
          await stopKeeper(keeperPath, socket);
        }
      }
    });
  }

  const detaching = new Map<
    ProviderSessionId,
    { session: KeeperBackedSession; activity: SessionActivity }
  >();
  // Runs before anything else in shutdown: a teardown must not answer or interrupt kept work.
  const detachBusyNow = () => {
    for (const session of sessions.values()) {
      if (detaching.has(session.providerSessionId)) continue;
      // Runs inside a signal listener, so one session failing must not stop the others or the exit.
      try {
        const activity = session.activity();
        if (activity === undefined || !activity.busy) continue;
        process.kill(session.pid, "SIGUSR1");
        session.pending?.freezeInput();
        detaching.set(session.providerSessionId, { session, activity });
      } catch {}
    }
  };
  if (keeperPath !== undefined) {
    yield* Effect.acquireRelease(
      Effect.sync(() => {
        for (const signal of SHUTDOWN_SIGNALS) process.prependListener(signal, detachBusyNow);
      }),
      () =>
        Effect.sync(() => {
          for (const signal of SHUTDOWN_SIGNALS) process.removeListener(signal, detachBusyNow);
        }),
    );
  }

  const recordDetached = Effect.fn("SessionKeeper.recordDetached")(function* ({
    session,
    activity,
  }: {
    readonly session: KeeperBackedSession;
    readonly activity: SessionActivity;
  }) {
    const detached = yield* Effect.promise(async () => {
      let timer: ReturnType<typeof setTimeout> | undefined;
      const done = await Promise.race([
        session.exited.then(() => true),
        new Promise<boolean>((resolve) => {
          timer = setTimeout(() => resolve(false), DETACH_DEADLINE_MS);
        }),
      ]);
      clearTimeout(timer);
      return done;
    });
    // A launcher that never let go ends with this server.
    if (!detached) return undefined;
    // Only now is the list final: requests the CLI sent until it let go still wait for an answer.
    const replies = session.pending?.replyResults() ?? [];
    const clientRequests = session.pending?.clientRequests() ?? [];
    const threadIds = activity.consumers?.map((consumer) => consumer.threadId) ?? [
      activity.threadId,
    ];
    const mcpCredentials = yield* exportActiveThreadCredentials(new Set(threadIds));
    const record: KeptSession = {
      providerSessionId: session.providerSessionId,
      driver: session.driver,
      threadId: activity.threadId,
      providerThreadId: activity.providerThreadId,
      socket: session.socket,
      unit: session.unit ?? null,
      pending: session.pending?.lines() ?? [],
      nativeTurnIds: activity.nativeTurnIds ?? [],
      ...(activity.consumers === undefined ? {} : { consumers: activity.consumers }),
      continueRun: activity.continueRun ?? true,
      ...(replies.length === 0 ? {} : { replies }),
      ...(clientRequests.length === 0 ? {} : { clientRequests }),
      ...(mcpCredentials.length === 0 ? {} : { mcpCredentials }),
    };
    const file = NodePath.join(recordsDir, `${hash(session.providerSessionId)}.json`);
    NodeFS.writeFileSync(file, encodeKeptSession(record), { mode: 0o600 });
    return threadIds;
  });

  return SessionKeeper.of({
    keeperPath,
    socketFor,
    register: (session) => {
      sessions.set(session.providerSessionId, session);
      return () => {
        if (sessions.get(session.providerSessionId) === session) {
          sessions.delete(session.providerSessionId);
        }
      };
    },
    takeReattach: (providerSessionId) => {
      const session = kept.get(providerSessionId);
      kept.delete(providerSessionId);
      return session;
    },
    detachBusy: Effect.gen(function* () {
      if (keeperPath === undefined) return keptThreads;
      detachBusyNow();
      const detached = yield* Effect.forEach([...detaching.values()], recordDetached, {
        concurrency: "unbounded",
      });
      for (const threadIds of detached)
        for (const threadId of threadIds ?? []) keptThreads.add(threadId);
      // Carry forward any kept sessions from the previous server that were not yet reattached
      // before this server shut down, so multi-hop restarts never drop or kill them.
      for (const unattached of kept.values()) {
        if (detaching.has(unattached.providerSessionId)) continue;
        if (!(yield* Effect.promise(() => isAlive(unattached.socket)))) continue;
        const file = NodePath.join(recordsDir, `${hash(unattached.providerSessionId)}.json`);
        NodeFS.writeFileSync(file, encodeKeptSession(unattached), { mode: 0o600 });
        const ids = unattached.consumers?.map((consumer) => consumer.threadId) ?? [
          unattached.threadId,
        ];
        for (const threadId of ids) keptThreads.add(threadId);
      }
      return keptThreads;
    }).pipe(Effect.withSpan("SessionKeeper.detachBusy")),
    keptThreadIds: () => keptThreads,
    keptMcpCredentials: () => keptCredentials,
    holdReattached: (providerSessionId, nativeTurnIds, consumers) => {
      let release = () => {};
      const released = new Promise<void>((resolve) => {
        release = resolve;
      });
      awaitingTurn.set(providerSessionId, released);
      const pending = new Set(
        consumers?.map((consumer) => consumer.providerThreadId) ?? [undefined],
      );
      const entries = consumers?.map(
        (consumer) => [consumer.providerThreadId, consumer.nativeTurnIds] as const,
      ) ?? [[undefined, nativeTurnIds] as const];
      reattached.set(
        providerSessionId,
        new Map(
          entries.map(([id, ids]) => [
            id,
            {
              nativeTurnIds: ids,
              release: Effect.sync(() => {
                pending.delete(id);
                if (pending.size > 0) return;
                reattached.delete(providerSessionId);
                awaitingTurn.delete(providerSessionId);
                release();
              }),
            },
          ]),
        ),
      );
      if (pending.size === 0) {
        reattached.delete(providerSessionId);
        awaitingTurn.delete(providerSessionId);
        release();
      }
      return released;
    },
    whenReattached: (providerSessionId) => awaitingTurn.get(providerSessionId),
    reattachedTurns: (providerSessionId, providerThreadId) => {
      const consumers = reattached.get(providerSessionId);
      const turns = consumers?.get(providerThreadId);
      consumers?.delete(providerThreadId);
      return turns;
    },
    isSessionAlive: Effect.fn("SessionKeeper.isSessionAlive")(function* (
      providerSessionId: ProviderSessionId,
    ) {
      return yield* Effect.promise(async () => {
        const session = sessions.get(providerSessionId);
        if (session === undefined) return false;
        if (!(await isAlive(session.socket))) return false;
        return sessions.get(providerSessionId) === session;
      });
    }),
    resumeKept: Effect.forEach(
      [...kept.values()]
        .filter((session) => session.continueRun)
        .flatMap((session) =>
          (session.consumers ?? [session]).map((consumer) => ({ ...session, ...consumer })),
        ),
      (session) =>
        Effect.logInfo("Continuing a provider session kept across the restart", {
          threadId: session.threadId,
          providerSessionId: session.providerSessionId,
        }).pipe(
          Effect.andThen(
            continuations.offer({
              threadId: session.threadId,
              providerThreadId: session.providerThreadId,
              driver: session.driver,
              detail: null,
              delivery: "adapter_buffered",
              notification: {
                source: { kind: "background_task" },
                outcome: "updated",
                summary: "Continued after T3 Code restarted",
              },
            }),
          ),
        ),
      { discard: true },
    ),
  });
});

// Shares the continuation worker's request queue through the same layer reference.
export const layer = Layer.effect(SessionKeeper, make).pipe(
  Layer.provide(ProviderContinuationRequests.layer),
);
