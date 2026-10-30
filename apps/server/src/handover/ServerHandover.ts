// @effect-diagnostics nodeBuiltinImport:off - A handover passes native listener and stdio handles over Node IPC.
// @effect-diagnostics globalTimers:off -- Handover deadlines belong to native IPC waits and are cleared on every completion path.
import * as NodeChildProcess from "node:child_process";
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodeNet from "node:net";
import * as NodePath from "node:path";

import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";

import {
  type DetachedProviderStreams,
  ProviderChild,
  type ProviderChildExit,
} from "./providerChild.ts";

export const HANDOVER_ENV = "T3CODE_HANDOVER";
/** Unix socket paths are capped near 108 bytes, so the socket lives under a short per-user directory. */
export const handoverSocketPath = (
  stateDir: string,
  runtimeDir: string | undefined = process.env.XDG_RUNTIME_DIR,
): string => {
  const name = `t3-handover-${NodeCrypto.createHash("sha256").update(stateDir).digest("hex").slice(0, 16)}.sock`;
  return NodePath.join(runtimeDir ? runtimeDir : stateDir, name);
};
// Neither deadline touches user work: they only end a handover that cannot finish.
const SUCCESSOR_READY_DEADLINE_MS = 2 * 60_000;
const SUCCESSOR_TAKEOVER_DEADLINE_MS = 35 * 60_000;

const SERVICE_CONTEXT_ENV = ["NOTIFY_SOCKET", "INVOCATION_ID", "JOURNAL_STREAM"] as const;

type StreamName = "stdin" | "stdout" | "stderr" | "watch";
const STREAM_NAMES: ReadonlyArray<StreamName> = ["stdin", "stdout", "stderr", "watch"];

interface ProcessManifest {
  readonly key: string;
  readonly pid: number;
  readonly pending: string;
  readonly state: unknown;
}

type ToSuccessor =
  | { readonly t: "listener" }
  | { readonly t: "connection" }
  | { readonly t: "stream"; readonly key: string; readonly name: StreamName }
  | { readonly t: "manifest"; readonly processes: ReadonlyArray<ProcessManifest> }
  | ({ readonly t: "exit"; readonly key: string } & ProviderChildExit);

type ToPredecessor =
  | { readonly t: "ready" }
  | { readonly t: "listener-echo" }
  | { readonly t: "took-over" }
  | { readonly t: "failed"; readonly message: string };

/** What `t3 reload` asks the running server to start in its place. */
export interface ReloadRequest {
  readonly command: string;
  readonly args: ReadonlyArray<string>;
  readonly env: Readonly<Record<string, string>>;
}

export type ReloadResult = { readonly ok: true } | { readonly ok: false; readonly error: string };

/** A provider process this server can give to its successor. */
export interface HandoverProcess {
  readonly key: string;
  readonly child: ProviderChild;
  /** Adapter state needed to keep working on the process, or undefined when it cannot move now. */
  readonly snapshot: () => Promise<unknown>;
}

/** A provider process handed to this server, already adopted and waiting for its adapter. */
export interface IncomingProcess {
  readonly key: string;
  readonly child: ProviderChild;
  readonly state: unknown;
}

/**
 * A listener received over IPC. Node starts accepting on it immediately, so connections queue
 * here until a server takes the handle over.
 */
class HeldListener {
  private readonly queued: Array<NodeNet.Socket> = [];
  private target: ((socket: NodeNet.Socket) => void) | undefined;

  readonly server: NodeNet.Server;

  constructor(server: NodeNet.Server) {
    this.server = server;
    const handle = (server as unknown as { _handle: { onconnection: unknown } })._handle;
    handle.onconnection = (error: number, clientHandle: unknown) => {
      if (error) return;
      // Unread, so a forwarded connection still carries its request.
      const options = { handle: clientHandle, readable: true, writable: true, pauseOnCreate: true };
      this.accept(new NodeNet.Socket(options as never));
    };
  }

  /** The native handle a server listens on in place of binding. */
  get handle(): unknown {
    return (this.server as unknown as { _handle: unknown })._handle;
  }

  accept(socket: NodeNet.Socket): void {
    if (this.target === undefined) this.queued.push(socket);
    else this.target(socket);
  }

  /** Sends queued and later connections to `target`, e.g. the HTTP server now owning the handle. */
  deliverTo(target: (socket: NodeNet.Socket) => void): void {
    this.target = target;
    for (const socket of this.queued.splice(0)) target(socket);
  }

  /** Queues connections again until the next `deliverTo`. */
  hold(): void {
    this.target = undefined;
  }

  close(): void {
    for (const socket of this.queued.splice(0)) socket.destroy();
    this.server.close(() => {});
  }
}

export interface ServerHandoverShape {
  /** The listener a predecessor handed over; the server listens on it instead of binding. */
  readonly listener: HeldListener | undefined;
  readonly takeProcess: (key: string) => IncomingProcess | undefined;
  readonly registerProcess: (process: HandoverProcess) => () => void;
  readonly registerListener: (server: NodeNet.Server) => void;
  /** True while this server stops for a successor; teardown must leave handed-over work alone. */
  readonly isHandingOver: () => boolean;
  /** Keys of processes handed to this server; startup recovery must treat their work as live. */
  readonly adoptedKeys: ReadonlySet<string>;
  readonly markServing: Effect.Effect<void>;
}

export class ServerHandover extends Context.Service<ServerHandover, ServerHandoverShape>()(
  "t3/handover/ServerHandover",
) {}

/** Delivers exits of processes whose OS parent is another server, in either arrival order. */
class ExitRouter {
  private readonly sinks = new Map<string, (exit: ProviderChildExit) => void>();
  private readonly early = new Map<string, ProviderChildExit>();

  route(key: string, sink: (exit: ProviderChildExit) => void): void {
    const exit = this.early.get(key);
    if (exit === undefined) {
      this.sinks.set(key, sink);
      return;
    }
    this.early.delete(key);
    sink(exit);
  }

  deliver(key: string, exit: ProviderChildExit): void {
    const sink = this.sinks.get(key);
    if (sink === undefined) {
      this.early.set(key, exit);
      return;
    }
    this.sinks.delete(key);
    sink(exit);
  }
}

const parentExits = new ExitRouter();

interface Incoming {
  readonly listener: HeldListener | undefined;
  readonly processes: Map<string, IncomingProcess>;
  /** Tells the predecessor this server took over; undefined for a rollback. */
  readonly confirm: (() => Promise<void>) | undefined;
}

interface Registry {
  readonly shape: ServerHandoverShape;
  readonly serving: Deferred.Deferred<void>;
  readonly processes: Map<string, HandoverProcess>;
  readonly unclaimed: Map<string, IncomingProcess>;
  listener: NodeNet.Server | undefined;
  handingOver: boolean;
}

const makeRegistry = Effect.fn("ServerHandover.makeRegistry")(function* (
  incoming: Incoming | undefined,
) {
  const serving = yield* Deferred.make<void>();
  const unclaimed = new Map(incoming?.processes ?? []);
  const registry: Registry = {
    serving,
    processes: new Map(),
    unclaimed,
    listener: undefined,
    handingOver: false,
    shape: undefined as unknown as ServerHandoverShape,
  };
  const adoptedKeys = new Set(unclaimed.keys());
  (registry as { shape: ServerHandoverShape }).shape = {
    listener: incoming?.listener,
    adoptedKeys,
    takeProcess: (key) => {
      const process = unclaimed.get(key);
      unclaimed.delete(key);
      return process;
    },
    registerProcess: (process) => {
      registry.processes.set(process.key, process);
      return () => {
        if (registry.processes.get(process.key) === process) registry.processes.delete(process.key);
      };
    },
    registerListener: (server) => {
      registry.listener = server;
    },
    isHandingOver: () => registry.handingOver,
    markServing: Deferred.succeed(serving, undefined).pipe(Effect.asVoid),
  };
  return registry;
});

/** Adopts what a predecessor hands over, when this process was started to replace one. */
const receiveFromPredecessor = (): Promise<Incoming | undefined> => {
  const send = process.send?.bind(process);
  if (process.env[HANDOVER_ENV] !== "1" || send === undefined) return Promise.resolve(undefined);
  delete process.env[HANDOVER_ENV];
  return new Promise((resolve, reject) => {
    const streams = new Map<string, Partial<Record<StreamName, NodeNet.Socket>>>();
    let listener: HeldListener | undefined;
    const onDisconnect = () =>
      reject(new Error("The previous server went away before it handed over."));
    process.once("disconnect", onDisconnect);
    process.on("message", (message: ToSuccessor, handle: unknown) => {
      switch (message.t) {
        case "listener":
          listener = new HeldListener(handle as NodeNet.Server);
          // The predecessor keeps this copy to serve again if the handover fails.
          send({ t: "listener-echo" } satisfies ToPredecessor, handle as NodeNet.Server);
          return;
        case "connection":
          if (handle instanceof NodeNet.Socket) listener?.accept(handle);
          return;
        case "stream":
          streams.set(message.key, {
            ...streams.get(message.key),
            [message.name]: handle as NodeNet.Socket,
          });
          return;
        case "manifest": {
          process.off("disconnect", onDisconnect);
          const processes = new Map<string, IncomingProcess>();
          for (const entry of message.processes) {
            const handles = streams.get(entry.key);
            if (handles?.stdin === undefined || handles.stdout === undefined) continue;
            const child = ProviderChild.adopt(entry.pid, {
              stdin: handles.stdin,
              stdout: handles.stdout,
              stderr: handles.stderr,
              watch: handles.watch,
              pending: Buffer.from(entry.pending, "base64"),
            });
            parentExits.route(entry.key, (exit) => child.exited(exit));
            processes.set(entry.key, { key: entry.key, child, state: entry.state });
          }
          resolve({
            listener,
            processes,
            confirm: async () => {
              await notifyMainPid();
              send({ t: "took-over" } satisfies ToPredecessor);
              for (const entry of processes.values()) entry.child.activate();
            },
          });
          return;
        }
        case "exit":
          parentExits.deliver(message.key, { code: message.code, signal: message.signal });
          return;
      }
    });
    send({ t: "ready" } satisfies ToPredecessor);
  });
};

/** Under systemd the successor must become the main process before its predecessor exits. */
const notifyMainPid = async (): Promise<void> => {
  if (!process.env.NOTIFY_SOCKET) return;
  const run = (command: string, args: ReadonlyArray<string>) =>
    new Promise<string>((resolve, reject) =>
      NodeChildProcess.execFile(command, args, (error, stdout) =>
        error ? reject(error) : resolve(stdout),
      ),
    );
  // The MAINPID= variable form is dropped by systemd 262; --pid is honoured.
  await run("systemd-notify", [`--pid=${process.pid}`]);
  // A main PID systemd did not take means the service stops when the predecessor exits.
  const cgroup = NodeFS.readFileSync("/proc/self/cgroup", "utf8");
  const unit = [
    ...(cgroup.trim().split("\n").at(-1) ?? "").matchAll(/\/([^/]+\.service)(?=\/|$)/g),
  ].at(-1)?.[1];
  if (unit === undefined) throw new Error("This process is not in a systemd service.");
  const scope = cgroup.includes("/user@") ? ["--user"] : [];
  for (let attempt = 0; attempt < 10; attempt++) {
    const mainPid = await run("systemctl", [...scope, "show", unit, "-p", "MainPID", "--value"]);
    if (Number(mainPid.trim()) === process.pid) return;
    await new Promise((resolve) => setTimeout(resolve, 200));
  }
  throw new Error(`systemd kept another main process for ${unit}.`);
};

const waitFor = <T extends ToPredecessor["t"]>(
  successor: NodeChildProcess.ChildProcess,
  type: T,
  deadlineMs: number,
): Promise<{ readonly message: Extract<ToPredecessor, { t: T }>; readonly handle: unknown }> =>
  new Promise((resolve, reject) => {
    const cleanup = () => {
      clearTimeout(timer);
      successor.off("message", onMessage);
      successor.off("exit", onExit);
    };
    const onMessage = (message: ToPredecessor, handle: unknown) => {
      if (message.t === "failed") {
        cleanup();
        reject(new Error(`The new server failed: ${message.message}`));
      } else if (message.t === type) {
        cleanup();
        resolve({ message: message as Extract<ToPredecessor, { t: T }>, handle });
      }
    };
    const onExit = (code: number | null, signal: NodeJS.Signals | null) => {
      cleanup();
      reject(new Error(`The new server exited (${signal ?? code}) before it took over.`));
    };
    const timer = setTimeout(() => {
      cleanup();
      reject(new Error(`The new server did not reach "${type}" in time.`));
    }, deadlineMs);
    successor.on("message", onMessage);
    successor.once("exit", onExit);
  });

const sendToSuccessor = (
  successor: NodeChildProcess.ChildProcess,
  message: ToSuccessor,
  handle?: NodeNet.Server | NodeNet.Socket,
): Promise<void> =>
  new Promise((resolve, reject) =>
    successor.send(message, handle, { keepOpen: true }, (error) =>
      error ? reject(error) : resolve(),
    ),
  );

const killSuccessor = (successor: NodeChildProcess.ChildProcess): Promise<void> =>
  new Promise((resolve) => {
    if (successor.exitCode !== null || successor.signalCode !== null) return resolve();
    successor.once("exit", () => resolve());
    successor.kill("SIGKILL");
  });

interface Detached {
  readonly process: HandoverProcess | IncomingProcess;
  readonly state: unknown;
  readonly streams: DetachedProviderStreams;
  /** Set when this server is the OS parent and must relay the exit itself. */
  readonly spawned: NodeChildProcess.ChildProcess | undefined;
}

type HandOverOutcome =
  | { readonly _tag: "Refused"; readonly error: Error }
  | {
      readonly _tag: "HandedOver";
      readonly successor: NodeChildProcess.ChildProcess;
      readonly detached: ReadonlyArray<Detached>;
      readonly exits: Map<string, ProviderChildExit>;
    }
  | { readonly _tag: "RolledBack"; readonly error: Error; readonly incoming: Incoming };

const handOver = async (
  request: ReloadRequest,
  registry: Registry,
  stopServer: () => Promise<void>,
): Promise<HandOverOutcome> => {
  const listener = registry.listener;
  if (listener === undefined) {
    return { _tag: "Refused", error: new Error("This server has no listener to hand over.") };
  }
  // The service manager's context belongs to this service, not to whoever ran `t3 reload`.
  const serviceContext = Object.fromEntries(
    SERVICE_CONTEXT_ENV.flatMap((name) => {
      const value = process.env[name];
      return value === undefined ? [] : [[name, value]];
    }),
  );
  const successor = NodeChildProcess.spawn(
    request.command,
    [...request.args, ...process.argv.slice(2)],
    {
      cwd: process.cwd(),
      env: { ...request.env, ...serviceContext, [HANDOVER_ENV]: "1" },
      stdio: ["ignore", "inherit", "inherit", "ipc"],
    },
  );
  let echoed: HeldListener;
  try {
    await waitFor(successor, "ready", SUCCESSOR_READY_DEADLINE_MS);
    const echo = waitFor(successor, "listener-echo", SUCCESSOR_READY_DEADLINE_MS);
    await sendToSuccessor(successor, { t: "listener" }, listener);
    echoed = new HeldListener((await echo).handle as NodeNet.Server);
  } catch (cause) {
    await killSuccessor(successor);
    return { _tag: "Refused", error: cause as Error };
  }
  // This copy exists for a rollback. What it accepts waits until it is clear who serves it.

  // From here this server stops; any failure rolls back onto the copies it keeps.
  const exits = new Map<string, ProviderChildExit>();
  const detached: Array<Detached> = [];
  const candidates: Array<HandoverProcess | IncomingProcess> = [
    ...registry.processes.values(),
    ...registry.unclaimed.values(),
  ];
  for (const candidate of candidates) {
    const state = "snapshot" in candidate ? await candidate.snapshot() : candidate.state;
    // Work that cannot continue elsewhere stays here and ends with this server, as on a restart.
    if (state === undefined) continue;
    const spawned = candidate.child.spawned;
    const streams = await candidate.child.detach();
    if (spawned !== undefined) {
      spawned.once("exit", (code, signal) => exits.set(candidate.key, { code, signal }));
    } else {
      parentExits.route(candidate.key, (exit) => exits.set(candidate.key, exit));
    }
    detached.push({ process: candidate, state, streams, spawned });
  }
  registry.handingOver = true;
  // Stop accepting before teardown: a server shutting down would take connections it never answers.
  listener.close();
  (listener as Partial<{ closeIdleConnections: () => void }>).closeIdleConnections?.();
  await stopServer();

  try {
    for (const entry of detached) {
      for (const name of STREAM_NAMES) {
        const socket = entry.streams[name];
        if (socket !== undefined) {
          await sendToSuccessor(successor, { t: "stream", key: entry.process.key, name }, socket);
        }
      }
    }
    const tookOver = waitFor(successor, "took-over", SUCCESSOR_TAKEOVER_DEADLINE_MS);
    await sendToSuccessor(successor, {
      t: "manifest",
      processes: detached.map((entry) => ({
        key: entry.process.key,
        pid: entry.process.child.pid ?? 0,
        pending: entry.streams.pending.toString("base64"),
        state: entry.state,
      })),
    });
    await tookOver;
  } catch (cause) {
    await killSuccessor(successor);
    const incoming = rollbackIncoming(echoed, detached, exits);
    return { _tag: "RolledBack", error: cause as Error, incoming };
  }
  echoed.deliverTo((socket) => {
    if (!successor.connected) return socket.destroy();
    successor.send({ t: "connection" } satisfies ToSuccessor, socket, { keepOpen: false });
  });
  echoed.close();
  for (const entry of detached) {
    for (const name of STREAM_NAMES) entry.streams[name]?.destroy();
  }
  return { _tag: "HandedOver", successor, detached, exits };
};

/** The failed successor is gone, so this server adopts its own processes again. */
const rollbackIncoming = (
  listener: HeldListener,
  detached: ReadonlyArray<Detached>,
  exits: Map<string, ProviderChildExit>,
): Incoming => {
  // Connections arriving from now on wait for this server's restart.
  listener.hold();
  const processes = new Map<string, IncomingProcess>();
  for (const entry of detached) {
    const pid = entry.process.child.pid ?? 0;
    const child = ProviderChild.adopt(pid, entry.streams);
    child.activate();
    const key = entry.process.key;
    const exited = exits.get(key);
    if (exited !== undefined) queueMicrotask(() => child.exited(exited));
    else if (entry.spawned !== undefined) {
      entry.spawned.once("exit", (code, signal) => child.exited({ code, signal }));
    } else parentExits.route(key, (exit) => child.exited(exit));
    processes.set(key, { key, child, state: entry.state });
  }
  return { listener, processes, confirm: undefined };
};

/** After a handover this process only relays exits of processes it still parents. */
const relayExits = (
  successor: NodeChildProcess.ChildProcess,
  detached: ReadonlyArray<Detached>,
  exits: Map<string, ProviderChildExit>,
): Promise<void> =>
  new Promise((resolve) => {
    const waiting = new Set(detached.map((entry) => entry.process.key));
    // The successor is this process's OS child; it must not keep this relay alive once it is done.
    const finish = () => {
      if (successor.connected) successor.disconnect();
      successor.unref();
      resolve();
    };
    const forward = (key: string, exit: ProviderChildExit) => {
      if (!waiting.delete(key)) return;
      if (successor.connected) successor.send({ t: "exit", key, ...exit } satisfies ToSuccessor);
      if (waiting.size === 0) finish();
    };
    // Without a successor the processes end as they would after any server exit.
    successor.once("disconnect", () => {
      successor.unref();
      resolve();
    });
    if (waiting.size === 0) return finish();
    for (const entry of detached) {
      const key = entry.process.key;
      const exited = exits.get(key);
      if (exited !== undefined) forward(key, exited);
      else if (entry.spawned !== undefined) {
        entry.spawned.once("exit", (code, signal) => forward(key, { code, signal }));
      } else parentExits.route(key, (exit) => forward(key, exit));
    }
  });

const listenForReloads = (
  stateDir: string,
  onRequest: (request: ReloadRequest) => Promise<ReloadResult>,
): Promise<NodeNet.Server> =>
  new Promise((resolve, reject) => {
    const path = handoverSocketPath(stateDir);
    // This server owns the T3 home, so a socket left here belongs to a server that is gone.
    NodeFS.rmSync(path, { force: true });
    let busy = false;
    const server = NodeNet.createServer((socket) => {
      let input = "";
      socket.setEncoding("utf8");
      socket.on("data", (chunk: string) => {
        input += chunk;
        const end = input.indexOf("\n");
        if (end < 0) return;
        const reply = (result: ReloadResult) => socket.end(`${JSON.stringify(result)}\n`);
        if (busy) return reply({ ok: false, error: "A reload is already in progress." });
        busy = true;
        let request: ReloadRequest;
        try {
          request = JSON.parse(input.slice(0, end)) as ReloadRequest;
        } catch {
          busy = false;
          return reply({ ok: false, error: "The reload request was not valid JSON." });
        }
        void onRequest(request).then(
          (result) => {
            busy = false;
            reply(result);
          },
          (error: unknown) => {
            busy = false;
            reply({ ok: false, error: String(error) });
          },
        );
      });
      socket.on("error", () => {});
    });
    server.once("error", reject);
    server.listen(path, () => {
      server.off("error", reject);
      NodeFS.chmodSync(path, 0o600);
      resolve(server);
    });
  });

/**
 * Runs the server so a reload can replace it with a new process that adopts its listener and
 * provider processes. Without a reload this is the plain server.
 */
export const serveReplaceable = Effect.fn("ServerHandover.serveReplaceable")(function* <E, R>(
  runServer: Effect.Effect<void, E, R>,
  stateDir: string,
) {
  let incoming = yield* Effect.promise(receiveFromPredecessor);
  for (;;) {
    const registry = yield* makeRegistry(incoming);
    const server = yield* runServer.pipe(
      Effect.provideService(ServerHandover, registry.shape),
      Effect.forkChild,
    );
    const served = yield* Effect.raceFirst(
      Deferred.await(registry.serving).pipe(Effect.as(true)),
      Fiber.await(server).pipe(Effect.as(false)),
    );
    if (!served) return yield* Fiber.join(server);
    if (incoming?.confirm !== undefined) {
      const confirmed = yield* Effect.tryPromise(incoming.confirm).pipe(Effect.result);
      if (confirmed._tag === "Failure") {
        yield* Effect.logError("Could not take over from the previous server", {
          cause: confirmed.failure,
        });
        // The predecessor rolls back once this process is gone.
        return yield* Fiber.interrupt(server).pipe(Effect.andThen(Effect.die(confirmed.failure)));
      }
      yield* Effect.logInfo("Took over from the previous server", {
        adoptedProcesses: registry.shape.adoptedKeys.size,
      });
    }
    const outcome = yield* Deferred.make<Exclude<HandOverOutcome, { _tag: "Refused" }>>();
    const runFork = Effect.runForkWith(yield* Effect.context<never>());
    const stopServer = () =>
      new Promise<void>((resolve) => {
        runFork(Fiber.interrupt(server)).addObserver(() => resolve());
      });
    const control = yield* Effect.tryPromise(() =>
      listenForReloads(stateDir, async (request) => {
        const result = await handOver(request, registry, stopServer);
        if (result._tag === "Refused") {
          runFork(Effect.logWarning("A server reload was refused", { cause: result.error }));
          return { ok: false, error: result.error.message };
        }
        runFork(Deferred.succeed(outcome, result));
        return result._tag === "HandedOver"
          ? { ok: true }
          : { ok: false, error: `Rolled back: ${result.error.message}` };
      }),
    ).pipe(Effect.result);
    if (control._tag === "Failure") {
      yield* Effect.logWarning("Server reloads are unavailable", { cause: control.failure });
    }
    const closeControl = Effect.sync(() => {
      if (control._tag === "Success") control.success.close();
    });
    yield* Fiber.await(server).pipe(Effect.onInterrupt(() => closeControl));
    // A server stopped for a successor ends here; only the handover outcome says what is next.
    if (!registry.handingOver) {
      yield* closeControl;
      return yield* Fiber.join(server);
    }
    const ended = yield* Deferred.await(outcome);
    yield* closeControl;
    if (ended._tag === "RolledBack") {
      yield* Effect.logError("A server reload failed; this server resumes", { cause: ended.error });
      incoming = ended.incoming;
      continue;
    }
    yield* Effect.logInfo("Handed over to the new server; relaying provider exits", {
      processes: ended.detached.length,
    });
    return yield* Effect.promise(() => relayExits(ended.successor, ended.detached, ended.exits));
  }
});
