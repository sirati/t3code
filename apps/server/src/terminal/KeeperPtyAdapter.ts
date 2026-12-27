// oxlint-disable effecttsgo/node-builtin-import -- Kept PTY terminals talk directly to t3-session-keeper over Unix sockets.
// oxlint-disable effecttsgo/global-timers -- Socket handshakes, probes, and detach waits bound native I/O with cleared timers.
import * as NodeChildProcess from "node:child_process";
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodeNet from "node:net";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeStringDecoder from "node:string_decoder";

import { AgentScope, type AgentScopeShape } from "@t3tools/shared/AgentScope";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as PtyAdapter from "@t3tools/shared/PtyAdapter";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as ServerConfig from "../config.ts";

const KEEP_SESSIONS_ENV = "T3CODE_KEEP_SESSIONS";
const SESSION_KEEPER_PATH_ENV = "T3CODE_SESSION_KEEPER_PATH";

const FRAME_STDIN = 0;
const FRAME_STDOUT = 1;
const FRAME_EXIT = 3;
const FRAME_SIGNAL = 4;
const FRAME_DETACH = 5;
const FRAME_DETACHED = 6;
const FRAME_ATTACH = 7;
const FRAME_PROBE = 8;
const FRAME_RESIZE = 9;
const FRAME_CHILD_PID = 10;
const FRAME_PTY_DEVICE = 11;

const START_TIMEOUT_MS = 10_000;
const HANDSHAKE_TIMEOUT_MS = 5_000;
const PROBE_TIMEOUT_MS = 2_000;
const DETACH_TIMEOUT_MS = 2_000;
const STOP_ESCALATION_MS = 1_000;
const STOP_CEILING_MS = 5_000;

const PROBE_FRAME = Buffer.from([FRAME_PROBE, 0, 0, 0, 0]);
const ATTACH_FRAME = Buffer.from([FRAME_ATTACH, 0, 0, 0, 0]);
const DETACH_FRAME = Buffer.from([FRAME_DETACH, 0, 0, 0, 0]);

const stateHash = (value: string) =>
  NodeCrypto.createHash("sha256").update(value).digest("hex").slice(0, 12);

const encodeFrame = (kind: number, payload?: Buffer): Buffer => {
  const len = payload?.length ?? 0;
  const frame = Buffer.allocUnsafe(5 + len);
  frame[0] = kind;
  frame.writeUInt32BE(len, 1);
  if (payload !== undefined && len > 0) {
    payload.copy(frame, 5);
  }
  return frame;
};

const encodeResizeFrame = (cols: number, rows: number): Buffer => {
  const clampedCols = Math.max(1, Math.min(65535, Math.trunc(cols) || 1));
  const clampedRows = Math.max(1, Math.min(65535, Math.trunc(rows) || 1));
  const payload = Buffer.allocUnsafe(4);
  payload.writeUInt16BE(clampedCols, 0);
  payload.writeUInt16BE(clampedRows, 2);
  return encodeFrame(FRAME_RESIZE, payload);
};

const resolveSignalNumber = (signal?: string): number => {
  const signals = NodeOS.constants.signals as Record<string, number | undefined>;
  if (signal !== undefined) {
    const resolved = signals[signal];
    if (typeof resolved === "number" && resolved > 0) {
      return resolved;
    }
  }
  return signals.SIGTERM ?? 15;
};

const encodeSignalFrame = (signal?: string): Buffer => {
  const payload = Buffer.allocUnsafe(4);
  payload.writeInt32BE(resolveSignalNumber(signal), 0);
  return encodeFrame(FRAME_SIGNAL, payload);
};

class FrameDecoder {
  private remainder: Buffer<ArrayBufferLike> | null = null;

  push(chunk: Buffer, onFrame: (kind: number, payload: Buffer) => void): void {
    const data = this.remainder === null ? chunk : Buffer.concat([this.remainder, chunk]);
    this.remainder = null;
    let offset = 0;

    while (offset + 5 <= data.length) {
      const kind = data[offset]!;
      const len = data.readUInt32BE(offset + 1);
      if (offset + 5 + len > data.length) {
        break;
      }
      const payload = data.subarray(offset + 5, offset + 5 + len);
      offset += 5 + len;
      onFrame(kind, payload);
    }

    if (offset < data.length) {
      this.remainder = Buffer.from(data.subarray(offset));
    }
  }
}

interface KeeperPtyDetachResult {
  readonly detached: boolean;
  readonly exited: boolean;
  readonly drainedData: string;
}

export interface KeeperPtyProcess extends PtyAdapter.PtyProcess {
  readonly keeperSocket: string;
  readonly keeperUnit: string | undefined;
  readonly detach: () => Promise<KeeperPtyDetachResult>;
}

export const isKeeperPtyProcess = (process: PtyAdapter.PtyProcess): process is KeeperPtyProcess =>
  typeof (process as Partial<KeeperPtyProcess>).keeperSocket === "string" &&
  typeof (process as Partial<KeeperPtyProcess>).detach === "function";

interface TerminalKeeperProbeResult {
  readonly alive: boolean;
  readonly childPid?: number | undefined;
}

export interface TerminalKeeperController {
  readonly keeperPath: string;
  readonly recordsDir: string;
  readonly socketDir: string;
  readonly socketPrefix: string;
  readonly attach: (input: {
    readonly socket: string;
    readonly unit?: string | undefined;
  }) => Effect.Effect<KeeperPtyProcess, PtyAdapter.PtySpawnError>;
  readonly probe: (socket: string) => Effect.Effect<TerminalKeeperProbeResult>;
  readonly stopSocket: (socket: string) => Effect.Effect<void>;
  readonly isIssuedSocket?: (socket: string) => boolean;
}

export type KeeperPtyAdapterService = PtyAdapter.PtyAdapter["Service"] & {
  readonly keeper: TerminalKeeperController;
};

export const isKeeperPtyAdapter = (
  adapter: PtyAdapter.PtyAdapter["Service"],
): adapter is KeeperPtyAdapterService =>
  typeof (adapter as Partial<KeeperPtyAdapterService>).keeper === "object" &&
  (adapter as Partial<KeeperPtyAdapterService>).keeper !== null;

class KeeperPtyProcessImpl implements KeeperPtyProcess {
  readonly keeperSocket: string;
  readonly keeperUnit: string | undefined;
  private _pid: number;
  private _device: string | undefined;
  private readonly socket: NodeNet.Socket;
  private readonly decoder = new NodeStringDecoder.StringDecoder("utf8");
  private readonly frameDecoder = new FrameDecoder();
  private readonly dataListeners = new Set<(data: string) => void>();
  private readonly exitListeners = new Set<(event: PtyAdapter.PtyExitEvent) => void>();
  private readonly pendingData: Array<string> = [];
  private exitEvent: PtyAdapter.PtyExitEvent | undefined;
  private detaching = false;
  private detached = false;
  private detachPromise: Promise<KeeperPtyDetachResult> | undefined;
  private detachChunks: Array<string> | null = null;
  private resolveDetach: ((result: KeeperPtyDetachResult) => void) | null = null;
  private detachTimer: ReturnType<typeof setTimeout> | undefined;

  constructor(input: {
    readonly socket: NodeNet.Socket;
    readonly socketPath: string;
    readonly unit: string | undefined;
    readonly onHandshakeReady: (process: KeeperPtyProcessImpl) => void;
    readonly onHandshakeError: (error: Error) => void;
  }) {
    this.socket = input.socket;
    this.keeperSocket = input.socketPath;
    this.keeperUnit = input.unit;
    this._pid = 0;

    let handshakeSettled = false;
    const settleReady = () => {
      if (handshakeSettled) return;
      handshakeSettled = true;
      input.onHandshakeReady(this);
    };
    const settleError = (error: Error) => {
      if (handshakeSettled) return;
      handshakeSettled = true;
      input.onHandshakeError(error);
    };

    const emitDecodedData = (text: string) => {
      if (text.length === 0) return;
      if (this.detachChunks !== null) {
        this.detachChunks.push(text);
        return;
      }
      if (this.dataListeners.size === 0) {
        this.pendingData.push(text);
        return;
      }
      for (const listener of this.dataListeners) {
        listener(text);
      }
    };

    const finishDetach = (result: KeeperPtyDetachResult) => {
      if (this.detachTimer !== undefined) {
        clearTimeout(this.detachTimer);
        this.detachTimer = undefined;
      }
      const resolve = this.resolveDetach;
      this.resolveDetach = null;
      this.detachChunks = null;
      if (!this.socket.destroyed) {
        this.socket.destroy();
      }
      resolve?.(result);
    };

    const recordExit = (event: PtyAdapter.PtyExitEvent) => {
      if (this.exitEvent !== undefined) return;
      const tail = this.decoder.end();
      emitDecodedData(tail);
      this.exitEvent = event;
      if (this.resolveDetach !== null) {
        finishDetach({
          detached: false,
          exited: true,
          drainedData: this.detachChunks?.join("") ?? "",
        });
        return;
      }
      for (const listener of this.exitListeners) {
        listener(event);
      }
      this.exitListeners.clear();
    };

    this.socket.on("data", (chunk: Buffer) => {
      this.frameDecoder.push(chunk, (kind, payload) => {
        switch (kind) {
          case FRAME_CHILD_PID: {
            if (payload.length >= 4) {
              this._pid = payload.readInt32BE(0);
            }
            break;
          }
          case FRAME_PTY_DEVICE: {
            const path = payload.toString("utf8");
            if (path.length > 0) {
              this._device = path;
            }
            if (this._pid > 0) {
              settleReady();
            }
            break;
          }
          case FRAME_STDOUT: {
            if (this._pid > 0) {
              settleReady();
            }
            emitDecodedData(this.decoder.write(payload));
            break;
          }
          case FRAME_EXIT: {
            if (this._pid > 0) {
              settleReady();
            }
            const code = payload.length >= 4 ? payload.readInt32BE(0) : -1;
            const rawSignal = payload.length >= 8 ? payload.readInt32BE(4) : 0;
            recordExit({
              exitCode: rawSignal !== 0 ? 0 : code,
              signal: rawSignal !== 0 ? rawSignal : null,
            });
            break;
          }
          case FRAME_DETACHED: {
            this.detached = true;
            finishDetach({
              detached: true,
              exited: false,
              drainedData: this.detachChunks?.join("") ?? "",
            });
            break;
          }
        }
      });
    });

    this.socket.on("error", (error) => {
      settleError(error);
      if (this.resolveDetach !== null) {
        finishDetach({
          detached: this.detached,
          exited: this.exitEvent !== undefined,
          drainedData: this.detachChunks?.join("") ?? "",
        });
      }
    });

    this.socket.on("close", () => {
      settleError(new Error("Session keeper socket closed before PTY handshake completed."));
      if (this.resolveDetach !== null) {
        finishDetach({
          detached: this.detached,
          exited: this.exitEvent !== undefined,
          drainedData: this.detachChunks?.join("") ?? "",
        });
        return;
      }
      if (!this.detached && !this.detaching && this.exitEvent === undefined) {
        recordExit({ exitCode: 1, signal: null });
      }
    });
  }

  get pid(): number {
    return this._pid;
  }

  get device(): string | undefined {
    return this._device;
  }

  write(data: string | Buffer): void {
    if (this.detached || this.detaching || this.exitEvent !== undefined || this.socket.destroyed) {
      return;
    }
    const payload = typeof data === "string" ? Buffer.from(data, "utf8") : data;
    this.socket.write(encodeFrame(FRAME_STDIN, payload));
  }

  resize(cols: number, rows: number): void {
    if (this.detached || this.detaching || this.exitEvent !== undefined || this.socket.destroyed) {
      return;
    }
    this.socket.write(encodeResizeFrame(cols, rows));
  }

  kill(signal?: string): void {
    if (this.detached || this.detaching || this.exitEvent !== undefined || this.socket.destroyed) {
      return;
    }
    this.socket.write(encodeSignalFrame(signal));
  }

  onData(callback: (data: string) => void): () => void {
    this.dataListeners.add(callback);
    if (this.pendingData.length > 0) {
      for (const chunk of this.pendingData.splice(0)) {
        callback(chunk);
      }
    }
    return () => {
      this.dataListeners.delete(callback);
    };
  }

  onExit(callback: (event: PtyAdapter.PtyExitEvent) => void): () => void {
    if (this.exitEvent !== undefined) {
      callback(this.exitEvent);
      return () => {};
    }
    this.exitListeners.add(callback);
    return () => {
      this.exitListeners.delete(callback);
    };
  }

  detach(): Promise<KeeperPtyDetachResult> {
    if (this.detachPromise !== undefined) {
      return this.detachPromise;
    }
    if (this.detached) {
      return Promise.resolve({ detached: true, exited: false, drainedData: "" });
    }
    if (this.exitEvent !== undefined) {
      return Promise.resolve({
        detached: false,
        exited: true,
        drainedData: this.pendingData.splice(0).join(""),
      });
    }
    this.detaching = true;
    this.detachChunks = this.pendingData.splice(0);
    this.dataListeners.clear();
    this.exitListeners.clear();

    this.detachPromise = new Promise<KeeperPtyDetachResult>((resolve) => {
      this.resolveDetach = resolve;
      this.detachTimer = setTimeout(() => {
        const pendingResolve = this.resolveDetach;
        this.resolveDetach = null;
        const drained = this.detachChunks?.join("") ?? "";
        this.detachChunks = null;
        if (!this.socket.destroyed) {
          this.socket.destroy();
        }
        pendingResolve?.({ detached: false, exited: false, drainedData: drained });
      }, DETACH_TIMEOUT_MS);
      this.detachTimer.unref?.();

      if (this.socket.destroyed) {
        const pendingResolve = this.resolveDetach;
        this.resolveDetach = null;
        if (this.detachTimer !== undefined) {
          clearTimeout(this.detachTimer);
          this.detachTimer = undefined;
        }
        const drained = this.detachChunks?.join("") ?? "";
        this.detachChunks = null;
        pendingResolve?.({ detached: false, exited: false, drainedData: drained });
        return;
      }

      this.socket.write(DETACH_FRAME);
    });

    return this.detachPromise;
  }
}

const connectKeeperPtySocket = (input: {
  readonly socketPath: string;
  readonly unit: string | undefined;
  readonly onClose?: () => void;
}): Promise<KeeperPtyProcess> =>
  new Promise((resolve, reject) => {
    const socket = NodeNet.createConnection(input.socketPath);
    if (input.onClose !== undefined) {
      socket.once("close", input.onClose);
    }
    let settled = false;
    let timer: ReturnType<typeof setTimeout> | undefined;

    const finishSuccess = (process: KeeperPtyProcessImpl) => {
      if (settled) return;
      settled = true;
      if (timer !== undefined) {
        clearTimeout(timer);
        timer = undefined;
      }
      resolve(process);
    };

    const finishError = (error: Error) => {
      if (settled) return;
      settled = true;
      if (timer !== undefined) {
        clearTimeout(timer);
        timer = undefined;
      }
      if (!socket.destroyed) {
        socket.destroy();
      }
      reject(error);
    };

    timer = setTimeout(() => {
      finishError(new Error("Timed out waiting for PTY session keeper handshake."));
    }, HANDSHAKE_TIMEOUT_MS);
    timer.unref?.();

    void new KeeperPtyProcessImpl({
      socket,
      socketPath: input.socketPath,
      unit: input.unit,
      onHandshakeReady: finishSuccess,
      onHandshakeError: finishError,
    });

    socket.once("connect", () => {
      socket.write(ATTACH_FRAME);
    });
  });

const probeKeeperPtySocket = (socketPath: string): Promise<TerminalKeeperProbeResult> =>
  new Promise((resolve) => {
    let settled = false;
    const decoder = new FrameDecoder();
    const socket = NodeNet.createConnection(socketPath);
    let timer: ReturnType<typeof setTimeout> | undefined;

    const finish = (result: TerminalKeeperProbeResult) => {
      if (settled) return;
      settled = true;
      if (timer !== undefined) {
        clearTimeout(timer);
        timer = undefined;
      }
      if (!socket.destroyed) {
        socket.destroy();
      }
      resolve(result);
    };

    timer = setTimeout(() => finish({ alive: false }), PROBE_TIMEOUT_MS);
    timer.unref?.();

    socket.once("connect", () => {
      socket.write(PROBE_FRAME);
    });
    socket.on("data", (chunk: Buffer) => {
      decoder.push(chunk, (kind, payload) => {
        if (kind === FRAME_PROBE) {
          const childPid = payload.length >= 4 ? payload.readInt32BE(0) : undefined;
          finish({ alive: true, ...(childPid !== undefined && childPid > 0 ? { childPid } : {}) });
        }
      });
    });
    socket.once("error", () => finish({ alive: false }));
    socket.once("close", () => finish({ alive: false }));
  });

const stopKeeperPtySocket = (socketPath: string): Promise<void> =>
  new Promise((resolve) => {
    let settled = false;
    const decoder = new FrameDecoder();
    const socket = NodeNet.createConnection(socketPath);
    let escalateTimer: ReturnType<typeof setTimeout> | undefined;
    let ceilingTimer: ReturnType<typeof setTimeout> | undefined;

    const finish = (removeStaleSocket: boolean) => {
      if (settled) return;
      settled = true;
      if (escalateTimer !== undefined) {
        clearTimeout(escalateTimer);
        escalateTimer = undefined;
      }
      if (ceilingTimer !== undefined) {
        clearTimeout(ceilingTimer);
        ceilingTimer = undefined;
      }
      if (!socket.destroyed) {
        socket.destroy();
      }
      if (removeStaleSocket) {
        try {
          NodeFS.rmSync(socketPath, { force: true });
        } catch {
          // Best-effort stale socket cleanup.
        }
      }
      resolve();
    };

    ceilingTimer = setTimeout(() => finish(false), STOP_CEILING_MS);
    ceilingTimer.unref?.();

    socket.once("connect", () => {
      socket.write(ATTACH_FRAME);
      socket.write(encodeSignalFrame("SIGHUP"));
      socket.write(encodeSignalFrame("SIGTERM"));
      escalateTimer = setTimeout(() => {
        if (!socket.destroyed) {
          socket.write(encodeSignalFrame("SIGKILL"));
        }
      }, STOP_ESCALATION_MS);
      escalateTimer.unref?.();
    });

    socket.on("data", (chunk: Buffer) => {
      decoder.push(chunk, (kind) => {
        if (kind === FRAME_EXIT) {
          finish(false);
        }
      });
    });

    socket.once("error", () => finish(true));
    socket.once("close", () => finish(false));
  });

const startKeeperDaemon = (input: {
  readonly keeperPath: string;
  readonly socketPath: string;
  readonly command: string;
  readonly args: ReadonlyArray<string>;
  readonly cwd: string;
  readonly env: NodeJS.ProcessEnv;
}): Promise<void> =>
  new Promise((resolve, reject) => {
    NodeChildProcess.execFile(
      input.keeperPath,
      ["pty-start", input.socketPath, "--", input.command, ...input.args],
      {
        cwd: input.cwd,
        env: input.env,
        timeout: START_TIMEOUT_MS,
      },
      (error, _stdout, stderr) => {
        if (error !== null) {
          const detail = stderr.trim();
          reject(new Error(detail.length > 0 ? detail : error.message));
          return;
        }
        resolve();
      },
    );
  });

const isExecutableFile = (candidate: string): boolean => {
  try {
    const stat = NodeFS.statSync(candidate);
    if (!stat.isFile()) return false;
    NodeFS.accessSync(candidate, NodeFS.constants.X_OK);
    return true;
  } catch {
    return false;
  }
};

export const resolveTerminalKeeperPath = (
  environment: NodeJS.ProcessEnv,
  platform: NodeJS.Platform,
): string | undefined => {
  if (platform === "win32" || environment[KEEP_SESSIONS_ENV] !== "1") {
    return undefined;
  }
  const configured = environment[SESSION_KEEPER_PATH_ENV]?.trim();
  if (configured !== undefined && configured.length > 0) {
    return isExecutableFile(configured) ? configured : undefined;
  }
  const bundledCandidates = [
    NodePath.resolve(
      import.meta.dirname,
      "../../../../native/session-keeper/target/release/t3-session-keeper",
    ),
    NodePath.resolve(NodePath.dirname(process.execPath), "t3-session-keeper"),
  ];
  for (const candidate of bundledCandidates) {
    if (isExecutableFile(candidate)) {
      return candidate;
    }
  }
  return undefined;
};

interface MakeKeeperPtyAdapterOptions {
  readonly keeperPath: string;
  readonly stateDir: string;
  readonly runtimeDir?: string | undefined;
  readonly agentScope: AgentScopeShape;
}

export const makeKeeperPtyAdapter = (
  options: MakeKeeperPtyAdapterOptions,
): KeeperPtyAdapterService => {
  const recordsDir = NodePath.join(options.stateDir, "kept-terminals");
  const runtimeDir = options.runtimeDir?.trim();
  const socketDir =
    runtimeDir !== undefined && runtimeDir.length > 0 ? runtimeDir : NodeOS.tmpdir();
  const socketPrefix = `t3-term-keeper-${stateHash(options.stateDir)}-`;
  const issuedSockets = new Set<string>();

  const attach: TerminalKeeperController["attach"] = Effect.fn("KeeperPtyAdapter.attach")(
    function* (input) {
      return yield* Effect.tryPromise({
        try: () =>
          connectKeeperPtySocket({
            socketPath: input.socket,
            unit: input.unit,
          }),
        catch: (cause) =>
          new PtyAdapter.PtySpawnError({
            adapter: "session-keeper",
            cause,
          }),
      });
    },
  );

  const probe: TerminalKeeperController["probe"] = Effect.fn("KeeperPtyAdapter.probe")(
    function* (socket) {
      return yield* Effect.promise(() => probeKeeperPtySocket(socket));
    },
  );

  const stopSocket: TerminalKeeperController["stopSocket"] = Effect.fn(
    "KeeperPtyAdapter.stopSocket",
  )(function* (socket) {
    yield* Effect.promise(() => stopKeeperPtySocket(socket));
  });

  const spawn: PtyAdapter.PtyAdapter["Service"]["spawn"] = Effect.fn("KeeperPtyAdapter.spawn")(
    function* (input) {
      const cols = Math.max(1, Math.min(65535, Math.trunc(input.cols) || 120));
      const rows = Math.max(1, Math.min(65535, Math.trunc(input.rows) || 30));
      const socketPath = NodePath.join(
        socketDir,
        `${socketPrefix}${NodeCrypto.randomBytes(8).toString("hex")}.sock`,
      );
      const env =
        input.env["TERM"] === undefined ? { ...input.env, TERM: "xterm-256color" } : input.env;

      const scoped = yield* options.agentScope.wrap({
        command: options.keeperPath,
        args: [
          "pty-serve",
          socketPath,
          String(cols),
          String(rows),
          "--",
          input.shell,
          ...(input.args ?? []),
        ],
        name: "terminal",
        env,
        survivesRestart: true,
      });

      issuedSockets.add(socketPath);
      yield* Effect.tryPromise({
        try: () =>
          startKeeperDaemon({
            keeperPath: options.keeperPath,
            socketPath,
            command: scoped.command,
            args: scoped.args,
            cwd: input.cwd,
            env,
          }),
        catch: (cause) =>
          new PtyAdapter.PtySpawnError({
            adapter: "session-keeper",
            shell: input.shell,
            cause,
          }),
      }).pipe(
        Effect.onError(() => Effect.sync(() => void issuedSockets.delete(socketPath))),
        Effect.onInterrupt(() => Effect.sync(() => void issuedSockets.delete(socketPath))),
      );

      return yield* Effect.tryPromise({
        try: () =>
          connectKeeperPtySocket({
            socketPath,
            unit: scoped.unit,
            onClose: () => void issuedSockets.delete(socketPath),
          }),
        catch: (cause) =>
          new PtyAdapter.PtySpawnError({
            adapter: "session-keeper",
            shell: input.shell,
            cause,
          }),
      }).pipe(
        Effect.onError(() =>
          Effect.sync(() => void issuedSockets.delete(socketPath)).pipe(
            Effect.andThen(stopSocket(socketPath)),
          ),
        ),
        Effect.onInterrupt(() =>
          Effect.sync(() => void issuedSockets.delete(socketPath)).pipe(
            Effect.andThen(stopSocket(socketPath)),
          ),
        ),
      );
    },
  );

  return {
    spawn,
    keeper: {
      keeperPath: options.keeperPath,
      recordsDir,
      socketDir,
      socketPrefix,
      attach,
      probe,
      stopSocket,
      isIssuedSocket: (socket) => issuedSockets.has(socket),
    },
  };
};

const make = Effect.fn("KeeperPtyAdapter.make")(function* () {
  const fallback = yield* PtyAdapter.PtyAdapter;
  const platform = yield* HostProcess.Platform;
  const environment = yield* HostProcess.Environment;
  const keeperPath = resolveTerminalKeeperPath(environment, platform);
  if (keeperPath === undefined) {
    if (platform !== "win32" && environment[KEEP_SESSIONS_ENV] === "1") {
      yield* Effect.logWarning(
        "Session keeper binary unavailable; falling back to non-persistent node-pty terminals",
      );
    }
    return fallback;
  }
  const config = yield* ServerConfig.ServerConfig;
  const agentScope = yield* AgentScope;
  return makeKeeperPtyAdapter({
    keeperPath,
    stateDir: config.stateDir,
    runtimeDir: environment.XDG_RUNTIME_DIR,
    agentScope,
  });
});

export const layer = Layer.effect(PtyAdapter.PtyAdapter, make());
