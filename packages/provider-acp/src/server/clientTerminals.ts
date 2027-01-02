import { LISTENER_OWNER_ENV, listenerOwner } from "@t3tools/provider-core/server/listenerOwner";
import * as Channel from "effect/Channel";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import * as EffectAcpErrors from "effect-acp/errors";
import type * as EffectAcpSchema from "effect-acp/compat";
import * as NodeBuffer from "node:buffer";
import * as HostProcess from "@t3tools/shared/HostProcess";
import { gitForWindowsBash, SpawnExecutableResolution } from "@t3tools/shared/shell";

const MAX_LIVE_TERMINALS = 16;
const MAX_UNRELEASED_TERMINALS = 64;
const MAX_RETAINED_TERMINALS = 32;
const MAX_RETAINED_OUTPUT_BYTES = 16 * 1024 * 1024;
const DEFAULT_OUTPUT_BYTE_LIMIT = 4 * 1024 * 1024;
const MAX_OUTPUT_BYTE_LIMIT = 8 * 1024 * 1024;
const OUTPUT_DRAIN_GRACE = "1 second";

const terminalRequestError = (message: string, cause?: unknown) =>
  EffectAcpErrors.AcpRequestError.internalError(
    message,
    undefined,
    cause === undefined ? {} : { cause },
  );

const EMPTY_CHUNK = new Uint8Array(0);

interface OutputBufferState {
  chunks: Array<Uint8Array>;
  start: number;
  bytes: number;
  truncated: boolean;
  readonly limit: number;
}

function trimOutputStart(state: OutputBufferState, bytes: number): void {
  let remaining = Math.min(bytes, state.bytes);
  while (remaining > 0) {
    const head = state.chunks[state.start]!;
    if (head.byteLength <= remaining) {
      // Release the bytes immediately and let Buffer.concat skip the empty slots.
      state.chunks[state.start++] = EMPTY_CHUNK;
      state.bytes -= head.byteLength;
      remaining -= head.byteLength;
    } else {
      state.chunks[state.start] = head.subarray(remaining);
      state.bytes -= remaining;
      remaining = 0;
    }
    state.truncated = true;
  }
  if (state.start * 2 >= state.chunks.length) {
    state.chunks = state.chunks.slice(state.start);
    state.start = 0;
  }
}

function appendOutput(state: OutputBufferState, chunk: Uint8Array): void {
  state.chunks.push(chunk);
  state.bytes += chunk.byteLength;
  // The spec requires truncation from the beginning of the output.
  if (state.bytes > state.limit) trimOutputStart(state, state.bytes - state.limit);
}

function readOutput(state: OutputBufferState): string {
  let combined: Uint8Array = NodeBuffer.Buffer.concat(state.chunks, state.bytes);
  if (state.truncated) {
    // The spec requires truncation at a UTF-8 character boundary.
    let start = 0;
    while (start < combined.byteLength && (combined[start]! & 0b1100_0000) === 0b1000_0000) {
      start += 1;
    }
    combined = combined.subarray(start);
  }
  return NodeBuffer.Buffer.from(combined).toString("utf8");
}

function terminalExitSignal(error: unknown): string | null {
  const cause = error instanceof Error ? error.cause : undefined;
  const message =
    cause instanceof Error ? cause.message : error instanceof Error ? error.message : "";
  return message.match(/signal: '([^']+)'/u)?.[1] ?? null;
}

const DETACHED_EXIT_CODE = 75;
const NO_SESSION_EXIT_CODE = 125;
const DETACH_WAIT_GRACE = "3 seconds";

export interface AcpTerminalOutputSnapshot {
  readonly output: string;
  readonly truncated: boolean;
  readonly exitStatus: EffectAcpSchema.TerminalExitStatus | undefined;
}

export interface AcpClientTerminalSnapshot {
  readonly terminalId: string;
  readonly sessionId: string;
  readonly commandLine: string;
  readonly socket?: string | null;
  readonly unit?: string | null;
  readonly output: string;
  readonly truncated: boolean;
  readonly limit: number;
  readonly exitStatus?: {
    readonly exitCode: number | null;
    readonly signal: string | null;
  };
  readonly released: boolean;
}

export interface AcpClientTerminalKeeper {
  readonly keeperPath: string;
  readonly socketForTerminal: (terminalId: string) => string;
  readonly wrapSurvivingCommand?: (input: {
    readonly command: string;
    readonly args: ReadonlyArray<string>;
    readonly env: NodeJS.ProcessEnv;
    readonly terminalId: string;
  }) => Effect.Effect<{
    readonly command: string;
    readonly args: ReadonlyArray<string>;
    readonly unit?: string | undefined;
  }>;
  readonly stopUnit?: (unit: string) => Effect.Effect<void>;
  readonly isSocketAlive?: (socket: string) => Promise<boolean>;
}

interface ManagedAcpTerminal {
  readonly terminalId: string;
  readonly sessionId: string;
  readonly commandLine: string;
  readonly buffer: OutputBufferState;
  readonly exit: Deferred.Deferred<EffectAcpSchema.WaitForTerminalExitResponse>;
  readonly kill: Effect.Effect<void>;
  readonly dispose: Effect.Effect<void>;
  readonly pid?: number | undefined;
  readonly socket?: string | undefined;
  readonly unit?: string | null | undefined;
  readonly launcherExited?: Promise<void> | undefined;
  detached: boolean;
  exitStatus: EffectAcpSchema.TerminalExitStatus | undefined;
  released: boolean;
}

export interface AcpClientTerminals {
  readonly create: (
    request: EffectAcpSchema.CreateTerminalRequest,
  ) => Effect.Effect<EffectAcpSchema.CreateTerminalResponse, EffectAcpErrors.AcpRequestError>;
  readonly output: (
    request: EffectAcpSchema.TerminalOutputRequest,
  ) => Effect.Effect<EffectAcpSchema.TerminalOutputResponse, EffectAcpErrors.AcpRequestError>;
  readonly waitForExit: (
    request: EffectAcpSchema.WaitForTerminalExitRequest,
  ) => Effect.Effect<EffectAcpSchema.WaitForTerminalExitResponse, EffectAcpErrors.AcpRequestError>;
  readonly kill: (
    request: EffectAcpSchema.KillTerminalRequest,
  ) => Effect.Effect<EffectAcpSchema.KillTerminalResponse, EffectAcpErrors.AcpRequestError>;
  readonly release: (
    request: EffectAcpSchema.ReleaseTerminalRequest,
  ) => Effect.Effect<EffectAcpSchema.ReleaseTerminalResponse, EffectAcpErrors.AcpRequestError>;
  /** Buffered output for embedded tool-call content; survives release. */
  readonly readOutputSnapshot: (
    sessionId: string,
    terminalId: string,
  ) => AcpTerminalOutputSnapshot | undefined;
  readonly readCommandLine: (terminalId: string) => string | undefined;
  readonly hasLiveTerminals: () => boolean;
  readonly detachLiveNow: () => void;
  readonly detachAll: Effect.Effect<void>;
  readonly snapshot: () => ReadonlyArray<AcpClientTerminalSnapshot>;
  readonly restoreSnapshot: (
    snapshots: ReadonlyArray<AcpClientTerminalSnapshot>,
  ) => Effect.Effect<void>;
  readonly disposeAll: Effect.Effect<void>;
}

export interface AcpClientTerminalsOptions {
  /** Devin sends shell source in command, rather than an executable plus args. */
  readonly shellCommands?: boolean | undefined;
  readonly defaultCwd: string;
  /** The provider session these terminals close with. */
  readonly providerSessionId: string;
  readonly environment?: NodeJS.ProcessEnv | undefined;
  readonly environmentForSession?:
    | ((sessionId: string) => NodeJS.ProcessEnv | undefined)
    | undefined;
  readonly forceKillAfter?: Duration.Input | undefined;
  /** Optional session-keeper bridge so client terminals survive smooth server reloads. */
  readonly keeper?: AcpClientTerminalKeeper | undefined;
}

function acpTerminalCommand(input: {
  readonly request: EffectAcpSchema.CreateTerminalRequest;
  readonly shellCommands?: boolean | undefined;
  /** Windows only: the shell source runs here instead of Node's cmd.exe. */
  readonly posixShell: string | undefined;
  readonly defaultCwd: string;
  readonly environment: NodeJS.ProcessEnv;
  readonly forceKillAfter: Duration.Input;
}) {
  const options: ChildProcess.CommandOptions = {
    cwd: input.request.cwd ?? input.defaultCwd,
    env: input.environment,
    // ACP has no request to write or close stdin, so a pipe would leave readers waiting forever.
    stdin: "ignore",
    forceKillAfter: input.forceKillAfter,
  };
  const isShellSource = input.shellCommands === true && (input.request.args?.length ?? 0) === 0;
  if (isShellSource && input.posixShell !== undefined) {
    // Native tools write in the console code page and output is decoded as UTF-8. The spawner
    // hides the window, so each terminal has its own console and the change stays inside it.
    const source = `chcp.com 65001 >/dev/null 2>&1\n${input.request.command}`;
    return ChildProcess.make(input.posixShell, ["-c", source], options);
  }
  return ChildProcess.make(input.request.command, input.request.args ?? [], {
    ...options,
    shell: isShellSource,
  });
}

// Windows variable names are case-insensitive and Node passes only one spelling to the child,
// so a later layer's `Path` must replace an earlier `PATH` rather than sit beside it.
function mergeEnvironments(
  isWindows: boolean,
  layers: ReadonlyArray<Iterable<readonly [string, string | undefined]>>,
) {
  const variables = new Map<string, readonly [string, string | undefined]>();
  for (const layer of layers) {
    for (const [name, value] of layer) {
      variables.set(isWindows ? name.toUpperCase() : name, [name, value]);
    }
  }
  return Object.fromEntries(variables.values());
}

export const makeAcpClientTerminals = Effect.fn("makeAcpClientTerminals")(function* (
  options: AcpClientTerminalsOptions,
): Effect.fn.Return<AcpClientTerminals, never, ChildProcessSpawner.ChildProcessSpawner> {
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const forceKillAfter = options.forceKillAfter ?? "5 seconds";
  const isWindows = yield* HostProcess.isWindows;
  const resolveExecutable = yield* SpawnExecutableResolution;
  const creationPermit = yield* Semaphore.make(1);
  const terminals = new Map<string, ManagedAcpTerminal>();
  let nextTerminalNumber = 1;

  const enforceTotalOutputLimit = (): void => {
    let excess =
      Array.from(terminals.values()).reduce((total, terminal) => total + terminal.buffer.bytes, 0) -
      MAX_RETAINED_OUTPUT_BYTES;
    if (excess <= 0) return;
    // Released snapshots can still render tool cards, but only unreleased
    // handles can answer terminal/output. Keep creation order within each group.
    for (const released of [true, false]) {
      for (const terminal of terminals.values()) {
        if (terminal.released !== released) continue;
        const before = terminal.buffer.bytes;
        trimOutputStart(terminal.buffer, excess);
        excess -= before - terminal.buffer.bytes;
        if (excess <= 0) return;
      }
    }
  };

  const pruneReleasedSnapshots = (): void => {
    const released = Array.from(terminals.values()).filter((terminal) => terminal.released);
    let retainedBytes = released.reduce((total, terminal) => total + terminal.buffer.bytes, 0);
    while (released.length > MAX_RETAINED_TERMINALS || retainedBytes > MAX_RETAINED_OUTPUT_BYTES) {
      const terminal = released.shift();
      if (terminal === undefined) break;
      retainedBytes -= terminal.buffer.bytes;
      terminals.delete(terminal.terminalId);
    }
  };

  const requireTerminal = (
    sessionId: string,
    terminalId: string,
    operation: string,
  ): Effect.Effect<ManagedAcpTerminal, EffectAcpErrors.AcpRequestError> => {
    const terminal = terminals.get(terminalId);
    if (terminal === undefined || terminal.sessionId !== sessionId || terminal.released) {
      return Effect.fail(
        terminalRequestError(`ACP ${operation} received an unknown terminal ID '${terminalId}'.`),
      );
    }
    return Effect.succeed(terminal);
  };

  const attachTerminalProcess = Effect.fnUntraced(function* (params: {
    readonly terminalId: string;
    readonly sessionId: string;
    readonly commandLine: string;
    readonly buffer: OutputBufferState;
    readonly child: ChildProcessSpawner.ChildProcessHandle;
    readonly terminalScope: Scope.Closeable;
    readonly socket?: string | undefined;
    readonly unit?: string | null | undefined;
    readonly released: boolean;
  }) {
    const { child, terminalScope, socket, unit } = params;
    let resolveLauncherExited = () => {};
    const launcherExited = new Promise<void>((resolve) => {
      resolveLauncherExited = resolve;
    });
    const record: ManagedAcpTerminal = {
      terminalId: params.terminalId,
      sessionId: params.sessionId,
      commandLine: params.commandLine,
      buffer: params.buffer,
      exit: yield* Deferred.make<EffectAcpSchema.WaitForTerminalExitResponse>(),
      // The spawner only applies the command's forceKillAfter on scope close;
      // an explicit kill must pass it or a SIGTERM-ignoring command never exits.
      kill: child.kill({ forceKillAfter }).pipe(Effect.ignore),
      dispose: Scope.close(terminalScope, Exit.void).pipe(Effect.ignore),
      pid: Number(child.pid),
      ...(socket === undefined ? {} : { socket }),
      ...(unit === undefined ? {} : { unit }),
      launcherExited,
      detached: false,
      exitStatus: undefined,
      released: params.released,
    };
    terminals.set(params.terminalId, record);

    const pump = (stream: typeof child.stdout) =>
      stream.pipe(
        // Keep each pipe's UTF-8 decoder independent and preserve literal BOMs.
        Stream.pipeThroughChannel(Channel.decodeText("utf-8", { ignoreBOM: true })),
        Stream.encodeText,
        Stream.runForEach((chunk) =>
          Effect.sync(() => {
            appendOutput(record.buffer, chunk);
            enforceTotalOutputLimit();
          }),
        ),
        Effect.ignore,
      );
    const stdoutPump = yield* Effect.forkDetach(pump(child.stdout));
    const stderrPump = yield* Effect.forkDetach(pump(child.stderr));
    yield* Effect.forkDetach(
      child.exitCode.pipe(
        Effect.match({
          onFailure: (error) => ({ exitCode: null, signal: terminalExitSignal(error) }),
          onSuccess: (code) => ({ exitCode: Number(code), signal: null }),
        }),
        Effect.flatMap((rawStatus) =>
          Effect.all([Fiber.join(stdoutPump), Fiber.join(stderrPump)], {
            discard: true,
          }).pipe(
            // A background child can inherit the pipes and hold them open indefinitely.
            Effect.timeoutOption(OUTPUT_DRAIN_GRACE),
            Effect.andThen(
              Effect.gen(function* () {
                resolveLauncherExited();
                const isKeeperDetach =
                  record.detached &&
                  (rawStatus.exitCode === DETACHED_EXIT_CODE || rawStatus.signal === "SIGUSR1");
                if (isKeeperDetach) return;
                const status: EffectAcpSchema.TerminalExitStatus =
                  socket !== undefined && rawStatus.exitCode === NO_SESSION_EXIT_CODE
                    ? { exitCode: null, signal: null }
                    : rawStatus;
                record.exitStatus = status;
                yield* Deferred.succeed(record.exit, status);
                if (unit != null && options.keeper?.stopUnit !== undefined) {
                  yield* options.keeper.stopUnit(unit).pipe(Effect.ignore);
                }
              }),
            ),
          ),
        ),
      ),
    );
    return record;
  });

  const create: AcpClientTerminals["create"] = (request) =>
    creationPermit.withPermit(
      Effect.uninterruptibleMask((restore) =>
        Effect.gen(function* () {
          const liveCount = Array.from(terminals.values()).filter(
            (terminal) => !terminal.released && terminal.exitStatus === undefined,
          ).length;
          const unreleasedCount = Array.from(terminals.values()).filter(
            (terminal) => !terminal.released,
          ).length;
          if (unreleasedCount >= MAX_UNRELEASED_TERMINALS) {
            return yield* terminalRequestError(
              `ACP terminal/create exceeded the limit of ${MAX_UNRELEASED_TERMINALS} unreleased terminals.`,
            );
          }
          if (liveCount >= MAX_LIVE_TERMINALS) {
            return yield* terminalRequestError(
              `ACP terminal/create exceeded the limit of ${MAX_LIVE_TERMINALS} concurrent terminals.`,
            );
          }
          // Thread credentials and identity must come from the requesting session.
          const inheritedEnvironment = Object.fromEntries(
            Object.entries(options.environment ?? (yield* HostProcess.Environment)).filter(
              ([name]) =>
                !name.toUpperCase().startsWith("T3_ACP_MCP_") &&
                name.toUpperCase() !== "T3CODE_THREAD_ID",
            ),
          );
          const sessionEnvironment = options.environmentForSession?.(request.sessionId);
          const environment = mergeEnvironments(isWindows, [
            Object.entries(inheritedEnvironment),
            Object.entries(sessionEnvironment ?? {}),
            (request.env ?? []).map((variable) => [variable.name, variable.value] as const),
            // Last, so neither the host nor the request can name another session as the owner.
            [[LISTENER_OWNER_ENV, listenerOwner(options.providerSessionId)]],
          ]);
          // Agents that send shell source write bash; Node's shell on Windows is cmd.exe.
          const gitExecutable =
            isWindows && options.shellCommands === true
              ? yield* Effect.promise(async () => resolveExecutable("git", "win32", environment))
              : undefined;
          const posixShell =
            gitExecutable === undefined ? undefined : gitForWindowsBash(gitExecutable);

          const terminalId = `t3-term-${nextTerminalNumber}`;
          nextTerminalNumber += 1;
          const keeper = !isWindows ? options.keeper : undefined;
          let socket: string | undefined;
          let unit: string | null | undefined;
          let spawnCommand: ChildProcess.Command;
          if (keeper !== undefined) {
            socket = keeper.socketForTerminal(terminalId);
            const isShellSource =
              options.shellCommands === true && (request.args?.length ?? 0) === 0;
            const innerCommand = isShellSource ? "/bin/sh" : request.command;
            const innerArgs = isShellSource ? ["-c", request.command] : (request.args ?? []);
            const serveArgs = ["serve", socket, "--", innerCommand, ...innerArgs];
            const wrapped =
              keeper.wrapSurvivingCommand === undefined
                ? { command: keeper.keeperPath, args: serveArgs, unit: undefined }
                : yield* keeper.wrapSurvivingCommand({
                    command: keeper.keeperPath,
                    args: serveArgs,
                    env: environment,
                    terminalId,
                  });
            unit = wrapped.unit ?? null;
            spawnCommand = ChildProcess.make(
              keeper.keeperPath,
              ["launch", socket, "--", wrapped.command, ...wrapped.args],
              {
                cwd: request.cwd ?? options.defaultCwd,
                env: environment,
                forceKillAfter,
              },
            );
          } else {
            spawnCommand = acpTerminalCommand({
              request,
              shellCommands: options.shellCommands,
              posixShell,
              defaultCwd: options.defaultCwd,
              environment,
              forceKillAfter,
            });
          }

          const terminalScope = yield* Scope.make();
          const child = yield* restore(
            spawner.spawn(spawnCommand).pipe(
              Effect.provideService(Scope.Scope, terminalScope),
              Effect.mapError((cause) =>
                terminalRequestError(
                  `Could not start terminal command '${request.command}'.`,
                  cause,
                ),
              ),
            ),
          ).pipe(Effect.onError(() => Scope.close(terminalScope, Exit.void)));

          yield* attachTerminalProcess({
            terminalId,
            sessionId: request.sessionId,
            commandLine: [request.command, ...(request.args ?? [])].join(" "),
            buffer: {
              chunks: [],
              start: 0,
              bytes: 0,
              truncated: false,
              limit: Math.min(
                request.outputByteLimit ?? DEFAULT_OUTPUT_BYTE_LIMIT,
                MAX_OUTPUT_BYTE_LIMIT,
              ),
            },
            child,
            terminalScope,
            socket,
            unit,
            released: false,
          });
          return { terminalId };
        }),
      ),
    );

  const output: AcpClientTerminals["output"] = (request) =>
    requireTerminal(request.sessionId, request.terminalId, "terminal/output").pipe(
      Effect.map((terminal) => ({
        output: readOutput(terminal.buffer),
        truncated: terminal.buffer.truncated,
        ...(terminal.exitStatus === undefined ? {} : { exitStatus: terminal.exitStatus }),
      })),
    );

  const waitForExit: AcpClientTerminals["waitForExit"] = (request) =>
    requireTerminal(request.sessionId, request.terminalId, "terminal/wait_for_exit").pipe(
      Effect.flatMap((terminal) => Deferred.await(terminal.exit)),
    );

  const kill: AcpClientTerminals["kill"] = (request) =>
    requireTerminal(request.sessionId, request.terminalId, "terminal/kill").pipe(
      Effect.flatMap((terminal) => terminal.kill),
      Effect.as({}),
    );

  const release: AcpClientTerminals["release"] = (request) =>
    Effect.uninterruptible(
      requireTerminal(request.sessionId, request.terminalId, "terminal/release").pipe(
        Effect.flatMap((terminal) =>
          Effect.sync(() => {
            terminal.released = true;
          }).pipe(
            Effect.andThen(terminal.dispose),
            Effect.andThen(Deferred.await(terminal.exit)),
            Effect.andThen(Effect.sync(pruneReleasedSnapshots)),
          ),
        ),
        Effect.as({}),
      ),
    );

  const readOutputSnapshot: AcpClientTerminals["readOutputSnapshot"] = (sessionId, terminalId) => {
    const terminal = terminals.get(terminalId);
    if (terminal === undefined || terminal.sessionId !== sessionId) return undefined;
    return {
      output: readOutput(terminal.buffer),
      truncated: terminal.buffer.truncated,
      exitStatus: terminal.exitStatus,
    };
  };

  const readCommandLine: AcpClientTerminals["readCommandLine"] = (terminalId) =>
    terminals.get(terminalId)?.commandLine;

  const hasLiveTerminals: AcpClientTerminals["hasLiveTerminals"] = () =>
    Array.from(terminals.values()).some(
      (terminal) => !terminal.released && terminal.exitStatus === undefined,
    );

  const detachLiveNow: AcpClientTerminals["detachLiveNow"] = () => {
    for (const terminal of terminals.values()) {
      if (
        terminal.released ||
        terminal.exitStatus !== undefined ||
        terminal.socket === undefined ||
        terminal.pid === undefined ||
        terminal.detached
      ) {
        continue;
      }
      terminal.detached = true;
      try {
        process.kill(terminal.pid, "SIGUSR1");
      } catch {
        // Launcher may already have exited; detachAll handles final cleanup.
      }
    }
  };

  const detachAll: AcpClientTerminals["detachAll"] = Effect.uninterruptible(
    Effect.gen(function* () {
      detachLiveNow();
      yield* Effect.forEach(
        Array.from(terminals.values()),
        (terminal) => {
          if (terminal.detached) {
            return (
              terminal.launcherExited === undefined
                ? Effect.void
                : Effect.promise(() => terminal.launcherExited!).pipe(
                    Effect.timeoutOption(DETACH_WAIT_GRACE),
                    Effect.asVoid,
                  )
            ).pipe(Effect.andThen(terminal.dispose));
          }
          return Effect.sync(() => {
            terminal.released = true;
          }).pipe(Effect.andThen(terminal.dispose), Effect.andThen(Deferred.await(terminal.exit)));
        },
        { concurrency: "unbounded", discard: true },
      );
    }),
  );

  const snapshot: AcpClientTerminals["snapshot"] = () => {
    const result: Array<AcpClientTerminalSnapshot> = [];
    for (const terminal of terminals.values()) {
      if (terminal.exitStatus === undefined && terminal.socket === undefined) {
        continue;
      }
      result.push({
        terminalId: terminal.terminalId,
        sessionId: terminal.sessionId,
        commandLine: terminal.commandLine,
        ...(terminal.socket === undefined ? {} : { socket: terminal.socket }),
        ...(terminal.unit === undefined ? {} : { unit: terminal.unit }),
        output: readOutput(terminal.buffer),
        truncated: terminal.buffer.truncated,
        limit: terminal.buffer.limit,
        ...(terminal.exitStatus === undefined
          ? {}
          : {
              exitStatus: {
                exitCode: terminal.exitStatus.exitCode ?? null,
                signal: terminal.exitStatus.signal ?? null,
              },
            }),
        released: terminal.released,
      });
    }
    return result;
  };

  const restoreSnapshot: AcpClientTerminals["restoreSnapshot"] = Effect.fn(
    "AcpClientTerminals.restoreSnapshot",
  )(function* (snapshots) {
    if (snapshots.length === 0) return;
    const keeper = !isWindows ? options.keeper : undefined;
    const env = options.environment ?? (yield* HostProcess.Environment);
    for (const snap of snapshots) {
      const match = /^t3-term-(\d+)$/.exec(snap.terminalId);
      if (match !== null) {
        const parsed = Number(match[1]);
        if (Number.isSafeInteger(parsed) && parsed >= nextTerminalNumber) {
          nextTerminalNumber = parsed + 1;
        }
      }
      if (terminals.has(snap.terminalId)) continue;
      const limit = Math.min(Math.max(1, snap.limit), MAX_OUTPUT_BYTE_LIMIT);
      const buffer: OutputBufferState = {
        chunks: [],
        start: 0,
        bytes: 0,
        truncated: snap.truncated,
        limit,
      };
      if (snap.output.length > 0) {
        appendOutput(buffer, NodeBuffer.Buffer.from(snap.output, "utf8"));
      }
      if (snap.exitStatus !== undefined || snap.socket == null || keeper === undefined) {
        const exitStatus: EffectAcpSchema.TerminalExitStatus = snap.exitStatus ?? {
          exitCode: null,
          signal: null,
        };
        const exit = yield* Deferred.make<EffectAcpSchema.WaitForTerminalExitResponse>();
        yield* Deferred.succeed(exit, exitStatus);
        terminals.set(snap.terminalId, {
          terminalId: snap.terminalId,
          sessionId: snap.sessionId,
          commandLine: snap.commandLine,
          buffer,
          exit,
          kill: Effect.void,
          dispose: Effect.void,
          detached: false,
          exitStatus,
          released: snap.released,
        });
        continue;
      }
      const alive =
        keeper.isSocketAlive === undefined
          ? true
          : yield* Effect.promise(() => keeper.isSocketAlive!(snap.socket!));
      if (!alive) {
        const exitStatus: EffectAcpSchema.TerminalExitStatus = { exitCode: null, signal: null };
        const exit = yield* Deferred.make<EffectAcpSchema.WaitForTerminalExitResponse>();
        yield* Deferred.succeed(exit, exitStatus);
        terminals.set(snap.terminalId, {
          terminalId: snap.terminalId,
          sessionId: snap.sessionId,
          commandLine: snap.commandLine,
          buffer,
          exit,
          kill: Effect.void,
          dispose: Effect.void,
          detached: false,
          exitStatus,
          released: snap.released,
        });
        continue;
      }
      const terminalScope = yield* Scope.make();
      const child = yield* spawner
        .spawn(
          ChildProcess.make(keeper.keeperPath, ["attach", snap.socket], {
            cwd: options.defaultCwd,
            env,
            forceKillAfter,
          }),
        )
        .pipe(
          Effect.provideService(Scope.Scope, terminalScope),
          Effect.orElseSucceed(() => undefined),
        );
      if (child === undefined) {
        yield* Scope.close(terminalScope, Exit.void).pipe(Effect.ignore);
        const exitStatus: EffectAcpSchema.TerminalExitStatus = { exitCode: null, signal: null };
        const exit = yield* Deferred.make<EffectAcpSchema.WaitForTerminalExitResponse>();
        yield* Deferred.succeed(exit, exitStatus);
        terminals.set(snap.terminalId, {
          terminalId: snap.terminalId,
          sessionId: snap.sessionId,
          commandLine: snap.commandLine,
          buffer,
          exit,
          kill: Effect.void,
          dispose: Effect.void,
          detached: false,
          exitStatus,
          released: snap.released,
        });
        continue;
      }
      yield* attachTerminalProcess({
        terminalId: snap.terminalId,
        sessionId: snap.sessionId,
        commandLine: snap.commandLine,
        buffer,
        child,
        terminalScope,
        socket: snap.socket,
        unit: snap.unit,
        released: snap.released,
      });
    }
  });

  const disposeAll: AcpClientTerminals["disposeAll"] = Effect.uninterruptible(
    Effect.suspend(() =>
      Effect.forEach(
        Array.from(terminals.values()),
        (terminal) => {
          if (terminal.detached) {
            return (
              terminal.launcherExited === undefined
                ? Effect.void
                : Effect.promise(() => terminal.launcherExited!).pipe(
                    Effect.timeoutOption(DETACH_WAIT_GRACE),
                    Effect.asVoid,
                  )
            ).pipe(Effect.andThen(terminal.dispose));
          }
          return Effect.sync(() => {
            terminal.released = true;
          }).pipe(Effect.andThen(terminal.dispose), Effect.andThen(Deferred.await(terminal.exit)));
        },
        { concurrency: "unbounded", discard: true },
      ).pipe(Effect.andThen(Effect.sync(pruneReleasedSnapshots))),
    ),
  );

  const logged =
    <Request, Response>(
      operation: string,
      handler: (request: Request) => Effect.Effect<Response, EffectAcpErrors.AcpRequestError>,
    ) =>
    (request: Request) =>
      handler(request).pipe(
        Effect.tapError((error) =>
          Effect.logWarning("ACP client terminal operation failed", {
            operation,
            detail: error.message,
          }),
        ),
      );

  return {
    create: logged("terminal/create", create),
    output: logged("terminal/output", output),
    waitForExit: logged("terminal/wait_for_exit", waitForExit),
    kill: logged("terminal/kill", kill),
    release: logged("terminal/release", release),
    readOutputSnapshot,
    readCommandLine,
    hasLiveTerminals,
    detachLiveNow,
    detachAll,
    snapshot,
    restoreSnapshot,
    disposeAll,
  };
});

export function resolveEmbeddedTerminalContent(
  notification: EffectAcpSchema.SessionNotification,
  readOutputSnapshot: AcpClientTerminals["readOutputSnapshot"],
): EffectAcpSchema.SessionNotification {
  const update = notification.update;
  if (update.sessionUpdate !== "tool_call" && update.sessionUpdate !== "tool_call_update") {
    return notification;
  }
  const content = update.content;
  if (!content || !content.some((entry) => entry.type === "terminal")) {
    return notification;
  }
  const mapped = content.map((entry): EffectAcpSchema.ToolCallContent => {
    if (entry.type !== "terminal") return entry;
    const snapshot = readOutputSnapshot(notification.sessionId, entry.terminalId);
    return {
      type: "content",
      content: {
        type: "text",
        text: snapshot === undefined ? `[terminal ${entry.terminalId}]` : snapshot.output,
      },
    };
  });
  return { ...notification, update: { ...update, content: mapped } };
}
