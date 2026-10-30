// @effect-diagnostics nodeBuiltinImport:off - A handed-over provider process is a native child the spawner cannot adopt.
import * as NodeChildProcess from "node:child_process";
import * as NodePath from "node:path";

import * as NodeSink from "@effect/platform-node/NodeSink";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as NodeStream from "@effect/platform-node/NodeStream";
import * as Effect from "effect/Effect";
import * as PlatformError from "effect/PlatformError";
import * as Sink from "effect/Sink";
import * as Stream from "effect/Stream";
import { type ChildProcess, ChildProcessSpawner } from "effect/process";

import { ProviderChild } from "./providerChild.ts";

const platformError = (method: string) => (cause: unknown) =>
  PlatformError.systemError({ _tag: "Unknown", module: "ChildProcess", method, cause });

const signalGroup = (pid: number | undefined, signal: NodeJS.Signals | number) => {
  if (pid === undefined || pid <= 0) return;
  try {
    process.kill(-pid, signal);
  } catch {}
};

const awaitExit = (child: ProviderChild) =>
  Effect.callback<ProviderChild>((resume) => {
    if (child.exitCode !== null || child.signalCode !== null) return resume(Effect.succeed(child));
    child.once("exit", () => resume(Effect.succeed(child)));
  });

/** Stops a provider's process group as the platform spawner does when its scope closes. */
export const retireProviderChild = Effect.fn("ProviderChild.retire")(function* (
  child: ProviderChild,
) {
  if (child.exitCode !== null || child.signalCode !== null) return;
  signalGroup(child.pid, "SIGTERM");
  yield* awaitExit(child).pipe(
    Effect.timeoutOrElse({
      duration: "5 seconds",
      orElse: () => Effect.sync(() => signalGroup(child.pid, "SIGKILL")),
    }),
  );
});

/**
 * Spawns a provider the way the platform spawner would, but as a process a successor server can
 * take over. Closing the scope stops it unless it was handed over meanwhile.
 */
export const spawnProviderChild = Effect.fn("ProviderChild.spawn")(function* (
  command: ChildProcess.StandardCommand,
) {
  const options = command.options;
  const platform = yield* HostProcess.Platform;
  const child = yield* Effect.callback<NodeChildProcess.ChildProcess, PlatformError.PlatformError>(
    (resume) => {
      const spawned = NodeChildProcess.spawn(command.command, command.args, {
        ...(options.cwd === undefined ? {} : { cwd: NodePath.resolve(options.cwd) }),
        env: options.extendEnv ? { ...process.env, ...options.env } : options.env,
        ...(options.shell === undefined ? {} : { shell: options.shell }),
        stdio: ["pipe", "pipe", "pipe"],
        detached: options.detached ?? platform !== "win32",
      });
      spawned.once("spawn", () => resume(Effect.succeed(spawned)));
      spawned.once("error", (cause) => resume(Effect.fail(platformError("spawn")(cause))));
    },
  );
  return yield* ownProviderChild(ProviderChild.fromSpawned(child));
});

/** Gives this server's scope the platform spawner's ownership of a spawned or adopted provider. */
export const ownProviderChild = Effect.fn("ProviderChild.own")(function* (provider: ProviderChild) {
  provider.once("exit", (code) => {
    if (code !== 0 && code !== null) signalGroup(provider.pid, "SIGTERM");
  });
  yield* Effect.addFinalizer(() =>
    provider.handedOver ? Effect.void : retireProviderChild(provider),
  );
  return provider;
});

/** The platform handle a provider client reads and writes, backed by a `ProviderChild`. */
export const providerChildHandle = (
  child: ProviderChild,
): ChildProcessSpawner.ChildProcessHandle => {
  const stdout = NodeStream.fromReadable<Uint8Array, PlatformError.PlatformError>({
    evaluate: () => child.stdout,
    onError: platformError("stdout"),
  });
  const stderr =
    child.stderr === null
      ? Stream.empty
      : NodeStream.fromReadable<Uint8Array, PlatformError.PlatformError>({
          evaluate: () => child.stderr as NonNullable<typeof child.stderr>,
          onError: platformError("stderr"),
        });
  return ChildProcessSpawner.makeHandle({
    pid: ChildProcessSpawner.ProcessId(child.pid ?? 0),
    exitCode: awaitExit(child).pipe(
      Effect.map((exited) =>
        ChildProcessSpawner.ExitCode(exited.exitCode ?? (exited.signalCode === null ? 0 : 128)),
      ),
    ),
    isRunning: Effect.sync(() => child.exitCode === null && child.signalCode === null),
    kill: (options) => Effect.sync(() => signalGroup(child.pid, options?.killSignal ?? "SIGTERM")),
    stdin: NodeSink.fromWritable<PlatformError.PlatformError, Uint8Array>({
      evaluate: () => child.stdin,
      onError: platformError("stdin"),
    }),
    stdout,
    stderr,
    all: Stream.merge(stdout, stderr),
    getInputFd: () => Sink.drain,
    getOutputFd: () => Stream.empty,
    unref: Effect.succeed(Effect.void),
  });
};
