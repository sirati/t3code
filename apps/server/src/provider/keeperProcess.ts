// @effect-diagnostics nodeBuiltinImport:off - Keeper-backed providers are native children with piped stdio.
import * as NodeChildProcess from "node:child_process";

import type { ProviderDriverKind, ProviderSessionId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Sink from "effect/Sink";
import * as Stream from "effect/Stream";
import { ChildProcessSpawner } from "effect/process";

import {
  type KeptSession,
  PendingRequests,
  type SessionActivity,
  type SessionKeeperShape,
} from "./SessionKeeper.ts";

export interface KeeperLaunch {
  readonly keeperPath: string;
  readonly socket: string;
  /** Set when the previous server kept this session; the keeper is reattached instead. */
  readonly reattach: KeptSession | undefined;
  /** Whether the command already ends in `serve`, as when an agent scope wraps the keeper. */
  readonly serveIncluded: boolean;
}

/** The keeper arguments that start `command`, or reattach the session a predecessor kept. */
export const keeperArgs = (
  launch: KeeperLaunch,
  command: ReadonlyArray<string>,
): ReadonlyArray<string> =>
  launch.reattach !== undefined
    ? ["attach", launch.socket]
    : [
        "launch",
        launch.socket,
        "--",
        ...(launch.serveIncluded
          ? command
          : [launch.keeperPath, "serve", launch.socket, "--", ...command]),
      ];

/** Output a reattached session starts with: the requests its provider is still waiting on. */
export const replayedRequests = (launch: {
  readonly reattach: KeptSession | undefined;
}): Buffer | undefined => {
  const pending = launch.reattach?.pending ?? [];
  return pending.length === 0 ? undefined : Buffer.from(`${pending.join("\n")}\n`);
};

export const spawnKeeperBackedProcess = (
  options: {
    readonly command: string;
    readonly args: ReadonlyArray<string>;
    readonly cwd?: string | undefined;
    readonly env: NodeJS.ProcessEnv | Record<string, string | undefined>;
    readonly signal?: AbortSignal | undefined;
  },
  launch: KeeperLaunch & { readonly stderr?: (chunk: string) => void },
): NodeChildProcess.ChildProcess => {
  const child = NodeChildProcess.spawn(
    launch.keeperPath,
    [...keeperArgs(launch, [options.command, ...options.args])],
    {
      ...(options.cwd === undefined ? {} : { cwd: options.cwd }),
      env: options.env as NodeJS.ProcessEnv,
      ...(options.signal === undefined ? {} : { signal: options.signal }),
      stdio: ["pipe", "pipe", "pipe"],
      detached: true,
    },
  );
  child.stderr?.setEncoding("utf8").on("data", (chunk: string) => launch.stderr?.(chunk));
  const replay = replayedRequests(launch);
  if (replay !== undefined) child.stdout?.unshift(replay);
  return child;
};

/** Watches a provider's stdio for requests still waiting for an answer. It changes nothing. */
export const trackPendingRequests = (
  child: NodeChildProcess.ChildProcess,
  protocol: "claude" | "jsonrpc",
): PendingRequests => {
  const pending = new PendingRequests(protocol);
  child.stdout?.on("data", (chunk: Buffer) => pending.output(chunk));
  const stdin = child.stdin;
  if (stdin !== null) {
    const write = stdin.write.bind(stdin) as (...args: Array<unknown>) => boolean;
    stdin.write = ((chunk: unknown, ...rest: Array<unknown>) => {
      if (typeof chunk === "string" || Buffer.isBuffer(chunk)) pending.input(chunk);
      return write(chunk, ...rest);
    }) as typeof stdin.write;
  }
  return pending;
};

const decodeLine = Schema.decodeUnknownOption(Schema.fromJsonString(Schema.Unknown));

const isRpcResponse = (line: string) => {
  const message = Option.getOrUndefined(decodeLine(line));
  return (
    typeof message === "object" && message !== null && !("method" in message) && "id" in message
  );
};

/**
 * Holds a reattached JSON-RPC provider's notifications and requests until its adapter registered
 * the turn they belong to, in their original order. Responses pass, so the adapter can start up.
 */
export const holdUntilReleased = <E, R>(
  stdout: Stream.Stream<Uint8Array, E, R>,
  released: Effect.Effect<void>,
): Stream.Stream<Uint8Array, E, R> =>
  Stream.suspend(() => {
    const held: Array<string> = [];
    let open = false;
    const lines = stdout.pipe(
      Stream.decodeText,
      Stream.splitLines,
      Stream.map((line) => ({ line }) as const),
    );
    const release = Stream.fromEffect(released).pipe(
      Stream.map(() => ({ release: true }) as const),
    );
    return Stream.merge(lines, release).pipe(
      Stream.map((item): ReadonlyArray<string> => {
        if ("release" in item) {
          open = true;
          return held.splice(0);
        }
        if (open || isRpcResponse(item.line)) return [item.line];
        held.push(item.line);
        return [];
      }),
      Stream.flattenIterable,
      Stream.map((line) => `${line}\n`),
      Stream.encodeText,
    );
  });

/**
 * The platform handle of a keeper-backed JSON-RPC provider: it tracks unanswered requests,
 * registers the session for a restart, and on reattach replays and holds what the old server
 * left unanswered.
 */
export const keeperBackedHandle = Effect.fn("SessionKeeper.keeperBackedHandle")(function* (
  handle: ChildProcessSpawner.ChildProcessHandle,
  input: {
    readonly keeper: SessionKeeperShape;
    readonly providerSessionId: ProviderSessionId;
    readonly driver: ProviderDriverKind;
    readonly socket: string;
    readonly reattach: KeptSession | undefined;
    readonly activity: Effect.Effect<SessionActivity | undefined> | undefined;
  },
) {
  const runPromise = Effect.runPromiseWith(yield* Effect.context<never>());
  const pending = new PendingRequests("jsonrpc");
  const replay = input.reattach === undefined ? undefined : replayedRequests(input);
  const tracked = handle.stdout.pipe(
    Stream.tap((chunk) => Effect.sync(() => pending.output(Buffer.from(chunk)))),
  );
  const withReplay =
    replay === undefined ? tracked : Stream.concat(Stream.succeed(new Uint8Array(replay)), tracked);
  // Registered now, so the adapter finds the kept turns before its continuation starts.
  const released =
    input.reattach === undefined
      ? undefined
      : input.keeper.holdReattached(input.providerSessionId, input.reattach.nativeTurnIds);
  const stdout =
    released === undefined
      ? withReplay
      : holdUntilReleased(
          withReplay,
          Effect.promise(() => released),
        );
  const stdin = Sink.mapInput(handle.stdin, (chunk: Uint8Array) => {
    pending.input(Buffer.from(chunk));
    return chunk;
  });
  const activity = input.activity;
  const unregister = input.keeper.register({
    providerSessionId: input.providerSessionId,
    driver: input.driver,
    pid: Number(handle.pid),
    socket: input.socket,
    unit: undefined,
    pending,
    activity: () => (activity === undefined ? Promise.resolve(undefined) : runPromise(activity)),
    exited: runPromise(Effect.ignore(handle.exitCode)).then(() => unregister()),
  });
  return ChildProcessSpawner.makeHandle({
    ...handle,
    stdin,
    stdout,
    all: Stream.merge(stdout, handle.stderr),
  });
});
