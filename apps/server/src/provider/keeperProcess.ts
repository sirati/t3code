// @effect-diagnostics nodeBuiltinImport:off - Keeper-backed providers are native children with piped stdio.
import * as NodeChildProcess from "node:child_process";

import { type KeptSession, PendingRequests } from "./SessionKeeper.ts";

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
export const replayedRequests = (launch: KeeperLaunch): Buffer | undefined => {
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
