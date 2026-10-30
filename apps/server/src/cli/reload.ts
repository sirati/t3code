// @effect-diagnostics nodeBuiltinImport:off - Reload requests travel over the server's local unix socket.
import * as NodeNet from "node:net";

import * as Console from "effect/Console";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import { Command, Flag, GlobalFlag } from "effect/cli";

import {
  HANDOVER_SOCKET_FILE,
  type ReloadRequest,
  type ReloadResult,
} from "../handover/ServerHandover.ts";
import { resolveServerConfig, sharedServerCommandFlags } from "./config.ts";

class ReloadError extends Schema.TaggedError<ReloadError>()("ReloadError", {
  message: Schema.String,
}) {}

const sendReloadRequest = (socketPath: string, request: ReloadRequest) =>
  Effect.callback<ReloadResult, ReloadError>((resume) => {
    const socket = NodeNet.connect(socketPath);
    let output = "";
    socket.setEncoding("utf8");
    socket.on("connect", () => socket.write(`${JSON.stringify(request)}\n`));
    socket.on("data", (chunk: string) => {
      output += chunk;
    });
    socket.on("error", (error) =>
      resume(
        Effect.fail(
          new ReloadError({
            message: `No reloadable T3 Code server is running here (${error.message}).`,
          }),
        ),
      ),
    );
    socket.on("end", () => {
      try {
        resume(Effect.succeed(JSON.parse(output.trim()) as ReloadResult));
      } catch {
        resume(Effect.fail(new ReloadError({ message: "The server ended the reload request." })));
      }
    });
    return Effect.sync(() => socket.destroy());
  });

export const reloadCommand = Command.make("reload", {
  ...sharedServerCommandFlags,
  executable: Flag.String("executable").pipe(
    Flag.withDescription("The t3 executable to start in place of the running server."),
    Flag.optional,
  ),
}).pipe(
  Command.withDescription(
    "Replace the running server with a new process that keeps its provider sessions and turns.",
  ),
  Command.withHandler(
    Effect.fn("cli.reload")(function* (flags) {
      const config = yield* resolveServerConfig(flags, yield* GlobalFlag.LogLevel, {
        startupPresentation: "headless",
        forceAutoBootstrapProjectFromCwd: false,
      });
      const path = yield* Path.Path;
      const env = Object.fromEntries(
        Object.entries(process.env).filter(
          (entry): entry is [string, string] => entry[1] !== undefined,
        ),
      );
      // Without --executable, start the same build this command runs from.
      const request: ReloadRequest = Option.match(flags.executable, {
        onNone: () => ({ command: process.execPath, args: [process.argv[1] ?? ""], env }),
        onSome: (command) => ({ command, args: [], env }),
      });
      const result = yield* sendReloadRequest(
        path.join(config.stateDir, HANDOVER_SOCKET_FILE),
        request,
      );
      if (!result.ok) return yield* new ReloadError({ message: result.error });
      yield* Console.log("The server was replaced.");
    }),
  ),
);
