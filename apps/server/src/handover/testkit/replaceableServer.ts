// @effect-diagnostics nodeBuiltinImport:off - A test server that owns a native listener and provider process.
/**
 * A replaceable server for handover tests: it answers each connection with its pid and the line
 * its `cat` provider echoes back, and adopts both from a predecessor when it has one.
 */
import * as NodeChildProcess from "node:child_process";
import * as NodeNet from "node:net";

import { NodeRuntime } from "@effect/platform-node";
import * as Effect from "effect/Effect";

import { ProviderChild } from "../providerChild.ts";
import { ServerHandover, serveReplaceable } from "../ServerHandover.ts";

const runServer = Effect.gen(function* () {
  const handover = yield* ServerHandover;
  const incoming = handover.takeProcess("cat");
  const child =
    incoming?.child ??
    ProviderChild.fromSpawned(
      NodeChildProcess.spawn("cat", [], { stdio: ["pipe", "pipe", "ignore"] }),
    );
  handover.registerProcess({ key: "cat", child, snapshot: async () => ({}) });
  const lines: Array<(line: string) => void> = [];
  let buffered = "";
  child.stdout.setEncoding("utf8");
  child.stdout.on("data", (chunk: string) => {
    buffered += chunk;
    for (let end = buffered.indexOf("\n"); end >= 0; end = buffered.indexOf("\n")) {
      lines.shift()?.(buffered.slice(0, end));
      buffered = buffered.slice(end + 1);
    }
  });
  const server = NodeNet.createServer((socket) => {
    lines.push((line) => socket.end(`${process.pid} ${child.pid} ${line}\n`));
    child.stdin.write(`echo-${process.pid}\n`);
  });
  const listener = handover.listener;
  yield* Effect.callback<void>((resume) => {
    const listening = () => resume(Effect.void);
    if (listener === undefined) server.listen(0, "127.0.0.1", listening);
    else server.listen({ handle: listener.handle } as never, listening);
  });
  listener?.deliverTo((socket) => {
    server.emit("connection", socket);
    socket.resume();
  });
  handover.registerListener(server);
  const address = server.address() as NodeNet.AddressInfo;
  yield* handover.markServing;
  const serving = { serving: process.pid, port: address.port, provider: child.pid };
  // @effect-diagnostics-next-line preferSchemaOverJson:off - A test report read by the integration test.
  const report = JSON.stringify(serving);
  process.stdout.write(`${report}\n`);
  if (process.env.T3_TEST_FAIL_AFTER_TAKEOVER === "1") process.exit(3);
  yield* Effect.addFinalizer(() =>
    Effect.sync(() => {
      server.close();
      if (!handover.isHandingOver()) child.kill("SIGKILL");
    }),
  );
  return yield* Effect.never;
}).pipe(Effect.scoped);

NodeRuntime.runMain(serveReplaceable(runServer, process.env.T3_TEST_STATE_DIR ?? "."));
