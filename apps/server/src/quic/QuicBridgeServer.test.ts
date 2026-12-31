// oxlint-disable effecttsgo/node-builtin-import -- Exercises real spawned stub processes and executable files in temp dirs.
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";

import { assert, describe, expect, it } from "@effect/vitest";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";

import * as ServerConfig from "../config.ts";
import * as QuicBridgeServer from "./QuicBridgeServer.ts";

const FAKE_FINGERPRINT = "a".repeat(64);
const FAKE_WT_FINGERPRINT_1 = "b".repeat(64);
const FAKE_WT_FINGERPRINT_2 = "c".repeat(64);

function writeExecutable(filePath: string, content: string): void {
  NodeFS.writeFileSync(filePath, content, { mode: 0o755 });
}

describe("QuicBridgeServer", () => {
  it.effect("wraps t3-quic-bridge in a transient systemd user scope under app.slice on Linux", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const binDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-quic-systemd-run-" });
      const fakeSystemdRun = NodePath.join(binDir, "systemd-run");
      writeExecutable(fakeSystemdRun, "#!/bin/sh\nexit 0\n");

      const spec = QuicBridgeServer.buildBridgeSpawnSpec({
        binaryPath: "/usr/bin/t3-quic-bridge",
        childArgs: ["server", "--listen", "100.64.0.1:3773", "--upstream", "127.0.0.1:3773"],
        env: { PATH: binDir, XDG_RUNTIME_DIR: "/run/user/1000" },
        platform: "linux",
        unitSuffix: "abcd1234",
      });

      assert.isTrue(spec.scoped);
      assert.strictEqual(spec.command, fakeSystemdRun);
      assert.deepStrictEqual(spec.args, [
        "--user",
        "--scope",
        "--quiet",
        "--collect",
        "--unit=t3code-quic-bridge-abcd1234.scope",
        "--slice=app.slice",
        "--property=TimeoutStopSec=10s",
        "--",
        "/usr/bin/t3-quic-bridge",
        "server",
        "--listen",
        "100.64.0.1:3773",
        "--upstream",
        "127.0.0.1:3773",
      ]);

      const noRuntimeDir = QuicBridgeServer.buildBridgeSpawnSpec({
        binaryPath: "/usr/bin/t3-quic-bridge",
        childArgs: ["server"],
        env: { PATH: binDir },
        platform: "linux",
      });
      assert.isFalse(noRuntimeDir.scoped);
      assert.strictEqual(noRuntimeDir.command, "/usr/bin/t3-quic-bridge");

      const darwin = QuicBridgeServer.buildBridgeSpawnSpec({
        binaryPath: "/usr/bin/t3-quic-bridge",
        childArgs: ["server"],
        env: { PATH: binDir, XDG_RUNTIME_DIR: "/run/user/1000" },
        platform: "darwin",
      });
      assert.isFalse(darwin.scoped);
      assert.strictEqual(darwin.command, "/usr/bin/t3-quic-bridge");
    }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.live(
    "falls back to direct spawn when systemd-run fails and flushes detach on keep-sessions shutdown",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const dir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-quic-bridge-fallback-" });
        const binDir = NodePath.join(dir, "bin");
        NodeFS.mkdirSync(binDir, { recursive: true });
        const logFile = NodePath.join(dir, "control.log");
        const tokenFile = NodePath.join(dir, "profile-token.txt");

        // Simulate systemd-run failing immediately (e.g. Linux container without systemd user bus).
        writeExecutable(NodePath.join(binDir, "systemd-run"), "#!/bin/sh\nexit 1\n");

        const fakeBridge = NodePath.join(binDir, "t3-quic-bridge");
        writeExecutable(
          fakeBridge,
          `#!${process.execPath}
const fs = require("node:fs");
fs.writeFileSync(${JSON.stringify(tokenFile)}, process.env.T3CODE_QUIC_SERVER_PROFILE_TOKEN ?? "");
const ready = {
  type: "serverReady",
  listenAddr: "127.0.0.1:4773",
  port: 4773,
  fingerprintSha256: "${FAKE_FINGERPRINT}",
  alpn: "t3-quic/2",
  adaptiveRedundancy: true,
  bulkSidecar: true,
  bulkPipelineDepth: 6,
  reattached: false,
};
process.stdout.write(JSON.stringify(ready) + "\\n");
let buf = "";
process.stdin.setEncoding("utf8");
process.stdin.on("data", (chunk) => {
  buf += chunk;
  const idx = buf.indexOf("\\n");
  if (idx !== -1) {
    fs.appendFileSync(${JSON.stringify(logFile)}, buf.slice(0, idx) + "\\n");
    process.exit(0);
  }
});
setTimeout(() => process.exit(0), 5000);
`,
        );

        const scope = yield* Scope.make("sequential");
        const layer = QuicBridgeServer.layer.pipe(
          Layer.provide(
            ServerConfig.layerTest(dir, { prefix: "t3-quic-cfg-" }).pipe(
              Layer.provide(NodeServices.layer),
            ),
          ),
          Layer.provide(
            Layer.mergeAll(
              NodeServices.layer,
              Layer.succeed(HostProcess.Platform, "linux"),
              Layer.succeed(HostProcess.Environment, {
                PATH: binDir,
                XDG_RUNTIME_DIR: dir,
                T3CODE_QUIC_BRIDGE_PATH: fakeBridge,
                T3CODE_QUIC_HOST: "127.0.0.1",
                T3CODE_QUIC_PORT: "4773",
                T3CODE_KEEP_SESSIONS: "1",
              }),
            ),
          ),
        );

        const ctx = yield* Layer.buildWithScope(layer, scope);
        const service = Context.get(ctx, QuicBridgeServer.QuicBridgeServer);
        assert.match(service.serverProfileToken, /^[0-9a-f]{64}$/);
        const advertised = yield* service.getAdvertisedTransport;
        assert.isDefined(advertised);
        assert.strictEqual(advertised?.port, 4773);
        assert.strictEqual(advertised?.fingerprintSha256, FAKE_FINGERPRINT);
        assert.strictEqual(NodeFS.readFileSync(tokenFile, "utf8"), service.serverProfileToken);

        yield* Scope.close(scope, Exit.void);

        yield* Effect.promise(async () => {
          await expect
            .poll(() =>
              NodeFS.existsSync(logFile) ? NodeFS.readFileSync(logFile, "utf8").trim() : "",
            )
            .toBe('{"type":"detach"}');
        });
      }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.live(
    "advertises webTransportFingerprintSha256 and updates it live on webTransportCertRotated events",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const dir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-quic-bridge-wt-rotate-" });
        const binDir = NodePath.join(dir, "bin");
        NodeFS.mkdirSync(binDir, { recursive: true });

        const fakeBridge = NodePath.join(binDir, "t3-quic-bridge");
        writeExecutable(
          fakeBridge,
          `#!${process.execPath}
const ready = {
  type: "serverReady",
  listenAddr: "127.0.0.1:4774",
  port: 4774,
  fingerprintSha256: "${FAKE_FINGERPRINT}",
  webTransportFingerprintSha256: "${FAKE_WT_FINGERPRINT_1}",
  alpn: "t3-quic/2",
  adaptiveRedundancy: true,
  quicRpcStreams: true,
  quicChannelPool: true,
  reattached: false,
};
process.stdout.write(JSON.stringify(ready) + "\\n");
setTimeout(() => {
  process.stdout.write(JSON.stringify({
    type: "webTransportCertRotated",
    webTransportFingerprintSha256: "${FAKE_WT_FINGERPRINT_2}",
  }) + "\\n");
}, 50);
process.stdin.on("data", () => process.exit(0));
setTimeout(() => process.exit(0), 5000);
`,
        );

        const scope = yield* Scope.make("sequential");
        const layer = QuicBridgeServer.layer.pipe(
          Layer.provide(
            ServerConfig.layerTest(dir, { prefix: "t3-quic-wt-cfg-" }).pipe(
              Layer.provide(NodeServices.layer),
            ),
          ),
          Layer.provide(
            Layer.mergeAll(
              NodeServices.layer,
              Layer.succeed(HostProcess.Platform, "darwin"),
              Layer.succeed(HostProcess.Environment, {
                PATH: binDir,
                T3CODE_QUIC_BRIDGE_PATH: fakeBridge,
                T3CODE_QUIC_HOST: "127.0.0.1",
                T3CODE_QUIC_PORT: "4774",
              }),
            ),
          ),
        );

        const ctx = yield* Layer.buildWithScope(layer, scope);
        const service = Context.get(ctx, QuicBridgeServer.QuicBridgeServer);
        const initial = yield* service.getAdvertisedTransport;
        assert.strictEqual(initial?.fingerprintSha256, FAKE_FINGERPRINT);
        assert.strictEqual(initial?.webTransportFingerprintSha256, FAKE_WT_FINGERPRINT_1);
        assert.strictEqual(initial?.quicChannelPool, true);

        const rotated = yield* service.advertisedTransportChanges.pipe(
          Stream.filter(
            (current) => current?.webTransportFingerprintSha256 === FAKE_WT_FINGERPRINT_2,
          ),
          Stream.runHead,
          Effect.timeout("5 seconds"),
        );
        assert.strictEqual(
          Option.getOrUndefined(rotated)?.webTransportFingerprintSha256,
          FAKE_WT_FINGERPRINT_2,
        );
        assert.strictEqual(
          (yield* service.getAdvertisedTransport)?.webTransportFingerprintSha256,
          FAKE_WT_FINGERPRINT_2,
        );

        yield* Scope.close(scope, Exit.void);
      }).pipe(Effect.provide(NodeServices.layer)),
  );
});
