import { assert, describe, it } from "@effect/vitest";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as PlatformError from "effect/PlatformError";
import * as PubSub from "effect/PubSub";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import * as DesktopConfig from "../app/DesktopConfig.ts";
import * as ElectronApp from "../electron/ElectronApp.ts";
import * as ElectronPowerMonitor from "../electron/ElectronPowerMonitor.ts";
import * as DesktopExternalUpdates from "./DesktopExternalUpdates.ts";
import * as DesktopUpdates from "./DesktopUpdates.ts";
import { makeHarness as makeDesktopUpdatesHarness } from "./updatesTestHarness.ts";

interface ExternalHarnessOptions {
  readonly env?: Record<string, string | undefined>;
  readonly initialFiles?: Record<string, string>;
  readonly existingPaths?: ReadonlyArray<string>;
}

function makeExternalHarness(options: ExternalHarnessOptions = {}) {
  const files = new Map<string, string>(Object.entries(options.initialFiles ?? {}));
  const existingPaths = new Set<string>(options.existingPaths ?? []);
  const listeners = new Map<string, Set<(...args: readonly unknown[]) => void>>();
  const watchedDirs: string[] = [];
  const watchPubSubs = new Map<string, PubSub.PubSub<FileSystem.WatchEvent>>();
  let readCount = 0;

  const addListener = (eventName: string, listener: (...args: readonly unknown[]) => void) => {
    const set = listeners.get(eventName) ?? new Set();
    set.add(listener);
    listeners.set(eventName, set);
  };

  const removeListener = (eventName: string, listener: (...args: readonly unknown[]) => void) => {
    const set = listeners.get(eventName);
    if (!set) return;
    set.delete(listener);
    if (set.size === 0) listeners.delete(eventName);
  };

  const layerFileSystem = FileSystem.layerNoop({
    readFileString: (path) =>
      Effect.suspend(() => {
        readCount += 1;
        const value = files.get(path);
        return value !== undefined
          ? Effect.succeed(value)
          : Effect.fail(
              PlatformError.systemError({
                module: "FileSystem",
                method: "readFileString",
                _tag: "NotFound",
                pathOrDescriptor: path,
              }),
            );
      }),
    exists: (path) => Effect.sync(() => existingPaths.has(path) || files.has(path)),
    watch: (directory) =>
      Stream.unwrap(
        Effect.gen(function* () {
          watchedDirs.push(directory);
          let pubSub = watchPubSubs.get(directory);
          if (!pubSub) {
            pubSub = yield* PubSub.unbounded<FileSystem.WatchEvent>();
            watchPubSubs.set(directory, pubSub);
          }
          const subscription = yield* PubSub.subscribe(pubSub);
          return Stream.fromSubscription(subscription);
        }),
      ),
  });

  const layerApp = Layer.succeed(ElectronApp.ElectronApp, {
    metadata: Effect.die("unexpected metadata read"),
    name: Effect.succeed("T3 Code"),
    systemLocale: Effect.succeed("en-US"),
    preferredSystemLanguages: Effect.succeed(["en-US"]),
    whenReady: Effect.void,
    requestSingleInstanceLock: () => Effect.succeed(true),
    quit: Effect.void,
    exit: () => Effect.void,
    relaunch: () => Effect.void,
    setPath: () => Effect.void,
    setName: () => Effect.void,
    setAboutPanelOptions: () => Effect.void,
    setAppUserModelId: () => Effect.void,
    getAppMetrics: Effect.succeed([]),
    setAsDefaultProtocolClient: () => Effect.succeed(true),
    setDesktopName: () => Effect.void,
    setDockIcon: () => Effect.void,
    appendCommandLineSwitch: () => Effect.void,
    removeCommandLineSwitch: () => Effect.void,
    onBeforeQuitForUpdate: () => Effect.void,
    on: (eventName, listener) =>
      Effect.acquireRelease(
        Effect.sync(() =>
          addListener(eventName, listener as unknown as (...args: readonly unknown[]) => void),
        ),
        () =>
          Effect.sync(() =>
            removeListener(eventName, listener as unknown as (...args: readonly unknown[]) => void),
          ),
      ).pipe(Effect.asVoid),
  } satisfies ElectronApp.ElectronApp["Service"]);

  const layerPowerMonitor = Layer.succeed(ElectronPowerMonitor.ElectronPowerMonitor, {
    isOnBatteryPower: Effect.succeed(false),
    getSystemIdleTime: Effect.succeed(0),
    getSystemIdleState: () => Effect.succeed("active"),
    getCurrentThermalState: Effect.succeed("nominal"),
    onSimpleEvent: (eventName, listener) =>
      Effect.acquireRelease(
        Effect.sync(() => addListener(eventName, listener)),
        () => Effect.sync(() => removeListener(eventName, listener)),
      ).pipe(Effect.asVoid),
    onThermalStateChange: () => Effect.void,
    onSpeedLimitChange: () => Effect.void,
  } satisfies ElectronPowerMonitor.ElectronPowerMonitor["Service"]);

  const layer = DesktopExternalUpdates.layer.pipe(
    Layer.provide(layerFileSystem),
    Layer.provide(layerApp),
    Layer.provide(layerPowerMonitor),
    Layer.provide(DesktopConfig.layerTest(options.env ?? {})),
    Layer.provide(NodeServices.layer),
  );

  return {
    layer,
    files,
    existingPaths,
    watchedDirs,
    readCount: () => readCount,
    listenerCount: () => Array.from(listeners.values()).reduce((total, set) => total + set.size, 0),
    emit: (eventName: string) => {
      for (const listener of listeners.get(eventName) ?? []) {
        listener();
      }
    },
    emitWatch: (directory: string, path: string) =>
      Effect.gen(function* () {
        const pubSub = watchPubSubs.get(directory);
        if (pubSub) {
          yield* PubSub.publish(pubSub, { _tag: "Update" as const, path });
        }
      }),
  };
}

describe("DesktopExternalUpdates", () => {
  it.effect("does nothing when either env var is absent", () =>
    Effect.gen(function* () {
      const envCases: ReadonlyArray<Record<string, string | undefined>> = [
        {},
        { T3CODE_EXTERNAL_RUNTIME_MANIFEST: "/etc/t3code/runtime-manifest.json" },
        { T3CODE_BOOTED_BUILD_ID: "build-1" },
      ];

      for (const env of envCases) {
        const harness = makeExternalHarness({
          env,
          initialFiles: {
            "/etc/t3code/runtime-manifest.json": JSON.stringify({
              buildId: "build-2",
              version: "0.1.18",
              commitHash: "c9abe3d836e5",
              mainEntry: "/nix/store/build-2/main.cjs",
            }),
          },
          existingPaths: ["/nix/store/build-2/main.cjs"],
        });

        yield* Effect.scoped(
          Effect.gen(function* () {
            const external = yield* DesktopExternalUpdates.DesktopExternalUpdates;
            assert.isFalse(external.isEnabled);
            yield* external.configure;
            yield* TestClock.adjust("30 seconds");

            assert.isNull(yield* external.getState);
            assert.isNull(yield* external.checkNow);
            assert.equal(harness.readCount(), 0);
            assert.equal(harness.watchedDirs.length, 0);
            assert.equal(harness.listenerCount(), 0);

            let relaunches = 0;
            const result = yield* external.apply(() =>
              Effect.sync(() => {
                relaunches += 1;
              }),
            );
            assert.deepEqual(result, { accepted: false, completed: false });
            assert.equal(relaunches, 0);
          }),
        ).pipe(Effect.provide(Layer.merge(TestClock.layer(), harness.layer)));
      }
    }),
  );

  it.effect(
    "detects buildId changes, ignores unchanged or invalid manifests, clears on rollback, and replaces with newer builds",
    () => {
      const manifestPath = "/etc/t3code/runtime-manifest.json";
      const harness = makeExternalHarness({
        env: {
          T3CODE_EXTERNAL_RUNTIME_MANIFEST: manifestPath,
          T3CODE_BOOTED_BUILD_ID: "build-1",
        },
        initialFiles: {
          [manifestPath]: JSON.stringify({
            buildId: "build-1",
            version: "0.1.17",
            commitHash: "1111111",
            mainEntry: "/nix/store/build-1/main.cjs",
          }),
        },
        existingPaths: ["/nix/store/build-1/main.cjs"],
      });

      return Effect.scoped(
        Effect.gen(function* () {
          const external = yield* DesktopExternalUpdates.DesktopExternalUpdates;
          assert.isTrue(external.isEnabled);
          yield* external.configure;
          yield* Effect.yieldNow;

          // Unchanged buildId produces no update.
          assert.isNull(yield* external.getState);
          assert.deepEqual(harness.watchedDirs, ["/etc/t3code", "/etc"]);

          // Manifest pointing to a missing mainEntry is ignored.
          harness.files.set(
            manifestPath,
            JSON.stringify({
              buildId: "build-2",
              version: "0.1.18",
              commitHash: "ABCDEF123456",
              mainEntry: "/nix/store/build-2/main.cjs",
            }),
          );
          assert.isNull(yield* external.checkNow);

          // Once mainEntry exists on disk, the periodic 15s poll detects it.
          harness.existingPaths.add("/nix/store/build-2/main.cjs");
          yield* TestClock.adjust("15 seconds");
          const first = yield* external.getState;
          assert.isNotNull(first);
          assert.equal(first?.targetBuildId, "build-2");
          assert.equal(first?.targetVersion, "0.1.18");
          assert.equal(first?.targetCommitHash, "abcdef123456");
          const firstDetectedAt = first!.detectedAt;

          // Re-checking the same buildId preserves original detectedAt.
          yield* TestClock.adjust("15 seconds");
          const rechecked = yield* external.getState;
          assert.equal(rechecked?.detectedAt, firstDetectedAt);

          // Malformed or partial JSON does not crash or clear valid pending state.
          harness.files.set(manifestPath, '{"buildId": "build-2"');
          const afterMalformed = yield* external.checkNow;
          assert.deepEqual(afterMalformed, first);

          // A newer build replaces the earlier pending update with a new detectedAt.
          harness.existingPaths.add("/nix/store/build-3/main.cjs");
          harness.files.set(
            manifestPath,
            JSON.stringify({
              buildId: "build-3",
              version: "0.1.19",
              commitHash: null,
              mainEntry: "/nix/store/build-3/main.cjs",
            }),
          );
          yield* TestClock.adjust("1 second");
          yield* harness.emitWatch("/etc", "static");
          yield* TestClock.adjust("250 millis");
          const newer = yield* external.getState;
          assert.isNotNull(newer);
          assert.equal(newer?.targetBuildId, "build-3");
          assert.equal(newer?.targetVersion, "0.1.19");
          assert.isNull(newer?.targetCommitHash);
          assert.notEqual(newer?.detectedAt, firstDetectedAt);

          // Rolling back to bootedBuildId clears externalUpdate back to null.
          harness.files.set(
            manifestPath,
            JSON.stringify({
              buildId: "build-1",
              version: "0.1.17",
              commitHash: "1111111",
              mainEntry: "/nix/store/build-1/main.cjs",
            }),
          );
          harness.emit("browser-window-focus");
          yield* TestClock.adjust("250 millis");
          assert.isNull(yield* external.getState);
        }),
      ).pipe(Effect.provide(Layer.merge(TestClock.layer(), harness.layer)));
    },
  );

  it.effect(
    "verifies mainEntry before relaunching and guards against duplicate apply calls",
    () => {
      const manifestPath = "/etc/t3code/runtime-manifest.json";
      const harness = makeExternalHarness({
        env: {
          T3CODE_EXTERNAL_RUNTIME_MANIFEST: manifestPath,
          T3CODE_BOOTED_BUILD_ID: "build-1",
        },
        initialFiles: {
          [manifestPath]: JSON.stringify({
            buildId: "build-2",
            version: "0.1.18",
            commitHash: "c9abe3d",
            mainEntry: "/nix/store/build-2/main.cjs",
          }),
        },
        existingPaths: ["/nix/store/build-2/main.cjs"],
      });

      return Effect.scoped(
        Effect.gen(function* () {
          const external = yield* DesktopExternalUpdates.DesktopExternalUpdates;
          yield* external.configure;
          assert.equal((yield* external.getState)?.targetBuildId, "build-2");

          const reasons: string[] = [];
          const relaunch = (reason: string) =>
            Effect.sync(() => {
              reasons.push(reason);
            });

          // If mainEntry vanishes before apply, refuse without relaunching.
          harness.existingPaths.delete("/nix/store/build-2/main.cjs");
          assert.deepEqual(yield* external.apply(relaunch), { accepted: false, completed: false });
          assert.deepEqual(reasons, []);

          // Once mainEntry is present, apply relaunches once and suppresses duplicate clicks.
          harness.existingPaths.add("/nix/store/build-2/main.cjs");
          assert.deepEqual(yield* external.apply(relaunch), { accepted: true, completed: true });
          assert.deepEqual(yield* external.apply(relaunch), { accepted: false, completed: false });
          assert.deepEqual(reasons, ["external bundle update"]);
        }),
      ).pipe(Effect.provide(Layer.merge(TestClock.layer(), harness.layer)));
    },
  );

  it.effect("merges externalUpdate into DesktopUpdates even when auto-update is disabled", () => {
    const manifestPath = "/etc/t3code/runtime-manifest.json";
    const harness = makeDesktopUpdatesHarness({
      env: {
        T3CODE_DESKTOP_MOCK_UPDATES: "false",
        T3CODE_DISABLE_AUTO_UPDATE: "true",
        T3CODE_EXTERNAL_RUNTIME_MANIFEST: manifestPath,
        T3CODE_BOOTED_BUILD_ID: "build-1",
      },
      files: {
        [manifestPath]: JSON.stringify({
          buildId: "build-2",
          version: "0.1.18",
          commitHash: "c9abe3d",
          mainEntry: "/nix/store/build-2/main.cjs",
        }),
      },
      existingPaths: ["/nix/store/build-2/main.cjs"],
    });

    return Effect.scoped(
      Effect.gen(function* () {
        const updates = yield* DesktopUpdates.DesktopUpdates;
        const { changes } = yield* updates.subscribe;
        const firstUpdate = yield* Stream.runHead(changes).pipe(Effect.forkChild);
        yield* updates.configure;
        yield* Fiber.join(firstUpdate);

        const state = yield* updates.getState;
        assert.equal(state.status, "disabled");
        assert.equal(state.externalUpdate?.targetBuildId, "build-2");
        assert.equal(state.externalUpdate?.targetVersion, "0.1.18");
        assert.equal(state.externalUpdate?.targetCommitHash, "c9abe3d");
        assert.equal(harness.sentStates.at(-1)?.externalUpdate?.targetBuildId, "build-2");

        // Rolling back to bootedBuildId propagates null through DesktopUpdates.
        harness.extraFiles.set(
          manifestPath,
          JSON.stringify({
            buildId: "build-1",
            version: "0.1.17",
            commitHash: "1111111",
            mainEntry: "/nix/store/build-1/main.cjs",
          }),
        );
        yield* TestClock.adjust("15 seconds");
        yield* Effect.yieldNow;
        assert.isNull((yield* updates.getState).externalUpdate);
        assert.isNull(harness.sentStates.at(-1)?.externalUpdate);
      }),
    ).pipe(Effect.provide(Layer.merge(TestClock.layer(), harness.layer)));
  });
});
