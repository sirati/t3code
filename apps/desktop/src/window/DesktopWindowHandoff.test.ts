import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as TestClock from "effect/testing/TestClock";

import * as DesktopAppSettings from "../settings/DesktopAppSettings.ts";
import {
  WINDOW_RELAUNCH_HANDOFF_FILE,
  WINDOW_RELAUNCH_HANDOFF_MAX_AGE_MS,
  consumeWindowRelaunchHandoff,
  removeWindowRelaunchHandoff,
  resolveHandoffInitialWindowBounds,
  resolveWindowRelaunchHandoffPath,
  writeWindowRelaunchHandoff,
  type DesktopWindowHandoff,
  type DisplayGeometry,
} from "./DesktopWindowHandoff.ts";

const makeHandoff = (overrides: Partial<DesktopWindowHandoff> = {}): DesktopWindowHandoff => ({
  version: 1,
  capturedAtMs: 100_000,
  bounds: { x: 100, y: 80, width: 1200, height: 800 },
  normalBounds: { x: 100, y: 80, width: 1200, height: 800 },
  isMaximized: false,
  isFullScreen: false,
  isSimpleFullScreen: false,
  isMinimized: false,
  isFocused: true,
  zoomLevel: 0,
  ...overrides,
});

const withTempDir = <A, E, R>(
  run: (
    baseDir: string,
  ) => Effect.Effect<A, E, R | FileSystem.FileSystem | Path.Path | SecureRandom.SecureRandom>,
) =>
  Effect.scoped(
    Effect.gen(function* () {
      const fileSystem = yield* FileSystem.FileSystem;
      const baseDir = yield* fileSystem.makeTempDirectoryScoped({
        prefix: "t3-desktop-handoff-test-",
      });
      return yield* run(baseDir);
    }),
  ).pipe(Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)));

describe("DesktopWindowHandoff", () => {
  it.effect("writes, consumes once, and unlinks the handoff file", () =>
    withTempDir((baseDir) =>
      Effect.gen(function* () {
        const fileSystem = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const random = yield* SecureRandom.SecureRandom;
        yield* TestClock.setTime(110_000);

        const handoff = makeHandoff({
          capturedAtMs: 100_000,
          bounds: { x: 1920, y: 25, width: 2560, height: 1415 },
          normalBounds: { x: 2040, y: 80, width: 1320, height: 880 },
          isMaximized: true,
          zoomLevel: 1.5,
        });

        yield* writeWindowRelaunchHandoff({ fileSystem, path, random, baseDir, handoff });

        const handoffPath = resolveWindowRelaunchHandoffPath(path, baseDir);
        assert.equal(path.basename(handoffPath), WINDOW_RELAUNCH_HANDOFF_FILE);
        assert.isTrue(yield* fileSystem.exists(handoffPath));

        const firstRead = yield* consumeWindowRelaunchHandoff({ fileSystem, path, baseDir });
        assert.deepEqual(firstRead, Option.some(handoff));
        assert.isFalse(yield* fileSystem.exists(handoffPath));

        const secondRead = yield* consumeWindowRelaunchHandoff({ fileSystem, path, baseDir });
        assert.isTrue(Option.isNone(secondRead));
      }),
    ),
  );

  it.effect("expires stale handoffs older than 120 seconds and unlinks them", () =>
    withTempDir((baseDir) =>
      Effect.gen(function* () {
        const fileSystem = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const random = yield* SecureRandom.SecureRandom;
        const handoffPath = resolveWindowRelaunchHandoffPath(path, baseDir);

        yield* writeWindowRelaunchHandoff({
          fileSystem,
          path,
          random,
          baseDir,
          handoff: makeHandoff({ capturedAtMs: 100_000 }),
        });

        yield* TestClock.setTime(100_000 + WINDOW_RELAUNCH_HANDOFF_MAX_AGE_MS + 1);
        const consumed = yield* consumeWindowRelaunchHandoff({ fileSystem, path, baseDir });
        assert.isTrue(Option.isNone(consumed));
        assert.isFalse(yield* fileSystem.exists(handoffPath));
      }),
    ),
  );

  it.effect("ignores and unlinks corrupt or schema-invalid handoff files", () =>
    withTempDir((baseDir) =>
      Effect.gen(function* () {
        const fileSystem = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const handoffPath = resolveWindowRelaunchHandoffPath(path, baseDir);
        yield* TestClock.setTime(100_000);

        for (const payload of [
          "{not-valid-json",
          JSON.stringify({ version: 2, capturedAtMs: 100_000 }),
          JSON.stringify({ ...makeHandoff(), bounds: { x: 0, y: 0, width: 100, height: 100 } }),
        ]) {
          yield* fileSystem.writeFileString(handoffPath, payload);
          const consumed = yield* consumeWindowRelaunchHandoff({ fileSystem, path, baseDir });
          assert.isTrue(Option.isNone(consumed), payload);
          assert.isFalse(yield* fileSystem.exists(handoffPath), payload);
        }
      }),
    ),
  );

  it.effect("removes a written handoff cleanly via removeWindowRelaunchHandoff", () =>
    withTempDir((baseDir) =>
      Effect.gen(function* () {
        const fileSystem = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const random = yield* SecureRandom.SecureRandom;
        const handoffPath = resolveWindowRelaunchHandoffPath(path, baseDir);

        yield* writeWindowRelaunchHandoff({
          fileSystem,
          path,
          random,
          baseDir,
          handoff: makeHandoff(),
        });
        assert.isTrue(yield* fileSystem.exists(handoffPath));

        yield* removeWindowRelaunchHandoff({ fileSystem, path, baseDir });
        assert.isFalse(yield* fileSystem.exists(handoffPath));
      }),
    ),
  );

  describe("resolveHandoffInitialWindowBounds", () => {
    const primaryDisplay: DisplayGeometry = {
      bounds: { x: 0, y: 0, width: 1920, height: 1080 },
      workArea: { x: 0, y: 25, width: 1920, height: 1055 },
    };
    const secondaryDisplay: DisplayGeometry = {
      bounds: { x: 1920, y: 0, width: 2560, height: 1440 },
      workArea: { x: 1920, y: 25, width: 2560, height: 1415 },
    };
    const displays = [primaryDisplay, secondaryDisplay] as const;

    it("preserves exact non-maximized bounds even with >1px edge overhang on macOS", () => {
      const overhangingBounds = { x: -24, y: 40, width: 1200, height: 800 };
      const resolved = resolveHandoffInitialWindowBounds(
        makeHandoff({
          bounds: overhangingBounds,
          normalBounds: overhangingBounds,
          isMaximized: false,
        }),
        displays,
        "darwin",
      );

      assert.deepEqual(resolved, overhangingBounds);
    });

    it("clamps a mostly off-screen window into the matching display workArea", () => {
      const bareEdgeBounds = { x: 1870, y: 100, width: 1100, height: 780 };
      const resolved = resolveHandoffInitialWindowBounds(
        makeHandoff({
          bounds: bareEdgeBounds,
          normalBounds: bareEdgeBounds,
          isMaximized: false,
        }),
        [primaryDisplay],
        "darwin",
      );

      assert.deepEqual(resolved, { x: 820, y: 100, width: 1100, height: 780 });
    });

    it("opens a maximized macOS window directly at its exact maximized frame on a secondary display", () => {
      const maximizedFrame = { x: 1920, y: 25, width: 2560, height: 1415 };
      const normalFrame = { x: 2040, y: 80, width: 1320, height: 880 };
      const resolved = resolveHandoffInitialWindowBounds(
        makeHandoff({
          bounds: maximizedFrame,
          normalBounds: normalFrame,
          isMaximized: true,
        }),
        displays,
        "darwin",
      );

      assert.deepEqual(resolved, maximizedFrame);
    });

    it("clamps a maximized macOS window gently if the target workArea shrank", () => {
      const shrunkSecondary: DisplayGeometry = {
        bounds: secondaryDisplay.bounds,
        workArea: { x: 1920, y: 25, width: 2560, height: 1340 },
      };
      const resolved = resolveHandoffInitialWindowBounds(
        makeHandoff({
          bounds: { x: 1920, y: 25, width: 2560, height: 1415 },
          normalBounds: { x: 2040, y: 80, width: 1320, height: 880 },
          isMaximized: true,
        }),
        [primaryDisplay, shrunkSecondary],
        "darwin",
      );

      assert.deepEqual(resolved, { x: 1920, y: 25, width: 2560, height: 1340 });
    });

    it("uses normalBounds on the matching display for maximized non-macOS windows", () => {
      const normalFrame = { x: 2040, y: 80, width: 1320, height: 880 };
      const resolved = resolveHandoffInitialWindowBounds(
        makeHandoff({
          bounds: { x: 1920, y: 0, width: 2560, height: 1440 },
          normalBounds: normalFrame,
          isMaximized: true,
        }),
        displays,
        "win32",
      );

      assert.deepEqual(resolved, normalFrame);
    });

    it("returns normalBounds clamped to the matching display for fullscreen and simple fullscreen", () => {
      const normalFrame = { x: 2040, y: 80, width: 1320, height: 880 };
      for (const flag of [{ isFullScreen: true }, { isSimpleFullScreen: true }] as const) {
        const resolved = resolveHandoffInitialWindowBounds(
          makeHandoff({
            bounds: secondaryDisplay.bounds,
            normalBounds: normalFrame,
            ...flag,
          }),
          displays,
          "darwin",
        );
        assert.deepEqual(resolved, normalFrame);
      }

      const oversizedNormal = { x: 3900, y: 900, width: 1400, height: 900 };
      const clamped = resolveHandoffInitialWindowBounds(
        makeHandoff({
          bounds: secondaryDisplay.bounds,
          normalBounds: oversizedNormal,
          isFullScreen: true,
        }),
        displays,
        "darwin",
      );
      assert.deepEqual(clamped, { x: 3080, y: 540, width: 1400, height: 900 });
    });

    it("falls back to default size when the previous monitor is disconnected with zero overlap", () => {
      const resolved = resolveHandoffInitialWindowBounds(
        makeHandoff({
          bounds: { x: 2040, y: 80, width: 1320, height: 880 },
          normalBounds: { x: 2040, y: 80, width: 1320, height: 880 },
        }),
        [primaryDisplay],
        "darwin",
      );

      assert.deepEqual(resolved, DesktopAppSettings.DEFAULT_MAIN_WINDOW_SIZE);
    });
  });
});
