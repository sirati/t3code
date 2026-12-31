import * as Clock from "effect/Clock";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import type * as Electron from "electron";

import * as DesktopAppSettings from "../settings/DesktopAppSettings.ts";

export const WINDOW_RELAUNCH_HANDOFF_FILE = "window-relaunch-handoff.json";
export const WINDOW_RELAUNCH_HANDOFF_MAX_AGE_MS = 120_000;
const MAX_FUTURE_CLOCK_SKEW_MS = 5_000;

// A window snapped to a display edge can be reported 1px past that edge.
const SAVED_BOUNDS_EDGE_TOLERANCE_PX = 1;
const MIN_VISIBLE_OVERLAP_WIDTH_PX = 100;
const MIN_VISIBLE_OVERLAP_HEIGHT_PX = 80;

export type DisplayBounds = Pick<Electron.Rectangle, "x" | "y" | "width" | "height">;

export interface DisplayGeometry {
  readonly bounds: DisplayBounds;
  readonly workArea: DisplayBounds;
}

const DesktopWindowHandoffSchema = Schema.Struct({
  version: Schema.Literal(1),
  capturedAtMs: Schema.Finite,
  bounds: DesktopAppSettings.DesktopWindowBoundsSchema,
  normalBounds: DesktopAppSettings.DesktopWindowBoundsSchema,
  isMaximized: Schema.Boolean,
  isFullScreen: Schema.Boolean,
  isSimpleFullScreen: Schema.Boolean,
  isMinimized: Schema.Boolean,
  isFocused: Schema.Boolean,
  zoomLevel: Schema.Finite,
});

export type DesktopWindowHandoff = typeof DesktopWindowHandoffSchema.Type;

const DesktopWindowHandoffJson = Schema.fromJsonString(DesktopWindowHandoffSchema);
const decodeDesktopWindowHandoffJson = Schema.decodeUnknownEffect(DesktopWindowHandoffJson);
const encodeDesktopWindowHandoffJson = Schema.encodeEffect(DesktopWindowHandoffJson);

const DesktopWindowHandoffWriteOperation = Schema.Literals([
  "encode-document",
  "create-directory",
  "write-temporary-file",
  "replace-handoff-file",
]);
type DesktopWindowHandoffWriteOperation = typeof DesktopWindowHandoffWriteOperation.Type;

class DesktopWindowHandoffWriteError extends Schema.TaggedError<DesktopWindowHandoffWriteError>()(
  "DesktopWindowHandoffWriteError",
  {
    operation: DesktopWindowHandoffWriteOperation,
    path: Schema.String,
    cause: Schema.Defect(),
  },
) {
  override get message(): string {
    return `Desktop window relaunch handoff write failed during ${this.operation} at ${this.path}.`;
  }
}

export function windowFitsWithinDisplay(
  windowBounds: DesktopAppSettings.DesktopWindowBounds,
  displayBounds: DisplayBounds,
): boolean {
  const tolerance = SAVED_BOUNDS_EDGE_TOLERANCE_PX;
  return (
    windowBounds.x >= displayBounds.x - tolerance &&
    windowBounds.y >= displayBounds.y - tolerance &&
    windowBounds.x + windowBounds.width <= displayBounds.x + displayBounds.width + tolerance &&
    windowBounds.y + windowBounds.height <= displayBounds.y + displayBounds.height + tolerance
  );
}

function overlapDimensions(
  left: DisplayBounds,
  right: DisplayBounds,
): { readonly width: number; readonly height: number; readonly area: number } {
  const width = Math.min(left.x + left.width, right.x + right.width) - Math.max(left.x, right.x);
  const height = Math.min(left.y + left.height, right.y + right.height) - Math.max(left.y, right.y);
  return width > 0 && height > 0
    ? { width, height, area: width * height }
    : { width: 0, height: 0, area: 0 };
}

export function displayMatching<Display extends DisplayBounds>(
  bounds: DisplayBounds,
  displays: readonly Display[],
): Display | undefined {
  let match: Display | undefined;
  let matchArea = 0;
  for (const display of displays) {
    const { area } = overlapDimensions(bounds, display);
    if (area > matchArea) {
      match = display;
      matchArea = area;
    }
  }
  return match;
}

export function findMatchingDisplayGeometry(
  bounds: DisplayBounds,
  displays: readonly DisplayGeometry[],
): DisplayGeometry | undefined {
  let match: DisplayGeometry | undefined;
  let matchArea = 0;
  for (const display of displays) {
    const { area } = overlapDimensions(bounds, display.bounds);
    if (area > matchArea) {
      match = display;
      matchArea = area;
    }
  }
  return match;
}

function clampBoundsToRect(
  bounds: DesktopAppSettings.DesktopWindowBounds,
  container: DisplayBounds,
): DesktopAppSettings.DesktopWindowBounds {
  const width = Math.max(
    DesktopAppSettings.MIN_MAIN_WINDOW_SIZE.width,
    Math.min(Math.round(bounds.width), Math.round(container.width)),
  );
  const height = Math.max(
    DesktopAppSettings.MIN_MAIN_WINDOW_SIZE.height,
    Math.min(Math.round(bounds.height), Math.round(container.height)),
  );
  const maxX = Math.max(container.x, container.x + container.width - width);
  const maxY = Math.max(container.y, container.y + container.height - height);
  return {
    x: Math.round(Math.min(Math.max(bounds.x, container.x), maxX)),
    y: Math.round(Math.min(Math.max(bounds.y, container.y), maxY)),
    width,
    height,
  };
}

export function resolveInitialMainWindowBounds(
  persistedBounds: DesktopAppSettings.DesktopWindowBounds | null,
  displays: readonly DisplayBounds[],
): DesktopAppSettings.DesktopWindowBounds | typeof DesktopAppSettings.DEFAULT_MAIN_WINDOW_SIZE {
  if (
    persistedBounds !== null &&
    displays.some((display) => windowFitsWithinDisplay(persistedBounds, display))
  ) {
    return persistedBounds;
  }
  return DesktopAppSettings.DEFAULT_MAIN_WINDOW_SIZE;
}

export function resolveHandoffInitialWindowBounds(
  handoff: DesktopWindowHandoff,
  displays: readonly DisplayGeometry[],
  platform: NodeJS.Platform,
): DesktopAppSettings.DesktopWindowBounds | typeof DesktopAppSettings.DEFAULT_MAIN_WINDOW_SIZE {
  const matchingFromLive = findMatchingDisplayGeometry(handoff.bounds, displays);
  const matchingDisplay =
    matchingFromLive ?? findMatchingDisplayGeometry(handoff.normalBounds, displays);
  if (matchingDisplay === undefined) {
    return resolveInitialMainWindowBounds(
      handoff.normalBounds,
      displays.map((display) => display.bounds),
    );
  }

  if (handoff.isFullScreen || handoff.isSimpleFullScreen) {
    return clampBoundsToRect(handoff.normalBounds, matchingDisplay.bounds);
  }

  if (platform === "darwin" && handoff.isMaximized) {
    if (matchingFromLive !== undefined) {
      return clampBoundsToRect(handoff.bounds, matchingFromLive.workArea);
    }
    return clampBoundsToRect(matchingDisplay.workArea, matchingDisplay.workArea);
  }

  if (handoff.isMaximized) {
    return clampBoundsToRect(handoff.normalBounds, matchingDisplay.workArea);
  }

  const hasMeaningfulOverlap = displays.some((display) => {
    const overlap = overlapDimensions(handoff.bounds, display.workArea);
    return (
      overlap.width >= MIN_VISIBLE_OVERLAP_WIDTH_PX &&
      overlap.height >= MIN_VISIBLE_OVERLAP_HEIGHT_PX
    );
  });
  if (hasMeaningfulOverlap) {
    return handoff.bounds;
  }

  return clampBoundsToRect(
    matchingFromLive !== undefined ? handoff.bounds : handoff.normalBounds,
    matchingDisplay.workArea,
  );
}

export function resolveWindowRelaunchHandoffPath(path: Path.Path, baseDir: string): string {
  return path.join(baseDir, WINDOW_RELAUNCH_HANDOFF_FILE);
}

export const writeWindowRelaunchHandoff = Effect.fn("desktop.windowHandoff.write")(
  function* (input: {
    readonly fileSystem: FileSystem.FileSystem;
    readonly path: Path.Path;
    readonly random: SecureRandom.SecureRandom["Service"];
    readonly baseDir: string;
    readonly handoff: DesktopWindowHandoff;
  }): Effect.fn.Return<void, DesktopWindowHandoffWriteError> {
    const handoffPath = resolveWindowRelaunchHandoffPath(input.path, input.baseDir);
    const directory = input.path.dirname(handoffPath);
    const suffix = (yield* input.random.uuidV4()).replace(/-/g, "");
    const tempPath = `${handoffPath}.${process.pid}.${suffix}.tmp`;
    const encoded = yield* encodeDesktopWindowHandoffJson(input.handoff).pipe(
      Effect.mapError(
        (cause) =>
          new DesktopWindowHandoffWriteError({
            operation: "encode-document",
            path: handoffPath,
            cause,
          }),
      ),
    );
    yield* input.fileSystem.makeDirectory(directory, { recursive: true }).pipe(
      Effect.mapError(
        (cause) =>
          new DesktopWindowHandoffWriteError({
            operation: "create-directory",
            path: directory,
            cause,
          }),
      ),
    );
    yield* Effect.gen(function* () {
      yield* input.fileSystem.writeFileString(tempPath, `${encoded}\n`).pipe(
        Effect.mapError(
          (cause) =>
            new DesktopWindowHandoffWriteError({
              operation: "write-temporary-file",
              path: tempPath,
              cause,
            }),
        ),
      );
      yield* input.fileSystem.rename(tempPath, handoffPath).pipe(
        Effect.mapError(
          (cause) =>
            new DesktopWindowHandoffWriteError({
              operation: "replace-handoff-file",
              path: handoffPath,
              cause,
            }),
        ),
      );
    }).pipe(
      Effect.ensuring(input.fileSystem.remove(tempPath, { force: true }).pipe(Effect.ignore)),
    );
  },
);

export const consumeWindowRelaunchHandoff = Effect.fn("desktop.windowHandoff.consume")(
  function* (input: {
    readonly fileSystem: FileSystem.FileSystem;
    readonly path: Path.Path;
    readonly baseDir: string;
  }): Effect.fn.Return<Option.Option<DesktopWindowHandoff>> {
    const handoffPath = resolveWindowRelaunchHandoffPath(input.path, input.baseDir);
    const raw = yield* input.fileSystem.readFileString(handoffPath).pipe(
      Effect.asSome,
      Effect.catchIf(
        (cause) => cause.reason._tag === "NotFound",
        () => Effect.succeed(Option.none<string>()),
      ),
      Effect.catch(() =>
        input.fileSystem
          .remove(handoffPath, { force: true })
          .pipe(Effect.ignore, Effect.as(Option.none<string>())),
      ),
    );
    if (Option.isNone(raw)) {
      return Option.none();
    }
    yield* input.fileSystem.remove(handoffPath, { force: true }).pipe(Effect.ignore);
    const decoded = yield* decodeDesktopWindowHandoffJson(raw.value).pipe(
      Effect.asSome,
      Effect.orElseSucceed(() => Option.none<DesktopWindowHandoff>()),
    );
    if (Option.isNone(decoded)) {
      return Option.none();
    }
    const nowMs = yield* Clock.currentTimeMillis;
    const ageMs = nowMs - decoded.value.capturedAtMs;
    if (ageMs > WINDOW_RELAUNCH_HANDOFF_MAX_AGE_MS || ageMs < -MAX_FUTURE_CLOCK_SKEW_MS) {
      return Option.none();
    }
    return decoded;
  },
);

export const removeWindowRelaunchHandoff = Effect.fn("desktop.windowHandoff.remove")(
  function* (input: {
    readonly fileSystem: FileSystem.FileSystem;
    readonly path: Path.Path;
    readonly baseDir: string;
  }): Effect.fn.Return<void> {
    yield* input.fileSystem
      .remove(resolveWindowRelaunchHandoffPath(input.path, input.baseDir), { force: true })
      .pipe(Effect.ignore);
  },
);
