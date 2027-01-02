import type { DesktopExternalUpdateInfo } from "@t3tools/contracts/ipc";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as PubSub from "effect/PubSub";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";

import * as DesktopConfig from "../app/DesktopConfig.ts";
import * as DesktopObservability from "../app/DesktopObservability.ts";
import * as ElectronApp from "../electron/ElectronApp.ts";
import * as ElectronPowerMonitor from "../electron/ElectronPowerMonitor.ts";

const EXTERNAL_UPDATE_POLL_INTERVAL = Duration.seconds(15);
const EXTERNAL_UPDATE_TRIGGER_DEBOUNCE = Duration.millis(250);
const COMMIT_HASH_PATTERN = /^[0-9a-f]{7,40}$/i;

const ExternalRuntimeManifestSchema = Schema.fromJsonString(
  Schema.Struct({
    buildId: Schema.String,
    version: Schema.String,
    commitHash: Schema.optional(Schema.NullOr(Schema.String)),
    mainEntry: Schema.String,
  }),
);
const decodeExternalRuntimeManifest = Schema.decodeUnknownEffect(ExternalRuntimeManifestSchema);

const currentIsoTimestamp = DateTime.now.pipe(Effect.map(DateTime.formatIso));

interface NormalizedExternalManifest {
  readonly buildId: string;
  readonly version: string;
  readonly commitHash: string | null;
  readonly mainEntry: string;
}

type ManifestProbeResult =
  | { readonly _tag: "available"; readonly manifest: NormalizedExternalManifest }
  | { readonly _tag: "current" }
  | { readonly _tag: "unavailable" };

export class DesktopExternalUpdates extends Context.Service<
  DesktopExternalUpdates,
  {
    readonly isEnabled: boolean;
    readonly getState: Effect.Effect<DesktopExternalUpdateInfo | null>;
    readonly subscribe: Effect.Effect<
      {
        readonly latest: DesktopExternalUpdateInfo | null;
        readonly changes: Stream.Stream<DesktopExternalUpdateInfo | null>;
      },
      never,
      Scope.Scope
    >;
    readonly checkNow: Effect.Effect<DesktopExternalUpdateInfo | null>;
    readonly configure: Effect.Effect<void, never, Scope.Scope>;
    readonly apply: (
      relaunch: (reason: string) => Effect.Effect<void>,
    ) => Effect.Effect<{ readonly accepted: boolean; readonly completed: boolean }>;
  }
>()("@t3tools/desktop/updates/DesktopExternalUpdates") {}

const { logInfo: logExternalUpdateInfo } = DesktopObservability.makeComponentLogger(
  "desktop-external-updates",
);

function normalizeCommitHash(value: string | null | undefined): string | null {
  if (typeof value !== "string") return null;
  const trimmed = value.trim();
  if (trimmed.length === 0) return null;
  return COMMIT_HASH_PATTERN.test(trimmed) ? trimmed.toLowerCase() : trimmed;
}

function normalizeManifest(
  raw: typeof ExternalRuntimeManifestSchema.Type,
): Option.Option<NormalizedExternalManifest> {
  const buildId = raw.buildId.trim();
  const version = raw.version.trim();
  const mainEntry = raw.mainEntry.trim();
  if (buildId.length === 0 || version.length === 0 || mainEntry.length === 0) {
    return Option.none();
  }
  return Option.some({
    buildId,
    version,
    commitHash: normalizeCommitHash(raw.commitHash),
    mainEntry,
  });
}

function isSameExternalUpdate(
  left: DesktopExternalUpdateInfo | null,
  right: DesktopExternalUpdateInfo | null,
): boolean {
  if (left === right) return true;
  if (left === null || right === null) return false;
  return (
    left.targetBuildId === right.targetBuildId &&
    left.targetVersion === right.targetVersion &&
    left.targetCommitHash === right.targetCommitHash &&
    left.detectedAt === right.detectedAt
  );
}

function resolveWatchDirectories(
  manifestPath: string,
  pathService: Path.Path,
): ReadonlyArray<string> {
  const manifestDir = pathService.dirname(manifestPath);
  // nix-darwin activates /etc entries by atomically swapping /etc/static.
  if (manifestPath.startsWith("/etc/") && manifestDir !== "/etc") {
    return [manifestDir, "/etc"];
  }
  return [manifestDir];
}

const make = Effect.gen(function* () {
  const config = yield* DesktopConfig.DesktopConfig;
  const fileSystem = yield* FileSystem.FileSystem;
  const pathService = yield* Path.Path;
  const electronApp = yield* ElectronApp.ElectronApp;
  const powerMonitor = yield* ElectronPowerMonitor.ElectronPowerMonitor;

  const targetConfig = Option.all({
    manifestPath: config.externalRuntimeManifestPath,
    bootedBuildId: config.bootedBuildId,
  });
  const isEnabled = Option.isSome(targetConfig);

  const stateRef = yield* Ref.make<DesktopExternalUpdateInfo | null>(null);
  const stateChanges = yield* PubSub.sliding<DesktopExternalUpdateInfo | null>(16);
  const stateMutex = yield* Semaphore.make(1);
  const checkMutex = yield* Semaphore.make(1);
  const configuredRef = yield* Ref.make(false);
  const applyingRef = yield* Ref.make(false);

  const publishState = (next: DesktopExternalUpdateInfo | null) =>
    stateMutex.withPermits(1)(
      Effect.gen(function* () {
        const current = yield* Ref.get(stateRef);
        if (isSameExternalUpdate(current, next)) {
          return current;
        }
        yield* Ref.set(stateRef, next);
        yield* PubSub.publish(stateChanges, next);
        return next;
      }),
    );

  const probeManifest = Effect.fn("desktop.externalUpdates.probeManifest")(function* (
    manifestPath: string,
    bootedBuildId: string,
  ): Effect.fn.Return<ManifestProbeResult> {
    const raw = yield* fileSystem.readFileString(manifestPath, "utf-8").pipe(Effect.option);
    if (Option.isNone(raw)) {
      return { _tag: "unavailable" } as const;
    }

    const decoded = yield* decodeExternalRuntimeManifest(raw.value).pipe(
      Effect.map(normalizeManifest),
      Effect.orElseSucceed(() => Option.none<NormalizedExternalManifest>()),
    );
    if (Option.isNone(decoded)) {
      return { _tag: "unavailable" } as const;
    }

    const manifest = decoded.value;
    if (manifest.buildId === bootedBuildId) {
      return { _tag: "current" } as const;
    }

    const entryExists = yield* fileSystem
      .exists(manifest.mainEntry)
      .pipe(Effect.orElseSucceed(() => false));
    if (!entryExists) {
      return { _tag: "unavailable" } as const;
    }

    return { _tag: "available", manifest } as const;
  });

  const applyProbeToState = Effect.fn("desktop.externalUpdates.applyProbeToState")(function* (
    probe: ManifestProbeResult,
  ) {
    if (probe._tag === "unavailable") {
      return yield* Ref.get(stateRef);
    }

    if (probe._tag === "current") {
      const previous = yield* Ref.get(stateRef);
      const next = yield* publishState(null);
      if (previous !== null) {
        yield* logExternalUpdateInfo(
          "external bundle update cleared after returning to booted build",
          {
            previousBuildId: previous.targetBuildId,
          },
        );
      }
      return next;
    }

    const current = yield* Ref.get(stateRef);
    const detectedAt =
      current !== null && current.targetBuildId === probe.manifest.buildId
        ? current.detectedAt
        : yield* currentIsoTimestamp;
    const candidate: DesktopExternalUpdateInfo = {
      targetBuildId: probe.manifest.buildId,
      targetVersion: probe.manifest.version,
      targetCommitHash: probe.manifest.commitHash,
      detectedAt,
    };
    const changed = !isSameExternalUpdate(current, candidate);
    const published = yield* publishState(candidate);
    if (changed) {
      yield* logExternalUpdateInfo("detected external bundle update", {
        targetBuildId: candidate.targetBuildId,
        targetVersion: candidate.targetVersion,
        targetCommitHash: candidate.targetCommitHash,
      });
    }
    return published;
  });

  const checkNow = Effect.fn("desktop.externalUpdates.checkNow")(function* () {
    if (Option.isNone(targetConfig)) {
      return null;
    }
    return yield* checkMutex.withPermits(1)(
      probeManifest(targetConfig.value.manifestPath, targetConfig.value.bootedBuildId).pipe(
        Effect.flatMap(applyProbeToState),
      ),
    );
  });

  const configure: Effect.Effect<void, never, Scope.Scope> = Effect.gen(function* () {
    if (Option.isNone(targetConfig)) {
      return;
    }
    const started = yield* Ref.modify(configuredRef, (configured) =>
      configured ? ([false, true] as const) : ([true, true] as const),
    );
    if (!started) {
      return;
    }

    yield* checkNow();

    const triggers = yield* Queue.sliding<void>(1);
    const triggerDebouncedCheck = () => {
      Queue.offerUnsafe(triggers, undefined);
    };

    yield* Stream.fromQueue(triggers).pipe(
      Stream.debounce(EXTERNAL_UPDATE_TRIGGER_DEBOUNCE),
      Stream.runForEach(() => checkNow().pipe(Effect.asVoid)),
      Effect.forkScoped,
    );

    yield* Effect.sleep(EXTERNAL_UPDATE_POLL_INTERVAL).pipe(
      Effect.andThen(checkNow()),
      Effect.asVoid,
      Effect.forever,
      Effect.forkScoped,
    );

    yield* powerMonitor.onSimpleEvent("resume", triggerDebouncedCheck);
    yield* electronApp.on("browser-window-focus", triggerDebouncedCheck);

    for (const directory of resolveWatchDirectories(targetConfig.value.manifestPath, pathService)) {
      yield* fileSystem.watch(directory).pipe(
        Stream.catchCause(() => Stream.empty),
        Stream.runForEach(() => Effect.sync(triggerDebouncedCheck)),
        Effect.forkScoped,
      );
    }
  }).pipe(Effect.withSpan("desktop.externalUpdates.configure"));

  const apply = Effect.fn("desktop.externalUpdates.apply")(function* (
    relaunch: (reason: string) => Effect.Effect<void>,
  ) {
    if (Option.isNone(targetConfig)) {
      return { accepted: false, completed: false } as const;
    }
    return yield* checkMutex.withPermits(1)(
      Effect.gen(function* () {
        if (yield* Ref.get(applyingRef)) {
          return { accepted: false, completed: false } as const;
        }
        const probe = yield* probeManifest(
          targetConfig.value.manifestPath,
          targetConfig.value.bootedBuildId,
        );
        if (probe._tag === "current") {
          yield* applyProbeToState(probe);
          return { accepted: false, completed: false } as const;
        }
        if (probe._tag === "unavailable") {
          return { accepted: false, completed: false } as const;
        }
        yield* applyProbeToState(probe);
        const claimed = yield* Ref.modify(applyingRef, (applying) =>
          applying ? ([false, true] as const) : ([true, true] as const),
        );
        if (!claimed) {
          return { accepted: false, completed: false } as const;
        }
        yield* logExternalUpdateInfo("applying external bundle update", {
          targetBuildId: probe.manifest.buildId,
          targetVersion: probe.manifest.version,
        });
        yield* relaunch("external bundle update");
        return { accepted: true, completed: true } as const;
      }),
    );
  });

  return DesktopExternalUpdates.of({
    isEnabled,
    getState: Ref.get(stateRef),
    subscribe: stateMutex.withPermits(1)(
      Effect.gen(function* () {
        const subscription = yield* PubSub.subscribe(stateChanges);
        const latest = yield* Ref.get(stateRef);
        return { latest, changes: Stream.fromSubscription(subscription) };
      }),
    ),
    checkNow: checkNow(),
    configure,
    apply,
  });
});

export const layer = Layer.effect(DesktopExternalUpdates, make);
