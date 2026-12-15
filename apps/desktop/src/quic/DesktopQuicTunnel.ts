// oxlint-disable effecttsgo/node-builtin-import -- Loads the in-process Rust Node-API (.node) QUIC flaky-link client module.
import * as NodeFS from "node:fs";
import * as NodeModule from "node:module";
import * as NodePath from "node:path";

import {
  DesktopQuicTunnelEnsureInputSchema,
  DesktopQuicTunnelEnsureResultSchema,
  DesktopQuicTunnelStatusSchema,
  type DesktopQuicTunnelEnsureInput,
  type DesktopQuicTunnelEnsureResult,
  type DesktopQuicTunnelStatus,
  type QuicRedundancyMode,
} from "@t3tools/contracts";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";

import * as ElectronPowerMonitor from "../electron/ElectronPowerMonitor.ts";

const QUIC_ADDON_PATH_ENV = "T3CODE_QUIC_ADDON_PATH";
const FAILED_PROBE_COOLDOWN_MS = 15_000;

const encodeEnsureInputJson = Schema.encodeEffect(
  Schema.fromJsonString(DesktopQuicTunnelEnsureInputSchema),
);
const decodeEnsureResultJson = Schema.decodeEffect(
  Schema.fromJsonString(DesktopQuicTunnelEnsureResultSchema),
);
const decodeTunnelStatusesJson = Schema.decodeEffect(
  Schema.fromJsonString(Schema.Array(DesktopQuicTunnelStatusSchema)),
);

export class DesktopQuicTunnel extends Context.Service<
  DesktopQuicTunnel,
  {
    readonly ensureTunnel: (
      input: DesktopQuicTunnelEnsureInput,
    ) => Effect.Effect<DesktopQuicTunnelEnsureResult | null>;
    readonly getTunnelStatuses: Effect.Effect<readonly DesktopQuicTunnelStatus[]>;
    readonly migrateTunnels: Effect.Effect<void>;
    readonly setRedundancyMode: (mode: QuicRedundancyMode) => Effect.Effect<void>;
    readonly closeAllTunnels: Effect.Effect<void>;
  }
>()("@t3tools/desktop/quic/DesktopQuicTunnel") {}

interface NativeQuicTunnelManager {
  ensureTunnel(requestJson: string): Promise<string>;
  getTunnelStatuses(): Promise<string>;
  migrateTunnels(): void;
  setRedundancyMode(mode: string): void;
  closeAllTunnels(): void;
}

interface NativeQuicAddon {
  QuicTunnelManager: new () => NativeQuicTunnelManager;
}

function addonFileCandidates(
  platform: NodeJS.Platform,
  arch: NodeJS.Architecture,
): readonly string[] {
  const archTag = arch === "arm64" ? "arm64" : "x64";
  if (platform === "darwin") {
    return [`t3-quic-node.darwin-${archTag}.node`, "libt3_quic_node.dylib"];
  }
  if (platform === "win32") {
    return [`t3-quic-node.win32-${archTag}-msvc.node`, "t3_quic_node.dll"];
  }
  return [`t3-quic-node.linux-${archTag}-gnu.node`, "libt3_quic_node.so"];
}

function isReadableFile(candidate: string): boolean {
  try {
    return NodeFS.statSync(candidate).isFile();
  } catch {
    return false;
  }
}

function resolveDesktopQuicAddonPath(
  env: NodeJS.ProcessEnv,
  platform: NodeJS.Platform,
  arch: NodeJS.Architecture,
): string | undefined {
  const fromEnv = env[QUIC_ADDON_PATH_ENV]?.trim();
  if (fromEnv && isReadableFile(fromEnv)) {
    return fromEnv;
  }
  const names = addonFileCandidates(platform, arch);
  const dirs = [
    NodePath.resolve(import.meta.dirname, "../../../../native/quic-bridge/target/release"),
    NodePath.resolve(import.meta.dirname, "../../../../native/quic-bridge/target/debug"),
    NodePath.resolve(import.meta.dirname, "../../../native/quic-bridge/target/release"),
    NodePath.resolve(import.meta.dirname, "../../../native/quic-bridge/target/debug"),
  ];
  for (const dir of dirs) {
    for (const name of names) {
      const candidate = NodePath.join(dir, name);
      if (isReadableFile(candidate)) return candidate;
    }
  }
  return undefined;
}

function loadNativeManager(
  env: NodeJS.ProcessEnv,
  platform: NodeJS.Platform,
  arch: NodeJS.Architecture,
): NativeQuicTunnelManager | undefined {
  const addonPath = resolveDesktopQuicAddonPath(env, platform, arch);
  if (!addonPath) return undefined;
  try {
    const req = NodeModule.createRequire(import.meta.url);
    const mod = req(addonPath) as Partial<NativeQuicAddon>;
    if (typeof mod.QuicTunnelManager !== "function") return undefined;
    return new mod.QuicTunnelManager();
  } catch {
    return undefined;
  }
}

function tunnelKey(input: DesktopQuicTunnelEnsureInput): string {
  return `${input.remoteHost.toLowerCase()}:${input.quicPort}:${input.fingerprintSha256.toLowerCase()}`;
}

const make = Effect.gen(function* () {
  const env = yield* HostProcess.Environment;
  const platform = yield* HostProcess.Platform;
  const arch = yield* HostProcess.Architecture;
  const powerMonitor = yield* ElectronPowerMonitor.ElectronPowerMonitor;

  let manager: NativeQuicTunnelManager | undefined;
  let loadAttempted = false;
  const ensureNativeManager = (): NativeQuicTunnelManager | undefined => {
    if (!loadAttempted) {
      loadAttempted = true;
      manager = loadNativeManager(env, platform, arch);
    }
    return manager;
  };

  const failedCooldownUntil = new Map<string, number>();
  let currentMode: QuicRedundancyMode = "auto";

  const closeAll = () => {
    manager?.closeAllTunnels();
  };

  yield* Effect.addFinalizer(() => Effect.sync(closeAll));

  yield* powerMonitor.onSimpleEvent("resume", () => {
    failedCooldownUntil.clear();
    manager?.migrateTunnels();
  });

  return DesktopQuicTunnel.of({
    ensureTunnel: Effect.fn("DesktopQuicTunnel.ensureTunnel")(function* (input) {
      const nativeManager = ensureNativeManager();
      if (!nativeManager) {
        return null;
      }
      const key = tunnelKey(input);
      const nowMs = yield* Clock.currentTimeMillis;
      const cooldownUntil = failedCooldownUntil.get(key);
      if (cooldownUntil !== undefined && nowMs < cooldownUntil) {
        return null;
      }

      const payload = yield* encodeEnsureInputJson({
        ...input,
        redundancyMode: input.redundancyMode ?? currentMode,
      }).pipe(Effect.orElseSucceed(() => null));
      if (payload === null) {
        return null;
      }

      const raw = yield* Effect.tryPromise({
        try: () => nativeManager.ensureTunnel(payload),
        catch: () => null,
      }).pipe(Effect.orElseSucceed(() => null));

      if (raw === null) {
        const failedAt = yield* Clock.currentTimeMillis;
        failedCooldownUntil.set(key, failedAt + FAILED_PROBE_COOLDOWN_MS);
        return null;
      }
      failedCooldownUntil.delete(key);
      return yield* decodeEnsureResultJson(raw).pipe(Effect.orElseSucceed(() => null));
    }),
    getTunnelStatuses: Effect.gen(function* () {
      const nativeManager = ensureNativeManager();
      if (!nativeManager) {
        return [] as readonly DesktopQuicTunnelStatus[];
      }
      const raw = yield* Effect.tryPromise({
        try: () => nativeManager.getTunnelStatuses(),
        catch: () => "[]",
      }).pipe(Effect.orElseSucceed(() => "[]"));
      return yield* decodeTunnelStatusesJson(raw).pipe(
        Effect.orElseSucceed(() => [] as readonly DesktopQuicTunnelStatus[]),
      );
    }),
    migrateTunnels: Effect.sync(() => {
      failedCooldownUntil.clear();
      manager?.migrateTunnels();
    }),
    setRedundancyMode: Effect.fn("DesktopQuicTunnel.setRedundancyMode")(function* (mode) {
      yield* Effect.sync(() => {
        currentMode = mode;
        const nativeManager = ensureNativeManager();
        try {
          nativeManager?.setRedundancyMode(mode);
        } catch {
          // Ignore invalid mode errors.
        }
      });
    }),
    closeAllTunnels: Effect.sync(closeAll),
  });
});

export const layer = Layer.effect(DesktopQuicTunnel, make);
