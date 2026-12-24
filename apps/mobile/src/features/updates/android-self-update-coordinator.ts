import { enabledEnvironmentIds } from "@t3tools/client-runtime/state/connections";
import { Atom } from "effect/reactivity";
import { getMessages, msg } from "gt-react-native";
import { AppState, Platform } from "react-native";

import * as Dialog from "../../components/ui/Dialog";
import { environmentCatalog } from "../../connection/catalog";
import {
  type AndroidSelfUpdateInstallResult,
  type AndroidSelfUpdateProgressEvent,
  type CachedAndroidSelfUpdate,
  type CheckedAndroidUpdate,
  checkAndroidSelfUpdate,
  downloadAndroidSelfUpdate,
  flushPendingAndroidUpdateProfiles,
  getAndroidSelfUpdateConfig,
  getCachedAndroidSelfUpdate,
  installCachedAndroidSelfUpdate,
  openAndroidInstallPermissionSettings,
  subscribeAndroidSelfUpdateProgress,
} from "../../native/androidSelfUpdate";
import { getMobileQuicTunnelStatuses } from "../../native/quicTunnel";
import { appAtomRegistry } from "../../state/atom-registry";
import { composerAttachmentUploadsAtom } from "../../state/composer-attachment-uploads";
import { connectedEnvironmentIdsAtom, environmentPresentations } from "../../state/presentation";
import { environmentShell } from "../../state/shell";
import {
  getLoadingThreadCount,
  steadyShellsHoldingAtom,
  syncingThreadsEnvironmentIdsAtom,
} from "../../state/threads";
import {
  ANDROID_UPDATE_IDLE_DWELL_MS,
  type AndroidUpdateCapacitySnapshot,
  type AndroidUpdateIdleReason,
  createIdleDwellTracker,
  doesCachedUpdateSatisfyManifest,
  evaluateAndroidUpdateIdleCapacity,
  shouldAutoPromptForCachedUpdate,
} from "./android-self-update-idle";

export type AndroidSelfUpdatePhase =
  | "idle"
  | "checking"
  | "available"
  | "waiting_for_idle"
  | "downloading"
  | "ready"
  | "needs_permission"
  | "up_to_date"
  | "error";

export interface AndroidSelfUpdateState {
  readonly phase: AndroidSelfUpdatePhase;
  readonly cached: CachedAndroidSelfUpdate | null;
  readonly checked: CheckedAndroidUpdate | null;
  readonly progress: AndroidSelfUpdateProgressEvent | null;
  readonly idleWaitReason: AndroidUpdateIdleReason | null;
  readonly errorDetail: string | null;
  readonly lastCheckedAtMs: number | null;
}

const INITIAL_STATE: AndroidSelfUpdateState = {
  phase: "idle",
  cached: null,
  checked: null,
  progress: null,
  idleWaitReason: null,
  errorDetail: null,
  lastCheckedAtMs: null,
};

export const androidSelfUpdateStateAtom = Atom.make<AndroidSelfUpdateState>(INITIAL_STATE).pipe(
  Atom.keepAlive,
  Atom.withLabel("mobile-android-self-update"),
);

const PERIODIC_CHECK_INTERVAL_MS = 15 * 60 * 1000;
const FOREGROUND_RECHECK_MIN_INTERVAL_MS = 60 * 1000;
const IDLE_POLL_INTERVAL_MS = 1_500;
const STARTUP_CHECK_DELAY_MS = 3_000;
const DOWNLOAD_RETRY_BACKOFF_MS = 5 * 60 * 1000;

let activeCheckPromise: Promise<CheckedAndroidUpdate | null> | null = null;
let activeDownloadPromise: Promise<CachedAndroidSelfUpdate | null> | null = null;
let promptedSha256: string | null = null;
let promptOpen = false;
let lastFailedDownloadAtMs = 0;
let lastFailedDownloadSha256: string | null = null;
let idlePollTimer: ReturnType<typeof setInterval> | null = null;
let idleSampleInFlight = false;
const idleDwell = createIdleDwellTracker(ANDROID_UPDATE_IDLE_DWELL_MS);

function getState(): AndroidSelfUpdateState {
  return appAtomRegistry.get(androidSelfUpdateStateAtom);
}

function patchState(patch: Partial<AndroidSelfUpdateState>): void {
  appAtomRegistry.update(androidSelfUpdateStateAtom, (current) => ({ ...current, ...patch }));
}

function formatMegabytes(bytes: number): string {
  if (!Number.isFinite(bytes) || bytes <= 0) return "0 MB";
  return `${(bytes / (1024 * 1024)).toFixed(1)} MB`;
}

async function sampleAndroidUpdateCapacity(
  pinnedHost: string,
): Promise<AndroidUpdateCapacitySnapshot> {
  const catalog = appAtomRegistry.get(environmentCatalog.catalogValueAtom);
  const enabledIds = enabledEnvironmentIds(catalog);
  let connectedEnvironmentCount = 0;
  let connectingEnvironmentCount = 0;
  let syncingEnvironmentCount = 0;

  for (const environmentId of enabledIds) {
    const phase = appAtomRegistry.get(environmentPresentations.connectionPhaseAtom(environmentId));
    if (phase === "connected") {
      connectedEnvironmentCount += 1;
    } else if (phase === "connecting" || phase === "reconnecting") {
      connectingEnvironmentCount += 1;
    }
    const shell = appAtomRegistry.get(environmentShell.stateValueAtom(environmentId));
    if (shell.status === "synchronizing") {
      syncingEnvironmentCount += 1;
    }
  }

  const syncingIds = appAtomRegistry.get(syncingThreadsEnvironmentIdsAtom);
  if (syncingIds.size > syncingEnvironmentCount) {
    syncingEnvironmentCount = syncingIds.size;
  }

  const steadyShellsHolding = appAtomRegistry.get(steadyShellsHoldingAtom);
  const loadingThreadCount = getLoadingThreadCount();

  const uploadStates = appAtomRegistry.get(composerAttachmentUploadsAtom);
  let activeUploadCount = 0;
  for (const upload of Object.values(uploadStates)) {
    if (upload.status !== "ready" && upload.status !== "failed") {
      activeUploadCount += 1;
    }
  }

  const normalizedHost = pinnedHost.trim().toLowerCase();
  const tunnels = await getMobileQuicTunnelStatuses().catch(() => []);
  const matchingTunnel =
    tunnels.find((tunnel) => tunnel.remoteHost.trim().toLowerCase() === normalizedHost) ??
    tunnels[0] ??
    null;

  let quicTunnel: AndroidUpdateCapacitySnapshot["quicTunnel"] = null;
  if (matchingTunnel !== null) {
    const history5m = matchingTunnel.history5m ?? [];
    const latestSample = history5m[history5m.length - 1];
    const recentTotalBytesPerSec = latestSample
      ? (latestSample.upBytesPerSec ?? 0) + (latestSample.downBytesPerSec ?? 0)
      : 0;
    quicTunnel = {
      connected: matchingTunnel.connected,
      bulkActiveTransfers: matchingTunnel.bulkActiveTransfers ?? 0,
      recentTotalBytesPerSec,
      lossPct: matchingTunnel.quicLossRate * 100,
    };
  }

  return {
    appState: AppState.currentState ?? "unknown",
    connectedEnvironmentCount,
    connectingEnvironmentCount,
    syncingEnvironmentCount,
    steadyShellsHolding,
    loadingThreadCount,
    activeUploadCount,
    quicTunnel,
  };
}

function stopIdlePoll(): void {
  if (idlePollTimer !== null) {
    clearInterval(idlePollTimer);
    idlePollTimer = null;
  }
  idleDwell.reset();
}

async function promptReadyUpdateIfNeeded(cached: CachedAndroidSelfUpdate): Promise<void> {
  const config = getAndroidSelfUpdateConfig();
  if (promptOpen) return;
  if (
    !shouldAutoPromptForCachedUpdate({
      cached,
      installedVersionCode: config.installedVersionCode,
      promptedSha256,
      appActive: AppState.currentState === "active",
    })
  ) {
    return;
  }

  promptedSha256 = cached.sha256;
  promptOpen = true;
  try {
    const m = await getMessages();
    const version = cached.versionName || `build ${cached.versionCode}`;
    const size = formatMegabytes(cached.sizeBytes);
    await new Promise<void>((resolve) => {
      Dialog.alert(
        m(msg("Update ready")),
        m(msg`T3 Code ${{ version }} (${{ size }}) has been downloaded and is ready to install.`),
        [
          {
            text: m(msg("Later")),
            style: "cancel",
            onPress: () => resolve(),
          },
          {
            text: m(msg("Install now")),
            onPress: () => {
              resolve();
              void installReadyAndroidSelfUpdateManual().catch(() => {});
            },
          },
        ],
        {
          cancelable: true,
          onDismiss: () => resolve(),
        },
      );
    });
  } finally {
    promptOpen = false;
  }
}

async function runDownload(
  checked: CheckedAndroidUpdate,
  mode: "background" | "manual",
): Promise<CachedAndroidSelfUpdate | null> {
  if (activeDownloadPromise) {
    return activeDownloadPromise;
  }

  stopIdlePoll();
  patchState({
    phase: "downloading",
    progress: null,
    idleWaitReason: null,
    errorDetail: null,
  });

  let promise: Promise<CachedAndroidSelfUpdate | null> | null = null;
  promise = (async (): Promise<CachedAndroidSelfUpdate | null> => {
    try {
      const result = await downloadAndroidSelfUpdate(checked);
      const cached: CachedAndroidSelfUpdate = {
        versionCode: result.versionCode,
        versionName: result.versionName || checked.manifest.versionName,
        sha256: result.sha256,
        sizeBytes: result.sizeBytes,
        originHost: result.originHost || checked.originHost,
        transport: result.transport,
        downloadedAtMs: result.downloadedAtMs,
        ...(result.goodputMbps !== undefined ? { goodputMbps: result.goodputMbps } : {}),
      };
      lastFailedDownloadSha256 = null;
      lastFailedDownloadAtMs = 0;
      patchState({
        phase: "ready",
        cached,
        checked,
        progress: null,
        idleWaitReason: null,
        errorDetail: null,
      });
      if (mode === "background") {
        void promptReadyUpdateIfNeeded(cached);
      }
      return cached;
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      lastFailedDownloadSha256 = checked.manifest.sha256;
      lastFailedDownloadAtMs = Date.now();
      const existingCached = await getCachedAndroidSelfUpdate();
      patchState({
        phase: mode === "manual" ? "error" : existingCached ? "ready" : "available",
        cached: existingCached,
        progress: null,
        idleWaitReason: null,
        errorDetail: mode === "manual" ? message : null,
      });
      if (mode === "manual") {
        throw error;
      }
      return null;
    } finally {
      if (activeDownloadPromise === promise) {
        activeDownloadPromise = null;
      }
    }
  })();

  activeDownloadPromise = promise;
  return promise;
}

function scheduleIdleBackgroundDownload(checked: CheckedAndroidUpdate): void {
  if (activeDownloadPromise) return;
  if (
    lastFailedDownloadSha256 === checked.manifest.sha256 &&
    Date.now() - lastFailedDownloadAtMs < DOWNLOAD_RETRY_BACKOFF_MS
  ) {
    return;
  }

  stopIdlePoll();
  const pinnedHost = checked.originHost;

  const tick = async () => {
    if (idleSampleInFlight || activeDownloadPromise) {
      if (activeDownloadPromise) stopIdlePoll();
      return;
    }
    idleSampleInFlight = true;
    try {
      const current = getState();
      if (
        current.checked === null ||
        !current.checked.isNewer ||
        doesCachedUpdateSatisfyManifest(current.cached, current.checked.manifest)
      ) {
        stopIdlePoll();
        return;
      }
      const snapshot = await sampleAndroidUpdateCapacity(pinnedHost);
      const latest = getState();
      if (
        activeDownloadPromise ||
        latest.checked === null ||
        !latest.checked.isNewer ||
        doesCachedUpdateSatisfyManifest(latest.cached, latest.checked.manifest)
      ) {
        stopIdlePoll();
        return;
      }
      const decision = evaluateAndroidUpdateIdleCapacity(snapshot);
      if (idleDwell.sample(decision, Date.now())) {
        stopIdlePoll();
        void runDownload(latest.checked, "background");
        return;
      }
      if (latest.phase !== "waiting_for_idle" || latest.idleWaitReason !== decision.reason) {
        patchState({
          phase: "waiting_for_idle",
          idleWaitReason: decision.reason,
        });
      }
    } finally {
      idleSampleInFlight = false;
    }
  };

  void tick();
  if (!activeDownloadPromise) {
    idlePollTimer = setInterval(() => {
      void tick();
    }, IDLE_POLL_INTERVAL_MS);
  }
}

async function runUpdateCheck(mode: "background" | "manual"): Promise<CheckedAndroidUpdate | null> {
  const config = getAndroidSelfUpdateConfig();
  if (!config.enabled || config.allowedHosts.length === 0) return null;
  if (activeCheckPromise) return activeCheckPromise;

  const pinnedHost = config.allowedHosts[0] ?? "";
  const existingCached = await getCachedAndroidSelfUpdate();
  if (mode === "manual") {
    patchState({
      phase: "checking",
      cached: existingCached,
      errorDetail: null,
    });
  } else if (existingCached !== getState().cached) {
    patchState({ cached: existingCached });
  }

  let promise: Promise<CheckedAndroidUpdate | null> | null = null;
  promise = (async (): Promise<CheckedAndroidUpdate | null> => {
    try {
      const checked = await checkAndroidSelfUpdate(pinnedHost);
      const cached = await getCachedAndroidSelfUpdate();
      const now = Date.now();

      if (checked === null || !checked.isNewer) {
        stopIdlePoll();
        patchState({
          phase: cached ? "ready" : mode === "manual" ? "up_to_date" : "idle",
          cached,
          checked,
          idleWaitReason: null,
          errorDetail: null,
          lastCheckedAtMs: now,
        });
        if (mode === "background" && cached) {
          void promptReadyUpdateIfNeeded(cached);
        }
        return checked;
      }

      if (doesCachedUpdateSatisfyManifest(cached, checked.manifest)) {
        stopIdlePoll();
        patchState({
          phase: "ready",
          cached,
          checked,
          idleWaitReason: null,
          errorDetail: null,
          lastCheckedAtMs: now,
        });
        if (mode === "background" && cached) {
          void promptReadyUpdateIfNeeded(cached);
        }
        return checked;
      }

      patchState({
        phase: activeDownloadPromise ? "downloading" : "available",
        cached,
        checked,
        errorDetail: null,
        lastCheckedAtMs: now,
      });
      if (!activeDownloadPromise) {
        scheduleIdleBackgroundDownload(checked);
      }
      return checked;
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      const cached = await getCachedAndroidSelfUpdate();
      patchState({
        phase: mode === "manual" ? "error" : cached ? "ready" : getState().phase,
        cached,
        errorDetail: mode === "manual" ? message : null,
      });
      if (mode === "background" && cached) {
        void promptReadyUpdateIfNeeded(cached);
      }
      return null;
    } finally {
      if (activeCheckPromise === promise) {
        activeCheckPromise = null;
      }
    }
  })();

  activeCheckPromise = promise;
  return promise;
}

export async function checkAndroidSelfUpdateManual(): Promise<CheckedAndroidUpdate | null> {
  return runUpdateCheck("manual");
}

export async function installReadyAndroidSelfUpdateManual(): Promise<AndroidSelfUpdateInstallResult | null> {
  const cached = getState().cached ?? (await getCachedAndroidSelfUpdate());
  if (!cached) return null;
  const result = await installCachedAndroidSelfUpdate(cached.sha256);
  if (result.status === "needs_permission") {
    patchState({
      phase: "needs_permission",
      cached,
      errorDetail: null,
    });
    const m = await getMessages();
    Dialog.alert(
      m(msg("Allow app installs")),
      m(
        msg(
          'Enable "Install unknown apps" for T3 Code, then tap Install update again. The downloaded update stays saved.',
        ),
      ),
    );
    openAndroidInstallPermissionSettings();
  } else {
    // Keep cached state as "ready" so canceling Android's package installer does not lose the APK.
    patchState({
      phase: "ready",
      cached,
      errorDetail: null,
    });
  }
  return result;
}

export async function downloadOrInstallAndroidSelfUpdateManual(): Promise<AndroidSelfUpdateInstallResult | null> {
  const current = getState();
  const cached = current.cached ?? (await getCachedAndroidSelfUpdate());
  const checked = current.checked;

  // If a newer manifest is known and not yet satisfied by cache, download it first (coalescing with background download).
  if (checked && checked.isNewer && !doesCachedUpdateSatisfyManifest(cached, checked.manifest)) {
    const downloaded = await runDownload(checked, "manual");
    if (!downloaded) return null;
    return installReadyAndroidSelfUpdateManual();
  }

  if (cached) {
    return installReadyAndroidSelfUpdateManual();
  }

  const fresh = await runUpdateCheck("manual");
  if (!fresh || !fresh.isNewer) return null;
  const downloaded = await runDownload(fresh, "manual");
  if (!downloaded) return null;
  return installReadyAndroidSelfUpdateManual();
}

/** Hydrates persistent cached APKs, pre-downloads newer builds when idle, and prompts when ready. */
export function installAndroidSelfUpdateCoordinator(): () => void {
  if (Platform.OS !== "android") return () => undefined;
  const config = getAndroidSelfUpdateConfig();
  if (!config.enabled || config.allowedHosts.length === 0) return () => undefined;

  const unsubscribeProgress = subscribeAndroidSelfUpdateProgress((event) => {
    patchState({ progress: event });
  });

  // Hydrate persistent cached APK immediately so Settings -> About shows it without re-downloading.
  void getCachedAndroidSelfUpdate().then((cached) => {
    if (!cached) return;
    const current = getState();
    patchState({
      cached,
      phase: current.phase === "idle" ? "ready" : current.phase,
    });
  });

  const startupTimer = setTimeout(() => {
    void runUpdateCheck("background");
  }, STARTUP_CHECK_DELAY_MS);

  const periodicTimer = setInterval(() => {
    if (AppState.currentState === "active") {
      void runUpdateCheck("background");
    }
  }, PERIODIC_CHECK_INTERVAL_MS);

  const appStateSub = AppState.addEventListener("change", (nextState) => {
    if (nextState !== "active") return;
    const current = getState();
    if (
      current.lastCheckedAtMs === null ||
      Date.now() - current.lastCheckedAtMs >= FOREGROUND_RECHECK_MIN_INTERVAL_MS
    ) {
      void runUpdateCheck("background");
    } else if (
      current.checked &&
      current.checked.isNewer &&
      !doesCachedUpdateSatisfyManifest(current.cached, current.checked.manifest)
    ) {
      scheduleIdleBackgroundDownload(current.checked);
    } else if (current.cached) {
      void promptReadyUpdateIfNeeded(current.cached);
    }
  });

  let previouslyConnectedCount = appAtomRegistry.get(connectedEnvironmentIdsAtom).length;
  const unsubscribeConnected = appAtomRegistry.subscribe(
    connectedEnvironmentIdsAtom,
    (connectedIds) => {
      const nextCount = connectedIds.length;
      const cameOnline = previouslyConnectedCount === 0 && nextCount > 0;
      previouslyConnectedCount = nextCount;
      if (!cameOnline || AppState.currentState !== "active") return;
      void flushPendingAndroidUpdateProfiles(config.allowedHosts[0]);
      const current = getState();
      if (
        current.lastCheckedAtMs === null ||
        Date.now() - current.lastCheckedAtMs >= FOREGROUND_RECHECK_MIN_INTERVAL_MS
      ) {
        void runUpdateCheck("background");
      } else if (
        current.checked &&
        current.checked.isNewer &&
        !doesCachedUpdateSatisfyManifest(current.cached, current.checked.manifest)
      ) {
        scheduleIdleBackgroundDownload(current.checked);
      }
    },
  );

  return () => {
    clearTimeout(startupTimer);
    clearInterval(periodicTimer);
    stopIdlePoll();
    appStateSub.remove();
    unsubscribeConnected();
    unsubscribeProgress();
  };
}
