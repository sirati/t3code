import { useAtomValue } from "@effect/atom-react";
import { appCommitUrl, COMMIT_TAP_COUNT } from "@t3tools/client-runtime/app-commit";
import { storeReviewUrl } from "@t3tools/client-runtime/app-store";
import { T, useGT } from "gt-react-native";
import * as Dialog from "../../components/ui/Dialog";
import { ScreenScrollView as ScrollView } from "../../components/ui/ScreenScrollView";
import * as Application from "expo-application";
import Constants from "expo-constants";
import { settlePromise } from "@t3tools/client-runtime/state/runtime";
import { commit } from "@t3tools/mobile-build-info";
import { useRef, useState } from "react";
import { Pressable, View } from "react-native";
import { useSafeAreaInsets } from "react-native-safe-area-context";

import { AppText as Text } from "../../components/ui/AppText";
import { Button } from "../../components/ui/Button";
import { SymbolView } from "../../components/ui/AppSymbol";
import { tryOpenExternalUrl } from "../../lib/openExternalUrl";
import { useDeadlinePassed } from "../../lib/clock";
import { openStorePage, storePlatform, storeUpdateAtom } from "../app-store/storeUpdate";
import {
  type AndroidSelfUpdateTransport,
  getAndroidSelfUpdateConfig,
} from "../../native/androidSelfUpdate";
import { isMobileQuicAvailable } from "../../native/quicTunnel";
import {
  androidSelfUpdateStateAtom,
  checkAndroidSelfUpdateManual,
  downloadOrInstallAndroidSelfUpdateManual,
} from "../updates/android-self-update-coordinator";
import { doesCachedUpdateSatisfyManifest } from "../updates/android-self-update-idle";
import {
  type AppUpdateCheckState,
  registerHiddenUpdateTap,
  runAppUpdateCheck,
} from "../updates/app-updates";
import { SettingsRow } from "./components/SettingsRow";
import { SettingsSection } from "./components/SettingsSection";
import { SettingsScreen } from "./components/SettingsScreen";

export function SettingsAboutRouteScreen() {
  const gt = useGT();
  const insets = useSafeAreaInsets();

  return (
    <SettingsScreen title={gt`About`}>
      <ScrollView
        contentInsetAdjustmentBehavior="automatic"
        showsVerticalScrollIndicator={false}
        className="flex-1"
        contentContainerClassName="gap-6 px-5 pt-4"
        contentContainerStyle={{ paddingBottom: Math.max(insets.bottom, 18) + 18 }}
      >
        <AppSettingsSection />
        <AndroidSelfUpdateSection />
      </ScrollView>
    </SettingsScreen>
  );
}

function AppSettingsSection() {
  const gt = useGT();
  const [checkState, setCheckState] = useState<{
    readonly state: AppUpdateCheckState;
    // "Up to date" is a confirmation that fades back to idle.
    readonly settledUntil: number | null;
  }>({ state: "idle", settledUntil: null });
  const confirmationExpired = useDeadlinePassed(checkState.settledUntil);
  const updateState =
    checkState.state === "current" && confirmationExpired ? "idle" : checkState.state;
  const storeUpdate = useAtomValue(storeUpdateAtom);
  const updateInFlight = useRef(false);
  const hiddenUpdateTapCount = useRef(0);
  const [commitShown, setCommitShown] = useState(false);

  const version = Constants.expoConfig?.version ?? "0.0.0";
  // Match app.config.ts's production fallback to avoid mislabeling builds as development.
  const variant = (Constants.expoConfig?.extra?.appVariant as string | undefined) ?? "production";
  const variantLabel = variant === "production" ? "" : capitalize(variant);
  // EAS assigns build numbers remotely; only the installed binary knows its own.
  const build = Application.nativeBuildVersion;
  const versionWithBuild = build ? `${version} (${build})` : version;
  const versionLabel = variantLabel ? `${versionWithBuild} · ${variantLabel}` : versionWithBuild;
  const busy =
    updateState === "checking" || updateState === "downloading" || updateState === "restarting";

  async function checkForUpdate() {
    // disabled updates next render; the ref blocks same-frame double taps.
    if (updateInFlight.current) return;
    updateInFlight.current = true;
    // Failures arrive through onFailure; the settled result only matters for unlocking.
    await settlePromise(() =>
      runAppUpdateCheck({
        applyMode: "immediate",
        onFailure: (message) => Dialog.alert(gt`Update failed`, message),
        onStateChange: (state) =>
          setCheckState({
            state,
            settledUntil: state === "current" ? Date.now() + 3000 : null,
          }),
      }),
    );
    updateInFlight.current = false;
  }

  function handleVersionPress() {
    if (updateInFlight.current) return;
    const tap = registerHiddenUpdateTap(hiddenUpdateTapCount.current);
    hiddenUpdateTapCount.current = tap.nextCount;
    if (tap.nextCount === COMMIT_TAP_COUNT) setCommitShown(true);
    if (tap.shouldCheck) {
      void checkForUpdate();
    }
  }

  const statusLabel =
    updateState === "checking"
      ? gt`Checking…`
      : updateState === "downloading"
        ? gt`Downloading…`
        : updateState === "ready"
          ? gt`Update ready`
          : updateState === "restarting"
            ? gt`Restarting…`
            : updateState === "current" && storeUpdate === null
              ? gt`Up to date`
              : null;

  const versionRow = (
    <View className="flex-row items-center gap-4 p-4">
      <SymbolView
        name="info.circle"
        size={22}
        tintColorClassName="accent-icon"
        type="monochrome"
        weight="regular"
      />
      <Text className="flex-1 text-lg text-foreground">
        <T>Version</T>
      </Text>
      <View className="items-end">
        <Text className="text-lg text-foreground-muted">{versionLabel}</Text>
        {statusLabel ? (
          <Text className="text-xs text-foreground-muted/70">{statusLabel}</Text>
        ) : null}
      </View>
    </View>
  );

  return (
    <SettingsSection title={gt({ context: "settings section about this mobile app" })`App`}>
      {storeUpdate === null ? null : (
        <SettingsRow
          icon="arrow.down.circle"
          label={gt`Update available`}
          onPress={openStorePage}
        />
      )}
      <SettingsRow
        icon="star"
        label={gt`Rate T3 Code`}
        onPress={() => void tryOpenExternalUrl(storeReviewUrl(storePlatform))}
      />
      <SettingsRow icon="internaldrive" label={gt`Client Storage`} target="SettingsClientStorage" />
      <SettingsRow icon="stethoscope" label={gt`Diagnostics`} target="SettingsDiagnostics" />
      <SettingsRow
        icon="doc.on.doc"
        label={gt`Open source licenses`}
        target="SettingsOpenSourceLicenses"
      />
      <SettingsRow icon="doc.text" label={gt`Legal`} fullScreenTarget="SettingsLegal" />
      <Pressable
        accessibilityLabel={gt`Version ${{ version: versionLabel }}`}
        accessibilityRole="text"
        disabled={busy}
        onPress={handleVersionPress}
      >
        {versionRow}
      </Pressable>
      {commitShown && commit ? (
        <SettingsRow
          icon="git.commit"
          label={gt({ context: "a git commit" })`Commit`}
          value={commit}
          onPress={() => void tryOpenExternalUrl(appCommitUrl(commit))}
        />
      ) : null}
    </SettingsSection>
  );
}

function capitalize(value: string): string {
  return value.length > 0 ? value.charAt(0).toUpperCase() + value.slice(1) : value;
}

function formatMegabytes(bytes: number): string {
  return `${(bytes / (1024 * 1024)).toFixed(1)} MB`;
}

function formatSelfUpdateTransport(transport: AndroidSelfUpdateTransport): string {
  switch (transport) {
    case "quic-bulk":
      // oxlint-disable-next-line t3code/no-untranslated-copy -- Protocol transport label, matching QUIC UDP and HTTPS.
      return "QUIC Bulk";
    case "quic":
      return "QUIC UDP";
    case "https":
      return "HTTPS";
  }
}

function AndroidSelfUpdateSection() {
  const gt = useGT();
  const config = getAndroidSelfUpdateConfig();
  const updateState = useAtomValue(androidSelfUpdateStateAtom);
  const quicReady = isMobileQuicAvailable();

  if (!config.enabled) return null;

  const pinnedHost = config.allowedHosts[0] ?? "";
  const { phase, cached, checked, progress, idleWaitReason, errorDetail } = updateState;
  const cachedSatisfiesChecked =
    cached !== null &&
    (checked === null ||
      !checked.isNewer ||
      doesCachedUpdateSatisfyManifest(cached, checked.manifest));
  const hasNewerDownloadPending =
    checked !== null &&
    checked.isNewer &&
    !doesCachedUpdateSatisfyManifest(cached, checked.manifest);
  const canInstallDirectly = cached !== null && cachedSatisfiesChecked;
  const busy = phase === "checking" || phase === "downloading";

  const downloadLabel =
    progress && progress.totalBytes > 0
      ? `${Math.min(100, Math.round((progress.bytesDownloaded / progress.totalBytes) * 100))}% · ${formatMegabytes(progress.bytesDownloaded)} / ${formatMegabytes(progress.totalBytes)} (${formatSelfUpdateTransport(progress.transport)})`
      : progress
        ? `${formatMegabytes(progress.bytesDownloaded)} (${formatSelfUpdateTransport(progress.transport)})`
        : gt`Downloading update…`;

  const idleReasonLabel =
    idleWaitReason === "syncing"
      ? gt`Waiting for sync to finish before downloading in the background…`
      : idleWaitReason === "loading_thread"
        ? gt`Waiting for thread load to finish before downloading in the background…`
        : idleWaitReason === "uploading"
          ? gt`Waiting for uploads to finish before downloading in the background…`
          : idleWaitReason === "bulk_transfer_active" || idleWaitReason === "link_busy"
            ? gt`Waiting for idle link capacity before downloading in the background…`
            : gt`Queued to download automatically when the connection is idle…`;

  return (
    <SettingsSection title={gt`Self-update`}>
      <View className="gap-3 p-4">
        <View className="gap-1">
          <Text className="text-base font-medium text-foreground">{pinnedHost}</Text>
          <Text className="text-xs text-foreground-muted">
            {quicReady
              ? gt`QUIC UDP transport enabled · installed build ${{ build: String(config.installedVersionCode) }}`
              : gt`HTTPS transport · installed build ${{ build: String(config.installedVersionCode) }}`}
          </Text>
        </View>

        {canInstallDirectly && cached ? (
          <Text className="text-sm text-adaptive-emerald-700-300">
            {gt`Downloaded and ready to install: ${{ version: cached.versionName || `build ${cached.versionCode}` }} (${{ size: formatMegabytes(cached.sizeBytes) }}, ${{ transport: formatSelfUpdateTransport(cached.transport) }})`}
          </Text>
        ) : null}

        {hasNewerDownloadPending && checked && phase !== "downloading" ? (
          <View className="gap-1">
            <Text className="text-sm text-foreground">
              {gt`Update ${{ version: checked.manifest.versionName }} available (${{ size: formatMegabytes(checked.manifest.sizeBytes) }}, ${{ transport: formatSelfUpdateTransport(checked.transport) }})`}
            </Text>
            {phase === "waiting_for_idle" ? (
              <Text className="text-xs text-foreground-muted">{idleReasonLabel}</Text>
            ) : null}
          </View>
        ) : null}

        {phase === "up_to_date" && !cached ? (
          <Text className="text-sm text-foreground-muted">
            {checked
              ? gt`Up to date (server has ${{ version: checked.manifest.versionName }} via ${{ transport: formatSelfUpdateTransport(checked.transport) }}).`
              : gt`No newer APK published on ${{ host: pinnedHost }}.`}
          </Text>
        ) : null}

        {phase === "downloading" ? (
          <Text className="text-sm text-foreground-muted">{downloadLabel}</Text>
        ) : null}

        {phase === "needs_permission" ? (
          <Text className="text-sm text-foreground-muted">
            {gt`Grant install permission in Android settings, then tap Install update again. The downloaded APK stays cached.`}
          </Text>
        ) : null}

        {phase === "error" && errorDetail ? (
          <Text className="text-sm text-danger-foreground">{errorDetail}</Text>
        ) : null}

        <View className="flex-row flex-wrap gap-2">
          <Button
            tone="secondary"
            size="compact"
            label={phase === "checking" ? gt`Checking…` : gt`Check for update`}
            loading={phase === "checking"}
            disabled={busy}
            onPress={() => {
              void checkAndroidSelfUpdateManual().catch(() => {});
            }}
          />
          {canInstallDirectly || hasNewerDownloadPending || phase === "needs_permission" ? (
            <Button
              tone="primary"
              size="compact"
              label={
                phase === "downloading"
                  ? gt`Downloading…`
                  : canInstallDirectly
                    ? gt`Install update`
                    : gt`Download & install`
              }
              loading={phase === "downloading"}
              disabled={busy}
              onPress={() => {
                void downloadOrInstallAndroidSelfUpdateManual().catch(() => {});
              }}
            />
          ) : null}
        </View>
      </View>
    </SettingsSection>
  );
}
