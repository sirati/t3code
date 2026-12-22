import { T, useGT } from "gt-react-native";
import * as Dialog from "../../components/ui/Dialog";
import { ScreenScrollView as ScrollView } from "../../components/ui/ScreenScrollView";
import * as Application from "expo-application";
import Constants from "expo-constants";
import { settlePromise } from "@t3tools/client-runtime/state/runtime";
import { useEffect, useRef, useState } from "react";
import { Pressable, View } from "react-native";
import { useSafeAreaInsets } from "react-native-safe-area-context";

import { AppText as Text } from "../../components/ui/AppText";
import { Button } from "../../components/ui/Button";
import { SymbolView } from "../../components/ui/AppSymbol";
import { useDeadlinePassed } from "../../lib/clock";
import {
  type AndroidSelfUpdateProgressEvent,
  type AndroidSelfUpdateTransport,
  type CheckedAndroidUpdate,
  checkAndroidSelfUpdate,
  downloadAndInstallAndroidSelfUpdate,
  getAndroidSelfUpdateConfig,
  openAndroidInstallPermissionSettings,
  subscribeAndroidSelfUpdateProgress,
} from "../../native/androidSelfUpdate";
import { isMobileQuicAvailable } from "../../native/quicTunnel";
import {
  type AppUpdateCheckState,
  isAppUpdateCheckAvailable,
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
  const updateInFlight = useRef(false);
  const hiddenUpdateTapCount = useRef(0);

  const version = Constants.expoConfig?.version ?? "0.0.0";
  // Match app.config.ts's production fallback to avoid mislabeling builds as development.
  const variant = (Constants.expoConfig?.extra?.appVariant as string | undefined) ?? "production";
  const variantLabel = variant === "production" ? "" : capitalize(variant);
  // EAS assigns build numbers remotely; only the installed binary knows its own.
  const build = Application.nativeBuildVersion;
  const versionWithBuild = build ? `${version} (${build})` : version;
  const versionLabel = variantLabel ? `${versionWithBuild} · ${variantLabel}` : versionWithBuild;
  const updateCheckAvailable = isAppUpdateCheckAvailable();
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
    if (!updateCheckAvailable || updateInFlight.current) return;
    const tap = registerHiddenUpdateTap(hiddenUpdateTapCount.current);
    hiddenUpdateTapCount.current = tap.nextCount;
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
            : updateState === "current"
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
      <SettingsRow icon="internaldrive" label={gt`Client Storage`} target="SettingsClientStorage" />
      <SettingsRow icon="stethoscope" label={gt`Diagnostics`} target="SettingsDiagnostics" />
      <SettingsRow
        icon="doc.on.doc"
        label={gt`Open source licenses`}
        target="SettingsOpenSourceLicenses"
      />
      <SettingsRow icon="doc.text" label={gt`Legal`} fullScreenTarget="SettingsLegal" />
      {updateCheckAvailable ? (
        <Pressable
          accessibilityLabel={gt`Version ${{ version: versionLabel }}`}
          accessibilityRole="text"
          disabled={busy}
          onPress={handleVersionPress}
        >
          {versionRow}
        </Pressable>
      ) : (
        versionRow
      )}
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
  const [phase, setPhase] = useState<
    "idle" | "checking" | "available" | "up_to_date" | "downloading" | "needs_permission" | "error"
  >("idle");
  const [checked, setChecked] = useState<CheckedAndroidUpdate | null>(null);
  const [progress, setProgress] = useState<AndroidSelfUpdateProgressEvent | null>(null);
  const [errorDetail, setErrorDetail] = useState<string | null>(null);
  const quicReady = isMobileQuicAvailable();

  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- subscribes to native Android APK download progress events while mounted.
  useEffect(() => {
    if (!config.enabled) return;
    return subscribeAndroidSelfUpdateProgress((event) => {
      setProgress(event);
    });
  }, [config.enabled]);

  if (!config.enabled) return null;

  const pinnedHost = config.allowedHosts[0] ?? "";

  async function handleCheck() {
    setPhase("checking");
    setErrorDetail(null);
    try {
      const result = await checkAndroidSelfUpdate(pinnedHost);
      setChecked(result);
      if (result === null) {
        setPhase("up_to_date");
      } else if (result.isNewer) {
        setPhase("available");
      } else {
        setPhase("up_to_date");
      }
    } catch (error) {
      setErrorDetail(error instanceof Error ? error.message : String(error));
      setPhase("error");
    }
  }

  async function handleDownloadAndInstall() {
    if (!checked) return;
    setPhase("downloading");
    setProgress(null);
    setErrorDetail(null);
    try {
      const result = await downloadAndInstallAndroidSelfUpdate(checked);
      if (result.status === "needs_permission") {
        setPhase("needs_permission");
        Dialog.alert(
          gt`Allow app installs`,
          gt`Enable "Install unknown apps" for T3 Code, then tap Install update again.`,
        );
        openAndroidInstallPermissionSettings();
      } else {
        setPhase("available");
      }
    } catch (error) {
      setErrorDetail(error instanceof Error ? error.message : String(error));
      setPhase("error");
    }
  }

  const busy = phase === "checking" || phase === "downloading";
  const downloadLabel =
    progress && progress.totalBytes > 0
      ? `${Math.min(100, Math.round((progress.bytesDownloaded / progress.totalBytes) * 100))}% · ${formatMegabytes(progress.bytesDownloaded)} / ${formatMegabytes(progress.totalBytes)} (${formatSelfUpdateTransport(progress.transport)})`
      : progress
        ? `${formatMegabytes(progress.bytesDownloaded)} (${formatSelfUpdateTransport(progress.transport)})`
        : gt`Downloading update…`;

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

        {phase === "available" && checked ? (
          <Text className="text-sm text-foreground">
            {gt`Update ${{ version: checked.manifest.versionName }} ready (${{ size: formatMegabytes(checked.manifest.sizeBytes) }}, ${{ transport: formatSelfUpdateTransport(checked.transport) }})`}
          </Text>
        ) : null}

        {phase === "up_to_date" ? (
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
            {gt`Grant install permission in Android settings, then tap Install update again.`}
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
              void handleCheck();
            }}
          />
          {checked && (checked.isNewer || phase === "needs_permission") ? (
            <Button
              tone="primary"
              size="compact"
              label={phase === "downloading" ? gt`Downloading…` : gt`Download & install`}
              loading={phase === "downloading"}
              disabled={busy}
              onPress={() => {
                void handleDownloadAndInstall();
              }}
            />
          ) : null}
        </View>
      </View>
    </SettingsSection>
  );
}
