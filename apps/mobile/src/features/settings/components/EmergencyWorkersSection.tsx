import {
  MAX_EMERGENCY_ACK_TIMEOUT_SECS,
  MIN_EMERGENCY_ACK_TIMEOUT_SECS,
  addEmergencyWorker,
  areEmergencySettingsEqual,
  buildEmergencySettingsPatch,
  canMoveEmergencyWorker,
  clampEmergencyAckTimeoutSecs,
  collectEmergencySelectableModels,
  formatEmergencyWorkerSelection,
  moveEmergencyWorker,
  orderedEmergencyWorkers,
  partitionEmergencyWorkers,
  removeEmergencyWorker,
  toggleEmergencyWorkerEnabled,
  toggleEmergencyWorkerLocalNinfer,
  updateEmergencyWorkerModel,
} from "@t3tools/client-runtime/state/emergency-settings";
import {
  DEFAULT_EMERGENCY_ACK_TIMEOUT_SECS,
  DEFAULT_EMERGENCY_GPU_SWITCH_SOCKET_PATH,
} from "@t3tools/contracts/emergency";
import type { EmergencyWorkerEntry, ServerSettingsPatch } from "@t3tools/contracts/settings";
import { T, useGT, Var } from "gt-react-native";
import { useEffect, useEffectEvent, useRef, useState } from "react";
import { Pressable, View } from "react-native";

import { useEnvironmentServerConfig } from "../../../state/entities";
import { SymbolView } from "../../../components/ui/AppSymbol";
import { AppText as Text, AppTextInput } from "../../../components/ui/AppText";
import * as Dialog from "../../../components/ui/Dialog";
import { ListActionRow } from "../../../components/ui/ListActionRow";
import { ThemedSwitch } from "../../../components/ui/ThemedSwitch";
import { CatalogPicker } from "../CatalogPicker";
import type { ScopedMobileSettingsTarget } from "../settings-scoped-server";
import { SettingsSection } from "./SettingsSection";
import { SettingsSwitchRow } from "./SettingsSwitchRow";

const ACK_TIMEOUT_STEP_SECS = 15;

type WorkerPickerMode =
  | { readonly kind: "add"; readonly localNinferFallback: boolean }
  | { readonly kind: "edit"; readonly workerId: string };

export function EmergencyWorkersSection(props: {
  readonly displayTargets: readonly ScopedMobileSettingsTarget[];
  readonly disabled: boolean;
  readonly managedFooter?: string | undefined;
  readonly onChange: (patch: ServerSettingsPatch) => void;
}) {
  const gt = useGT();
  const [pickerMode, setPickerMode] = useState<WorkerPickerMode | null>(null);
  const socketDraftRef = useRef<{ text: string; over: string | null } | null>(null);

  const reference = props.displayTargets[0] ?? null;
  const serverConfig = useEnvironmentServerConfig(reference?.environment.environmentId ?? null);
  const emergency = reference?.settings.emergency ?? null;
  const mixed =
    reference === null ||
    emergency === null ||
    props.displayTargets.some(
      (entry) => !areEmergencySettingsEqual(entry.settings.emergency, emergency),
    );
  const savedSocketPath = mixed || emergency === null ? null : emergency.gpuSwitchSocketPath;

  const commitSocketDraft = () => {
    const draft = socketDraftRef.current;
    socketDraftRef.current = null;
    if (draft === null || draft.over !== savedSocketPath) return;
    const normalized = buildEmergencySettingsPatch({ gpuSwitchSocketPath: draft.text });
    if (savedSocketPath === null || normalized.gpuSwitchSocketPath !== savedSocketPath) {
      props.onChange({ emergency: normalized });
    }
  };
  const flushSocketDraft = useEffectEvent(() => commitSocketDraft());
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- saves unsent socket path draft to server settings when the section unmounts
  useEffect(() => () => flushSocketDraft(), []);

  if (reference === null || emergency === null) {
    return null;
  }

  const providers = serverConfig?.providers ?? [];
  const selectableModels = collectEmergencySelectableModels(providers, reference.settings);
  const catalogItems = selectableModels.map((entry) => ({
    id: entry.key,
    name: entry.modelLabel,
    providerLabel: entry.providerLabel,
    selection: entry.selection,
  }));
  const orderedWorkers = orderedEmergencyWorkers(emergency.workers);
  const { localNinferWorkers } = partitionEmergencyWorkers(emergency.workers);
  const enabledLocalNinferCount = localNinferWorkers.filter((worker) => worker.enabled).length;

  const commitWorkers = (workers: ReadonlyArray<EmergencyWorkerEntry>) => {
    props.onChange({ emergency: buildEmergencySettingsPatch({ workers }) });
  };

  const commitAckTimeout = (seconds: number) => {
    const clamped = clampEmergencyAckTimeoutSecs(seconds);
    if (!mixed && clamped === emergency.defaultAckTimeoutSecs) return;
    props.onChange({
      emergency: buildEmergencySettingsPatch({ defaultAckTimeoutSecs: clamped }),
    });
  };

  const openAckTimeoutPrompt = () => {
    if (props.disabled) return;
    void Dialog.prompt({
      title: gt`Default ack timeout (seconds)`,
      message: gt`Enter a value from ${{ min: MIN_EMERGENCY_ACK_TIMEOUT_SECS }} to ${{ max: MAX_EMERGENCY_ACK_TIMEOUT_SECS }} seconds.`,
      initialValue: String(emergency.defaultAckTimeoutSecs),
      confirmText: gt`Save`,
      onConfirm: (raw) => {
        const parsed = Number(raw.trim());
        if (Number.isFinite(parsed)) {
          commitAckTimeout(parsed);
        }
      },
    });
  };

  const escalationSummary = gt`When an emergency targets a thread, T3 retries the owning thread first unless both T3 and a fresh CLIProxy check confirm it is out of budget. If unacknowledged, T3 walks enabled remote workers in order, then notifies gpu-switch before starting a Local NInfer fallback worker.`;
  const footerText =
    props.managedFooter !== undefined
      ? gt`${{ summary: escalationSummary }} ${{ managed: props.managedFooter }}`
      : escalationSummary;

  const editingWorker =
    pickerMode?.kind === "edit"
      ? (orderedWorkers.find((worker) => worker.id === pickerMode.workerId) ?? null)
      : null;
  const pickerSelectedKey = editingWorker
    ? `${editingWorker.modelSelection.instanceId}:${editingWorker.modelSelection.model}`
    : "";

  return (
    <View className="gap-4">
      <SettingsSection
        title={gt`Emergency workers`}
        footer={footerText}
        trailing={
          mixed ? (
            <Text className="px-2 text-sm text-foreground-muted">
              <T>Mixed</T>
            </Text>
          ) : null
        }
      >
        {orderedWorkers.length === 0 ? (
          <View className="px-4 py-3.5">
            <Text textRole="body" className="text-foreground">
              <T>No emergency workers configured</T>
            </Text>
            <Text textRole="footnote" className="mt-0.5 text-foreground-muted">
              <T>
                Add remote fallback models for Tier 2 escalation, or a Local NInfer fallback for
                Tier 3.
              </T>
            </Text>
          </View>
        ) : (
          orderedWorkers.map((worker, index) => {
            const rank = index + 1;
            const display = formatEmergencyWorkerSelection(
              worker.modelSelection,
              providers,
              reference.settings,
            );
            const isLocalNinfer = worker.localNinferFallback === true;
            const canMoveUp =
              !props.disabled && canMoveEmergencyWorker(emergency.workers, worker.id, "up");
            const canMoveDown =
              !props.disabled && canMoveEmergencyWorker(emergency.workers, worker.id, "down");
            const subtitleParts = [
              display.providerLabel,
              display.optionsSummary,
              isLocalNinfer ? gt`Tier 3 · Local NInfer fallback` : gt`Tier 2 · Remote`,
              worker.enabled ? null : gt`Disabled`,
            ].filter((part): part is string => part !== null && part.length > 0);

            return (
              <View
                key={worker.id}
                className={index > 0 ? "border-t border-border-subtle px-4 py-3" : "px-4 py-3"}
              >
                <View className="flex-row items-center gap-3">
                  <View className="size-6 items-center justify-center rounded-md bg-subtle">
                    <Text className="text-xs font-t3-semibold text-foreground">{rank}</Text>
                  </View>
                  <Pressable
                    accessibilityRole="button"
                    accessibilityLabel={gt`Change model for emergency worker ${{ rank }}`}
                    disabled={props.disabled || catalogItems.length === 0}
                    className="min-w-0 flex-1 active:opacity-60"
                    onPress={() => setPickerMode({ kind: "edit", workerId: worker.id })}
                  >
                    <Text textRole="body" className="text-foreground" numberOfLines={1}>
                      {display.modelLabel}
                    </Text>
                    <Text textRole="footnote" className="text-foreground-muted" numberOfLines={2}>
                      {subtitleParts.join(" · ")}
                    </Text>
                  </Pressable>
                  <View className="flex-row items-center gap-1">
                    <Pressable
                      accessibilityRole="button"
                      accessibilityLabel={gt`Move worker ${{ rank }} up`}
                      disabled={!canMoveUp}
                      className="size-9 items-center justify-center rounded-lg active:opacity-60 disabled:opacity-35"
                      onPress={() =>
                        commitWorkers(moveEmergencyWorker(emergency.workers, worker.id, "up"))
                      }
                    >
                      <SymbolView name="chevron.up" size={16} tintColorClassName="accent-icon" />
                    </Pressable>
                    <Pressable
                      accessibilityRole="button"
                      accessibilityLabel={gt`Move worker ${{ rank }} down`}
                      disabled={!canMoveDown}
                      className="size-9 items-center justify-center rounded-lg active:opacity-60 disabled:opacity-35"
                      onPress={() =>
                        commitWorkers(moveEmergencyWorker(emergency.workers, worker.id, "down"))
                      }
                    >
                      <SymbolView name="chevron.down" size={16} tintColorClassName="accent-icon" />
                    </Pressable>
                    <Pressable
                      accessibilityRole="button"
                      accessibilityLabel={gt`Remove emergency worker ${{ rank }}`}
                      disabled={props.disabled}
                      className="size-9 items-center justify-center rounded-lg active:opacity-60 disabled:opacity-35"
                      onPress={() =>
                        commitWorkers(removeEmergencyWorker(emergency.workers, worker.id))
                      }
                    >
                      <SymbolView
                        name="trash"
                        size={16}
                        tintColorClassName="accent-danger-foreground"
                      />
                    </Pressable>
                  </View>
                </View>

                <View className="mt-2.5 flex-row flex-wrap items-center justify-between gap-3 pl-9">
                  <View className="flex-row items-center gap-2">
                    <Text textRole="footnote" className="text-foreground-muted">
                      <T>Enabled</T>
                    </Text>
                    <ThemedSwitch
                      accessibilityLabel={gt`Enable emergency worker ${{ rank }}`}
                      value={worker.enabled}
                      disabled={props.disabled}
                      onValueChange={() =>
                        commitWorkers(toggleEmergencyWorkerEnabled(emergency.workers, worker.id))
                      }
                    />
                  </View>
                  <View className="flex-row items-center gap-2">
                    <Text textRole="footnote" className="text-foreground-muted">
                      <T>Local NInfer fallback</T>
                    </Text>
                    <ThemedSwitch
                      accessibilityLabel={gt`Local NInfer fallback for worker ${{ rank }}`}
                      value={isLocalNinfer}
                      disabled={props.disabled}
                      onValueChange={() =>
                        commitWorkers(
                          toggleEmergencyWorkerLocalNinfer(emergency.workers, worker.id),
                        )
                      }
                    />
                  </View>
                </View>
              </View>
            );
          })
        )}

        {enabledLocalNinferCount > 1 ? (
          <View className="border-t border-border-subtle px-4 py-2.5">
            <Text textRole="footnote" className="text-foreground-muted">
              <T>
                Only the first enabled Local NInfer fallback worker runs during Tier 3 escalation.
                Reorder them to pick the active fallback.
              </T>
            </Text>
          </View>
        ) : null}

        <View className="border-t border-border-subtle">
          <ListActionRow
            icon="plus"
            label={gt`Add emergency worker`}
            description={
              catalogItems.length === 0
                ? gt`No enabled providers available.`
                : gt`Pick any enabled provider instance and model.`
            }
            disabled={props.disabled || catalogItems.length === 0}
            onPress={() =>
              setPickerMode((current) =>
                current?.kind === "add" ? null : { kind: "add", localNinferFallback: false },
              )
            }
          />
        </View>

        <View className="flex-row items-center gap-3 border-t border-border-subtle px-4 py-3">
          <View className="min-w-0 flex-1 gap-0.5">
            <Text textRole="body" className="text-foreground">
              <T>Default ack timeout</T>
            </Text>
            <Text textRole="footnote" className="text-foreground-muted">
              <T>
                Seconds before escalating (<Var>{MIN_EMERGENCY_ACK_TIMEOUT_SECS}</Var> to{" "}
                <Var>{MAX_EMERGENCY_ACK_TIMEOUT_SECS}</Var>).
              </T>
            </Text>
          </View>
          <View className="flex-row items-center gap-1.5">
            <Pressable
              accessibilityRole="button"
              accessibilityLabel={gt`Decrease default ack timeout`}
              disabled={
                props.disabled || emergency.defaultAckTimeoutSecs <= MIN_EMERGENCY_ACK_TIMEOUT_SECS
              }
              className="size-8 items-center justify-center rounded-full bg-subtle active:opacity-60 disabled:opacity-40"
              onPress={() =>
                commitAckTimeout(emergency.defaultAckTimeoutSecs - ACK_TIMEOUT_STEP_SECS)
              }
            >
              <SymbolView name="minus" size={14} tintColorClassName="accent-foreground" />
            </Pressable>
            <Pressable
              accessibilityRole="button"
              accessibilityLabel={gt`Edit default ack timeout`}
              disabled={props.disabled}
              className="min-w-16 items-center justify-center rounded-lg bg-subtle px-2.5 py-1.5 active:opacity-60 disabled:opacity-50"
              onPress={openAckTimeoutPrompt}
            >
              <Text className="text-sm font-t3-medium text-foreground">
                {gt`${{ seconds: emergency.defaultAckTimeoutSecs }} s`}
              </Text>
            </Pressable>
            <Pressable
              accessibilityRole="button"
              accessibilityLabel={gt`Increase default ack timeout`}
              disabled={
                props.disabled || emergency.defaultAckTimeoutSecs >= MAX_EMERGENCY_ACK_TIMEOUT_SECS
              }
              className="size-8 items-center justify-center rounded-full bg-subtle active:opacity-60 disabled:opacity-40"
              onPress={() =>
                commitAckTimeout(emergency.defaultAckTimeoutSecs + ACK_TIMEOUT_STEP_SECS)
              }
            >
              <SymbolView name="plus" size={14} tintColorClassName="accent-foreground" />
            </Pressable>
          </View>
        </View>

        {!mixed && emergency.defaultAckTimeoutSecs !== DEFAULT_EMERGENCY_ACK_TIMEOUT_SECS ? (
          <View className="border-t border-border-subtle">
            <ListActionRow
              label={gt`Reset ack timeout to ${{ seconds: DEFAULT_EMERGENCY_ACK_TIMEOUT_SECS }} s`}
              disabled={props.disabled}
              onPress={() => commitAckTimeout(DEFAULT_EMERGENCY_ACK_TIMEOUT_SECS)}
            />
          </View>
        ) : null}

        <View className="gap-2 border-t border-border-subtle px-4 py-3">
          <View className="flex-row items-center justify-between gap-2">
            <Text textRole="body" className="text-foreground">
              <T>gpu-switch socket path</T>
            </Text>
            {!mixed &&
            emergency.gpuSwitchSocketPath !== DEFAULT_EMERGENCY_GPU_SWITCH_SOCKET_PATH ? (
              <Pressable
                accessibilityRole="button"
                accessibilityLabel={gt`Reset gpu-switch socket path to default`}
                disabled={props.disabled}
                className="px-2 py-1 active:opacity-60 disabled:opacity-45"
                onPress={() => {
                  socketDraftRef.current = null;
                  props.onChange({
                    emergency: buildEmergencySettingsPatch({
                      gpuSwitchSocketPath: DEFAULT_EMERGENCY_GPU_SWITCH_SOCKET_PATH,
                    }),
                  });
                }}
              >
                <Text className="text-xs font-t3-medium text-primary-text">
                  <T>Reset</T>
                </Text>
              </Pressable>
            ) : null}
          </View>
          <Text textRole="footnote" className="text-foreground-muted">
            <T>
              Host Unix socket notified before starting a Local NInfer fallback worker. Leave empty
              to use the default path.
            </T>
          </Text>
          <AppTextInput
            key={savedSocketPath ?? "mixed"}
            accessibilityLabel={gt`gpu-switch socket path`}
            defaultValue={savedSocketPath ?? ""}
            placeholder={mixed ? gt`Mixed` : DEFAULT_EMERGENCY_GPU_SWITCH_SOCKET_PATH}
            editable={!props.disabled}
            autoCapitalize="none"
            autoCorrect={false}
            className="min-h-10 rounded-xl bg-background px-3 py-2 text-base text-foreground"
            onChangeText={(text) => {
              socketDraftRef.current = { text, over: savedSocketPath };
            }}
            onEndEditing={commitSocketDraft}
          />
        </View>
      </SettingsSection>

      {pickerMode !== null ? (
        <View className="gap-3">
          {pickerMode.kind === "add" ? (
            <SettingsSection>
              <SettingsSwitchRow
                label={gt`Add as Local NInfer fallback`}
                subtitle={gt`Marks this worker for Tier 3 escalation after gpu-switch starts local NInfer.`}
                value={pickerMode.localNinferFallback}
                disabled={props.disabled}
                onValueChange={(value) =>
                  setPickerMode({ kind: "add", localNinferFallback: value })
                }
              />
            </SettingsSection>
          ) : null}
          <CatalogPicker
            title={
              pickerMode.kind === "add"
                ? gt`Choose emergency worker model`
                : gt`Change emergency worker model`
            }
            items={catalogItems}
            value={pickerSelectedKey}
            disabled={props.disabled}
            searchLabel={gt`Search models`}
            placeholder={gt`Search provider or model`}
            empty={gt`No matching models`}
            showAllLabel={(count) => gt`Show all ${{ count }} models`}
            describe={(entry) => entry.providerLabel}
            onChange={(entry) => {
              if (pickerMode.kind === "add") {
                commitWorkers(
                  addEmergencyWorker(emergency.workers, entry.selection, {
                    localNinferFallback: pickerMode.localNinferFallback,
                  }),
                );
              } else {
                commitWorkers(
                  updateEmergencyWorkerModel(
                    emergency.workers,
                    pickerMode.workerId,
                    entry.selection,
                  ),
                );
              }
              setPickerMode(null);
            }}
          />
          <SettingsSection>
            <ListActionRow label={gt`Cancel`} onPress={() => setPickerMode(null)} />
          </SettingsSection>
        </View>
      ) : null}
    </View>
  );
}
