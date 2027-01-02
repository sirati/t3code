import { useAtomValue } from "@effect/atom-react";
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
import { msg } from "gt-i18n";
import { useEffect, useRef, useState } from "react";
import { Text, TextInput, View } from "nitro-ui-renderer";

import { useMessages } from "../../i18n/messages.ts";
import { serverEnvironment } from "../../state/server.ts";
import { Button } from "../../ui/Button.tsx";
import { GroupedSection } from "../../ui/Grouped.tsx";
import { Icon } from "../../ui/Icon.tsx";
import { Pressable } from "../../ui/Pressable.tsx";
import { Switch } from "../../ui/Switch.tsx";
import { useTheme } from "../../ui/theme.ts";
import { prompt } from "../../ui/uikit.ts";
import { buildModelOptions } from "../modelPicker/modelOptions.ts";
import { openModelPickerForDraft } from "../modelPicker/ModelPicker.tsx";
import { ActionRow, ChoiceRow, TextBlock } from "./controls.tsx";
import type { SettingsTarget } from "./EnvironmentPicker.tsx";
import type { ScopedMobileSettingsTarget } from "./scopedServerSettings.ts";

const ACK_TIMEOUT_STEP_SECS = 15;

function AckTimeoutField(props: {
  readonly value: number;
  readonly disabled: boolean;
  readonly onValueChange: (value: number) => void;
}) {
  const theme = useTheme();
  const m = useMessages();
  const canDecrease = !props.disabled && props.value > MIN_EMERGENCY_ACK_TIMEOUT_SECS;
  const canIncrease = !props.disabled && props.value < MAX_EMERGENCY_ACK_TIMEOUT_SECS;
  const enterSeconds = async () => {
    if (props.disabled) return;
    const raw = await prompt({
      title: m(msg("Default ack timeout (seconds)")),
      initialValue: String(props.value),
      confirmText: m(msg("Save")),
    });
    if (raw === undefined) return;
    const parsed = Number(raw.trim());
    if (!Number.isFinite(parsed)) return;
    const clamped = clampEmergencyAckTimeoutSecs(parsed);
    if (clamped !== props.value) props.onValueChange(clamped);
  };

  return (
    <View layout={{ flexDirection: "row", alignItems: "center", gap: 8 }}>
      <Pressable
        onPress={() => {
          if (canDecrease) {
            props.onValueChange(clampEmergencyAckTimeoutSecs(props.value - ACK_TIMEOUT_STEP_SECS));
          }
        }}
        layout={{ width: 32, height: 32, alignItems: "center", justifyContent: "center" }}
        style={{ background: theme.subtle, cornerRadius: 16, opacity: canDecrease ? 1 : 0.4 }}
      >
        <Icon name="minus" size={14} color={theme.foreground} />
      </Pressable>
      <Pressable
        onPress={() => void enterSeconds()}
        layout={{
          minWidth: 72,
          height: 32,
          paddingLeft: 10,
          paddingRight: 10,
          alignItems: "center",
          justifyContent: "center",
        }}
        style={{ background: theme.subtle, cornerRadius: 10, opacity: props.disabled ? 0.5 : 1 }}
      >
        <Text fontSize={15} fontWeight="medium" color={theme.foreground}>
          {m(msg`${{ seconds: props.value }} s`)}
        </Text>
      </Pressable>
      <Pressable
        onPress={() => {
          if (canIncrease) {
            props.onValueChange(clampEmergencyAckTimeoutSecs(props.value + ACK_TIMEOUT_STEP_SECS));
          }
        }}
        layout={{ width: 32, height: 32, alignItems: "center", justifyContent: "center" }}
        style={{ background: theme.subtle, cornerRadius: 16, opacity: canIncrease ? 1 : 0.4 }}
      >
        <Icon name="plus" size={14} color={theme.foreground} />
      </Pressable>
    </View>
  );
}

export function EmergencyWorkersSection(props: {
  readonly displayTargets: readonly ScopedMobileSettingsTarget<SettingsTarget>[];
  readonly disabled: boolean;
  readonly managedFooter?: string | undefined;
  readonly onChange: (patch: ServerSettingsPatch) => void;
}) {
  const theme = useTheme();
  const m = useMessages();
  const [armedRemoveId, setArmedRemoveId] = useState<string | null>(null);
  const [inlinePickerOpen, setInlinePickerOpen] = useState(false);
  const [socketDirty, setSocketDirty] = useState(false);
  const socketDraftRef = useRef<{ text: string; over: string | null } | null>(null);
  const onChangeRef = useRef(props.onChange);

  const reference = props.displayTargets[0] ?? null;
  const fullConfig = useAtomValue(
    serverEnvironment.configValueAtom(reference?.environment.environmentId ?? null),
  );
  const emergency = reference?.settings.emergency ?? null;
  const mixed =
    reference === null ||
    emergency === null ||
    props.displayTargets.some(
      (entry) => !areEmergencySettingsEqual(entry.settings.emergency, emergency),
    );
  const savedSocketPath = mixed || emergency === null ? null : emergency.gpuSwitchSocketPath;
  const savedSocketRef = useRef<string | null>(savedSocketPath);

  useEffect(() => {
    onChangeRef.current = props.onChange;
    savedSocketRef.current = savedSocketPath;
  });

  useEffect(
    () => () => {
      const draft = socketDraftRef.current;
      socketDraftRef.current = null;
      if (draft === null || draft.over !== savedSocketRef.current) return;
      const patch = buildEmergencySettingsPatch({ gpuSwitchSocketPath: draft.text });
      if (savedSocketRef.current === null || patch.gpuSwitchSocketPath !== savedSocketRef.current) {
        onChangeRef.current({ emergency: patch });
      }
    },
    [],
  );

  if (reference === null || emergency === null) {
    return null;
  }

  const providers = fullConfig?.providers ?? [];
  const pickerModelOptions = buildModelOptions(fullConfig, null, null);
  const allSelectableModels = collectEmergencySelectableModels(providers, reference.settings);
  const pickerModelKeys = new Set(pickerModelOptions.map((option) => option.key));
  const extraStandbyModels = allSelectableModels.filter((entry) => !pickerModelKeys.has(entry.key));
  const orderedWorkers = orderedEmergencyWorkers(emergency.workers);
  const { localNinferWorkers } = partitionEmergencyWorkers(emergency.workers);
  const enabledLocalNinferCount = localNinferWorkers.filter((worker) => worker.enabled).length;

  if (armedRemoveId !== null && !orderedWorkers.some((worker) => worker.id === armedRemoveId)) {
    setArmedRemoveId(null);
  }

  const commitWorkers = (workers: ReadonlyArray<EmergencyWorkerEntry>) => {
    props.onChange({ emergency: buildEmergencySettingsPatch({ workers }) });
  };

  const commitSocketDraft = () => {
    const draft = socketDraftRef.current;
    socketDraftRef.current = null;
    setSocketDirty(false);
    if (draft === null || draft.over !== savedSocketPath) return;
    const patch = buildEmergencySettingsPatch({ gpuSwitchSocketPath: draft.text });
    if (savedSocketPath === null || patch.gpuSwitchSocketPath !== savedSocketPath) {
      props.onChange({ emergency: patch });
    }
  };

  const openAddModelPicker = () => {
    if (props.disabled) return;
    if (pickerModelOptions.length > 0) {
      openModelPickerForDraft({
        environmentId: reference.environment.environmentId,
        projectId: null,
        selection: null,
        onSelectModel: (selection) => {
          commitWorkers(addEmergencyWorker(emergency.workers, selection));
        },
      });
    } else if (allSelectableModels.length > 0) {
      setInlinePickerOpen((open) => !open);
    }
  };

  const openWorkerModelPicker = (worker: EmergencyWorkerEntry) => {
    if (props.disabled || pickerModelOptions.length === 0) return;
    openModelPickerForDraft({
      environmentId: reference.environment.environmentId,
      projectId: null,
      selection: worker.modelSelection,
      onSelectModel: (selection) => {
        commitWorkers(updateEmergencyWorkerModel(emergency.workers, worker.id, selection));
      },
    });
  };

  const arrow = (name: string, enabled: boolean, onPress: () => void) => (
    <Pressable onPress={enabled ? onPress : () => undefined} layout={{ padding: 6 }}>
      <Icon name={name} size={15} color={enabled ? theme.muted : theme.tertiary} />
    </Pressable>
  );

  const escalationSummary = m(
    msg(
      "When an emergency targets a thread, T3 retries the owning thread first unless both T3 and a fresh CLIProxy check confirm it is out of budget. If unacknowledged, T3 walks enabled remote workers in order, then notifies gpu-switch before starting a Local NInfer fallback worker.",
    ),
  );
  const footer =
    props.managedFooter === undefined
      ? escalationSummary
      : m(msg`${{ summary: escalationSummary }} ${{ managed: props.managedFooter }}`);

  return (
    <>
      <GroupedSection
        title={
          mixed
            ? `${m(msg("Emergency workers"))} · ${m(msg("Mixed"))}`
            : m(msg("Emergency workers"))
        }
        footer={footer}
      >
        {orderedWorkers.length === 0 ? (
          <TextBlock
            title={m(msg("No emergency workers configured"))}
            lines={[
              m(
                msg(
                  "Add remote fallback models for Tier 2 escalation, or a Local NInfer fallback for Tier 3.",
                ),
              ),
            ]}
          />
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
            const subtitle = [
              display.providerLabel,
              display.optionsSummary,
              isLocalNinfer ? m(msg("Tier 3 · Local NInfer fallback")) : m(msg("Tier 2 · Remote")),
              worker.enabled ? null : m(msg("Disabled")),
            ]
              .filter((entry): entry is string => entry !== null && entry.length > 0)
              .join(" · ");

            return (
              <View
                key={worker.id}
                layout={{
                  gap: 10,
                  paddingLeft: 18,
                  paddingRight: 18,
                  paddingTop: 12,
                  paddingBottom: 12,
                }}
              >
                <View layout={{ flexDirection: "row", alignItems: "center", gap: 10 }}>
                  <View
                    layout={{
                      width: 24,
                      height: 24,
                      alignItems: "center",
                      justifyContent: "center",
                    }}
                    style={{ background: theme.subtle, cornerRadius: 6 }}
                  >
                    <Text fontSize={12} fontWeight="semibold" color={theme.foreground}>
                      {String(rank)}
                    </Text>
                  </View>
                  <Pressable
                    onPress={() => openWorkerModelPicker(worker)}
                    layout={{ flex: 1, gap: 2 }}
                  >
                    <Text fontSize={16} color={theme.foreground} numberOfLines={1}>
                      {display.modelLabel}
                    </Text>
                    <Text fontSize={13} color={theme.muted} numberOfLines={2}>
                      {subtitle}
                    </Text>
                  </Pressable>
                  <View layout={{ flexDirection: "row", alignItems: "center", gap: 2 }}>
                    {arrow("chevron.up", canMoveUp, () =>
                      commitWorkers(moveEmergencyWorker(emergency.workers, worker.id, "up")),
                    )}
                    {arrow("chevron.down", canMoveDown, () =>
                      commitWorkers(moveEmergencyWorker(emergency.workers, worker.id, "down")),
                    )}
                    <Pressable
                      onPress={() => {
                        if (props.disabled) return;
                        if (armedRemoveId === worker.id) {
                          setArmedRemoveId(null);
                          commitWorkers(removeEmergencyWorker(emergency.workers, worker.id));
                        } else {
                          setArmedRemoveId(worker.id);
                        }
                      }}
                      layout={{ padding: 6 }}
                    >
                      {armedRemoveId === worker.id ? (
                        <Text fontSize={14} color={theme.danger}>
                          {m(msg("Remove"))}
                        </Text>
                      ) : (
                        <Icon
                          name="minus.circle"
                          size={17}
                          color={props.disabled ? theme.tertiary : theme.danger}
                        />
                      )}
                    </Pressable>
                  </View>
                </View>

                <View
                  layout={{
                    flexDirection: "row",
                    flexWrap: "wrap",
                    alignItems: "center",
                    justifyContent: "space-between",
                    gap: 12,
                    paddingLeft: 34,
                  }}
                >
                  <View layout={{ flexDirection: "row", alignItems: "center", gap: 8 }}>
                    <Text fontSize={14} color={theme.secondary}>
                      {m(msg("Enabled"))}
                    </Text>
                    <Switch
                      value={worker.enabled}
                      disabled={props.disabled}
                      accessibilityTitle={m(msg("Enabled"))}
                      onChange={() =>
                        commitWorkers(toggleEmergencyWorkerEnabled(emergency.workers, worker.id))
                      }
                    />
                  </View>
                  <View layout={{ flexDirection: "row", alignItems: "center", gap: 8 }}>
                    <Text fontSize={14} color={theme.secondary}>
                      {m(msg("Local NInfer fallback"))}
                    </Text>
                    <Switch
                      value={isLocalNinfer}
                      disabled={props.disabled}
                      accessibilityTitle={m(msg("Local NInfer fallback"))}
                      onChange={() =>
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
          <TextBlock
            lines={[
              m(
                msg(
                  "Only the first enabled Local NInfer fallback worker runs during Tier 3 escalation. Reorder them to pick the active fallback.",
                ),
              ),
            ]}
          />
        ) : null}

        <ActionRow
          icon="plus.circle"
          title={m(msg("Add emergency worker"))}
          disabled={props.disabled || allSelectableModels.length === 0}
          onPress={openAddModelPicker}
        />

        {extraStandbyModels.length > 0 && pickerModelOptions.length > 0 ? (
          <ActionRow
            icon="server.rack"
            title={
              inlinePickerOpen
                ? m(msg("Hide standby local instances"))
                : m(msg("Add standby local NInfer model"))
            }
            disabled={props.disabled}
            onPress={() => setInlinePickerOpen((open) => !open)}
          />
        ) : null}

        <View
          layout={{
            flexDirection: "row",
            alignItems: "center",
            gap: 12,
            minHeight: 52,
            paddingLeft: 18,
            paddingRight: 18,
            paddingTop: 10,
            paddingBottom: 10,
          }}
        >
          <View layout={{ flex: 1, gap: 2 }}>
            <Text fontSize={17} color={theme.foreground}>
              {m(msg("Default ack timeout"))}
            </Text>
            <Text fontSize={13} color={theme.muted} numberOfLines={0}>
              {m(
                msg`Seconds before escalating (${{ min: MIN_EMERGENCY_ACK_TIMEOUT_SECS }} to ${{ max: MAX_EMERGENCY_ACK_TIMEOUT_SECS }}).`,
              )}
            </Text>
          </View>
          <AckTimeoutField
            value={emergency.defaultAckTimeoutSecs}
            disabled={props.disabled}
            onValueChange={(seconds) =>
              props.onChange({
                emergency: buildEmergencySettingsPatch({ defaultAckTimeoutSecs: seconds }),
              })
            }
          />
        </View>

        {!mixed && emergency.defaultAckTimeoutSecs !== DEFAULT_EMERGENCY_ACK_TIMEOUT_SECS ? (
          <ActionRow
            icon="arrow.counterclockwise"
            title={m(
              msg`Reset ack timeout to ${{ seconds: DEFAULT_EMERGENCY_ACK_TIMEOUT_SECS }} s`,
            )}
            disabled={props.disabled}
            onPress={() =>
              props.onChange({
                emergency: buildEmergencySettingsPatch({
                  defaultAckTimeoutSecs: DEFAULT_EMERGENCY_ACK_TIMEOUT_SECS,
                }),
              })
            }
          />
        ) : null}

        <View
          key={`emergency-socket:${savedSocketPath ?? "mixed"}`}
          layout={{
            gap: 8,
            paddingLeft: 18,
            paddingRight: 18,
            paddingTop: 12,
            paddingBottom: 14,
          }}
        >
          <View
            layout={{
              flexDirection: "row",
              alignItems: "center",
              justifyContent: "space-between",
              gap: 8,
            }}
          >
            <Text fontSize={17} color={theme.foreground}>
              {m(msg("gpu-switch socket path"))}
            </Text>
            {!mixed &&
            emergency.gpuSwitchSocketPath !== DEFAULT_EMERGENCY_GPU_SWITCH_SOCKET_PATH ? (
              <Button
                label={m(msg("Reset"))}
                tone="text"
                disabled={props.disabled}
                onPress={() => {
                  socketDraftRef.current = null;
                  setSocketDirty(false);
                  props.onChange({
                    emergency: buildEmergencySettingsPatch({
                      gpuSwitchSocketPath: DEFAULT_EMERGENCY_GPU_SWITCH_SOCKET_PATH,
                    }),
                  });
                }}
              />
            ) : null}
          </View>
          <Text fontSize={14} color={theme.secondary} numberOfLines={0}>
            {m(
              msg(
                "Host Unix socket notified before starting a Local NInfer fallback worker. Leave empty to use the default path.",
              ),
            )}
          </Text>
          <View
            layout={{ paddingLeft: 12, paddingRight: 12, paddingTop: 6, paddingBottom: 6 }}
            style={{ background: theme.inputBackground, cornerRadius: 12 }}
          >
            <TextInput
              defaultValue={savedSocketPath ?? ""}
              placeholder={mixed ? m(msg("Mixed")) : DEFAULT_EMERGENCY_GPU_SWITCH_SOCKET_PATH}
              onTextChanged={(change) => {
                socketDraftRef.current = { text: change.text, over: savedSocketPath };
                const trimmed = change.text.trim();
                setSocketDirty(savedSocketPath === null || trimmed !== savedSocketPath);
              }}
              onBeforeTextChange={(event) => (props.disabled ? event.text : event.proposedText)}
              layout={{ minHeight: 36 }}
            />
          </View>
          {socketDirty ? (
            <View layout={{ alignItems: "flex-end" }}>
              <Button
                label={m(msg("Save socket path"))}
                tone="secondary"
                disabled={props.disabled}
                onPress={commitSocketDraft}
              />
            </View>
          ) : null}
        </View>
      </GroupedSection>

      {inlinePickerOpen ? (
        <GroupedSection
          title={
            extraStandbyModels.length > 0 && pickerModelOptions.length > 0
              ? m(msg("Standby local NInfer models"))
              : m(msg("Choose emergency worker model"))
          }
        >
          {(extraStandbyModels.length > 0 && pickerModelOptions.length > 0
            ? extraStandbyModels
            : allSelectableModels
          ).map((entry) => (
            <ChoiceRow
              key={entry.key}
              title={entry.modelLabel}
              description={entry.providerLabel}
              selected={false}
              disabled={props.disabled}
              onPress={() => {
                commitWorkers(
                  addEmergencyWorker(emergency.workers, entry.selection, {
                    localNinferFallback:
                      extraStandbyModels.length > 0 && pickerModelOptions.length > 0,
                  }),
                );
                setInlinePickerOpen(false);
              }}
            />
          ))}
        </GroupedSection>
      ) : null}
    </>
  );
}
