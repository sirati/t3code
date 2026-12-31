import {
  MAX_EMERGENCY_ACK_TIMEOUT_SECS,
  MIN_EMERGENCY_ACK_TIMEOUT_SECS,
  addEmergencyWorker,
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
import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import {
  DEFAULT_EMERGENCY_ACK_TIMEOUT_SECS,
  DEFAULT_EMERGENCY_GPU_SWITCH_SOCKET_PATH,
} from "@t3tools/contracts/emergency";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProvider } from "@t3tools/contracts/server";
import type { EmergencyWorkerEntry, UnifiedSettings } from "@t3tools/contracts/settings";
import { createModelSelection, pickModelSelection } from "@t3tools/shared/model";
import { useNavigate } from "@tanstack/react-router";
import { T, useGT, Var } from "gt-react";
import { ChevronDownIcon, ChevronUpIcon, PlusIcon, Trash2Icon } from "lucide-react";
import { useId, useState } from "react";

import { getCustomModelOptionsByInstance } from "../../modelSelection";
import { providerInstanceEntriesFor, type ProviderInstanceEntry } from "../../providerInstances";
import {
  useEnvironmentProvidersIgnoringCheckedAt,
  useEnvironments,
} from "../../state/environments";
import { EMPTY_SERVER_PROVIDERS } from "../../state/server";
import { ProviderModelPicker } from "../chat/ProviderModelPicker";
import { TraitsPicker } from "../chat/TraitsPicker";
import { Badge } from "../ui/badge";
import { Button } from "../ui/button";
import { DraftInput } from "../ui/draft-input";
import {
  NumberField,
  NumberFieldDecrement,
  NumberFieldGroup,
  NumberFieldIncrement,
  NumberFieldInput,
} from "../ui/number-field";
import { Switch } from "../ui/switch";
import { commitNumberFieldOnEnter } from "./commitNumberFieldOnEnter";
import {
  SETTINGS_PICKER_TRIGGER_CLASSNAME,
  SettingResetButton,
  SettingsRow,
  SettingsSection,
  useSettingsControlLock,
} from "./settingsLayout";
import { useSearchableSetting } from "./settingsSearch";
import { useSettingsScope } from "./SettingsScopeContext";
import {
  useScopedSettings,
  useScopedSettingsMixed,
  useUpdateScopedSettings,
} from "./useScopedSettings";

function EmergencyAckTimeoutField({
  value,
  disabled,
  onCommit,
}: {
  readonly value: number;
  readonly disabled: boolean;
  readonly onCommit: (seconds: number, options: { readonly onFailed: () => void }) => void;
}) {
  const gt = useGT();
  const [field, setField] = useState({
    saved: value,
    draft: value as number | null,
    committed: value,
    revision: 0,
  });
  if (field.saved !== value) {
    setField({ ...field, saved: value, draft: value, committed: value });
  }

  return (
    <NumberField
      value={field.draft}
      min={MIN_EMERGENCY_ACK_TIMEOUT_SECS}
      max={MAX_EMERGENCY_ACK_TIMEOUT_SECS}
      step={15}
      disabled={disabled}
      size="sm"
      className="w-32"
      onValueChange={(draft) => setField((current) => ({ ...current, draft }))}
      onValueCommitted={(next) => {
        if (next === null) {
          setField((current) => ({ ...current, draft: current.saved }));
          return;
        }
        const seconds = clampEmergencyAckTimeoutSecs(next);
        if (seconds === field.committed) {
          setField((current) => ({ ...current, draft: seconds }));
          return;
        }
        const revision = field.revision + 1;
        setField((current) => ({ ...current, draft: seconds, committed: seconds, revision }));
        onCommit(seconds, {
          onFailed: () =>
            setField((current) =>
              current.revision !== revision
                ? current
                : {
                    ...current,
                    committed: current.saved,
                    draft: current.draft === seconds ? current.saved : current.draft,
                  },
            ),
        });
      }}
    >
      <NumberFieldGroup>
        <NumberFieldDecrement aria-label={gt`Decrease default ack timeout`} />
        <NumberFieldInput
          aria-label={gt`Default ack timeout in seconds`}
          onKeyDown={commitNumberFieldOnEnter}
        />
        <NumberFieldIncrement aria-label={gt`Increase default ack timeout`} />
      </NumberFieldGroup>
    </NumberField>
  );
}

/**
 * Keeps enabled local NInfer or standby instances selectable when they already have models
 * configured, even before gpu-switch starts their local inference server.
 */
function toEmergencyPickerEntries(
  entries: ReadonlyArray<ProviderInstanceEntry>,
  modelOptionsByInstance: ReadonlyMap<ProviderInstanceId, ReadonlyArray<{ readonly slug: string }>>,
): ReadonlyArray<ProviderInstanceEntry> {
  return entries.map((entry) => {
    if (!entry.enabled || (modelOptionsByInstance.get(entry.instanceId)?.length ?? 0) === 0) {
      return entry;
    }
    if (entry.isAvailable && entry.status === "ready") return entry;
    return {
      ...entry,
      isAvailable: true,
      snapshot: { ...entry.snapshot, modelsRetained: true },
    };
  });
}

function EmergencyWorkerRow({
  worker,
  rank,
  allWorkers,
  environmentId,
  pickerEntries,
  providers,
  settings,
  writable,
  onMove,
  onToggleEnabled,
  onToggleLocalNinfer,
  onUpdateModel,
  onRemove,
  onOpenProviderSetup,
}: {
  readonly worker: EmergencyWorkerEntry;
  readonly rank: number;
  readonly allWorkers: ReadonlyArray<EmergencyWorkerEntry>;
  readonly environmentId: EnvironmentId | null;
  readonly pickerEntries: ReadonlyArray<ProviderInstanceEntry>;
  readonly providers: typeof EMPTY_SERVER_PROVIDERS;
  readonly settings: UnifiedSettings;
  readonly writable: boolean;
  readonly onMove: (direction: "up" | "down") => void;
  readonly onToggleEnabled: () => void;
  readonly onToggleLocalNinfer: () => void;
  readonly onUpdateModel: (next: ModelSelection) => void;
  readonly onRemove: () => void;
  readonly onOpenProviderSetup: (instanceId: ProviderInstanceId) => void;
}) {
  const gt = useGT();
  const enabledSwitchId = useId();
  const localNinferSwitchId = useId();
  const display = formatEmergencyWorkerSelection(worker.modelSelection, providers, settings);
  const workerEntry = pickerEntries.find(
    (entry) => entry.instanceId === worker.modelSelection.instanceId,
  );
  const modelOptions = getCustomModelOptionsByInstance(
    settings,
    providers,
    worker.modelSelection.instanceId,
    worker.modelSelection.model,
  );
  const canMoveUp = writable && canMoveEmergencyWorker(allWorkers, worker.id, "up");
  const canMoveDown = writable && canMoveEmergencyWorker(allWorkers, worker.id, "down");
  const isLocalNinfer = worker.localNinferFallback === true;

  return (
    <div data-slot="emergency-worker-row" className="flex flex-col gap-3 px-3 py-3 sm:px-4">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div className="flex min-w-0 flex-1 flex-wrap items-center gap-2">
          <span
            aria-label={gt`Priority ${{ rank }}`}
            className="inline-flex size-6 shrink-0 items-center justify-center rounded-md bg-muted text-xs font-semibold tabular-nums text-foreground"
          >
            {rank}
          </span>
          <div className="flex min-w-0 flex-wrap items-center gap-1.5">
            {pickerEntries.some((entry) => entry.enabled) && workerEntry ? (
              <>
                <ProviderModelPicker
                  environmentId={environmentId}
                  activeInstanceId={worker.modelSelection.instanceId}
                  model={worker.modelSelection.model}
                  lockedProvider={null}
                  instanceEntries={pickerEntries}
                  modelOptionsByInstance={modelOptions}
                  triggerClassName={SETTINGS_PICKER_TRIGGER_CLASSNAME}
                  settingLabel={gt`Model for emergency worker ${{ rank }}`}
                  disabled={!writable}
                  onOpenProviderSetup={onOpenProviderSetup}
                  onInstanceModelChange={(instanceId, model) =>
                    onUpdateModel(pickModelSelection(worker.modelSelection, instanceId, model))
                  }
                />
                <TraitsPicker
                  provider={workerEntry.driverKind}
                  models={workerEntry.models}
                  model={worker.modelSelection.model}
                  modelOptions={worker.modelSelection.options ?? []}
                  closeOnClick={false}
                  allowPromptInjectedEffort={false}
                  disabled={!writable}
                  triggerClassName={SETTINGS_PICKER_TRIGGER_CLASSNAME}
                  onModelOptionsChange={(options) =>
                    onUpdateModel(
                      createModelSelection(
                        worker.modelSelection.instanceId,
                        worker.modelSelection.model,
                        options,
                      ),
                    )
                  }
                />
              </>
            ) : (
              <span className="text-sm font-medium text-foreground">
                {display.modelLabel}
                {display.optionsSummary ? ` · ${display.optionsSummary}` : ""}
              </span>
            )}
            <span className="text-xs text-muted-foreground">{display.providerLabel}</span>
            {isLocalNinfer ? (
              <Badge variant="warning" size="sm">
                <T>Tier 3 · Local NInfer fallback</T>
              </Badge>
            ) : (
              <Badge variant="secondary" size="sm">
                <T>Tier 2 · Remote</T>
              </Badge>
            )}
            {!worker.enabled ? (
              <Badge variant="outline" size="sm">
                <T>Disabled</T>
              </Badge>
            ) : null}
          </div>
        </div>

        <div className="flex shrink-0 items-center gap-1">
          <Button
            size="icon-xs"
            variant="ghost"
            disabled={!canMoveUp}
            aria-label={gt`Move worker ${{ rank }} up`}
            onClick={() => onMove("up")}
          >
            <ChevronUpIcon />
          </Button>
          <Button
            size="icon-xs"
            variant="ghost"
            disabled={!canMoveDown}
            aria-label={gt`Move worker ${{ rank }} down`}
            onClick={() => onMove("down")}
          >
            <ChevronDownIcon />
          </Button>
          <Button
            size="icon-xs"
            variant="ghost-destructive"
            disabled={!writable}
            aria-label={gt`Remove emergency worker ${{ rank }}`}
            onClick={onRemove}
          >
            <Trash2Icon />
          </Button>
        </div>
      </div>

      <div className="flex flex-wrap items-center gap-x-5 gap-y-2 pl-8 text-xs text-muted-foreground">
        <label htmlFor={enabledSwitchId} className="inline-flex items-center gap-2">
          <Switch
            id={enabledSwitchId}
            checked={worker.enabled}
            disabled={!writable}
            onCheckedChange={onToggleEnabled}
            aria-label={gt`Enable emergency worker ${{ rank }}`}
          />
          <span>
            <T>Enabled</T>
          </span>
        </label>

        <label htmlFor={localNinferSwitchId} className="inline-flex items-center gap-2">
          <Switch
            id={localNinferSwitchId}
            checked={isLocalNinfer}
            disabled={!writable}
            onCheckedChange={onToggleLocalNinfer}
            aria-label={gt`Local NInfer fallback for worker ${{ rank }}`}
          />
          <span>
            <T>Local NInfer fallback</T>
          </span>
        </label>
      </div>
    </div>
  );
}

export interface EmergencyWorkersSettingsViewProps {
  readonly environmentId: EnvironmentId | null;
  readonly providers: ReadonlyArray<ServerProvider>;
  readonly settings: UnifiedSettings;
  readonly mixedEmergency: boolean;
  readonly writable: boolean;
  /** True when mounted inside SettingsScopeProvider so SettingsRow handles scope/permission locks. */
  readonly serverScoped?: boolean;
  readonly hasConnectedEnvironments: boolean;
  readonly onUpdateEmergency: (
    patch: ReturnType<typeof buildEmergencySettingsPatch>,
    options?: { readonly onFailed?: () => void },
  ) => void;
  readonly onOpenProviderSetup: (instanceId: ProviderInstanceId) => void;
}

export function EmergencyWorkersSettingsView({
  environmentId,
  providers,
  settings,
  mixedEmergency,
  writable,
  serverScoped = true,
  hasConnectedEnvironments,
  onUpdateEmergency,
  onOpenProviderSetup,
}: EmergencyWorkersSettingsViewProps) {
  const gt = useGT();
  const searchableSetting = useSearchableSetting();
  const addLocalNinferId = useId();
  const [draftSelection, setDraftSelection] = useState<ModelSelection | null>(null);
  const [draftLocalNinfer, setDraftLocalNinfer] = useState(false);

  const entries = providerInstanceEntriesFor(providers, settings, null);
  const selectableModels = collectEmergencySelectableModels(providers, settings);
  const fallbackSelection = selectableModels[0]?.selection ?? null;
  const activeDraftSelection =
    draftSelection !== null &&
    entries.some((entry) => entry.instanceId === draftSelection.instanceId && entry.enabled)
      ? draftSelection
      : fallbackSelection;
  const draftModelOptions = getCustomModelOptionsByInstance(
    settings,
    providers,
    activeDraftSelection?.instanceId,
    activeDraftSelection?.model,
  );
  const pickerEntries = toEmergencyPickerEntries(entries, draftModelOptions);
  const activeDraftEntry = activeDraftSelection
    ? pickerEntries.find((entry) => entry.instanceId === activeDraftSelection.instanceId)
    : undefined;

  const emergency = settings.emergency;
  const orderedWorkers = orderedEmergencyWorkers(emergency.workers);
  const { localNinferWorkers } = partitionEmergencyWorkers(emergency.workers);
  const enabledLocalNinferCount = localNinferWorkers.filter((worker) => worker.enabled).length;

  const commitWorkers = (workers: ReadonlyArray<EmergencyWorkerEntry>) => {
    onUpdateEmergency(buildEmergencySettingsPatch({ workers }));
  };

  const handleAddWorker = () => {
    if (!writable || activeDraftSelection === null) return;
    commitWorkers(
      addEmergencyWorker(emergency.workers, activeDraftSelection, {
        localNinferFallback: draftLocalNinfer,
      }),
    );
    setDraftLocalNinfer(false);
  };

  const addWorkerControls = (
    <div className="flex flex-wrap items-center justify-end gap-2">
      {activeDraftSelection ? (
        <>
          <ProviderModelPicker
            environmentId={environmentId}
            activeInstanceId={activeDraftSelection.instanceId}
            model={activeDraftSelection.model}
            lockedProvider={null}
            instanceEntries={pickerEntries}
            modelOptionsByInstance={draftModelOptions}
            triggerClassName={SETTINGS_PICKER_TRIGGER_CLASSNAME}
            settingLabel={gt`New emergency worker model`}
            disabled={!writable}
            onOpenProviderSetup={onOpenProviderSetup}
            onInstanceModelChange={(instanceId, model) =>
              setDraftSelection(pickModelSelection(activeDraftSelection, instanceId, model))
            }
          />
          {activeDraftEntry ? (
            <TraitsPicker
              provider={activeDraftEntry.driverKind}
              models={activeDraftEntry.models}
              model={activeDraftSelection.model}
              modelOptions={activeDraftSelection.options ?? []}
              closeOnClick={false}
              allowPromptInjectedEffort={false}
              disabled={!writable}
              triggerClassName={SETTINGS_PICKER_TRIGGER_CLASSNAME}
              onModelOptionsChange={(options) =>
                setDraftSelection(
                  createModelSelection(
                    activeDraftSelection.instanceId,
                    activeDraftSelection.model,
                    options,
                  ),
                )
              }
            />
          ) : null}
          <label
            htmlFor={addLocalNinferId}
            className="inline-flex items-center gap-1.5 text-xs text-muted-foreground"
          >
            <Switch
              id={addLocalNinferId}
              checked={draftLocalNinfer}
              disabled={!writable}
              onCheckedChange={(checked) => setDraftLocalNinfer(Boolean(checked))}
              aria-label={gt`Add as Local NInfer fallback`}
            />
            <span>
              <T>Local NInfer</T>
            </span>
          </label>
          <Button size="sm" variant="outline" disabled={!writable} onClick={handleAddWorker}>
            <PlusIcon aria-hidden />
            <T>Add worker</T>
          </Button>
        </>
      ) : (
        <span className="text-sm text-muted-foreground">
          {!hasConnectedEnvironments ? (
            <T>Connect an environment to configure emergency workers.</T>
          ) : (
            <T>No enabled providers available.</T>
          )}
        </span>
      )}
    </div>
  );

  return (
    <SettingsSection
      {...searchableSetting("emergency-workers")}
      description={gt`When an emergency targets a thread, T3 retries the owning thread first unless both T3 and a fresh CLIProxy check confirm it is out of budget. If unacknowledged, T3 walks enabled remote workers in order, then notifies gpu-switch before starting a Local NInfer fallback worker.`}
    >
      {mixedEmergency ? (
        <SettingsRow
          serverScoped={serverScoped}
          settingKeys={["emergency"]}
          mixed
          title={gt`Different values across environments`}
          description={gt`Selected environments have different emergency worker hierarchies. Editing here applies to every selected environment.`}
        />
      ) : null}

      {orderedWorkers.length === 0 ? (
        <SettingsRow
          serverScoped={serverScoped}
          settingKeys={["emergency"]}
          title={gt`No emergency workers configured`}
          description={gt`Add remote fallback models for Tier 2 escalation, or a Local NInfer fallback for Tier 3.`}
        />
      ) : (
        <>
          {orderedWorkers.map((worker, index) => (
            <EmergencyWorkerRow
              key={worker.id}
              worker={worker}
              rank={index + 1}
              allWorkers={emergency.workers}
              environmentId={environmentId}
              pickerEntries={pickerEntries}
              providers={providers}
              settings={settings}
              writable={writable}
              onMove={(direction) =>
                commitWorkers(moveEmergencyWorker(emergency.workers, worker.id, direction))
              }
              onToggleEnabled={() =>
                commitWorkers(toggleEmergencyWorkerEnabled(emergency.workers, worker.id))
              }
              onToggleLocalNinfer={() =>
                commitWorkers(toggleEmergencyWorkerLocalNinfer(emergency.workers, worker.id))
              }
              onUpdateModel={(next) =>
                commitWorkers(updateEmergencyWorkerModel(emergency.workers, worker.id, next))
              }
              onRemove={() => commitWorkers(removeEmergencyWorker(emergency.workers, worker.id))}
              onOpenProviderSetup={onOpenProviderSetup}
            />
          ))}
          {enabledLocalNinferCount > 1 ? (
            <div className="px-3 py-2 text-xs text-muted-foreground sm:px-4">
              <T>
                Only the first enabled Local NInfer fallback worker runs during Tier 3 escalation.
                Reorder them to pick the active fallback.
              </T>
            </div>
          ) : null}
        </>
      )}

      <SettingsRow
        serverScoped={serverScoped}
        settingKeys={["emergency"]}
        title={gt`Add emergency worker`}
        description={gt`Pick any enabled provider instance and model, including custom local NInfer instances.`}
        control={addWorkerControls}
      />

      <SettingsRow
        serverScoped={serverScoped}
        settingKeys={["emergency"]}
        mixed={mixedEmergency}
        {...searchableSetting("emergency-ack-timeout")}
        description={
          <T>
            Seconds to wait for acknowledgment before escalating to the next tier (
            <Var>{MIN_EMERGENCY_ACK_TIMEOUT_SECS}</Var> to{" "}
            <Var>{MAX_EMERGENCY_ACK_TIMEOUT_SECS}</Var>).
          </T>
        }
        resetAction={
          writable && emergency.defaultAckTimeoutSecs !== DEFAULT_EMERGENCY_ACK_TIMEOUT_SECS ? (
            <SettingResetButton
              ariaLabel={gt`Reset default ack timeout to default`}
              onClick={() =>
                onUpdateEmergency(
                  buildEmergencySettingsPatch({
                    defaultAckTimeoutSecs: DEFAULT_EMERGENCY_ACK_TIMEOUT_SECS,
                  }),
                )
              }
            />
          ) : null
        }
        control={
          <EmergencyAckTimeoutField
            value={emergency.defaultAckTimeoutSecs}
            disabled={!writable}
            onCommit={(seconds, options) =>
              onUpdateEmergency(
                buildEmergencySettingsPatch({ defaultAckTimeoutSecs: seconds }),
                options,
              )
            }
          />
        }
      />

      <SettingsRow
        serverScoped={serverScoped}
        settingKeys={["emergency"]}
        mixed={mixedEmergency}
        {...searchableSetting("emergency-gpu-switch-socket")}
        description={gt`Host Unix socket notified before starting a Local NInfer fallback worker. Leave empty to use the default path.`}
        resetAction={
          writable && emergency.gpuSwitchSocketPath !== DEFAULT_EMERGENCY_GPU_SWITCH_SOCKET_PATH ? (
            <SettingResetButton
              ariaLabel={gt`Reset gpu-switch socket path to default`}
              onClick={() =>
                onUpdateEmergency(
                  buildEmergencySettingsPatch({
                    gpuSwitchSocketPath: DEFAULT_EMERGENCY_GPU_SWITCH_SOCKET_PATH,
                  }),
                )
              }
            />
          ) : null
        }
        control={
          <DraftInput
            size="sm"
            className="w-full sm:w-72"
            dir="ltr"
            disabled={!writable}
            value={mixedEmergency ? "" : emergency.gpuSwitchSocketPath}
            onCommit={(next) =>
              onUpdateEmergency(buildEmergencySettingsPatch({ gpuSwitchSocketPath: next }))
            }
            placeholder={mixedEmergency ? gt`Mixed` : DEFAULT_EMERGENCY_GPU_SWITCH_SOCKET_PATH}
            spellCheck={false}
            aria-label={gt`gpu-switch socket path`}
          />
        }
      />
    </SettingsSection>
  );
}

export function EmergencyWorkersSettings() {
  const navigate = useNavigate();
  const { scope, target, connectedEnvironments } = useSettingsScope();
  const settings = useScopedSettings();
  const updateSettings = useUpdateScopedSettings();
  const mixedEmergency = useScopedSettingsMixed(["emergency"]);
  const { environments } = useEnvironments();
  const providersByEnvironment = useEnvironmentProvidersIgnoringCheckedAt();
  const { writable } = useSettingsControlLock({
    serverScoped: true,
    settingKeys: ["emergency"],
  });

  if (scope.kind === "project" || scope.kind === "checkout") {
    return null;
  }

  const representative = target
    ? environments.find((environment) => environment.environmentId === target.environmentId)
    : undefined;
  const providers =
    (representative?.serverConfig
      ? providersByEnvironment.get(representative.environmentId)
      : undefined) ?? EMPTY_SERVER_PROVIDERS;

  return (
    <EmergencyWorkersSettingsView
      environmentId={representative?.environmentId ?? null}
      providers={providers}
      settings={settings}
      mixedEmergency={mixedEmergency}
      writable={writable}
      hasConnectedEnvironments={connectedEnvironments.length > 0}
      onUpdateEmergency={(emergency, options) => updateSettings({ emergency }, options)}
      onOpenProviderSetup={(instanceId) => {
        if (!representative) return;
        void navigate({
          to: "/settings/providers",
          search: { environmentId: representative.environmentId, instanceId },
        });
      }}
    />
  );
}
