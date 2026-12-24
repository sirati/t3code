import { useAtomValue } from "@effect/atom-react";
import {
  AuthSettingsWriteScope,
  WORKSPACE_PROFILE_NAME_MAX_LENGTH,
  sanitizeWorkspaceProfileName,
  type EnvironmentId,
  type T3WorkspaceProfile,
  type T3WorkspaceProfileId,
} from "@t3tools/contracts";
import * as Haptics from "expo-haptics";
import { T, useGT, useMessages } from "gt-react-native";
import { useMemo, useState } from "react";
import { Platform, Pressable, View } from "react-native";
import { useSafeAreaInsets } from "react-native-safe-area-context";
import { useResolveClassNames } from "uniwind";

import { ENVIRONMENT_MACHINE_SYMBOLS } from "../../components/EnvironmentMachineSymbol";
import { SymbolView } from "../../components/ui/AppSymbol";
import { AppText as Text, AppTextInput } from "../../components/ui/AppText";
import { Button } from "../../components/ui/Button";
import * as Dialog from "../../components/ui/Dialog";
import { ListActionRow } from "../../components/ui/ListActionRow";
import { ListChoiceRow } from "../../components/ui/ListChoiceRow";
import { ListRowLayout } from "../../components/ui/ListRowLayout";
import { Menu } from "../../components/ui/Menu";
import { RadioIndicator } from "../../components/ui/RadioIndicator";
import { RowPressable } from "../../components/ui/RowPressable";
import { ScreenScrollView as ScrollView } from "../../components/ui/ScreenScrollView";
import { cn } from "../../lib/cn";
import { threadListEnvironmentsAtom } from "../../state/presentation";
import { environmentServerConfigsAtom } from "../../state/server";
import { useEnvironmentsWithScope } from "../../state/session";
import { useRemoteConnections } from "../../state/use-remote-environment-registry";
import { useMobileWorkspaces } from "../../state/workspaceProfiles";
import { SettingsRow } from "./components/SettingsRow";
import { SettingsScreen } from "./components/SettingsScreen";
import { SettingsSection } from "./components/SettingsSection";
import {
  collectDefaultWorkspaceIds,
  isWorkspaceProfileDeletable,
  resolveWorkspaceRenameSubmission,
  workspaceNameValidationMessage,
  type ConnectedEnvironmentWorkspaceDefault,
} from "./settings-workspaces.logic";

/** General's row that opens the Workspaces settings page, showing the active workspace. */
export function WorkspacesSettingsSection() {
  const gt = useGT();
  const { activeWorkspace } = useMobileWorkspaces();
  return (
    <SettingsSection>
      <SettingsRow
        icon="square.grid.2x2"
        label={gt`Workspaces`}
        value={activeWorkspace.name}
        target="SettingsWorkspaces"
      />
    </SettingsSection>
  );
}

export function SettingsWorkspacesRouteScreen() {
  const gt = useGT();
  const m = useMessages();
  const insets = useSafeAreaInsets();
  const rippleStyle = useResolveClassNames("bg-subtle-strong");
  const {
    workspaces,
    defaultWorkspaceId,
    activeWorkspace,
    getEnvironmentDefaultWorkspaceId,
    selectWorkspace,
    createWorkspace,
    renameWorkspace,
    deleteWorkspace,
    setDefaultWorkspace,
  } = useMobileWorkspaces();
  const { connectedEnvironments } = useRemoteConnections();
  const serverConfigs = useAtomValue(environmentServerConfigsAtom);
  const machines = useAtomValue(
    threadListEnvironmentsAtom,
    (state) => state.machineByEnvironmentId,
  );

  const activeConnectedEnvironments = useMemo(
    () =>
      connectedEnvironments.filter(
        (env) =>
          env.isEnabled &&
          env.connectionState === "connected" &&
          serverConfigs.has(env.environmentId),
      ),
    [connectedEnvironments, serverConfigs],
  );
  const writableIds = useEnvironmentsWithScope(activeConnectedEnvironments, AuthSettingsWriteScope);

  const environmentDefaults: ReadonlyArray<ConnectedEnvironmentWorkspaceDefault> = useMemo(
    () =>
      activeConnectedEnvironments.map((env) => {
        const envDefaultId = getEnvironmentDefaultWorkspaceId(env.environmentId);
        const envDefaultName =
          workspaces.find((workspace) => workspace.id === envDefaultId)?.name ?? envDefaultId;
        return {
          environmentId: env.environmentId,
          label: env.environmentLabel,
          defaultWorkspaceId: envDefaultId,
          defaultWorkspaceName: envDefaultName,
          writable: writableIds.has(env.environmentId),
        };
      }),
    [activeConnectedEnvironments, getEnvironmentDefaultWorkspaceId, workspaces, writableIds],
  );

  const defaultWorkspaceIds = useMemo(
    () => collectDefaultWorkspaceIds(defaultWorkspaceId, environmentDefaults),
    [defaultWorkspaceId, environmentDefaults],
  );

  const canMutate = writableIds.size > 0;
  const [createOpen, setCreateOpen] = useState(false);
  const [includeExistingThreads, setIncludeExistingThreads] = useState(false);
  const [newWorkspaceName, setNewWorkspaceName] = useState("");
  const [createError, setCreateError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);

  const sanitizedNewName = sanitizeWorkspaceProfileName(newWorkspaceName);

  const openCreateForm = () => {
    setCreateError(null);
    setCreateOpen(true);
  };

  const closeCreateForm = () => {
    setCreateOpen(false);
    setNewWorkspaceName("");
    setIncludeExistingThreads(false);
    setCreateError(null);
  };

  const handleSelectWorkspace = (workspaceId: T3WorkspaceProfileId) => {
    if (workspaceId === activeWorkspace.id) return;
    void Haptics.selectionAsync().catch(() => {});
    void selectWorkspace(workspaceId);
  };

  const handleCreateWorkspace = async () => {
    if (busy) return;
    const validationError = workspaceNameValidationMessage(newWorkspaceName, workspaces, null, m);
    if (validationError !== null) {
      setCreateError(validationError);
      return;
    }
    setBusy(true);
    setCreateError(null);
    const created = await createWorkspace({
      name: sanitizedNewName,
      includeExistingThreads,
    });
    setBusy(false);
    if (created) {
      void Haptics.selectionAsync().catch(() => {});
      await selectWorkspace(created.id);
      closeCreateForm();
    } else {
      setCreateError(gt`Could not create workspace.`);
    }
  };

  const handleRenameWorkspace = (workspace: T3WorkspaceProfile) => {
    if (!canMutate || busy) return;
    Dialog.prompt({
      title: gt`Rename workspace`,
      initialValue: workspace.name,
      placeholder: gt`Workspace name`,
      confirmText: gt`Save`,
      onConfirm: (nextName) => {
        const submission = resolveWorkspaceRenameSubmission(
          {
            workspace,
            nextName,
            existingWorkspaces: workspaces,
          },
          m,
        );
        if (submission.action === "error") {
          Dialog.alert(gt`Could not rename workspace`, submission.message);
          return;
        }
        if (submission.action === "noop") return;
        setBusy(true);
        void renameWorkspace({ workspaceId: workspace.id, name: submission.name }).then(
          (succeeded) => {
            setBusy(false);
            if (!succeeded) {
              Dialog.alert(gt`Could not rename workspace`, gt`Try again.`);
            }
          },
        );
      },
    });
  };

  const handleDeleteWorkspace = (workspace: T3WorkspaceProfile) => {
    if (
      !canMutate ||
      busy ||
      !isWorkspaceProfileDeletable({
        workspaceId: workspace.id,
        workspaces,
        defaultWorkspaceIds,
      })
    ) {
      return;
    }
    Dialog.confirm({
      title: gt`Delete workspace?`,
      message: gt`“${{ name: workspace.name }}” will be removed from connected environments.`,
      confirmText: gt({ context: "verb, confirms deleting a workspace" })`Delete`,
      destructive: true,
      onConfirm: () => {
        setBusy(true);
        void deleteWorkspace({ workspaceId: workspace.id }).then((succeeded) => {
          setBusy(false);
          if (!succeeded) {
            Dialog.alert(gt`Could not delete workspace`, gt`Try again.`);
          }
        });
      },
    });
  };

  const handleSetEnvironmentDefault = (
    environmentId: EnvironmentId,
    workspaceId: T3WorkspaceProfileId,
  ) => {
    if (busy) return;
    setBusy(true);
    void setDefaultWorkspace({ environmentId, workspaceId }).then((succeeded) => {
      setBusy(false);
      if (!succeeded) {
        Dialog.alert(gt`Could not update default workspace`, gt`Try again.`);
      }
    });
  };

  return (
    <SettingsScreen
      title={gt`Workspaces`}
      actions={[
        {
          accessibilityLabel: gt`Create workspace`,
          icon: "plus",
          disabled: !canMutate || busy,
          onPress: openCreateForm,
        },
      ]}
    >
      <ScrollView
        contentInsetAdjustmentBehavior="automatic"
        keyboardShouldPersistTaps="handled"
        showsVerticalScrollIndicator={false}
        className="flex-1"
        contentContainerClassName="gap-4 px-5 pt-4"
        contentContainerStyle={{ paddingBottom: Math.max(insets.bottom, 18) + 18 }}
      >
        {createOpen ? (
          <SettingsSection
            title={gt`Create workspace`}
            footer={gt`Each workspace has its own thread views, pins, groups, and inbox visibility on this environment.`}
          >
            <View className="bg-grouped-card px-4 pb-1 pt-3.5">
              <Text className="text-sm font-t3-medium text-foreground">
                <T>Should all existing threads be visible in this workspace?</T>
              </Text>
            </View>
            <ListChoiceRow
              label={gt`Yes, include existing threads`}
              description={gt`Existing active threads start active and already-settled threads start settled.`}
              selected={includeExistingThreads === true}
              disabled={busy}
              onPress={() => setIncludeExistingThreads(true)}
            />
            <ListChoiceRow
              label={gt`No, start with a clean inbox`}
              description={gt`Start empty with only new threads created in this workspace. Older threads stay searchable.`}
              selected={includeExistingThreads === false}
              separated
              disabled={busy}
              onPress={() => setIncludeExistingThreads(false)}
            />
            <View className="gap-3 border-t border-border-subtle bg-grouped-card px-4 py-3.5">
              <View className="gap-1.5">
                <Text className="text-xs font-t3-medium text-foreground-muted">
                  <T>Workspace name</T>
                </Text>
                <AppTextInput
                  accessibilityLabel={gt`Workspace name`}
                  value={newWorkspaceName}
                  maxLength={WORKSPACE_PROFILE_NAME_MAX_LENGTH}
                  placeholder={gt`e.g. Work, Personal`}
                  editable={!busy}
                  onChangeText={(text) => {
                    setNewWorkspaceName(text);
                    if (createError) setCreateError(null);
                  }}
                  className="min-h-11 rounded-xl border border-border-subtle bg-subtle px-3.5 py-2.5 text-base text-foreground"
                />
                {createError ? (
                  <Text accessibilityRole="alert" className="text-xs text-danger-foreground">
                    {createError}
                  </Text>
                ) : null}
              </View>
              <View className="flex-row items-center justify-end gap-2">
                <Button
                  label={gt`Cancel`}
                  tone="text"
                  size="compact"
                  disabled={busy}
                  onPress={closeCreateForm}
                />
                <Button
                  label={gt`Create workspace`}
                  tone="primary"
                  size="compact"
                  loading={busy}
                  disabled={!canMutate || sanitizedNewName.length === 0}
                  onPress={() => void handleCreateWorkspace()}
                />
              </View>
            </View>
          </SettingsSection>
        ) : null}

        <SettingsSection
          title={gt`Workspaces`}
          footer={gt`Active workspace applies only to this device. Workspace profiles sync across connected environments.`}
        >
          {workspaces.map((workspace, index) => {
            const isActive = workspace.id === activeWorkspace.id;
            const isDefault = defaultWorkspaceIds.has(workspace.id);
            const canDelete =
              canMutate &&
              isWorkspaceProfileDeletable({
                workspaceId: workspace.id,
                workspaces,
                defaultWorkspaceIds,
              });
            const statusText = [
              isActive ? gt`Active` : null,
              isDefault ? gt`Default workspace` : null,
            ]
              .filter(Boolean)
              .join(" · ");

            return (
              <View
                key={workspace.id}
                className={cn(
                  "flex-row items-center bg-grouped-card",
                  index > 0 && "border-t border-border-subtle",
                )}
              >
                <RowPressable
                  accessibilityRole="radio"
                  accessibilityLabel={
                    statusText ? `${workspace.name}, ${statusText}` : workspace.name
                  }
                  accessibilityState={{ checked: isActive }}
                  onPress={() => handleSelectWorkspace(workspace.id)}
                  android_ripple={{ color: rippleStyle.backgroundColor }}
                  unstable_pressDelay={Platform.OS === "android" ? 50 : undefined}
                  className="min-w-0 flex-1"
                >
                  <ListRowLayout
                    icon="square.grid.2x2"
                    label={workspace.name}
                    description={statusText || undefined}
                    accessory={
                      <View
                        accessibilityElementsHidden
                        importantForAccessibility="no-hide-descendants"
                        className="size-6 items-center justify-center"
                      >
                        {Platform.OS === "android" ? (
                          <RadioIndicator selected={isActive} />
                        ) : isActive ? (
                          <SymbolView
                            name="checkmark"
                            size={18}
                            tintColorClassName="accent-primary-text"
                            type="monochrome"
                            weight="semibold"
                          />
                        ) : null}
                      </View>
                    }
                  />
                </RowPressable>
                <View className="flex-row items-center gap-0.5 pr-2">
                  <Pressable
                    accessibilityRole="button"
                    accessibilityLabel={gt`Rename ${{ name: workspace.name }}`}
                    accessibilityState={{ disabled: !canMutate || busy }}
                    disabled={!canMutate || busy}
                    onPress={() => handleRenameWorkspace(workspace)}
                    className={cn(
                      "size-10 items-center justify-center rounded-full active:opacity-60",
                      (!canMutate || busy) && "opacity-35",
                    )}
                  >
                    <SymbolView
                      name="pencil"
                      size={16}
                      tintColorClassName="accent-icon"
                      type="monochrome"
                    />
                  </Pressable>
                  <Pressable
                    accessibilityRole="button"
                    accessibilityLabel={gt`Delete ${{ name: workspace.name }}`}
                    accessibilityState={{ disabled: !canDelete || busy }}
                    disabled={!canDelete || busy}
                    onPress={() => handleDeleteWorkspace(workspace)}
                    className={cn(
                      "size-10 items-center justify-center rounded-full active:opacity-60",
                      (!canDelete || busy) && "opacity-35",
                    )}
                  >
                    <SymbolView
                      name="trash"
                      size={16}
                      tintColorClassName={
                        canDelete && !busy ? "accent-danger-foreground" : "accent-icon-muted"
                      }
                      type="monochrome"
                    />
                  </Pressable>
                </View>
              </View>
            );
          })}
          {!createOpen ? (
            <View className="border-t border-border-subtle">
              <ListActionRow
                icon="plus"
                label={gt`Create workspace`}
                disabled={!canMutate || busy}
                onPress={openCreateForm}
              />
            </View>
          ) : null}
        </SettingsSection>

        <SettingsSection
          title={gt`Default workspace`}
          footer={gt`Choose which workspace standard clients see on each connected environment.`}
        >
          {environmentDefaults.length === 0 ? (
            <View className="bg-grouped-card px-4 py-3.5">
              <Text className="text-sm text-foreground-muted">
                <T>Connect an environment to manage workspaces and environment defaults.</T>
              </Text>
            </View>
          ) : (
            environmentDefaults.map((env, index) => {
              const machineIcon =
                ENVIRONMENT_MACHINE_SYMBOLS[machines.get(env.environmentId) ?? "server"];
              const rowDisabled = !env.writable || workspaces.length <= 1 || busy;
              const rowContent = (
                <View
                  className={cn("bg-grouped-card", index > 0 && "border-t border-border-subtle")}
                >
                  <ListRowLayout
                    icon={machineIcon}
                    label={env.label}
                    description={env.writable ? undefined : gt`Read-only connection`}
                    detail={env.defaultWorkspaceName}
                    disabled={!env.writable}
                    accessory={
                      rowDisabled ? undefined : (
                        <SymbolView
                          name="chevron.down"
                          size={14}
                          tintColorClassName="accent-chevron"
                          type="monochrome"
                          weight="semibold"
                        />
                      )
                    }
                  />
                </View>
              );

              if (rowDisabled) {
                return <View key={env.environmentId}>{rowContent}</View>;
              }

              return (
                <Menu
                  key={env.environmentId}
                  accessibilityLabel={gt`Default workspace for ${{ environment: env.label }}`}
                  title={env.label}
                  actions={workspaces.map((workspace) => ({
                    id: workspace.id,
                    title: workspace.name,
                    state: workspace.id === env.defaultWorkspaceId ? "on" : "off",
                  }))}
                  onPressAction={({ nativeEvent }) => {
                    const selected = workspaces.find((ws) => ws.id === nativeEvent.event);
                    if (selected && selected.id !== env.defaultWorkspaceId) {
                      handleSetEnvironmentDefault(env.environmentId, selected.id);
                    }
                  }}
                >
                  {rowContent}
                </Menu>
              );
            })
          )}
        </SettingsSection>
      </ScrollView>
    </SettingsScreen>
  );
}
