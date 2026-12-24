import { useAtomValue } from "@effect/atom-react";
import { thrownErrorMessage } from "@t3tools/client-runtime/errors";
import {
  isAtomCommandInterrupted,
  squashAtomCommandFailure,
} from "@t3tools/client-runtime/state/runtime";
import {
  buildClientWorkspaceAssignmentTargets,
  canDeleteWorkspaceProfile,
  type ClientWorkspaceAssignmentTarget,
} from "@t3tools/client-runtime/state/workspace-profiles";
import {
  AuthAccessReadScope,
  AuthAccessWriteScope,
  WORKSPACE_PROFILE_NAME_MAX_LENGTH,
  getConcreteWorkspaceProfiles,
  isEverythingWorkspaceId,
  resolveDefaultConcreteWorkspaceId,
  sanitizeWorkspaceProfileName,
  type AuthClientMetadataDeviceType,
  type T3WorkspaceProfile,
  type T3WorkspaceProfileId,
  type WorkspaceProfileDeleteUnsettledThreadsAction,
} from "@t3tools/contracts";
import { T, useGT, useMessages, Var, plural, part } from "gt-react";
import {
  BotIcon,
  CheckIcon,
  GlobeIcon,
  LayoutGridIcon,
  MonitorIcon,
  PencilIcon,
  PlusIcon,
  SmartphoneIcon,
  StarIcon,
  TabletIcon,
  Trash2Icon,
} from "lucide-react";
import { useState } from "react";

import { useWorkspaceProfiles } from "../../hooks/useWorkspaceProfiles";
import { cn } from "../../lib/utils";
import { authEnvironment } from "../../state/auth";
import { useEnvironments } from "../../state/environments";
import { useEnvironmentsWithScope } from "../../state/session";
import { useAtomCommand } from "../../state/use-atom-command";
import { Button } from "../ui/button";
import {
  Dialog,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogPanel,
  DialogPopup,
  DialogTitle,
} from "../ui/dialog";
import { Input } from "../ui/input";
import { stackedThreadToast, toastManager } from "../ui/toast";
import { DeviceWorkspaceSelect } from "./AuthorizedClientsSettings";

interface CreateWorkspaceDialogProps {
  readonly open: boolean;
  readonly onOpenChange: (open: boolean) => void;
  readonly existingWorkspaces: ReadonlyArray<T3WorkspaceProfile>;
  readonly onCreate: (input: {
    readonly name: string;
    readonly includeExistingThreads: boolean;
  }) => Promise<boolean>;
}

function CreateWorkspaceDialog(props: CreateWorkspaceDialogProps) {
  const { open, onOpenChange, existingWorkspaces, onCreate } = props;
  const gt = useGT();
  const [includeExistingThreads, setIncludeExistingThreads] = useState<boolean>(false);
  const [name, setName] = useState("");
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const sanitized = sanitizeWorkspaceProfileName(name);
  const duplicate = existingWorkspaces.some(
    (workspace) => workspace.name.trim().toLocaleLowerCase() === sanitized.toLocaleLowerCase(),
  );

  const handleSubmit = async (event: React.FormEvent) => {
    event.preventDefault();
    if (sanitized.length === 0) {
      setError(gt`Workspace name is required.`);
      return;
    }
    if (duplicate) {
      setError(gt`A workspace with that name already exists.`);
      return;
    }
    setSubmitting(true);
    setError(null);
    const created = await onCreate({ name: sanitized, includeExistingThreads });
    setSubmitting(false);
    if (created) {
      setName("");
      setIncludeExistingThreads(false);
      onOpenChange(false);
    } else {
      setError(gt`Could not create workspace.`);
    }
  };

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogPopup className="max-w-md" data-testid="create-workspace-dialog">
        <form className="flex min-h-0 flex-col" onSubmit={(event) => void handleSubmit(event)}>
          <DialogHeader>
            <DialogTitle>{gt`Create workspace`}</DialogTitle>
            <DialogDescription>
              <T>
                Each workspace has its own thread views, pins, groups, and inbox visibility on this
                environment.
              </T>
            </DialogDescription>
          </DialogHeader>
          <DialogPanel>
            <div className="space-y-4">
              <fieldset className="space-y-2">
                <legend className="text-sm font-medium text-foreground">
                  <T>Should all existing threads be visible in this workspace?</T>
                </legend>
                <div className="grid gap-2">
                  <label
                    className={cn(
                      "flex cursor-pointer items-start gap-2.5 rounded-lg border px-3 py-2 text-sm transition-colors",
                      includeExistingThreads
                        ? "border-primary bg-primary/5"
                        : "border-border hover:bg-muted/40",
                    )}
                  >
                    <input
                      type="radio"
                      name="includeExistingThreads"
                      checked={includeExistingThreads === true}
                      onChange={() => setIncludeExistingThreads(true)}
                      data-testid="create-workspace-include-existing-yes"
                      className="mt-0.5"
                    />
                    <span className="min-w-0 flex-1">
                      <span className="block font-medium text-foreground">
                        <T>Yes, include existing threads</T>
                      </span>
                      <span className="block text-xs text-muted-foreground">
                        <T>
                          Copy existing threads, views, pins, and groups from the current workspace.
                        </T>
                      </span>
                    </span>
                  </label>
                  <label
                    className={cn(
                      "flex cursor-pointer items-start gap-2.5 rounded-lg border px-3 py-2 text-sm transition-colors",
                      !includeExistingThreads
                        ? "border-primary bg-primary/5"
                        : "border-border hover:bg-muted/40",
                    )}
                  >
                    <input
                      type="radio"
                      name="includeExistingThreads"
                      checked={includeExistingThreads === false}
                      onChange={() => setIncludeExistingThreads(false)}
                      data-testid="create-workspace-include-existing-no"
                      className="mt-0.5"
                    />
                    <span className="min-w-0 flex-1">
                      <span className="block font-medium text-foreground">
                        <T>No, start with a clean inbox</T>
                      </span>
                      <span className="block text-xs text-muted-foreground">
                        <T>
                          Start empty with only new threads created in this workspace. Older threads
                          stay searchable.
                        </T>
                      </span>
                    </span>
                  </label>
                </div>
              </fieldset>

              <div className="space-y-1.5">
                <label
                  htmlFor="create-workspace-name"
                  className="text-sm font-medium text-foreground"
                >
                  <T>Workspace name</T>
                </label>
                <Input
                  id="create-workspace-name"
                  value={name}
                  maxLength={WORKSPACE_PROFILE_NAME_MAX_LENGTH}
                  placeholder={gt`e.g. Work, Personal`}
                  onChange={(event) => {
                    setName(event.target.value);
                    if (error) setError(null);
                  }}
                  data-testid="create-workspace-name-input"
                />
                {error ? <p className="text-xs text-destructive">{error}</p> : null}
              </div>
            </div>
          </DialogPanel>
          <DialogFooter>
            <Button
              type="button"
              size="sm"
              variant="ghost"
              disabled={submitting}
              onClick={() => onOpenChange(false)}
            >
              <T>Cancel</T>
            </Button>
            <Button
              type="submit"
              size="sm"
              disabled={submitting || sanitized.length === 0}
              data-testid="create-workspace-submit"
            >
              <T>Create workspace</T>
            </Button>
          </DialogFooter>
        </form>
      </DialogPopup>
    </Dialog>
  );
}

interface RenameWorkspaceDialogProps {
  readonly workspace: T3WorkspaceProfile | null;
  readonly existingWorkspaces: ReadonlyArray<T3WorkspaceProfile>;
  readonly onOpenChange: (open: boolean) => void;
  readonly onRename: (workspaceId: T3WorkspaceProfileId, name: string) => Promise<boolean>;
}

function RenameWorkspaceDialog(props: RenameWorkspaceDialogProps) {
  const { workspace, existingWorkspaces, onOpenChange, onRename } = props;
  const gt = useGT();
  const [name, setName] = useState(workspace?.name ?? "");
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const sanitized = sanitizeWorkspaceProfileName(name);
  const duplicate =
    workspace !== null &&
    existingWorkspaces.some(
      (candidate) =>
        candidate.id !== workspace.id &&
        candidate.name.trim().toLocaleLowerCase() === sanitized.toLocaleLowerCase(),
    );

  const handleSubmit = async (event: React.FormEvent) => {
    event.preventDefault();
    if (!workspace) return;
    if (sanitized.length === 0) {
      setError(gt`Workspace name is required.`);
      return;
    }
    if (duplicate) {
      setError(gt`A workspace with that name already exists.`);
      return;
    }
    setSubmitting(true);
    setError(null);
    const updated = await onRename(workspace.id, sanitized);
    setSubmitting(false);
    if (updated) {
      onOpenChange(false);
    } else {
      setError(gt`Could not rename workspace.`);
    }
  };

  return (
    <Dialog open={workspace !== null} onOpenChange={onOpenChange}>
      <DialogPopup className="max-w-sm" data-testid="rename-workspace-dialog">
        <form className="flex min-h-0 flex-col" onSubmit={(event) => void handleSubmit(event)}>
          <DialogHeader>
            <DialogTitle>{gt`Rename workspace`}</DialogTitle>
          </DialogHeader>
          <DialogPanel>
            <div className="space-y-1.5">
              <label
                htmlFor="rename-workspace-name"
                className="text-sm font-medium text-foreground"
              >
                <T>Workspace name</T>
              </label>
              <Input
                id="rename-workspace-name"
                value={name}
                maxLength={WORKSPACE_PROFILE_NAME_MAX_LENGTH}
                onChange={(event) => {
                  setName(event.target.value);
                  if (error) setError(null);
                }}
                data-testid="rename-workspace-name-input"
              />
              {error ? <p className="text-xs text-destructive">{error}</p> : null}
            </div>
          </DialogPanel>
          <DialogFooter>
            <Button
              type="button"
              size="sm"
              variant="ghost"
              disabled={submitting}
              onClick={() => onOpenChange(false)}
            >
              <T>Cancel</T>
            </Button>
            <Button
              type="submit"
              size="sm"
              disabled={submitting || sanitized.length === 0}
              data-testid="rename-workspace-submit"
            >
              <T>Save</T>
            </Button>
          </DialogFooter>
        </form>
      </DialogPopup>
    </Dialog>
  );
}

interface DeleteWorkspaceDialogProps {
  readonly workspace: T3WorkspaceProfile | null;
  readonly unsettledCount: number;
  readonly concreteWorkspaces: ReadonlyArray<T3WorkspaceProfile>;
  readonly defaultWorkspaceId: T3WorkspaceProfileId;
  readonly onOpenChange: (open: boolean) => void;
  readonly onConfirmDelete: (
    workspaceId: T3WorkspaceProfileId,
    action: WorkspaceProfileDeleteUnsettledThreadsAction,
  ) => Promise<boolean>;
}

function DeleteWorkspaceDialog(props: DeleteWorkspaceDialogProps) {
  const {
    workspace,
    unsettledCount,
    concreteWorkspaces,
    defaultWorkspaceId,
    onOpenChange,
    onConfirmDelete,
  } = props;
  const gt = useGT();
  const otherConcrete = concreteWorkspaces.filter((ws) => ws.id !== workspace?.id);
  const defaultConcreteId = resolveDefaultConcreteWorkspaceId(
    concreteWorkspaces,
    defaultWorkspaceId,
  );
  const defaultTarget = otherConcrete.find((ws) => ws.id === defaultConcreteId) ?? null;
  const nonDefaultTargets = otherConcrete.filter((ws) => ws.id !== defaultTarget?.id);
  const defaultMode: "move-default" | "move-other" | "settle" = defaultTarget
    ? "move-default"
    : otherConcrete.length > 0
      ? "move-other"
      : "settle";
  const [mode, setMode] = useState<"move-default" | "move-other" | "settle">(defaultMode);
  const [selectedOtherId, setSelectedOtherId] = useState<T3WorkspaceProfileId>(
    nonDefaultTargets[0]?.id ?? otherConcrete[0]?.id ?? defaultConcreteId,
  );
  const [submitting, setSubmitting] = useState(false);

  const handleSubmit = async (event: React.FormEvent) => {
    event.preventDefault();
    if (!workspace) return;
    let action: WorkspaceProfileDeleteUnsettledThreadsAction;
    if (mode === "move-default" && defaultTarget) {
      action = { kind: "move", targetWorkspaceId: defaultTarget.id };
    } else if (mode === "move-other" && otherConcrete.length > 0) {
      const targetId =
        otherConcrete.find((ws) => ws.id === selectedOtherId)?.id ?? otherConcrete[0]!.id;
      action = { kind: "move", targetWorkspaceId: targetId };
    } else {
      action = { kind: "settle" };
    }
    setSubmitting(true);
    const deleted = await onConfirmDelete(workspace.id, action);
    setSubmitting(false);
    if (deleted) {
      onOpenChange(false);
    }
  };

  return (
    <Dialog open={workspace !== null} onOpenChange={onOpenChange}>
      <DialogPopup className="max-w-md" data-testid="delete-workspace-dialog">
        <form className="flex min-h-0 flex-col" onSubmit={(event) => void handleSubmit(event)}>
          <DialogHeader>
            <DialogTitle>{gt`Delete workspace`}</DialogTitle>
            <DialogDescription>
              {workspace
                ? gt`${plural(
                    { count: unsettledCount },
                    {
                      one: part`"${{ name: workspace.name }}" has ${{ count: unsettledCount }} unsettled thread. Choose what to do with it before deleting.`,
                      other: part`"${{ name: workspace.name }}" has ${{ count: unsettledCount }} unsettled threads. Choose what to do with them before deleting.`,
                    },
                  )}`
                : null}
            </DialogDescription>
          </DialogHeader>
          <DialogPanel>
            <div className="grid gap-2">
              {defaultTarget ? (
                <label
                  className={cn(
                    "flex cursor-pointer items-start gap-2.5 rounded-lg border px-3 py-2 text-sm transition-colors",
                    mode === "move-default"
                      ? "border-primary bg-primary/5"
                      : "border-border hover:bg-muted/40",
                  )}
                >
                  <input
                    type="radio"
                    name="deleteUnsettledAction"
                    checked={mode === "move-default"}
                    onChange={() => setMode("move-default")}
                    data-testid="delete-workspace-move-default"
                    className="mt-0.5"
                  />
                  <span className="min-w-0 flex-1">
                    <span className="block font-medium text-foreground">
                      <T>
                        Move all unsettled threads to <Var>{defaultTarget.name}</Var>
                      </T>
                    </span>
                    <span className="block text-xs text-muted-foreground">
                      <T>Keeps them active in the default workspace.</T>
                    </span>
                  </span>
                </label>
              ) : null}
              {otherConcrete.length > 0 && (nonDefaultTargets.length > 0 || !defaultTarget) ? (
                <div
                  className={cn(
                    "rounded-lg border px-3 py-2 text-sm transition-colors",
                    mode === "move-other"
                      ? "border-primary bg-primary/5"
                      : "border-border hover:bg-muted/40",
                  )}
                >
                  <label className="flex cursor-pointer items-start gap-2.5">
                    <input
                      type="radio"
                      name="deleteUnsettledAction"
                      checked={mode === "move-other"}
                      onChange={() => setMode("move-other")}
                      data-testid="delete-workspace-move-other"
                      className="mt-0.5"
                    />
                    <span className="min-w-0 flex-1">
                      <span className="block font-medium text-foreground">
                        <T>Move to a different workspace</T>
                      </span>
                      <span className="block text-xs text-muted-foreground">
                        <T>Choose another workspace to keep these threads active in.</T>
                      </span>
                    </span>
                  </label>
                  {mode === "move-other" ? (
                    <div className="mt-2 pl-6">
                      <select
                        aria-label={gt`Target workspace`}
                        value={selectedOtherId}
                        onChange={(event) => setSelectedOtherId(event.target.value)}
                        data-testid="delete-workspace-target-select"
                        className="h-8 w-full rounded-md border border-border bg-background px-2 text-xs text-foreground"
                      >
                        {(nonDefaultTargets.length > 0 ? nonDefaultTargets : otherConcrete).map(
                          (candidate) => (
                            <option key={candidate.id} value={candidate.id}>
                              {candidate.name}
                            </option>
                          ),
                        )}
                      </select>
                    </div>
                  ) : null}
                </div>
              ) : null}
              <label
                className={cn(
                  "flex cursor-pointer items-start gap-2.5 rounded-lg border px-3 py-2 text-sm transition-colors",
                  mode === "settle"
                    ? "border-primary bg-primary/5"
                    : "border-border hover:bg-muted/40",
                )}
              >
                <input
                  type="radio"
                  name="deleteUnsettledAction"
                  checked={mode === "settle"}
                  onChange={() => setMode("settle")}
                  data-testid="delete-workspace-settle"
                  className="mt-0.5"
                />
                <span className="min-w-0 flex-1">
                  <span className="block font-medium text-foreground">
                    <T>Settle everything</T>
                  </span>
                  <span className="block text-xs text-muted-foreground">
                    <T>
                      Settles them for this workspace and only settles globally if no other
                      workspace has them active.
                    </T>
                  </span>
                </span>
              </label>
            </div>
          </DialogPanel>
          <DialogFooter>
            <Button
              type="button"
              size="sm"
              variant="ghost"
              disabled={submitting}
              onClick={() => onOpenChange(false)}
            >
              <T>Cancel</T>
            </Button>
            <Button
              type="submit"
              size="sm"
              variant="destructive"
              disabled={submitting}
              data-testid="delete-workspace-confirm"
            >
              <T>Delete workspace</T>
            </Button>
          </DialogFooter>
        </form>
      </DialogPopup>
    </Dialog>
  );
}

function ClientDeviceIcon({ deviceType }: { readonly deviceType: AuthClientMetadataDeviceType }) {
  switch (deviceType) {
    case "mobile":
      return <SmartphoneIcon className="size-4 shrink-0 text-muted-foreground" aria-hidden />;
    case "tablet":
      return <TabletIcon className="size-4 shrink-0 text-muted-foreground" aria-hidden />;
    case "desktop":
      return <MonitorIcon className="size-4 shrink-0 text-muted-foreground" aria-hidden />;
    case "bot":
      return <BotIcon className="size-4 shrink-0 text-muted-foreground" aria-hidden />;
    case "unknown":
      return <GlobeIcon className="size-4 shrink-0 text-muted-foreground" aria-hidden />;
  }
}

export function WorkspaceProfilesSettingsSection() {
  const gt = useGT();
  const m = useMessages();
  const {
    environmentId,
    workspaces,
    defaultWorkspaceId,
    activeWorkspace,
    selectWorkspace,
    createWorkspace,
    renameWorkspace,
    deleteWorkspace,
    setDefaultWorkspace,
    countUnsettledThreads,
  } = useWorkspaceProfiles();
  const { environments } = useEnvironments();
  const connectedEnvironments = environments.filter(
    (env) => env.connection.phase === "connected" && env.serverConfig !== undefined,
  );
  const accessReadableIds = useEnvironmentsWithScope(connectedEnvironments, AuthAccessReadScope);
  const accessWritableIds = useEnvironmentsWithScope(connectedEnvironments, AuthAccessWriteScope);
  const accessReadableKey = connectedEnvironments
    .filter((env) => accessReadableIds.has(env.environmentId))
    .map((env) => env.environmentId)
    .join("\n");
  const { snapshots: authAccessSnapshots, loading: authAccessLoading } = useAtomValue(
    authEnvironment.accessSnapshots(accessReadableKey),
  );
  const setClientSessionWorkspace = useAtomCommand(authEnvironment.setClientSessionWorkspace, {
    reportFailure: false,
  });
  const setConnectDeviceWorkspace = useAtomCommand(authEnvironment.setConnectDeviceWorkspace, {
    reportFailure: false,
  });
  const clientTargets = buildClientWorkspaceAssignmentTargets(
    connectedEnvironments.map((env) => ({
      environmentId: env.environmentId,
      environmentLabel: env.label,
      defaultWorkspaceId: env.serverConfig?.settings.defaultWorkspaceId ?? defaultWorkspaceId,
      writable: accessWritableIds.has(env.environmentId),
      access: authAccessSnapshots.get(env.environmentId) ?? null,
    })),
    m,
  );
  const [createOpen, setCreateOpen] = useState(false);
  const [renamingWorkspace, setRenamingWorkspace] = useState<T3WorkspaceProfile | null>(null);
  const [deletingWorkspace, setDeletingWorkspace] = useState<{
    readonly workspace: T3WorkspaceProfile;
    readonly unsettledCount: number;
  } | null>(null);
  const [updatingClientKey, setUpdatingClientKey] = useState<string | null>(null);

  const concreteWorkspaces = getConcreteWorkspaceProfiles(workspaces);
  const disabled = environmentId === null;

  const handleSetClientWorkspace = async (
    target: ClientWorkspaceAssignmentTarget,
    workspaceProfileId: T3WorkspaceProfileId | null,
  ) => {
    if (!target.writable) return;
    setUpdatingClientKey(target.key);
    const result =
      target.mutation.kind === "connectDevice"
        ? await setConnectDeviceWorkspace({
            environmentId: target.environmentId,
            input: {
              proofKeyThumbprint: target.mutation.proofKeyThumbprint,
              workspaceProfileId,
            },
          })
        : await setClientSessionWorkspace({
            environmentId: target.environmentId,
            input: {
              sessionId: target.mutation.sessionId,
              workspaceProfileId,
            },
          });
    if (result._tag === "Failure" && !isAtomCommandInterrupted(result)) {
      const error = squashAtomCommandFailure(result);
      toastManager.add(
        stackedThreadToast({
          type: "error",
          title: gt`Could not update client workspace`,
          description:
            error instanceof Error
              ? (thrownErrorMessage(error, m) ?? error.message)
              : gt`Failed to update client workspace.`,
        }),
      );
    }
    setUpdatingClientKey(null);
  };

  const handleDeleteClick = (workspace: T3WorkspaceProfile) => {
    const unsettledCount = countUnsettledThreads(workspace.id);
    if (unsettledCount > 0) {
      setDeletingWorkspace({ workspace, unsettledCount });
      return;
    }
    void deleteWorkspace({ workspaceId: workspace.id });
  };

  return (
    <div className="space-y-4" data-testid="workspace-profiles-settings">
      <div className="flex items-center justify-between gap-2">
        <p className="text-xs text-muted-foreground">
          <T>
            Switch workspaces, manage profiles, and assign a default workspace to each connected
            client.
          </T>
        </p>
        <Button
          size="sm"
          variant="outline"
          disabled={disabled}
          onClick={() => setCreateOpen(true)}
          data-testid="workspace-profiles-add-button"
        >
          <PlusIcon className="size-3.5" aria-hidden />
          <T>Create workspace</T>
        </Button>
      </div>

      <div className="divide-y divide-border rounded-lg border border-border">
        {workspaces.map((workspace) => {
          const isActive = workspace.id === activeWorkspace.id;
          const isDefault = workspace.id === defaultWorkspaceId;
          const isBuiltIn = isEverythingWorkspaceId(workspace.id);
          const canDeleteThis = canDeleteWorkspaceProfile({
            workspaceId: workspace.id,
            workspaces,
            defaultWorkspaceIds: [defaultWorkspaceId],
          });
          return (
            <div
              key={workspace.id}
              data-testid={`workspace-profile-row-${workspace.id}`}
              className="flex flex-wrap items-center justify-between gap-2 px-3 py-2.5"
            >
              <div className="flex min-w-0 items-center gap-2">
                <LayoutGridIcon className="size-4 shrink-0 text-muted-foreground" aria-hidden />
                <span className="truncate text-sm font-medium text-foreground">
                  {workspace.name}
                </span>
                {isBuiltIn ? (
                  <span className="rounded bg-muted px-1.5 py-0.5 text-2xs font-medium text-muted-foreground">
                    <T>Built-in</T>
                  </span>
                ) : null}
                {isActive ? (
                  <span className="rounded bg-primary/12 px-1.5 py-0.5 text-2xs font-medium text-primary">
                    <T>Active</T>
                  </span>
                ) : null}
                {isDefault ? (
                  <span className="rounded bg-muted px-1.5 py-0.5 text-2xs font-medium text-muted-foreground">
                    <T>Fallback default</T>
                  </span>
                ) : null}
              </div>

              <div className="flex items-center gap-1.5">
                {!isActive ? (
                  <Button
                    size="xs"
                    variant="outline"
                    disabled={disabled}
                    onClick={() => void selectWorkspace(workspace.id)}
                    data-testid={`workspace-profile-switch-${workspace.id}`}
                  >
                    <CheckIcon className="size-3" aria-hidden />
                    <T>Switch</T>
                  </Button>
                ) : null}
                {!isDefault ? (
                  <Button
                    size="xs"
                    variant="ghost"
                    disabled={disabled}
                    onClick={() => void setDefaultWorkspace({ workspaceId: workspace.id })}
                    data-testid={`workspace-profile-set-default-${workspace.id}`}
                  >
                    <StarIcon className="size-3" aria-hidden />
                    <T>Set fallback</T>
                  </Button>
                ) : null}
                {!isBuiltIn ? (
                  <>
                    <Button
                      size="xs"
                      variant="ghost"
                      disabled={disabled}
                      aria-label={gt`Rename ${{ name: workspace.name }}`}
                      onClick={() => setRenamingWorkspace(workspace)}
                      data-testid={`workspace-profile-rename-${workspace.id}`}
                    >
                      <PencilIcon className="size-3.5" aria-hidden />
                    </Button>
                    <Button
                      size="xs"
                      variant="ghost"
                      disabled={disabled || !canDeleteThis}
                      aria-label={gt`Delete ${{ name: workspace.name }}`}
                      onClick={() => handleDeleteClick(workspace)}
                      data-testid={`workspace-profile-delete-${workspace.id}`}
                    >
                      <Trash2Icon className="size-3.5" aria-hidden />
                    </Button>
                  </>
                ) : null}
              </div>
            </div>
          );
        })}
      </div>

      {accessReadableIds.size > 0 ? (
        <div className="space-y-2" data-testid="workspace-client-defaults">
          <div className="space-y-0.5">
            <h4 className="text-xs font-medium text-foreground">
              <T>Client default workspaces</T>
            </h4>
            <p className="text-xs text-muted-foreground">
              <T>
                Choose which workspace each connected client opens by default. Unassigned clients
                use the fallback default.
              </T>
            </p>
          </div>
          <div className="divide-y divide-border rounded-lg border border-border">
            {authAccessLoading && clientTargets.length === 0 ? (
              <p className="px-3 py-2.5 text-xs text-muted-foreground">
                <T>Loading connected clients…</T>
              </p>
            ) : clientTargets.length === 0 ? (
              <p className="px-3 py-2.5 text-xs text-muted-foreground">
                <T>No connected clients found.</T>
              </p>
            ) : (
              clientTargets.map((target) => {
                const subtitle = [
                  connectedEnvironments.length > 1 ? target.environmentLabel : null,
                  ...target.metadataParts,
                ]
                  .filter(Boolean)
                  .join(" · ");
                return (
                  <div
                    key={target.key}
                    data-testid={`workspace-client-default-row-${target.key}`}
                    className="flex flex-wrap items-center justify-between gap-2 px-3 py-2.5"
                  >
                    <div
                      data-broadcast-private
                      className="flex min-w-0 flex-1 items-center gap-2.5"
                    >
                      <ClientDeviceIcon deviceType={target.deviceType} />
                      <div className="min-w-0 flex-1">
                        <div className="flex min-w-0 items-center gap-1.5">
                          <span className="truncate text-sm font-medium text-foreground">
                            {target.label}
                          </span>
                          {target.isCurrent ? (
                            <span className="text-3xs shrink-0 rounded-md border border-border/50 bg-muted/50 px-1 py-0.5 text-muted-foreground/80">
                              <T>This device</T>
                            </span>
                          ) : null}
                        </div>
                        {subtitle ? (
                          <p className="truncate text-xs text-muted-foreground">{subtitle}</p>
                        ) : null}
                      </div>
                    </div>
                    <DeviceWorkspaceSelect
                      workspaces={workspaces}
                      defaultWorkspaceId={target.environmentDefaultWorkspaceId}
                      value={target.workspaceProfileId}
                      disabled={!target.writable || updatingClientKey === target.key}
                      ariaLabel={gt`Default workspace for ${{ client: target.label }}`}
                      testId={`workspace-client-default-select-${target.key}`}
                      onChange={(nextWorkspaceId) =>
                        void handleSetClientWorkspace(target, nextWorkspaceId)
                      }
                    />
                  </div>
                );
              })
            )}
          </div>
        </div>
      ) : null}

      <CreateWorkspaceDialog
        open={createOpen}
        onOpenChange={setCreateOpen}
        existingWorkspaces={workspaces}
        onCreate={async (input) => {
          const created = await createWorkspace(input);
          if (created) {
            await selectWorkspace(created.id);
            return true;
          }
          return false;
        }}
      />

      <RenameWorkspaceDialog
        key={renamingWorkspace?.id ?? "none"}
        workspace={renamingWorkspace}
        existingWorkspaces={workspaces}
        onOpenChange={(open) => {
          if (!open) setRenamingWorkspace(null);
        }}
        onRename={(workspaceId, name) => renameWorkspace({ workspaceId, name })}
      />

      <DeleteWorkspaceDialog
        key={deletingWorkspace?.workspace.id ?? "none"}
        workspace={deletingWorkspace?.workspace ?? null}
        unsettledCount={deletingWorkspace?.unsettledCount ?? 0}
        concreteWorkspaces={concreteWorkspaces}
        defaultWorkspaceId={defaultWorkspaceId}
        onOpenChange={(open) => {
          if (!open) setDeletingWorkspace(null);
        }}
        onConfirmDelete={(workspaceId, unsettledThreadsAction) =>
          deleteWorkspace({ workspaceId, unsettledThreadsAction })
        }
      />
    </div>
  );
}
