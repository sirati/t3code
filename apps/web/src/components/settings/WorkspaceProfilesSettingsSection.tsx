import {
  WORKSPACE_PROFILE_NAME_MAX_LENGTH,
  sanitizeWorkspaceProfileName,
  type T3WorkspaceProfile,
  type T3WorkspaceProfileId,
} from "@t3tools/contracts";
import { T, useGT } from "gt-react";
import {
  CheckIcon,
  LayoutGridIcon,
  PencilIcon,
  PlusIcon,
  StarIcon,
  Trash2Icon,
} from "lucide-react";
import { useState } from "react";

import { useWorkspaceProfiles } from "../../hooks/useWorkspaceProfiles";
import { cn } from "../../lib/utils";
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

export function WorkspaceProfilesSettingsSection() {
  const gt = useGT();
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
  } = useWorkspaceProfiles();
  const [createOpen, setCreateOpen] = useState(false);
  const [renamingWorkspace, setRenamingWorkspace] = useState<T3WorkspaceProfile | null>(null);

  const canDelete = workspaces.length > 1;
  const disabled = environmentId === null;

  return (
    <div className="space-y-3" data-testid="workspace-profiles-settings">
      <div className="flex items-center justify-between gap-2">
        <p className="text-xs text-muted-foreground">
          <T>
            Switch workspaces or choose which default workspace standard clients see on this
            environment.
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
                {isActive ? (
                  <span className="rounded bg-primary/12 px-1.5 py-0.5 text-2xs font-medium text-primary">
                    <T>Active</T>
                  </span>
                ) : null}
                {isDefault ? (
                  <span className="rounded bg-muted px-1.5 py-0.5 text-2xs font-medium text-muted-foreground">
                    <T>Default workspace</T>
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
                    <T>Set default</T>
                  </Button>
                ) : null}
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
                  disabled={disabled || !canDelete}
                  aria-label={gt`Delete ${{ name: workspace.name }}`}
                  onClick={() => void deleteWorkspace({ workspaceId: workspace.id })}
                  data-testid={`workspace-profile-delete-${workspace.id}`}
                >
                  <Trash2Icon className="size-3.5" aria-hidden />
                </Button>
              </div>
            </div>
          );
        })}
      </div>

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
    </div>
  );
}
