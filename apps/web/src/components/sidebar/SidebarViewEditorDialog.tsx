import type { ProjectIconOverride } from "@t3tools/contracts/project";
import {
  DEFAULT_THREAD_VIEW_ID,
  THREAD_VIEW_NAME_MAX_LENGTH,
  type ThreadView,
  type ThreadViewGroupMode,
  type ThreadViewMode,
  type ThreadViewPinMode,
  type ThreadViewPinnedBehavior,
  type ThreadViewWorkingVisibility,
} from "@t3tools/contracts/threadViews";
import {
  createThreadViewId,
  sanitizeThreadViewName,
  threadViewNameError,
} from "@t3tools/client-runtime/state/thread-list";
import { T, useGT } from "gt-react";
import { InboxIcon, LayersIcon, Trash2Icon } from "lucide-react";
import { useState } from "react";

import type { SidebarProjectSnapshot } from "~/sidebarProjectGrouping";
import { ThreadGroupIcon } from "../ProjectFavicon";
import {
  initialProjectIconDraft,
  ProjectIconPicker,
  projectIconFromDraft,
} from "../settings/ProjectIconPickerDialog";
import { Button } from "../ui/button";
import { CheckboxMark } from "../ui/checkbox";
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
import { Switch } from "../ui/switch";
import { cn } from "~/lib/utils";

export interface SidebarViewEditorDialogProps {
  readonly open: boolean;
  readonly onOpenChange: (open: boolean) => void;
  readonly editingView: ThreadView | null;
  readonly existingViews: ReadonlyArray<ThreadView>;
  readonly projectGroups: ReadonlyArray<SidebarProjectSnapshot>;
  readonly showProjectEnvironments: boolean;
  readonly environmentLabelById: ReadonlyMap<string, string>;
  readonly onSave: (view: ThreadView) => void;
  readonly onDelete?: (viewId: string) => void;
}

function projectGroupCanonicalKeys(group: SidebarProjectSnapshot): ReadonlyArray<string> {
  return group.memberProjectRefs.map((ref) => `${ref.environmentId}:${ref.projectId}`);
}

export function SidebarViewEditorDialog(props: SidebarViewEditorDialogProps) {
  const {
    open,
    onOpenChange,
    editingView,
    existingViews,
    projectGroups,
    showProjectEnvironments,
    environmentLabelById,
    onSave,
    onDelete,
  } = props;
  const gt = useGT();
  const isEditing = editingView !== null;

  const [name, setName] = useState(editingView?.name ?? "");
  const [icon, setIcon] = useState<ProjectIconOverride | null | undefined>(editingView?.icon);
  const [iconDraft, setIconDraft] = useState(() =>
    initialProjectIconDraft(editingView?.icon, editingView?.name || "View"),
  );
  const [mode, setMode] = useState<ThreadViewMode>(editingView?.mode ?? "standard");
  const [selectedProjectKeys, setSelectedProjectKeys] = useState<ReadonlySet<string>>(
    () => new Set(editingView?.projectKeys ?? []),
  );
  const [workingVisibility, setWorkingVisibility] = useState<ThreadViewWorkingVisibility>(
    editingView?.workingVisibility ?? "inherit",
  );
  const [pinnedBehavior, setPinnedBehavior] = useState<ThreadViewPinnedBehavior>(
    editingView?.pinnedBehavior ?? "top",
  );
  const [pinMode, setPinMode] = useState<ThreadViewPinMode>(editingView?.pinMode ?? "separate");
  const [groupMode, setGroupMode] = useState<ThreadViewGroupMode>(
    editingView?.groupMode ?? "separate",
  );
  const [submitted, setSubmitted] = useState(false);

  const nameError = threadViewNameError(name, existingViews, editingView?.id ?? null);
  const canDelete = isEditing && editingView.id !== DEFAULT_THREAD_VIEW_ID && onDelete != null;

  const toggleProjectGroup = (group: SidebarProjectSnapshot) => {
    const keys = projectGroupCanonicalKeys(group);
    setSelectedProjectKeys((current) => {
      const next = new Set(current);
      const allSelected = keys.every((key) => next.has(key));
      for (const key of keys) {
        if (allSelected) next.delete(key);
        else next.add(key);
      }
      return next;
    });
  };

  const handleSubmit = (event: React.FormEvent) => {
    event.preventDefault();
    setSubmitted(true);
    if (nameError !== null || icon === null) return;
    const sanitizedName = sanitizeThreadViewName(name);
    const id = editingView?.id ?? createThreadViewId(sanitizedName, existingViews);
    onSave({
      id,
      name: sanitizedName,
      ...(icon ? { icon } : {}),
      mode,
      projectKeys: [...selectedProjectKeys],
      hiddenThreadKeys: editingView?.hiddenThreadKeys ?? [],
      pinMode,
      pinnedThreadKeys: editingView?.pinnedThreadKeys ?? [],
      unpinnedThreadKeys: editingView?.unpinnedThreadKeys ?? [],
      groupMode,
      threadGroups: editingView?.threadGroups ?? [],
      ungroupedThreadKeys: editingView?.ungroupedThreadKeys ?? [],
      mailboxSnoozes: editingView?.mailboxSnoozes ?? [],
      workingVisibility:
        mode === "mailbox" && workingVisibility === "inline" ? "shelf" : workingVisibility,
      pinnedBehavior,
    });
    onOpenChange(false);
  };

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogPopup className="max-w-md">
        <form className="flex min-h-0 flex-col" onSubmit={handleSubmit}>
          <DialogHeader>
            <DialogTitle>{isEditing ? gt`Edit view` : gt`New view`}</DialogTitle>
            <DialogDescription>
              <T>Organize threads with custom project filters, mailbox triage, and shelf rules.</T>
            </DialogDescription>
          </DialogHeader>
          <DialogPanel>
            <div className="flex flex-col gap-4">
              <div className="flex flex-col gap-1.5">
                <label
                  htmlFor="thread-view-name-input"
                  className="text-xs font-medium text-foreground"
                >
                  <T>Name</T>
                </label>
                <Input
                  id="thread-view-name-input"
                  autoFocus
                  maxLength={THREAD_VIEW_NAME_MAX_LENGTH}
                  placeholder={gt`e.g. Inbox, Reviews, Backend`}
                  value={name}
                  onChange={(event) => setName(event.currentTarget.value)}
                  aria-invalid={submitted && nameError !== null}
                />
                {submitted && nameError !== null ? (
                  <p className="text-xs text-destructive">{nameError}</p>
                ) : null}
              </div>

              <div className="flex items-start justify-between gap-3 rounded-lg border border-border/70 bg-muted/30 px-3 py-2.5">
                <div className="flex flex-col gap-0.5">
                  <span className="text-xs font-medium text-foreground">
                    <T>Mailbox mode</T>
                  </span>
                  <span className="text-2xs text-muted-foreground">
                    <T>
                      Queue threads waiting on you, auto-advance on send, and collapse read threads
                      into Not Settled.
                    </T>
                  </span>
                </div>
                <Switch
                  aria-label={gt`Mailbox mode`}
                  checked={mode === "mailbox"}
                  onCheckedChange={(checked) => {
                    const nextMode: ThreadViewMode = checked ? "mailbox" : "standard";
                    setMode(nextMode);
                    if (nextMode === "mailbox" && !isEditing && pinnedBehavior === "top") {
                      setPinnedBehavior("follow-working");
                    }
                  }}
                />
              </div>

              <div className="flex flex-col gap-1.5">
                <div className="flex items-center justify-between">
                  <span className="text-xs font-medium text-foreground">
                    <T>Projects</T>
                  </span>
                  {selectedProjectKeys.size > 0 ? (
                    <button
                      type="button"
                      onClick={() => setSelectedProjectKeys(new Set())}
                      className="cursor-pointer text-2xs text-muted-foreground hover:text-foreground"
                    >
                      <T>All projects</T>
                    </button>
                  ) : (
                    <span className="text-2xs text-muted-foreground">
                      <T>All projects (default)</T>
                    </span>
                  )}
                </div>
                {projectGroups.length === 0 ? (
                  <p className="text-2xs text-muted-foreground">
                    <T>No projects available yet.</T>
                  </p>
                ) : (
                  <div className="max-h-36 overflow-y-auto rounded-lg border border-border/70 p-1">
                    {projectGroups.map((group) => {
                      const keys = projectGroupCanonicalKeys(group);
                      const checked =
                        keys.length > 0 && keys.every((key) => selectedProjectKeys.has(key));
                      const envLabel = showProjectEnvironments
                        ? environmentLabelById.get(group.environmentId)
                        : null;
                      return (
                        <button
                          key={group.projectKey}
                          type="button"
                          onClick={() => toggleProjectGroup(group)}
                          className="flex w-full cursor-pointer items-center gap-2 rounded-md px-2 py-1.5 text-left text-xs hover:bg-accent/60"
                        >
                          <CheckboxMark checked={checked} />
                          <span className="min-w-0 flex-1 truncate text-foreground">
                            {group.displayName}
                          </span>
                          {envLabel ? (
                            <span className="shrink-0 text-2xs text-muted-foreground">
                              {envLabel}
                            </span>
                          ) : null}
                        </button>
                      );
                    })}
                  </div>
                )}
                <p className="text-2xs text-muted-foreground">
                  <T>Leave unselected to include new threads from all projects automatically.</T>
                </p>
              </div>

              <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
                <div className="flex flex-col gap-1">
                  <label
                    htmlFor="thread-view-pin-mode-select"
                    className="text-xs font-medium text-foreground"
                  >
                    <T>Pins</T>
                  </label>
                  <select
                    id="thread-view-pin-mode-select"
                    value={pinMode}
                    onChange={(event) => setPinMode(event.currentTarget.value as ThreadViewPinMode)}
                    className={cn(
                      "h-8 rounded-md border border-input bg-background px-2 text-xs text-foreground outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring",
                    )}
                  >
                    <option value="separate">{gt`Separate`}</option>
                    <option value="inherit">{gt`Inherit from default`}</option>
                    <option value="same_as_default">{gt`Same as default`}</option>
                    <option value="disabled">{gt`Disabled`}</option>
                  </select>
                </div>

                <div className="flex flex-col gap-1">
                  <label
                    htmlFor="thread-view-group-mode-select"
                    className="text-xs font-medium text-foreground"
                  >
                    <T>Groups</T>
                  </label>
                  <select
                    id="thread-view-group-mode-select"
                    value={groupMode}
                    onChange={(event) =>
                      setGroupMode(event.currentTarget.value as ThreadViewGroupMode)
                    }
                    className={cn(
                      "h-8 rounded-md border border-input bg-background px-2 text-xs text-foreground outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring",
                    )}
                  >
                    <option value="separate">{gt`Separate`}</option>
                    <option value="inherit">{gt`Inherit from default`}</option>
                    <option value="same_as_default">{gt`Same as default`}</option>
                    <option value="disabled">{gt`Disabled`}</option>
                  </select>
                </div>

                <div className="flex flex-col gap-1">
                  <label
                    htmlFor="thread-view-working-select"
                    className="text-xs font-medium text-foreground"
                  >
                    <T>Working threads</T>
                  </label>
                  <select
                    id="thread-view-working-select"
                    value={
                      mode === "mailbox" && workingVisibility === "inline"
                        ? "shelf"
                        : workingVisibility
                    }
                    onChange={(event) =>
                      setWorkingVisibility(event.currentTarget.value as ThreadViewWorkingVisibility)
                    }
                    className={cn(
                      "h-8 rounded-md border border-input bg-background px-2 text-xs text-foreground outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring",
                    )}
                  >
                    <option value="inherit">{gt`Inherit setting`}</option>
                    <option value="shelf">{gt`Working shelf`}</option>
                    {mode !== "mailbox" ? <option value="inline">{gt`Inline`}</option> : null}
                    <option value="hidden">{gt`Hidden`}</option>
                  </select>
                </div>

                <div className="flex flex-col gap-1">
                  <label
                    htmlFor="thread-view-pinned-select"
                    className={cn(
                      "text-xs font-medium text-foreground",
                      pinMode === "disabled" && "opacity-50",
                    )}
                  >
                    <T>Pinned threads</T>
                  </label>
                  <select
                    id="thread-view-pinned-select"
                    value={pinnedBehavior}
                    disabled={pinMode === "disabled"}
                    onChange={(event) =>
                      setPinnedBehavior(event.currentTarget.value as ThreadViewPinnedBehavior)
                    }
                    className={cn(
                      "h-8 rounded-md border border-input bg-background px-2 text-xs text-foreground outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring disabled:cursor-not-allowed disabled:opacity-50",
                    )}
                  >
                    <option value="top">{gt`Always at top`}</option>
                    <option value="follow-working">{gt`Drop to Working`}</option>
                    <option value="ignore">{gt`Ignore pins`}</option>
                  </select>
                </div>
              </div>

              <div className="rounded-lg border border-border/70 p-3">
                <ProjectIconPicker
                  draft={iconDraft}
                  savedIcon={icon?.kind === "lucide" ? icon.name : null}
                  onDraftChange={(next) => {
                    setIconDraft(next);
                    setIcon(projectIconFromDraft(next));
                  }}
                  preview={
                    <div className="space-y-1.5">
                      <div className="flex h-6 items-center justify-between">
                        <span className="text-xs font-medium text-foreground">
                          <T>Icon & color</T>
                        </span>
                        {icon !== undefined ? (
                          <Button
                            type="button"
                            size="xs"
                            variant="ghost-destructive"
                            onClick={() => {
                              setIcon(undefined);
                              setIconDraft(initialProjectIconDraft(undefined, name || "View"));
                            }}
                          >
                            <T>Reset to default</T>
                          </Button>
                        ) : null}
                      </div>
                      <div
                        aria-hidden
                        className="flex h-8 items-center gap-2 rounded-md border border-border/60 bg-muted/20 px-2 text-xs font-medium text-foreground"
                      >
                        {icon ? (
                          <ThreadGroupIcon icon={icon} className="size-4 shrink-0" />
                        ) : mode === "mailbox" ? (
                          <InboxIcon className="size-4 shrink-0 text-primary" />
                        ) : (
                          <LayersIcon className="size-4 shrink-0 text-muted-foreground" />
                        )}
                        <span className="min-w-0 flex-1 truncate">
                          {name.trim() || gt`Untitled view`}
                        </span>
                      </div>
                    </div>
                  }
                />
              </div>
            </div>
          </DialogPanel>
          <DialogFooter className="sm:justify-between">
            <div>
              {canDelete ? (
                <Button
                  type="button"
                  size="sm"
                  variant="destructive-outline"
                  onClick={() => {
                    onDelete(editingView.id);
                    onOpenChange(false);
                  }}
                >
                  <Trash2Icon className="size-3.5" />
                  <T>Delete</T>
                </Button>
              ) : null}
            </div>
            <div className="flex items-center gap-2">
              <Button type="button" size="sm" variant="outline" onClick={() => onOpenChange(false)}>
                <T>Cancel</T>
              </Button>
              <Button type="submit" size="sm" disabled={icon === null}>
                {isEditing ? gt`Save view` : gt`Create view`}
              </Button>
            </div>
          </DialogFooter>
        </form>
      </DialogPopup>
    </Dialog>
  );
}
