import { DEFAULT_THREAD_VIEW_ID, type ThreadView } from "@t3tools/contracts/threadViews";
import { T, useGT } from "gt-react";
import {
  CheckIcon,
  ChevronDownIcon,
  InboxIcon,
  LayersIcon,
  PencilIcon,
  PlusIcon,
} from "lucide-react";
import { useState } from "react";

import type { SidebarProjectSnapshot } from "~/sidebarProjectGrouping";
import { cn } from "~/lib/utils";
import {
  Menu,
  MenuGroup,
  MenuGroupLabel,
  MenuItem,
  MenuPopup,
  MenuSeparator,
  MenuTrigger,
} from "../ui/menu";
import { SidebarViewEditorDialog } from "./SidebarViewEditorDialog";

export interface SidebarViewSwitcherProps {
  readonly views: ReadonlyArray<ThreadView>;
  readonly activeView: ThreadView;
  readonly projectGroups: ReadonlyArray<SidebarProjectSnapshot>;
  readonly showProjectEnvironments: boolean;
  readonly environmentLabelById: ReadonlyMap<string, string>;
  readonly onSelectView: (viewId: string) => void;
  readonly onSaveView: (view: ThreadView) => void;
  readonly onDeleteView: (viewId: string) => void;
}

export function SidebarViewSwitcher(props: SidebarViewSwitcherProps) {
  const {
    views,
    activeView,
    projectGroups,
    showProjectEnvironments,
    environmentLabelById,
    onSelectView,
    onSaveView,
    onDeleteView,
  } = props;
  const gt = useGT();
  const [editorState, setEditorState] = useState<{
    readonly open: boolean;
    readonly editingView: ThreadView | null;
    readonly key: number;
  }>({ open: false, editingView: null, key: 0 });

  const openCreateDialog = () =>
    setEditorState((current) => ({ open: true, editingView: null, key: current.key + 1 }));
  const openEditDialog = (view: ThreadView) =>
    setEditorState((current) => ({ open: true, editingView: view, key: current.key + 1 }));

  const isCustomActive = activeView.id !== DEFAULT_THREAD_VIEW_ID;

  return (
    <div className="mb-1 flex items-center gap-1" data-testid="sidebar-view-switcher">
      <Menu>
        <MenuTrigger
          render={
            <button
              type="button"
              aria-label={gt`Switch thread view`}
              data-testid="sidebar-view-switcher-trigger"
              className={cn(
                "flex h-7 min-w-0 flex-1 cursor-pointer items-center gap-1.5 rounded-md px-2 text-xs font-medium transition-colors",
                "text-sidebar-muted-foreground hover:bg-sidebar-row-hover hover:text-sidebar-foreground",
                isCustomActive && "bg-sidebar-row-hover/60 text-sidebar-foreground",
              )}
            />
          }
        >
          {activeView.mode === "mailbox" ? (
            <InboxIcon className="size-3.5 shrink-0 text-primary" aria-hidden />
          ) : (
            <LayersIcon className="size-3.5 shrink-0 text-(--sidebar-icon-color)" aria-hidden />
          )}
          <span className="min-w-0 flex-1 truncate text-left">{activeView.name}</span>
          {activeView.mode === "mailbox" ? (
            <span className="shrink-0 rounded bg-primary/12 px-1 py-0.5 text-3xs font-medium leading-none text-primary">
              <T>Mailbox</T>
            </span>
          ) : null}
          <ChevronDownIcon className="size-3 shrink-0 opacity-65" aria-hidden />
        </MenuTrigger>
        <MenuPopup align="start" side="bottom" className="min-w-52">
          <MenuGroup>
            <MenuGroupLabel>{gt`Views`}</MenuGroupLabel>
            {views.map((view) => {
              const selected = view.id === activeView.id;
              return (
                <MenuItem
                  key={view.id}
                  onClick={() => onSelectView(view.id)}
                  data-testid={`sidebar-view-option-${view.id}`}
                >
                  {view.mode === "mailbox" ? (
                    <InboxIcon className="size-3.5 shrink-0 text-primary" aria-hidden />
                  ) : (
                    <LayersIcon className="size-3.5 shrink-0 text-muted-foreground" aria-hidden />
                  )}
                  <span className="min-w-0 flex-1 truncate">{view.name}</span>
                  {view.projectKeys.length > 0 ? (
                    <span className="shrink-0 text-2xs text-muted-foreground tabular-nums">
                      {view.projectKeys.length}
                    </span>
                  ) : null}
                  {selected ? (
                    <CheckIcon className="size-3.5 shrink-0 text-primary" aria-hidden />
                  ) : null}
                </MenuItem>
              );
            })}
          </MenuGroup>
          <MenuSeparator />
          {isCustomActive ? (
            <MenuItem onClick={() => openEditDialog(activeView)}>
              <PencilIcon className="size-3.5 shrink-0 text-muted-foreground" aria-hidden />
              <span>{gt`Edit "${{ name: activeView.name }}"…`}</span>
            </MenuItem>
          ) : null}
          <MenuItem onClick={openCreateDialog} data-testid="sidebar-view-create-button">
            <PlusIcon className="size-3.5 shrink-0 text-muted-foreground" aria-hidden />
            <span>{gt`New view…`}</span>
          </MenuItem>
        </MenuPopup>
      </Menu>

      {isCustomActive ? (
        <button
          type="button"
          onClick={() => openEditDialog(activeView)}
          aria-label={gt`Edit current view`}
          className="grid size-7 shrink-0 cursor-pointer place-items-center rounded-md text-sidebar-muted-foreground transition-colors hover:bg-sidebar-row-hover hover:text-sidebar-foreground"
        >
          <PencilIcon className="size-3.5" aria-hidden />
        </button>
      ) : null}

      {editorState.open ? (
        <SidebarViewEditorDialog
          key={editorState.key}
          open={editorState.open}
          onOpenChange={(open) => setEditorState((current) => ({ ...current, open }))}
          editingView={editorState.editingView}
          existingViews={views}
          projectGroups={projectGroups}
          showProjectEnvironments={showProjectEnvironments}
          environmentLabelById={environmentLabelById}
          onSave={(saved) => {
            onSaveView(saved);
            onSelectView(saved.id);
          }}
          onDelete={onDeleteView}
        />
      ) : null}
    </div>
  );
}
