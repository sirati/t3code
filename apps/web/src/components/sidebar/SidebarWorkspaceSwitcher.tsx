import {
  getConcreteWorkspaceProfiles,
  isEverythingWorkspaceId,
  type T3WorkspaceProfile,
  type T3WorkspaceProfileId,
} from "@t3tools/contracts";
import { T, useGT } from "gt-react";
import { CheckIcon, ChevronDownIcon, LayoutGridIcon, SettingsIcon } from "lucide-react";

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

export interface SidebarWorkspaceSwitcherProps {
  readonly workspaces: ReadonlyArray<T3WorkspaceProfile>;
  readonly activeWorkspace: T3WorkspaceProfile;
  readonly defaultWorkspaceId: T3WorkspaceProfileId;
  readonly onSelectWorkspace: (workspaceId: T3WorkspaceProfileId) => void;
  readonly onManageWorkspaces: () => void;
}

export function SidebarWorkspaceSwitcher(props: SidebarWorkspaceSwitcherProps) {
  const { workspaces, activeWorkspace, defaultWorkspaceId, onSelectWorkspace, onManageWorkspaces } =
    props;
  const gt = useGT();

  const concreteWorkspaces = getConcreteWorkspaceProfiles(workspaces);
  if (concreteWorkspaces.length <= 1 && !isEverythingWorkspaceId(activeWorkspace.id)) {
    return null;
  }

  return (
    <div className="mb-1 flex items-center gap-1" data-testid="sidebar-workspace-switcher">
      <Menu>
        <MenuTrigger
          render={
            <button
              type="button"
              aria-label={gt`Switch workspace`}
              data-testid="sidebar-workspace-switcher-trigger"
              className={cn(
                "flex h-7 min-w-0 flex-1 cursor-pointer items-center gap-1.5 rounded-md px-2 text-xs font-medium transition-colors",
                "text-sidebar-muted-foreground hover:bg-sidebar-row-hover hover:text-sidebar-foreground",
              )}
            />
          }
        >
          <LayoutGridIcon className="size-3.5 shrink-0 text-(--sidebar-icon-color)" aria-hidden />
          <span className="min-w-0 flex-1 truncate text-left">{activeWorkspace.name}</span>
          {activeWorkspace.id === defaultWorkspaceId ? (
            <span className="shrink-0 rounded bg-muted px-1 py-0.5 text-3xs font-medium leading-none text-muted-foreground">
              <T>Default</T>
            </span>
          ) : null}
          <ChevronDownIcon className="size-3 shrink-0 opacity-65" aria-hidden />
        </MenuTrigger>
        <MenuPopup align="start" side="bottom" className="min-w-52">
          <MenuGroup>
            <MenuGroupLabel>{gt`Workspaces`}</MenuGroupLabel>
            {workspaces.map((workspace) => {
              const selected = workspace.id === activeWorkspace.id;
              const isDefault = workspace.id === defaultWorkspaceId;
              return (
                <MenuItem
                  key={workspace.id}
                  onClick={() => onSelectWorkspace(workspace.id)}
                  data-testid={`sidebar-workspace-option-${workspace.id}`}
                >
                  <LayoutGridIcon className="size-3.5 shrink-0 text-muted-foreground" aria-hidden />
                  <span className="min-w-0 flex-1 truncate">{workspace.name}</span>
                  {isDefault ? (
                    <span className="shrink-0 text-2xs text-muted-foreground">
                      <T>Default</T>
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
          <MenuItem onClick={onManageWorkspaces} data-testid="sidebar-workspace-manage-button">
            <SettingsIcon className="size-3.5 shrink-0 text-muted-foreground" aria-hidden />
            <span>{gt`Manage workspaces…`}</span>
          </MenuItem>
        </MenuPopup>
      </Menu>
    </div>
  );
}
