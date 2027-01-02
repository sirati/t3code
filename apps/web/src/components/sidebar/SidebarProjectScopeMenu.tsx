import { Combobox as ComboboxPrimitive } from "@base-ui/react/combobox";
import { groupIconFallbacks } from "@t3tools/client-runtime/state/project-grouping";
import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import type { EnvironmentMachineKind } from "@t3tools/contracts/environment";
import type { ResolvedKeybindingsConfig } from "@t3tools/contracts/keybindings";
import {
  DEFAULT_THREAD_VIEW,
  DEFAULT_THREAD_VIEW_ID,
  type ThreadView,
} from "@t3tools/contracts/threadViews";
import { part, plural, T, useGT } from "gt-react";
import {
  CheckIcon,
  FolderIcon,
  FolderPlusIcon,
  InboxIcon,
  LayersIcon,
  ListFilterIcon,
  PencilIcon,
  PlusIcon,
  SettingsIcon,
} from "lucide-react";
import {
  type KeyboardEvent as ReactKeyboardEvent,
  type MouseEvent as ReactMouseEvent,
  type ReactNode,
  type RefObject,
  useReducer,
  useRef,
  useState,
} from "react";

import { useOrderWhileOpen } from "~/hooks/useOrderWhileOpen";
import { useProjectPin } from "~/hooks/useProjectGroupUpdate";
import { shortcutLabelForCommand } from "~/keybindings";
import { cn } from "~/lib/utils";
import type { SidebarProjectSnapshot } from "~/sidebarProjectGrouping";
import { textDirection } from "~/textDirection";
import { SidebarEnvironmentFilter } from "./SidebarEnvironmentFilter";
import { ProjectRowActions } from "../ProjectComboboxRow";
import { ProjectEnvironmentBadge, ProjectOfflineLabel } from "../ProjectEnvironmentBadge";
import { ProjectFavicon, ThreadGroupIcon } from "../ProjectFavicon";
import { isProjectPinShortcut, ProjectPinButton } from "../ProjectPinButton";
import { ADD_PROJECT_SCOPE_ITEM_VALUE, reduceSidebarProjectScopeMenuState } from "../Sidebar.logic";
import { useVirtualizedCombobox, VirtualizedComboboxList } from "../VirtualizedComboboxList";
import { Button } from "../ui/button";
import {
  Combobox,
  ComboboxEmpty,
  ComboboxItem,
  ComboboxPopup,
  ComboboxSearchInput,
  ComboboxTrigger,
} from "../ui/combobox";
import { TooltipScrollDismissArea } from "../ui/tooltip";
import { SidebarHeaderIconButton } from "./SidebarThreadHeader";
import { SidebarViewEditorDialog } from "./SidebarViewEditorDialog";

const ALL_PROJECTS_SCOPE_VALUE = "all";
const VIEW_SCOPE_ITEM_PREFIX = "__t3_view__:";
const NEW_VIEW_SCOPE_ITEM_VALUE = "__t3_new_view__";

const DEFAULT_VIEWS_LIST: ReadonlyArray<ThreadView> = [DEFAULT_THREAD_VIEW];
const EMPTY_PROJECT_GROUP_MAP: ReadonlyMap<string, SidebarProjectSnapshot> = new Map();
const EMPTY_VIEW_MAP: ReadonlyMap<string, ThreadView> = new Map();
const EMPTY_STRING_MAP: ReadonlyMap<string, string> = new Map();
const EMPTY_STRING_SET: ReadonlySet<string> = new Set();

function identityKey(value: string) {
  return value;
}

function viewItemKey(viewId: string): string {
  return `${VIEW_SCOPE_ITEM_PREFIX}${viewId}`;
}

function isViewItemKey(key: string): boolean {
  return key.startsWith(VIEW_SCOPE_ITEM_PREFIX);
}

function isViewSectionKey(key: string): boolean {
  return key === NEW_VIEW_SCOPE_ITEM_VALUE || isViewItemKey(key);
}

function isProjectSectionKey(key: string): boolean {
  return key !== ADD_PROJECT_SCOPE_ITEM_VALUE && !isViewSectionKey(key);
}

function ThreadViewIcon(props: { readonly view: ThreadView; readonly className?: string }) {
  if (props.view.icon) {
    return (
      <ThreadGroupIcon icon={props.view.icon} className={cn("size-4 shrink-0", props.className)} />
    );
  }
  if (props.view.mode === "mailbox") {
    return <InboxIcon className={cn("size-4 shrink-0 text-primary", props.className)} />;
  }
  return <LayersIcon className={cn("size-4 shrink-0 text-muted-foreground", props.className)} />;
}

function ProjectScopeRowIcon(props: {
  readonly isSelected: boolean;
  readonly children: ReactNode;
}) {
  return (
    <span className="relative flex shrink-0">
      {props.children}
      {props.isSelected ? (
        <span className="pointer-events-none absolute -right-1 -bottom-1 grid size-3 place-items-center rounded-full bg-primary ring-2 ring-popover">
          <CheckIcon className="size-2 text-primary-foreground" strokeWidth={4} aria-hidden />
        </span>
      ) : null}
    </span>
  );
}

export interface SidebarProjectScopeMenuProps {
  readonly triggerRef: RefObject<HTMLButtonElement | null>;
  readonly environments: readonly { environmentId: EnvironmentId; label: string }[];
  readonly excludedEnvironmentIds: ReadonlySet<EnvironmentId>;
  readonly onChangeEnvironmentFilter: (next: ReadonlySet<EnvironmentId>) => void;
  readonly scopeGroups: readonly SidebarProjectSnapshot[];
  readonly scopedProjectGroups: readonly SidebarProjectSnapshot[];
  readonly projectScopeKeys: readonly string[];
  readonly showProjectEnvironments: boolean;
  readonly primaryEnvironmentId: EnvironmentId | null;
  readonly environmentMachineById: ReadonlyMap<EnvironmentId, EnvironmentMachineKind>;
  readonly environmentLabelById?: ReadonlyMap<string, string>;
  readonly keybindings: ResolvedKeybindingsConfig;
  readonly onSetProjectScopeKeys: (keys: readonly string[]) => void;
  readonly onToggleProjectScopeKey: (key: string) => void;
  readonly onOpenProjectSettings: (projectGroup: SidebarProjectSnapshot) => void;
  readonly onOpenAddProject: () => void;
  readonly views?: ReadonlyArray<ThreadView>;
  readonly activeView?: ThreadView;
  readonly onSelectView?: (viewId: string) => void;
  readonly onSaveView?: (view: ThreadView) => void;
  readonly onDeleteView?: (viewId: string) => void;
}

/**
 * Isolated sidebar view + project scope dropdown. Keeps transient open/search state and virtualized
 * list work out of `Sidebar` so opening or filtering never re-renders thread rows.
 */
export function SidebarProjectScopeMenu({
  triggerRef,
  environments,
  excludedEnvironmentIds,
  onChangeEnvironmentFilter,
  scopeGroups,
  scopedProjectGroups,
  projectScopeKeys,
  showProjectEnvironments,
  primaryEnvironmentId,
  environmentMachineById,
  environmentLabelById = EMPTY_STRING_MAP,
  keybindings,
  onSetProjectScopeKeys,
  onToggleProjectScopeKey,
  onOpenProjectSettings,
  onOpenAddProject,
  views = DEFAULT_VIEWS_LIST,
  activeView = DEFAULT_THREAD_VIEW,
  onSelectView,
  onSaveView,
  onDeleteView,
}: SidebarProjectScopeMenuProps) {
  const gt = useGT();
  const isCustomViewActive = activeView.id !== DEFAULT_THREAD_VIEW_ID;
  const viewHasProjectFilter = isCustomViewActive && activeView.projectKeys.length > 0;
  const selected = environments.filter(
    (environment) => !excludedEnvironmentIds.has(environment.environmentId),
  );
  const filtered = selected.length < environments.length;
  const showEnvironmentFilter = environments.length > 1 || filtered;
  const environmentLabel = !filtered
    ? gt`All environments`
    : selected.length === 0
      ? gt`No environments`
      : selected.length === 1
        ? selected[0]!.label
        : gt`${plural(
            { count: selected.length },
            {
              one: part`${{ count: selected.length }} environments`,
              other: part`${{ count: selected.length }} environments`,
            },
          )}`;

  const projectLabel =
    scopedProjectGroups.length > 0
      ? gt`Projects: ${{ projects: scopedProjectGroups.map((project) => project.displayName).join(", ") }}`
      : gt`Projects`;
  const triggerBaseLabel = isCustomViewActive ? activeView.name : projectLabel;
  const [menuState, dispatchMenu] = useReducer(reduceSidebarProjectScopeMenuState, {
    open: false,
    query: "",
  });
  const [popupMounted, setPopupMounted] = useState(false);
  const [editorState, setEditorState] = useState<{ open: boolean; view: ThreadView | null }>({
    open: false,
    view: null,
  });
  const hasPopupContent = menuState.open || popupMounted;
  const baseFilter = ComboboxPrimitive.useFilter();
  const { canPinProjectGroup, toggleProjectGroupPin } = useProjectPin();
  const combobox = useVirtualizedCombobox();
  // Safari may click after Ctrl+click opens settings; suppress that selection until the picker reopens.
  const suppressNextScopeChangeRef = useRef(false);

  // Keeping string keys available while closed lets Base UI track selectedIndex before open
  // without allocating row maps or search sets.
  const baseKeys: readonly string[] = [
    ADD_PROJECT_SCOPE_ITEM_VALUE,
    ...views.map((view) => viewItemKey(view.id)),
    NEW_VIEW_SCOPE_ITEM_VALUE,
    ALL_PROJECTS_SCOPE_VALUE,
    ...scopeGroups.map((project) => project.projectKey),
  ];
  const projectGroupByScopeKey: ReadonlyMap<string, SidebarProjectSnapshot> = hasPopupContent
    ? new Map(scopeGroups.map((project) => [project.projectKey, project] as const))
    : EMPTY_PROJECT_GROUP_MAP;
  const viewByScopeKey: ReadonlyMap<string, ThreadView> = hasPopupContent
    ? new Map(views.map((view) => [viewItemKey(view.id), view] as const))
    : EMPTY_VIEW_MAP;

  // Pinning from a row keeps rows in place while the menu is open.
  const orderedKeys = useOrderWhileOpen(baseKeys, identityKey, hasPopupContent);

  const projectScopeKeySet: ReadonlySet<string> = hasPopupContent
    ? new Set(projectScopeKeys)
    : EMPTY_STRING_SET;

  const selectedKey = viewHasProjectFilter
    ? viewItemKey(activeView.id)
    : projectScopeKeys.length > 1
      ? null
      : (orderedKeys.find((key) => key === (projectScopeKeys[0] ?? ALL_PROJECTS_SCOPE_VALUE)) ??
        ALL_PROJECTS_SCOPE_VALUE);

  const initialSelectedIndex =
    hasPopupContent && !viewHasProjectFilter && projectScopeKeys.length > 0
      ? orderedKeys.indexOf(projectScopeKeys[0]!)
      : -1;

  const labelForView = (view: ThreadView) =>
    view.id === DEFAULT_THREAD_VIEW_ID ? gt`Default` : view.name;

  const normalizedQuery = hasPopupContent ? menuState.query.trim().normalize("NFC") : "";
  const filteredKeys: readonly string[] =
    !hasPopupContent || normalizedQuery.length === 0
      ? orderedKeys
      : orderedKeys.filter((key) => {
          if (
            key === ALL_PROJECTS_SCOPE_VALUE ||
            key === ADD_PROJECT_SCOPE_ITEM_VALUE ||
            key === NEW_VIEW_SCOPE_ITEM_VALUE
          ) {
            return false;
          }
          const view = viewByScopeKey.get(key);
          if (view !== undefined) {
            return baseFilter.contains(labelForView(view).normalize("NFC"), normalizedQuery);
          }
          const project = projectGroupByScopeKey.get(key);
          return (
            project !== undefined &&
            baseFilter.contains(project.displayName.normalize("NFC"), normalizedQuery)
          );
        });

  const firstProjectSectionIndex = filteredKeys.findIndex(isProjectSectionKey);
  const hasViewSectionBeforeProjects =
    firstProjectSectionIndex > 0 &&
    filteredKeys.slice(0, firstProjectSectionIndex).some(isViewSectionKey);

  const labelForKey = (key: string) => {
    if (key === ADD_PROJECT_SCOPE_ITEM_VALUE) return gt`Add project`;
    if (key === NEW_VIEW_SCOPE_ITEM_VALUE) return gt`New view`;
    if (key === ALL_PROJECTS_SCOPE_VALUE) return gt`All projects`;
    const view = viewByScopeKey.get(key);
    if (view !== undefined) return labelForView(view);
    return projectGroupByScopeKey.get(key)?.displayName ?? key;
  };

  const pinShortcutLabel = hasPopupContent
    ? shortcutLabelForCommand(keybindings, "thread.pin")
    : null;

  const handleProjectSettings = (
    event: ReactMouseEvent<HTMLElement> | ReactKeyboardEvent<HTMLInputElement>,
    projectGroup: SidebarProjectSnapshot,
  ) => {
    event.preventDefault();
    event.stopPropagation();
    suppressNextScopeChangeRef.current = true;
    combobox.clearHighlight();
    dispatchMenu({ type: "project-settings-opened" });
    onOpenProjectSettings(projectGroup);
  };

  const handleEditView = (
    event: ReactMouseEvent<HTMLElement> | ReactKeyboardEvent<HTMLInputElement>,
    view: ThreadView,
  ) => {
    if (view.id === DEFAULT_THREAD_VIEW_ID || !onSaveView) return;
    event.preventDefault();
    event.stopPropagation();
    suppressNextScopeChangeRef.current = true;
    combobox.clearHighlight();
    dispatchMenu({ type: "project-settings-opened" });
    setEditorState({ open: true, view });
  };

  const commitKeySelection = (key: string) => {
    if (key === ADD_PROJECT_SCOPE_ITEM_VALUE) {
      dispatchMenu({ type: "open-changed", open: false });
      onOpenAddProject();
      return;
    }
    if (key === NEW_VIEW_SCOPE_ITEM_VALUE) {
      dispatchMenu({ type: "open-changed", open: false });
      if (onSaveView) {
        setEditorState({ open: true, view: null });
      }
      return;
    }
    const view = viewByScopeKey.get(key);
    if (view !== undefined) {
      onSelectView?.(view.id);
      return;
    }
    if (viewHasProjectFilter) {
      onSelectView?.(DEFAULT_THREAD_VIEW_ID);
    }
    if (key === ALL_PROJECTS_SCOPE_VALUE) {
      onSetProjectScopeKeys([]);
    } else {
      onSetProjectScopeKeys([key]);
    }
  };

  const listExtraData = {
    projectScopeKeys,
    showProjectEnvironments,
    primaryEnvironmentId,
    environmentMachineById,
    pinShortcutLabel,
    scopeGroups,
    views,
    activeView,
    firstProjectSectionIndex,
    hasViewSectionBeforeProjects,
  };

  return (
    <>
      <Combobox
        items={orderedKeys}
        filteredItems={filteredKeys}
        autoHighlight
        virtualized
        itemToStringLabel={labelForKey}
        open={menuState.open}
        onOpenChange={(open, eventDetails) => {
          if (eventDetails.isCanceled) return;
          if (open) {
            suppressNextScopeChangeRef.current = false;
            setPopupMounted(true);
          }
          if (!open) combobox.clearHighlight();
          dispatchMenu({ type: "open-changed", open });
        }}
        onOpenChangeComplete={(open) => {
          if (!open) setPopupMounted(false);
        }}
        onItemHighlighted={(key, eventDetails) => {
          combobox.onItemHighlighted(menuState.open, key, eventDetails);
        }}
        value={selectedKey}
        onValueChange={(key, eventDetails) => {
          if (suppressNextScopeChangeRef.current) {
            suppressNextScopeChangeRef.current = false;
            return;
          }
          if (!key) return;
          if (
            isProjectSectionKey(key) &&
            key !== ALL_PROJECTS_SCOPE_VALUE &&
            eventDetails.event instanceof MouseEvent &&
            eventDetails.event.shiftKey
          ) {
            // Canceling skips Base UI's commit, which would freeze the search query, and its close.
            eventDetails.cancel();
            if (viewHasProjectFilter) {
              onSelectView?.(DEFAULT_THREAD_VIEW_ID);
            }
            onToggleProjectScopeKey(key);
            return;
          }
          commitKeySelection(key);
        }}
      >
        <ComboboxTrigger
          ref={triggerRef}
          render={
            <SidebarHeaderIconButton
              label={
                filtered
                  ? gt`${{ projects: triggerBaseLabel }} · ${{ environments: environmentLabel }}`
                  : triggerBaseLabel
              }
            />
          }
        >
          {isCustomViewActive ? (
            <span className="flex shrink-0">
              <ThreadViewIcon view={activeView} className="size-4" />
            </span>
          ) : scopedProjectGroups.length > 1 ? (
            <span className="flex shrink-0">
              {scopedProjectGroups.slice(0, 2).map((project, index) => (
                <span
                  key={project.projectKey}
                  className={
                    index === 0 ? "flex" : "-ml-1 flex rounded-[25%] bg-sidebar ring-2 ring-sidebar"
                  }
                >
                  <ProjectFavicon
                    project={project}
                    fallbackProjects={groupIconFallbacks(project.memberProjects, project)}
                    className="size-3.5"
                  />
                </span>
              ))}
            </span>
          ) : scopedProjectGroups[0] ? (
            <span className="flex shrink-0">
              <ProjectFavicon
                project={scopedProjectGroups[0]}
                fallbackProjects={groupIconFallbacks(
                  scopedProjectGroups[0].memberProjects,
                  scopedProjectGroups[0],
                )}
                className="size-4"
              />
            </span>
          ) : (
            <ListFilterIcon className="size-4" />
          )}
          {filtered ? (
            <span
              aria-hidden
              className="absolute top-1 right-1 size-1.5 rounded-full bg-warning ring-2 ring-sidebar"
            />
          ) : null}
        </ComboboxTrigger>
        {/* Refocusing the trigger after a pointer close shows its focus ring and opens its tooltip. */}
        <ComboboxPopup
          maxHeight={showEnvironmentFilter ? "available" : "default"}
          aria-label={gt`Views and projects`}
          align="start"
          collisionAvoidance={{ side: "flip", align: "shift" }}
          className="w-[min(18rem,var(--available-width))] overflow-hidden"
          finalFocus={(closeType) => closeType === "keyboard"}
          render={<TooltipScrollDismissArea holdPositionOnExit />}
        >
          <ComboboxSearchInput
            aria-label={gt`Search views and projects`}
            placeholder={gt`Search views and projects...`}
            value={menuState.query}
            onKeyDown={(event) => {
              if (
                event.defaultPrevented ||
                event.nativeEvent.isComposing ||
                event.keyCode === 229
              ) {
                return;
              }
              const scopeKey = combobox.getHighlightedKey();
              const project = scopeKey ? projectGroupByScopeKey.get(scopeKey) : null;
              const view = scopeKey ? viewByScopeKey.get(scopeKey) : null;
              // The thread pin shortcut pins the highlighted project here.
              if (
                project &&
                canPinProjectGroup(project) &&
                isProjectPinShortcut(event, keybindings)
              ) {
                event.preventDefault();
                event.stopPropagation();
                if (!event.repeat) toggleProjectGroupPin(project);
                return;
              }
              if (event.ctrlKey || event.altKey || event.metaKey) return;
              if (event.shiftKey && event.key === "Enter") {
                if (!project) return;
                event.preventDefault();
                if (viewHasProjectFilter) {
                  onSelectView?.(DEFAULT_THREAD_VIEW_ID);
                }
                onToggleProjectScopeKey(project.projectKey);
                return;
              }
              if (event.key !== "ContextMenu" && !(event.shiftKey && event.key === "F10")) {
                return;
              }
              if (project) handleProjectSettings(event, project);
              else if (view) handleEditView(event, view);
            }}
            onChange={(event) => {
              dispatchMenu({
                type: "query-changed",
                query: event.target.value,
              });
            }}
          />
          <ComboboxEmpty>
            <T>No matching views or projects.</T>
          </ComboboxEmpty>
          <VirtualizedComboboxList
            items={filteredKeys}
            controller={combobox}
            extraData={listExtraData}
            initialSelectedIndex={initialSelectedIndex}
            searchQuery={menuState.query}
            getItemType={(key, index) =>
              index === firstProjectSectionIndex && hasViewSectionBeforeProjects
                ? "project-first"
                : isViewSectionKey(key)
                  ? "view"
                  : "row"
            }
            aria-multiselectable
            aria-label={gt`Views and projects`}
            renderItem={(key, index) => {
              const label = labelForKey(key);
              if (key === ADD_PROJECT_SCOPE_ITEM_VALUE) {
                return (
                  <ComboboxItem
                    key={key}
                    index={index}
                    aria-posinset={index + 1}
                    aria-setsize={filteredKeys.length}
                    hideIndicator
                    value={key}
                  >
                    <FolderPlusIcon className="size-4 shrink-0" />
                    <span dir="auto" className="min-w-0 truncate text-sm">
                      {label}
                    </span>
                    {/* Keeps "Add project" as tall as the project rows. */}
                    <span className="ml-auto size-7 shrink-0 sm:size-6" />
                  </ComboboxItem>
                );
              }
              if (key === NEW_VIEW_SCOPE_ITEM_VALUE) {
                return (
                  <ComboboxItem
                    key={key}
                    index={index}
                    aria-posinset={index + 1}
                    aria-setsize={filteredKeys.length}
                    hideIndicator
                    value={key}
                    data-testid="sidebar-scope-new-view"
                  >
                    <PlusIcon className="size-4 shrink-0 text-muted-foreground" />
                    <span dir="auto" className="min-w-0 truncate text-sm">
                      {label}
                    </span>
                    <span className="ml-auto size-7 shrink-0 sm:size-6" />
                  </ComboboxItem>
                );
              }
              const view = viewByScopeKey.get(key) ?? null;
              if (view !== null) {
                const isSelectedView = view.id === activeView.id;
                const canEditView = view.id !== DEFAULT_THREAD_VIEW_ID && onSaveView != null;
                return (
                  <ComboboxItem
                    key={key}
                    index={index}
                    aria-posinset={index + 1}
                    aria-setsize={filteredKeys.length}
                    hideIndicator
                    value={key}
                    aria-selected={isSelectedView}
                    data-selected={undefined}
                    data-testid={`sidebar-scope-view-${view.id}`}
                    onContextMenu={(event) => {
                      if (canEditView) handleEditView(event, view);
                    }}
                  >
                    <ThreadViewIcon view={view} />
                    <span dir="auto" className="min-w-0 flex-1 truncate text-sm">
                      {label}
                    </span>
                    <span className="ml-auto flex shrink-0 items-center pointer-coarse:gap-1">
                      {canEditView ? (
                        <span className="flex pointer-fine:invisible pointer-fine:in-data-highlighted:visible pointer-fine:focus-within:visible">
                          <Button
                            size="icon-xs"
                            variant="ghost-muted"
                            tabIndex={-1}
                            aria-label={gt`Edit view ${{ view: view.name }}`}
                            title={gt`Edit view ${{ view: view.name }}`}
                            onPointerDown={(event) => event.stopPropagation()}
                            onClick={(event) => handleEditView(event, view)}
                          >
                            <PencilIcon className="size-3.5" />
                          </Button>
                        </span>
                      ) : null}
                      <span className="flex size-7 shrink-0 items-center justify-center sm:size-6">
                        {isSelectedView ? (
                          <CheckIcon className="size-3.5 text-primary" aria-hidden />
                        ) : null}
                      </span>
                    </span>
                  </ComboboxItem>
                );
              }
              const project = projectGroupByScopeKey.get(key) ?? null;
              const isSelected =
                !viewHasProjectFilter &&
                (project ? projectScopeKeySet.has(key) : projectScopeKeys.length === 0);
              const projectItem = (
                <ComboboxItem
                  key={key}
                  index={index}
                  aria-posinset={index + 1}
                  aria-setsize={filteredKeys.length}
                  hideIndicator
                  value={key}
                  aria-selected={isSelected}
                  // The icon badge marks selection; Base UI's single value would shade one row.
                  data-selected={undefined}
                  onContextMenu={(event) => {
                    if (project) handleProjectSettings(event, project);
                  }}
                >
                  <ProjectScopeRowIcon isSelected={isSelected}>
                    {project ? (
                      <ProjectFavicon
                        project={project}
                        fallbackProjects={groupIconFallbacks(project.memberProjects, project)}
                        className="size-4 shrink-0"
                        defer
                      />
                    ) : (
                      <FolderIcon className="size-4 shrink-0" />
                    )}
                  </ProjectScopeRowIcon>
                  <span
                    className="min-w-0 truncate text-sm"
                    dir={project ? textDirection(label) : undefined}
                  >
                    {label}
                  </span>
                  {project?.offline ? <ProjectOfflineLabel /> : null}
                  {project && showProjectEnvironments ? (
                    <ProjectEnvironmentBadge
                      group={project}
                      primaryEnvironmentId={primaryEnvironmentId}
                      machineByEnvironmentId={environmentMachineById}
                    />
                  ) : null}
                  {project ? (
                    <ProjectRowActions
                      pin={
                        canPinProjectGroup(project) ? (
                          <ProjectPinButton
                            name={project.displayName}
                            pinned={project.pinned}
                            shortcutLabel={pinShortcutLabel}
                            onToggle={() => toggleProjectGroupPin(project)}
                          />
                        ) : null
                      }
                      settings={
                        <Button
                          size="icon-xs"
                          variant="ghost-muted"
                          tabIndex={-1}
                          aria-hidden="true"
                          title={gt`Project settings for ${{ project: project.displayName }}`}
                          onPointerDown={(event) => event.stopPropagation()}
                          onClick={(event) => {
                            handleProjectSettings(event, project);
                          }}
                        >
                          <SettingsIcon className="size-3.5" />
                        </Button>
                      }
                    />
                  ) : (
                    // Keeps "All projects" as tall as the project rows.
                    <span className="ml-auto size-7 shrink-0 sm:size-6" />
                  )}
                </ComboboxItem>
              );

              if (index === firstProjectSectionIndex && hasViewSectionBeforeProjects) {
                return (
                  <div key={key}>
                    <div
                      role="separator"
                      aria-orientation="horizontal"
                      data-testid="sidebar-scope-views-divider"
                      className="mx-2 my-1 border-t border-dashed border-border"
                    />
                    {projectItem}
                  </div>
                );
              }

              return projectItem;
            }}
          />
          {showEnvironmentFilter ? (
            <SidebarEnvironmentFilter
              label={environmentLabel}
              selectedCount={selected.length}
              environments={environments}
              excludedEnvironmentIds={excludedEnvironmentIds}
              machineByEnvironmentId={environmentMachineById}
              primaryEnvironmentId={primaryEnvironmentId}
              onChange={onChangeEnvironmentFilter}
            />
          ) : null}
        </ComboboxPopup>
      </Combobox>
      {editorState.open && onSaveView ? (
        <SidebarViewEditorDialog
          key={editorState.view?.id ?? "new"}
          open
          onOpenChange={(open) => {
            if (!open) setEditorState({ open: false, view: null });
          }}
          editingView={editorState.view}
          existingViews={views}
          projectGroups={scopeGroups}
          showProjectEnvironments={showProjectEnvironments}
          environmentLabelById={environmentLabelById}
          onSave={(saved) => {
            onSaveView(saved);
            onSelectView?.(saved.id);
          }}
          {...(onDeleteView ? { onDelete: onDeleteView } : {})}
        />
      ) : null}
    </>
  );
}
