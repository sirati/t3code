import { orderPinnedEnvironmentsFirst } from "@t3tools/client-runtime/state/presentation";
import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import type { EnvironmentMachineKind } from "@t3tools/contracts/environment";
import type { T3WorkspaceProfileId } from "@t3tools/contracts/workspaceProfileId";
import { isEverythingWorkspaceId } from "@t3tools/contracts/workspaceProfiles";
import * as Arr from "effect/Array";
import * as Order from "effect/Order";

import { mSource, msg } from "gt-react-native";

import { ENVIRONMENT_MACHINE_SYMBOLS } from "../../components/environment-machine-symbols";
import type { AppBarMenuItem } from "../../components/ui/AppBar.types";
import type { MessageResolver } from "../../i18n/messages";
import type { WorkspaceEnvironment } from "../../state/workspaceModel";

export interface HomeListFilterMenuEnvironment {
  readonly environmentId: EnvironmentId;
  readonly label: string;
  readonly icon: (typeof ENVIRONMENT_MACHINE_SYMBOLS)[EnvironmentMachineKind];
}

export function homeListFilterEnvironments(
  environments: ReadonlyArray<WorkspaceEnvironment>,
  machineByEnvironmentId: ReadonlyMap<EnvironmentId, EnvironmentMachineKind>,
) {
  return orderPinnedEnvironmentsFirst(
    Arr.sort(
      environments
        .filter((environment) => environment.isEnabled)
        .map((environment) => ({
          environmentId: environment.environmentId,
          label: environment.environmentLabel,
          icon: ENVIRONMENT_MACHINE_SYMBOLS[
            machineByEnvironmentId.get(environment.environmentId) ?? "server"
          ],
          connectionState: environment.connectionState,
          isPinned: environment.isPinned,
        })),
      Order.mapInput(Order.String, (environment: { readonly label: string }) => environment.label),
    ),
    (environment) => environment.isPinned,
  );
}

export interface HomeListFilterMenuProject {
  readonly key: string;
  readonly label: string;
  readonly offline?: boolean | undefined;
}

export interface HomeListFilterMenuView {
  readonly id: string;
  readonly name: string;
  readonly mailbox: boolean;
}

export interface HomeListFilterMenuWorkspace {
  readonly id: T3WorkspaceProfileId;
  readonly name: string;
}

export function buildHomeListFilterMenuItems(
  props: {
    readonly environments: ReadonlyArray<HomeListFilterMenuEnvironment>;
    readonly projects: ReadonlyArray<HomeListFilterMenuProject>;
    readonly views?: ReadonlyArray<HomeListFilterMenuView>;
    readonly activeViewId?: string;
    readonly onSelectView?: (viewId: string) => void;
    readonly onManageViews?: () => void;
    readonly workspaces?: ReadonlyArray<HomeListFilterMenuWorkspace>;
    readonly activeWorkspaceId?: T3WorkspaceProfileId;
    readonly onSelectWorkspace?: (workspaceId: T3WorkspaceProfileId) => void;
    readonly onManageWorkspaces?: () => void;
    readonly selectedEnvironmentId: EnvironmentId | null;
    readonly selectedProjectKey: string | null;
    readonly onEnvironmentChange: (environmentId: EnvironmentId | null) => void;
    readonly onProjectChange: (projectKey: string | null) => void;
    readonly onSelectThreads?: () => void;
  },
  resolve: MessageResolver = mSource,
): AppBarMenuItem[] {
  const concreteWorkspaceCount =
    props.workspaces?.filter((workspace) => !isEverythingWorkspaceId(workspace.id)).length ?? 0;
  const showWorkspacesMenu =
    props.workspaces !== undefined &&
    props.onSelectWorkspace !== undefined &&
    (concreteWorkspaceCount > 1 || isEverythingWorkspaceId(props.activeWorkspaceId));
  const items: AppBarMenuItem[] = [
    ...(showWorkspacesMenu && props.workspaces
      ? [
          {
            id: "workspaces",
            title: resolve(msg({ context: "filter menu heading" })`Workspace`),
            items: [
              ...props.workspaces.map((workspace) => ({
                id: `workspace:${workspace.id}`,
                title: workspace.name,
                icon: "square.grid.2x2" as const,
                selected: props.activeWorkspaceId === workspace.id,
                onPress: () => props.onSelectWorkspace?.(workspace.id),
              })),
              ...(props.onManageWorkspaces
                ? [
                    {
                      id: "workspace:manage",
                      title: resolve(msg("Manage workspaces…")),
                      icon: "gearshape" as const,
                      onPress: props.onManageWorkspaces,
                    },
                  ]
                : []),
            ],
          },
        ]
      : []),
    ...(props.views && props.views.length > 0 && props.onSelectView
      ? [
          {
            id: "views",
            title: resolve(msg({ context: "filter menu heading" })`View`),
            items: [
              ...props.views.map((view) => ({
                id: `view:${view.id}`,
                title: view.name,
                icon: view.mailbox ? ("envelope.badge" as const) : ("square.grid.2x2" as const),
                selected: props.activeViewId === view.id,
                onPress: () => props.onSelectView?.(view.id),
              })),
              ...(props.onManageViews
                ? [
                    {
                      id: "view:manage",
                      title: resolve(msg("Manage views…")),
                      icon: "plus" as const,
                      onPress: props.onManageViews,
                    },
                  ]
                : []),
            ],
          },
        ]
      : []),
    ...(props.onSelectThreads
      ? [
          {
            id: "select-threads",
            title: resolve(msg("Select threads")),
            icon: "checkmark.circle",
            onPress: props.onSelectThreads,
          },
        ]
      : []),
    {
      id: "environment",
      title: resolve(msg({ context: "filter menu heading" })`Environment`),
      items: [
        {
          id: "all-environments",
          title: resolve(msg("All environments")),
          selected: props.selectedEnvironmentId === null,
          onPress: () => props.onEnvironmentChange(null),
        },
        ...props.environments.map((environment) => ({
          id: `environment:${environment.environmentId}`,
          title: environment.label,
          icon: environment.icon,
          selected: props.selectedEnvironmentId === environment.environmentId,
          onPress: () => props.onEnvironmentChange(environment.environmentId),
        })),
      ],
    },
  ];

  if (props.projects.length > 0) {
    items.push({
      id: "project",
      title: resolve(msg({ context: "filter menu heading" })`Project`),
      items: [
        {
          id: "project:all",
          title: resolve(msg("All projects")),
          selected: props.selectedProjectKey === null,
          onPress: () => props.onProjectChange(null),
        },
        ...props.projects.map((project) => ({
          id: `project:${project.key}`,
          title: project.label,
          ...(project.offline
            ? { subtitle: resolve(msg({ context: "connection status" })`Offline`) }
            : {}),
          selected: props.selectedProjectKey === project.key,
          onPress: () => props.onProjectChange(project.key),
        })),
      ],
    });
  }

  return items;
}
