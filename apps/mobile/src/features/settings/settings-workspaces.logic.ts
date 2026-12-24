import {
  canDeleteWorkspaceProfile,
  validateWorkspaceProfileName,
  type ClientWorkspaceAssignmentTarget,
} from "@t3tools/client-runtime/state/workspace-profiles";
import {
  isEverythingWorkspaceId,
  sanitizeWorkspaceProfileName,
  type AuthClientMetadataDeviceType,
  type EnvironmentId,
  type T3WorkspaceProfile,
  type T3WorkspaceProfileId,
} from "@t3tools/contracts";
import { type M, mSource, msg } from "gt-react-native";

export const CLIENT_WORKSPACE_FALLBACK_MENU_ID = "__fallback__";

export interface ConnectedEnvironmentWorkspaceDefault {
  readonly environmentId: EnvironmentId;
  readonly label: string;
  readonly defaultWorkspaceId: T3WorkspaceProfileId;
  readonly defaultWorkspaceName: string;
  readonly writable: boolean;
}

export function clientDeviceSymbol(
  deviceType: AuthClientMetadataDeviceType,
): "iphone" | "desktopcomputer" | "robot" | "globe" {
  switch (deviceType) {
    case "mobile":
    case "tablet":
      return "iphone";
    case "desktop":
      return "desktopcomputer";
    case "bot":
      return "robot";
    case "unknown":
      return "globe";
  }
}

export function resolveClientWorkspaceSelection<
  T extends Pick<T3WorkspaceProfile, "id" | "name">,
>(input: {
  readonly workspaces: ReadonlyArray<T>;
  readonly target: Pick<
    ClientWorkspaceAssignmentTarget,
    "workspaceProfileId" | "environmentDefaultWorkspaceId"
  >;
}): {
  readonly assignedWorkspace: T | null;
  readonly fallbackWorkspace: T | null;
} {
  const assignedWorkspace =
    input.target.workspaceProfileId !== null
      ? (input.workspaces.find((workspace) => workspace.id === input.target.workspaceProfileId) ??
        null)
      : null;
  const fallbackWorkspace =
    input.workspaces.find(
      (workspace) => workspace.id === input.target.environmentDefaultWorkspaceId,
    ) ??
    input.workspaces[0] ??
    null;
  return { assignedWorkspace, fallbackWorkspace };
}

export function resolveClientWorkspaceMenuSelection(
  actionId: string,
  workspaces: ReadonlyArray<Pick<T3WorkspaceProfile, "id">>,
): T3WorkspaceProfileId | null | undefined {
  if (actionId === CLIENT_WORKSPACE_FALLBACK_MENU_ID) {
    return null;
  }
  return workspaces.find((workspace) => workspace.id === actionId)?.id;
}

export function workspaceNameValidationMessage(
  name: string,
  existingWorkspaces: ReadonlyArray<Pick<T3WorkspaceProfile, "id" | "name">>,
  editingWorkspaceId: T3WorkspaceProfileId | null = null,
  resolve: M = mSource,
): string | null {
  const error = validateWorkspaceProfileName(name, existingWorkspaces, editingWorkspaceId);
  if (error === "required") {
    return resolve(msg("Workspace name is required."));
  }
  if (error === "duplicate") {
    return resolve(msg("A workspace with that name already exists."));
  }
  return null;
}

export function collectDefaultWorkspaceIds(
  fallbackDefaultWorkspaceId: T3WorkspaceProfileId,
  environmentDefaults: ReadonlyArray<
    Pick<ConnectedEnvironmentWorkspaceDefault, "defaultWorkspaceId">
  >,
): ReadonlySet<T3WorkspaceProfileId> {
  const ids = new Set<T3WorkspaceProfileId>([fallbackDefaultWorkspaceId]);
  for (const entry of environmentDefaults) {
    ids.add(entry.defaultWorkspaceId);
  }
  return ids;
}

export function isWorkspaceProfileDeletable(input: {
  readonly workspaceId: T3WorkspaceProfileId;
  readonly workspaces: ReadonlyArray<Pick<T3WorkspaceProfile, "id">>;
  readonly defaultWorkspaceIds: ReadonlySet<T3WorkspaceProfileId>;
}): boolean {
  return canDeleteWorkspaceProfile(input);
}

export function resolveWorkspaceRenameSubmission(
  input: {
    readonly workspace: Pick<T3WorkspaceProfile, "id" | "name">;
    readonly nextName: string;
    readonly existingWorkspaces: ReadonlyArray<Pick<T3WorkspaceProfile, "id" | "name">>;
  },
  resolve: M = mSource,
):
  | { readonly action: "commit"; readonly name: string }
  | { readonly action: "noop" }
  | { readonly action: "error"; readonly message: string } {
  if (isEverythingWorkspaceId(input.workspace.id)) {
    return { action: "noop" };
  }
  const errorMessage = workspaceNameValidationMessage(
    input.nextName,
    input.existingWorkspaces,
    input.workspace.id,
    resolve,
  );
  if (errorMessage !== null) {
    return { action: "error", message: errorMessage };
  }
  const sanitized = sanitizeWorkspaceProfileName(input.nextName);
  if (sanitized === input.workspace.name.trim()) {
    return { action: "noop" };
  }
  return { action: "commit", name: sanitized };
}
