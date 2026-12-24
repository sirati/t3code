import {
  canDeleteWorkspaceProfile,
  validateWorkspaceProfileName,
} from "@t3tools/client-runtime/state/workspace-profiles";
import {
  isEverythingWorkspaceId,
  sanitizeWorkspaceProfileName,
  type EnvironmentId,
  type T3WorkspaceProfile,
  type T3WorkspaceProfileId,
} from "@t3tools/contracts";
import { type M, mSource, msg } from "gt-react-native";

export interface ConnectedEnvironmentWorkspaceDefault {
  readonly environmentId: EnvironmentId;
  readonly label: string;
  readonly defaultWorkspaceId: T3WorkspaceProfileId;
  readonly defaultWorkspaceName: string;
  readonly writable: boolean;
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
