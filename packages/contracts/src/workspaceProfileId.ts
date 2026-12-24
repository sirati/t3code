import * as Schema from "effect/Schema";
import { TrimmedNonEmptyString } from "./baseSchemas.ts";

export const DEFAULT_WORKSPACE_PROFILE_ID = "default";
export const EVERYTHING_WORKSPACE_PROFILE_ID = "everything";
export const WORKSPACE_PROFILE_ID_MAX_LENGTH = 64;

export const T3WorkspaceProfileId = TrimmedNonEmptyString.check(
  Schema.isMaxLength(WORKSPACE_PROFILE_ID_MAX_LENGTH),
  Schema.isPattern(/^[a-z0-9][a-z0-9_-]*$/),
);
export type T3WorkspaceProfileId = typeof T3WorkspaceProfileId.Type;
