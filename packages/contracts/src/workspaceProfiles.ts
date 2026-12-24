import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import { IsoDateTime, ThreadId, TrimmedNonEmptyString } from "./baseSchemas.ts";
import { ThreadGroup } from "./threadGroup.ts";
import {
  MailboxQueueDeferrals,
  normalizeMailboxQueueDeferrals,
  normalizeThreadViews,
  ThreadViews,
  type MailboxQueueDeferral,
  type ThreadView,
} from "./threadViews.ts";
import {
  DEFAULT_WORKSPACE_PROFILE_ID,
  EVERYTHING_WORKSPACE_PROFILE_ID,
  T3WorkspaceProfileId,
  WORKSPACE_PROFILE_ID_MAX_LENGTH,
} from "./workspaceProfileId.ts";

export {
  DEFAULT_WORKSPACE_PROFILE_ID,
  EVERYTHING_WORKSPACE_PROFILE_ID,
  T3WorkspaceProfileId,
  WORKSPACE_PROFILE_ID_MAX_LENGTH,
};

export const DEFAULT_WORKSPACE_PROFILE_NAME = "Default";
export const EVERYTHING_WORKSPACE_PROFILE_NAME = "Everything";
export const DEFAULT_WORKSPACE_PROFILE_CREATED_AT = "1970-01-01T00:00:00.000Z";
export const WORKSPACE_PROFILE_NAME_MAX_LENGTH = 64;
export const MAX_WORKSPACE_PROFILES = 64;
export const MAX_DEFAULT_VIEW_PINNED_THREAD_KEYS = 500;
export const MAX_DEFAULT_VIEW_GROUPS = 500;

export const T3WorkspaceProfileName = TrimmedNonEmptyString.check(
  Schema.isMaxLength(WORKSPACE_PROFILE_NAME_MAX_LENGTH),
);
export type T3WorkspaceProfileName = typeof T3WorkspaceProfileName.Type;

const ScopedThreadKeyEntry = TrimmedNonEmptyString.check(Schema.isMaxLength(256));

export const T3WorkspaceProfile = Schema.Struct({
  id: T3WorkspaceProfileId,
  name: T3WorkspaceProfileName,
  createdAt: IsoDateTime,
  updatedAt: Schema.optional(IsoDateTime),
  threadViews: ThreadViews.pipe(
    Schema.withDecodingDefault(Effect.succeed([] as ReadonlyArray<ThreadView>)),
  ),
  mailboxQueueDeferrals: MailboxQueueDeferrals.pipe(
    Schema.withDecodingDefault(Effect.succeed([] as ReadonlyArray<MailboxQueueDeferral>)),
  ),
  defaultViewPinnedThreadKeys: Schema.optional(
    Schema.Array(ScopedThreadKeyEntry).check(
      Schema.isMaxLength(MAX_DEFAULT_VIEW_PINNED_THREAD_KEYS),
    ),
  ),
  defaultViewGroups: Schema.optional(Schema.Record(ScopedThreadKeyEntry, ThreadGroup)),
});
export type T3WorkspaceProfile = typeof T3WorkspaceProfile.Type;

export const T3WorkspaceProfiles = Schema.Array(T3WorkspaceProfile).check(
  Schema.isMaxLength(MAX_WORKSPACE_PROFILES),
);
export type T3WorkspaceProfiles = typeof T3WorkspaceProfiles.Type;

export const DEFAULT_WORKSPACE_PROFILE: T3WorkspaceProfile = {
  id: DEFAULT_WORKSPACE_PROFILE_ID,
  name: DEFAULT_WORKSPACE_PROFILE_NAME,
  createdAt: DEFAULT_WORKSPACE_PROFILE_CREATED_AT,
  threadViews: [],
  mailboxQueueDeferrals: [],
};

export const EVERYTHING_WORKSPACE_PROFILE: T3WorkspaceProfile = {
  id: EVERYTHING_WORKSPACE_PROFILE_ID,
  name: EVERYTHING_WORKSPACE_PROFILE_NAME,
  createdAt: DEFAULT_WORKSPACE_PROFILE_CREATED_AT,
  threadViews: [],
  mailboxQueueDeferrals: [],
};

export function isEverythingWorkspaceId(
  workspaceId: T3WorkspaceProfileId | string | null | undefined,
): boolean {
  return workspaceId === EVERYTHING_WORKSPACE_PROFILE_ID;
}

export function isBuiltInWorkspaceProfileId(
  workspaceId: T3WorkspaceProfileId | string | null | undefined,
): boolean {
  return workspaceId === EVERYTHING_WORKSPACE_PROFILE_ID;
}

export function getConcreteWorkspaceProfiles<T extends Pick<T3WorkspaceProfile, "id">>(
  workspaces: ReadonlyArray<T>,
): ReadonlyArray<T> {
  return workspaces.filter((ws) => ws.id !== EVERYTHING_WORKSPACE_PROFILE_ID);
}

export function resolveDefaultConcreteWorkspaceId(
  workspaces: ReadonlyArray<Pick<T3WorkspaceProfile, "id">>,
  defaultWorkspaceId?: T3WorkspaceProfileId | null,
): T3WorkspaceProfileId {
  const concrete = getConcreteWorkspaceProfiles(workspaces);
  if (
    defaultWorkspaceId &&
    defaultWorkspaceId !== EVERYTHING_WORKSPACE_PROFILE_ID &&
    concrete.some((ws) => ws.id === defaultWorkspaceId)
  ) {
    return defaultWorkspaceId;
  }
  return concrete[0]?.id ?? DEFAULT_WORKSPACE_PROFILE_ID;
}

export const ThreadWorkspaceStateEntry = Schema.Struct({
  threadId: ThreadId,
  workspaceId: T3WorkspaceProfileId,
  seenAt: IsoDateTime,
  /** Latest time this workspace created/launched the thread or dispatched a message in it. */
  lastSentAt: Schema.NullOr(IsoDateTime).pipe(Schema.withDecodingDefault(Effect.succeed(null))),
  /** Concrete workspace that explicitly shared this thread here via "Show in workspace". Cleared when read. */
  sentFromWorkspaceId: Schema.NullOr(T3WorkspaceProfileId).pipe(
    Schema.withDecodingDefault(Effect.succeed(null)),
  ),
  settledAt: Schema.NullOr(IsoDateTime),
  archivedAt: Schema.NullOr(IsoDateTime),
  pinnedAt: Schema.NullOr(IsoDateTime),
  group: Schema.NullOr(ThreadGroup),
});
export type ThreadWorkspaceStateEntry = typeof ThreadWorkspaceStateEntry.Type;

export const WorkspaceThreadStateSnapshot = Schema.Struct({
  states: Schema.Array(ThreadWorkspaceStateEntry),
  defaultWorkspaceId: T3WorkspaceProfileId,
});
export type WorkspaceThreadStateSnapshot = typeof WorkspaceThreadStateSnapshot.Type;

export const WorkspaceThreadStateStreamEvent = Schema.Union([
  Schema.Struct({
    kind: Schema.Literal("snapshot"),
    states: Schema.Array(ThreadWorkspaceStateEntry),
    defaultWorkspaceId: T3WorkspaceProfileId,
  }),
  Schema.Struct({
    kind: Schema.Literal("upsert"),
    entries: Schema.Array(ThreadWorkspaceStateEntry),
  }),
  Schema.Struct({
    kind: Schema.Literal("thread.states.replaced"),
    threadId: ThreadId,
    entries: Schema.Array(ThreadWorkspaceStateEntry),
  }),
  Schema.Struct({
    kind: Schema.Literal("thread.deleted"),
    threadId: ThreadId,
  }),
  Schema.Struct({
    kind: Schema.Literal("workspace.deleted"),
    workspaceId: T3WorkspaceProfileId,
  }),
]);
export type WorkspaceThreadStateStreamEvent = typeof WorkspaceThreadStateStreamEvent.Type;

export const WorkspaceProfileCreateInput = Schema.Struct({
  id: Schema.optional(T3WorkspaceProfileId),
  name: T3WorkspaceProfileName,
  includeExistingThreads: Schema.Boolean,
  sourceWorkspaceId: Schema.optional(T3WorkspaceProfileId),
  initialThreadViews: Schema.optional(ThreadViews),
  initialMailboxQueueDeferrals: Schema.optional(MailboxQueueDeferrals),
  initialDefaultViewPinnedThreadKeys: Schema.optional(
    Schema.Array(ScopedThreadKeyEntry).check(
      Schema.isMaxLength(MAX_DEFAULT_VIEW_PINNED_THREAD_KEYS),
    ),
  ),
  initialDefaultViewGroups: Schema.optional(Schema.Record(ScopedThreadKeyEntry, ThreadGroup)),
});
export type WorkspaceProfileCreateInput = typeof WorkspaceProfileCreateInput.Type;

export const WorkspaceProfileCreateResult = Schema.Struct({
  workspace: T3WorkspaceProfile,
  workspaces: T3WorkspaceProfiles,
  defaultWorkspaceId: T3WorkspaceProfileId,
});
export type WorkspaceProfileCreateResult = typeof WorkspaceProfileCreateResult.Type;

export const WorkspaceProfileRenameInput = Schema.Struct({
  workspaceId: T3WorkspaceProfileId,
  name: T3WorkspaceProfileName,
});
export type WorkspaceProfileRenameInput = typeof WorkspaceProfileRenameInput.Type;

export const WorkspaceProfileDeleteUnsettledThreadsAction = Schema.Union([
  Schema.Struct({
    kind: Schema.Literal("move"),
    targetWorkspaceId: T3WorkspaceProfileId,
  }),
  Schema.Struct({
    kind: Schema.Literal("settle"),
  }),
]);
export type WorkspaceProfileDeleteUnsettledThreadsAction =
  typeof WorkspaceProfileDeleteUnsettledThreadsAction.Type;

export const WorkspaceProfileDeleteInput = Schema.Struct({
  workspaceId: T3WorkspaceProfileId,
  unsettledThreadsAction: Schema.optional(WorkspaceProfileDeleteUnsettledThreadsAction),
});
export type WorkspaceProfileDeleteInput = typeof WorkspaceProfileDeleteInput.Type;

export const WorkspaceProfileSetDefaultInput = Schema.Struct({
  workspaceId: T3WorkspaceProfileId,
});
export type WorkspaceProfileSetDefaultInput = typeof WorkspaceProfileSetDefaultInput.Type;

export const WorkspaceProfileMutationResult = Schema.Struct({
  workspaces: T3WorkspaceProfiles,
  defaultWorkspaceId: T3WorkspaceProfileId,
});
export type WorkspaceProfileMutationResult = typeof WorkspaceProfileMutationResult.Type;

export const WorkspaceProfileSetThreadVisibilityInput = Schema.Struct({
  threadId: ThreadId,
  workspaceId: T3WorkspaceProfileId,
  visible: Schema.Boolean,
  /** Concrete workspace from which the user explicitly shared this thread via "Show in workspace". */
  sentFromWorkspaceId: Schema.optional(Schema.NullOr(T3WorkspaceProfileId)),
});
export type WorkspaceProfileSetThreadVisibilityInput =
  typeof WorkspaceProfileSetThreadVisibilityInput.Type;

export const WorkspaceProfileSetThreadVisibilityResult = Schema.Struct({
  threadId: ThreadId,
  workspaceId: T3WorkspaceProfileId,
  visible: Schema.Boolean,
  states: Schema.Array(ThreadWorkspaceStateEntry),
});
export type WorkspaceProfileSetThreadVisibilityResult =
  typeof WorkspaceProfileSetThreadVisibilityResult.Type;

export class WorkspaceProfileError extends Schema.TaggedError<WorkspaceProfileError>()(
  "WorkspaceProfileError",
  {
    operation: Schema.String,
    message: Schema.String,
    cause: Schema.optional(Schema.Defect()),
  },
) {}

export function sanitizeWorkspaceProfileName(name: string): string {
  return name.trim().slice(0, WORKSPACE_PROFILE_NAME_MAX_LENGTH);
}

export function createWorkspaceProfileId(
  name: string,
  existingIds: ReadonlySet<string>,
): T3WorkspaceProfileId {
  const baseSlug = name
    .trim()
    .toLowerCase()
    .replace(/[^a-z0-9_-]+/g, "-")
    .replace(/^[^a-z0-9]+|[-_]+$/g, "")
    .slice(0, 48);
  const reserved = new Set(existingIds);
  reserved.add(EVERYTHING_WORKSPACE_PROFILE_ID);
  const seed = baseSlug.length > 0 ? baseSlug : "workspace";
  if (!reserved.has(seed)) {
    return seed;
  }
  for (let suffix = 2; suffix < 10_000; suffix += 1) {
    const candidate = `${seed.slice(0, WORKSPACE_PROFILE_ID_MAX_LENGTH - String(suffix).length - 1)}-${suffix}`;
    if (!reserved.has(candidate)) {
      return candidate;
    }
  }
  return `workspace-${reserved.size + 1}`;
}

function dedupeScopedKeys(
  keys: ReadonlyArray<string> | undefined,
  max: number,
): ReadonlyArray<string> | undefined {
  if (keys === undefined) return undefined;
  const seen = new Set<string>();
  const out: string[] = [];
  for (const raw of keys) {
    const trimmed = raw.trim();
    if (!trimmed || seen.has(trimmed)) continue;
    seen.add(trimmed);
    out.push(trimmed);
    if (out.length >= max) break;
  }
  return out;
}

function normalizeDefaultViewGroups(
  groups: Readonly<Record<string, ThreadGroup>> | undefined,
): Record<string, ThreadGroup> | undefined {
  if (groups === undefined) return undefined;
  const out: Record<string, ThreadGroup> = {};
  let count = 0;
  for (const [key, group] of Object.entries(groups)) {
    const trimmed = key.trim();
    if (!trimmed) continue;
    out[trimmed] = group;
    count += 1;
    if (count >= MAX_DEFAULT_VIEW_GROUPS) break;
  }
  return out;
}

export function normalizeWorkspaceProfile(workspace: T3WorkspaceProfile): T3WorkspaceProfile {
  const isEverything = workspace.id === EVERYTHING_WORKSPACE_PROFILE_ID;
  const name = isEverything
    ? EVERYTHING_WORKSPACE_PROFILE_NAME
    : sanitizeWorkspaceProfileName(workspace.name) || DEFAULT_WORKSPACE_PROFILE_NAME;
  const createdAt = isEverything ? DEFAULT_WORKSPACE_PROFILE_CREATED_AT : workspace.createdAt;
  const threadViews = normalizeThreadViews(workspace.threadViews);
  const mailboxQueueDeferrals = normalizeMailboxQueueDeferrals(workspace.mailboxQueueDeferrals);
  const defaultViewPinnedThreadKeys = dedupeScopedKeys(
    workspace.defaultViewPinnedThreadKeys,
    MAX_DEFAULT_VIEW_PINNED_THREAD_KEYS,
  );
  const defaultViewGroups = normalizeDefaultViewGroups(workspace.defaultViewGroups);
  return {
    id: workspace.id,
    name,
    createdAt,
    ...(workspace.updatedAt !== undefined ? { updatedAt: workspace.updatedAt } : {}),
    threadViews,
    mailboxQueueDeferrals,
    ...(defaultViewPinnedThreadKeys !== undefined ? { defaultViewPinnedThreadKeys } : {}),
    ...(defaultViewGroups !== undefined ? { defaultViewGroups } : {}),
  };
}

export function normalizeWorkspaceProfiles(
  workspaces: ReadonlyArray<T3WorkspaceProfile> | undefined,
  defaultWorkspaceId?: T3WorkspaceProfileId | null,
): {
  readonly workspaces: ReadonlyArray<T3WorkspaceProfile>;
  readonly defaultWorkspaceId: T3WorkspaceProfileId;
} {
  const seen = new Set<string>();
  const concrete: T3WorkspaceProfile[] = [];
  let everything: T3WorkspaceProfile | null = null;
  for (const workspace of workspaces ?? []) {
    if (!workspace.id || seen.has(workspace.id)) continue;
    seen.add(workspace.id);
    if (workspace.id === EVERYTHING_WORKSPACE_PROFILE_ID) {
      everything = normalizeWorkspaceProfile(workspace);
      continue;
    }
    if (concrete.length >= MAX_WORKSPACE_PROFILES - 1) continue;
    concrete.push(normalizeWorkspaceProfile(workspace));
  }
  if (concrete.length === 0) {
    concrete.push(DEFAULT_WORKSPACE_PROFILE);
  }
  const normalized: ReadonlyArray<T3WorkspaceProfile> = [
    ...concrete,
    everything ?? EVERYTHING_WORKSPACE_PROFILE,
  ];
  const resolvedDefault =
    defaultWorkspaceId && normalized.some((ws) => ws.id === defaultWorkspaceId)
      ? defaultWorkspaceId
      : concrete[0]!.id;
  return {
    workspaces: normalized,
    defaultWorkspaceId: resolvedDefault,
  };
}

export function resolveWorkspaceProfile(
  workspaces: ReadonlyArray<T3WorkspaceProfile> | undefined,
  preferredWorkspaceId: T3WorkspaceProfileId | null | undefined,
  defaultWorkspaceId?: T3WorkspaceProfileId | null,
): T3WorkspaceProfile {
  const normalized = normalizeWorkspaceProfiles(workspaces, defaultWorkspaceId);
  if (preferredWorkspaceId) {
    const match = normalized.workspaces.find((ws) => ws.id === preferredWorkspaceId);
    if (match) return match;
  }
  return (
    normalized.workspaces.find((ws) => ws.id === normalized.defaultWorkspaceId) ??
    normalized.workspaces[0]!
  );
}
