import type { DesktopExternalUpdateInfo, DesktopUpdateState } from "@t3tools/contracts/ipc";

import type { DictationStateSnapshot } from "../lib/dictationState";

export const DICTATION_PROMPT_SETTLE_DELAY_MS = 400;

export type ExternalUpdatePromptVisibility = "hidden" | "deferred-for-dictation" | "visible";

const HEX_COMMIT_PATTERN = /^[0-9a-f]{8,40}$/i;

export function isDictationActiveForUpdatePrompt(
  snapshot: Pick<DictationStateSnapshot, "sessions" | "claiming" | "externalActive">,
): boolean {
  return snapshot.sessions.length > 0 || snapshot.claiming || snapshot.externalActive;
}

export function hasReadyTopbarDesktopUpdate(state: DesktopUpdateState | null): boolean {
  if (state === null) return false;
  if (state.externalUpdate != null) return true;
  return state.downloadedVersion !== null && state.status === "downloaded";
}

export function resolveExternalUpdatePromptVisibility(input: {
  readonly externalUpdate: DesktopExternalUpdateInfo | null | undefined;
  readonly dismissedBuildId: string | null;
  readonly dictationActive: boolean;
  readonly settledAfterDictation: boolean;
}): ExternalUpdatePromptVisibility {
  const targetBuildId = input.externalUpdate?.targetBuildId ?? null;
  if (targetBuildId === null) return "hidden";
  if (input.dismissedBuildId === targetBuildId) return "hidden";
  if (input.dictationActive || !input.settledAfterDictation) {
    return "deferred-for-dictation";
  }
  return "visible";
}

function formatShortCommitHash(commitHash: string | null): string | null {
  if (commitHash === null) return null;
  const trimmed = commitHash.trim();
  if (trimmed.length === 0) return null;
  return HEX_COMMIT_PATTERN.test(trimmed) ? trimmed.slice(0, 7).toLowerCase() : trimmed;
}

export function formatDesktopExternalUpdateLabel(info: DesktopExternalUpdateInfo): string {
  const version = info.targetVersion.trim();
  const shortCommit = formatShortCommitHash(info.targetCommitHash);
  if (version.length > 0 && shortCommit !== null) {
    return `${version} (${shortCommit})`;
  }
  if (version.length > 0) return version;
  if (shortCommit !== null) return shortCommit;
  return info.targetBuildId;
}
