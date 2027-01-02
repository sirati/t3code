import type { DesktopExternalUpdateInfo, DesktopUpdateState } from "@t3tools/contracts/ipc";
import { describe, expect, it } from "vite-plus/test";

import type { DictationSessionView } from "../lib/dictationState";
import {
  formatDesktopExternalUpdateLabel,
  hasReadyTopbarDesktopUpdate,
  isDictationActiveForUpdatePrompt,
  resolveExternalUpdatePromptVisibility,
} from "./desktopExternalUpdate.logic";

const baseUpdateState: DesktopUpdateState = {
  enabled: false,
  status: "disabled",
  channel: "latest",
  currentVersion: "0.1.17",
  hostArch: "arm64",
  appArch: "arm64",
  runningUnderArm64Translation: false,
  availableVersion: null,
  downloadedVersion: null,
  releaseNotes: [],
  omittedReleaseCount: 0,
  downloadPercent: null,
  checkedAt: null,
  message: "Automatic updates are not available because no update feed is configured.",
  errorContext: null,
  canRetry: false,
};

const sampleExternalUpdate: DesktopExternalUpdateInfo = {
  targetBuildId: "build-2",
  targetVersion: "0.1.18",
  targetCommitHash: "c9abe3d836e55b2b157168178752b26e535c9656",
  detectedAt: "2026-12-27T09:00:00.000Z",
};

const sampleSession: DictationSessionView = {
  session: "session-1",
  provider: "apple",
  features: [],
  targetId: null,
  owned: true,
  canMove: false,
  moving: false,
  ending: false,
  endRejectedNotice: null,
  phase: "capturing",
  status: { phase: "capturing", state: "listening", stalled: false },
  statusUpdatedAt: 0,
  liveTranscript: null,
  rendersLivePreviewInline: false,
  visualizationSupported: false,
  endIntentSupported: false,
};

describe("desktopExternalUpdate.logic", () => {
  it("treats sessions, claiming, and externalActive as active dictation", () => {
    expect(
      isDictationActiveForUpdatePrompt({
        sessions: [],
        claiming: false,
        externalActive: false,
      }),
    ).toBe(false);
    expect(
      isDictationActiveForUpdatePrompt({
        sessions: [sampleSession],
        claiming: false,
        externalActive: false,
      }),
    ).toBe(true);
    expect(
      isDictationActiveForUpdatePrompt({
        sessions: [],
        claiming: true,
        externalActive: false,
      }),
    ).toBe(true);
    expect(
      isDictationActiveForUpdatePrompt({
        sessions: [],
        claiming: false,
        externalActive: true,
      }),
    ).toBe(true);
  });

  it("defers the prompt while dictating or settling, suppresses dismissed builds, and re-prompts for newer builds", () => {
    expect(
      resolveExternalUpdatePromptVisibility({
        externalUpdate: null,
        dismissedBuildId: null,
        dictationActive: false,
        settledAfterDictation: true,
      }),
    ).toBe("hidden");

    expect(
      resolveExternalUpdatePromptVisibility({
        externalUpdate: sampleExternalUpdate,
        dismissedBuildId: null,
        dictationActive: true,
        settledAfterDictation: false,
      }),
    ).toBe("deferred-for-dictation");

    expect(
      resolveExternalUpdatePromptVisibility({
        externalUpdate: sampleExternalUpdate,
        dismissedBuildId: null,
        dictationActive: false,
        settledAfterDictation: false,
      }),
    ).toBe("deferred-for-dictation");

    expect(
      resolveExternalUpdatePromptVisibility({
        externalUpdate: sampleExternalUpdate,
        dismissedBuildId: null,
        dictationActive: false,
        settledAfterDictation: true,
      }),
    ).toBe("visible");

    // Dismissing suppresses the same build while the top-right header update icon stays visible.
    expect(
      resolveExternalUpdatePromptVisibility({
        externalUpdate: sampleExternalUpdate,
        dismissedBuildId: "build-2",
        dictationActive: false,
        settledAfterDictation: true,
      }),
    ).toBe("hidden");
    expect(
      hasReadyTopbarDesktopUpdate({ ...baseUpdateState, externalUpdate: sampleExternalUpdate }),
    ).toBe(true);

    // A newer buildId becomes eligible to prompt again.
    expect(
      resolveExternalUpdatePromptVisibility({
        externalUpdate: { ...sampleExternalUpdate, targetBuildId: "build-3" },
        dismissedBuildId: "build-2",
        dictationActive: false,
        settledAfterDictation: true,
      }),
    ).toBe("visible");
  });

  it("detects ready topbar desktop updates for both external and downloaded updates", () => {
    expect(hasReadyTopbarDesktopUpdate(null)).toBe(false);
    expect(hasReadyTopbarDesktopUpdate(baseUpdateState)).toBe(false);
    expect(
      hasReadyTopbarDesktopUpdate({
        ...baseUpdateState,
        enabled: true,
        status: "available",
        availableVersion: "0.1.18",
      }),
    ).toBe(false);
    expect(
      hasReadyTopbarDesktopUpdate({
        ...baseUpdateState,
        enabled: true,
        status: "downloaded",
        availableVersion: "0.1.18",
        downloadedVersion: "0.1.18",
      }),
    ).toBe(true);
    expect(
      hasReadyTopbarDesktopUpdate({
        ...baseUpdateState,
        status: "disabled",
        externalUpdate: sampleExternalUpdate,
      }),
    ).toBe(true);
  });

  it("formats concise version and commit labels", () => {
    expect(formatDesktopExternalUpdateLabel(sampleExternalUpdate)).toBe("0.1.18 (c9abe3d)");
    expect(
      formatDesktopExternalUpdateLabel({
        ...sampleExternalUpdate,
        targetCommitHash: null,
      }),
    ).toBe("0.1.18");
    expect(
      formatDesktopExternalUpdateLabel({
        ...sampleExternalUpdate,
        targetVersion: "",
      }),
    ).toBe("c9abe3d");
    expect(
      formatDesktopExternalUpdateLabel({
        ...sampleExternalUpdate,
        targetVersion: "",
        targetCommitHash: null,
      }),
    ).toBe("build-2");
  });
});
