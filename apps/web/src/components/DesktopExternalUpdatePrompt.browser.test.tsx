import { RegistryContext } from "@effect/atom-react";
import type { DesktopExternalUpdateInfo, DesktopUpdateState } from "@t3tools/contracts/ipc";
import * as AtomRegistry from "effect/reactivity/AtomRegistry";
import { describe, expect, it, vi } from "vite-plus/test";
import { page, userEvent } from "vite-plus/test/browser";

import "~/index.css";
import { fakeTimers, render, stubGlobal } from "../../test/render";
import { dictationState } from "../lib/dictationState";
import { DesktopExternalUpdatePrompt } from "./DesktopExternalUpdatePrompt";
import { DICTATION_PROMPT_SETTLE_DELAY_MS } from "./desktopExternalUpdate.logic";
import { SidebarChromeHeader } from "./sidebar/SidebarChrome";
import { SidebarProvider } from "./ui/sidebar";

function makeState(externalUpdate: DesktopExternalUpdateInfo | null): DesktopUpdateState {
  return {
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
    message: null,
    errorContext: null,
    canRetry: false,
    externalUpdate,
  };
}

function createBridgeHarness(initial: DesktopExternalUpdateInfo | null) {
  let current = makeState(initial);
  const listeners = new Set<(state: DesktopUpdateState) => void>();
  const applyExternalUpdate = vi.fn(async () => ({
    accepted: true,
    completed: true,
    state: current,
  }));
  const bridge = {
    getUpdateState: async () => current,
    onUpdateState: (listener: (state: DesktopUpdateState) => void) => {
      listeners.add(listener);
      return () => {
        listeners.delete(listener);
      };
    },
    applyExternalUpdate,
    getClientSettings: async () => null,
    setClientSettings: async () => undefined,
  };
  const emit = (next: DesktopExternalUpdateInfo | null) => {
    current = makeState(next);
    for (const listener of listeners) {
      listener(current);
    }
  };
  return { bridge, applyExternalUpdate, emit };
}

function resetDictation(dictation?: {
  readonly claiming?: boolean;
  readonly externalActive?: boolean;
}) {
  dictationState.setState({
    sessions: [],
    claiming: dictation?.claiming ?? false,
    externalActive: dictation?.externalActive ?? false,
  });
}

describe("DesktopExternalUpdatePrompt", () => {
  it("defers while dictation is active, resets on rapid restart, and opens after the settle window", async () => {
    const update: DesktopExternalUpdateInfo = {
      targetBuildId: "build-2",
      targetVersion: "0.1.18",
      targetCommitHash: "c9abe3d836e5",
      detectedAt: "2026-12-27T09:00:00.000Z",
    };
    const harness = createBridgeHarness(update);
    using _bridge = stubGlobal("desktopBridge", harness.bridge);
    resetDictation({ externalActive: true });

    const registry = AtomRegistry.make();
    using _registry = { [Symbol.dispose]: () => registry.dispose() };

    await using _screen = await render(
      <RegistryContext.Provider value={registry}>
        <DesktopExternalUpdatePrompt />
      </RegistryContext.Provider>,
      {
        // Standalone root dialog without route navigation.
        router: false,
      },
    );
    using _timers = fakeTimers();

    await expect.element(page.getByText("Update available")).not.toBeInTheDocument();

    // Dictation ends, then starts again before the 400ms settle window expires.
    dictationState.setState({ externalActive: false });
    await vi.advanceTimersByTimeAsync(DICTATION_PROMPT_SETTLE_DELAY_MS - 100);
    await expect.element(page.getByText("Update available")).not.toBeInTheDocument();

    dictationState.setState({ claiming: true });
    await vi.advanceTimersByTimeAsync(DICTATION_PROMPT_SETTLE_DELAY_MS);
    await expect.element(page.getByText("Update available")).not.toBeInTheDocument();

    // Once dictation stays quiet for the full settle window, the prompt opens.
    dictationState.setState({ claiming: false });
    await vi.advanceTimersByTimeAsync(DICTATION_PROMPT_SETTLE_DELAY_MS);
    await expect.element(page.getByText("Update available")).toBeVisible();
    await expect.element(page.getByText("0.1.18 (c9abe3d)")).toBeVisible();
  });

  it("suppresses a dismissed build until a newer build arrives and invokes applyExternalUpdate on confirm", async () => {
    const build2: DesktopExternalUpdateInfo = {
      targetBuildId: "build-2",
      targetVersion: "0.1.18",
      targetCommitHash: "c9abe3d",
      detectedAt: "2026-12-27T09:00:00.000Z",
    };
    const build3: DesktopExternalUpdateInfo = {
      targetBuildId: "build-3",
      targetVersion: "0.1.19",
      targetCommitHash: "deadbeef",
      detectedAt: "2026-12-27T09:05:00.000Z",
    };
    const harness = createBridgeHarness(build2);
    using _bridge = stubGlobal("desktopBridge", harness.bridge);
    resetDictation();

    const registry = AtomRegistry.make();
    using _registry = { [Symbol.dispose]: () => registry.dispose() };

    await using _screen = await render(
      <RegistryContext.Provider value={registry}>
        <DesktopExternalUpdatePrompt />
      </RegistryContext.Provider>,
      {
        // Standalone root dialog without route navigation.
        router: false,
      },
    );

    await expect.element(page.getByText("Update available")).toBeVisible();
    await userEvent.click(page.getByRole("button", { name: "Later" }));
    await expect.element(page.getByText("Update available")).not.toBeInTheDocument();

    harness.emit(build3);
    await expect.element(page.getByText("Update available")).toBeVisible();
    await expect.element(page.getByText("0.1.19 (deadbee)")).toBeVisible();

    await userEvent.click(page.getByRole("button", { name: "Update now" }));
    expect(harness.applyExternalUpdate).toHaveBeenCalledOnce();
  });

  it("renders the top-right sidebar header update icon only when ready and relaunches after popup dismissal", async () => {
    const update: DesktopExternalUpdateInfo = {
      targetBuildId: "build-2",
      targetVersion: "0.1.18",
      targetCommitHash: "c9abe3d836e5",
      detectedAt: "2026-12-27T09:00:00.000Z",
    };
    const harness = createBridgeHarness(null);
    using _bridge = stubGlobal("desktopBridge", harness.bridge);
    resetDictation();

    const registry = AtomRegistry.make();
    using _registry = { [Symbol.dispose]: () => registry.dispose() };

    await using screen = await render(
      <RegistryContext.Provider value={registry}>
        <SidebarProvider>
          <SidebarChromeHeader isElectron />
          <DesktopExternalUpdatePrompt />
        </SidebarProvider>
      </RegistryContext.Provider>,
    );

    await expect
      .element(screen.getByRole("button", { name: /Update available/ }))
      .not.toBeInTheDocument();

    harness.emit(update);
    await expect.element(page.getByText("Update available")).toBeVisible();
    await userEvent.click(page.getByRole("button", { name: "Later" }));
    await expect.element(page.getByText("Update available")).not.toBeInTheDocument();

    const headerButton = screen.getByRole("button", {
      name: "Update available (0.1.18 (c9abe3d))",
    });
    await expect.element(headerButton).toBeVisible();
    await userEvent.click(headerButton);
    expect(harness.applyExternalUpdate).toHaveBeenCalledOnce();
  });
});
