import type { ReactElement, ReactNode } from "react";
import { expect, it, vi } from "vite-plus/test";

const renderSpy = vi.fn();

vi.mock("./appInit", () => ({
  startAppServices: () => ({
    load: async () => {},
    routesById: { "/_chat": {} },
    state: { location: { pathname: "/" } },
    getMatchedRoutes: () => ({ matchedRoutes: [] }),
    loadRouteChunk: () => Promise.resolve(),
  }),
}));
vi.mock("./AppRoot", () => ({ AppRoot: () => null }));
vi.mock("./cloud/publicConfig", () => ({
  resolveCloudPublicConfig: () => ({}),
  hasCloudPublicConfig: () => false,
}));
vi.mock("./components/ui/toast", () => ({ toastManager: { add: vi.fn() } }));
vi.mock("./i18n/runtime", () => ({ whenLocaleReady: async () => {} }));
vi.mock("react-dom/client", () => ({
  default: { createRoot: () => ({ render: renderSpy }) },
}));

// Boots the entry in a fresh page that shares the tab's sessionStorage, as a reload does.
async function bootThenFailLazyChunk(sessionStorage: Map<string, string>) {
  vi.resetModules();
  const reload = vi.fn().mockName("location.reload");
  const page = Object.assign(new EventTarget(), {
    sessionStorage: {
      getItem: (key: string) => sessionStorage.get(key) ?? null,
      setItem: (key: string, value: string) => sessionStorage.set(key, value),
      removeItem: (key: string) => sessionStorage.delete(key),
    },
    location: { reload },
  });
  vi.stubGlobal("window", page);
  vi.stubGlobal("document", { getElementById: () => ({}) });
  try {
    const { boot } = await import("./bootstrap");
    await boot;
    page.dispatchEvent(new Event("vite:preloadError", { cancelable: true }));
    return reload;
  } finally {
    vi.unstubAllGlobals();
  }
}

it("reloads only once when a lazy chunk fails after every boot", async () => {
  const sessionStorage = new Map<string, string>();

  expect(await bootThenFailLazyChunk(sessionStorage)).toHaveBeenCalledTimes(1);
  expect(await bootThenFailLazyChunk(sessionStorage)).not.toHaveBeenCalled();
});

it("releases the early hosted connection when the main module takes over", async () => {
  vi.resetModules();
  const main = Promise.withResolvers<{ startup: Promise<void> }>();
  const started = Promise.withResolvers<void>();
  const release = vi.fn();
  vi.doMock("./main", () => main.promise);
  vi.doMock("./lib/telemetryFleet", () => ({
    startTelemetry() {
      started.resolve();
      return release;
    },
  }));
  vi.stubEnv("VITE_HOSTED_APP_CHANNEL", "latest");
  vi.stubEnv("VITE_HTTP_URL", "");
  vi.stubEnv("VITE_WS_URL", "");
  vi.stubGlobal(
    "window",
    Object.assign(new EventTarget(), { location: new URL("https://app.t3.codes/env/thread") }),
  );
  try {
    const { boot } = await import("./bootstrap");
    await started.promise;
    expect(release).not.toHaveBeenCalled();
    main.resolve({ startup: Promise.resolve() });
    await boot;
    expect(release).toHaveBeenCalledOnce();
  } finally {
    main.resolve({ startup: Promise.resolve() });
    vi.doUnmock("./lib/telemetryFleet");
    vi.doUnmock("./main");
    vi.unstubAllGlobals();
    vi.unstubAllEnvs();
  }
});

it("starts broker dictation target routing and mounts indicators inside AppRoot without HMR", async () => {
  vi.resetModules();
  renderSpy.mockClear();
  const unsubscribe = vi.fn();
  const onEvent = vi.fn(() => unsubscribe);
  const page = Object.assign(new EventTarget(), {
    desktopBridge: {
      dictation: {
        onEvent,
        start: vi.fn(async () => ({ ok: false as const, code: "disconnected", message: "" })),
        claim: vi.fn(async () => ({ ok: false as const, code: "disconnected", message: "" })),
        accept: vi.fn(async () => ({ ok: false as const, code: "disconnected", message: "" })),
        decline: vi.fn(async () => {}),
        updateContext: vi.fn(async () => {}),
        liveTranscriptEdit: vi.fn(async () => {}),
        end: vi.fn(async () => ({ accepted: false })),
        move: vi.fn(async () => 1),
        ack: vi.fn(async () => {}),
        cancel: vi.fn(async () => {}),
      },
    },
    sessionStorage: {
      getItem: () => null,
      setItem: () => {},
      removeItem: () => {},
    },
    location: { reload: vi.fn() },
  });
  vi.stubGlobal("window", page);
  vi.stubGlobal("document", { getElementById: () => ({}) });
  try {
    const { AppRoot } = await import("./AppRoot");
    const { startup } = await import("./main");
    await startup;
    await vi.waitFor(
      () => {
        expect(onEvent).toHaveBeenCalledTimes(1);
      },
      { timeout: 5000 },
    );
    // DictationIndicators calls gt-react hooks and must mount inside AppRoot's I18nProvider.
    const rootTree = renderSpy.mock.calls[0]?.[0] as ReactElement<{ children?: ReactNode }>;
    const appElement = rootTree.props.children as ReactElement<{ children?: ReactNode }>;
    expect(appElement.type).toBe(AppRoot);
    expect(appElement.props.children).toBeTruthy();
  } finally {
    vi.unstubAllGlobals();
  }
});
