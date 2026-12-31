import { Consumer } from "@dictation-api/client";
import type {
  DesktopDictationContext,
  DesktopDictationLiveTranscriptEdit,
} from "@t3tools/contracts/ipc";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schedule from "effect/Schedule";
import { app, BrowserWindow, ipcMain, nativeImage, type WebContents } from "electron";
import * as DesktopAssets from "./DesktopAssets.ts";
import { DesktopDictationController, encodePngBytesIfValid } from "./DesktopDictationController.ts";
import { makeComponentLogger } from "./DesktopObservability.ts";

const eventChannel = "dictation:event";
const startChannel = "dictation:start";
const claimChannel = "dictation:claim";
const acceptChannel = "dictation:accept";
const declineChannel = "dictation:decline";
const contextChannel = "dictation:context";
const liveTranscriptEditChannel = "dictation:live_transcript_edit";
const endChannel = "dictation:end";
const moveChannel = "dictation:move";
const ackChannel = "dictation:ack";
const cancelChannel = "dictation:cancel";

const { logError } = makeComponentLogger("desktop-dictation");

function encodeApplicationIconPng(pngPath: string | null): string | null {
  if (!pngPath) return null;
  const image = nativeImage.createFromPath(pngPath);
  if (image.isEmpty()) return null;
  for (const size of [64, 48, 32]) {
    const resized = image.resize({ width: size, height: size });
    const { width, height } = resized.getSize();
    const encoded = encodePngBytesIfValid(resized.toPNG(), width, height);
    if (encoded !== null) return encoded;
  }
  return null;
}

function isValidContextInput(value: unknown): value is DesktopDictationContext | null | undefined {
  return (
    value === undefined || value === null || (typeof value === "object" && !Array.isArray(value))
  );
}

function isValidLiveTranscriptEditInput(
  value: unknown,
): value is DesktopDictationLiveTranscriptEdit {
  return (
    typeof value === "object" &&
    value !== null &&
    !Array.isArray(value) &&
    "edit_revision" in value &&
    typeof value.edit_revision === "number" &&
    "base_revision" in value &&
    typeof value.base_revision === "number" &&
    "text" in value &&
    typeof value.text === "string"
  );
}

function connectDictation(
  iconPng: string | null,
  reportError: (session: string, error: string) => void,
) {
  const listeners = new Map<number, { target: WebContents; destroyed: () => void }>();
  const controller = new DesktopDictationController({
    application: {
      id: "t3-code",
      name: app.getName(),
      icon_png: iconPng,
    },
    connect: (application, features) => Consumer.connect(application, { features }),
    send: (id, event) => {
      const target = listeners.get(id)?.target;
      if (target && !target.isDestroyed()) target.send(eventChannel, event);
    },
    reportError,
    getFocusedWindowId: () => {
      const focused = BrowserWindow.getFocusedWindow();
      if (!focused || focused.isDestroyed() || focused.webContents.isDestroyed()) return null;
      return focused.webContents.id;
    },
    hasListener: (id) => listeners.has(id),
  });

  const removeListener = (id: number) => {
    const listener = listeners.get(id);
    if (!listener) return;
    listeners.delete(id);
    listener.target.off("destroyed", listener.destroyed);
    controller.unlisten(id);
  };

  const onWindowFocus = (_event: unknown, window: BrowserWindow) => {
    if (window.isDestroyed() || window.webContents.isDestroyed()) return;
    controller.onWindowFocus(window.webContents.id);
  };

  const onWindowBlur = () => {
    controller.onWindowBlur();
  };

  const listen = (event: Electron.IpcMainEvent) => {
    const id = event.sender.id;
    if (!listeners.has(id)) {
      const destroyed = () => removeListener(id);
      listeners.set(id, { target: event.sender, destroyed });
      event.sender.once("destroyed", destroyed);
    }
    controller.listen(id);
  };

  const unlisten = (event: Electron.IpcMainEvent) => removeListener(event.sender.id);

  ipcMain.on("dictation:listen", listen);
  ipcMain.on("dictation:unlisten", unlisten);

  ipcMain.handle(startChannel, async (event, context: unknown) => {
    if (!isValidContextInput(context)) throw new Error("Invalid dictation context");
    return controller.start(event.sender.id, context);
  });

  ipcMain.handle(claimChannel, async (event, context: unknown) => {
    if (!isValidContextInput(context)) throw new Error("Invalid dictation context");
    return controller.claim(event.sender.id, context);
  });

  ipcMain.handle(acceptChannel, async (event, session: unknown, context: unknown) => {
    if (typeof session !== "string" || !isValidContextInput(context)) {
      throw new Error("Invalid dictation accept request");
    }
    return controller.accept(event.sender.id, session, context);
  });

  ipcMain.handle(declineChannel, async (event, session: unknown) => {
    if (typeof session !== "string") throw new Error("Invalid dictation decline request");
    await controller.decline(event.sender.id, session);
  });

  ipcMain.handle(contextChannel, async (event, session: unknown, context: unknown) => {
    if (typeof session !== "string" || !isValidContextInput(context)) {
      throw new Error("Invalid dictation context update");
    }
    await controller.updateContext(event.sender.id, session, context ?? null);
  });

  ipcMain.handle(liveTranscriptEditChannel, async (event, session: unknown, edit: unknown) => {
    if (typeof session !== "string" || !isValidLiveTranscriptEditInput(edit)) {
      throw new Error("Invalid dictation live transcript edit");
    }
    await controller.liveTranscriptEdit(event.sender.id, session, edit);
  });

  ipcMain.handle(endChannel, async (event, session: unknown) => {
    if (typeof session !== "string") throw new Error("Invalid dictation end request");
    return controller.end(event.sender.id, session);
  });

  ipcMain.handle(moveChannel, (event, session: unknown, context: unknown) => {
    if (typeof session !== "string" || !isValidContextInput(context)) {
      throw new Error("Invalid dictation destination");
    }
    return controller.move(event.sender.id, session, context);
  });

  ipcMain.handle(
    ackChannel,
    async (event, session: unknown, applied: unknown, message: unknown) => {
      if (
        typeof session !== "string" ||
        typeof applied !== "boolean" ||
        !(message === undefined || message === null || typeof message === "string")
      ) {
        throw new Error("Invalid dictation acknowledgement");
      }
      await controller.ack(event.sender.id, session, applied, message);
    },
  );

  ipcMain.handle(
    cancelChannel,
    async (event, session: unknown, code: unknown, message: unknown) => {
      if (
        typeof session !== "string" ||
        !(code === undefined || code === null || typeof code === "string") ||
        !(message === undefined || message === null || typeof message === "string")
      ) {
        throw new Error("Invalid dictation cancel request");
      }
      await controller.cancel(event.sender.id, session, code, message);
    },
  );

  app.on("browser-window-focus", onWindowFocus);
  app.on("browser-window-blur", onWindowBlur);

  return {
    run: () => controller.runOnce(),
    stop: () => {
      controller.stop();
      app.off("browser-window-focus", onWindowFocus);
      app.off("browser-window-blur", onWindowBlur);
      ipcMain.removeHandler(startChannel);
      ipcMain.removeHandler(claimChannel);
      ipcMain.removeHandler(acceptChannel);
      ipcMain.removeHandler(declineChannel);
      ipcMain.removeHandler(contextChannel);
      ipcMain.removeHandler(liveTranscriptEditChannel);
      ipcMain.removeHandler(endChannel);
      ipcMain.removeHandler(moveChannel);
      ipcMain.removeHandler(ackChannel);
      ipcMain.removeHandler(cancelChannel);
      ipcMain.off("dictation:listen", listen);
      ipcMain.off("dictation:unlisten", unlisten);
      for (const id of listeners.keys()) removeListener(id);
    },
  };
}

export const start = Effect.fn("DesktopDictation.start")(function* () {
  const paths = yield* (yield* DesktopAssets.DesktopAssets).iconPaths;
  const iconPng = yield* Effect.sync(() => encodeApplicationIconPng(Option.getOrNull(paths.png)));
  const runFork = Effect.runForkWith(yield* Effect.context<never>());
  const resource = yield* Effect.acquireRelease(
    Effect.sync(() =>
      connectDictation(iconPng, (session, error) => {
        runFork(logError(error, { session }));
      }),
    ),
    (resource) => Effect.sync(resource.stop),
  );
  yield* Effect.promise(resource.run).pipe(
    Effect.repeat(Schedule.spaced("2 seconds")),
    Effect.forkScoped,
  );
});
