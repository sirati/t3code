import { describe, expect, it } from "vite-plus/test";

import {
  ASYNC_INBOX_LISTENER_ID_PARAM,
  ASYNC_INBOX_WAIT_PATH,
  filterActiveBackgroundTasks,
  isAsyncInboxListenerCommand,
  isPassiveBackgroundTask,
} from "./asyncInboxListener.ts";

describe("asyncInboxListener", () => {
  const realWaitUrl =
    `http://127.0.0.1:3773${ASYNC_INBOX_WAIT_PATH}` +
    `?threadId=thread%3Amain-1&${ASYNC_INBOX_LISTENER_ID_PARAM}=inbx_0123456789abcdef01234567&token=abc123XYZ_-token`;

  it("matches T3 async inbox listener commands across common shell forms", () => {
    expect(isAsyncInboxListenerCommand(`curl -sS --no-buffer '${realWaitUrl}'`)).toBe(true);
    expect(isAsyncInboxListenerCommand(`curl -sS --no-buffer "${realWaitUrl}"`)).toBe(true);
    expect(isAsyncInboxListenerCommand(`curl -sS ${realWaitUrl}`)).toBe(true);
    expect(
      isAsyncInboxListenerCommand(
        `/bin/bash -lc "curl -sS --no-buffer 'http://[::1]:4321/api/internal/async-inbox/wait?inbox_listener_id=inbx_deadbeef&threadId=t1&token=tok'"`,
      ),
    ).toBe(true);
    expect(
      isAsyncInboxListenerCommand(
        "https://localhost:8443/api/internal/async-inbox/wait?token=tok&inbox_listener_id=inbx_999&threadId=t1",
      ),
    ).toBe(true);
  });

  it("never false-positives on normal shell commands or unrelated curl calls", () => {
    expect(isAsyncInboxListenerCommand(null)).toBe(false);
    expect(isAsyncInboxListenerCommand(undefined)).toBe(false);
    expect(isAsyncInboxListenerCommand("")).toBe(false);
    expect(isAsyncInboxListenerCommand("pnpm test")).toBe(false);
    expect(isAsyncInboxListenerCommand("curl -sS http://127.0.0.1:3773/api/health")).toBe(false);
    expect(
      isAsyncInboxListenerCommand(
        "curl -sS 'http://127.0.0.1:3773/api/other/wait?inbox_listener_id=inbx_123'",
      ),
    ).toBe(false);
    expect(
      isAsyncInboxListenerCommand(
        "curl -sS 'http://127.0.0.1:3773/api/internal/async-inbox/wait?threadId=t1&token=tok'",
      ),
    ).toBe(false);
    expect(
      isAsyncInboxListenerCommand(
        "curl -sS 'http://127.0.0.1:3773/api/internal/async-inbox/wait?threadId=t1&inbox_listener_id='",
      ),
    ).toBe(false);
    expect(
      isAsyncInboxListenerCommand(
        "curl -sS 'http://127.0.0.1:3773/api/internal/async-inbox/wait?foo=inbox_listener_id=inbx_123'",
      ),
    ).toBe(false);
    expect(
      isAsyncInboxListenerCommand(
        "rg -n '/api/internal/async-inbox/wait' apps/ && rg -n 'inbox_listener_id=' apps/",
      ),
    ).toBe(false);
  });

  it("detects and filters passive background tasks across command, detail, description, and title", () => {
    const passiveByCommand = {
      taskId: "t-cmd",
      command: `curl -sS --no-buffer '${realWaitUrl}'`,
      description: "Listen for inbox",
    };
    const passiveByDetail = {
      taskId: "t-detail",
      detail: `curl -sS '${realWaitUrl}'`,
    };
    const passiveByDescription = {
      taskId: "t-desc",
      description: `curl -sS --no-buffer '${realWaitUrl}'`,
    };
    const passiveByTitle = {
      taskId: "t-title",
      title: `curl -sS --no-buffer '${realWaitUrl}'`,
    };
    const realCommand = {
      taskId: "t-real",
      command: "pnpm test",
      description: "Run unit tests",
    };

    expect(isPassiveBackgroundTask(null)).toBe(false);
    expect(isPassiveBackgroundTask(undefined)).toBe(false);
    expect(isPassiveBackgroundTask(passiveByCommand)).toBe(true);
    expect(isPassiveBackgroundTask(passiveByDetail)).toBe(true);
    expect(isPassiveBackgroundTask(passiveByDescription)).toBe(true);
    expect(isPassiveBackgroundTask(passiveByTitle)).toBe(true);
    expect(isPassiveBackgroundTask(realCommand)).toBe(false);

    expect(
      filterActiveBackgroundTasks([
        passiveByCommand,
        realCommand,
        passiveByDetail,
        passiveByDescription,
        passiveByTitle,
      ]),
    ).toEqual([realCommand]);
  });
});
