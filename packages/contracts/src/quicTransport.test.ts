import { describe, expect, it } from "@effect/vitest";

import { classifyRpcChannelAffiliation } from "./quicTransport.ts";

describe("classifyRpcChannelAffiliation", () => {
  it("classifies all 5 global purposes when no threadId is present or method is explicitly global", () => {
    // control
    expect(classifyRpcChannelAffiliation("server.probe", {})).toEqual({
      scope: "global",
      purpose: "control",
      lane: "rpc-actions",
    });
    expect(
      classifyRpcChannelAffiliation("orchestration.launchThread", { projectId: "p-1" }),
    ).toEqual({
      scope: "global",
      purpose: "control",
      lane: "rpc-actions",
    });
    expect(
      classifyRpcChannelAffiliation("orchestration.dispatchCommand", {
        command: { type: "project.create", projectId: "p-1" },
      }),
    ).toEqual({
      scope: "global",
      purpose: "control",
      lane: "rpc-actions",
    });
    // agentCity.routeMessage is explicitly global control even if a threadId-like field exists
    expect(
      classifyRpcChannelAffiliation("agentCity.routeMessage", {
        cityId: "city-1",
        threadId: "ignored-thread",
      }),
    ).toEqual({
      scope: "global",
      purpose: "control",
      lane: "rpc-actions",
    });

    // config
    expect(classifyRpcChannelAffiliation("server.getConfig", {})).toEqual({
      scope: "global",
      purpose: "config",
      lane: "rpc-config",
    });
    expect(classifyRpcChannelAffiliation("subscribeServerConfig", {})).toEqual({
      scope: "global",
      purpose: "config",
      lane: "rpc-config",
    });
    expect(
      classifyRpcChannelAffiliation("workspaceProfiles.subscribeThreadStates", {
        threadId: "t-1",
      }),
    ).toEqual({
      scope: "global",
      purpose: "config",
      lane: "rpc-config",
    });

    // shell
    expect(classifyRpcChannelAffiliation("orchestration.subscribeShell", {})).toEqual({
      scope: "global",
      purpose: "shell",
      lane: "rpc-shell",
    });
    expect(classifyRpcChannelAffiliation("orchestration.getArchivedShellSnapshot", {})).toEqual({
      scope: "global",
      purpose: "shell",
      lane: "rpc-shell",
    });
    expect(classifyRpcChannelAffiliation("orchestration.searchThreads", { query: "foo" })).toEqual({
      scope: "global",
      purpose: "shell",
      lane: "rpc-reads",
    });
    expect(
      classifyRpcChannelAffiliation("orchestration.getOlderSettledThreads", { limit: 20 }),
    ).toEqual({
      scope: "global",
      purpose: "shell",
      lane: "rpc-reads",
    });

    // reads
    expect(classifyRpcChannelAffiliation("projects.readFile", { path: "README.md" })).toEqual({
      scope: "global",
      purpose: "reads",
      lane: "rpc-reads",
    });
    expect(classifyRpcChannelAffiliation("pullRequests.list", { projectId: "p-1" })).toEqual({
      scope: "global",
      purpose: "reads",
      lane: "rpc-reads",
    });

    // telemetry
    expect(classifyRpcChannelAffiliation("workflows.counts", {})).toEqual({
      scope: "global",
      purpose: "telemetry",
      lane: "rpc-telemetry",
    });
    expect(classifyRpcChannelAffiliation("subscribeResourceTelemetry", {})).toEqual({
      scope: "global",
      purpose: "telemetry",
      lane: "rpc-telemetry",
    });
    expect(classifyRpcChannelAffiliation("server.reportClientActivity", {})).toEqual({
      scope: "global",
      purpose: "telemetry",
      lane: "rpc-actions",
    });
  });

  it("classifies all 4 chat purposes and extracts threadId, ownerThreadId, toThreadId, and command.threadId", () => {
    // control
    expect(
      classifyRpcChannelAffiliation("orchestration.dispatchCommand", {
        command: { type: "thread.turn.start", threadId: "thread-cmd-1" },
      }),
    ).toEqual({
      scope: "chat",
      purpose: "control",
      threadId: "thread-cmd-1",
      lane: "rpc-actions",
    });
    expect(
      classifyRpcChannelAffiliation("orchestration.forceStopThread", { threadId: "thread-stop-1" }),
    ).toEqual({
      scope: "chat",
      purpose: "control",
      threadId: "thread-stop-1",
      lane: "rpc-actions",
    });
    expect(
      classifyRpcChannelAffiliation("agentCity.mailboxSend", { toThreadId: "thread-mail-1" }),
    ).toEqual({
      scope: "chat",
      purpose: "control",
      threadId: "thread-mail-1",
      lane: "rpc-actions",
    });

    // stream
    expect(
      classifyRpcChannelAffiliation("orchestration.subscribeThread", { threadId: "thread-sub-1" }),
    ).toEqual({
      scope: "chat",
      purpose: "stream",
      threadId: "thread-sub-1",
      lane: "rpc-thread",
    });
    expect(
      classifyRpcChannelAffiliation("agentCity.postboxSubscribe", {
        ownerThreadId: "thread-owner-1",
      }),
    ).toEqual({
      scope: "chat",
      purpose: "stream",
      threadId: "thread-owner-1",
      lane: "rpc-thread",
    });

    // ports
    expect(
      classifyRpcChannelAffiliation("terminal.write", { threadId: "thread-term-1", data: "ls\n" }),
    ).toEqual({
      scope: "chat",
      purpose: "ports",
      threadId: "thread-term-1",
      lane: "rpc-terminal",
    });
    expect(
      classifyRpcChannelAffiliation("preview.resize", { threadId: "thread-prev-1", width: 800 }),
    ).toEqual({
      scope: "chat",
      purpose: "ports",
      threadId: "thread-prev-1",
      lane: "rpc-actions",
    });
    expect(classifyRpcChannelAffiliation("device.action", { threadId: "thread-dev-1" })).toEqual({
      scope: "chat",
      purpose: "ports",
      threadId: "thread-dev-1",
      lane: "rpc-actions",
    });

    // history
    expect(
      classifyRpcChannelAffiliation("orchestration.getTurnDiff", { threadId: "thread-diff-1" }),
    ).toEqual({
      scope: "chat",
      purpose: "history",
      threadId: "thread-diff-1",
      lane: "rpc-reads",
    });
    expect(
      classifyRpcChannelAffiliation("agentCity.postboxGetState", {
        ownerThreadId: "thread-postbox-1",
      }),
    ).toEqual({
      scope: "chat",
      purpose: "history",
      threadId: "thread-postbox-1",
      lane: "rpc-reads",
    });
    expect(
      classifyRpcChannelAffiliation("orchestration.searchThread", { threadId: "thread-search-1" }),
    ).toEqual({
      scope: "chat",
      purpose: "history",
      threadId: "thread-search-1",
      lane: "rpc-reads",
    });
  });

  it("falls back to global when threadId is empty, whitespace, or exceeds 256 UTF-8 bytes", () => {
    expect(classifyRpcChannelAffiliation("orchestration.getTurnDiff", { threadId: "   " })).toEqual(
      {
        scope: "global",
        purpose: "reads",
        lane: "rpc-reads",
      },
    );
    expect(
      classifyRpcChannelAffiliation("orchestration.getTurnDiff", {
        threadId: "x".repeat(257),
      }),
    ).toEqual({
      scope: "global",
      purpose: "reads",
      lane: "rpc-reads",
    });
    // Multi-byte UTF-8 check: 65 four-byte emojis = 260 bytes > 256
    expect(
      classifyRpcChannelAffiliation("orchestration.getTurnDiff", {
        threadId: "🚀".repeat(65),
      }),
    ).toEqual({
      scope: "global",
      purpose: "reads",
      lane: "rpc-reads",
    });
  });
});
