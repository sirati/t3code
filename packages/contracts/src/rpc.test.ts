import { describe, expect, it } from "vite-plus/test";
import * as Exit from "effect/Exit";
import * as Schema from "effect/Schema";

import { AssetCreateUrlResult, AttachmentCreateUploadUrlResult } from "./assets.ts";
import { ORCHESTRATION_V2_WS_METHODS } from "./orchestrationV2.ts";
import { classifyRpcLane, QUIC_RPC_LANE_PRIORITIES, QUIC_RPC_LANES } from "./quicTransport.ts";
import { WS_METHODS, WsRpcGroup } from "./rpc.ts";

describe("WebSocket RPC contracts", () => {
  it("only accepts asset and upload URLs on their own server routes", () => {
    const decodeAsset = Schema.decodeUnknownExit(AssetCreateUrlResult);
    const decodeUpload = Schema.decodeUnknownExit(AttachmentCreateUploadUrlResult);
    const expiresAt = 10_000;

    expect(
      Exit.isSuccess(
        decodeAsset({ relativeUrl: "/api/assets/token.sig/my%20file.png", expiresAt }),
      ),
    ).toBe(true);
    expect(
      Exit.isSuccess(
        decodeUpload({
          relativeUrl: "/api/attachments/upload/token.sig",
          expiresAt,
          attachmentId: "attachment",
        }),
      ),
    ).toBe(true);

    for (const relativeUrl of [
      "data:text/plain,hello",
      "file:///tmp/document",
      "https://other.example/document",
      "//other.example/document",
      "/api/assets/token/../../../other",
    ]) {
      expect(Exit.isFailure(decodeAsset({ relativeUrl, expiresAt }))).toBe(true);
      expect(
        Exit.isFailure(decodeUpload({ relativeUrl, expiresAt, attachmentId: "attachment" })),
      ).toBe(true);
    }
  });

  it("rejects server-internal commands sent to dispatchCommand", () => {
    const dispatchCommand = WsRpcGroup.requests.get(ORCHESTRATION_V2_WS_METHODS.dispatchCommand);
    if (dispatchCommand === undefined) throw new Error("dispatchCommand is not registered");
    const decode = Schema.decodeUnknownExit(dispatchCommand.payloadSchema);

    expect(
      Exit.isFailure(
        decode({
          type: "checkpoint.rollback.fail",
          commandId: "forged-rollback-failure",
          threadId: "thread-1",
          requestId: "rollback-1",
          message: "Forged failure.",
        }),
      ),
    ).toBe(true);
    expect(
      Exit.isSuccess(
        decode({
          type: "checkpoint.rollback",
          commandId: "rollback-1",
          threadId: "thread-1",
          scopeId: "scope-1",
          checkpointId: "checkpoint-1",
        }),
      ),
    ).toBe(true);
  });

  it("lets the server pick a new worktree's folder", () => {
    const createWorktree = WsRpcGroup.requests.get(WS_METHODS.vcsCreateWorktree);
    if (createWorktree === undefined) throw new Error("vcs.createWorktree is not registered");
    const decode = Schema.decodeUnknownExit(createWorktree.payloadSchema);
    const request = { cwd: "/repo", refName: "main", newRefName: "feature/x" };

    expect(Exit.isSuccess(decode({ ...request, path: null }))).toBe(true);
    expect(Exit.isFailure(decode({ ...request, path: "/repo/.git/hooks" }))).toBe(true);
  });

  it("classifies every method in WsRpcGroup onto a logical QUIC RPC lane", () => {
    const allTags = Array.from(WsRpcGroup.requests.keys());
    expect(allTags.length).toBeGreaterThan(0);

    for (const tag of allTags) {
      const lane = classifyRpcLane(tag);
      expect(QUIC_RPC_LANES).toContain(lane);
      expect(QUIC_RPC_LANE_PRIORITIES[lane]).toBeGreaterThan(0);
    }

    // Spot-check critical priority separation invariants across all 7 lanes.
    expect(classifyRpcLane(ORCHESTRATION_V2_WS_METHODS.dispatchCommand)).toBe("rpc-actions");
    expect(classifyRpcLane(WS_METHODS.serverProbe)).toBe("rpc-actions");
    expect(classifyRpcLane("issues.create")).toBe("rpc-actions");
    expect(classifyRpcLane("provider.auth.respond")).toBe("rpc-actions");
    expect(classifyRpcLane("provider.chatgpt.import-profile")).toBe("rpc-actions");
    expect(classifyRpcLane("terminal.open")).toBe("rpc-actions");
    expect(classifyRpcLane(WS_METHODS.subscribeServerConfig)).toBe("rpc-config");
    expect(classifyRpcLane("server.getConfig")).toBe("rpc-config");
    expect(classifyRpcLane("workspaceProfiles.subscribeThreadStates")).toBe("rpc-config");
    expect(classifyRpcLane(ORCHESTRATION_V2_WS_METHODS.subscribeShell)).toBe("rpc-shell");
    expect(classifyRpcLane(ORCHESTRATION_V2_WS_METHODS.subscribeThread)).toBe("rpc-thread");
    expect(classifyRpcLane("agentCity.postboxSubscribe")).toBe("rpc-thread");
    expect(classifyRpcLane(WS_METHODS.terminalAttach)).toBe("rpc-terminal");
    expect(classifyRpcLane(WS_METHODS.terminalWrite)).toBe("rpc-terminal");
    expect(classifyRpcLane(ORCHESTRATION_V2_WS_METHODS.getThreadProjection)).toBe("rpc-reads");
    expect(classifyRpcLane("issues.comments")).toBe("rpc-reads");
    expect(classifyRpcLane("issues.linkedThreads")).toBe("rpc-reads");
    expect(classifyRpcLane("sourceControl.starred")).toBe("rpc-reads");
    expect(classifyRpcLane(WS_METHODS.subscribeResourceTelemetry)).toBe("rpc-telemetry");
    expect(classifyRpcLane("pullRequests.subscribeRefreshes")).toBe("rpc-telemetry");
    expect(classifyRpcLane("server.getDatabaseStorage")).toBe("rpc-telemetry");

    // Fallback classification for future methods.
    expect(classifyRpcLane("future.unknownRead")).toBe("rpc-reads");
    expect(classifyRpcLane("future.createThing")).toBe("rpc-actions");
    expect(classifyRpcLane("subscribeFutureThing")).toBe("rpc-telemetry");
    expect(classifyRpcLane("future.subscribe")).toBe("rpc-telemetry");
  });
});
