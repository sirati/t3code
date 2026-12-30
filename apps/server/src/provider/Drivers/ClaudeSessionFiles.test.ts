import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";

import {
  encodeClaudeProjectDirectoryName,
  migrateClaudeSessionWorkspace,
} from "./ClaudeSessionFiles.ts";

const SESSION_ID = "11111111-1111-4111-8111-111111111111";

it("encodes short and >200-char Claude project directory names matching the SDK", () => {
  expect(encodeClaudeProjectDirectoryName("/home/user/my_project.v1")).toBe(
    "-home-user-my-project-v1",
  );
  const longCwd = `/workspace/${"segment/".repeat(35)}leaf`;
  const encoded = encodeClaudeProjectDirectoryName(longCwd);
  expect(encoded.startsWith(`${longCwd.replace(/[^a-zA-Z0-9]/g, "-").slice(0, 200)}-`)).toBe(true);
  expect(encoded.length).toBeGreaterThan(201);
  expect(encodeClaudeProjectDirectoryName(longCwd)).toBe(encoded);
  expect(encodeClaudeProjectDirectoryName(`${longCwd}-2`)).not.toBe(encoded);
});

it.layer(NodeServices.layer)("migrateClaudeSessionWorkspace", (it) => {
  it.effect(
    "moves transcript jsonl and sidecar directory without modifying bytes, even after fromCwd is removed",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const root = yield* fs.makeTempDirectoryScoped({ prefix: "t3-claude-migrate-" });
        const configDir = path.join(root, "claude-config");
        const fromCwd = path.join(root, "deleted-scratch-folder");
        const toCwd = path.join(root, "real-project");
        yield* fs.makeDirectory(toCwd, { recursive: true });
        const realRoot = yield* fs.realPath(root);
        const realTo = yield* fs.realPath(toCwd);
        const sourceDir = path.join(
          configDir,
          "projects",
          encodeClaudeProjectDirectoryName(path.join(realRoot, "deleted-scratch-folder")),
        );
        const targetDir = path.join(
          configDir,
          "projects",
          encodeClaudeProjectDirectoryName(realTo),
        );
        const sourceFile = path.join(sourceDir, `${SESSION_ID}.jsonl`);
        const sourceSubagentFile = path.join(sourceDir, SESSION_ID, "subagents", "agent-1.jsonl");
        yield* fs.makeDirectory(path.dirname(sourceSubagentFile), { recursive: true });

        const transcript = `{"type":"user","cwd":${JSON.stringify(fromCwd)},"message":{"role":"user","content":"hello"},"sessionId":"${SESSION_ID}"}\n`;
        yield* fs.writeFileString(sourceFile, transcript);
        yield* fs.writeFileString(sourceSubagentFile, `{"type":"assistant","content":"child"}\n`);

        const migrated = yield* migrateClaudeSessionWorkspace({
          claudeConfigDir: configDir,
          sessionId: SESSION_ID,
          fromCwd,
          toCwd,
        });
        expect(migrated).toBe(true);
        expect(yield* fs.exists(sourceFile)).toBe(false);
        expect(yield* fs.exists(path.join(sourceDir, SESSION_ID))).toBe(false);
        expect(yield* fs.readFileString(path.join(targetDir, `${SESSION_ID}.jsonl`))).toBe(
          transcript,
        );
        expect(
          yield* fs.readFileString(path.join(targetDir, SESSION_ID, "subagents", "agent-1.jsonl")),
        ).toBe(`{"type":"assistant","content":"child"}\n`);
      }),
  );

  it.effect("never clobbers an existing target transcript and no-ops when source is absent", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const root = yield* fs.makeTempDirectoryScoped({ prefix: "t3-claude-noclash-" });
      const configDir = path.join(root, "claude-config");
      const fromCwd = path.join(root, "proj-a");
      const toCwd = path.join(root, "proj-b");
      yield* fs.makeDirectory(fromCwd, { recursive: true });
      yield* fs.makeDirectory(toCwd, { recursive: true });
      const realFrom = yield* fs.realPath(fromCwd);
      const realTo = yield* fs.realPath(toCwd);
      const sourceDir = path.join(
        configDir,
        "projects",
        encodeClaudeProjectDirectoryName(realFrom),
      );
      const targetDir = path.join(configDir, "projects", encodeClaudeProjectDirectoryName(realTo));
      yield* fs.makeDirectory(sourceDir, { recursive: true });
      yield* fs.makeDirectory(targetDir, { recursive: true });

      const missing = yield* migrateClaudeSessionWorkspace({
        claudeConfigDir: configDir,
        sessionId: SESSION_ID,
        fromCwd,
        toCwd,
      });
      expect(missing).toBe(false);

      const sourceFile = path.join(sourceDir, `${SESSION_ID}.jsonl`);
      const targetFile = path.join(targetDir, `${SESSION_ID}.jsonl`);
      yield* fs.writeFileString(sourceFile, `{"source":true}\n`);
      yield* fs.writeFileString(targetFile, `{"existingTarget":true}\n`);

      const clobbered = yield* migrateClaudeSessionWorkspace({
        claudeConfigDir: configDir,
        sessionId: SESSION_ID,
        fromCwd,
        toCwd,
      });
      expect(clobbered).toBe(false);
      expect(yield* fs.readFileString(sourceFile)).toBe(`{"source":true}\n`);
      expect(yield* fs.readFileString(targetFile)).toBe(`{"existingTarget":true}\n`);
    }),
  );
});
