import * as NodeSqlite from "node:sqlite";
import * as NodeURL from "node:url";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";

import {
  antigravitySessionBelongsToOtherWorkspace,
  migrateAntigravitySessionWorkspace,
  removeAntigravitySessionFiles,
  retireAntigravityRuntimeTempDirs,
} from "./AntigravitySessionFiles.ts";

const SESSION_ID = "047c62f6-607b-44db-bfbe-f83b67e9e8b1";

const varint = (value: number): number[] => {
  const bytes: number[] = [];
  while (value >= 0x80) {
    bytes.push((value & 0x7f) | 0x80);
    value = Math.floor(value / 0x80);
  }
  return [...bytes, value];
};
const protoField = (number: number, value: string | Uint8Array) => {
  const bytes = typeof value === "string" ? new TextEncoder().encode(value) : value;
  return [...varint(number * 8 + 2), ...varint(bytes.length), ...bytes];
};
const proto = (...parts: number[][]) => Uint8Array.from(parts.flat());

function encodeTrajectoryMetadata(input: {
  readonly sessionId?: string;
  readonly workspaceUris: ReadonlyArray<string>;
}) {
  return proto(
    ...input.workspaceUris.map((uri) => protoField(1, proto(protoField(1, uri)))),
    ...(input.sessionId === undefined ? [] : [protoField(6, input.sessionId)]),
    ...input.workspaceUris.map((uri) => protoField(7, uri)),
  );
}

function writeNativeSessionDb(dbPath: string, blob?: Uint8Array) {
  const database = new NodeSqlite.DatabaseSync(dbPath);
  try {
    database.exec("CREATE TABLE trajectory_metadata_blob (id TEXT PRIMARY KEY, data BLOB)");
    if (blob !== undefined) {
      database
        .prepare("INSERT INTO trajectory_metadata_blob (id, data) VALUES (?, ?)")
        .run("main", blob);
    }
  } finally {
    database.close();
  }
}

const makeNativeSessionFixture = Effect.fn("makeNativeSessionFixture")(function* (input: {
  readonly sessionId?: string;
  readonly workspacePaths: ReadonlyArray<string>;
  readonly metadataSessionId?: string;
  readonly corruptBlob?: boolean;
}) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const root = yield* fs.makeTempDirectoryScoped({ prefix: "t3-agy-session-files-" });
  const profileDirectory = path.join(root, "profile");
  const acpDirectory = path.join(profileDirectory, "antigravity-acp");
  const conversations = path.join(acpDirectory, "conversations");
  const annotations = path.join(acpDirectory, "annotations");
  const sessionId = input.sessionId ?? SESSION_ID;
  const brain = path.join(acpDirectory, "brain", sessionId);
  const base = path.join(conversations, sessionId);
  const annotationFile = path.join(annotations, `${sessionId}.pbtxt`);

  yield* fs.makeDirectory(conversations, { recursive: true });
  yield* fs.makeDirectory(annotations, { recursive: true });
  yield* fs.makeDirectory(brain, { recursive: true });

  const blob = input.corruptBlob
    ? Uint8Array.from([0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff])
    : encodeTrajectoryMetadata({
        sessionId: input.metadataSessionId ?? sessionId,
        workspaceUris: input.workspacePaths.map((entry) => NodeURL.pathToFileURL(entry).href),
      });
  writeNativeSessionDb(`${base}.db`, blob);
  yield* fs.writeFileString(`${base}.db-wal`, "wal");
  yield* fs.writeFileString(`${base}.db-shm`, "shm");
  yield* fs.writeFileString(path.join(brain, "output.txt"), "artifact");
  yield* fs.writeFileString(annotationFile, "annotation");

  return { root, profileDirectory, base, brain, annotationFile, sessionId };
});

it.layer(NodeServices.layer)("removeAntigravitySessionFiles", (it) => {
  it.effect(
    "removes Antigravity 1.5+ session files without a .meta sidecar when the DB matches cwd",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const cwd = yield* fs.makeTempDirectoryScoped({ prefix: "t3-antigravity-setup-" });
        const realCwd = yield* fs.realPath(cwd);
        const fixture = yield* makeNativeSessionFixture({
          workspacePaths: [realCwd, cwd],
        });

        yield* removeAntigravitySessionFiles({
          profileDirectory: fixture.profileDirectory,
          sessionId: fixture.sessionId,
          cwd,
        });

        expect(yield* fs.exists(`${fixture.base}.db`)).toBe(false);
        expect(yield* fs.exists(`${fixture.base}.db-wal`)).toBe(false);
        expect(yield* fs.exists(`${fixture.base}.db-shm`)).toBe(false);
        expect(yield* fs.exists(fixture.brain)).toBe(false);
        expect(yield* fs.exists(fixture.annotationFile)).toBe(false);
        expect(yield* fs.exists(path.dirname(fixture.base))).toBe(true);
      }),
  );

  it.effect("keeps a 1.5+ session DB whose metadata belongs to a different workspace", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const projectCwd = yield* fs.makeTempDirectoryScoped({ prefix: "t3-agy-project-" });
      const helperCwd = yield* fs.makeTempDirectoryScoped({ prefix: "t3-agy-helper-" });
      const fixture = yield* makeNativeSessionFixture({
        workspacePaths: [projectCwd],
      });

      yield* removeAntigravitySessionFiles({
        profileDirectory: fixture.profileDirectory,
        sessionId: fixture.sessionId,
        cwd: helperCwd,
      });

      expect(yield* fs.exists(`${fixture.base}.db`)).toBe(true);
      expect(yield* fs.exists(fixture.brain)).toBe(true);
      expect(yield* fs.exists(fixture.annotationFile)).toBe(true);
    }),
  );

  it.effect("keeps a 1.5+ session DB that also includes an additional workspace", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const helperCwd = yield* fs.makeTempDirectoryScoped({ prefix: "t3-agy-helper-" });
      const attachmentsDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-agy-attachments-" });
      const fixture = yield* makeNativeSessionFixture({
        workspacePaths: [helperCwd, attachmentsDir],
      });

      yield* removeAntigravitySessionFiles({
        profileDirectory: fixture.profileDirectory,
        sessionId: fixture.sessionId,
        cwd: helperCwd,
      });

      expect(yield* fs.exists(`${fixture.base}.db`)).toBe(true);
      expect(yield* fs.exists(fixture.brain)).toBe(true);
      expect(yield* fs.exists(fixture.annotationFile)).toBe(true);
    }),
  );
});

it.layer(NodeServices.layer)("antigravitySessionBelongsToOtherWorkspace", (it) => {
  it.effect("is true only when cwd is none of the session's recorded workspaces", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const checkout = yield* fs.makeTempDirectoryScoped({ prefix: "t3-agy-checkout-" });
      const worktree = yield* fs.makeTempDirectoryScoped({ prefix: "t3-agy-worktree-" });
      const attachmentsDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-agy-attachments-" });
      const fixture = yield* makeNativeSessionFixture({
        workspacePaths: [checkout, attachmentsDir],
      });
      const belongsElsewhere = (cwd: string) =>
        antigravitySessionBelongsToOtherWorkspace({
          profileDirectory: fixture.profileDirectory,
          sessionId: fixture.sessionId,
          cwd,
        });

      expect(yield* belongsElsewhere(checkout)).toBe(false);
      expect(yield* belongsElsewhere(worktree)).toBe(true);
    }),
  );
});

const protoVarintField = (number: number, value: number) => [
  ...varint(number * 8 + 0),
  ...varint(value),
];
const protoFixed64Field = (number: number, bytes: ReadonlyArray<number>) => [
  ...varint(number * 8 + 1),
  ...bytes,
];
const protoFixed32Field = (number: number, bytes: ReadonlyArray<number>) => [
  ...varint(number * 8 + 5),
  ...bytes,
];

function readNativeSessionBlob(dbPath: string): Uint8Array {
  const database = new NodeSqlite.DatabaseSync(dbPath, { readOnly: true });
  try {
    const row = database.prepare("SELECT data FROM trajectory_metadata_blob").get() as {
      readonly data: Uint8Array;
    };
    return Uint8Array.from(row.data);
  } finally {
    database.close();
  }
}

it.layer(NodeServices.layer)("migrateAntigravitySessionWorkspace", (it) => {
  it.effect(
    "rewrites matching workspace URIs in trajectory_metadata_blob, preserves unrelated protobuf fields byte-for-byte, and clears stale git metadata",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const fromCwd = yield* fs.makeTempDirectoryScoped({ prefix: "t3-agy-from-" });
        const toCwd = yield* fs.makeTempDirectoryScoped({ prefix: "t3-agy-to-" });
        const attachmentsDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-agy-attach-" });
        const realFrom = yield* fs.realPath(fromCwd);
        const realTo = yield* fs.realPath(toCwd);
        const realAttach = yield* fs.realPath(attachmentsDir);
        const fromUri = NodeURL.pathToFileURL(realFrom).href;
        const toUri = NodeURL.pathToFileURL(realTo).href;
        const attachUri = NodeURL.pathToFileURL(realAttach).href;

        const root = yield* fs.makeTempDirectoryScoped({ prefix: "t3-agy-migrate-" });
        const profileDirectory = path.join(root, "profile");
        const conversations = path.join(profileDirectory, "antigravity-acp", "conversations");
        yield* fs.makeDirectory(conversations, { recursive: true });
        const dbPath = path.join(conversations, `${SESSION_ID}.db`);

        const unknownVarint = protoVarintField(2, 4242);
        const unknownFixed64 = protoFixed64Field(4, [1, 2, 3, 4, 5, 6, 7, 8]);
        const unknownFixed32 = protoFixed32Field(5, [9, 10, 11, 12]);
        const unknownNestedWorkspaceField = protoField(
          5,
          Uint8Array.from([0xde, 0xad, 0xbe, 0xef]),
        );
        const unknownTopBytes = protoField(9, Uint8Array.from([0xca, 0xfe, 0xba, 0xbe]));

        const matchingWorkspace = proto(
          protoField(1, fromUri),
          protoField(2, fromUri),
          protoField(3, proto(protoField(1, "origin"))),
          protoField(4, "main"),
          unknownNestedWorkspaceField,
        );
        const untouchedWorkspace = proto(
          protoField(1, attachUri),
          protoField(2, attachUri),
          protoField(4, "attachments-branch"),
        );

        const initialBlob = proto(
          protoField(1, matchingWorkspace),
          protoField(1, untouchedWorkspace),
          unknownVarint,
          unknownFixed64,
          unknownFixed32,
          protoField(6, SESSION_ID),
          protoField(7, fromUri),
          protoField(7, attachUri),
          unknownTopBytes,
        );
        writeNativeSessionDb(dbPath, initialBlob);

        const migrated = yield* migrateAntigravitySessionWorkspace({
          profileDirectory,
          sessionId: SESSION_ID,
          fromCwd,
          toCwd,
        });
        expect(migrated).toBe(true);

        const expectedBlob = proto(
          protoField(1, proto(protoField(1, toUri), unknownNestedWorkspaceField)),
          protoField(1, untouchedWorkspace),
          unknownVarint,
          unknownFixed64,
          unknownFixed32,
          protoField(6, SESSION_ID),
          protoField(7, toUri),
          protoField(7, attachUri),
          unknownTopBytes,
        );
        expect(readNativeSessionBlob(dbPath)).toEqual(expectedBlob);

        expect(
          yield* antigravitySessionBelongsToOtherWorkspace({
            profileDirectory,
            sessionId: SESSION_ID,
            cwd: toCwd,
          }),
        ).toBe(false);
        expect(
          yield* antigravitySessionBelongsToOtherWorkspace({
            profileDirectory,
            sessionId: SESSION_ID,
            cwd: fromCwd,
          }),
        ).toBe(true);

        // Second call is an idempotent no-op.
        const second = yield* migrateAntigravitySessionWorkspace({
          profileDirectory,
          sessionId: SESSION_ID,
          fromCwd,
          toCwd,
        });
        expect(second).toBe(false);
        expect(readNativeSessionBlob(dbPath)).toEqual(expectedBlob);
      }),
  );

  it.effect(
    "rewrites legacy .meta sidecars while preserving extra JSON fields and supports removed scratch folders",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const root = yield* fs.makeTempDirectoryScoped({ prefix: "t3-agy-meta-migrate-" });
        const scratchCwd = path.join(root, "scratch-removed");
        const toCwd = yield* fs.makeTempDirectoryScoped({ prefix: "t3-agy-meta-to-" });
        const realRoot = yield* fs.realPath(root);
        const realTo = yield* fs.realPath(toCwd);
        const profileDirectory = path.join(root, "profile");
        const conversations = path.join(profileDirectory, "antigravity-acp", "conversations");
        yield* fs.makeDirectory(conversations, { recursive: true });
        const metaPath = path.join(conversations, `${SESSION_ID}.meta`);
        yield* fs.writeFileString(
          metaPath,
          JSON.stringify({ cwd: path.join(realRoot, "scratch-removed"), version: 1, extra: true }),
        );

        const migrated = yield* migrateAntigravitySessionWorkspace({
          profileDirectory,
          sessionId: SESSION_ID,
          fromCwd: scratchCwd,
          toCwd,
        });
        expect(migrated).toBe(true);
        expect(JSON.parse(yield* fs.readFileString(metaPath))).toEqual({
          cwd: realTo,
          version: 1,
          extra: true,
        });
        expect(
          yield* antigravitySessionBelongsToOtherWorkspace({
            profileDirectory,
            sessionId: SESSION_ID,
            cwd: toCwd,
          }),
        ).toBe(false);
      }),
  );

  it.effect(
    "refuses migration when recorded workspace does not match fromCwd or metadata sessionId mismatches",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const actualCwd = yield* fs.makeTempDirectoryScoped({ prefix: "t3-agy-actual-" });
        const wrongFromCwd = yield* fs.makeTempDirectoryScoped({ prefix: "t3-agy-wrong-from-" });
        const toCwd = yield* fs.makeTempDirectoryScoped({ prefix: "t3-agy-target-" });
        const fixture = yield* makeNativeSessionFixture({ workspacePaths: [actualCwd] });
        const beforeBlob = readNativeSessionBlob(`${fixture.base}.db`);

        expect(
          yield* migrateAntigravitySessionWorkspace({
            profileDirectory: fixture.profileDirectory,
            sessionId: fixture.sessionId,
            fromCwd: wrongFromCwd,
            toCwd,
          }),
        ).toBe(false);
        expect(readNativeSessionBlob(`${fixture.base}.db`)).toEqual(beforeBlob);

        const mismatched = yield* makeNativeSessionFixture({
          workspacePaths: [actualCwd],
          metadataSessionId: "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee",
        });
        const mismatchedBefore = readNativeSessionBlob(`${mismatched.base}.db`);
        expect(
          yield* migrateAntigravitySessionWorkspace({
            profileDirectory: mismatched.profileDirectory,
            sessionId: mismatched.sessionId,
            fromCwd: actualCwd,
            toCwd,
          }),
        ).toBe(false);
        expect(readNativeSessionBlob(`${mismatched.base}.db`)).toEqual(mismatchedBefore);
      }),
  );
});

it.layer(NodeServices.layer)("retireAntigravityRuntimeTempDirs", (it) => {
  it.effect("moves leftovers aside at once and deletes them, plus older retirees, later", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const parent = yield* fs.makeTempDirectoryScoped();
      const runtimeTemp = path.join(parent, "abc123");
      const orphan = path.join(runtimeTemp, "run-orphan", "_MEI123");
      yield* fs.makeDirectory(orphan, { recursive: true });
      yield* fs.writeFileString(path.join(orphan, "payload.bin"), "stale");
      yield* fs.makeDirectory(path.join(parent, "abc123.old-unfinished", "runtime"), {
        recursive: true,
      });
      yield* fs.makeDirectory(path.join(parent, "other-instance"));

      const removeRetired = yield* retireAntigravityRuntimeTempDirs(runtimeTemp);
      expect(yield* fs.exists(runtimeTemp)).toBe(false);
      const retired = (yield* fs.readDirectory(parent)).filter((entry) =>
        entry.startsWith("abc123.old-"),
      );
      expect(retired).toHaveLength(2);

      yield* removeRetired;
      expect((yield* fs.readDirectory(parent)).toSorted()).toEqual(["other-instance"]);
    }),
  );
});
