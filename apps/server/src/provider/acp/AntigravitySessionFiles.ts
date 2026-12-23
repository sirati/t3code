import * as NodeSqlite from "node:sqlite";
import * as NodeURL from "node:url";

import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";

import { protoFields } from "./AntigravityConfig.ts";
import { antigravityManagedPath, antigravityProfileRoot } from "./AntigravityProfilePaths.ts";

const isNativeSessionId = Schema.is(Schema.String.check(Schema.isUUID(4)));
const decodeSessionMetadata = Schema.decodeEffect(
  Schema.fromJsonString(Schema.Struct({ cwd: Schema.String })),
);

// Field numbers from the runtime's TrajectoryMetadata proto in trajectory_metadata_blob.
const TRAJECTORY_WORKSPACES = 1;
const WORKSPACE_URI = 1;
const WORKSPACE_GIT_ROOT_URI = 2;
const WORKSPACE_REPOSITORY = 3;
const WORKSPACE_BRANCH = 4;
const TRAJECTORY_SESSION_ID = 6;
const TRAJECTORY_WORKSPACE_URIS = 7;
const MAX_METADATA_BLOB_BYTES = 1024 * 1024;
const SQLITE_MIGRATION_BUSY_TIMEOUT_MS = 5_000;

const utf8Decoder = new TextDecoder("utf-8", { fatal: true });
const utf8Encoder = new TextEncoder();

function readProtoVarint(bytes: Uint8Array, start: number): readonly [bigint, number] {
  let value = 0n;
  let offset = start;
  for (let shift = 0n; shift < 70n; shift += 7n) {
    const byte = bytes[offset++];
    if (byte === undefined) throw new Error("Truncated varint");
    if (shift === 63n && byte > 0x01) throw new Error("Overlong varint");
    value |= BigInt(byte & 0x7f) << shift;
    if (byte < 0x80) return [value, offset];
  }
  throw new Error("Overlong varint");
}

function encodeProtoVarint(value: number): Uint8Array {
  const bytes: Array<number> = [];
  let remaining = value;
  while (remaining >= 0x80) {
    bytes.push((remaining & 0x7f) | 0x80);
    remaining = Math.floor(remaining / 0x80);
  }
  bytes.push(remaining);
  return Uint8Array.from(bytes);
}

function concatBytes(chunks: ReadonlyArray<Uint8Array>): Uint8Array {
  let total = 0;
  for (const chunk of chunks) total += chunk.length;
  const output = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    output.set(chunk, offset);
    offset += chunk.length;
  }
  return output;
}

/**
 * Rewrites selected length-delimited fields while preserving all other fields
 * (including unknown fields and every wire type) byte-for-byte.
 */
function rewriteProtoMessage(
  bytes: Uint8Array,
  rewriteField: (field: number, value: Uint8Array) => Uint8Array | null | undefined,
): Uint8Array {
  const chunks: Array<Uint8Array> = [];
  let offset = 0;
  while (offset < bytes.length) {
    const fieldStart = offset;
    const [key, keyEnd] = readProtoVarint(bytes, offset);
    const wire = Number(key & 7n);
    const field = Number(key >> 3n);
    offset = keyEnd;
    if (wire === 0) {
      [, offset] = readProtoVarint(bytes, offset);
      chunks.push(bytes.subarray(fieldStart, offset));
    } else if (wire === 1) {
      if (offset + 8 > bytes.length) throw new Error("Truncated field");
      offset += 8;
      chunks.push(bytes.subarray(fieldStart, offset));
    } else if (wire === 5) {
      if (offset + 4 > bytes.length) throw new Error("Truncated field");
      offset += 4;
      chunks.push(bytes.subarray(fieldStart, offset));
    } else if (wire === 2) {
      const [lengthBig, valueStart] = readProtoVarint(bytes, offset);
      const length = Number(lengthBig);
      if (!Number.isSafeInteger(length) || length < 0 || valueStart + length > bytes.length) {
        throw new Error("Truncated field");
      }
      const valueEnd = valueStart + length;
      offset = valueEnd;
      const replacement = rewriteField(field, bytes.subarray(valueStart, valueEnd));
      if (replacement === undefined) {
        chunks.push(bytes.subarray(fieldStart, valueEnd));
      } else if (replacement !== null) {
        chunks.push(
          bytes.subarray(fieldStart, keyEnd),
          encodeProtoVarint(replacement.length),
          replacement,
        );
      }
    } else {
      throw new Error("Unsupported wire type");
    }
  }
  return concatBytes(chunks);
}

function decodeTrajectoryOwnership(blob: Uint8Array):
  | {
      readonly sessionId: string | undefined;
      readonly workspaceUris: ReadonlyArray<string>;
    }
  | undefined {
  try {
    let sessionId: string | undefined;
    const workspaceUris: Array<string> = [];
    for (const [field, value] of protoFields(blob)) {
      if (field === TRAJECTORY_SESSION_ID && sessionId === undefined) {
        const decoded = utf8Decoder.decode(value).trim();
        if (decoded.length > 0) sessionId = decoded;
      } else if (field === TRAJECTORY_WORKSPACES) {
        for (const [nestedField, nestedValue] of protoFields(value)) {
          if (nestedField !== WORKSPACE_URI) continue;
          const uri = utf8Decoder.decode(nestedValue).trim();
          if (uri.length > 0) workspaceUris.push(uri);
        }
      } else if (field === TRAJECTORY_WORKSPACE_URIS) {
        const uri = utf8Decoder.decode(value).trim();
        if (uri.length > 0) workspaceUris.push(uri);
      }
    }
    return { sessionId, workspaceUris };
  } catch {
    return undefined;
  }
}

function rewriteTrajectoryWorkspaceBlob(input: {
  readonly blob: Uint8Array;
  readonly matchingFromUris: ReadonlySet<string>;
  readonly toUri: string;
}): { readonly blob: Uint8Array; readonly changed: boolean } {
  const toUriBytes = utf8Encoder.encode(input.toUri);
  let changed = false;
  const rewritten = rewriteProtoMessage(input.blob, (field, value) => {
    if (field === TRAJECTORY_WORKSPACES) {
      const nestedFields = protoFields(value);
      let matchesFrom = false;
      let hasOldGitRoot = false;
      for (const [nestedField, nestedValue] of nestedFields) {
        if (nestedField === WORKSPACE_URI) {
          const uri = utf8Decoder.decode(nestedValue).trim();
          if (input.matchingFromUris.has(uri)) matchesFrom = true;
        } else if (nestedField === WORKSPACE_GIT_ROOT_URI) {
          const uri = utf8Decoder.decode(nestedValue).trim();
          if (uri.startsWith("file://")) hasOldGitRoot = true;
        }
      }
      if (!matchesFrom) return undefined;
      return rewriteProtoMessage(value, (nestedField, nestedValue) => {
        if (nestedField === WORKSPACE_URI) {
          const uri = utf8Decoder.decode(nestedValue).trim();
          if (input.matchingFromUris.has(uri)) {
            changed = true;
            return toUriBytes;
          }
          return undefined;
        }
        // Clear old repository metadata from the moved workspace entry while keeping unknown fields.
        if (
          hasOldGitRoot &&
          (nestedField === WORKSPACE_GIT_ROOT_URI ||
            nestedField === WORKSPACE_REPOSITORY ||
            nestedField === WORKSPACE_BRANCH)
        ) {
          return null;
        }
        return undefined;
      });
    }
    if (field === TRAJECTORY_WORKSPACE_URIS) {
      const uri = utf8Decoder.decode(value).trim();
      if (input.matchingFromUris.has(uri)) {
        changed = true;
        return toUriBytes;
      }
    }
    return undefined;
  });
  return { blob: rewritten, changed };
}

async function readDatabaseWorkspacePaths(
  profileDirectory: string,
  sessionId: string,
): Promise<ReadonlyArray<string> | undefined> {
  const profileRoot = await antigravityProfileRoot(profileDirectory);
  if (profileRoot === undefined) return undefined;
  const databasePath = (
    await antigravityManagedPath(
      profileRoot,
      ["antigravity-acp", "conversations", `${sessionId}.db`],
      "file",
    )
  )?.path;
  if (databasePath === undefined) return undefined;

  let database: NodeSqlite.DatabaseSync | undefined;
  try {
    database = new NodeSqlite.DatabaseSync(databasePath, { readOnly: true });
    database.exec("PRAGMA busy_timeout = 100");
    const rows = database
      .prepare("SELECT data FROM trajectory_metadata_blob WHERE length(data) <= ? LIMIT 2")
      .all(MAX_METADATA_BLOB_BYTES);
    if (rows.length !== 1) return undefined;
    const row = rows[0];
    if (
      row === null ||
      typeof row !== "object" ||
      !("data" in row) ||
      !(row.data instanceof Uint8Array)
    ) {
      return undefined;
    }
    const metadata = decodeTrajectoryOwnership(row.data);
    if (
      metadata === undefined ||
      metadata.workspaceUris.length === 0 ||
      (metadata.sessionId !== undefined && metadata.sessionId !== sessionId)
    ) {
      return undefined;
    }
    return metadata.workspaceUris.map((uri) => NodeURL.fileURLToPath(uri));
  } catch {
    return undefined;
  } finally {
    database?.close();
  }
}

// Resolve even deleted leaves through their nearest existing ancestor so symlinked roots match.
const canonicalPath = Effect.fnUntraced(function* (
  fs: FileSystem.FileSystem,
  path: Path.Path,
  target: string,
) {
  let current = path.resolve(target);
  const tail: Array<string> = [];
  while (true) {
    const resolved = yield* fs.realPath(current).pipe(Effect.option);
    if (resolved._tag === "Some") {
      return tail.length === 0 ? resolved.value : path.join(resolved.value, ...tail.toReversed());
    }
    const parent = path.dirname(current);
    if (parent === current) return path.resolve(target);
    tail.push(path.basename(current));
    current = parent;
  }
});

// The runtime may store the resolved path (macOS `/var` -> `/private/var`) or another drive-letter case.
const pathKey = Effect.fnUntraced(function* (
  fs: FileSystem.FileSystem,
  path: Path.Path,
  target: string,
) {
  const resolved = yield* canonicalPath(fs, path, target);
  return path.sep === "\\" ? resolved.toLowerCase() : resolved;
});

/**
 * Whether `cwd` is every (or, with `some`, one) workspace the runtime recorded for the native
 * session; `undefined` when it recorded none we can read.
 */
const sessionWorkspaceMatches = Effect.fnUntraced(function* (input: {
  readonly profileDirectory: string;
  readonly sessionId: string;
  readonly cwd: string;
  readonly some?: boolean;
}) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const base = path.join(
    input.profileDirectory,
    "antigravity-acp",
    "conversations",
    input.sessionId,
  );
  if (yield* fs.exists(`${base}.meta`)) {
    const metadata = yield* fs
      .readFileString(`${base}.meta`)
      .pipe(Effect.flatMap(decodeSessionMetadata));
    return (yield* pathKey(fs, path, metadata.cwd)) === (yield* pathKey(fs, path, input.cwd));
  }
  // Antigravity CLI 1.5+ writes no `.meta` sidecar; workspace URIs live in the session DB.
  const workspacePaths = yield* Effect.promise(() =>
    readDatabaseWorkspacePaths(input.profileDirectory, input.sessionId),
  );
  if (workspacePaths === undefined || workspacePaths.length === 0) return undefined;
  const cwdKey = yield* pathKey(fs, path, input.cwd);
  for (const workspacePath of workspacePaths) {
    const matches = (yield* pathKey(fs, path, workspacePath)) === cwdKey;
    if (matches === (input.some === true)) return matches;
  }
  return input.some !== true;
});

function fileUriToPath(uri: string): string | undefined {
  try {
    return NodeURL.fileURLToPath(uri);
  } catch {
    return undefined;
  }
}

const metaRecordJson = Schema.fromJsonString(Schema.Record(Schema.String, Schema.Unknown));
const decodeMetaRecord = Schema.decodeEffect(metaRecordJson);
const encodeMetaRecord = Schema.encodeEffect(metaRecordJson);
let metaMigrationTempSequence = 0;

/**
 * Rebinds an Antigravity session's recorded workspace from `fromCwd` to `toCwd` after a
 * T3 project or workspace move. Only updates records that match `fromCwd`, preserving the
 * ownership check against hijacking unrelated sessions. Call after the old `agy` process exits.
 */
export const migrateAntigravitySessionWorkspace = Effect.fn("migrateAntigravitySessionWorkspace")(
  function* (input: {
    readonly profileDirectory: string;
    readonly sessionId: string;
    readonly fromCwd: string;
    readonly toCwd: string;
  }) {
    if (!isNativeSessionId(input.sessionId)) return false;
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const fromKey = yield* pathKey(fs, path, input.fromCwd);
    const toCanonical = yield* canonicalPath(fs, path, input.toCwd);
    const toKey = path.sep === "\\" ? toCanonical.toLowerCase() : toCanonical;
    if (fromKey === toKey) return false;

    const profileRoot = yield* Effect.promise(() => antigravityProfileRoot(input.profileDirectory));
    if (profileRoot === undefined) return false;

    let migrated = false;

    const metaPath = (yield* Effect.promise(() =>
      antigravityManagedPath(
        profileRoot,
        ["antigravity-acp", "conversations", `${input.sessionId}.meta`],
        "file",
      ),
    ))?.path;
    if (metaPath !== undefined) {
      const parsed = yield* fs
        .readFileString(metaPath)
        .pipe(Effect.flatMap(decodeMetaRecord), Effect.option);
      if (parsed._tag === "Some" && typeof parsed.value.cwd === "string") {
        const metaKey = yield* pathKey(fs, path, parsed.value.cwd);
        if (metaKey === fromKey) {
          const updated = yield* encodeMetaRecord({ ...parsed.value, cwd: toCanonical });
          const nowMs = yield* Clock.currentTimeMillis;
          const tempPath = `${metaPath}.migrate-${nowMs}-${++metaMigrationTempSequence}.tmp`;
          yield* fs.writeFileString(tempPath, updated).pipe(
            Effect.andThen(fs.rename(tempPath, metaPath)),
            Effect.onError(() => fs.remove(tempPath, { force: true }).pipe(Effect.ignore)),
          );
          migrated = true;
        }
      }
    }

    const databasePath = (yield* Effect.promise(() =>
      antigravityManagedPath(
        profileRoot,
        ["antigravity-acp", "conversations", `${input.sessionId}.db`],
        "file",
      ),
    ))?.path;
    if (databasePath !== undefined) {
      const toUri = NodeURL.pathToFileURL(toCanonical).href;
      const existingUris = yield* Effect.sync(() => {
        let database: NodeSqlite.DatabaseSync | undefined;
        try {
          database = new NodeSqlite.DatabaseSync(databasePath, { readOnly: true });
          database.exec(`PRAGMA busy_timeout = ${SQLITE_MIGRATION_BUSY_TIMEOUT_MS}`);
          const rows = database
            .prepare("SELECT data FROM trajectory_metadata_blob WHERE length(data) <= ? LIMIT 2")
            .all(MAX_METADATA_BLOB_BYTES);
          if (rows.length !== 1) return undefined;
          const row = rows[0];
          if (
            row === null ||
            typeof row !== "object" ||
            !("data" in row) ||
            !(row.data instanceof Uint8Array)
          ) {
            return undefined;
          }
          const ownership = decodeTrajectoryOwnership(row.data);
          if (
            ownership === undefined ||
            ownership.workspaceUris.length === 0 ||
            (ownership.sessionId !== undefined && ownership.sessionId !== input.sessionId)
          ) {
            return undefined;
          }
          return ownership.workspaceUris;
        } catch {
          return undefined;
        } finally {
          database?.close();
        }
      });

      if (existingUris !== undefined) {
        const matchingFromUris = new Set<string>();
        for (const uri of existingUris) {
          const uriPath = fileUriToPath(uri);
          if (uriPath === undefined) continue;
          if ((yield* pathKey(fs, path, uriPath)) === fromKey) {
            matchingFromUris.add(uri);
          }
        }
        if (matchingFromUris.size > 0) {
          const updatedDb = yield* Effect.sync(() => {
            let database: NodeSqlite.DatabaseSync | undefined;
            let inTransaction = false;
            try {
              database = new NodeSqlite.DatabaseSync(databasePath);
              database.exec(`PRAGMA busy_timeout = ${SQLITE_MIGRATION_BUSY_TIMEOUT_MS}`);
              database.exec("BEGIN IMMEDIATE");
              inTransaction = true;
              const rows = database
                .prepare(
                  "SELECT id, data FROM trajectory_metadata_blob WHERE length(data) <= ? LIMIT 2",
                )
                .all(MAX_METADATA_BLOB_BYTES);
              if (rows.length !== 1) {
                database.exec("ROLLBACK");
                inTransaction = false;
                return false;
              }
              const row = rows[0];
              if (
                row === null ||
                typeof row !== "object" ||
                !("id" in row) ||
                typeof row.id !== "string" ||
                !("data" in row) ||
                !(row.data instanceof Uint8Array)
              ) {
                database.exec("ROLLBACK");
                inTransaction = false;
                return false;
              }
              const ownership = decodeTrajectoryOwnership(row.data);
              if (
                ownership === undefined ||
                ownership.workspaceUris.length === 0 ||
                (ownership.sessionId !== undefined && ownership.sessionId !== input.sessionId)
              ) {
                database.exec("ROLLBACK");
                inTransaction = false;
                return false;
              }
              const rewritten = rewriteTrajectoryWorkspaceBlob({
                blob: row.data,
                matchingFromUris,
                toUri,
              });
              if (!rewritten.changed) {
                database.exec("ROLLBACK");
                inTransaction = false;
                return false;
              }
              database
                .prepare("UPDATE trajectory_metadata_blob SET data = ? WHERE id = ?")
                .run(rewritten.blob, row.id);
              database.exec("COMMIT");
              inTransaction = false;
              return true;
            } catch {
              if (inTransaction) {
                try {
                  database?.exec("ROLLBACK");
                } catch {}
              }
              return false;
            } finally {
              database?.close();
            }
          });
          if (updatedDb) migrated = true;
        }
      }
    }

    return migrated;
  },
  Effect.catch(() =>
    Effect.logWarning("Could not migrate Antigravity session workspace metadata.").pipe(
      Effect.as(false),
    ),
  ),
);

/**
 * The runtime binds a session's workspace at session/new and ignores the cwd sent with
 * session/resume, so a session recorded for another workspace cannot be resumed in `cwd`.
 */
export const antigravitySessionBelongsToOtherWorkspace = (input: {
  readonly profileDirectory: string;
  readonly sessionId: string;
  readonly cwd: string;
}) =>
  isNativeSessionId(input.sessionId)
    ? sessionWorkspaceMatches({ ...input, some: true }).pipe(
        Effect.map((matches) => matches === false),
        Effect.orElseSucceed(() => false),
      )
    : Effect.succeed(false);

/** Call after the process closes. The unique temporary cwd proves which session we own. */
export const removeAntigravitySessionFiles = Effect.fn("removeAntigravitySessionFiles")(
  function* (input: {
    readonly profileDirectory: string;
    readonly sessionId: string | undefined;
    readonly cwd: string;
  }) {
    const { sessionId } = input;
    if (sessionId === undefined || !isNativeSessionId(sessionId)) {
      return;
    }
    if ((yield* sessionWorkspaceMatches({ ...input, sessionId })) !== true) {
      return;
    }
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const acpDirectory = path.join(input.profileDirectory, "antigravity-acp");
    const base = path.join(acpDirectory, "conversations", sessionId);

    for (const suffix of [".db", ".db-wal", ".db-shm", ".db-journal", ".meta"]) {
      yield* fs.remove(`${base}${suffix}`, { force: true });
    }
    yield* fs.remove(path.join(acpDirectory, "brain", sessionId), {
      recursive: true,
      force: true,
    });
    yield* fs.remove(path.join(acpDirectory, "annotations", `${sessionId}.pbtxt`), {
      force: true,
    });
  },
  Effect.catch(() => Effect.logWarning("Could not remove temporary Antigravity session files.")),
);

const warnRuntimeTempLeftovers = Effect.logWarning(
  "Could not remove leftover Antigravity runtime temp files.",
);

/**
 * Sweep only private runtimes before launch; Windows does not protect live extracted data files from deletion.
 * Moves leftovers aside and returns their slow deletion (seconds on Windows) to run off the startup path.
 */
export const retireAntigravityRuntimeTempDirs = Effect.fn("retireAntigravityRuntimeTempDirs")(
  function* (tempDirectory: string) {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const parent = path.dirname(tempDirectory);
    const prefix = `${path.basename(tempDirectory)}.old-`;
    if (yield* fs.exists(tempDirectory)) {
      yield* fs.makeTempDirectory({ directory: parent, prefix }).pipe(
        Effect.flatMap((retired) => fs.rename(tempDirectory, path.join(retired, "runtime"))),
        Effect.catch(() => fs.remove(tempDirectory, { recursive: true, force: true })),
      );
    }
    const entries = yield* fs.readDirectory(parent).pipe(Effect.orElseSucceed(() => []));
    return Effect.forEach(
      entries.filter((entry) => entry.startsWith(prefix)),
      (entry) =>
        fs
          .remove(path.join(parent, entry), { recursive: true, force: true })
          .pipe(Effect.catch(() => warnRuntimeTempLeftovers)),
      { discard: true },
    );
  },
  Effect.catch(() => warnRuntimeTempLeftovers.pipe(Effect.as(Effect.void))),
);
