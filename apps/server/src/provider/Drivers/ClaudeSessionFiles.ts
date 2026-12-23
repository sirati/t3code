import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";

const MAX_CLAUDE_PROJECT_DIR_LENGTH = 200;

function claudeProjectDirHash(value: string): string {
  let hash = 0;
  for (let index = 0; index < value.length; index++) {
    hash = ((hash << 5) - hash + value.charCodeAt(index)) | 0;
  }
  return Math.abs(hash).toString(36);
}

/** Matches Claude Code / Claude Agent SDK's project directory name encoding for a canonical cwd. */
export function encodeClaudeProjectDirectoryName(cwd: string): string {
  const sanitized = cwd.replace(/[^a-zA-Z0-9]/g, "-");
  if (sanitized.length <= MAX_CLAUDE_PROJECT_DIR_LENGTH) {
    return sanitized;
  }
  return `${sanitized.slice(0, MAX_CLAUDE_PROJECT_DIR_LENGTH)}-${claudeProjectDirHash(cwd)}`;
}

function isSafeClaudeSessionId(sessionId: string): boolean {
  return (
    sessionId.length > 0 &&
    sessionId.length <= 128 &&
    /^[A-Za-z0-9][A-Za-z0-9._-]*$/.test(sessionId) &&
    !sessionId.includes("..")
  );
}

function normalizeClaudePlatformCwd(cwd: string, platform: NodeJS.Platform): string {
  return platform === "darwin" ? cwd.normalize("NFC") : cwd;
}

// Resolve even deleted leaves through their nearest existing ancestor so symlinked roots match.
const canonicalClaudePath = Effect.fnUntraced(function* (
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

const isInsideDirectory = (path: Path.Path, root: string, candidate: string): boolean => {
  const relative = path.relative(root, candidate);
  return (
    relative.length > 0 &&
    !path.isAbsolute(relative) &&
    relative !== ".." &&
    !relative.startsWith(`..${path.sep}`)
  );
};

/**
 * Moves a Claude Code session transcript (`<sessionId>.jsonl`) and optional sidecar directory
 * (`<sessionId>/`) from `<claudeConfigDir>/projects/<encoded-fromCwd>` to
 * `<claudeConfigDir>/projects/<encoded-toCwd>`. Leaves existing targets untouched and never
 * rewrites transcript lines, preserving Claude's prompt cache prefix.
 */
export const migrateClaudeSessionWorkspace = Effect.fn("migrateClaudeSessionWorkspace")(
  function* (input: {
    readonly claudeConfigDir: string;
    readonly sessionId: string;
    readonly fromCwd: string;
    readonly toCwd: string;
    readonly platform?: NodeJS.Platform;
  }) {
    if (!isSafeClaudeSessionId(input.sessionId)) return false;
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const platform = input.platform ?? (yield* HostProcess.Platform);

    const projectsDir = path.join(input.claudeConfigDir, "projects");
    const projectsStat = yield* fs.stat(projectsDir).pipe(Effect.option);
    if (projectsStat._tag === "None" || projectsStat.value.type !== "Directory") {
      return false;
    }
    const realProjectsDir = yield* fs
      .realPath(projectsDir)
      .pipe(Effect.orElseSucceed(() => path.resolve(projectsDir)));

    const canonicalFrom = normalizeClaudePlatformCwd(
      yield* canonicalClaudePath(fs, path, input.fromCwd),
      platform,
    );
    const resolvedFrom = normalizeClaudePlatformCwd(path.resolve(input.fromCwd), platform);
    const canonicalTo = normalizeClaudePlatformCwd(
      yield* canonicalClaudePath(fs, path, input.toCwd),
      platform,
    );
    const targetDirName = encodeClaudeProjectDirectoryName(canonicalTo);
    const candidateSourceDirNames = Array.from(
      new Set([
        encodeClaudeProjectDirectoryName(canonicalFrom),
        encodeClaudeProjectDirectoryName(resolvedFrom),
      ]),
    );
    if (candidateSourceDirNames.includes(targetDirName)) {
      return false;
    }

    let matchedSourceDir: string | undefined;
    let sourceTranscriptPath: string | undefined;
    for (const sourceDirName of candidateSourceDirNames) {
      const candidateDir = path.join(projectsDir, sourceDirName);
      const candidateFile = path.join(candidateDir, `${input.sessionId}.jsonl`);
      const info = yield* fs.stat(candidateFile).pipe(Effect.option);
      if (info._tag !== "Some" || info.value.type !== "File") continue;
      const realFile = yield* fs.realPath(candidateFile).pipe(Effect.option);
      if (realFile._tag !== "Some" || !isInsideDirectory(path, realProjectsDir, realFile.value)) {
        continue;
      }
      matchedSourceDir = candidateDir;
      sourceTranscriptPath = candidateFile;
      break;
    }
    if (matchedSourceDir === undefined || sourceTranscriptPath === undefined) {
      return false;
    }

    const targetDir = path.join(projectsDir, targetDirName);
    const targetTranscriptPath = path.join(targetDir, `${input.sessionId}.jsonl`);
    if (yield* fs.exists(targetTranscriptPath).pipe(Effect.orElseSucceed(() => true))) {
      return false;
    }

    yield* fs.makeDirectory(targetDir, { recursive: true });
    yield* fs.rename(sourceTranscriptPath, targetTranscriptPath);

    const sourceSidecarDir = path.join(matchedSourceDir, input.sessionId);
    const targetSidecarDir = path.join(targetDir, input.sessionId);
    const sidecarInfo = yield* fs.stat(sourceSidecarDir).pipe(Effect.option);
    if (sidecarInfo._tag === "Some" && sidecarInfo.value.type === "Directory") {
      const realSidecar = yield* fs.realPath(sourceSidecarDir).pipe(Effect.option);
      if (
        realSidecar._tag === "Some" &&
        isInsideDirectory(path, realProjectsDir, realSidecar.value) &&
        !(yield* fs.exists(targetSidecarDir).pipe(Effect.orElseSucceed(() => true)))
      ) {
        yield* fs.rename(sourceSidecarDir, targetSidecarDir).pipe(
          Effect.catch(() =>
            Effect.logWarning("Could not move Claude session sidecar directory.", {
              sessionId: input.sessionId,
            }),
          ),
        );
      }
    }

    return true;
  },
  Effect.catch(() =>
    Effect.logWarning("Could not migrate Claude session workspace files.").pipe(Effect.as(false)),
  ),
);
