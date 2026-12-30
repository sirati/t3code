// oxlint-disable effecttsgo/node-builtin-import -- The captured dev shells are files that agent shells source.
/**
 * Captures each project's dev shell once per flake root (via `direnv` or `nix develop --profile`),
 * relocating root paths per worktree when agent shells source it. Checks run asynchronously on
 * demand in `prepare`, with no background polling timer.
 */
import * as NodeCrypto from "node:crypto";
import * as NodeFSP from "node:fs/promises";
import * as NodePath from "node:path";

import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Cause from "effect/Cause";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import type * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";

import * as ServerConfig from "../config.ts";
import * as ProcessRunner from "../processRunner.ts";

/** Set to "0" to start agents without their project's dev shell. */
export const DEV_SHELL_DISABLE_ENV = "T3CODE_NIX_DEV_SHELL";
// Half-second steps a command waits for its project's first capture: five minutes.
const FIRST_SHELL_WAIT_STEPS = 600;
const CAPTURE_TIMEOUT = "10 minutes";
const GIT_TIMEOUT = "10 seconds";
const MAX_OUTPUT_BYTES = 64 * 1024 * 1024;
const STAT_CONCURRENCY = 32;
const MAX_GIT_ROOT_CACHE = 512;
const ROUTE_PRUNE_THRESHOLD = 16;
const FINGERPRINT_VERSION = "v2";
const ROOT_WATCH_FILES = ["flake.nix", "flake.lock", ".envrc", "devshell.toml"] as const;

// Variables of the capture process itself, not of the dev shell, and the ones T3 sets.
const PROCESS_VARIABLES = new Set([
  "PWD",
  "OLDPWD",
  "SHLVL",
  "_",
  "HOME",
  "USER",
  "LOGNAME",
  "SHELL",
  "TERM",
  "TMPDIR",
  "TMP",
  "TEMP",
  "TEMPDIR",
  "NIX_BUILD_TOP",
  "HISTFILE",
  "PATH",
  "BASH_ENV",
  "PROMPT_COMMAND",
  "CLAUDE_ENV_FILE",
  "SHELLOPTS",
  "IFS",
  "PS1",
  "PS2",
  "PS3",
  "PS4",
  "__T3_DEVSHELL_SKIP_EXEC",
  "__T3_DEVSHELL_SKIP_PID",
]);
const VARIABLE_NAME = /^[A-Za-z_][A-Za-z0-9_]*$/;
// Bash's own state, which a shell must not take from another one.
const BASH_VARIABLE = /^BASH/;
// Direnv's internal diff/watch tracking state, which must not leak into agent shells.
const DIRENV_VARIABLE = /^DIRENV_/;
const BEFORE_ROOT_BOUNDARY = /[\s:=,;"'()[\]{}]/;
const AFTER_ROOT_BOUNDARY = /[\s/:=,;"'()[\]{}]/;

const quote = (value: string) => `'${value.replaceAll("'", `'\\''`)}'`;
const hash = (value: string) =>
  NodeCrypto.createHash("sha256").update(value).digest("hex").slice(0, 20);
const compareCodePoints = (a: string, b: string) => (a < b ? -1 : a > b ? 1 : 0);

function normalizeRoot(path: string): string {
  const resolved = NodePath.resolve(path);
  return resolved.length > 1 && resolved.endsWith("/") ? resolved.slice(0, -1) : resolved;
}

/**
 * Formats an exported shell value while replacing path-boundary occurrences of `root` with
 * `"$__t3_root"`, keeping every other segment single-quoted.
 */
function relocateForShell(value: string, root: string): string {
  if (root.length <= 1 || !value.includes(root)) return quote(value);
  let output = "";
  let cursor = 0;
  let searchFrom = 0;
  while (searchFrom < value.length) {
    const idx = value.indexOf(root, searchFrom);
    if (idx === -1) break;
    const end = idx + root.length;
    const beforeOk = idx === 0 || BEFORE_ROOT_BOUNDARY.test(value.charAt(idx - 1));
    const afterOk = end === value.length || AFTER_ROOT_BOUNDARY.test(value.charAt(end));
    if (beforeOk && afterOk) {
      if (idx > cursor) output += quote(value.slice(cursor, idx));
      output += '"$__t3_root"';
      cursor = end;
      searchFrom = end;
    } else {
      searchFrom = idx + 1;
    }
  }
  if (cursor === 0) return quote(value);
  if (cursor < value.length) output += quote(value.slice(cursor));
  return output;
}

/** Parses `env -0` output. */
function parseEnvironment(output: string): Map<string, string> {
  const variables = new Map<string, string>();
  for (const entry of output.split("\0")) {
    const separator = entry.indexOf("=");
    if (separator > 0) variables.set(entry.slice(0, separator), entry.slice(separator + 1));
  }
  return variables;
}

/**
 * The lines that apply a captured dev shell. Sourced before every command, so they only set
 * variables: they replace what an earlier dev shell set, keep its PATH entries from piling up,
 * and relocate project-root paths to the active worktree via `__t3_root`.
 */
export function devShellScript(input: {
  readonly flake: string;
  readonly base: Readonly<Record<string, string | undefined>>;
  readonly shell: ReadonlyMap<string, string>;
}): string {
  const root = normalizeRoot(input.flake);
  const exports: Array<readonly [string, string]> = [];
  for (const [name, value] of input.shell) {
    if (
      PROCESS_VARIABLES.has(name) ||
      BASH_VARIABLE.test(name) ||
      DIRENV_VARIABLE.test(name) ||
      !VARIABLE_NAME.test(name)
    ) {
      continue;
    }
    if (input.base[name] === value) continue;
    exports.push([name, value]);
  }
  const basePath = new Set((input.base.PATH ?? "").split(":"));
  const prefix = [...new Set((input.shell.get("PATH") ?? "").split(":"))]
    .filter((entry) => entry.length > 0 && !basePath.has(entry))
    .join(":");
  const names = exports.map(([name]) => name).join(" ");
  return [
    `# T3 Code: the project dev shell of ${root}.`,
    `if [ -n "\${BASH_VERSION-}" ]; then`,
    `  [ -n "\${__t3_root-}" ] || __t3_root=${quote(root)}`,
    `  for __t3_name in \${__T3_DEVSHELL_NAMES-}; do`,
    `    case ${quote(` ${names} `)} in *" $__t3_name "*) ;; *) unset "$__t3_name" ;; esac`,
    `  done`,
    ...exports.map(([name, value]) => `  export ${name}=${relocateForShell(value, root)}`),
    `  if [ -n "\${__T3_DEVSHELL_PATH-}" ]; then PATH=\${PATH/"$__T3_DEVSHELL_PATH:"/}; fi`,
    ...(prefix.length > 0
      ? [
          `  __t3_path=${relocateForShell(prefix, root)}`,
          `  export PATH="$__t3_path:$PATH"`,
          `  export __T3_DEVSHELL_PATH="$__t3_path" __T3_DEVSHELL_NAMES=${quote(names)}`,
        ]
      : [`  export __T3_DEVSHELL_PATH='' __T3_DEVSHELL_NAMES=${quote(names)}`]),
    `  unset __t3_name __t3_path __t3_root`,
    `fi`,
    "",
  ].join("\n");
}

/**
 * Applies dev-shell hook variables over `target`, overriding inherited host values (which the
 * hook scripts already chain) while preserving explicit per-instance or per-thread overrides.
 */
export function mergeDevShellEnvironment(
  target: NodeJS.ProcessEnv,
  devShellEnv: Readonly<Record<string, string>> | undefined,
  hostEnvironment: Readonly<Record<string, string | undefined>>,
  options?: { readonly skipExecutable?: string | undefined },
): NodeJS.ProcessEnv {
  if (devShellEnv === undefined) return target;
  let merged: Record<string, string | undefined> | undefined;
  let appliedBashEnv = false;
  for (const [key, value] of Object.entries(devShellEnv)) {
    const current = target[key];
    if (current === undefined || current === hostEnvironment[key]) {
      merged ??= { ...target };
      merged[key] = value;
      if (key === "BASH_ENV" && value.length > 0) {
        appliedBashEnv = true;
      }
    }
  }
  const skipExecutable = options?.skipExecutable;
  if (appliedBashEnv && skipExecutable !== undefined && skipExecutable.length > 0) {
    merged ??= { ...target };
    merged.__T3_DEVSHELL_SKIP_EXEC = skipExecutable;
    if (merged.__T3_DEVSHELL_SKIP_PID !== undefined) {
      merged.__T3_DEVSHELL_SKIP_PID = undefined;
    }
  }
  return merged ?? target;
}

/**
 * Picks the dev shell for `$PWD` (most specific route first, falling back to any git worktree's
 * main checkout with `__t3_root` relocated to the worktree root) and waits on its `loading` marker.
 */
export function dispatcherScript(
  entries: ReadonlyArray<{
    readonly cwd: string;
    readonly root?: string | undefined;
    readonly file: string;
    readonly loading: string;
  }>,
): string {
  const normalized = entries.map((entry) => {
    const cwd = normalizeRoot(entry.cwd);
    const root = normalizeRoot(entry.root ?? cwd);
    return { ...entry, cwd, root };
  });
  const sorted = normalized.sort((a, b) => b.cwd.length - a.cwd.length);
  return [
    "# T3 Code: loads the project dev shell for the directory an agent command runs in.",
    `if [ -n "\${BASH_VERSION-}" ]; then`,
    `  __t3_skip=0`,
    `  if [ -n "\${__T3_DEVSHELL_SKIP_PID-}" ] && [ "$$" = "$__T3_DEVSHELL_SKIP_PID" ]; then`,
    `    __t3_skip=1`,
    `  elif [ -n "\${__T3_DEVSHELL_SKIP_EXEC-}" ]; then`,
    `    case "$__T3_DEVSHELL_SKIP_EXEC" in`,
    `      */*)`,
    `        if [ "\${0-}" = "$__T3_DEVSHELL_SKIP_EXEC" ]; then`,
    `          __t3_skip=1`,
    `        fi`,
    `        ;;`,
    `      *)`,
    `        case "\${0-}" in`,
    `          "$__T3_DEVSHELL_SKIP_EXEC"|*"/$__T3_DEVSHELL_SKIP_EXEC") __t3_skip=1 ;;`,
    `        esac`,
    `        ;;`,
    `    esac`,
    `    if [ "$__t3_skip" = 1 ]; then`,
    `      export __T3_DEVSHELL_SKIP_PID="$$"`,
    `    fi`,
    `  fi`,
    `  if [ "$__t3_skip" = 0 ]; then`,
    `    __t3_pick() {`,
    `      case "\${1%/}/" in`,
    ...sorted.map(({ cwd, root, file, loading }) => {
      const prefix = cwd === "/" ? "/" : `${cwd}/`;
      return `        ${quote(prefix)}*) __t3_file=${quote(file)} __t3_loading=${quote(loading)} __t3_root=${quote(root)} ;;`;
    }),
    `        *) __t3_file= __t3_loading= __t3_root= ;;`,
    `      esac`,
    `    }`,
    `    __t3_pick "\${PWD-}"`,
    `    __t3_dir=\${PWD-}`,
    `    __t3_wt_root=`,
    `    __t3_wt_main=`,
    `    while [ -n "$__t3_dir" ]; do`,
    `      if [ -f "$__t3_dir/.git" ]; then`,
    `        __t3_gitdir=`,
    `        IFS= read -r __t3_gitdir < "$__t3_dir/.git" 2>/dev/null || :`,
    `        case "$__t3_gitdir" in`,
    `          "gitdir: "*)`,
    `            __t3_gitdir=\${__t3_gitdir#gitdir: }`,
    `            __t3_gitdir=\${__t3_gitdir%$'\\r'}`,
    `            case "$__t3_gitdir" in`,
    `              /*) ;;`,
    `              *) __t3_gitdir=\${__t3_dir%/}/$__t3_gitdir ;;`,
    `            esac`,
    `            case "$__t3_gitdir" in`,
    `              */.git/worktrees/*)`,
    `                __t3_wt_main=\${__t3_gitdir%%/.git/worktrees/*}`,
    `                case "$__t3_wt_main" in`,
    `                  */../*|*/..|*/./*|*/.)`,
    `                    __t3_wt_main=$(cd -P -- "$__t3_wt_main" 2>/dev/null && printf '%s' "$PWD" || printf '%s' "$__t3_wt_main")`,
    `                    ;;`,
    `                esac`,
    `                __t3_wt_root=$__t3_dir`,
    `                ;;`,
    `            esac`,
    `            ;;`,
    `        esac`,
    `        break`,
    `      elif [ -d "$__t3_dir/.git" ]; then`,
    `        break`,
    `      fi`,
    `      [ "$__t3_dir" != "/" ] || break`,
    `      __t3_dir=\${__t3_dir%/*}`,
    `      [ -n "$__t3_dir" ] || __t3_dir=/`,
    `    done`,
    `    if [ -n "$__t3_wt_main" ]; then`,
    `      __t3_use_wt=0`,
    `      if [ -z "$__t3_file" ] || [ "$__t3_root" = "/" ]; then`,
    `        __t3_use_wt=1`,
    `      elif [ "$__t3_root" != "$__t3_wt_root" ]; then`,
    `        case "$__t3_wt_root/" in`,
    `          "$__t3_root/"*) __t3_use_wt=1 ;;`,
    `        esac`,
    `      fi`,
    `      if [ "$__t3_use_wt" = 1 ]; then`,
    `        __t3_pick "$__t3_wt_main"`,
    `        [ -z "$__t3_file" ] || __t3_root=$__t3_wt_root`,
    `      fi`,
    `    fi`,
    `    if [ -n "$__t3_file" ]; then`,
    `      __t3_wait=0`,
    `      while [ ! -r "$__t3_file" ] && [ -e "$__t3_loading" ] && [ "$__t3_wait" -lt ${FIRST_SHELL_WAIT_STEPS} ]; do`,
    `        sleep 0.5 2>/dev/null || break`,
    `        __t3_wait=$((__t3_wait + 1))`,
    `      done`,
    `      [ ! -r "$__t3_file" ] || . "$__t3_file"`,
    `    fi`,
    `    unset -f __t3_pick`,
    `    unset __t3_file __t3_loading __t3_root __t3_wait __t3_dir __t3_gitdir __t3_wt_root __t3_wt_main __t3_use_wt`,
    `  fi`,
    `  unset __t3_skip`,
    `fi`,
    "",
  ].join("\n");
}

class DevShellFsError extends Schema.TaggedError<
  DevShellFsError,
  { readonly brand: unique symbol }
>()("DevShellFsError", {
  cause: Schema.Defect(),
}) {}

const decodeJson = Schema.decodeUnknownOption(Schema.fromJsonString(Schema.Unknown));
const encodeJson = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));

const fsTry = <A>(thunk: () => Promise<A>) =>
  Effect.tryPromise({ try: thunk, catch: (cause) => new DevShellFsError({ cause }) });

const pathExists = (path: string) =>
  fsTry(() => NodeFSP.stat(path)).pipe(
    Effect.as(true),
    Effect.orElseSucceed(() => false),
  );

const writeAtomic = (path: string, content: string) =>
  fsTry(async () => {
    const pending = `${path}.${NodeCrypto.randomUUID()}.pending`;
    try {
      await NodeFSP.writeFile(pending, content, { mode: 0o600 });
      await NodeFSP.rename(pending, path);
    } catch (error) {
      await NodeFSP.rm(pending, { force: true }).catch(() => undefined);
      throw error;
    }
  });

const removePath = (path: string) =>
  fsTry(() => NodeFSP.rm(path, { force: true })).pipe(Effect.ignore);

const readDirNames = (directory: string) =>
  fsTry(() => NodeFSP.readdir(directory)).pipe(Effect.orElseSucceed(() => [] as Array<string>));

const readJsonFile = (path: string) =>
  fsTry(() => NodeFSP.readFile(path, "utf8")).pipe(
    Effect.map((text) => Option.getOrUndefined(decodeJson(text))),
    Effect.orElseSucceed(() => undefined),
  );

type CaptureSource = "direnv" | "nix";

interface FlakeEntry {
  readonly key: string;
  readonly flake: string;
  readonly file: string;
  readonly metadata: string;
  readonly loading: string;
  readonly ownedProfile: string;
  fingerprint: string | undefined;
  loaded: boolean;
  source: CaptureSource | undefined;
  profile: string | undefined;
  profileOwned: boolean;
  running: boolean;
  recheckRequested: boolean;
  loadingReady: Deferred.Deferred<void> | undefined;
  idle: Deferred.Deferred<void> | undefined;
}

interface StoredFlake {
  readonly version: 2;
  readonly flake: string;
  readonly fingerprint: string;
  readonly loaded: boolean;
  readonly source?: CaptureSource | undefined;
  readonly profile?: string | undefined;
  readonly profileOwned?: boolean | undefined;
}

interface StoredRoute {
  readonly cwd: string;
  readonly flake: string;
}

interface StoredRoutesFile {
  readonly version: 2;
  readonly routes: ReadonlyArray<StoredRoute>;
}

interface LoadingMarker {
  readonly flake: string;
  readonly cwd: string;
}

function parseStoredFlake(value: unknown): StoredFlake | undefined {
  if (typeof value !== "object" || value === null) return undefined;
  const record = value as Record<string, unknown>;
  if (
    record.version !== 2 ||
    typeof record.flake !== "string" ||
    typeof record.fingerprint !== "string"
  ) {
    return undefined;
  }
  const source = record.source === "direnv" || record.source === "nix" ? record.source : undefined;
  return {
    version: 2,
    flake: normalizeRoot(record.flake),
    fingerprint: record.fingerprint,
    loaded: record.loaded === true,
    ...(source !== undefined ? { source } : {}),
    ...(typeof record.profile === "string" ? { profile: record.profile } : {}),
    ...(typeof record.profileOwned === "boolean" ? { profileOwned: record.profileOwned } : {}),
  };
}

function parseStoredRoutes(value: unknown): ReadonlyArray<StoredRoute> {
  if (typeof value !== "object" || value === null) return [];
  const record = value as Record<string, unknown>;
  if (record.version !== 2 || !Array.isArray(record.routes)) return [];
  const parsed: Array<StoredRoute> = [];
  for (const item of record.routes) {
    if (typeof item !== "object" || item === null) continue;
    const entry = item as Record<string, unknown>;
    if (typeof entry.cwd === "string" && typeof entry.flake === "string") {
      parsed.push({ cwd: normalizeRoot(entry.cwd), flake: normalizeRoot(entry.flake) });
    }
  }
  return parsed;
}

function parseLoadingMarker(value: unknown): LoadingMarker | undefined {
  if (typeof value !== "object" || value === null) return undefined;
  const record = value as Record<string, unknown>;
  if (typeof record.flake !== "string" || typeof record.cwd !== "string") return undefined;
  return { flake: normalizeRoot(record.flake), cwd: normalizeRoot(record.cwd) };
}

function parseLegacyStoredEntry(value: unknown): StoredRoute | undefined {
  if (typeof value !== "object" || value === null) return undefined;
  const record = value as Record<string, unknown>;
  if (typeof record.flake !== "string" || typeof record.cwd !== "string") return undefined;
  return { flake: normalizeRoot(record.flake), cwd: normalizeRoot(record.cwd) };
}

/** Finds an unowned profile or Nix store path produced by `direnv` so GC invalidates the cache. */
const findDirenvProfile = Effect.fn("DevShellEnvironment.findDirenvProfile")(function* (
  flake: string,
  pathPrefix: string,
) {
  const direnvDir = NodePath.join(flake, ".direnv");
  const names = yield* readDirNames(direnvDir);
  const candidates = names
    .filter(
      (name) =>
        name === "flake-profile" ||
        (name.startsWith("flake-profile-") && !name.endsWith(".rc") && !name.endsWith("-link")),
    )
    .sort(compareCodePoints);
  for (const name of candidates) {
    const candidate = NodePath.join(direnvDir, name);
    if (yield* pathExists(candidate)) return candidate;
  }
  for (const segment of pathPrefix.split(":")) {
    if (segment.startsWith("/nix/store/") && (yield* pathExists(segment))) {
      return segment;
    }
  }
  return undefined;
});

/** Removes older Nix profile generation links while keeping the active generation intact. */
const pruneOldProfileGenerations = Effect.fn("DevShellEnvironment.pruneOldProfileGenerations")(
  function* (flakesDir: string, key: string, activeProfilePath: string) {
    const target = yield* fsTry(() => NodeFSP.readlink(activeProfilePath)).pipe(
      Effect.orElseSucceed(() => undefined),
    );
    if (target === undefined) return;
    const activeLinkName = NodePath.basename(target);
    const prefix = `${key}.profile-`;
    const names = yield* readDirNames(flakesDir);
    const stale = names.filter(
      (name) => name.startsWith(prefix) && name.endsWith("-link") && name !== activeLinkName,
    );
    yield* Effect.forEach(stale, (name) => removePath(NodePath.join(flakesDir, name)), {
      concurrency: STAT_CONCURRENCY,
      discard: true,
    });
  },
);

/** Removes an owned Nix profile symlink and all of its generation links so Nix can GC it. */
const removeOwnedProfile = Effect.fn("DevShellEnvironment.removeOwnedProfile")(function* (
  flakesDir: string,
  key: string,
) {
  const prefix = `${key}.profile-`;
  const names = yield* readDirNames(flakesDir);
  const targets = [
    `${key}.profile`,
    ...names.filter((name) => name.startsWith(prefix) && name.endsWith("-link")),
  ];
  yield* Effect.forEach(targets, (name) => removePath(NodePath.join(flakesDir, name)), {
    concurrency: STAT_CONCURRENCY,
    discard: true,
  });
});

export class DevShellEnvironment extends Context.Service<
  DevShellEnvironment,
  {
    /** Makes an agent's shells source the dev shell of the directory each command runs in. */
    readonly environment: Readonly<Record<string, string>>;
    /** The same for Claude Code, which re-exports its own PATH after the shell's startup files. */
    readonly claudeEnvironment: Readonly<Record<string, string>>;
    /**
     * Tracks the dev shell of `cwd` without waiting for Nix or direnv; commands wait for a first
     * capture themselves. Never fails.
     */
    readonly prepare: (cwd: string) => Effect.Effect<void>;
    /** Waits until all in-flight background dev shell checks finish. */
    readonly drain: Effect.Effect<void>;
  }
>()("t3/provider/DevShellEnvironment") {}

const disabled = DevShellEnvironment.of({
  environment: {},
  claudeEnvironment: {},
  prepare: Effect.fn("DevShellEnvironment.prepareDisabled")(function* (_cwd: string) {}),
  drain: Effect.void,
});

const make = Effect.gen(function* () {
  const platform = yield* HostProcess.Platform;
  const hostEnvironment = yield* HostProcess.Environment;
  if (platform === "win32" || hostEnvironment[DEV_SHELL_DISABLE_ENV] === "0") return disabled;

  const serviceScope = yield* Scope.Scope;
  const runner = yield* ProcessRunner.make();
  const hasCommand = (command: string, args: ReadonlyArray<string>) =>
    runner.run({ command, args, env: hostEnvironment, timeout: GIT_TIMEOUT }).pipe(
      Effect.map((result) => result.code === 0),
      Effect.orElseSucceed(() => false),
    );
  const [hasNix, hasDirenv] = yield* Effect.all(
    [hasCommand("nix", ["--version"]), hasCommand("direnv", ["--version"])],
    { concurrency: "unbounded" },
  );
  if (!hasNix && !hasDirenv) return disabled;

  const { stateDir } = yield* ServerConfig.ServerConfig;
  const directory = NodePath.join(stateDir, "dev-shells");
  const flakesDir = NodePath.join(directory, "flakes");
  yield* fsTry(() => NodeFSP.mkdir(flakesDir, { recursive: true, mode: 0o700 })).pipe(Effect.orDie);

  const dispatcher = NodePath.join(directory, "agent-shell.sh");
  const bashEnvFile = NodePath.join(directory, "bash-env.sh");
  const claudeEnvFile = NodePath.join(directory, "claude-env.sh");
  const routesFile = NodePath.join(directory, "routes.json");
  const capturePermits = yield* Semaphore.make(2);
  const routeWriteLock = yield* Semaphore.make(1);

  const flakes = new Map<string, FlakeEntry>();
  const routes = new Map<string, string>();
  const gitRootCache = new Map<string, { readonly commonDir: string; readonly toplevel: string }>();

  const flakeEntryFor = (rawFlake: string): FlakeEntry => {
    const flake = normalizeRoot(rawFlake);
    const existing = flakes.get(flake);
    if (existing !== undefined) return existing;
    const key = hash(flake);
    const entry: FlakeEntry = {
      key,
      flake,
      file: NodePath.join(flakesDir, `${key}.sh`),
      metadata: NodePath.join(flakesDir, `${key}.json`),
      loading: NodePath.join(flakesDir, `${key}.loading`),
      ownedProfile: NodePath.join(flakesDir, `${key}.profile`),
      fingerprint: undefined,
      loaded: false,
      source: undefined,
      profile: undefined,
      profileOwned: false,
      running: false,
      recheckRequested: false,
      loadingReady: undefined,
      idle: undefined,
    };
    flakes.set(flake, entry);
    return entry;
  };

  const writeStoredFlake = (entry: FlakeEntry) => {
    if (entry.fingerprint === undefined) return Effect.void;
    const payload: StoredFlake = {
      version: 2,
      flake: entry.flake,
      fingerprint: entry.fingerprint,
      loaded: entry.loaded,
      ...(entry.source !== undefined ? { source: entry.source } : {}),
      ...(entry.profile !== undefined ? { profile: entry.profile } : {}),
      ...(entry.profile !== undefined ? { profileOwned: entry.profileOwned } : {}),
    };
    return writeAtomic(entry.metadata, `${encodeJson(payload)}\n`).pipe(Effect.ignore);
  };

  const writeLoading = (entry: FlakeEntry, cwd: string) =>
    writeAtomic(
      entry.loading,
      `${encodeJson({ flake: entry.flake, cwd } satisfies LoadingMarker)}\n`,
    ).pipe(Effect.ignore);

  const pruneDeadRoutes = Effect.fn("DevShellEnvironment.pruneDeadRoutes")(function* (
    keepCwd?: string,
  ) {
    const entries = [...routes.entries()].filter(([cwd]) => cwd !== keepCwd);
    if (entries.length === 0) return;
    const alive = yield* Effect.forEach(
      entries,
      ([cwd, flake]) =>
        Effect.all([pathExists(cwd), pathExists(flake)], { concurrency: "unbounded" }).pipe(
          Effect.map(([cwdExists, flakeExists]) => ({ cwd, alive: cwdExists && flakeExists })),
        ),
      { concurrency: STAT_CONCURRENCY },
    );
    for (const item of alive) {
      if (!item.alive) routes.delete(item.cwd);
    }
  });

  const persistRoutes = Effect.fn("DevShellEnvironment.persistRoutes")(function* (options?: {
    readonly prune?: boolean;
    readonly keepCwd?: string;
  }) {
    yield* routeWriteLock.withPermits(1)(
      Effect.gen(function* () {
        if (options?.prune) {
          yield* pruneDeadRoutes(options.keepCwd);
        }
        const routeEntries: Array<StoredRoute> = [...routes.entries()]
          .map(([cwd, flake]) => ({ cwd, flake }))
          .sort((a, b) => compareCodePoints(a.cwd, b.cwd));
        const payload: StoredRoutesFile = { version: 2, routes: routeEntries };
        // Always publish every known flake root alongside explicit routes so unregistered git
        // worktrees can resolve their main checkout's flake dynamically in `agent-shell.sh`.
        const dispatcherByCwd = new Map<
          string,
          {
            readonly cwd: string;
            readonly root: string;
            readonly file: string;
            readonly loading: string;
          }
        >();
        for (const entry of flakes.values()) {
          dispatcherByCwd.set(entry.flake, {
            cwd: entry.flake,
            root: entry.flake,
            file: entry.file,
            loading: entry.loading,
          });
        }
        for (const { cwd, flake } of routeEntries) {
          const entry = flakeEntryFor(flake);
          dispatcherByCwd.set(cwd, { cwd, root: cwd, file: entry.file, loading: entry.loading });
        }
        yield* writeAtomic(routesFile, `${encodeJson(payload)}\n`);
        yield* writeAtomic(dispatcher, dispatcherScript([...dispatcherByCwd.values()]));
      }).pipe(
        Effect.catch((error) =>
          Effect.logWarning("Could not write dev shell dispatcher routes", { cause: error.cause }),
        ),
      ),
    );
  });

  const hasShellConfig = Effect.fn("DevShellEnvironment.hasShellConfig")(function* (
    candidate: string,
  ) {
    if (hasDirenv && (yield* pathExists(NodePath.join(candidate, ".envrc")))) return true;
    if (hasNix && (yield* pathExists(NodePath.join(candidate, "flake.nix")))) return true;
    return false;
  });

  /**
   * Resolves a working directory to its git common dir and worktree toplevel in one git call.
   * Positive git results are cached with a bounded Map to avoid spawning git repeatedly.
   */
  const resolveGitRoots = Effect.fn("DevShellEnvironment.resolveGitRoots")(function* (cwd: string) {
    const cached = gitRootCache.get(cwd);
    if (cached !== undefined) return cached;
    const output = yield* runner
      .run({
        command: "git",
        args: [
          "-C",
          cwd,
          "rev-parse",
          "--path-format=absolute",
          "--git-common-dir",
          "--show-toplevel",
        ],
        env: hostEnvironment,
        timeout: GIT_TIMEOUT,
      })
      .pipe(
        Effect.map((result) => (result.code === 0 ? result.stdout.trim() : undefined)),
        Effect.orElseSucceed(() => undefined),
      );
    if (output === undefined) return undefined;
    const lines = output.split(/\r?\n/);
    const commonDir = lines[0]?.trim();
    const toplevel = lines[1]?.trim();
    if (!commonDir || !toplevel) return undefined;
    const resolved = {
      commonDir: normalizeRoot(commonDir),
      toplevel: normalizeRoot(toplevel),
    };
    if (gitRootCache.size >= MAX_GIT_ROOT_CACHE) {
      const oldest = gitRootCache.keys().next().value;
      if (oldest !== undefined) gitRootCache.delete(oldest);
    }
    gitRootCache.set(cwd, resolved);
    return resolved;
  });

  /**
   * Finds the project flake/envrc root (preferring the main checkout so worktrees share one cache
   * and one `direnv allow`) and the directory root to register in the dispatcher.
   */
  const resolveProject = Effect.fn("DevShellEnvironment.resolveProject")(function* (
    rawCwd: string,
  ) {
    const cwd = normalizeRoot(rawCwd);
    const gitRoots = yield* resolveGitRoots(cwd);
    const mainCheckout =
      gitRoots !== undefined && gitRoots.commonDir.endsWith("/.git")
        ? normalizeRoot(NodePath.dirname(gitRoots.commonDir))
        : undefined;
    const toplevel = gitRoots?.toplevel;
    const candidates: Array<string> = [];
    for (const candidate of [mainCheckout, toplevel, cwd]) {
      if (candidate !== undefined && !candidates.includes(candidate)) {
        candidates.push(candidate);
      }
    }
    let flake: string | undefined;
    for (const candidate of candidates) {
      if (yield* hasShellConfig(candidate)) {
        flake = candidate;
        break;
      }
    }
    if (flake === undefined) return undefined;
    // Register the worktree toplevel unless cwd is a symlink alias outside the resolved toplevel.
    const routeRoot =
      toplevel !== undefined && (cwd === toplevel || cwd.startsWith(`${toplevel}/`))
        ? toplevel
        : cwd;
    return { flake, routeRoot };
  });

  /**
   * Computes a fast, non-blocking fingerprint of Nix and direnv definition files in `flake`.
   * Uses `git ls-files` (reads only `.git/index`, never traversing large data directories)
   * combined with flat root and `nix/` lookups for untracked or non-git projects.
   */
  const flakeFingerprint = Effect.fn("DevShellEnvironment.flakeFingerprint")(function* (
    flake: string,
  ) {
    const relativePaths = new Set<string>(ROOT_WATCH_FILES);
    const [rootNames, nixDirNames, gitTracked] = yield* Effect.all(
      [
        readDirNames(flake),
        readDirNames(NodePath.join(flake, "nix")),
        runner
          .run({
            command: "git",
            args: [
              "-C",
              flake,
              "ls-files",
              "-z",
              "--",
              "*.nix",
              "flake.lock",
              ":(glob)**/flake.lock",
              ".envrc",
              "devshell.toml",
            ],
            env: hostEnvironment,
            timeout: GIT_TIMEOUT,
          })
          .pipe(
            Effect.map((result) => (result.code === 0 ? result.stdout : "")),
            Effect.orElseSucceed(() => ""),
          ),
      ],
      { concurrency: "unbounded" },
    );
    for (const name of rootNames) {
      if (name.endsWith(".nix")) relativePaths.add(name);
    }
    for (const name of nixDirNames) {
      if (name.endsWith(".nix")) relativePaths.add(`nix/${name}`);
    }
    if (gitTracked.length > 0) {
      for (const rel of gitTracked.split("\0")) {
        if (rel.length > 0) relativePaths.add(rel);
      }
    }
    const sortedPaths = [...relativePaths].sort(compareCodePoints);
    const parts = yield* Effect.forEach(
      sortedPaths,
      (rel) =>
        fsTry(() => NodeFSP.stat(NodePath.join(flake, rel), { bigint: true })).pipe(
          Effect.map((stat) => (stat.isFile() ? `${rel}:${stat.mtimeNs}:${stat.size}` : undefined)),
          Effect.orElseSucceed(() => undefined),
        ),
      { concurrency: STAT_CONCURRENCY },
    );
    const lines = parts.filter((part): part is string => part !== undefined);
    return hash(`${FINGERPRINT_VERSION}\n${lines.join("\n")}`);
  });

  const captureIfNeeded = Effect.fn("DevShellEnvironment.captureIfNeeded")(function* (
    entry: FlakeEntry,
  ) {
    const fingerprint = yield* flakeFingerprint(entry.flake);
    const [scriptExists, profileValid] = yield* Effect.all(
      [
        pathExists(entry.file),
        entry.profile === undefined ? Effect.succeed(true) : pathExists(entry.profile),
      ],
      { concurrency: "unbounded" },
    );
    if (entry.fingerprint === fingerprint && (entry.loaded ? scriptExists && profileValid : true)) {
      return;
    }

    const [hasEnvrc, hasFlakeNix] = yield* Effect.all(
      [
        pathExists(NodePath.join(entry.flake, ".envrc")),
        pathExists(NodePath.join(entry.flake, "flake.nix")),
      ],
      { concurrency: "unbounded" },
    );
    const canTryDirenv = hasDirenv && hasEnvrc;
    const canTryNix = hasNix && hasFlakeNix;
    if (!canTryDirenv && !canTryNix) return;

    const runInFlake = (command: string, args: ReadonlyArray<string>) =>
      runner.run({
        command,
        args,
        cwd: entry.flake,
        env: hostEnvironment,
        timeout: CAPTURE_TIMEOUT,
        maxOutputBytes: MAX_OUTPUT_BYTES,
      });

    // The runner extends the server's environment, so `env -0` gives the exact baseline.
    const baseResult = yield* runInFlake("env", ["-0"]).pipe(Effect.result);
    if (baseResult._tag === "Failure" || baseResult.success.code !== 0) {
      yield* Effect.logWarning("Could not read base environment for project dev shell", {
        flake: entry.flake,
      });
      return;
    }
    const baseMap = parseEnvironment(baseResult.success.stdout);
    const baseRecord = Object.fromEntries(baseMap);

    if (canTryDirenv) {
      const direnvResult = yield* runInFlake("env", [
        "-u",
        "DIRENV_DIR",
        "-u",
        "DIRENV_DIFF",
        "-u",
        "DIRENV_FILE",
        "-u",
        "DIRENV_WATCHES",
        "direnv",
        "export",
        "json",
      ]).pipe(capturePermits.withPermits(1), Effect.result);

      let direnvDelta: Record<string, unknown> | undefined;
      if (direnvResult._tag === "Success" && direnvResult.success.code === 0) {
        const trimmed = direnvResult.success.stdout.trim();
        if (trimmed.length === 0) {
          direnvDelta = {};
        } else {
          const parsed = Option.getOrUndefined(decodeJson(trimmed));
          if (typeof parsed === "object" && parsed !== null && !Array.isArray(parsed)) {
            direnvDelta = parsed as Record<string, unknown>;
          }
        }
      }

      const exportedEntries =
        direnvDelta === undefined
          ? []
          : Object.entries(direnvDelta).filter(
              ([name, value]) => !DIRENV_VARIABLE.test(name) && typeof value === "string",
            );

      if (direnvDelta !== undefined && (exportedEntries.length > 0 || !canTryNix)) {
        const shell = new Map(baseMap);
        for (const [name, value] of Object.entries(direnvDelta)) {
          if (DIRENV_VARIABLE.test(name)) continue;
          if (typeof value === "string") shell.set(name, value);
          else if (value === null) shell.delete(name);
        }
        yield* writeAtomic(
          entry.file,
          devShellScript({ flake: entry.flake, base: baseRecord, shell }),
        );
        if (entry.profileOwned) {
          yield* removeOwnedProfile(flakesDir, entry.key);
        }
        const basePath = new Set((baseRecord.PATH ?? "").split(":"));
        const pathPrefix = [...new Set((shell.get("PATH") ?? "").split(":"))]
          .filter((segment) => segment.length > 0 && !basePath.has(segment))
          .join(":");
        const direnvProfile = yield* findDirenvProfile(entry.flake, pathPrefix);
        entry.fingerprint = fingerprint;
        entry.loaded = true;
        entry.source = "direnv";
        entry.profile = direnvProfile;
        entry.profileOwned = false;
        yield* writeStoredFlake(entry);
        yield* Effect.logInfo("Loaded the project dev shell for agent shells", {
          flake: entry.flake,
          source: "direnv",
        });
        return;
      }

      const direnvStderr =
        direnvResult._tag === "Success" ? direnvResult.success.stderr.trim() : "";
      const isBlocked = direnvStderr.includes("is blocked");
      if (canTryNix) {
        yield* Effect.logWarning(
          "Could not load project dev shell via direnv; falling back to nix develop",
          {
            flake: entry.flake,
            cause:
              direnvResult._tag === "Failure"
                ? direnvResult.failure
                : direnvStderr.split("\n").slice(-5).join("\n"),
          },
        );
      } else {
        yield* Effect.logWarning(
          "Could not load the project dev shell; agents keep the previous one",
          {
            flake: entry.flake,
            source: "direnv",
            cause:
              direnvResult._tag === "Failure"
                ? direnvResult.failure
                : direnvStderr.split("\n").slice(-5).join("\n"),
          },
        );
        // Leave blocked .envrc unpinned so running `direnv allow` takes effect on next prepare.
        if (!isBlocked) {
          entry.fingerprint = fingerprint;
          entry.loaded = false;
          entry.source = "direnv";
          yield* writeStoredFlake(entry);
        }
        return;
      }
    }

    if (!canTryNix) return;

    const nixResult = yield* runInFlake("nix", [
      "develop",
      "--no-warn-dirty",
      "--profile",
      entry.ownedProfile,
      entry.flake,
      "--command",
      "env",
      "-0",
    ]).pipe(capturePermits.withPermits(1), Effect.result);

    const loaded = nixResult._tag === "Success" && nixResult.success.code === 0;
    if (loaded) {
      yield* writeAtomic(
        entry.file,
        devShellScript({
          flake: entry.flake,
          base: baseRecord,
          shell: parseEnvironment(nixResult.success.stdout),
        }),
      );
      const hasProfile = yield* pathExists(entry.ownedProfile);
      if (hasProfile) {
        yield* pruneOldProfileGenerations(flakesDir, entry.key, entry.ownedProfile);
        entry.profile = entry.ownedProfile;
        entry.profileOwned = true;
      } else {
        entry.profile = undefined;
        entry.profileOwned = false;
      }
      entry.fingerprint = fingerprint;
      entry.loaded = true;
      entry.source = "nix";
      yield* writeStoredFlake(entry);
      yield* Effect.logInfo("Loaded the project dev shell for agent shells", {
        flake: entry.flake,
        source: "nix",
      });
    } else {
      yield* Effect.logWarning(
        "Could not load the project dev shell; agents keep the previous one",
        {
          flake: entry.flake,
          source: "nix",
          cause:
            nixResult._tag === "Failure"
              ? nixResult.failure
              : nixResult.success.stderr.trim().split("\n").slice(-5).join("\n"),
        },
      );
      entry.fingerprint = fingerprint;
      entry.loaded = false;
      entry.source = "nix";
      yield* writeStoredFlake(entry);
    }
  });

  const scheduleFlakeCheck = Effect.fn("DevShellEnvironment.scheduleFlakeCheck")(function* (
    entry: FlakeEntry,
    routeRoot: string,
    options?: { readonly registerRoute?: boolean },
  ) {
    const registerRoute = options?.registerRoute !== false;
    const routeAdded = registerRoute && routes.get(routeRoot) !== entry.flake;
    if (routeAdded) {
      routes.set(routeRoot, entry.flake);
    }

    if (entry.running) {
      entry.recheckRequested = true;
      const ready = entry.loadingReady;
      if (ready !== undefined) {
        yield* Deferred.await(ready);
      }
      if (routeAdded) {
        yield* persistRoutes({
          prune: routes.size > ROUTE_PRUNE_THRESHOLD,
          keepCwd: routeRoot,
        });
      }
      return;
    }

    // Claim synchronously before any async I/O so concurrent prepares coalesce cleanly.
    const ready = Deferred.makeUnsafe<void>();
    const idle = Deferred.makeUnsafe<void>();
    entry.running = true;
    entry.recheckRequested = false;
    entry.loadingReady = ready;
    entry.idle = idle;
    let forked = false;

    yield* Effect.gen(function* () {
      const first = !(yield* pathExists(entry.file));
      if (first) {
        yield* writeLoading(entry, routeRoot);
      }
      yield* Deferred.succeed(ready, undefined);
      if (routeAdded) {
        yield* persistRoutes({
          prune: routes.size > ROUTE_PRUNE_THRESHOLD,
          keepCwd: routeRoot,
        });
      }

      const task = Effect.gen(function* () {
        let keepChecking = true;
        while (keepChecking) {
          entry.recheckRequested = false;
          yield* captureIfNeeded(entry).pipe(
            Effect.catchCauseIf(
              (cause) => !Cause.hasInterruptsOnly(cause),
              (cause) =>
                Effect.logWarning("Could not check the project dev shell", {
                  flake: entry.flake,
                  cause,
                }),
            ),
          );
          keepChecking = entry.recheckRequested;
        }
        if (first) {
          yield* removePath(entry.loading);
        }
      }).pipe(
        Effect.ensuring(
          Effect.gen(function* () {
            entry.running = false;
            entry.loadingReady = undefined;
            entry.idle = undefined;
            yield* Deferred.succeed(idle, undefined);
          }),
        ),
      );

      yield* task.pipe(Effect.forkIn(serviceScope));
      forked = true;
    }).pipe(
      Effect.onExit(() =>
        Effect.gen(function* () {
          yield* Deferred.succeed(ready, undefined);
          if (!forked) {
            entry.running = false;
            entry.loadingReady = undefined;
            entry.idle = undefined;
            yield* Deferred.succeed(idle, undefined);
          }
        }),
      ),
    );
  });

  const drain = Effect.fn("DevShellEnvironment.drain")(function* () {
    while (true) {
      const active = [...flakes.values()]
        .map((entry) => entry.idle)
        .filter((deferred): deferred is Deferred.Deferred<void> => deferred !== undefined);
      if (active.length === 0) return;
      yield* Effect.forEach(active, Deferred.await, { concurrency: "unbounded", discard: true });
    }
  });

  const prepare = Effect.fn("DevShellEnvironment.prepare")(
    function* (cwd: string) {
      const resolved = yield* resolveProject(cwd);
      if (resolved === undefined) return;
      const entry = flakeEntryFor(resolved.flake);
      yield* scheduleFlakeCheck(entry, resolved.routeRoot);
    },
    (effect, cwd) =>
      effect.pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("Could not prepare the project dev shell", { cwd, cause }),
        ),
      ),
  );

  // Startup: restore v2 state, migrate/clean legacy v1 per-cwd files, prune dead entries, and
  // resume any first captures left unfinished by a previous server process.
  const unfinished = new Map<string, { readonly entry: FlakeEntry; readonly cwd: string }>();

  const storedRoutes = parseStoredRoutes(yield* readJsonFile(routesFile));
  for (const route of storedRoutes) {
    routes.set(route.cwd, route.flake);
  }

  const flakeFiles = yield* readDirNames(flakesDir);
  for (const name of flakeFiles) {
    const filePath = NodePath.join(flakesDir, name);
    if (name.endsWith(".pending")) {
      yield* removePath(filePath);
      continue;
    }
    if (name.endsWith(".json")) {
      const stored = parseStoredFlake(yield* readJsonFile(filePath));
      if (stored === undefined) {
        yield* removePath(filePath);
        continue;
      }
      const exists = yield* pathExists(stored.flake);
      if (!exists) {
        const deadKey = hash(stored.flake);
        yield* removePath(filePath);
        yield* removePath(NodePath.join(flakesDir, `${deadKey}.sh`));
        yield* removePath(NodePath.join(flakesDir, `${deadKey}.loading`));
        if (stored.profileOwned) {
          yield* removeOwnedProfile(flakesDir, deadKey);
        }
        continue;
      }
      const entry = flakeEntryFor(stored.flake);
      entry.fingerprint = stored.fingerprint;
      entry.loaded = stored.loaded;
      entry.source = stored.source;
      entry.profile = stored.profile;
      entry.profileOwned = stored.profileOwned === true;
      continue;
    }
    if (name.endsWith(".loading")) {
      const marker = parseLoadingMarker(yield* readJsonFile(filePath));
      const flakeExists = marker !== undefined && (yield* pathExists(marker.flake));
      if (marker !== undefined && flakeExists) {
        const entry = flakeEntryFor(marker.flake);
        if (yield* pathExists(marker.cwd)) {
          routes.set(marker.cwd, entry.flake);
        }
        if (!(yield* pathExists(entry.file))) {
          unfinished.set(entry.flake, { entry, cwd: marker.cwd });
          if (filePath !== entry.loading) {
            yield* removePath(filePath);
          }
        } else {
          yield* removePath(filePath);
        }
      } else {
        yield* removePath(filePath);
      }
    }
  }

  // Clean up legacy v1 flat per-cwd files in `<stateDir>/dev-shells/` and preserve live routes.
  const topLevelNames = yield* readDirNames(directory);
  for (const name of topLevelNames) {
    if (
      name === "flakes" ||
      name === "agent-shell.sh" ||
      name === "bash-env.sh" ||
      name === "claude-env.sh" ||
      name === "routes.json"
    ) {
      continue;
    }
    const filePath = NodePath.join(directory, name);
    if (name.endsWith(".loading")) {
      const marker = parseLoadingMarker(yield* readJsonFile(filePath));
      if (
        marker !== undefined &&
        (yield* pathExists(marker.flake)) &&
        (yield* pathExists(marker.cwd))
      ) {
        const entry = flakeEntryFor(marker.flake);
        routes.set(marker.cwd, entry.flake);
        if (!(yield* pathExists(entry.file))) {
          unfinished.set(entry.flake, { entry, cwd: marker.cwd });
        }
      }
      yield* removePath(filePath);
      continue;
    }
    if (name.endsWith(".json")) {
      const legacy = parseLegacyStoredEntry(yield* readJsonFile(filePath));
      if (
        legacy !== undefined &&
        (yield* pathExists(legacy.flake)) &&
        (yield* pathExists(legacy.cwd))
      ) {
        const entry = flakeEntryFor(legacy.flake);
        routes.set(legacy.cwd, entry.flake);
        if (!(yield* pathExists(entry.file)) && !unfinished.has(entry.flake)) {
          unfinished.set(entry.flake, { entry, cwd: legacy.cwd });
        }
      }
      yield* removePath(filePath);
      continue;
    }
    if (name.endsWith(".sh") || name.endsWith(".pending")) {
      yield* removePath(filePath);
    }
  }

  // Write loading markers for resumed captures before publishing the dispatcher.
  for (const { entry, cwd } of unfinished.values()) {
    yield* writeLoading(entry, cwd);
  }
  yield* persistRoutes({ prune: true }).pipe(Effect.orDie);

  // Claude Code reads CLAUDE_ENV_FILE once per session, so it only points at the live dispatcher.
  const userClaudeEnvFile =
    hostEnvironment.CLAUDE_ENV_FILE && hostEnvironment.CLAUDE_ENV_FILE !== claudeEnvFile
      ? hostEnvironment.CLAUDE_ENV_FILE
      : undefined;
  yield* writeAtomic(
    claudeEnvFile,
    [
      ...(userClaudeEnvFile
        ? [`[ ! -r ${quote(userClaudeEnvFile)} ] || . ${quote(userClaudeEnvFile)}`]
        : []),
      `[ ! -r ${quote(dispatcher)} ] || . ${quote(dispatcher)}`,
      "",
    ].join("\n"),
  ).pipe(Effect.orDie);

  const userBashEnv =
    hostEnvironment.BASH_ENV &&
    hostEnvironment.BASH_ENV !== dispatcher &&
    hostEnvironment.BASH_ENV !== bashEnvFile
      ? hostEnvironment.BASH_ENV
      : undefined;
  let effectiveBashEnv = dispatcher;
  if (userBashEnv) {
    yield* writeAtomic(
      bashEnvFile,
      [
        `[ ! -r ${quote(userBashEnv)} ] || . ${quote(userBashEnv)}`,
        `[ ! -r ${quote(dispatcher)} ] || . ${quote(dispatcher)}`,
        "",
      ].join("\n"),
    ).pipe(Effect.orDie);
    effectiveBashEnv = bashEnvFile;
  } else {
    yield* removePath(bashEnvFile);
  }

  const userPromptCommand = hostEnvironment.PROMPT_COMMAND?.trim();
  const dispatcherPromptCommand = `. ${quote(dispatcher)}`;
  const effectivePromptCommand =
    userPromptCommand && !userPromptCommand.includes(dispatcher)
      ? `${userPromptCommand.replace(/;\s*$/, "")}; ${dispatcherPromptCommand}`
      : dispatcherPromptCommand;

  for (const { entry, cwd } of unfinished.values()) {
    yield* scheduleFlakeCheck(entry, cwd, { registerRoute: false });
  }

  return DevShellEnvironment.of({
    environment: { BASH_ENV: effectiveBashEnv, PROMPT_COMMAND: effectivePromptCommand },
    claudeEnvironment: { CLAUDE_ENV_FILE: claudeEnvFile },
    prepare,
    drain: drain(),
  });
});

export const layer: Layer.Layer<
  DevShellEnvironment,
  never,
  ServerConfig.ServerConfig | ChildProcessSpawner.ChildProcessSpawner
> = Layer.effect(DevShellEnvironment, make);
