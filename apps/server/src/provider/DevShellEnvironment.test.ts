// oxlint-disable effecttsgo/node-builtin-import -- The test drives real bash, git, and fake nix/direnv binaries.
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, expect, it } from "@effect/vitest";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as TestClock from "effect/testing/TestClock";

import * as ServerConfig from "../config.ts";
import {
  DEV_SHELL_DISABLE_ENV,
  DevShellEnvironment,
  devShellScript,
  dispatcherScript,
  layer,
  mergeDevShellEnvironment,
} from "./DevShellEnvironment.ts";

const tempDir = () => NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t3-dev-shell-"));

// Resolved once, so scripts can run with a PATH that has no bash on it.
const BASH = NodeChildProcess.execFileSync("bash", ["-c", "command -v bash"], {
  encoding: "utf8",
}).trim();
const ENV_BIN = NodeChildProcess.execFileSync("bash", ["-c", "command -v env"], {
  encoding: "utf8",
}).trim();
const GIT_BIN = NodeChildProcess.execFileSync("bash", ["-c", "command -v git"], {
  encoding: "utf8",
}).trim();

// With a socket on stdin, NixOS's bash treats `bash -c` as a remote shell and runs the system
// bashrc, which replaces PATH; agent shells source the dev shell after that, so tests skip it.
const bash = (script: string, env: NodeJS.ProcessEnv, cwd?: string) =>
  NodeChildProcess.execFileSync(BASH, ["-c", script], {
    env,
    cwd,
    encoding: "utf8",
    stdio: ["ignore", "pipe", "pipe"],
  });

// For a shell that waits on the server, which needs the event loop meanwhile.
const bashAsync = (script: string, env: NodeJS.ProcessEnv, cwd: string) =>
  Effect.promise(
    () =>
      new Promise<string>((resolve) => {
        const child = NodeChildProcess.spawn(BASH, ["-c", script], {
          env,
          cwd,
          stdio: ["ignore", "pipe", "ignore"],
          timeout: 30_000,
        });
        let output = "";
        child.stdout.setEncoding("utf8").on("data", (chunk: string) => {
          output += chunk;
        });
        child.on("close", () => resolve(output));
      }),
  );

const readCount = (path: string) => {
  try {
    return Number.parseInt(NodeFS.readFileSync(path, "utf8").trim(), 10) || 0;
  } catch {
    return 0;
  }
};

/**
 * Installs a fake `nix` script into `<dir>/bin` that honors `--no-warn-dirty`, `--profile`,
 * counts invocations into `<dir>/nix-count`, optionally fails when `<flake>/fail` exists, and
 * emits flake-rooted variables so tests can verify path relocation and GC root pruning.
 */
function installFakeNix(
  dir: string,
  options?: { readonly storeDir?: string },
): {
  readonly binDir: string;
  readonly countFile: string;
} {
  const binDir = NodePath.join(dir, "bin");
  NodeFS.mkdirSync(binDir, { recursive: true });
  const countFile = NodePath.join(dir, "nix-count");
  const nixPath = NodePath.join(binDir, "nix");
  const storeDir = options?.storeDir ?? "";
  NodeFS.writeFileSync(
    nixPath,
    [
      `#!${BASH}`,
      `if [ "\${1-}" = "--version" ]; then echo "nix (fake) 2.24"; exit 0; fi`,
      `shift`,
      `profile=""`,
      `flake=""`,
      `while [ $# -gt 0 ]; do`,
      `  case "$1" in`,
      `    --no-warn-dirty) shift ;;`,
      `    --profile) profile="$2"; shift 2 ;;`,
      `    --command) shift; break ;;`,
      `    *) flake="$1"; shift ;;`,
      `  esac`,
      `done`,
      `count=0`,
      `[ -f '${countFile}' ] && count=$(cat '${countFile}')`,
      `count=$((count + 1))`,
      `printf '%s' "$count" > '${countFile}'`,
      `while [ -e "$flake/hold" ]; do sleep 0.05; done`,
      `if [ -e "$flake/fail" ]; then echo "simulated nix failure" >&2; exit 1; fi`,
      `if [ -n "$profile" ] && [ -n '${storeDir}' ]; then`,
      `  mkdir -p '${storeDir}'`,
      `  link="\${profile}-\${count}-link"`,
      `  ln -sfn '${storeDir}' "$link"`,
      `  ln -sfn "$(basename "$link")" "$profile"`,
      `fi`,
      `value=$(cat "$flake/value" 2>/dev/null || echo default)`,
      `export FROM_FLAKE="$value"`,
      `export PROJECT_OUT="$flake/outputs/out"`,
      `export NIX_LDFLAGS="-rpath $flake/outputs/out/lib -L/nix/store/demo/lib"`,
      `export PATH="$flake/node_modules/.bin:$flake/tools:$PATH"`,
      `exec "$@"`,
      "",
    ].join("\n"),
    { mode: 0o755 },
  );
  return { binDir, countFile };
}

/** Installs a fake `direnv` script into `<dir>/bin`. */
function installFakeDirenv(
  dir: string,
  body: string,
): { readonly binDir: string; readonly countFile: string } {
  const binDir = NodePath.join(dir, "bin");
  NodeFS.mkdirSync(binDir, { recursive: true });
  const countFile = NodePath.join(dir, "direnv-count");
  const direnvPath = NodePath.join(binDir, "direnv");
  NodeFS.writeFileSync(
    direnvPath,
    [
      `#!${BASH}`,
      `if [ "\${1-}" = "--version" ] || [ "\${1-}" = "version" ]; then echo "2.38.2"; exit 0; fi`,
      `count=0`,
      `[ -f '${countFile}' ] && count=$(cat '${countFile}')`,
      `count=$((count + 1))`,
      `printf '%s' "$count" > '${countFile}'`,
      body,
      "",
    ].join("\n"),
    { mode: 0o755 },
  );
  return { binDir, countFile };
}

/** Creates a minimal PATH directory exposing only essential host utilities (no real nix/direnv). */
function minimalToolPath(dir: string): string {
  const toolsDir = NodePath.join(dir, "host-tools");
  NodeFS.mkdirSync(toolsDir, { recursive: true });
  const linkTool = (name: string, target: string) => {
    const dest = NodePath.join(toolsDir, name);
    if (!NodeFS.existsSync(dest)) NodeFS.symlinkSync(target, dest);
  };
  linkTool("bash", BASH);
  linkTool("env", ENV_BIN);
  linkTool("git", GIT_BIN);
  for (const util of ["cat", "sleep", "mkdir", "ln", "basename", "seq"]) {
    try {
      const resolved = NodeChildProcess.execFileSync(BASH, ["-c", `command -v ${util}`], {
        encoding: "utf8",
      }).trim();
      if (resolved) linkTool(util, resolved);
    } catch {}
  }
  return toolsDir;
}

describe.skipIf(HostProcess.Platform.defaultValue() === "win32")("dev shell scripts", () => {
  it("applies a captured dev shell repeatably, replaces older ones, filters direnv/bash state, and relocates root paths", () => {
    const dir = tempDir();
    try {
      const first = NodePath.join(dir, "first.sh");
      const second = NodePath.join(dir, "second.sh");
      NodeFS.writeFileSync(
        first,
        devShellScript({
          flake: "/repo",
          base: { PATH: "/usr/bin:/bin", SAME: "kept" },
          shell: new Map([
            ["PATH", "/repo/node_modules/.bin:/nix/one/bin:/repo-other/bin:/usr/bin:/bin"],
            ["QUOTED", "it's here"],
            ["PROJECT_OUT", "/repo/outputs/out"],
            ["PYTHONPATH", "/repo:/nix/one/lib:/tmp/repo/skip:/repo-other/lib"],
            ["NIX_LDFLAGS", "-rpath /repo/outputs/out/lib -L/nix/one/lib"],
            ["SAME", "kept"],
            ["PWD", "/elsewhere"],
            ["BASH_FUNC_f%%", "() { :; }"],
            ["DIRENV_DIFF", "secret"],
            ["DIRENV_DIR", "-/repo"],
            ["__T3_DEVSHELL_SKIP_EXEC", "/run/current-system/sw/bin/agy"],
            ["__T3_DEVSHELL_SKIP_PID", "12345"],
          ]),
        }),
      );
      NodeFS.writeFileSync(
        second,
        devShellScript({
          flake: "/repo",
          base: { PATH: "/usr/bin:/bin" },
          shell: new Map([
            ["PATH", "/nix/two/bin:/usr/bin:/bin"],
            ["ADDED", "yes"],
          ]),
        }),
      );
      const env = { PATH: "/usr/bin:/bin", SAME: "kept" };

      // Sourced before every command (even under `set -eu`), so twice must change nothing.
      assert.equal(
        bash(
          `set -eu; . ${first}; . ${first}; printf '%s|%s|%s|%s|%s|%s|%s|%s' "$QUOTED" "$PROJECT_OUT" "$PYTHONPATH" "$NIX_LDFLAGS" "$PATH" "\${DIRENV_DIFF-unset}" "\${__T3_DEVSHELL_SKIP_EXEC-unset}" "\${__T3_DEVSHELL_SKIP_PID-unset}"`,
          env,
          dir,
        ),
        "it's here|/repo/outputs/out|/repo:/nix/one/lib:/tmp/repo/skip:/repo-other/lib|-rpath /repo/outputs/out/lib -L/nix/one/lib|/repo/node_modules/.bin:/nix/one/bin:/repo-other/bin:/usr/bin:/bin|unset|unset|unset",
      );

      // Relocates flake-rooted paths to the active worktree via __t3_root without touching siblings.
      assert.equal(
        bash(
          `set -eu; __t3_root='/work/tree one'; . ${first}; printf '%s|%s|%s|%s' "$PROJECT_OUT" "$PYTHONPATH" "$NIX_LDFLAGS" "$PATH"`,
          env,
          dir,
        ),
        "/work/tree one/outputs/out|/work/tree one:/nix/one/lib:/tmp/repo/skip:/repo-other/lib|-rpath /work/tree one/outputs/out/lib -L/nix/one/lib|/work/tree one/node_modules/.bin:/nix/one/bin:/repo-other/bin:/usr/bin:/bin",
      );

      // Switching worktrees in the same shell replaces the previous worktree's PATH prefix cleanly.
      assert.equal(
        bash(
          `__t3_root='/wt/a'; . ${first}; __t3_root='/wt/b'; . ${first}; printf '%s|%s' "$PROJECT_OUT" "$PATH"`,
          env,
          dir,
        ),
        "/wt/b/outputs/out|/wt/b/node_modules/.bin:/nix/one/bin:/repo-other/bin:/usr/bin:/bin",
      );

      // A changed flake replaces earlier variables and PATH entries.
      assert.equal(
        bash(
          `. ${first}; . ${second}; printf '%s|%s|%s' "\${QUOTED-unset}" "$ADDED" "$PATH"`,
          env,
          dir,
        ),
        "unset|yes|/nix/two/bin:/usr/bin:/bin",
      );
    } finally {
      NodeFS.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("picks the most specific route, passes __t3_root, and waits on a loading marker", () => {
    const dir = tempDir();
    try {
      const file = (name: string) => {
        const path = NodePath.join(dir, `${name}.sh`);
        NodeFS.writeFileSync(path, `export PICKED="${name}:$__t3_root"\n`);
        return path;
      };
      const project = NodePath.join(dir, "project");
      const nested = NodePath.join(project, "nested");
      const sibling = NodePath.join(dir, "project-other");
      NodeFS.mkdirSync(nested, { recursive: true });
      NodeFS.mkdirSync(sibling, { recursive: true });
      const dispatcher = NodePath.join(dir, "dispatcher.sh");
      const loading = NodePath.join(dir, "nothing.loading");
      NodeFS.writeFileSync(
        dispatcher,
        dispatcherScript([
          { cwd: project, file: file("project"), loading },
          { cwd: nested, file: file("nested"), loading },
        ]),
      );
      assert.equal(
        bash(`. '${dispatcher}'; printf '%s' "$PICKED"`, { PATH: "/usr/bin:/bin" }, project),
        `project:${project}`,
      );
      assert.equal(
        bash(`. '${dispatcher}'; printf '%s' "$PICKED"`, { PATH: "/usr/bin:/bin" }, nested),
        `nested:${nested}`,
      );
      assert.equal(
        bash(
          `. '${dispatcher}'; printf '%s' "\${PICKED-none}"`,
          { PATH: "/usr/bin:/bin" },
          sibling,
        ),
        "none",
      );
    } finally {
      NodeFS.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("dynamically resolves unregistered external, nested, and relative git worktrees in pure bash", () => {
    const dir = tempDir();
    try {
      const file = (name: string) => {
        const path = NodePath.join(dir, `${name}.sh`);
        NodeFS.writeFileSync(path, `export PICKED="${name}:$__t3_root"\n`);
        return path;
      };
      const project = NodePath.join(dir, "project with spaces");
      const externalWt = NodePath.join(dir, "external-wt");
      const externalSub = NodePath.join(externalWt, "packages", "app");
      const externalNestedFlake = NodePath.join(externalWt, "nested-flake");
      const nestedWt = NodePath.join(project, ".claude", "worktrees", "rev17");
      const nestedWtSub = NodePath.join(nestedWt, "src");
      const relativeWt = NodePath.join(dir, "rel", "wt");
      const submodule = NodePath.join(dir, "submodule-dir");
      const unrelatedWt = NodePath.join(project, ".claude", "worktrees", "other-repo-wt");
      const otherRepo = NodePath.join(dir, "other-repo");

      NodeFS.mkdirSync(NodePath.join(project, ".git", "worktrees", "external-wt"), {
        recursive: true,
      });
      NodeFS.mkdirSync(externalSub, { recursive: true });
      NodeFS.mkdirSync(externalNestedFlake, { recursive: true });
      NodeFS.mkdirSync(nestedWtSub, { recursive: true });
      NodeFS.mkdirSync(relativeWt, { recursive: true });
      NodeFS.mkdirSync(submodule, { recursive: true });
      NodeFS.mkdirSync(unrelatedWt, { recursive: true });
      NodeFS.mkdirSync(NodePath.join(otherRepo, ".git", "worktrees", "other"), { recursive: true });

      NodeFS.writeFileSync(
        NodePath.join(externalWt, ".git"),
        `gitdir: ${project}/.git/worktrees/external-wt\n`,
      );
      NodeFS.writeFileSync(
        NodePath.join(nestedWt, ".git"),
        `gitdir: ${project}/.git/worktrees/rev17\n`,
      );
      // Relative gitdir with CR/LF and `..` segments.
      NodeFS.writeFileSync(
        NodePath.join(relativeWt, ".git"),
        `gitdir: ../../project with spaces/.git/worktrees/rel-wt\r\n`,
      );
      // Submodule `.git` does not point into `/.git/worktrees/*`.
      NodeFS.writeFileSync(
        NodePath.join(submodule, ".git"),
        `gitdir: ${project}/.git/modules/sub\n`,
      );
      // Nested worktree of an unrelated repo inside `project` must not inherit `project`'s shell.
      NodeFS.writeFileSync(
        NodePath.join(unrelatedWt, ".git"),
        `gitdir: ${otherRepo}/.git/worktrees/other\n`,
      );

      const dispatcher = NodePath.join(dir, "dispatcher.sh");
      const loading = NodePath.join(dir, "nothing.loading");
      NodeFS.writeFileSync(
        dispatcher,
        dispatcherScript([
          { cwd: project, file: file("project"), loading },
          { cwd: externalNestedFlake, file: file("nested-flake"), loading },
        ]),
      );

      // External unregistered worktree and its subdirectories resolve to project with __t3_root = externalWt.
      assert.equal(
        bash(
          `set -euo pipefail; printf '%s|%s' "$PICKED" "$(declare -F __t3_pick || echo clean)"`,
          { PATH: "/usr/bin:/bin", BASH_ENV: dispatcher },
          externalSub,
        ),
        `project:${externalWt}|clean`,
      );

      // Explicit nested route inside the worktree still takes precedence over worktree fallback.
      assert.equal(
        bash(
          `set -euo pipefail; printf '%s' "$PICKED"`,
          { PATH: "/usr/bin:/bin", BASH_ENV: dispatcher },
          externalNestedFlake,
        ),
        `nested-flake:${externalNestedFlake}`,
      );

      // Nested worktree inside the main checkout relocates __t3_root to the worktree root, not main.
      assert.equal(
        bash(
          `set -euo pipefail; printf '%s' "$PICKED"`,
          { PATH: "/usr/bin:/bin", BASH_ENV: dispatcher },
          nestedWtSub,
        ),
        `project:${nestedWt}`,
      );

      // Relative gitdir with `..` segments and CRLF resolves cleanly.
      assert.equal(
        bash(
          `set -euo pipefail; printf '%s' "$PICKED"`,
          { PATH: "/usr/bin:/bin", BASH_ENV: dispatcher },
          relativeWt,
        ),
        `project:${relativeWt}`,
      );

      // Submodule and unrelated nested worktree do not inherit project's dev shell.
      assert.equal(
        bash(
          `set -euo pipefail; printf '%s' "\${PICKED-none}"`,
          { PATH: "/usr/bin:/bin", BASH_ENV: dispatcher },
          submodule,
        ),
        "none",
      );
      assert.equal(
        bash(
          `set -euo pipefail; printf '%s' "\${PICKED-none}"`,
          { PATH: "/usr/bin:/bin", BASH_ENV: dispatcher },
          unrelatedWt,
        ),
        "none",
      );
    } finally {
      NodeFS.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("merges dev-shell hooks over inherited host values while preserving explicit overrides", () => {
    const host = {
      BASH_ENV: "/host/bash-env.sh",
      PROMPT_COMMAND: "host_prompt",
      CLAUDE_ENV_FILE: "/host/claude-env.sh",
    };
    const devShell = {
      BASH_ENV: "/t3/bash-env.sh",
      PROMPT_COMMAND: "host_prompt; . '/t3/agent-shell.sh'",
    };

    // Inherited host values are replaced because the dev-shell hooks already chain them.
    assert.deepEqual(mergeDevShellEnvironment({ ...host, OTHER: "1" }, devShell, host), {
      ...host,
      OTHER: "1",
      ...devShell,
    });

    // Explicit per-instance or per-thread overrides are kept untouched, and skipExecutable is
    // only attached when BASH_ENV was applied from devShellEnv.
    assert.deepEqual(
      mergeDevShellEnvironment(
        { BASH_ENV: "/custom/bash-env.sh", PROMPT_COMMAND: host.PROMPT_COMMAND },
        devShell,
        host,
        { skipExecutable: "/run/current-system/sw/bin/agy" },
      ),
      {
        BASH_ENV: "/custom/bash-env.sh",
        PROMPT_COMMAND: devShell.PROMPT_COMMAND,
      },
    );

    // When BASH_ENV is applied from devShellEnv, skipExecutable sets __T3_DEVSHELL_SKIP_EXEC.
    assert.deepEqual(
      mergeDevShellEnvironment({ ...host, OTHER: "1" }, devShell, host, {
        skipExecutable: "/run/current-system/sw/bin/agy",
      }),
      {
        ...host,
        OTHER: "1",
        ...devShell,
        __T3_DEVSHELL_SKIP_EXEC: "/run/current-system/sw/bin/agy",
      },
    );
  });

  it("skips waiting and sourcing for bash provider CLI wrappers (exact path, bare name, and chained exec) while child bash shells still load the dev shell", async () => {
    const dir = tempDir();
    try {
      const project = NodePath.join(dir, "project");
      const binDir = NodePath.join(dir, "bin");
      const hostTools = minimalToolPath(dir);
      NodeFS.mkdirSync(project, { recursive: true });
      NodeFS.mkdirSync(binDir, { recursive: true });

      const devShellFile = NodePath.join(dir, "project.sh");
      const loadingFile = NodePath.join(dir, "project.loading");
      const dispatcher = NodePath.join(dir, "agent-shell.sh");
      NodeFS.writeFileSync(
        dispatcher,
        dispatcherScript([{ cwd: project, file: devShellFile, loading: loadingFile }]),
      );

      const wrapperTwo = NodePath.join(dir, "wrapper-two");
      NodeFS.writeFileSync(
        wrapperTwo,
        [
          `#!${BASH} -eu`,
          `set -o pipefail`,
          `printf 'W2:%s:%s:%s\\n' "\${FROM_DEVSHELL-unset}" "\${__t3_skip-unset}" "$BASH_ENV"`,
          `"${BASH}" -euo pipefail -c 'printf "CHILD:%s:%s\\n" "\${FROM_DEVSHELL-unset}" "\${__t3_skip-unset}"'`,
          "",
        ].join("\n"),
        { mode: 0o755 },
      );

      const wrapperOne = NodePath.join(binDir, "fake-cli");
      NodeFS.writeFileSync(
        wrapperOne,
        [
          `#!${BASH} -eu`,
          `printf 'W1:%s:%s\\n' "\${FROM_DEVSHELL-unset}" "\${__t3_skip-unset}"`,
          `exec "${wrapperTwo}" "$@"`,
          "",
        ].join("\n"),
        { mode: 0o755 },
      );

      const runWrapperScenario = (input: {
        readonly command: string;
        readonly skipExecutable: string;
        readonly preSeeded: boolean;
      }) =>
        new Promise<{
          readonly code: number | null;
          readonly stdout: string;
          readonly stderr: string;
        }>((resolve, reject) => {
          NodeFS.rmSync(devShellFile, { force: true });
          NodeFS.rmSync(loadingFile, { force: true });
          if (input.preSeeded) {
            NodeFS.writeFileSync(devShellFile, `export FROM_DEVSHELL="cached"\n`);
          } else {
            NodeFS.writeFileSync(loadingFile, `{"flake":"${project}","cwd":"${project}"}\n`);
          }
          const child = NodeChildProcess.spawn(input.command, [], {
            cwd: project,
            env: {
              PATH: `${binDir}:${hostTools}`,
              BASH_ENV: dispatcher,
              __T3_DEVSHELL_SKIP_EXEC: input.skipExecutable,
            },
            stdio: ["ignore", "pipe", "pipe"],
          });
          let stdout = "";
          let stderr = "";
          let released = input.preSeeded;
          child.stdout.setEncoding("utf8").on("data", (chunk: string) => {
            stdout += chunk;
            // Release the cold loading marker only after BOTH wrappers ran without waiting.
            if (!released && stdout.includes("W1:") && stdout.includes("W2:")) {
              released = true;
              NodeFS.writeFileSync(devShellFile, `export FROM_DEVSHELL="loaded-after-wait"\n`);
              NodeFS.rmSync(loadingFile, { force: true });
            }
          });
          child.stderr.setEncoding("utf8").on("data", (chunk: string) => {
            stderr += chunk;
          });
          child.on("error", reject);
          child.on("close", (code) => resolve({ code, stdout, stderr }));
        });

      // Exact path during cold flake loading: both chained wrappers run immediately before
      // project.sh exists, while the child bash waits and loads the dev shell.
      const exactCold = await runWrapperScenario({
        command: wrapperOne,
        skipExecutable: wrapperOne,
        preSeeded: false,
      });
      assert.equal(exactCold.code, 0, exactCold.stderr);
      assert.equal(
        exactCold.stdout,
        [
          `W1:unset:unset`,
          `W2:unset:unset:${dispatcher}`,
          `CHILD:loaded-after-wait:unset`,
          "",
        ].join("\n"),
      );

      // Bare command name (like `codex`) resolved via PATH during cold flake loading.
      const bareCold = await runWrapperScenario({
        command: "fake-cli",
        skipExecutable: "fake-cli",
        preSeeded: false,
      });
      assert.equal(bareCold.code, 0, bareCold.stderr);
      assert.equal(
        bareCold.stdout,
        [
          `W1:unset:unset`,
          `W2:unset:unset:${dispatcher}`,
          `CHILD:loaded-after-wait:unset`,
          "",
        ].join("\n"),
      );

      // Even when cached, neither wrapper is contaminated by the project's dev shell,
      // while the child bash still sources it.
      const exactCached = await runWrapperScenario({
        command: wrapperOne,
        skipExecutable: wrapperOne,
        preSeeded: true,
      });
      assert.equal(exactCached.code, 0, exactCached.stderr);
      assert.equal(
        exactCached.stdout,
        [`W1:unset:unset`, `W2:unset:unset:${dispatcher}`, `CHILD:cached:unset`, ""].join("\n"),
      );
    } finally {
      NodeFS.rmSync(dir, { recursive: true, force: true });
    }
  });
});

describe.skipIf(HostProcess.Platform.defaultValue() === "win32")("DevShellEnvironment", () => {
  it.effect(
    "shares one capture across worktrees with path relocation, never polls in the background, and refreshes on demand",
    () => {
      const dir = tempDir();
      const project = NodePath.join(dir, "project");
      const worktreeOne = NodePath.join(dir, "wt-one");
      const worktreeTwo = NodePath.join(dir, "wt-two");
      const git = (...args: ReadonlyArray<string>) =>
        NodeChildProcess.execFileSync(GIT_BIN, ["-C", project, ...args], { stdio: "ignore" });
      NodeFS.mkdirSync(project);
      git("init", "-q");
      git("config", "user.email", "test@example.com");
      git("config", "user.name", "Test");
      NodeFS.writeFileSync(NodePath.join(project, "flake.nix"), "{ outputs = _: { }; }\n");
      NodeFS.writeFileSync(NodePath.join(project, "value"), "one");
      git("add", "flake.nix");
      git("commit", "-q", "-m", "init");
      git("worktree", "add", "-q", worktreeOne);
      git("worktree", "add", "-q", worktreeTwo);
      const subDir = NodePath.join(worktreeTwo, "apps", "server");
      NodeFS.mkdirSync(subDir, { recursive: true });

      const { binDir, countFile } = installFakeNix(dir);
      const hostTools = minimalToolPath(dir);
      const path = `${binDir}:${hostTools}`;
      const environment = { PATH: path, HOME: dir };

      return Effect.gen(function* () {
        const devShells = yield* DevShellEnvironment;
        const claudeEnvFile = devShells.claudeEnvironment.CLAUDE_ENV_FILE;
        assert.isString(claudeEnvFile);
        assert.match(devShells.environment.PROMPT_COMMAND ?? "", /^\. '/);
        const shellIn = (cwd: string, script: string) =>
          bashAsync(`. '${claudeEnvFile}'; ${script}`, environment, cwd);

        // First worktree waits for the single initial capture and gets paths relocated to wt-one.
        yield* devShells.prepare(worktreeOne);
        assert.equal(
          yield* shellIn(worktreeOne, `printf '%s|%s|%s' "$FROM_FLAKE" "$PROJECT_OUT" "$PATH"`),
          `one|${worktreeOne}/outputs/out|${worktreeOne}/node_modules/.bin:${worktreeOne}/tools:${path}`,
        );
        yield* devShells.drain;
        assert.equal(readCount(countFile), 1);

        // Second worktree (even from a nested subdir) gets the cached shell immediately with its
        // own relocated paths and triggers zero additional nix invocations.
        yield* devShells.prepare(subDir);
        assert.equal(
          yield* shellIn(subDir, `printf '%s|%s|%s' "$FROM_FLAKE" "$PROJECT_OUT" "$PATH"`),
          `one|${worktreeTwo}/outputs/out|${worktreeTwo}/node_modules/.bin:${worktreeTwo}/tools:${path}`,
        );
        yield* devShells.drain;
        assert.equal(readCount(countFile), 1);

        // A third external worktree and a nested .claude/worktrees worktree that were NEVER
        // passed to `prepare` still load the cached shell via BASH_ENV with relocated roots.
        const unregisteredExternal = NodePath.join(dir, "wt-unregistered");
        const unregisteredNested = NodePath.join(project, ".claude", "worktrees", "nested-wt");
        git("worktree", "add", "-q", unregisteredExternal);
        git("worktree", "add", "-q", unregisteredNested);
        const nestedSubDir = NodePath.join(unregisteredNested, "pkg");
        NodeFS.mkdirSync(nestedSubDir, { recursive: true });
        assert.equal(
          yield* bashAsync(
            `printf '%s|%s' "$FROM_FLAKE" "$PROJECT_OUT"`,
            { ...environment, ...devShells.environment },
            unregisteredExternal,
          ),
          `one|${unregisteredExternal}/outputs/out`,
        );
        assert.equal(
          yield* bashAsync(
            `printf '%s|%s' "$FROM_FLAKE" "$PROJECT_OUT"`,
            { ...environment, ...devShells.environment },
            nestedSubDir,
          ),
          `one|${unregisteredNested}/outputs/out`,
        );
        assert.equal(readCount(countFile), 1);

        // Editing flake.nix does NOT trigger any background polling even after 5 minutes.
        NodeFS.writeFileSync(NodePath.join(project, "value"), "two");
        NodeFS.writeFileSync(NodePath.join(project, "flake.nix"), "{ outputs = _: { v = 2; }; }\n");
        yield* TestClock.adjust("5 minutes");
        yield* devShells.drain;
        assert.equal(readCount(countFile), 1);
        assert.equal(yield* shellIn(worktreeOne, `printf '%s' "$FROM_FLAKE"`), "one");

        // Preparing again triggers an on-demand refresh; both worktrees see the new value.
        yield* devShells.prepare(worktreeOne);
        yield* devShells.drain;
        assert.equal(readCount(countFile), 2);
        assert.equal(
          yield* shellIn(worktreeTwo, `printf '%s|%s' "$FROM_FLAKE" "$PROJECT_OUT"`),
          `two|${worktreeTwo}/outputs/out`,
        );

        // A failing refresh keeps the previous working dev shell and does not retry until edited.
        NodeFS.writeFileSync(NodePath.join(project, "fail"), "");
        NodeFS.writeFileSync(NodePath.join(project, "flake.nix"), "{ broken = 3; }\n");
        yield* devShells.prepare(worktreeOne);
        yield* devShells.drain;
        assert.equal(readCount(countFile), 3);
        assert.equal(yield* shellIn(worktreeOne, `printf '%s' "$FROM_FLAKE"`), "two");

        // Repeating prepare without editing flake.nix does not re-run the broken flake.
        yield* devShells.prepare(worktreeOne);
        yield* devShells.drain;
        assert.equal(readCount(countFile), 3);
      }).pipe(
        Effect.provide(
          layer.pipe(
            Layer.provide(ServerConfig.layerTest(dir, { prefix: "t3-dev-shell-shared-" })),
            Layer.provide(NodeServices.layer),
            Layer.provide(Layer.succeed(HostProcess.Environment, environment)),
          ),
        ),
        Effect.ensuring(Effect.sync(() => NodeFS.rmSync(dir, { recursive: true, force: true }))),
      );
    },
  );

  it.effect(
    "coalesces concurrent first captures across worktrees and ignores unrelated untracked directories",
    () => {
      const dir = tempDir();
      const project = NodePath.join(dir, "project");
      const worktreeOne = NodePath.join(dir, "wt-a");
      const worktreeTwo = NodePath.join(dir, "wt-b");
      const git = (...args: ReadonlyArray<string>) =>
        NodeChildProcess.execFileSync(GIT_BIN, ["-C", project, ...args], { stdio: "ignore" });
      NodeFS.mkdirSync(project);
      git("init", "-q");
      git("config", "user.email", "test@example.com");
      git("config", "user.name", "Test");
      NodeFS.writeFileSync(NodePath.join(project, "flake.nix"), "{ outputs = _: {}; }\n");
      NodeFS.writeFileSync(NodePath.join(project, "value"), "coalesced");
      git("add", "flake.nix");
      git("commit", "-q", "-m", "init");
      git("worktree", "add", "-q", worktreeOne);
      git("worktree", "add", "-q", worktreeTwo);
      NodeFS.writeFileSync(NodePath.join(project, "hold"), "");

      const { binDir, countFile } = installFakeNix(dir);
      const hostTools = minimalToolPath(dir);
      const environment = { PATH: `${binDir}:${hostTools}`, HOME: dir };

      return Effect.gen(function* () {
        const devShells = yield* DevShellEnvironment;
        const claudeEnvFile = devShells.claudeEnvironment.CLAUDE_ENV_FILE;
        assert.isString(claudeEnvFile);

        // Two worktrees prepare concurrently before any capture exists; both share one capture.
        yield* Effect.all([devShells.prepare(worktreeOne), devShells.prepare(worktreeTwo)], {
          concurrency: "unbounded",
        });
        yield* Effect.promise(() => expect.poll(() => readCount(countFile)).toBe(1));
        const bothShells = Effect.all(
          [
            bashAsync(
              `. '${claudeEnvFile}'; printf '%s|%s' "$FROM_FLAKE" "$PROJECT_OUT"`,
              environment,
              worktreeOne,
            ),
            bashAsync(
              `. '${claudeEnvFile}'; printf '%s|%s' "$FROM_FLAKE" "$PROJECT_OUT"`,
              environment,
              worktreeTwo,
            ),
          ],
          { concurrency: "unbounded" },
        );
        const releaseHold = Effect.sync(() => {
          NodeFS.rmSync(NodePath.join(project, "hold"), { force: true });
        });
        const [[outOne, outTwo]] = yield* Effect.all([bothShells, releaseHold], {
          concurrency: "unbounded",
        });
        yield* devShells.drain;
        assert.equal(outOne, `coalesced|${worktreeOne}/outputs/out`);
        assert.equal(outTwo, `coalesced|${worktreeTwo}/outputs/out`);
        assert.equal(readCount(countFile), 1);

        // Writing files into an unrelated directory (even named .nix) does not invalidate the cache.
        const dataDir = NodePath.join(project, "data", "nested");
        NodeFS.mkdirSync(dataDir, { recursive: true });
        NodeFS.writeFileSync(NodePath.join(dataDir, "ignored.nix"), "{}\n");
        yield* devShells.prepare(worktreeOne);
        yield* devShells.drain;
        assert.equal(readCount(countFile), 1);
      }).pipe(
        Effect.provide(
          layer.pipe(
            Layer.provide(ServerConfig.layerTest(dir, { prefix: "t3-dev-shell-coalesce-" })),
            Layer.provide(NodeServices.layer),
            Layer.provide(Layer.succeed(HostProcess.Environment, environment)),
          ),
        ),
        Effect.ensuring(Effect.sync(() => NodeFS.rmSync(dir, { recursive: true, force: true }))),
      );
    },
  );

  it.effect("prefers direnv for allowed .envrc and falls back to nix develop when blocked", () => {
    const dir = tempDir();
    const direnvProject = NodePath.join(dir, "direnv-project");
    const blockedProject = NodePath.join(dir, "blocked-project");
    NodeFS.mkdirSync(direnvProject);
    NodeFS.mkdirSync(blockedProject);
    NodeFS.writeFileSync(NodePath.join(direnvProject, ".envrc"), "export FROM_DIRENV=yes\n");
    NodeFS.writeFileSync(NodePath.join(direnvProject, "flake.nix"), "{ outputs = _: {}; }\n");
    NodeFS.writeFileSync(NodePath.join(blockedProject, ".envrc"), "use flake\n");
    NodeFS.writeFileSync(NodePath.join(blockedProject, "flake.nix"), "{ outputs = _: {}; }\n");
    NodeFS.writeFileSync(NodePath.join(blockedProject, "value"), "from-nix-fallback");

    const { binDir, countFile: nixCount } = installFakeNix(dir);
    installFakeDirenv(
      dir,
      [
        `if [ "$PWD" = '${blockedProject}' ]; then`,
        `  echo "direnv: error ${blockedProject}/.envrc is blocked. Run direnv allow" >&2`,
        `  exit 1`,
        `fi`,
        `printf '{"DIRENV_DIFF":"secret","FROM_DIRENV":"yes","TOOL_PATH":"%s/bin/tool","PATH":"%s/bin:%s"}\n' "$PWD" "$PWD" "$PATH"`,
      ].join("\n"),
    );
    const hostTools = minimalToolPath(dir);
    const environment = { PATH: `${binDir}:${hostTools}`, HOME: dir };

    return Effect.gen(function* () {
      const devShells = yield* DevShellEnvironment;
      const claudeEnvFile = devShells.claudeEnvironment.CLAUDE_ENV_FILE;
      assert.isString(claudeEnvFile);

      // Allowed .envrc uses direnv directly and never calls nix.
      yield* devShells.prepare(direnvProject);
      assert.equal(
        yield* bashAsync(
          `. '${claudeEnvFile}'; printf '%s|%s|%s' "$FROM_DIRENV" "$TOOL_PATH" "\${DIRENV_DIFF-unset}"`,
          environment,
          direnvProject,
        ),
        `yes|${direnvProject}/bin/tool|unset`,
      );
      yield* devShells.drain;
      assert.equal(readCount(nixCount), 0);

      // Blocked .envrc falls back to nix develop seamlessly.
      yield* devShells.prepare(blockedProject);
      assert.equal(
        yield* bashAsync(
          `. '${claudeEnvFile}'; printf '%s' "$FROM_FLAKE"`,
          environment,
          blockedProject,
        ),
        "from-nix-fallback",
      );
      yield* devShells.drain;
      assert.equal(readCount(nixCount), 1);
    }).pipe(
      Effect.provide(
        layer.pipe(
          Layer.provide(ServerConfig.layerTest(dir, { prefix: "t3-dev-shell-direnv-" })),
          Layer.provide(NodeServices.layer),
          Layer.provide(Layer.succeed(HostProcess.Environment, environment)),
        ),
      ),
      Effect.ensuring(Effect.sync(() => NodeFS.rmSync(dir, { recursive: true, force: true }))),
    );
  });

  it.effect(
    "creates Nix profile GC roots, prunes old generations, and re-captures when a GC target disappears",
    () => {
      const dir = tempDir();
      const base = NodePath.join(dir, "base");
      const project = NodePath.join(dir, "project");
      const storeDir = NodePath.join(dir, "fake-nix-store-env");
      NodeFS.mkdirSync(project);
      NodeFS.writeFileSync(NodePath.join(project, "flake.nix"), "{ outputs = _: { v = 1; }; }\n");
      NodeFS.writeFileSync(NodePath.join(project, "value"), "gen1");

      const { binDir, countFile } = installFakeNix(dir, { storeDir });
      const hostTools = minimalToolPath(dir);
      const environment = { PATH: `${binDir}:${hostTools}`, HOME: dir };

      return Effect.gen(function* () {
        const devShells = yield* DevShellEnvironment;
        const claudeEnvFile = devShells.claudeEnvironment.CLAUDE_ENV_FILE;
        assert.isString(claudeEnvFile);
        const flakesDir = NodePath.join(base, "userdata", "dev-shells", "flakes");

        yield* devShells.prepare(project);
        assert.equal(
          yield* bashAsync(`. '${claudeEnvFile}'; printf '%s' "$FROM_FLAKE"`, environment, project),
          "gen1",
        );
        yield* devShells.drain;
        const gen1Links = NodeFS.readdirSync(flakesDir).filter((name) => name.endsWith("-link"));
        assert.equal(gen1Links.length, 1);

        // Second capture prunes generation 1 link and keeps only generation 2 link.
        NodeFS.writeFileSync(NodePath.join(project, "value"), "gen2");
        NodeFS.writeFileSync(NodePath.join(project, "flake.nix"), "{ outputs = _: { v = 2; }; }\n");
        yield* devShells.prepare(project);
        yield* devShells.drain;
        assert.equal(readCount(countFile), 2);
        const gen2Links = NodeFS.readdirSync(flakesDir).filter((name) => name.endsWith("-link"));
        assert.equal(gen2Links.length, 1);
        assert.isTrue(gen2Links[0]?.endsWith("-2-link") === true);

        // Removing the store target (dangling GC root) invalidates the cache on next prepare even
        // though flake.nix did not change.
        NodeFS.rmSync(storeDir, { recursive: true, force: true });
        NodeFS.writeFileSync(NodePath.join(project, "value"), "rebuilt");
        yield* devShells.prepare(project);
        yield* devShells.drain;
        assert.equal(readCount(countFile), 3);
        assert.equal(
          yield* bashAsync(`. '${claudeEnvFile}'; printf '%s' "$FROM_FLAKE"`, environment, project),
          "rebuilt",
        );
      }).pipe(
        Effect.provide(
          layer.pipe(
            Layer.provide(ServerConfig.layerTest(dir, base)),
            Layer.provide(NodeServices.layer),
            Layer.provide(Layer.succeed(HostProcess.Environment, environment)),
          ),
        ),
        Effect.ensuring(Effect.sync(() => NodeFS.rmSync(dir, { recursive: true, force: true }))),
      );
    },
  );

  it.effect(
    "resumes unfinished captures on startup, migrates and cleans legacy v1 files, and prunes dead routes",
    () => {
      const dir = tempDir();
      const project = NodePath.join(dir, "project");
      NodeFS.mkdirSync(project);
      NodeFS.writeFileSync(NodePath.join(project, "flake.nix"), "{ outputs = _: { }; }\n");
      NodeFS.writeFileSync(NodePath.join(project, "value"), "resumed");
      const base = NodePath.join(dir, "base");
      const shells = NodePath.join(base, "userdata", "dev-shells");
      NodeFS.mkdirSync(shells, { recursive: true });
      // Legacy v1 files left behind by an earlier server version.
      NodeFS.writeFileSync(
        NodePath.join(shells, "unfinished.loading"),
        JSON.stringify({ flake: project, cwd: project }),
      );
      NodeFS.writeFileSync(
        NodePath.join(shells, "dead.json"),
        JSON.stringify({
          flake: NodePath.join(dir, "gone-flake"),
          cwd: NodePath.join(dir, "gone-wt"),
          fingerprint: "old",
          loaded: true,
        }),
      );
      NodeFS.writeFileSync(NodePath.join(shells, "dead.sh"), "# stale\n");

      const { binDir } = installFakeNix(dir);
      const hostTools = minimalToolPath(dir);
      const environment = { PATH: `${binDir}:${hostTools}`, HOME: dir };

      return Effect.gen(function* () {
        const devShells = yield* DevShellEnvironment;
        assert.isFalse(NodeFS.existsSync(NodePath.join(shells, "unfinished.loading")));
        assert.isFalse(NodeFS.existsSync(NodePath.join(shells, "dead.json")));
        assert.isFalse(NodeFS.existsSync(NodePath.join(shells, "dead.sh")));
        const routesText = NodeFS.readFileSync(NodePath.join(shells, "routes.json"), "utf8");
        assert.notInclude(routesText, "gone-wt");
        assert.include(routesText, project);

        // Without a prepare call, the command waits for the resumed capture.
        assert.equal(
          yield* bashAsync(
            `. '${devShells.claudeEnvironment.CLAUDE_ENV_FILE}'; printf '%s' "\${FROM_FLAKE-none}"`,
            environment,
            project,
          ),
          "resumed",
        );
      }).pipe(
        Effect.provide(
          layer.pipe(
            Layer.provide(ServerConfig.layerTest(dir, base)),
            Layer.provide(NodeServices.layer),
            Layer.provide(Layer.succeed(HostProcess.Environment, environment)),
          ),
        ),
        Effect.ensuring(Effect.sync(() => NodeFS.rmSync(dir, { recursive: true, force: true }))),
      );
    },
  );

  it.effect("chains host BASH_ENV and PROMPT_COMMAND before the dev-shell dispatcher", () => {
    const dir = tempDir();
    const project = NodePath.join(dir, "project");
    NodeFS.mkdirSync(project);
    NodeFS.writeFileSync(NodePath.join(project, "flake.nix"), "{ outputs = _: {}; }\n");
    NodeFS.writeFileSync(NodePath.join(project, "value"), "chained");
    const hostBashEnv = NodePath.join(dir, "host-bash-env.sh");
    NodeFS.writeFileSync(hostBashEnv, `export FROM_HOST_BASH_ENV="yes"\n`);

    const { binDir } = installFakeNix(dir);
    const hostTools = minimalToolPath(dir);
    const environment = {
      PATH: `${binDir}:${hostTools}`,
      HOME: dir,
      BASH_ENV: hostBashEnv,
      PROMPT_COMMAND: "export HOST_PROMPT_RAN=1",
    };

    return Effect.gen(function* () {
      const devShells = yield* DevShellEnvironment;
      assert.include(devShells.environment.PROMPT_COMMAND ?? "", "export HOST_PROMPT_RAN=1; . '");
      yield* devShells.prepare(project);
      yield* devShells.drain;
      assert.equal(
        yield* bashAsync(
          `printf '%s|%s' "$FROM_HOST_BASH_ENV" "$FROM_FLAKE"`,
          { ...environment, ...devShells.environment },
          project,
        ),
        "yes|chained",
      );
    }).pipe(
      Effect.provide(
        layer.pipe(
          Layer.provide(ServerConfig.layerTest(dir, { prefix: "t3-dev-shell-chain-" })),
          Layer.provide(NodeServices.layer),
          Layer.provide(Layer.succeed(HostProcess.Environment, environment)),
        ),
      ),
      Effect.ensuring(Effect.sync(() => NodeFS.rmSync(dir, { recursive: true, force: true }))),
    );
  });

  it.effect("stays out of the way when turned off", () =>
    Effect.gen(function* () {
      const devShells = yield* DevShellEnvironment;
      assert.deepEqual(devShells.environment, {});
      assert.deepEqual(devShells.claudeEnvironment, {});
    }).pipe(
      Effect.provide(
        layer.pipe(
          Layer.provide(ServerConfig.layerTest(process.cwd(), { prefix: "t3-dev-shell-off-" })),
          Layer.provide(NodeServices.layer),
          Layer.provide(
            Layer.succeed(HostProcess.Environment, {
              PATH: "/usr/bin",
              [DEV_SHELL_DISABLE_ENV]: "0",
            }),
          ),
        ),
      ),
    ),
  );

  it.effect("stays out of the way when neither nix nor direnv is installed", () => {
    const dir = tempDir();
    const hostTools = minimalToolPath(dir);
    return Effect.gen(function* () {
      const devShells = yield* DevShellEnvironment;
      assert.deepEqual(devShells.environment, {});
      assert.deepEqual(devShells.claudeEnvironment, {});
    }).pipe(
      Effect.provide(
        layer.pipe(
          Layer.provide(ServerConfig.layerTest(dir, { prefix: "t3-dev-shell-notools-" })),
          Layer.provide(NodeServices.layer),
          Layer.provide(Layer.succeed(HostProcess.Environment, { PATH: hostTools })),
        ),
      ),
      Effect.ensuring(Effect.sync(() => NodeFS.rmSync(dir, { recursive: true, force: true }))),
    );
  });
});
