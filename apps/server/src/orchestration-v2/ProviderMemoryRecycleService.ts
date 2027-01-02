import {
  CommandId,
  MessageId,
  type ProviderSessionId,
  type RunId,
  type ThreadId,
} from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2AppThread,
  OrchestrationV2ConversationMessage,
  OrchestrationV2DomainEvent,
  OrchestrationV2Run,
} from "@t3tools/contracts/orchestrationV2";
import { DEFAULT_SERVER_SETTINGS } from "@t3tools/contracts/settings";
import { AgentScope } from "@t3tools/shared/AgentScope";
import * as HostProcess from "@t3tools/shared/HostProcess";
import { resolveAntigravityMemoryRecycleLimitMb } from "@t3tools/shared/serverSettings";
import * as Cause from "effect/Cause";
import * as Clock from "effect/Clock";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FiberSet from "effect/FiberSet";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Stream from "effect/Stream";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Hex from "effect/encoding/Hex";

import * as PortScanner from "../preview/PortScanner.ts";
import * as ProcessRunner from "../processRunner.ts";
import * as SessionKeeper from "../provider/SessionKeeper.ts";
import { forkParked } from "../serverActivation.ts";
import * as ServerSettings from "../serverSettings.ts";
import { rememberBoundedMap, rememberBoundedSet } from "../util/boundedCollection.ts";
import { isActiveRun } from "./CommandPolicy.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProviderSessionManager from "./ProviderSessionManager.ts";

const DEFAULT_POLL_INTERVAL_MS = 60_000;
const DEFAULT_YIELD_TIMEOUT_MS = 120_000;
const DEFAULT_RECYCLE_COOLDOWN_MS = 15 * 60_000;
const DEFAULT_IMMEDIATE_OVER_LIMIT_BACKOFF_MS = 60 * 60_000;
const MAX_TRACKED_STATE_ENTRIES = 512;
const MAX_CGROUP_WALK_DEPTH = 8;
const MAX_PROCESS_TREE_NODES = 256;
const BYTES_PER_MIB = 1024 * 1024;
const BYTES_PER_GIB = 1024 * 1024 * 1024;

const RECYCLE_RELEASE_DETAIL = "Recycled Antigravity harness after exceeding memory limit.";
const KEEPER_SUBCOMMANDS: ReadonlySet<string> = new Set(["serve", "attach", "launch"]);
const ASYNC_INBOX_URL_MARKERS = ["/api/internal/async-inbox/", "/api/async-inbox/"] as const;
const SHELL_CHAIN_OPERATORS = /&&|\|\||[;|\r\n]/;
const OWNED_AGENT_SLICE_RE = /^app-t3code-agents-[0-9a-f]+\.slice$/;
const SAFE_SCOPE_UNIT_RE = /^t3code-[a-zA-Z0-9._-]+\.scope$/;
const CGROUP_CONTROL_FILE_RE = /^(?:cgroup|cpu|cpuset|hugetlb|io|irq|memory|misc|pids|rdma)\./;

export interface InspectedAntigravityProcess {
  readonly agyPid: number;
  readonly memoryBytes: number;
  readonly hasLiveChildProcesses: boolean;
}

export interface AntigravityProcessTarget {
  readonly providerSessionId: ProviderSessionId;
  readonly attachedThreadIds: ReadonlyArray<ThreadId>;
  readonly registeredProcess:
    | {
        readonly pid: number;
        readonly unit: string | undefined;
        readonly socket: string;
      }
    | undefined;
}

export interface AntigravityProcessInspector {
  readonly inspect: (
    target: AntigravityProcessTarget,
  ) => Effect.Effect<InspectedAntigravityProcess | undefined>;
}

export interface ProviderMemoryRecycleConfig {
  readonly pollIntervalMs: number;
  readonly yieldTimeoutMs: number;
  readonly recycleCooldownMs: number;
  readonly immediateOverLimitBackoffMs: number;
}

export interface ProviderMemoryRecycleServiceOptions {
  readonly config?: Partial<ProviderMemoryRecycleConfig> | undefined;
  readonly inspector?: AntigravityProcessInspector | undefined;
}

export interface LinuxProcessSnapshot {
  readonly pid: number;
  readonly comm: string;
  readonly cmdline: ReadonlyArray<string>;
  readonly statusText?: string | undefined;
  readonly ppid?: number | undefined;
  readonly pgid?: number | undefined;
  readonly environText?: string | undefined;
  readonly isMcpServer?: boolean | undefined;
}

interface ConfiguredStdioMcpServer {
  readonly command: string;
  readonly args: ReadonlyArray<string>;
}

interface LinuxScopeInspectionOptions {
  readonly configuredStdioMcpServers?: ReadonlyArray<ConfiguredStdioMcpServer> | undefined;
}

const SHEBANG_INTERPRETERS: ReadonlySet<string> = new Set([
  "bash",
  "bun",
  "deno",
  "env",
  "node",
  "perl",
  "python",
  "python3",
  "ruby",
  "sh",
]);

function basenameOf(rawPath: string): string {
  const trimmed = rawPath.trim();
  const slashIndex = trimmed.lastIndexOf("/");
  return slashIndex >= 0 ? trimmed.slice(slashIndex + 1) : trimmed;
}

function normalizeWrappedBasename(name: string): string {
  if (name.startsWith(".") && name.endsWith("-wrapped")) {
    return name.slice(1, -"-wrapped".length);
  }
  return name;
}

function hasProcEnvironMcpServer(environText: string | undefined): boolean {
  if (environText === undefined || environText.length === 0) return false;
  const expected = `${PortScanner.AGENT_MCP_SERVER_ENV}=1`;
  return environText.split("\0").some((entry) => entry === expected);
}

function isT3AcpMcpBridgeProcess(proc: { readonly cmdline: ReadonlyArray<string> }): boolean {
  return proc.cmdline.length >= 2 && proc.cmdline[proc.cmdline.length - 1] === "acp-mcp-bridge";
}

function commandTokenMatches(configuredCommand: string, candidateToken: string): boolean {
  const expected = configuredCommand.trim();
  const candidate = candidateToken.trim();
  if (expected.length === 0 || candidate.length === 0) return false;
  if (expected.includes("/")) {
    if (candidate === expected) return true;
    const expectedSlash = expected.lastIndexOf("/");
    const candidateSlash = candidate.lastIndexOf("/");
    if (
      candidateSlash === expectedSlash &&
      candidate.slice(0, candidateSlash) === expected.slice(0, expectedSlash)
    ) {
      return (
        normalizeWrappedBasename(candidate.slice(candidateSlash + 1)) ===
        expected.slice(expectedSlash + 1)
      );
    }
    return false;
  }
  const candidateBase = basenameOf(candidate);
  return candidateBase === expected || normalizeWrappedBasename(candidateBase) === expected;
}

function argsPrefixMatches(
  cmdline: ReadonlyArray<string>,
  startIndex: number,
  expectedArgs: ReadonlyArray<string>,
): boolean {
  if (cmdline.length - startIndex < expectedArgs.length) return false;
  for (let index = 0; index < expectedArgs.length; index += 1) {
    if (cmdline[startIndex + index] !== expectedArgs[index]) return false;
  }
  return true;
}

function matchesConfiguredStdioMcpServer(
  proc: { readonly cmdline: ReadonlyArray<string> },
  server: ConfiguredStdioMcpServer,
): boolean {
  const argv0 = proc.cmdline[0];
  if (argv0 === undefined) return false;
  if (
    commandTokenMatches(server.command, argv0) &&
    argsPrefixMatches(proc.cmdline, 1, server.args)
  ) {
    return true;
  }
  // Linux shebang scripts rewrite argv[0] to the interpreter and place the script at argv[1].
  const argv1 = proc.cmdline[1];
  if (
    argv1 !== undefined &&
    !argv1.startsWith("-") &&
    SHEBANG_INTERPRETERS.has(normalizeWrappedBasename(basenameOf(argv0))) &&
    commandTokenMatches(server.command, argv1) &&
    argsPrefixMatches(proc.cmdline, 2, server.args)
  ) {
    return true;
  }
  return false;
}

function collectConfiguredStdioMcpServers(
  settings: typeof DEFAULT_SERVER_SETTINGS,
): ReadonlyArray<ConfiguredStdioMcpServer> {
  const servers: Array<ConfiguredStdioMcpServer> = [];
  const seen = new Set<string>();
  const pushStdio = (
    transport:
      | { readonly type: string; readonly command?: string; readonly args?: ReadonlyArray<string> }
      | undefined,
  ) => {
    if (transport?.type !== "stdio" || transport.command === undefined) return;
    const args = transport.args ?? [];
    const key = `${transport.command}\0${args.join("\0")}`;
    if (seen.has(key)) return;
    seen.add(key);
    servers.push({ command: transport.command, args });
  };
  for (const entry of Object.values(settings.mcpServers)) {
    pushStdio(entry.transport);
  }
  for (const override of Object.values(settings.projectSettingsOverrides)) {
    if (override?.mcpServers === undefined) continue;
    for (const entry of Object.values(override.mcpServers)) {
      pushStdio(entry.transport);
    }
  }
  return servers;
}

function parseLinuxProcStat(
  statText: string,
): { readonly ppid: number; readonly pgid: number } | undefined {
  const closeParen = statText.lastIndexOf(")");
  if (closeParen < 0) return undefined;
  const fields = statText
    .slice(closeParen + 1)
    .trim()
    .split(/\s+/);
  const ppid = Number.parseInt(fields[1] ?? "", 10);
  const pgid = Number.parseInt(fields[2] ?? "", 10);
  if (!Number.isSafeInteger(ppid) || !Number.isSafeInteger(pgid)) return undefined;
  return { ppid, pgid };
}

function containsAsyncInboxUrl(value: string): boolean {
  return ASYNC_INBOX_URL_MARKERS.some((marker) => value.includes(marker));
}

function isSessionKeeperProcess(proc: {
  readonly comm: string;
  readonly cmdline: ReadonlyArray<string>;
}): boolean {
  const argv0Base = basenameOf(proc.cmdline[0] ?? "");
  const subcommand = proc.cmdline[1];
  if (argv0Base === "t3-session-keeper") {
    return subcommand === undefined || KEEPER_SUBCOMMANDS.has(subcommand);
  }
  // Linux truncates /proc/<pid>/comm to 15 chars, turning "t3-session-keeper" into "t3-session-keep".
  if (proc.comm === "t3-session-keep" || proc.comm === "t3-session-keeper") {
    return subcommand === undefined || KEEPER_SUBCOMMANDS.has(subcommand);
  }
  return false;
}

function isPassiveAsyncInboxProcess(proc: {
  readonly comm: string;
  readonly cmdline: ReadonlyArray<string>;
}): boolean {
  const argv0Base = basenameOf(proc.cmdline[0] ?? "");
  if (proc.comm === "curl" || argv0Base === "curl") {
    return proc.cmdline.some(containsAsyncInboxUrl);
  }
  // A single-command `bash -c "curl ... /api/.../async-inbox/..."` wrapper is passive only without shell chaining.
  if (
    (argv0Base === "bash" || argv0Base === "sh" || proc.comm === "bash" || proc.comm === "sh") &&
    proc.cmdline.length === 3 &&
    proc.cmdline[1] === "-c"
  ) {
    const script = proc.cmdline[2]!.trim();
    return (
      (script.startsWith("curl ") || script.startsWith("exec curl ")) &&
      containsAsyncInboxUrl(script) &&
      !SHELL_CHAIN_OPERATORS.test(script)
    );
  }
  return false;
}

/** Parses `/proc/<pid>/status` and returns `VmRSS + VmSwap` in bytes. */
export function parseLinuxProcStatusMemoryBytes(statusText: string): number | undefined {
  const rssMatch = /^VmRSS:\s+(\d+)\s+kB$/m.exec(statusText);
  const swapMatch = /^VmSwap:\s+(\d+)\s+kB$/m.exec(statusText);
  if (rssMatch === null && swapMatch === null) return undefined;
  const rssKb = rssMatch === null ? 0 : Number.parseInt(rssMatch[1]!, 10);
  const swapKb = swapMatch === null ? 0 : Number.parseInt(swapMatch[1]!, 10);
  if (!Number.isFinite(rssKb) || !Number.isFinite(swapKb)) return undefined;
  return (rssKb + swapKb) * 1024;
}

/** Parses whitespace-separated positive PIDs from a Linux `cgroup.procs` or `children` file. */
export function parseLinuxCgroupProcs(content: string): ReadonlyArray<number> {
  const seen = new Set<number>();
  for (const token of content.split(/\s+/)) {
    if (!/^\d+$/.test(token)) continue;
    const pid = Number.parseInt(token, 10);
    if (Number.isSafeInteger(pid) && pid > 0) {
      seen.add(pid);
    }
  }
  return [...seen];
}

/** Extracts the systemd user-manager cgroup prefix (e.g. `/user.slice/user-1000.slice/user@1000.service`). */
export function resolveLinuxCgroupUserServicePrefix(
  selfCgroupText: string,
  uid?: number | undefined,
): string | undefined {
  for (const line of selfCgroupText.split(/\r?\n/)) {
    const secondColon = line.indexOf(":", line.indexOf(":") + 1);
    if (secondColon < 0) continue;
    const cgroupPath = line.slice(secondColon + 1).trim();
    const match = /^(.*\/user@\d+\.service)(?:\/|$)/.exec(cgroupPath);
    if (match?.[1]) {
      return match[1];
    }
  }
  if (uid !== undefined && Number.isInteger(uid) && uid >= 0) {
    return `/user.slice/user-${uid}.slice/user@${uid}.service`;
  }
  return undefined;
}

/** Classifies processes in an `agy` systemd scope or process tree into memory usage and active child presence. */
export function inspectLinuxScopeProcesses(
  processes: ReadonlyArray<LinuxProcessSnapshot>,
  options?: LinuxScopeInspectionOptions | undefined,
): InspectedAntigravityProcess | undefined {
  const agy =
    processes.find((proc) => proc.comm === "agy" && proc.cmdline.includes("acp")) ??
    processes.find((proc) => proc.comm === "agy");
  if (agy === undefined || agy.statusText === undefined) return undefined;
  const memoryBytes = parseLinuxProcStatusMemoryBytes(agy.statusText);
  if (memoryBytes === undefined) return undefined;

  const configuredServers = options?.configuredStdioMcpServers ?? [];
  const exemptMcpPids = new Set<number>();
  for (const proc of processes) {
    if (proc.pid === agy.pid) continue;
    if (isSessionKeeperProcess(proc) || isPassiveAsyncInboxProcess(proc)) continue;
    if (
      proc.isMcpServer === true ||
      hasProcEnvironMcpServer(proc.environText) ||
      (proc.ppid === agy.pid &&
        (isT3AcpMcpBridgeProcess(proc) ||
          configuredServers.some((server) => matchesConfiguredStdioMcpServer(proc, server))))
    ) {
      exemptMcpPids.add(proc.pid);
    }
  }
  if (exemptMcpPids.size > 0) {
    let added = true;
    while (added) {
      added = false;
      for (const proc of processes) {
        if (proc.pid === agy.pid || exemptMcpPids.has(proc.pid)) continue;
        if (proc.ppid !== undefined && exemptMcpPids.has(proc.ppid)) {
          exemptMcpPids.add(proc.pid);
          added = true;
        }
      }
    }
  }

  let hasLiveChildProcesses = false;
  for (const proc of processes) {
    if (proc.pid === agy.pid) continue;
    if (isSessionKeeperProcess(proc)) continue;
    if (isPassiveAsyncInboxProcess(proc)) continue;
    if (exemptMcpPids.has(proc.pid)) continue;
    hasLiveChildProcesses = true;
    break;
  }

  return {
    agyPid: agy.pid,
    memoryBytes,
    hasLiveChildProcesses,
  };
}

function parseLinuxCmdline(raw: string): ReadonlyArray<string> {
  if (raw.length === 0) return [];
  const parts = raw.split("\0");
  while (parts.length > 0 && parts[parts.length - 1] === "") {
    parts.pop();
  }
  return parts;
}

function parseCgroupV2Path(cgroupText: string): string | undefined {
  for (const line of cgroupText.split(/\r?\n/)) {
    if (!line.startsWith("0::")) continue;
    const path = line.slice(3).trim();
    if (path.startsWith("/")) return path;
  }
  return undefined;
}

function makeLinuxProcessInspector(input: {
  readonly fileSystem: FileSystem.FileSystem;
  readonly agentScope: (typeof AgentScope)["Service"];
  readonly uid: number | undefined;
  readonly readConfiguredStdioMcpServers: Effect.Effect<ReadonlyArray<ConfiguredStdioMcpServer>>;
}): AntigravityProcessInspector {
  const { fileSystem, agentScope, uid, readConfiguredStdioMcpServers } = input;
  const cgroupRoot = "/sys/fs/cgroup";

  const readFileOptional = (filePath: string) =>
    fileSystem.readFileString(filePath).pipe(Effect.orElseSucceed(() => undefined));

  const readDirOptional = (dirPath: string) =>
    fileSystem.readDirectory(dirPath).pipe(Effect.orElseSucceed((): ReadonlyArray<string> => []));

  // Inner Linux procfs/cgroup helpers share ProviderMemoryRecycleService.inspectLinuxProcess's span.
  const collectCgroupPidsRecursive: (
    dirPath: string,
    depth: number,
  ) => Effect.Effect<ReadonlyArray<number> | undefined> = Effect.fnUntraced(function* (
    dirPath: string,
    depth: number,
  ) {
    const rootProcs = yield* readFileOptional(`${dirPath}/cgroup.procs`);
    if (rootProcs === undefined) return undefined;
    const pids = new Set<number>(parseLinuxCgroupProcs(rootProcs));
    if (depth >= MAX_CGROUP_WALK_DEPTH) return [...pids];

    const entries = yield* readDirOptional(dirPath);
    for (const entry of entries) {
      if (CGROUP_CONTROL_FILE_RE.test(entry)) {
        continue;
      }
      const childPath = `${dirPath}/${entry}`;
      const childPids = yield* collectCgroupPidsRecursive(childPath, depth + 1);
      if (childPids !== undefined) {
        for (const pid of childPids) pids.add(pid);
      }
    }
    return [...pids];
  });

  const collectProcessTreePids = Effect.fnUntraced(function* (rootPid: number) {
    const visited = new Set<number>([rootPid]);
    const queue: Array<number> = [rootPid];
    while (queue.length > 0 && visited.size < MAX_PROCESS_TREE_NODES) {
      const current = queue.shift()!;
      const taskEntries = yield* readDirOptional(`/proc/${current}/task`);
      for (const tid of taskEntries) {
        if (!/^\d+$/.test(tid)) continue;
        const childrenText = yield* readFileOptional(`/proc/${current}/task/${tid}/children`);
        if (childrenText === undefined) continue;
        for (const childPid of parseLinuxCgroupProcs(childrenText)) {
          if (!visited.has(childPid) && visited.size < MAX_PROCESS_TREE_NODES) {
            visited.add(childPid);
            queue.push(childPid);
          }
        }
      }
    }
    return [...visited];
  });

  const resolveScopePids = Effect.fnUntraced(function* (unit: string, rootPid: number | undefined) {
    if (!SAFE_SCOPE_UNIT_RE.test(unit)) return undefined;
    if (rootPid !== undefined) {
      const procCgroup = yield* readFileOptional(`/proc/${rootPid}/cgroup`);
      const procPath = procCgroup === undefined ? undefined : parseCgroupV2Path(procCgroup);
      if (procPath !== undefined && procPath.endsWith(`/${unit}`)) {
        const direct = yield* collectCgroupPidsRecursive(`${cgroupRoot}${procPath}`, 0);
        if (direct !== undefined) return direct;
      }
    }

    const selfCgroup = (yield* readFileOptional("/proc/self/cgroup")) ?? "";
    const userPrefix = resolveLinuxCgroupUserServicePrefix(selfCgroup, uid);
    if (userPrefix === undefined) return undefined;

    const agentsSliceDir = `${cgroupRoot}${userPrefix}/app.slice/app-t3code.slice/app-t3code-agents.slice`;
    const primary = yield* collectCgroupPidsRecursive(`${agentsSliceDir}/${unit}`, 0);
    if (primary !== undefined) return primary;

    const entries = yield* readDirOptional(agentsSliceDir);
    for (const entry of entries) {
      if (!OWNED_AGENT_SLICE_RE.test(entry)) continue;
      const owned = yield* collectCgroupPidsRecursive(`${agentsSliceDir}/${entry}/${unit}`, 0);
      if (owned !== undefined) return owned;
    }
    return undefined;
  });

  const resolveFallbackScopePids = Effect.fnUntraced(function* (
    attachedThreadIds: ReadonlyArray<ThreadId>,
  ) {
    if (attachedThreadIds.length !== 1) return undefined;
    const groups = yield* agentScope.controlGroups.pipe(Effect.orElseSucceed(() => undefined));
    if (groups === undefined) return undefined;
    const threadId = attachedThreadIds[0]!;
    const matched = groups.scopes.find((scope) => scope.threadId === threadId);
    if (matched === undefined) return undefined;
    const normalized = matched.path.startsWith("/") ? matched.path : `/${matched.path}`;
    return yield* collectCgroupPidsRecursive(`${cgroupRoot}${normalized}`, 0);
  });

  return {
    inspect: Effect.fn("ProviderMemoryRecycleService.inspectLinuxProcess")(function* (target) {
      let pids: ReadonlyArray<number> | undefined;
      if (target.registeredProcess?.unit !== undefined) {
        pids = yield* resolveScopePids(target.registeredProcess.unit, target.registeredProcess.pid);
      }
      if (pids === undefined && target.registeredProcess === undefined) {
        pids = yield* resolveFallbackScopePids(target.attachedThreadIds);
      }
      if (pids === undefined && target.registeredProcess?.pid !== undefined) {
        pids = yield* collectProcessTreePids(target.registeredProcess.pid);
      }
      if (pids === undefined || pids.length === 0) return undefined;

      const snapshots: Array<LinuxProcessSnapshot> = [];
      for (const pid of pids) {
        const commRaw = yield* readFileOptional(`/proc/${pid}/comm`);
        if (commRaw === undefined) continue;
        const comm = commRaw.trim();
        const cmdlineRaw = (yield* readFileOptional(`/proc/${pid}/cmdline`)) ?? "";
        const cmdline = parseLinuxCmdline(cmdlineRaw);
        const statusText =
          comm === "agy" ? yield* readFileOptional(`/proc/${pid}/status`) : undefined;
        let ppid: number | undefined;
        let pgid: number | undefined;
        let isMcpServer: boolean | undefined;
        if (
          comm !== "agy" &&
          !isSessionKeeperProcess({ comm, cmdline }) &&
          !isPassiveAsyncInboxProcess({ comm, cmdline })
        ) {
          const statRaw = yield* readFileOptional(`/proc/${pid}/stat`);
          const parsedStat = statRaw === undefined ? undefined : parseLinuxProcStat(statRaw);
          ppid = parsedStat?.ppid;
          pgid = parsedStat?.pgid;
          const environRaw = yield* readFileOptional(`/proc/${pid}/environ`);
          isMcpServer = hasProcEnvironMcpServer(environRaw);
        }
        snapshots.push({ pid, comm, cmdline, statusText, ppid, pgid, isMcpServer });
      }
      const configuredStdioMcpServers = yield* readConfiguredStdioMcpServers;
      return inspectLinuxScopeProcesses(snapshots, { configuredStdioMcpServers });
    }),
  };
}

function makeDarwinProcessInspector(input: {
  readonly runner: ProcessRunner.ProcessRunner["Service"] | undefined;
  readonly agentScope: (typeof AgentScope)["Service"];
  readonly readConfiguredStdioMcpServers: Effect.Effect<ReadonlyArray<ConfiguredStdioMcpServer>>;
}): AntigravityProcessInspector {
  const { runner, agentScope, readConfiguredStdioMcpServers } = input;
  if (runner === undefined) {
    return { inspect: () => Effect.undefined };
  }

  const runCmd = (command: string, args: ReadonlyArray<string>) =>
    runner.run({ command, args, timeout: "3 seconds" }).pipe(Effect.option);

  const findChildren = (pid: number) =>
    runCmd("pgrep", ["-P", String(pid)]).pipe(
      Effect.map((result): { readonly ok: boolean; readonly pids: ReadonlyArray<number> } => {
        if (result._tag === "None") return { ok: false, pids: [] };
        // pgrep exits 1 when no matching child processes exist.
        if (result.value.code === 1) return { ok: true, pids: [] };
        if (result.value.code !== 0) return { ok: false, pids: [] };
        return { ok: true, pids: parseLinuxCgroupProcs(result.value.stdout) };
      }),
    );

  return {
    inspect: Effect.fn("ProviderMemoryRecycleService.inspectDarwinProcess")(function* (target) {
      let rootPid = target.registeredProcess?.pid;
      if (rootPid === undefined && target.attachedThreadIds.length === 1) {
        const threadId = target.attachedThreadIds[0]!;
        for (const [pid, info] of agentScope.processes?.roots ?? []) {
          if (info.threadId === threadId) {
            rootPid = pid;
            break;
          }
        }
      }
      if (rootPid === undefined) return undefined;

      // Walk descendants to find the agy process under t3-session-keeper or launcher shell.
      const visited = new Set<number>([rootPid]);
      const queue: Array<number> = [rootPid];
      while (queue.length > 0 && visited.size < 64) {
        const current = queue.shift()!;
        const children = yield* findChildren(current);
        if (!children.ok) break;
        for (const childPid of children.pids) {
          if (!visited.has(childPid) && visited.size < 64) {
            visited.add(childPid);
            queue.push(childPid);
          }
        }
      }

      const pidList = [...visited].join(",");
      const psComms = yield* runCmd("ps", ["-o", "pid=,comm=", "-p", pidList]);
      if (psComms._tag === "None" || psComms.value.code !== 0) return undefined;

      let agyPid: number | undefined;
      for (const line of psComms.value.stdout.split(/\r?\n/)) {
        const match = /^\s*(\d+)\s+(.+)$/.exec(line);
        if (!match) continue;
        const pid = Number.parseInt(match[1]!, 10);
        const comm = basenameOf(match[2]!);
        if (comm === "agy") {
          agyPid = pid;
          break;
        }
      }
      if (agyPid === undefined) return undefined;

      const psRss = yield* runCmd("ps", ["-o", "rss=", "-p", String(agyPid)]);
      if (psRss._tag === "None" || psRss.value.code !== 0) return undefined;
      const rssKb = Number.parseInt(psRss.value.stdout.trim(), 10);
      if (!Number.isFinite(rssKb) || rssKb < 0) return undefined;

      const agyChildren = yield* findChildren(agyPid);
      if (!agyChildren.ok) {
        // Fail safe: if checking child processes failed, assume children may exist.
        return { agyPid, memoryBytes: rssKb * 1024, hasLiveChildProcesses: true };
      }

      let hasLiveChildProcesses = false;
      if (agyChildren.pids.length > 0) {
        const childPs = yield* runCmd("ps", [
          "-o",
          "comm=,args=",
          "-p",
          agyChildren.pids.join(","),
        ]);
        if (childPs._tag === "None" || childPs.value.code !== 0) {
          hasLiveChildProcesses = true;
        } else {
          const configuredServers = yield* readConfiguredStdioMcpServers;
          for (const line of childPs.value.stdout.split(/\r?\n/)) {
            const trimmed = line.trim();
            if (trimmed.length === 0) continue;
            const spaceIdx = trimmed.indexOf(" ");
            const comm = basenameOf(spaceIdx < 0 ? trimmed : trimmed.slice(0, spaceIdx));
            const argsText = spaceIdx < 0 ? "" : trimmed.slice(spaceIdx + 1).trim();
            const cmdline = argsText.length > 0 ? argsText.split(/\s+/) : [comm];
            if (
              !isPassiveAsyncInboxProcess({ comm, cmdline }) &&
              !isT3AcpMcpBridgeProcess({ cmdline }) &&
              !configuredServers.some((server) =>
                matchesConfiguredStdioMcpServer({ cmdline }, server),
              )
            ) {
              hasLiveChildProcesses = true;
              break;
            }
          }
        }
      }

      return {
        agyPid,
        memoryBytes: rssKb * 1024,
        hasLiveChildProcesses,
      };
    }),
  };
}

function isHumanOverrideMessage(
  message: Pick<
    OrchestrationV2ConversationMessage,
    "id" | "role" | "createdBy" | "scheduledTaskId" | "notification" | "delegatedCompletion"
  >,
  yieldMessageId: MessageId,
): boolean {
  return (
    message.role === "user" &&
    message.createdBy === "user" &&
    message.scheduledTaskId === undefined &&
    message.notification === undefined &&
    message.delegatedCompletion === undefined &&
    message.id !== yieldMessageId &&
    !message.id.startsWith("memory-recycle:") &&
    !message.id.startsWith("cache-fork:") &&
    !message.id.startsWith("side-chat-fork:")
  );
}

function isCancelledBeforeStart(run: OrchestrationV2Run): boolean {
  return run.status === "cancelled" && run.startedAt === null;
}

function detectRecycleAbortReason(input: {
  readonly thread: Pick<OrchestrationV2AppThread, "deletedAt" | "archivedAt" | "settledOverride">;
  readonly baselineSettledOverride: OrchestrationV2AppThread["settledOverride"];
  readonly runs: ReadonlyArray<OrchestrationV2Run>;
  readonly messages: ReadonlyArray<
    Pick<
      OrchestrationV2ConversationMessage,
      "id" | "role" | "createdBy" | "scheduledTaskId" | "notification" | "delegatedCompletion"
    >
  >;
  readonly runtimeRequests: ReadonlyArray<{ readonly status: string }>;
  readonly yieldedRun: Pick<OrchestrationV2Run, "id" | "ordinal">;
  readonly yieldMessageId: MessageId;
  readonly baselineRunIds: ReadonlySet<string>;
  readonly baselineUserMessageIds: ReadonlySet<string>;
}): string | null {
  if (input.thread.deletedAt !== null) return "thread_deleted";
  if (input.thread.archivedAt !== null) return "thread_archived";
  if (input.baselineSettledOverride !== "settled" && input.thread.settledOverride === "settled") {
    return "thread_settled";
  }
  if (input.runtimeRequests.some((request) => request.status === "pending")) {
    return "pending_runtime_request";
  }

  const messagesById = new Map(input.messages.map((message) => [message.id, message]));
  const hasOverridingRun = input.runs.some((run) => {
    if (
      input.baselineRunIds.has(run.id) ||
      run.id === input.yieldedRun.id ||
      isCancelledBeforeStart(run) ||
      !(run.status === "queued" || run.ordinal > input.yieldedRun.ordinal)
    ) {
      return false;
    }
    const triggerMessage = messagesById.get(run.userMessageId);
    return (
      triggerMessage !== undefined && isHumanOverrideMessage(triggerMessage, input.yieldMessageId)
    );
  });
  if (hasOverridingRun) return "human_override_queued";

  const hasOverridingUserMessage = input.messages.some(
    (message) =>
      isHumanOverrideMessage(message, input.yieldMessageId) &&
      !input.baselineUserMessageIds.has(message.id),
  );
  if (hasOverridingUserMessage) return "human_override_message";

  return null;
}

function buildYieldPrompt(memoryBytes: number): string {
  const memoryGib = (memoryBytes / BYTES_PER_GIB).toFixed(1);
  return (
    `Please yield (end your turn) at the next clean boundary so T3 Code can recycle your Antigravity harness process (currently using ${memoryGib} GiB memory). ` +
    "Do not cancel any external work; if you have in-process background commands or native subagents running, let them finish first. " +
    "You will automatically receive 'continue' on a fresh harness immediately afterward."
  );
}

interface ThreadRecycleHistory {
  readonly lastRecycleAtMs: number;
  readonly lastRecycledPid: number;
  readonly cooldownUntilMs: number;
  readonly observedNewPidSinceRecycle: boolean;
}

type YieldWaitOutcome =
  | { readonly kind: "completed"; readonly run: OrchestrationV2Run }
  | { readonly kind: "interrupted"; readonly run: OrchestrationV2Run }
  | { readonly kind: "failed"; readonly run: OrchestrationV2Run }
  | { readonly kind: "aborted"; readonly reason: string };

interface ActiveYieldWaiter {
  targetRunId: RunId;
  readonly yieldMessageId: MessageId;
  readonly deferred: Deferred.Deferred<YieldWaitOutcome>;
}

const make = Effect.fn("ProviderMemoryRecycleService.make")(function* (
  options: ProviderMemoryRecycleServiceOptions = {},
) {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const providerSessions = yield* ProviderSessionManager.ProviderSessionManagerV2;
  const serverSettings = yield* Effect.serviceOption(ServerSettings.ServerSettingsService);
  const sessionKeeper = Option.getOrUndefined(
    yield* Effect.serviceOption(SessionKeeper.SessionKeeper),
  );
  const fileSystem = Option.getOrUndefined(yield* Effect.serviceOption(FileSystem.FileSystem));
  const random = yield* Effect.serviceOption(SecureRandom.SecureRandom);
  const processRunner = Option.getOrUndefined(
    yield* Effect.serviceOption(ProcessRunner.ProcessRunner),
  );
  const platform = yield* HostProcess.Platform;
  const hostEnvironment = yield* HostProcess.Environment;
  const uid = yield* HostProcess.UserId;
  const agentScope = yield* AgentScope;
  const activeTasks = yield* FiberSet.make<void, never>();

  const config: ProviderMemoryRecycleConfig = {
    pollIntervalMs: Math.max(1, options.config?.pollIntervalMs ?? DEFAULT_POLL_INTERVAL_MS),
    yieldTimeoutMs: Math.max(1, options.config?.yieldTimeoutMs ?? DEFAULT_YIELD_TIMEOUT_MS),
    recycleCooldownMs: Math.max(
      0,
      options.config?.recycleCooldownMs ?? DEFAULT_RECYCLE_COOLDOWN_MS,
    ),
    immediateOverLimitBackoffMs: Math.max(
      0,
      options.config?.immediateOverLimitBackoffMs ?? DEFAULT_IMMEDIATE_OVER_LIMIT_BACKOFF_MS,
    ),
  };

  const readConfiguredStdioMcpServers = (
    Option.isNone(serverSettings)
      ? Effect.succeed(DEFAULT_SERVER_SETTINGS)
      : serverSettings.value.getSettings.pipe(Effect.orElseSucceed(() => DEFAULT_SERVER_SETTINGS))
  ).pipe(Effect.map(collectConfiguredStdioMcpServers));

  const inspector: AntigravityProcessInspector =
    options.inspector ??
    (platform === "linux" && fileSystem !== undefined
      ? makeLinuxProcessInspector({
          fileSystem,
          agentScope,
          uid,
          readConfiguredStdioMcpServers,
        })
      : platform === "darwin"
        ? makeDarwinProcessInspector({
            runner: processRunner,
            agentScope,
            readConfiguredStdioMcpServers,
          })
        : { inspect: () => Effect.undefined });

  const recycledPids = new Map<number, number>();
  const threadCooldowns = new Map<ThreadId, ThreadRecycleHistory>();
  const deferredLoggedPids = new Set<number>();
  const deferredByThread = new Map<ThreadId, ProviderSessionId>();
  const inFlightSessions = new Set<ProviderSessionId>();
  const inFlightThreads = new Set<ThreadId>();
  const yieldWaiters = new Map<ThreadId, ActiveYieldWaiter>();
  let fallbackUidSeq = 0;

  const nextUid = () =>
    Option.isSome(random)
      ? random.value.randomBytes(6).pipe(Effect.map((bytes) => Hex.encode(bytes)))
      : Clock.currentTimeMillis.pipe(
          Effect.map((nowMs) => {
            fallbackUidSeq += 1;
            return `${nowMs}-${fallbackUidSeq}`;
          }),
        );

  const resolveLimitMb = Effect.fn("ProviderMemoryRecycleService.resolveLimitMb")(function* () {
    const settings = Option.isNone(serverSettings)
      ? DEFAULT_SERVER_SETTINGS
      : yield* serverSettings.value.getSettings.pipe(
          Effect.orElseSucceed(() => DEFAULT_SERVER_SETTINGS),
        );
    return resolveAntigravityMemoryRecycleLimitMb(settings, hostEnvironment);
  });

  const recordPidCooldown = (agyPid: number, nowMs: number) => {
    rememberBoundedMap(
      recycledPids,
      agyPid,
      nowMs + config.recycleCooldownMs,
      MAX_TRACKED_STATE_ENTRIES,
    );
  };

  const recordThreadRecycle = (
    threadIds: ReadonlyArray<ThreadId>,
    agyPid: number,
    nowMs: number,
  ) => {
    for (const threadId of threadIds) {
      rememberBoundedMap(
        threadCooldowns,
        threadId,
        {
          lastRecycleAtMs: nowMs,
          lastRecycledPid: agyPid,
          cooldownUntilMs: nowMs + config.recycleCooldownMs,
          observedNewPidSinceRecycle: false,
        },
        MAX_TRACKED_STATE_ENTRIES,
      );
    }
  };

  const clearDeferredForSession = (
    providerSessionId: ProviderSessionId,
    agyPid?: number | undefined,
  ) => {
    if (agyPid !== undefined) deferredLoggedPids.delete(agyPid);
    for (const [threadId, mappedSessionId] of deferredByThread) {
      if (mappedSessionId === providerSessionId) {
        deferredByThread.delete(threadId);
      }
    }
  };

  const markDeferred = Effect.fn("ProviderMemoryRecycleService.markDeferred")(function* (input: {
    readonly providerSessionId: ProviderSessionId;
    readonly attachedThreadIds: ReadonlyArray<ThreadId>;
    readonly agyPid: number;
    readonly memoryBytes: number;
    readonly limitMb: number;
    readonly hasPendingBackgroundWork: boolean;
    readonly hasLiveChildProcesses: boolean;
  }) {
    for (const threadId of input.attachedThreadIds) {
      rememberBoundedMap(
        deferredByThread,
        threadId,
        input.providerSessionId,
        MAX_TRACKED_STATE_ENTRIES,
      );
    }
    if (!deferredLoggedPids.has(input.agyPid)) {
      rememberBoundedSet(deferredLoggedPids, input.agyPid, MAX_TRACKED_STATE_ENTRIES);
      yield* Effect.logInfo(
        "Deferring Antigravity harness memory recycle while background work is active",
        {
          providerSessionId: input.providerSessionId,
          agyPid: input.agyPid,
          memoryMb: Math.round(input.memoryBytes / BYTES_PER_MIB),
          limitMb: input.limitMb,
          hasPendingBackgroundWork: input.hasPendingBackgroundWork,
          hasLiveChildProcesses: input.hasLiveChildProcesses,
        },
      );
    }
  });

  const listLiveAntigravity = () =>
    providerSessions.listLiveAntigravitySessions === undefined
      ? Effect.succeed([] as ReadonlyArray<ProviderSessionManager.LiveAntigravitySessionInfo>)
      : providerSessions.listLiveAntigravitySessions.pipe(
          Effect.catchCause(() =>
            Effect.succeed([] as ReadonlyArray<ProviderSessionManager.LiveAntigravitySessionInfo>),
          ),
        );

  const inspectSession = (session: ProviderSessionManager.LiveAntigravitySessionInfo) =>
    inspector
      .inspect({
        providerSessionId: session.providerSessionId,
        attachedThreadIds: session.attachedThreadIds,
        registeredProcess: sessionKeeper?.getRegisteredSessionProcess?.(session.providerSessionId),
      })
      .pipe(Effect.catchCause(() => Effect.undefined));

  const dispatchContinueMessage = Effect.fn("ProviderMemoryRecycleService.dispatchContinue")(
    function* (input: {
      readonly threadId: ThreadId;
      readonly uid: string;
      readonly baselineSettledOverride: OrchestrationV2AppThread["settledOverride"];
      readonly yieldedRun: Pick<OrchestrationV2Run, "id" | "ordinal">;
      readonly yieldMessageId: MessageId;
      readonly baselineRunIds: ReadonlySet<string>;
      readonly baselineUserMessageIds: ReadonlySet<string>;
    }) {
      const latest = yield* orchestrator
        .getThreadRecords(input.threadId, ["runs", "messages", "runtimeRequests"])
        .pipe(Effect.orElseSucceed(() => undefined));
      if (latest === undefined) return;
      const abortReason = detectRecycleAbortReason({
        thread: latest.thread,
        baselineSettledOverride: input.baselineSettledOverride,
        runs: latest.runs,
        messages: latest.messages,
        runtimeRequests: latest.runtimeRequests,
        yieldedRun: input.yieldedRun,
        yieldMessageId: input.yieldMessageId,
        baselineRunIds: input.baselineRunIds,
        baselineUserMessageIds: input.baselineUserMessageIds,
      });
      if (abortReason !== null) {
        yield* Effect.logInfo(
          "Skipping post-recycle continue due to thread state change or human override",
          {
            threadId: input.threadId,
            abortReason,
          },
        );
        return;
      }

      const sendExit = yield* Effect.exit(
        orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make(`memory-recycle:continue:${input.uid}`),
          messageId: MessageId.make(`memory-recycle:continue-msg:${input.uid}`),
          threadId: input.threadId,
          text: "continue",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          createdBy: "system",
          creationSource: "server",
        }),
      );
      if (Exit.isFailure(sendExit)) {
        yield* Effect.logWarning(
          "Failed to dispatch post-recycle continue message to yielded thread",
          {
            threadId: input.threadId,
            cause: sendExit.cause,
          },
        );
      }
    },
  );

  const runActiveYieldAndRecycle = Effect.fn(
    "ProviderMemoryRecycleService.runActiveYieldAndRecycle",
  )(function* (input: {
    readonly session: ProviderSessionManager.LiveAntigravitySessionInfo;
    readonly threadId: ThreadId;
    readonly activeRun: OrchestrationV2Run;
    readonly initialRecords: {
      readonly thread: OrchestrationV2AppThread;
      readonly runs: ReadonlyArray<OrchestrationV2Run>;
      readonly messages: ReadonlyArray<OrchestrationV2ConversationMessage>;
    };
    readonly inspected: InspectedAntigravityProcess;
    readonly limitMb: number;
  }) {
    const { session, threadId, activeRun, initialRecords, inspected, limitMb } = input;
    const uid = yield* nextUid();
    const yieldCommandId = CommandId.make(`memory-recycle:yield:${uid}`);
    const yieldMessageId = MessageId.make(`memory-recycle:yield-msg:${uid}`);

    const baselineRunIds = new Set(initialRecords.runs.map((run) => run.id));
    const baselineUserMessageIds = new Set(
      initialRecords.messages
        .filter((message) => message.role === "user")
        .map((message) => message.id),
    );
    const baselineSettledOverride = initialRecords.thread.settledOverride;

    const waitDeferred = yield* Deferred.make<YieldWaitOutcome>();
    const waiter: ActiveYieldWaiter = {
      targetRunId: activeRun.id,
      yieldMessageId,
      deferred: waitDeferred,
    };
    yieldWaiters.set(threadId, waiter);

    yield* Effect.gen(function* () {
      const steerExit = yield* Effect.exit(
        orchestrator.dispatch({
          type: "message.dispatch",
          commandId: yieldCommandId,
          threadId,
          messageId: yieldMessageId,
          text: buildYieldPrompt(inspected.memoryBytes),
          attachments: [],
          modelSelection: activeRun.modelSelection,
          dispatchMode: {
            type: "steer_active",
            targetRunId: activeRun.id,
          },
          createdBy: "system",
          creationSource: "server",
        }),
      );
      if (Exit.isFailure(steerExit)) {
        if (Cause.hasInterruptsOnly(steerExit.cause)) {
          return yield* Effect.interrupt;
        }
        recordPidCooldown(inspected.agyPid, yield* Clock.currentTimeMillis);
        yield* Effect.logWarning(
          "Failed to steer active Antigravity turn for memory recycle yield",
          {
            providerSessionId: session.providerSessionId,
            threadId,
            agyPid: inspected.agyPid,
            cause: steerExit.cause,
          },
        );
        return;
      }

      const createdYieldRun = steerExit.value.storedEvents.find(
        (stored) => stored.event.type === "run.created",
      );
      const yieldedRun: OrchestrationV2Run =
        createdYieldRun?.event.type === "run.created" ? createdYieldRun.event.payload : activeRun;
      waiter.targetRunId = yieldedRun.id;

      // Check projection immediately in case the run settled before or during steer dispatch.
      const checkProjectionOutcome = Effect.gen(function* () {
        const current = yield* orchestrator
          .getThreadRecords(threadId, ["runs", "messages", "runtimeRequests"])
          .pipe(Effect.orElseSucceed(() => undefined));
        if (current === undefined) {
          return { kind: "aborted", reason: "thread_unavailable" } as YieldWaitOutcome;
        }
        const abortReason = detectRecycleAbortReason({
          thread: current.thread,
          baselineSettledOverride,
          runs: current.runs,
          messages: current.messages,
          runtimeRequests: current.runtimeRequests,
          yieldedRun,
          yieldMessageId,
          baselineRunIds,
          baselineUserMessageIds,
        });
        if (abortReason !== null) {
          return { kind: "aborted", reason: abortReason } as YieldWaitOutcome;
        }
        const run = current.runs.find((candidate) => candidate.id === yieldedRun.id);
        if (run === undefined) {
          return { kind: "aborted", reason: "run_missing" } as YieldWaitOutcome;
        }
        if (run.status === "completed") {
          return { kind: "completed", run } as YieldWaitOutcome;
        }
        if (run.status === "interrupted" || run.status === "cancelled") {
          return { kind: "interrupted", run } as YieldWaitOutcome;
        }
        if (run.status === "failed" || run.status === "rolled_back") {
          return { kind: "failed", run } as YieldWaitOutcome;
        }
        return undefined;
      });

      let outcome = yield* checkProjectionOutcome;
      if (outcome === undefined) {
        const awaited = yield* Deferred.await(waitDeferred).pipe(
          Effect.timeoutOption(Duration.millis(config.yieldTimeoutMs)),
        );
        if (Option.isSome(awaited)) {
          outcome = awaited.value;
        } else {
          outcome = yield* checkProjectionOutcome;
        }
      }

      if (outcome === undefined || outcome.kind !== "completed") {
        recordPidCooldown(inspected.agyPid, yield* Clock.currentTimeMillis);
        yield* Effect.logInfo("Aborted active Antigravity memory recycle before release", {
          providerSessionId: session.providerSessionId,
          threadId,
          agyPid: inspected.agyPid,
          reason:
            outcome === undefined
              ? "yield_timeout"
              : outcome.kind === "aborted"
                ? outcome.reason
                : outcome.kind,
        });
        return;
      }

      // Authoritative post-yield check for human overrides, archive/delete/settle, or pending questions.
      const postYield = yield* orchestrator
        .getThreadRecords(threadId, ["runs", "messages", "runtimeRequests"])
        .pipe(Effect.orElseSucceed(() => undefined));
      if (postYield === undefined) {
        recordPidCooldown(inspected.agyPid, yield* Clock.currentTimeMillis);
        return;
      }
      const postYieldAbort = detectRecycleAbortReason({
        thread: postYield.thread,
        baselineSettledOverride,
        runs: postYield.runs,
        messages: postYield.messages,
        runtimeRequests: postYield.runtimeRequests,
        yieldedRun,
        yieldMessageId,
        baselineRunIds,
        baselineUserMessageIds,
      });
      if (postYieldAbort !== null) {
        recordPidCooldown(inspected.agyPid, yield* Clock.currentTimeMillis);
        yield* Effect.logInfo("Aborted post-yield Antigravity memory recycle", {
          providerSessionId: session.providerSessionId,
          threadId,
          agyPid: inspected.agyPid,
          reason: postYieldAbort,
        });
        return;
      }

      // Re-check BOTH safety gates after yield before releasing the harness process.
      const liveSessions = yield* listLiveAntigravity();
      const freshSession = liveSessions.find(
        (candidate) => candidate.providerSessionId === session.providerSessionId,
      );
      if (freshSession !== undefined) {
        if (freshSession.isSharedProcess === true) {
          return;
        }
        const reinspected = yield* inspectSession(freshSession);
        const hasPendingBackgroundWork = freshSession.hasPendingBackgroundWork;
        const hasLiveChildProcesses = reinspected?.hasLiveChildProcesses ?? false;
        if (hasPendingBackgroundWork || hasLiveChildProcesses) {
          yield* markDeferred({
            providerSessionId: session.providerSessionId,
            attachedThreadIds: freshSession.attachedThreadIds,
            agyPid: reinspected?.agyPid ?? inspected.agyPid,
            memoryBytes: reinspected?.memoryBytes ?? inspected.memoryBytes,
            limitMb,
            hasPendingBackgroundWork,
            hasLiveChildProcesses,
          });
          return;
        }
      }

      const attemptTimeMs = yield* Clock.currentTimeMillis;
      recordPidCooldown(inspected.agyPid, attemptTimeMs);

      yield* Effect.uninterruptibleMask((restore) =>
        Effect.gen(function* () {
          let releaseSucceeded = false;
          yield* restore(
            providerSessions.release({
              providerSessionId: session.providerSessionId,
              reason: "memory_recycle",
              detail: RECYCLE_RELEASE_DETAIL,
            }),
          ).pipe(
            Effect.tap(() =>
              Effect.sync(() => {
                releaseSucceeded = true;
              }),
            ),
            Effect.tap(() =>
              Effect.logInfo("Recycled yielded Antigravity harness after exceeding memory limit", {
                providerSessionId: session.providerSessionId,
                threadId,
                agyPid: inspected.agyPid,
                memoryMb: Math.round(inspected.memoryBytes / BYTES_PER_MIB),
                limitMb,
              }),
            ),
            Effect.catchCause((cause) =>
              Effect.logWarning(
                "Failed to release Antigravity harness during memory recycle; continuing thread",
                {
                  providerSessionId: session.providerSessionId,
                  threadId,
                  agyPid: inspected.agyPid,
                  cause,
                },
              ),
            ),
            Effect.ensuring(
              Effect.gen(function* () {
                if (releaseSucceeded) {
                  clearDeferredForSession(session.providerSessionId, inspected.agyPid);
                  const releasedAtMs = yield* Clock.currentTimeMillis;
                  recordThreadRecycle([threadId], inspected.agyPid, releasedAtMs);
                }
                yield* dispatchContinueMessage({
                  threadId,
                  uid,
                  baselineSettledOverride,
                  yieldedRun,
                  yieldMessageId,
                  baselineRunIds,
                  baselineUserMessageIds,
                });
              }),
            ),
          );
        }),
      );
    }).pipe(
      Effect.ensuring(
        Effect.sync(() => {
          if (yieldWaiters.get(threadId) === waiter) {
            yieldWaiters.delete(threadId);
          }
          inFlightSessions.delete(session.providerSessionId);
          inFlightThreads.delete(threadId);
        }),
      ),
    );
  });

  const evaluateSession = Effect.fn("ProviderMemoryRecycleService.evaluateSession")(function* (
    session: ProviderSessionManager.LiveAntigravitySessionInfo,
    limitMb: number,
  ) {
    if (limitMb <= 0) return;
    // Never kill a shared multi-session agy process from per-session memory recycling.
    if (session.isSharedProcess === true) return;
    if (inFlightSessions.has(session.providerSessionId)) return;
    if (session.attachedThreadIds.some((threadId) => inFlightThreads.has(threadId))) return;

    const inspected = yield* inspectSession(session);
    if (inspected === undefined) return;

    const limitBytes = limitMb * BYTES_PER_MIB;
    const nowMs = yield* Clock.currentTimeMillis;

    // Detect if a freshly restarted agy process immediately exceeds the limit on its very first load.
    for (const threadId of session.attachedThreadIds) {
      const history = threadCooldowns.get(threadId);
      if (
        history !== undefined &&
        !history.observedNewPidSinceRecycle &&
        inspected.agyPid !== history.lastRecycledPid
      ) {
        if (inspected.memoryBytes >= limitBytes) {
          const backoffUntil = Math.max(
            history.cooldownUntilMs,
            nowMs + config.immediateOverLimitBackoffMs,
          );
          rememberBoundedMap(
            threadCooldowns,
            threadId,
            {
              ...history,
              cooldownUntilMs: backoffUntil,
              observedNewPidSinceRecycle: true,
            },
            MAX_TRACKED_STATE_ENTRIES,
          );
          yield* Effect.logInfo(
            "Freshly restarted Antigravity harness already exceeds memory limit on load; backing off recycle",
            {
              providerSessionId: session.providerSessionId,
              threadId,
              agyPid: inspected.agyPid,
              memoryMb: Math.round(inspected.memoryBytes / BYTES_PER_MIB),
              limitMb,
              backoffMinutes: Math.round(config.immediateOverLimitBackoffMs / 60_000),
            },
          );
        } else {
          rememberBoundedMap(
            threadCooldowns,
            threadId,
            { ...history, observedNewPidSinceRecycle: true },
            MAX_TRACKED_STATE_ENTRIES,
          );
        }
      }
    }

    if (inspected.memoryBytes < limitBytes) {
      clearDeferredForSession(session.providerSessionId, inspected.agyPid);
      return;
    }

    if (nowMs < (recycledPids.get(inspected.agyPid) ?? 0)) {
      return;
    }
    for (const threadId of session.attachedThreadIds) {
      const history = threadCooldowns.get(threadId);
      if (history !== undefined && nowMs < history.cooldownUntilMs) {
        return;
      }
    }

    // Safety gates FIRST: never touch agy while background work or in-scope child processes exist.
    if (session.hasPendingBackgroundWork || inspected.hasLiveChildProcesses) {
      yield* markDeferred({
        providerSessionId: session.providerSessionId,
        attachedThreadIds: session.attachedThreadIds,
        agyPid: inspected.agyPid,
        memoryBytes: inspected.memoryBytes,
        limitMb,
        hasPendingBackgroundWork: session.hasPendingBackgroundWork,
        hasLiveChildProcesses: inspected.hasLiveChildProcesses,
      });
      return;
    }

    clearDeferredForSession(session.providerSessionId, inspected.agyPid);

    const threadRecords: Array<{
      readonly threadId: ThreadId;
      readonly thread: OrchestrationV2AppThread;
      readonly runs: ReadonlyArray<OrchestrationV2Run>;
      readonly messages: ReadonlyArray<OrchestrationV2ConversationMessage>;
      readonly runtimeRequests: ReadonlyArray<{ readonly status: string }>;
    }> = [];
    for (const threadId of session.attachedThreadIds) {
      const records = yield* orchestrator
        .getThreadRecords(threadId, ["runs", "messages", "runtimeRequests"])
        .pipe(Effect.orElseSucceed(() => undefined));
      if (records === undefined) return;
      if (records.runtimeRequests.some((request) => request.status === "pending")) {
        return;
      }
      threadRecords.push({
        threadId,
        thread: records.thread,
        runs: records.runs,
        messages: records.messages,
        runtimeRequests: records.runtimeRequests,
      });
    }

    const activeThreads = threadRecords.filter((entry) => entry.runs.some(isActiveRun));

    // Path A: Idle thread(s) — release silently and immediately without sending any chat message.
    if (activeThreads.length === 0) {
      inFlightSessions.add(session.providerSessionId);
      for (const threadId of session.attachedThreadIds) inFlightThreads.add(threadId);
      yield* Effect.gen(function* () {
        recordPidCooldown(inspected.agyPid, nowMs);
        const releaseExit = yield* Effect.exit(
          providerSessions.release({
            providerSessionId: session.providerSessionId,
            reason: "memory_recycle",
            detail: RECYCLE_RELEASE_DETAIL,
          }),
        );
        if (Exit.isSuccess(releaseExit)) {
          recordThreadRecycle(session.attachedThreadIds, inspected.agyPid, nowMs);
          yield* Effect.logInfo("Recycled idle Antigravity harness after exceeding memory limit", {
            providerSessionId: session.providerSessionId,
            agyPid: inspected.agyPid,
            memoryMb: Math.round(inspected.memoryBytes / BYTES_PER_MIB),
            limitMb,
            threadIds: session.attachedThreadIds,
          });
        } else if (Cause.hasInterruptsOnly(releaseExit.cause)) {
          return yield* Effect.interrupt;
        } else {
          yield* Effect.logWarning(
            "Failed to release idle Antigravity harness for memory recycle",
            {
              providerSessionId: session.providerSessionId,
              agyPid: inspected.agyPid,
              cause: releaseExit.cause,
            },
          );
        }
      }).pipe(
        Effect.ensuring(
          Effect.sync(() => {
            inFlightSessions.delete(session.providerSessionId);
            for (const threadId of session.attachedThreadIds) inFlightThreads.delete(threadId);
          }),
        ),
      );
      return;
    }

    // Path B: Active single-thread turn (`running`, no pending questions/approvals, no background jobs).
    if (threadRecords.length !== 1 || activeThreads.length !== 1) return;
    const single = activeThreads[0]!;
    if (single.thread.archivedAt !== null || single.thread.deletedAt !== null) return;
    const activeRun = single.runs.findLast(isActiveRun);
    if (activeRun === undefined || activeRun.status !== "running") return;

    inFlightSessions.add(session.providerSessionId);
    inFlightThreads.add(single.threadId);
    yield* FiberSet.run(
      activeTasks,
      runActiveYieldAndRecycle({
        session,
        threadId: single.threadId,
        activeRun,
        initialRecords: single,
        inspected,
        limitMb,
      }).pipe(
        Effect.catchCause((cause) =>
          Cause.hasInterruptsOnly(cause)
            ? Effect.interrupt
            : Effect.logWarning("Active Antigravity memory recycle failed unexpectedly", {
                providerSessionId: session.providerSessionId,
                threadId: single.threadId,
                cause,
              }),
        ),
      ),
    );
  });

  const sweep = Effect.fn("ProviderMemoryRecycleService.sweep")(function* () {
    const limitMb = yield* resolveLimitMb();
    if (limitMb <= 0) return;
    const liveSessions = yield* listLiveAntigravity();
    for (const session of liveSessions) {
      yield* evaluateSession(session, limitMb).pipe(
        Effect.catchCause((cause) =>
          Cause.hasInterruptsOnly(cause)
            ? Effect.interrupt
            : Effect.logWarning("Failed to inspect Antigravity session for memory recycle", {
                providerSessionId: session.providerSessionId,
                cause,
              }),
        ),
      );
    }
  });

  const recheckDeferredSession = Effect.fn("ProviderMemoryRecycleService.recheckDeferredSession")(
    function* (providerSessionId: ProviderSessionId) {
      const limitMb = yield* resolveLimitMb();
      if (limitMb <= 0) return;
      const liveSessions = yield* listLiveAntigravity();
      const target = liveSessions.find(
        (session) => session.providerSessionId === providerSessionId,
      );
      if (target === undefined) {
        clearDeferredForSession(providerSessionId);
        return;
      }
      yield* evaluateSession(target, limitMb);
    },
  );

  // Per-event handler shares the enclosing lifecycle reactor stream's span.
  const handleLifecycleEvent = Effect.fnUntraced(function* (event: OrchestrationV2DomainEvent) {
    const waiter = yieldWaiters.get(event.threadId);
    if (waiter !== undefined) {
      switch (event.type) {
        case "run.updated":
          if (event.payload.id === waiter.targetRunId) {
            if (event.payload.status === "completed") {
              yield* Deferred.succeed(waiter.deferred, { kind: "completed", run: event.payload });
            } else if (
              event.payload.status === "interrupted" ||
              event.payload.status === "cancelled"
            ) {
              yield* Deferred.succeed(waiter.deferred, {
                kind: "interrupted",
                run: event.payload,
              });
            } else if (
              event.payload.status === "failed" ||
              event.payload.status === "rolled_back"
            ) {
              yield* Deferred.succeed(waiter.deferred, { kind: "failed", run: event.payload });
            }
          }
          break;
        case "thread.deleted":
        case "thread.archived":
        case "thread.settled":
          yield* Deferred.succeed(waiter.deferred, { kind: "aborted", reason: event.type });
          break;
        case "runtime-request.updated":
          if (event.payload.status === "pending") {
            yield* Deferred.succeed(waiter.deferred, {
              kind: "aborted",
              reason: "pending_runtime_request",
            });
          }
          break;
        case "run.created":
          if (
            event.payload.id !== waiter.targetRunId &&
            event.payload.userMessageId !== waiter.yieldMessageId &&
            !event.payload.userMessageId.startsWith("memory-recycle:")
          ) {
            const current = yield* orchestrator
              .getThreadRecords(event.threadId, ["messages"])
              .pipe(Effect.orElseSucceed(() => undefined));
            const triggerMessage = current?.messages.find(
              (message) => message.id === event.payload.userMessageId,
            );
            if (
              triggerMessage !== undefined &&
              isHumanOverrideMessage(triggerMessage, waiter.yieldMessageId)
            ) {
              yield* Deferred.succeed(waiter.deferred, {
                kind: "aborted",
                reason: "human_override_queued",
              });
            }
          }
          break;
        default:
          break;
      }
    }

    const deferredSessionId = deferredByThread.get(event.threadId);
    if (
      deferredSessionId !== undefined &&
      (event.type === "run.updated" || event.type === "provider-thread.updated")
    ) {
      yield* FiberSet.run(
        activeTasks,
        recheckDeferredSession(deferredSessionId).pipe(
          Effect.catchCause((cause) =>
            Cause.hasInterruptsOnly(cause)
              ? Effect.interrupt
              : Effect.logWarning("Deferred Antigravity memory recycle recheck failed", {
                  providerSessionId: deferredSessionId,
                  threadId: event.threadId,
                  cause,
                }),
          ),
        ),
      );
    }
  });

  yield* forkParked(
    Stream.runForEach(orchestrator.streamReactorEvents("lifecycle"), handleLifecycleEvent).pipe(
      Effect.catchCause((cause) =>
        Cause.hasInterruptsOnly(cause)
          ? Effect.interrupt
          : Effect.logWarning("ProviderMemoryRecycleService lifecycle stream stopped", { cause }),
      ),
    ),
  );

  yield* forkParked(
    Effect.gen(function* () {
      while (true) {
        yield* Effect.sleep(Duration.millis(config.pollIntervalMs));
        yield* sweep();
      }
    }).pipe(
      Effect.catchCause((cause) =>
        Cause.hasInterruptsOnly(cause)
          ? Effect.interrupt
          : Effect.logWarning("ProviderMemoryRecycleService poll loop stopped", { cause }),
      ),
    ),
  );
});

export const layerWithOptions = (options: ProviderMemoryRecycleServiceOptions = {}) =>
  Layer.effectDiscard(make(options));

export const layer = layerWithOptions();
