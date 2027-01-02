import { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import { describe, expect, it } from "vite-plus/test";

import { sameData } from "./sameData.ts";
import {
  createSyncedSettingReplicationTracker,
  nextMonotonicSettingTimestamp,
  planSyncedSettingReplication,
  resolveAuthoritativeSyncedSetting,
  selectWritableSyncedSettingTargets,
  type SyncedSettingConvergenceOptions,
  type SyncedSettingEnvironmentSnapshot,
  type SyncedSettingReplicationRecord,
} from "./syncedSettingConvergence.ts";

const envLaptop = EnvironmentId.make("env-laptop");
const envPapa = EnvironmentId.make("env-papa");
const envVps = EnvironmentId.make("env-vps");

const stringArrayOptions: SyncedSettingConvergenceOptions<ReadonlyArray<string>> = {
  emptyValue: [],
  hasData: (items) => items.length > 0,
  sameValue: sameData,
};

function makeEnv<T>(
  environmentId: EnvironmentId,
  value: T,
  updatedAt: string | null,
  options?: { readonly generation?: number | null; readonly canWriteSettings?: boolean },
): SyncedSettingEnvironmentSnapshot<T> {
  return {
    environmentId,
    value,
    updatedAt,
    generation: options?.generation === undefined ? 1 : options.generation,
    canWriteSettings: options?.canWriteSettings ?? true,
  };
}

describe("syncedSettingConvergence", () => {
  it("stamps strictly monotonic ISO timestamps even under clock skew or same-ms bursts", () => {
    const t0 = Date.parse("2026-12-23T15:00:00.000Z");
    expect(nextMonotonicSettingTimestamp([null, undefined, ""], t0)).toBe(
      "2026-12-23T15:00:00.000Z",
    );
    // Remote clock 10 minutes ahead still produces a strictly newer timestamp.
    expect(nextMonotonicSettingTimestamp(["2026-12-23T15:10:00.000Z"], t0)).toBe(
      "2026-12-23T15:10:00.001Z",
    );

    const tracker = createSyncedSettingReplicationTracker();
    const first = tracker.stampNextTimestamp([], t0);
    const second = tracker.stampNextTimestamp([], t0);
    const third = tracker.stampNextTimestamp([second], t0);
    expect(first).toBe("2026-12-23T15:00:00.000Z");
    expect(second).toBe("2026-12-23T15:00:00.001Z");
    expect(third).toBe("2026-12-23T15:00:00.002Z");
  });

  it("picks the environment with the newest timestamp over older or untimestamped hosts", () => {
    const resolved = resolveAuthoritativeSyncedSetting(
      [
        makeEnv(envLaptop, ["v1"], "2026-12-23T12:00:00.000Z"),
        makeEnv(envPapa, ["v1", "v2"], "2026-12-23T12:05:00.000Z"),
        makeEnv(envVps, ["legacy"], null),
      ],
      null,
      stringArrayOptions,
    );
    expect(resolved).toEqual({
      value: ["v1", "v2"],
      updatedAt: "2026-12-23T12:05:00.000Z",
      source: envPapa,
    });
  });

  it("prefers non-empty data over empty [] when timestamps are missing (legacy migration)", () => {
    const resolved = resolveAuthoritativeSyncedSetting(
      [makeEnv(envPapa, [], null), makeEnv(envLaptop, ["inbox", "work"], null)],
      null,
      stringArrayOptions,
    );
    expect(resolved).toEqual({
      value: ["inbox", "work"],
      updatedAt: null,
      source: envLaptop,
    });
  });

  it("propagates deletions when a newer timestamp carries [] against older or legacy non-empty views", () => {
    const resolved = resolveAuthoritativeSyncedSetting(
      [
        makeEnv(envLaptop, ["inbox"], "2026-12-23T12:00:00.000Z"),
        makeEnv(envVps, ["inbox"], null),
        makeEnv(envPapa, [], "2026-12-23T12:10:00.000Z"),
      ],
      { value: ["inbox"], updatedAt: "2026-12-23T12:00:00.000Z" },
      stringArrayOptions,
    );
    expect(resolved).toEqual({
      value: [],
      updatedAt: "2026-12-23T12:10:00.000Z",
      source: envPapa,
    });

    const plan = planSyncedSettingReplication({
      environments: [
        makeEnv(envLaptop, ["inbox"], "2026-12-23T12:00:00.000Z"),
        makeEnv(envVps, ["inbox"], null),
        makeEnv(envPapa, [], "2026-12-23T12:10:00.000Z"),
      ],
      local: { value: ["inbox"], updatedAt: "2026-12-23T12:00:00.000Z" },
      options: stringArrayOptions,
      replicatedByEnvironment: new Map(),
    });
    expect(plan.targets.map((target) => target.environmentId)).toEqual([envLaptop, envVps]);
    expect(plan.targets.every((target) => target.value.length === 0)).toBe(true);
    expect(plan.targets.every((target) => target.updatedAt === "2026-12-23T12:10:00.000Z")).toBe(
      true,
    );
  });

  it("prevents stale untimestamped local fallback from resurrecting deleted server data while honoring timestamped offline edits", () => {
    // Untimestamped legacy local cache cannot beat a loaded server (even an empty one).
    const legacyLocalRes = resolveAuthoritativeSyncedSetting(
      [makeEnv(envPapa, [], null)],
      { value: ["stale-local"], updatedAt: null },
      stringArrayOptions,
    );
    expect(legacyLocalRes).toEqual({ value: [], updatedAt: null, source: envPapa });

    // Offline fallback is still returned when zero environments are loaded.
    const offlineOnly = resolveAuthoritativeSyncedSetting(
      [],
      { value: ["offline-view"], updatedAt: null },
      stringArrayOptions,
    );
    expect(offlineOnly).toEqual({
      value: ["offline-view"],
      updatedAt: null,
      source: "local",
    });

    // A timestamped offline edit newer than connected servers wins and replicates on reconnect.
    const plan = planSyncedSettingReplication({
      environments: [makeEnv(envPapa, ["v1"], "2026-12-23T12:00:00.000Z")],
      local: { value: ["v1", "offline-v2"], updatedAt: "2026-12-23T12:05:00.000Z" },
      options: stringArrayOptions,
      replicatedByEnvironment: new Map(),
    });
    expect(plan.authoritative).toEqual({
      value: ["v1", "offline-v2"],
      updatedAt: "2026-12-23T12:05:00.000Z",
      source: "local",
    });
    expect(plan.targets).toHaveLength(1);
    expect(plan.targets[0]?.environmentId).toBe(envPapa);
    expect(plan.targets[0]?.value).toEqual(["v1", "offline-v2"]);
  });

  it("deduplicates replication per (environmentId, generation, revisionKey) and retries after reconnect", () => {
    const tracker = createSyncedSettingReplicationTracker();
    const envs = [
      makeEnv(envLaptop, ["inbox"], "2026-12-23T13:00:00.000Z", { generation: 1 }),
      // Simulates an older server that drops updatedAt or an in-flight RPC that hasn't echoed yet.
      makeEnv(envPapa, [], null, { generation: 1 }),
    ];

    const first = tracker.claimReplication({
      environments: envs,
      local: null,
      options: stringArrayOptions,
    });
    expect(first.targets.map((target) => target.environmentId)).toEqual([envPapa]);

    // Repeating with unchanged state must not spam RPCs.
    const second = tracker.claimReplication({
      environments: [
        makeEnv(envLaptop, ["inbox"], "2026-12-23T13:00:00.000Z", { generation: 1 }),
        makeEnv(envPapa, ["inbox"], null, { generation: 1 }),
      ],
      local: null,
      options: stringArrayOptions,
    });
    expect(second.targets).toEqual([]);

    // Reconnecting bumps generation, so convergence retries cleanly.
    const afterReconnect = tracker.claimReplication({
      environments: [
        makeEnv(envLaptop, ["inbox"], "2026-12-23T13:00:00.000Z", { generation: 1 }),
        makeEnv(envPapa, ["inbox"], null, { generation: 2 }),
      ],
      local: null,
      options: stringArrayOptions,
    });
    expect(afterReconnect.targets.map((target) => target.environmentId)).toEqual([envPapa]);
  });

  it("migrates legacy untimestamped views once without looping while RPCs are in flight or against older servers", () => {
    const tracker = createSyncedSettingReplicationTracker();
    const nowMs = Date.parse("2026-12-23T14:00:00.000Z");
    const legacyEnvs = [
      makeEnv(envLaptop, ["inbox"], null, { generation: 1 }),
      makeEnv(envPapa, [], null, { generation: 1 }),
    ];

    const migration = tracker.claimReplication({
      environments: legacyEnvs,
      local: null,
      options: stringArrayOptions,
      nowMs,
    });
    expect(migration.targetUpdatedAt).toBe("2026-12-23T14:00:00.000Z");
    expect(migration.targets.map((target) => target.environmentId)).toEqual([envLaptop, envPapa]);

    // While both RPCs are still in-flight (neither echoed yet), a second check emits zero RPCs.
    const whileInFlight = tracker.claimReplication({
      environments: legacyEnvs,
      local: null,
      options: stringArrayOptions,
      nowMs: nowMs + 50,
    });
    expect(whileInFlight.targets).toEqual([]);

    // Even if laptop saves the timestamp and an older papa drops it, zero loop occurs.
    const afterPartialEcho = tracker.claimReplication({
      environments: [
        makeEnv(envLaptop, ["inbox"], "2026-12-23T14:00:00.000Z", { generation: 1 }),
        makeEnv(envPapa, ["inbox"], null, { generation: 1 }),
      ],
      local: null,
      options: stringArrayOptions,
      nowMs: nowMs + 100,
    });
    expect(afterPartialEcho.targets).toEqual([]);
  });

  it("skips disconnected and read-only environments for both fan-out and convergence", () => {
    const envs = [
      makeEnv(envLaptop, ["inbox"], "2026-12-23T12:00:00.000Z", {
        generation: 1,
        canWriteSettings: true,
      }),
      makeEnv(envPapa, [], null, { generation: 1, canWriteSettings: false }),
      makeEnv(envVps, [], null, { generation: null, canWriteSettings: true }),
    ];

    expect(selectWritableSyncedSettingTargets(envs)).toEqual([
      { environmentId: envLaptop, generation: 1 },
    ]);

    const plan = planSyncedSettingReplication({
      environments: envs,
      local: null,
      options: stringArrayOptions,
      replicatedByEnvironment: new Map<EnvironmentId, SyncedSettingReplicationRecord>(),
    });
    expect(plan.targets).toEqual([]);
  });

  it("ignores stale disconnected untimestamped caches as convergence sources", () => {
    const plan = planSyncedSettingReplication({
      environments: [
        makeEnv(envLaptop, ["stale-offline-view"], null, { generation: null }),
        makeEnv(envPapa, [], null, { generation: 1 }),
      ],
      local: null,
      options: stringArrayOptions,
      replicatedByEnvironment: new Map(),
    });
    expect(plan.authoritative.source).toBe(envPapa);
    expect(plan.targets).toEqual([]);
  });

  it("composes cleanly for other revisioned collections such as workspaces", () => {
    interface Workspace {
      readonly id: string;
      readonly name: string;
      readonly viewIds: ReadonlyArray<string>;
    }
    const workspaceOptions: SyncedSettingConvergenceOptions<ReadonlyArray<Workspace>> = {
      emptyValue: [],
      hasData: (workspaces) => workspaces.length > 0,
      sameValue: sameData,
    };
    const tracker = createSyncedSettingReplicationTracker();
    const workspaces: ReadonlyArray<Workspace> = [
      { id: "ws-main", name: "Main", viewIds: ["view-inbox"] },
    ];
    const plan = tracker.claimReplication({
      environments: [
        makeEnv(envLaptop, workspaces, "2026-12-23T16:00:00.000Z"),
        makeEnv(envPapa, [], null),
      ],
      local: null,
      options: workspaceOptions,
    });
    expect(plan.authoritative.value).toEqual(workspaces);
    expect(plan.targets).toEqual([
      {
        environmentId: envPapa,
        generation: 1,
        value: workspaces,
        updatedAt: "2026-12-23T16:00:00.000Z",
        revisionKey: "2026-12-23T16:00:00.000Z",
      },
    ]);
  });
});
