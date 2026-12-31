import { describe, expect, it } from "vite-plus/test";
import * as Schema from "effect/Schema";

import {
  DEFAULT_BUSY_FORK_MAX_AGE_MS,
  DEFAULT_BUSY_FORK_MAX_NEW_TOKENS,
  DEFAULT_BUSY_FORK_POLICY,
} from "./forkCacheMonitor.ts";
import { DEFAULT_READ_ALOUD_SETTINGS } from "./readAloud.ts";
import {
  DEFAULT_EMERGENCY_ACK_TIMEOUT_SECS,
  DEFAULT_EMERGENCY_GPU_SWITCH_SOCKET_PATH,
  EmergencyTriggerInput,
} from "./emergency.ts";
import { type CommandId, ProjectId } from "./baseSchemas.ts";
import {
  ProviderDriverKind,
  ProviderInstanceEnvironment,
  ProviderInstanceId,
} from "./providerInstance.ts";
import {
  clampAntigravityMemoryRecycleLimitMb,
  ClientSettingsSchema,
  ClaudeSettings,
  DEFAULT_ANTIGRAVITY_MEMORY_RECYCLE_LIMIT_MB,
  DEFAULT_EMERGENCY_SETTINGS,
  DEFAULT_SERVER_SETTINGS,
  decodeSparseServerSettings,
  encodeSparseServerSettings,
  requiredScopesForProjectMutation,
  resolveIdleCompaction,
  resolveProjectProviderInstanceEnabled,
  resolveProviderInstanceEnabled,
  resolveReportedProviderEnabled,
  ServerSettings,
  ServerSettingsPatch,
  withIdleCompaction,
} from "./settings.ts";

const decodeClientSettings = Schema.decodeUnknownSync(ClientSettingsSchema);
const encodeClientSettings = Schema.encodeSync(ClientSettingsSchema);
const decodeServerSettings = Schema.decodeUnknownSync(ServerSettings);
const decodeServerSettingsTyped = Schema.decodeSync(ServerSettings);
const decodeServerSettingsPatchTyped = Schema.decodeSync(ServerSettingsPatch);
const encodeProviderInstanceEnvironment = Schema.encodeSync(ProviderInstanceEnvironment);
const decodeProviderInstanceEnvironment = Schema.decodeSync(ProviderInstanceEnvironment);
// The environment variable shape builds released before secret references decode.
const decodeStringOnlyEnvironment = Schema.decodeUnknownSync(
  Schema.Array(
    Schema.Struct({ name: Schema.String, value: Schema.String, sensitive: Schema.Boolean }),
  ),
);
const decodeServerSettingsPatch = Schema.decodeUnknownSync(ServerSettingsPatch);
const encodeServerSettings = Schema.encodeSync(ServerSettings);
const encodeServerSettingsPatch = Schema.encodeSync(ServerSettingsPatch);
const decodeClaudeSettings = Schema.decodeUnknownSync(ClaudeSettings);

describe("storage cleanup settings", () => {
  it("keeps cleanup disabled for existing installations", () => {
    expect(decodeServerSettings({}).worktreeCleanup).toBeNull();
    expect(decodeServerSettings({}).storageCleanup).toEqual({
      worktreeAfterDays: null,
      worktreeSettledAfterDays: null,
      worktreeOnMerge: false,
      worktreeOnDelete: false,
      worktreeUnchanged: false,
      worktreeKeepWhen: "uncommitted-changes",
      browserArtifactsAfterDays: null,
      logsAfterDays: null,
    });
  });

  it("decodes older custom rules with the default local-file policy", () => {
    const settings = decodeServerSettings({
      worktreeCleanup: {
        mode: "custom",
        rules: {
          worktreeAfterDays: 8,
          worktreeOnMerge: false,
          worktreeOnDelete: false,
          worktreeUnchanged: false,
        },
      },
    });
    expect(settings.worktreeCleanup).toMatchObject({
      rules: { worktreeKeepWhen: "uncommitted-changes" },
    });
    expect(
      decodeServerSettingsPatch({ storageCleanup: { worktreeKeepWhen: "tracked-changes" } }),
    ).toEqual({ storageCleanup: { worktreeKeepWhen: "tracked-changes" } });
    expect(() =>
      decodeServerSettingsPatch({ storageCleanup: { worktreeKeepWhen: "unknown" } }),
    ).toThrow();
  });
});

describe("ServerSettings secret providers", () => {
  it("stores a provider environment secret reference in a layout older builds still decode", () => {
    const providerInstances = (secret: unknown) => ({
      codex: {
        driver: "codex",
        environment: [
          { name: "OPENAI_API_KEY", sensitive: true, value: "", secret },
          { name: "BASE_URL", value: "https://example.test" },
        ],
      },
    });
    const secret = { provider: "personal", reference: "op://Private/OpenAI/credential" };
    const environment = decodeServerSettings({ providerInstances: providerInstances(secret) })
      .providerInstances[ProviderInstanceId.make("codex")]?.environment;
    expect(environment).toEqual([
      { name: "OPENAI_API_KEY", value: secret, sensitive: true },
      { name: "BASE_URL", value: "https://example.test", sensitive: false },
    ]);

    const encoded = encodeProviderInstanceEnvironment(environment ?? []);
    expect(encoded).toEqual([
      { name: "OPENAI_API_KEY", value: "", sensitive: true, secret },
      { name: "BASE_URL", value: "https://example.test", sensitive: false },
    ]);
    expect(decodeProviderInstanceEnvironment(encoded)).toEqual(environment);
    expect(decodeStringOnlyEnvironment(encoded)).toEqual([
      { name: "OPENAI_API_KEY", value: "", sensitive: true },
      { name: "BASE_URL", value: "https://example.test", sensitive: false },
    ]);

    for (const invalid of [
      { provider: "My Vault", reference: "op://a/b/c" },
      { provider: "personal", reference: " " },
      { provider: "personal", reference: "op://Private/OpenAI\n/credential" },
      { provider: "personal", reference: "x".repeat(1025) },
    ]) {
      expect(() =>
        decodeServerSettings({ providerInstances: providerInstances(invalid) }),
      ).toThrow();
    }
  });
});

describe("custom model settings", () => {
  const capabilities = {
    optionDescriptors: [
      {
        id: "effort",
        label: "Reasoning",
        type: "select",
        options: [{ id: "high", label: "High", isDefault: true }],
      },
    ],
  };

  it("accepts legacy bare slugs alongside full entries", () => {
    const decoded = decodeClaudeSettings({
      customModels: ["bare-slug", { slug: "named", name: "Named", capabilities }],
    });
    expect(decoded.customModels).toEqual([
      "bare-slug",
      { slug: "named", name: "Named", capabilities },
    ]);
  });
});

describe("resolveIdleCompaction", () => {
  it("lets a Claude instance override the global default", () => {
    const settings = decodeServerSettings({
      idleCompaction: "off",
      providerInstances: {
        claude_work: { driver: "claudeAgent", config: { idleCompaction: "onReturn" } },
        claude_personal: { driver: "claudeAgent" },
      },
    });
    expect(resolveIdleCompaction(settings, ProviderInstanceId.make("claude_work"))).toBe(
      "onReturn",
    );
    expect(resolveIdleCompaction(settings, ProviderInstanceId.make("claude_personal"))).toBe("off");
    expect(resolveIdleCompaction(settings, ProviderInstanceId.make("claudeAgent"))).toBe("off");
  });

  it("keeps the legacy switch a boolean, as shipped clients decode it", () => {
    const encode = Schema.encodeSync(Schema.toCodecJson(ServerSettings));
    for (const mode of ["onReturn", "beforeCacheExpires", "off"] as const) {
      const encoded = encode(withIdleCompaction(DEFAULT_SERVER_SETTINGS, mode)) as {
        readonly compactIdleThreads: unknown;
        readonly idleCompaction: unknown;
      };
      expect(encoded.compactIdleThreads).toBe(mode === "beforeCacheExpires");
      expect(encoded.idleCompaction).toBe(mode);
    }
  });
});

describe("ClientSettings quit confirmation", () => {
  it.each([
    [true, "hold"],
    [false, "direct"],
  ] as const)("migrates the legacy %s value to %s", (legacyValue, mode) => {
    const settings = decodeClientSettings({ confirmQuit: legacyValue });

    expect(settings.confirmQuit).toBe(mode);
    expect(encodeClientSettings(settings).confirmQuit).toBe(mode);
  });
});

describe("provider enabled defaults", () => {
  it("resolves instance enabled state with explicit false winning", () => {
    const cursor = ProviderDriverKind.make("cursor");
    const codex = ProviderDriverKind.make("codex");
    expect(resolveProviderInstanceEnabled({ driver: cursor, config: {} })).toBe(false);
    expect(resolveProviderInstanceEnabled({ driver: codex, config: {} })).toBe(true);
    expect(
      resolveProviderInstanceEnabled({ driver: ProviderDriverKind.make("ollama"), config: {} }),
    ).toBe(true);
    expect(resolveProviderInstanceEnabled({ driver: cursor, enabled: true, config: {} })).toBe(
      true,
    );
    expect(resolveProviderInstanceEnabled({ driver: codex, enabled: false, config: {} })).toBe(
      false,
    );
    expect(resolveProviderInstanceEnabled({ driver: cursor, config: { enabled: true } })).toBe(
      true,
    );
    expect(
      resolveProviderInstanceEnabled({ driver: cursor, enabled: true, config: { enabled: false } }),
    ).toBe(false);
    expect(
      resolveProviderInstanceEnabled({ driver: codex, enabled: false, config: { enabled: true } }),
    ).toBe(false);
  });
});

describe("ServerSettings.sourceControlWritingStyle", () => {
  it.each([
    { legacy: "", mode: "repo_conventions", customInstructions: "" },
    {
      legacy: "  Prefer concise wording.\nKeep issue references.  ",
      mode: "custom",
      customInstructions: "Prefer concise wording.\nKeep issue references.",
    },
  ])("normalizes legacy writing style $legacy in snapshots only", ({ legacy, ...expected }) => {
    const style = { ...expected, followChangeRequestTemplates: true };
    for (const [input, normalized] of [
      [{ sourceControlWritingStyle: legacy }, { sourceControlWritingStyle: style }],
      [
        { projectSettingsOverrides: { project: { sourceControlWritingStyle: legacy } } },
        { projectSettingsOverrides: { project: { sourceControlWritingStyle: style } } },
      ],
    ] as const) {
      const settings = decodeServerSettings(input);
      expect(settings).toMatchObject(normalized);
      expect(encodeServerSettings(settings)).toMatchObject(normalized);
      expect(() => decodeServerSettingsPatch(input)).toThrow();
    }
  });
});

const decodeDeviceHostSettings = Schema.decodeSync(ServerSettings);

it("validates remote device hosts and rejects ambiguous host ids", () => {
  const host = { id: "mini", label: "Mac mini", target: "user@mini", port: 2222 };
  // Hosts saved before Expo hosts existed have no `kind`; they are SSH hosts.
  expect(decodeDeviceHostSettings({ deviceHosts: [host] }).deviceHosts).toEqual([
    { kind: "ssh", ...host },
  ]);
  expect(() => decodeDeviceHostSettings({ deviceHosts: [host, host] })).toThrow();
  expect(() => decodeDeviceHostSettings({ deviceHosts: [{ ...host, id: "local" }] })).toThrow();
  expect(() =>
    decodeDeviceHostSettings({ deviceHosts: [{ ...host, target: "-oProxyCommand=bad" }] }),
  ).toThrow();
  expect(() => decodeDeviceHostSettings({ deviceHosts: [{ ...host, port: 0 }] })).toThrow();
});

describe("ServerSettings project overrides across versions", () => {
  it("sends back an override key from a newer server when an older client edits the entry", () => {
    const projectId = ProjectId.make("project-a");
    // As an older client reads a newer server's settings, with one key it does not know.
    const entry = decodeServerSettings({
      projectSettingsOverrides: {
        [projectId]: { defaultAutoPull: true, addedByNewerServer: { mode: "kept" } },
      },
    }).projectSettingsOverrides[projectId];

    const sent = encodeServerSettingsPatch({
      projectSettingsOverrides: { [projectId]: { ...entry, defaultAutoPull: false } },
    });

    expect(decodeServerSettingsPatch(sent).projectSettingsOverrides?.[projectId]).toEqual({
      defaultAutoPull: false,
      addedByNewerServer: { mode: "kept" },
    });
  });
});

describe("resolveReportedProviderEnabled", () => {
  const instanceId = ProviderInstanceId.make("grok");
  const projectId = ProjectId.make("project-a");
  const grok = { driver: ProviderDriverKind.make("grok"), enabled: true };
  const settings: ServerSettings = {
    ...DEFAULT_SERVER_SETTINGS,
    providerInstances: { [instanceId]: grok },
  };
  // Older servers omit `availability`.
  const live = {
    instanceId,
    driver: "grok",
    enabled: true,
    installed: true,
    auth: { status: "authenticated" },
  };

  it("keeps a legacy Grok an older server still runs selectable", () => {
    expect(resolveReportedProviderEnabled(settings, null, live)).toBe(true);
    expect(
      resolveReportedProviderEnabled(settings, null, { ...live, auth: { status: "unknown" } }),
    ).toBe(true);
    expect(
      resolveReportedProviderEnabled(settings, null, {
        ...live,
        auth: { status: "unauthenticated" },
      }),
    ).toBe(false);
    expect(
      resolveReportedProviderEnabled(settings, null, {
        ...live,
        installed: false,
        availability: "unavailable",
      }),
    ).toBe(false);
  });

  it("still honors every off switch for a live legacy Grok", () => {
    const off = (instance: ServerSettings["providerInstances"][ProviderInstanceId]) =>
      resolveReportedProviderEnabled(
        { ...settings, providerInstances: { [instanceId]: instance } },
        null,
        live,
      );
    expect(off({ ...grok, enabled: false })).toBe(false);
    expect(off({ driver: grok.driver, config: { enabled: false } })).toBe(false);
    expect(
      resolveReportedProviderEnabled(
        {
          ...settings,
          projectSettingsOverrides: {
            [projectId]: { providerInstances: { [instanceId]: { enabled: false } } },
          },
        },
        projectId,
        live,
      ),
    ).toBe(false);
  });
});

describe("resolveProjectProviderInstanceEnabled", () => {
  const projectId = "project-a" as ProjectId;
  const instanceId = ProviderInstanceId.make("codex_work");

  it("lets a project disable an instance the machine enabled", () => {
    const settings: ServerSettings = {
      ...DEFAULT_SERVER_SETTINGS,
      providerInstances: {
        [instanceId]: { driver: ProviderDriverKind.make("codex"), enabled: true },
      },
      projectSettingsOverrides: {
        [projectId]: { providerInstances: { [instanceId]: { enabled: false } } },
      },
    };
    expect(resolveProjectProviderInstanceEnabled(settings, projectId, instanceId)).toBe(false);
  });
});

describe("requiredScopesForProjectMutation", () => {
  it("adds the settings scope only when a mutation carries scripts", () => {
    const projectId = "project-1" as ProjectId;
    const commandId = "command-1" as CommandId;
    expect(
      requiredScopesForProjectMutation({ type: "project.update", commandId, projectId }),
    ).toEqual(["orchestration:operate"]);
    expect(
      requiredScopesForProjectMutation({
        type: "project.update",
        commandId,
        projectId,
        scripts: [],
      }),
    ).toEqual(["orchestration:operate", "settings:write"]);
  });
});

describe("server model preferences", () => {
  it("distinguishes unmigrated lists from deliberately cleared lists", () => {
    expect(decodeServerSettings({})).toMatchObject({
      favorites: null,
      providerModelPreferences: null,
    });
    const input = { favorites: [], providerModelPreferences: {} };
    expect(encodeServerSettings(decodeServerSettings(input))).toMatchObject(input);
    expect(decodeServerSettingsPatch(input)).toEqual(input);
  });
});

it.each(["chatgpt", "openai"])(
  "disables retired %s read aloud without resetting other preferences",
  (provider) => {
    const settings = decodeClientSettings({
      speechCorrectionWord: "correct",
      readAloud: {
        ...DEFAULT_READ_ALOUD_SETTINGS,
        provider,
        speed: 1.25,
        backgroundPlayback: false,
      },
    });
    expect(settings.readAloud).toEqual({
      ...DEFAULT_READ_ALOUD_SETTINGS,
      provider: "off",
      speed: 1.25,
      backgroundPlayback: false,
    });
    expect(settings.speechCorrectionWord).toBe("correct");
  },
);

describe("ServerSettings forkScheduledReminders", () => {
  it("defaults forkScheduledReminders to true and decodes patches", () => {
    const decoded = decodeServerSettingsTyped({});
    expect(decoded.forkScheduledReminders).toBe(true);
    const patch = decodeServerSettingsPatchTyped({
      forkScheduledReminders: false,
    });
    expect(patch).toEqual({ forkScheduledReminders: false });
  });
});

describe("ServerSettings mailboxHarnessConfigs", () => {
  it("defaults mailboxHarnessConfigs to empty and decodes patches", () => {
    const decoded = decodeServerSettingsTyped({});
    expect(decoded.mailboxHarnessConfigs).toEqual({});
    const patch = decodeServerSettingsPatchTyped({
      mailboxHarnessConfigs: {
        claudeAgent: {
          model: "claude-opus-4-7",
          fallbacks: [
            {
              providerInstanceId: "codex",
              model: "gpt-5.4",
            },
          ],
        },
      },
    });
    expect(patch).toEqual({
      mailboxHarnessConfigs: {
        claudeAgent: {
          model: "claude-opus-4-7",
          fallbacks: [
            {
              providerInstanceId: "codex",
              model: "gpt-5.4",
            },
          ],
        },
      },
    });
  });
});

describe("ServerSettings busyForkPolicy", () => {
  it("decodes busyForkPolicy defaults, validates patches, and round-trips sparse nested diffs", () => {
    const decoded = decodeServerSettings({});
    expect(decoded.busyForkPolicy).toEqual(DEFAULT_BUSY_FORK_POLICY);
    expect(decoded.busyForkPolicy).toEqual({
      defaultStrategy: "auto",
      maxNewTokensForDirectFork: DEFAULT_BUSY_FORK_MAX_NEW_TOKENS,
      maxActiveTurnAgeMsForDirectFork: DEFAULT_BUSY_FORK_MAX_AGE_MS,
    });
    expect(decoded.busyForkPolicy.maxNewTokensForDirectFork).toBe(4_000);
    expect(decoded.busyForkPolicy.maxActiveTurnAgeMsForDirectFork).toBe(20 * 60 * 1000);

    const partialDecoded = decodeServerSettings({
      busyForkPolicy: { defaultStrategy: "yield_current_turn" },
    });
    expect(partialDecoded.busyForkPolicy).toEqual({
      defaultStrategy: "yield_current_turn",
      maxNewTokensForDirectFork: 4_000,
      maxActiveTurnAgeMsForDirectFork: 20 * 60 * 1000,
    });

    const patch = decodeServerSettingsPatch({
      busyForkPolicy: {
        defaultStrategy: "last_completed_turn",
        maxNewTokensForDirectFork: 8_000,
      },
    });
    expect(patch).toEqual({
      busyForkPolicy: {
        defaultStrategy: "last_completed_turn",
        maxNewTokensForDirectFork: 8_000,
      },
    });

    const sparse = encodeSparseServerSettings({
      ...DEFAULT_SERVER_SETTINGS,
      busyForkPolicy: {
        ...DEFAULT_SERVER_SETTINGS.busyForkPolicy,
        maxNewTokensForDirectFork: 12_000,
      },
    });
    expect(sparse).toEqual({
      busyForkPolicy: { maxNewTokensForDirectFork: 12_000 },
    });
    expect(decodeSparseServerSettings(sparse).busyForkPolicy).toEqual({
      defaultStrategy: "auto",
      maxNewTokensForDirectFork: 12_000,
      maxActiveTurnAgeMsForDirectFork: 20 * 60 * 1000,
    });

    expect(() =>
      decodeServerSettingsPatch({ busyForkPolicy: { defaultStrategy: "invalid" } }),
    ).toThrow();
    expect(() =>
      decodeServerSettingsPatch({ busyForkPolicy: { maxNewTokensForDirectFork: -1 } }),
    ).toThrow();
  });
});

describe("ServerSettings turnCompletionVerifier", () => {
  it("defaults turnCompletionVerifier safely", () => {
    const decoded = decodeServerSettingsTyped({});
    expect(decoded.turnCompletionVerifier).toEqual({
      enabled: false,
      maxFollowUps: 2,
      maxContinuationsPerUserTurn: 5,
    });
  });

  it("decodes partial patches for turnCompletionVerifier", () => {
    const patch = decodeServerSettingsPatchTyped({
      turnCompletionVerifier: { enabled: true, maxFollowUps: 3 },
    });
    expect(patch).toEqual({
      turnCompletionVerifier: { enabled: true, maxFollowUps: 3 },
    });
  });
});

describe("antigravityMemoryRecycleLimitMb setting", () => {
  it("defaults to 1536 MB, allows 0 to disable, validates non-negative ints, and round-trips sparsely", () => {
    expect(DEFAULT_ANTIGRAVITY_MEMORY_RECYCLE_LIMIT_MB).toBe(1536);
    expect(decodeServerSettings({}).antigravityMemoryRecycleLimitMb).toBe(1536);
    expect(
      decodeServerSettings({ antigravityMemoryRecycleLimitMb: 0 }).antigravityMemoryRecycleLimitMb,
    ).toBe(0);
    expect(decodeServerSettingsPatch({ antigravityMemoryRecycleLimitMb: 2048 })).toEqual({
      antigravityMemoryRecycleLimitMb: 2048,
    });
    expect(() => decodeServerSettingsPatch({ antigravityMemoryRecycleLimitMb: -1 })).toThrow();
    expect(() => decodeServerSettingsPatch({ antigravityMemoryRecycleLimitMb: 12.5 })).toThrow();

    const sparse = encodeSparseServerSettings({
      ...DEFAULT_SERVER_SETTINGS,
      antigravityMemoryRecycleLimitMb: 2048,
    });
    expect(sparse).toEqual({ antigravityMemoryRecycleLimitMb: 2048 });
    expect(decodeSparseServerSettings(sparse).antigravityMemoryRecycleLimitMb).toBe(2048);
    expect(encodeSparseServerSettings(DEFAULT_SERVER_SETTINGS)).toEqual({});

    expect(clampAntigravityMemoryRecycleLimitMb(-50)).toBe(0);
    expect(clampAntigravityMemoryRecycleLimitMb(1024.4)).toBe(1024);
    expect(clampAntigravityMemoryRecycleLimitMb(Number.NaN)).toBe(1536);
  });
});

describe("ServerSettings emergency", () => {
  it("decodes defaults, partial settings, worker entries, sparse diffs, and validates bounds", () => {
    const decoded = decodeServerSettings({});
    expect(decoded.emergency).toEqual(DEFAULT_EMERGENCY_SETTINGS);
    expect(decoded.emergency).toEqual({
      workers: [],
      gpuSwitchSocketPath: DEFAULT_EMERGENCY_GPU_SWITCH_SOCKET_PATH,
      defaultAckTimeoutSecs: DEFAULT_EMERGENCY_ACK_TIMEOUT_SECS,
    });

    const partialDecoded = decodeServerSettings({
      emergency: {
        defaultAckTimeoutSecs: 120,
        workers: [
          {
            id: "worker-1",
            modelSelection: { instanceId: "codex", model: "gpt-5.4" },
          },
          {
            id: "local-ninfer",
            modelSelection: { instanceId: "opencode", model: "local-qwen" },
            localNinferFallback: true,
          },
        ],
      },
    });
    expect(partialDecoded.emergency).toEqual({
      gpuSwitchSocketPath: "/run/gpu-switch/host.sock",
      defaultAckTimeoutSecs: 120,
      workers: [
        {
          id: "worker-1",
          modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" },
          enabled: true,
        },
        {
          id: "local-ninfer",
          modelSelection: { instanceId: ProviderInstanceId.make("opencode"), model: "local-qwen" },
          enabled: true,
          localNinferFallback: true,
        },
      ],
    });

    const patch = decodeServerSettingsPatch({
      emergency: {
        gpuSwitchSocketPath: "/tmp/custom-gpu-switch.sock",
        defaultAckTimeoutSecs: 45,
      },
    });
    expect(patch).toEqual({
      emergency: {
        gpuSwitchSocketPath: "/tmp/custom-gpu-switch.sock",
        defaultAckTimeoutSecs: 45,
      },
    });

    const sparse = encodeSparseServerSettings({
      ...DEFAULT_SERVER_SETTINGS,
      emergency: {
        ...DEFAULT_SERVER_SETTINGS.emergency,
        defaultAckTimeoutSecs: 180,
      },
    });
    expect(sparse).toEqual({ emergency: { defaultAckTimeoutSecs: 180 } });
    expect(decodeSparseServerSettings(sparse).emergency).toEqual({
      workers: [],
      gpuSwitchSocketPath: "/run/gpu-switch/host.sock",
      defaultAckTimeoutSecs: 180,
    });

    expect(() => decodeServerSettingsPatch({ emergency: { defaultAckTimeoutSecs: 14 } })).toThrow();
    expect(() =>
      decodeServerSettingsPatch({ emergency: { defaultAckTimeoutSecs: 601 } }),
    ).toThrow();

    const decodeTrigger = Schema.decodeUnknownSync(EmergencyTriggerInput);
    expect(
      decodeTrigger({
        emergencyId: "emg-1",
        source: "gpu-switch",
        reason: "job_watchdog_escalation",
        message: "Stop GPU job immediately.",
        ackTimeoutSecs: 90,
        metadata: { jobId: "42" },
      }),
    ).toMatchObject({ emergencyId: "emg-1", ackTimeoutSecs: 90 });
    expect(() =>
      decodeTrigger({
        emergencyId: "emg-1",
        source: "gpu-switch",
        reason: "too_many_meta",
        message: "msg",
        metadata: Object.fromEntries(Array.from({ length: 33 }, (_, i) => [`k${i}`, "v"])),
      }),
    ).toThrow();
    expect(() =>
      decodeTrigger({
        emergencyId: "emg-1",
        source: "gpu-switch",
        reason: "value_too_long",
        message: "msg",
        metadata: { k: "x".repeat(2_049) },
      }),
    ).toThrow();
  });
});
