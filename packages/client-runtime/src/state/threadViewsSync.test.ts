import { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import type { ServerConfig } from "@t3tools/contracts/server";
import { DEFAULT_SERVER_SETTINGS } from "@t3tools/contracts/settings";
import type { MailboxQueueDeferral, ThreadView } from "@t3tools/contracts/threadViews";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as Atom from "effect/reactivity/Atom";
import * as AtomRegistry from "effect/reactivity/AtomRegistry";
import { describe, expect, it } from "vite-plus/test";

import {
  createThreadViewsSyncController,
  createThreadViewsSyncEnvironmentsAtom,
  EMPTY_THREAD_VIEWS_LOCAL_FALLBACK,
  resolveConvergedThreadViewsState,
  type ThreadViewsSyncEnvironment,
} from "./threadViewsSync.ts";

const envLaptop = EnvironmentId.make("env-laptop");
const envPapa = EnvironmentId.make("env-papa");
const envReadOnly = EnvironmentId.make("env-readonly");

const inboxView: ThreadView = {
  id: "view-inbox",
  name: "Inbox",
  mode: "mailbox",
  projectKeys: [],
  hiddenThreadKeys: [],
  workingVisibility: "shelf",
  pinnedBehavior: "follow-working",
  pinMode: "separate",
  pinnedThreadKeys: [],
  unpinnedThreadKeys: [],
  groupMode: "separate",
  threadGroups: [],
  ungroupedThreadKeys: [],
  mailboxSnoozes: [],
};

const deferralOne: MailboxQueueDeferral = {
  threadKey: "env-papa:t-1",
  deferredAt: "2026-12-23T10:00:00.000Z",
  runCompletedAt: null,
  requeuedWhileWorking: false,
  anchorMessageId: null,
  anchorMessageSnippet: null,
};

function makeSyncEnv(
  environmentId: EnvironmentId,
  overrides: Partial<ThreadViewsSyncEnvironment> = {},
): ThreadViewsSyncEnvironment {
  return {
    environmentId,
    generation: 1,
    canWriteSettings: true,
    threadViews: [],
    threadViewsUpdatedAt: null,
    mailboxQueueDeferrals: [],
    mailboxQueueDeferralsUpdatedAt: null,
    ...overrides,
  };
}

describe("threadViewsSync", () => {
  it("fans out mutations with monotonic timestamps to all connected writable environments and deduplicates immediate convergence", () => {
    const controller = createThreadViewsSyncController();
    const environments = [
      makeSyncEnv(envLaptop),
      makeSyncEnv(envPapa),
      makeSyncEnv(envReadOnly, { canWriteSettings: false }),
    ];

    const mutation = controller.planMutation({
      environments,
      local: EMPTY_THREAD_VIEWS_LOCAL_FALLBACK,
      threadViews: [inboxView],
      nowMs: Date.parse("2026-12-23T15:00:00.000Z"),
    });

    expect(mutation.threadViewsUpdatedAt).toBe("2026-12-23T15:00:00.000Z");
    expect(mutation.nextLocal.threadViews).toEqual([inboxView]);
    expect(mutation.nextLocal.threadViewsUpdatedAt).toBe("2026-12-23T15:00:00.000Z");
    expect(mutation.writes).toEqual([
      {
        environmentId: envLaptop,
        patch: {
          threadViews: [inboxView],
          threadViewsUpdatedAt: "2026-12-23T15:00:00.000Z",
        },
      },
      {
        environmentId: envPapa,
        patch: {
          threadViews: [inboxView],
          threadViewsUpdatedAt: "2026-12-23T15:00:00.000Z",
        },
      },
    ]);

    // When fast local laptop echoes before slower remote papa finishes, convergence must not resend to papa.
    const convergence = controller.planConvergence({
      environments: [
        makeSyncEnv(envLaptop, {
          threadViews: [inboxView],
          threadViewsUpdatedAt: "2026-12-23T15:00:00.000Z",
        }),
        makeSyncEnv(envPapa),
        makeSyncEnv(envReadOnly, { canWriteSettings: false }),
      ],
      local: mutation.nextLocal,
    });
    expect(convergence.writes).toEqual([]);
  });

  it("merges threadViews and mailboxQueueDeferrals replication into a single patch per lagging environment", () => {
    const controller = createThreadViewsSyncController();
    const convergence = controller.planConvergence({
      environments: [
        makeSyncEnv(envLaptop, {
          threadViews: [inboxView],
          threadViewsUpdatedAt: "2026-12-23T15:01:00.000Z",
          mailboxQueueDeferrals: [deferralOne],
          mailboxQueueDeferralsUpdatedAt: "2026-12-23T15:02:00.000Z",
        }),
        makeSyncEnv(envPapa),
      ],
      local: EMPTY_THREAD_VIEWS_LOCAL_FALLBACK,
    });

    expect(convergence.writes).toEqual([
      {
        environmentId: envPapa,
        patch: {
          threadViews: [inboxView],
          threadViewsUpdatedAt: "2026-12-23T15:01:00.000Z",
          mailboxQueueDeferrals: [deferralOne],
          mailboxQueueDeferralsUpdatedAt: "2026-12-23T15:02:00.000Z",
        },
      },
    ]);
    expect(convergence.nextLocal).toEqual({
      threadViews: [inboxView],
      threadViewsUpdatedAt: "2026-12-23T15:01:00.000Z",
      mailboxQueueDeferrals: [deferralOne],
      mailboxQueueDeferralsUpdatedAt: "2026-12-23T15:02:00.000Z",
    });
  });

  it("resolves views and deferrals independently across environments", () => {
    const converged = resolveConvergedThreadViewsState(
      [
        makeSyncEnv(envLaptop, {
          threadViews: [inboxView],
          threadViewsUpdatedAt: "2026-12-23T15:10:00.000Z",
          mailboxQueueDeferrals: [],
          mailboxQueueDeferralsUpdatedAt: "2026-12-23T15:00:00.000Z",
        }),
        makeSyncEnv(envPapa, {
          threadViews: [],
          threadViewsUpdatedAt: "2026-12-23T15:00:00.000Z",
          mailboxQueueDeferrals: [deferralOne],
          mailboxQueueDeferralsUpdatedAt: "2026-12-23T15:15:00.000Z",
        }),
      ],
      EMPTY_THREAD_VIEWS_LOCAL_FALLBACK,
    );

    expect(converged.threadViews).toEqual([inboxView]);
    expect(converged.threadViewsSource).toBe(envLaptop);
    expect(converged.mailboxQueueDeferrals).toEqual([deferralOne]);
    expect(converged.mailboxQueueDeferralsSource).toBe(envPapa);
  });

  it("deduplicates createThreadViewsSyncEnvironmentsAtom across unrelated server config updates", () => {
    const registry = AtomRegistry.make();
    const configsAtom = Atom.make<ReadonlyMap<EnvironmentId, Pick<ServerConfig, "settings">>>(
      new Map([[envPapa, { settings: { ...DEFAULT_SERVER_SETTINGS, threadViews: [inboxView] } }]]),
    );
    const connectionAtom = Atom.make(AsyncResult.success({ phase: "connected", generation: 1 }));
    const writableAtom = Atom.make(true);

    const syncEnvsAtom = createThreadViewsSyncEnvironmentsAtom({
      serverConfigsAtom: configsAtom,
      connectionStateAtom: () => connectionAtom,
      canWriteSettingsAtom: () => writableAtom,
    });

    const emissions: Array<ReadonlyArray<ThreadViewsSyncEnvironment>> = [];
    const unsubscribe = registry.subscribe(syncEnvsAtom, (value) => emissions.push(value), {
      immediate: true,
    });
    try {
      expect(emissions).toHaveLength(1);
      // Unrelated setting change keeps threadViews fields identical -> must not re-emit.
      registry.set(
        configsAtom,
        new Map([
          [
            envPapa,
            {
              settings: {
                ...DEFAULT_SERVER_SETTINGS,
                threadViews: [inboxView],
                fastWorktreeCheckout: true,
              },
            },
          ],
        ]),
      );
      expect(emissions).toHaveLength(1);

      // Actual threadViewsUpdatedAt change emits immediately.
      registry.set(
        configsAtom,
        new Map([
          [
            envPapa,
            {
              settings: {
                ...DEFAULT_SERVER_SETTINGS,
                threadViews: [inboxView],
                threadViewsUpdatedAt: "2026-12-23T15:30:00.000Z",
              },
            },
          ],
        ]),
      );
      expect(emissions).toHaveLength(2);
    } finally {
      unsubscribe();
    }
  });
});
