import { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as Atom from "effect/reactivity/Atom";
import * as AtomRegistry from "effect/reactivity/AtomRegistry";
import { describe, expect, it, vi } from "vite-plus/test";

import {
  createOptimisticSyncedSettingsOverlay,
  resolveOptimisticSyncedValue,
  subjectEnvironmentIdsFromThreadKeys,
  type OptimisticSyncedConnectionState,
} from "./optimisticSyncedSettings.ts";

const envA = EnvironmentId.make("env-a");
const envB = EnvironmentId.make("env-b");

function makeHarness() {
  const registry = AtomRegistry.make();
  const connectionAtoms = new Map<
    EnvironmentId,
    Atom.Writable<
      AsyncResult.AsyncResult<OptimisticSyncedConnectionState>,
      AsyncResult.AsyncResult<OptimisticSyncedConnectionState>
    >
  >();

  const connectionStateAtom = (environmentId: EnvironmentId) => {
    let atom = connectionAtoms.get(environmentId);
    if (!atom) {
      atom = Atom.make<AsyncResult.AsyncResult<OptimisticSyncedConnectionState>>(
        AsyncResult.initial(),
      ).pipe(Atom.keepAlive);
      connectionAtoms.set(environmentId, atom);
    }
    return atom;
  };

  const setConnection = (environmentId: EnvironmentId, phase: string, generation = 1) => {
    registry.set(connectionStateAtom(environmentId), AsyncResult.success({ phase, generation }));
  };

  const overlay = createOptimisticSyncedSettingsOverlay<ReadonlyArray<string>>({
    registry,
    connectionStateAtom,
    label: "test-optimistic-synced-settings",
  });

  return { registry, overlay, setConnection };
}

describe("createOptimisticSyncedSettingsOverlay", () => {
  it("extracts distinct subject environment IDs from scoped thread keys", () => {
    expect(subjectEnvironmentIdsFromThreadKeys(["env-a:t-1", "env-a:t-2", "env-b:t-3"])).toEqual([
      envA,
      envB,
    ]);
  });

  it("applies optimistically while connected and rolls back immediately on connection drop or generation bump", () => {
    const { registry, overlay, setConnection } = makeHarness();
    setConnection(envA, "connected", 1);

    const plan = overlay.planTargets({
      targetEnvironmentIds: [envA],
      subjectEnvironmentIds: [envA],
    });
    expect(plan).not.toBeNull();

    overlay.begin({
      value: ["deferred-1"],
      revisionAt: "2026-12-24T10:00:01.000Z",
      plan: plan!,
    });

    expect(
      resolveOptimisticSyncedValue(
        registry.get(overlay.entriesAtom),
        [],
        "2026-12-24T10:00:00.000Z",
      ),
    ).toEqual({
      value: ["deferred-1"],
      updatedAt: "2026-12-24T10:00:01.000Z",
      optimistic: true,
    });

    // Dropping connection immediately rolls back to last server-confirmed value.
    setConnection(envA, "reconnecting", 1);
    expect(registry.get(overlay.entriesAtom)).toEqual([]);
    expect(
      resolveOptimisticSyncedValue(
        registry.get(overlay.entriesAtom),
        [],
        "2026-12-24T10:00:00.000Z",
      ),
    ).toEqual({
      value: [],
      updatedAt: "2026-12-24T10:00:00.000Z",
      optimistic: false,
    });

    // Reconnecting on a new generation also drops any unconfirmed entry from an older generation.
    setConnection(envA, "connected", 2);
    const plan2 = overlay.planTargets({
      targetEnvironmentIds: [envA],
      subjectEnvironmentIds: [envA],
    });
    overlay.begin({
      value: ["deferred-2"],
      revisionAt: "2026-12-24T10:00:02.000Z",
      plan: plan2!,
    });
    setConnection(envA, "connected", 3);
    expect(registry.get(overlay.entriesAtom)).toEqual([]);
  });

  it("refuses optimistic planning when a subject environment or all targets are disconnected", () => {
    const { overlay, setConnection } = makeHarness();
    setConnection(envA, "connected", 1);
    setConnection(envB, "offline", 1);

    expect(
      overlay.planTargets({
        targetEnvironmentIds: [envA, envB],
        subjectEnvironmentIds: [envB],
      }),
    ).toBeNull();
    expect(
      overlay.planTargets({
        targetEnvironmentIds: [envB],
      }),
    ).toBeNull();
  });

  it("rolls back immediately when a subject environment drops even if another write target stays connected", () => {
    const { registry, overlay, setConnection } = makeHarness();
    setConnection(envA, "connected", 1);
    setConnection(envB, "connected", 1);

    const plan = overlay.planTargets({
      targetEnvironmentIds: [envA, envB],
      subjectEnvironmentIds: [envB],
    });
    overlay.begin({
      value: ["snoozed-b"],
      revisionAt: "2026-12-24T10:00:01.000Z",
      plan: plan!,
    });

    setConnection(envB, "offline", 1);
    expect(registry.get(overlay.entriesAtom)).toEqual([]);
  });

  it("rolls back on RPC failure, keeps confirmed entries across later disconnects, and prunes on server echo", () => {
    const { registry, overlay, setConnection } = makeHarness();
    setConnection(envA, "connected", 1);
    const onConfirmed = vi.fn();

    const plan1 = overlay.planTargets({
      targetEnvironmentIds: [envA],
      subjectEnvironmentIds: [envA],
    });
    const failedId = overlay.begin({
      value: ["will-fail"],
      revisionAt: "2026-12-24T10:00:01.000Z",
      plan: plan1!,
      onConfirmed,
    });
    overlay.settleTarget(failedId, envA, false);
    expect(registry.get(overlay.entriesAtom)).toEqual([]);
    expect(onConfirmed).not.toHaveBeenCalled();

    const plan2 = overlay.planTargets({
      targetEnvironmentIds: [envA],
      subjectEnvironmentIds: [envA],
    });
    const okId = overlay.begin({
      value: ["confirmed"],
      revisionAt: "2026-12-24T10:00:02.000Z",
      plan: plan2!,
      onConfirmed,
    });
    overlay.settleTarget(okId, envA, true);
    expect(onConfirmed).toHaveBeenCalledWith(["confirmed"], "2026-12-24T10:00:02.000Z");

    // A later disconnect after server ack must not roll back the confirmed entry before echo arrives.
    setConnection(envA, "reconnecting", 1);
    expect(
      resolveOptimisticSyncedValue(
        registry.get(overlay.entriesAtom),
        [],
        "2026-12-24T10:00:00.000Z",
      ).value,
    ).toEqual(["confirmed"]);

    // Server echo matching revisionAt cleanly prunes the overlay without flicker.
    overlay.pruneConfirmed(["confirmed"], "2026-12-24T10:00:02.000Z");
    expect(registry.get(overlay.entriesAtom)).toEqual([]);
  });
});
