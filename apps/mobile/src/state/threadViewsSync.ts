import { runAtomCommand } from "@t3tools/client-runtime/state/runtime";
import { AuthSettingsWriteScope, type EnvironmentId, type ServerConfig } from "@t3tools/contracts";
import { Atom } from "effect/reactivity";

import { environmentCatalog } from "../connection/catalog";
import { appAtomRegistry } from "./atom-registry";
import { mobilePreferencesAtom, saveMobilePreferences } from "./preferences";
import type { serverEnvironment } from "./server";
import { environmentSession, sessionHasScope } from "./session";
import { createMobileThreadViewsSyncRuntime } from "./threadViewsSyncRuntime";

const canWriteSettingsAtom = Atom.family((environmentId: EnvironmentId) =>
  Atom.make((get) =>
    sessionHasScope(
      get(environmentSession.sessionStateAtom(environmentId)),
      AuthSettingsWriteScope,
    ),
  ).pipe(Atom.withLabel(`mobile:thread-views:can-write-settings:${environmentId}`)),
);

export function createDefaultMobileThreadViewsSyncRuntime(input: {
  readonly serverConfigsAtom: Atom.Atom<ReadonlyMap<EnvironmentId, Pick<ServerConfig, "settings">>>;
  readonly updateSettings: typeof serverEnvironment.updateSettings;
  readonly shouldSuspendConvergence?: () => boolean;
}) {
  return createMobileThreadViewsSyncRuntime({
    registry: appAtomRegistry,
    serverConfigsAtom: input.serverConfigsAtom,
    preferencesAtom: mobilePreferencesAtom,
    connectionStateAtom: environmentCatalog.stateAtom,
    canWriteSettingsAtom,
    ...(input.shouldSuspendConvergence
      ? { shouldSuspendConvergence: input.shouldSuspendConvergence }
      : {}),
    savePreferences: (patch) => {
      void runAtomCommand(appAtomRegistry, saveMobilePreferences, patch, { reportFailure: false });
    },
    sendUpdateSettings: (environmentId, patch, label) =>
      runAtomCommand(
        appAtomRegistry,
        input.updateSettings,
        {
          environmentId,
          input: { patch },
        },
        { label, reportFailure: false, reportDefect: false },
      ).then(
        (result) => result._tag === "Success",
        () => false,
      ),
  });
}
