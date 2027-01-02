import { createSecretNotificationTracker } from "@t3tools/client-runtime/state/secret-notifications";
import * as Atom from "effect/reactivity/Atom";
import * as Notifications from "expo-notifications";
import { getMessages, msg } from "gt-react-native";
import { AppState, Platform } from "react-native";

import { appAtomRegistry } from "../../state/atom-registry";
import { liveShellEnvironmentIdsAtom } from "../../state/shell";
import { environmentThreadShells } from "../../state/threads";
import { getAgentNotificationDeepLinkOnScreen } from "./notificationNavigation";
import { agentAwarenessNotificationsReady } from "./remoteRegistration";

const secretNotificationSnapshotAtom = Atom.make((get) => ({
  threads: get(environmentThreadShells.quietThreadShellsAtom),
  liveEnvironmentIds: get(liveShellEnvironmentIdsAtom),
})).pipe(Atom.withLabel("mobile-secret-notification-snapshot"));

/**
 * Fires local notifications for newly pending secret requests when T3 Connect relay push is not
 * active (for example direct/LAN or self-hosted builds). Non-secret input never triggers alerts.
 */
export function installSecretNotificationCoordinator(): () => void {
  const tracker = createSecretNotificationTracker();
  let disposed = false;
  let androidChannelReady = Platform.OS !== "android";

  const presentSecret = async (candidate: {
    readonly environmentId: string;
    readonly threadId: string;
    readonly title: string;
    readonly deepLink: string;
  }) => {
    if (disposed || (Platform.OS !== "ios" && Platform.OS !== "android")) return;
    if (agentAwarenessNotificationsReady()) return;
    if (
      AppState.currentState === "active" &&
      getAgentNotificationDeepLinkOnScreen() === candidate.deepLink
    ) {
      return;
    }
    const permissions = await Notifications.getPermissionsAsync().catch(() => null);
    if (disposed || !permissions?.granted) return;
    const m = await getMessages().catch(() => null);
    if (disposed || m === null) return;
    if (!androidChannelReady) {
      await Notifications.setNotificationChannelAsync("agent-alerts", {
        name: m(msg("Agent alerts")),
        importance: Notifications.AndroidImportance.HIGH,
      }).catch(() => undefined);
      androidChannelReady = true;
    }
    if (disposed) return;
    await Notifications.scheduleNotificationAsync({
      content: {
        title: m(msg("Secret needed")),
        body: candidate.title,
        data: {
          environmentId: candidate.environmentId,
          threadId: candidate.threadId,
          deepLink: candidate.deepLink,
        },
      },
      trigger: Platform.OS === "android" ? { channelId: "agent-alerts" } : null,
    }).catch(() => undefined);
  };

  const unsubscribe = appAtomRegistry.subscribe(
    secretNotificationSnapshotAtom,
    ({ threads, liveEnvironmentIds }) => {
      const candidates = tracker.observe({
        threads,
        liveEnvironmentIds,
        now: new Date().toISOString(),
      });
      for (const candidate of candidates) {
        void presentSecret(candidate);
      }
    },
    { immediate: true },
  );

  return () => {
    disposed = true;
    unsubscribe();
    tracker.reset();
  };
}
