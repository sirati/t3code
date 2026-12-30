import type { AgentCityRole } from "@t3tools/contracts/agentCity";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { useAtomValue } from "@effect/atom-react";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import { msg, useGT, useMessages } from "gt-react-native";
import { useState } from "react";
import { Platform, Pressable, ScrollView, View } from "react-native";

import * as Dialog from "../../components/ui/Dialog";
import { AppText as Text } from "../../components/ui/AppText";
import { SymbolView } from "../../components/ui/AppSymbol";
import { Menu } from "../../components/ui/Menu";
import { cn } from "../../lib/cn";
import { agentCityEnvironment } from "../../state/agent-city";
import { useAtomCommand } from "../../state/use-atom-command";
import { useOpenLinkedThread } from "../threads/useOpenLinkedThread";

const ROLE_LABELS: Readonly<Record<AgentCityRole, string>> = {
  main: msg("Main"),
  research: msg("Research"),
  plan_pm: msg("Plan PM"),
  planner: msg("Planner"),
  impl_pm: msg("Impl PM"),
  implementer: msg("Implementer"),
  keep_on_track: msg("Keep-on-Track"),
  postbox: msg("Postbox"),
  router: msg("Router"),
};

export function MobileAgentCityBar(props: {
  readonly environmentId: EnvironmentId;
  readonly threadId: ThreadId;
}) {
  const gt = useGT();
  const m = useMessages();
  const openLinkedThread = useOpenLinkedThread();
  const [busyAction, setBusyAction] = useState<string | null>(null);
  const query = useAtomValue(
    agentCityEnvironment.get({
      environmentId: props.environmentId,
      input: { threadId: props.threadId },
    }),
  );
  const compactThread = useAtomCommand(agentCityEnvironment.compactThread);
  const forkHandoff = useAtomCommand(agentCityEnvironment.forkHandoff);

  const city = AsyncResult.isSuccess(query) ? query.value.city : null;
  if (city === null) return null;

  async function handleCompact() {
    setBusyAction("compact");
    try {
      await compactThread({
        environmentId: props.environmentId,
        input: {
          threadId: props.threadId,
        },
      });
      Dialog.alert(gt`Compaction started`, gt`Context compaction has been queued on this thread.`);
    } catch (error) {
      Dialog.alert(gt`Compaction failed`, error instanceof Error ? error.message : String(error));
    }
    setBusyAction(null);
  }

  async function handleForkAndCompact() {
    setBusyAction("fork");
    try {
      const result = await forkHandoff({
        environmentId: props.environmentId,
        input: {
          sourceThreadId: props.threadId,
          role: "implementer",
          compact: true,
        },
      });
      if (AsyncResult.isSuccess(result)) {
        openLinkedThread({
          environmentId: props.environmentId,
          threadId: result.value.targetThreadId,
        });
      }
    } catch (error) {
      Dialog.alert(gt`Fork failed`, error instanceof Error ? error.message : String(error));
    }
    setBusyAction(null);
  }

  return (
    <View
      className={cn(
        "flex-row items-center gap-2 py-2 pl-4 pr-3",
        Platform.OS === "android" ? "bg-thread-canvas" : "bg-screen",
      )}
    >
      <SymbolView name="square.grid.2x2" size={13} tintColorClassName="accent-foreground-muted" />
      <Text className="max-w-28 text-xs font-medium text-foreground-muted" numberOfLines={1}>
        {city.name}
      </Text>
      <ScrollView horizontal showsHorizontalScrollIndicator={false} className="flex-1">
        <View className="flex-row gap-1.5 pr-2">
          {city.workers.map((worker) => {
            const active = worker.threadId === props.threadId;
            return (
              <Pressable
                key={worker.threadId}
                accessibilityRole="button"
                accessibilityState={{ selected: active }}
                className={cn("rounded-full px-2.5 py-1", active ? "bg-primary" : "bg-subtle")}
                onPress={() => {
                  if (!active) {
                    openLinkedThread({
                      environmentId: props.environmentId,
                      threadId: worker.threadId,
                    });
                  }
                }}
              >
                <Text
                  className={cn(
                    "text-xs font-medium",
                    active ? "text-primary-foreground" : "text-foreground",
                  )}
                  numberOfLines={1}
                >
                  {m(ROLE_LABELS[worker.role])}
                </Text>
              </Pressable>
            );
          })}
        </View>
      </ScrollView>
      <Menu
        title={city.name}
        actions={[
          {
            id: "compact",
            title: gt`Compact thread`,
            image: "arrow.down.right.and.arrow.up.left",
          },
          {
            id: "fork_compact",
            title: gt`Fork & compact handoff`,
            image: "arrow.triangle.branch",
          },
        ]}
        onPressAction={({ nativeEvent }) => {
          if (busyAction !== null) return;
          if (nativeEvent.event === "compact") {
            void handleCompact();
          } else if (nativeEvent.event === "fork_compact") {
            void handleForkAndCompact();
          }
        }}
      >
        <View className="rounded-full bg-subtle px-2.5 py-1">
          <Text className="text-xs font-medium text-foreground">
            {busyAction !== null ? gt`Working…` : gt`Actions`}
          </Text>
        </View>
      </Menu>
    </View>
  );
}
