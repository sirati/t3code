import type { AgentCityRole } from "@t3tools/contracts/agentCity";
import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import { useAtomValue } from "@effect/atom-react";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import { useGT } from "gt-react-native";
import { useState } from "react";
import { Pressable, View } from "react-native";

import * as Dialog from "../../components/ui/Dialog";
import { AppText as Text } from "../../components/ui/AppText";
import { Button } from "../../components/ui/Button";
import { SymbolView } from "../../components/ui/AppSymbol";
import { agentCityEnvironment } from "../../state/agent-city";
import { useProjects } from "../../state/entities";
import { useEnvironments } from "../../state/environments";
import { useAtomCommand } from "../../state/use-atom-command";
import { SettingsSection } from "../settings/components/SettingsSection";
import { useOpenLinkedThread } from "../threads/useOpenLinkedThread";

const DEFAULT_CITY_ROLES: ReadonlyArray<AgentCityRole> = [
  "main",
  "research",
  "plan_pm",
  "planner",
  "impl_pm",
  "implementer",
  "keep_on_track",
  "postbox",
  "router",
];

function EnvironmentAgentCitiesRow(props: {
  readonly environmentId: EnvironmentId;
  readonly environmentLabel: string;
}) {
  const gt = useGT();
  const openLinkedThread = useOpenLinkedThread();
  const query = useAtomValue(
    agentCityEnvironment.list({
      environmentId: props.environmentId,
      input: {},
    }),
  );
  const projects = useProjects();
  const envProject = projects.find((project) => project.environmentId === props.environmentId);
  const createCity = useAtomCommand(agentCityEnvironment.create);
  const [creating, setCreating] = useState(false);

  const cities = AsyncResult.isSuccess(query) ? query.value.cities : [];

  async function handleQuickCreate() {
    if (!envProject || creating) return;
    setCreating(true);
    try {
      const result = await createCity({
        environmentId: props.environmentId,
        input: {
          projectId: envProject.id,
          name: `${envProject.title} City`,
          roles: [...DEFAULT_CITY_ROLES],
        },
      });
      if (AsyncResult.isSuccess(result)) {
        openLinkedThread({
          environmentId: props.environmentId,
          threadId: result.value.rootThreadId,
        });
      } else {
        Dialog.alert(gt`Could not create Agent City`, gt`Failed to launch Agent City.`);
      }
    } catch (error) {
      Dialog.alert(
        gt`Could not create Agent City`,
        error instanceof Error ? error.message : String(error),
      );
    }
    setCreating(false);
  }

  return (
    <View className="gap-3 p-4">
      <View className="flex-row items-center justify-between gap-2">
        <View className="flex-1 gap-0.5">
          <Text className="text-base font-medium text-foreground">{props.environmentLabel}</Text>
          <Text className="text-xs text-foreground-muted">
            {cities.length === 0
              ? gt`No active Agent Cities`
              : gt`${{ count: String(cities.length) }} active Agent City workspace(s)`}
          </Text>
        </View>
        {envProject ? (
          <Button
            size="compact"
            tone="secondary"
            label={creating ? gt`Launching…` : gt`Launch city`}
            loading={creating}
            disabled={creating}
            onPress={() => {
              void handleQuickCreate();
            }}
          />
        ) : null}
      </View>

      {cities.map((city) => (
        <Pressable
          key={city.id}
          accessibilityRole="button"
          className="flex-row items-center gap-3 rounded-xl bg-subtle px-3 py-2.5"
          onPress={() =>
            openLinkedThread({
              environmentId: props.environmentId,
              threadId: city.rootThreadId,
            })
          }
        >
          <SymbolView name="square.grid.2x2" size={18} tintColorClassName="accent-icon" />
          <View className="flex-1">
            <Text className="text-sm font-medium text-foreground" numberOfLines={1}>
              {city.name}
            </Text>
            <Text className="text-xs text-foreground-muted" numberOfLines={1}>
              {gt`${{ workers: String(city.workers.length) }} workers · ${{ pending: String(city.pendingMailboxCount) }} mailbox pending`}
            </Text>
          </View>
        </Pressable>
      ))}
    </View>
  );
}

export function AgentCityLabsSection() {
  const gt = useGT();
  const { environments } = useEnvironments();
  if (environments.length === 0) return null;

  return (
    <View className="gap-3">
      <SettingsSection title={gt`Agent City`}>
        {environments.map((env) => (
          <EnvironmentAgentCitiesRow
            key={env.environmentId}
            environmentId={env.environmentId}
            environmentLabel={env.label}
          />
        ))}
      </SettingsSection>
      <Text className="px-2 text-sm text-foreground-muted">
        {gt`Coordinate Main, Research, Planning, Implementation, Keep-on-Track, and Postbox triage threads across your connected machines.`}
      </Text>
    </View>
  );
}
