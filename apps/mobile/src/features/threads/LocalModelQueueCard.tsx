import {
  formatActiveLocalModelBannerCopy,
  resolveActiveLocalModelBanner,
  type ResolveActiveLocalModelBannerInput,
} from "@t3tools/client-runtime/state/local-model-status";
import { useMessages } from "gt-react-native";
import { View } from "react-native";

import { SymbolView } from "../../components/ui/AppSymbol";
import { AppText as Text } from "../../components/ui/AppText";

export function LocalModelQueueCard(props: ResolveActiveLocalModelBannerInput) {
  const m = useMessages();
  const banner = resolveActiveLocalModelBanner(props);
  if (banner === null) return null;
  const copy = formatActiveLocalModelBannerCopy(banner, m);

  return (
    <View
      accessibilityRole="alert"
      className="mx-3 mb-2 flex-row gap-2 rounded-xl border border-warning-foreground/25 bg-screen p-3"
    >
      <View className="pt-0.5">
        <SymbolView
          name="clock"
          size={15}
          tintColorClassName="accent-warning-foreground"
          type="monochrome"
        />
      </View>
      <View className="min-w-0 flex-1 gap-1">
        <Text className="text-sm font-t3-medium text-warning-foreground">{copy.title}</Text>
        <Text className="text-sm text-foreground-muted">{copy.body}</Text>
        {banner.reason !== null ? (
          <Text className="text-xs text-foreground-muted">{banner.reason}</Text>
        ) : null}
      </View>
    </View>
  );
}
