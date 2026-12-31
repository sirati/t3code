import {
  formatActiveLocalModelBannerCopy,
  resolveActiveLocalModelBanner,
  type ResolveActiveLocalModelBannerInput,
} from "@t3tools/client-runtime/state/local-model-status";
import { Text, View } from "nitro-ui-renderer";

import { useMessages } from "../../i18n/messages.ts";
import { Icon } from "../../ui/Icon.tsx";
import { useTheme } from "../../ui/theme.ts";

export function LocalModelQueueCard(props: ResolveActiveLocalModelBannerInput) {
  const theme = useTheme();
  const m = useMessages();
  const banner = resolveActiveLocalModelBanner(props);
  if (banner === null) return null;
  const copy = formatActiveLocalModelBannerCopy(banner, m);

  return (
    <View
      layout={{ flexDirection: "row", gap: 8, padding: 12, borderWidth: 1 }}
      style={{
        background: theme.screen,
        borderColor: `${theme.warningForeground}40`,
        cornerRadius: 12,
      }}
    >
      <View layout={{ paddingTop: 2 }}>
        <Icon name="clock" size={15} color={theme.warningForeground} />
      </View>
      <View layout={{ flex: 1, gap: 4 }}>
        <Text fontSize={14} fontWeight="medium" color={theme.warningForeground}>
          {copy.title}
        </Text>
        <Text fontSize={14} color={theme.muted}>
          {copy.body}
        </Text>
        {banner.reason !== null ? (
          <Text fontSize={12} color={theme.muted}>
            {banner.reason}
          </Text>
        ) : null}
      </View>
    </View>
  );
}
