import type { MailboxQueueDeferral } from "@t3tools/contracts/threadViews";
import { useGT } from "gt-react-native";
import { Platform, Pressable, View } from "react-native";

import { SymbolView } from "../../components/ui/AppSymbol";
import { AppText } from "../../components/ui/AppText";
import { GlassSurface } from "../../components/ui/GlassSurface";

/**
 * Clickable reminder shown above the mobile composer when a thread was requeued via empty-box
 * Enter while actively working. Tapping it scrolls the feed up to the last user message.
 */
export function MailboxWorkingReminderNotice(props: {
  readonly reminder: MailboxQueueDeferral;
  readonly onPress: () => void;
}) {
  const gt = useGT();
  const snippet = props.reminder.anchorMessageSnippet;
  const content = (
    <Pressable
      accessibilityRole="button"
      accessibilityLabel={
        snippet
          ? gt`Requeued while working. Jump to your last message: ${{ snippet }}`
          : gt`Requeued while working. Jump to your last message`
      }
      onPress={props.onPress}
      className="flex-row items-center gap-3 active:opacity-70"
    >
      <SymbolView name="arrow.up.circle" size={18} tintColorClassName="accent-primary" />
      <View className="min-w-0 flex-1">
        <AppText textRole="footnote" className="font-t3-medium text-foreground" numberOfLines={1}>
          {gt`Requeued while working`}
        </AppText>
        <AppText textRole="caption" className="text-foreground-muted" numberOfLines={1}>
          {snippet ? gt`Last sent: “${{ snippet }}”` : gt`Jump to your last message`}
        </AppText>
      </View>
      <SymbolView name="chevron.up" size={14} tintColorClassName="accent-icon-muted" />
    </Pressable>
  );

  return (
    <View className="px-4 pb-3">
      {Platform.OS === "ios" ? (
        <GlassSurface className="px-4 py-3" style={{ borderRadius: 20 }}>
          {content}
        </GlassSurface>
      ) : (
        <View className="rounded-2xl border border-border bg-card px-3.5 py-3">{content}</View>
      )}
    </View>
  );
}
