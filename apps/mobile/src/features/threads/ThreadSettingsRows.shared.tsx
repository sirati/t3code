import { formatLocalModelServingStateLabel } from "@t3tools/client-runtime/state/local-model-status";
import { useGT, useMessages } from "gt-react-native";
import type { ReactNode } from "react";
import { Pressable, View } from "react-native";
import { ProviderIcon, ProviderInstanceIcon } from "../../components/ProviderIcon";
import { AppText as Text } from "../../components/ui/AppText";
import { SymbolView } from "../../components/ui/AppSymbol";
import { cn } from "../../lib/cn";
import type { ModelOption } from "../../lib/modelOptions";

export type ModelRowProps = {
  readonly option: ModelOption;
  readonly selected: boolean;
  readonly onPress: () => void;
  readonly isFavorite: boolean;
  readonly favoritesLoaded: boolean;
  readonly onToggleFavorite: () => void;
  readonly showProvider?: boolean;
};

type RowSelectionProps = {
  readonly leadingSelection?: ReactNode;
  readonly trailingSelection?: ReactNode;
  readonly minimumHeight?: number;
};

export function ModelRowContent(
  props: ModelRowProps &
    RowSelectionProps & {
      readonly subtitleNumberOfLines: number;
    },
) {
  const gt = useGT();
  const messages = useMessages();
  const badge = props.option.providerBadge;
  const localServingState = props.option.localModel?.servingState;
  const localServingLabel =
    localServingState !== undefined
      ? formatLocalModelServingStateLabel(localServingState, messages)
      : null;
  const disabled =
    props.option.isUnavailable === true || (props.option.isHidden === true && !props.selected);
  const providerNameLabel = props.showProvider && badge?.showBadge ? badge.displayName : null;
  const subtitle = [providerNameLabel, props.option.subtitle].filter(Boolean).join(" · ");
  return (
    <View
      style={props.minimumHeight === undefined ? undefined : { minHeight: props.minimumHeight }}
      className={cn(
        "mx-[8px] mb-[2px] flex-row items-center rounded-xl pl-[12px] pr-[3px]",
        props.selected && "bg-grouped-card",
      )}
    >
      <Pressable
        accessibilityLabel={[
          props.option.label,
          props.showProvider ? props.option.providerLabel : null,
          props.option.subtitle,
          props.option.notice,
          localServingLabel,
        ]
          .filter(Boolean)
          .join(", ")}
        accessibilityRole="radio"
        accessibilityState={{
          checked: props.selected,
          disabled,
        }}
        className="min-h-[48px] min-w-0 flex-1 flex-row items-center gap-[8px] pr-2 active:opacity-70"
        disabled={disabled}
        onPress={props.onPress}
      >
        {props.leadingSelection}
        {props.showProvider ? (
          <View className="w-[20px] shrink-0 items-center justify-center">
            {badge?.showBadge ? (
              <ProviderInstanceIcon
                iconUrl={props.option.providerIconUrl}
                provider={props.option.providerDriver}
                displayName={badge.displayName}
                accentColor={badge.accentColor}
                badgeText={badge.initials}
                showBadge
                surfaceClassName={props.selected ? "border-grouped-card" : "border-screen"}
                size={20}
              />
            ) : (
              <ProviderIcon
                iconUrl={props.option.providerIconUrl}
                provider={props.option.providerDriver}
                size={20}
              />
            )}
          </View>
        ) : null}
        <View className="min-w-0 flex-1 py-1.5">
          <View className="flex-row items-center gap-[8px]">
            <Text
              className={cn(
                "min-w-0 shrink text-base text-foreground",
                props.selected ? "font-t3-semibold" : "font-t3-medium",
              )}
              numberOfLines={2}
            >
              {props.option.label}
            </Text>
            {props.option.isDefault ? (
              <View className="rounded-md bg-foreground/[0.07] px-1.5 py-0.5">
                <Text className="text-3xs font-t3-semibold text-foreground-muted">
                  {gt({ context: "badge on the default model" })`Default`}
                </Text>
              </View>
            ) : null}
            {props.option.isLegacy ? (
              <View className="rounded-md bg-foreground/[0.05] px-1.5 py-0.5">
                <Text className="text-3xs font-t3-medium text-foreground-muted">
                  {gt({ context: "badge on an older model" })`Legacy`}
                </Text>
              </View>
            ) : null}
            {props.option.isHidden ? (
              <Text className="text-xs text-foreground-muted">
                {gt({ context: "model is hidden from the picker" })`Hidden`}
              </Text>
            ) : null}
            {props.option.isUnavailable ? (
              <Text className="text-xs text-foreground">
                {gt({ context: "model cannot be used" })`Unavailable`}
              </Text>
            ) : null}
          </View>
          {subtitle ? (
            <Text
              className="text-xs text-foreground-muted"
              numberOfLines={props.subtitleNumberOfLines}
            >
              {subtitle}
            </Text>
          ) : null}
          {props.option.notice ? (
            <Text className="text-xs text-foreground-muted">{props.option.notice}</Text>
          ) : null}
        </View>
        {localServingState !== undefined && localServingLabel !== null ? (
          <View className="shrink-0 flex-row items-center gap-1.5">
            <View
              className={cn(
                "size-1.5 rounded-full",
                localServingState === "serving" && "bg-adaptive-emerald-600-400",
                localServingState === "queued" && "bg-adaptive-amber-700-400",
                localServingState === "inactive" && "bg-foreground-muted",
              )}
            />
            <Text
              className={cn(
                "text-2xs font-t3-medium",
                localServingState === "serving" && "text-adaptive-emerald-700-300",
                localServingState === "queued" && "text-adaptive-amber-700-300",
                localServingState === "inactive" && "text-foreground-muted",
              )}
              numberOfLines={1}
            >
              {localServingLabel}
            </Text>
          </View>
        ) : null}
        {props.trailingSelection}
      </Pressable>
      <Pressable
        accessibilityLabel={
          props.isFavorite
            ? gt`Remove from favorites: ${{ provider: props.option.providerLabel }}, ${{ model: props.option.label }}`
            : gt`Add to favorites: ${{ provider: props.option.providerLabel }}, ${{ model: props.option.label }}`
        }
        accessibilityRole="button"
        accessibilityState={{ disabled: !props.favoritesLoaded, selected: props.isFavorite }}
        className="min-h-[46px] min-w-[46px] items-center justify-center android:min-h-[48px] android:min-w-[48px]"
        disabled={!props.favoritesLoaded}
        onPress={props.onToggleFavorite}
      >
        <SymbolView
          name={props.isFavorite ? "star.fill" : "star"}
          size={18}
          tintColorClassName={props.isFavorite ? "accent-icon" : "accent-icon-subtle"}
          type="monochrome"
        />
      </Pressable>
    </View>
  );
}
