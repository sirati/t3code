import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import { canOpenInterAgentSender } from "@t3tools/client-runtime/user-message";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import * as Haptics from "expo-haptics";
import { useGT } from "gt-react-native";
import { Pressable, View, type ColorValue } from "react-native";

import { SymbolView } from "../../components/ui/AppSymbol";
import { AppText as Text } from "../../components/ui/AppText";
import { useQuietThreadShellSelector } from "../../state/entities";
import { useEnvironmentPresentation } from "../../state/presentation";
import { ThreadDisclosureChevron } from "./thread-work-log";
import { useOpenLinkedThread } from "./useOpenLinkedThread";

const selectShellTitle = (shell: { readonly title: string } | null) =>
  shell === null ? null : shell.title.trim();

/** Messages from other agents fold to one line so the user's own messages stay easy to find. */
export function AgentMessageFoldHeader(props: {
  readonly environmentId: EnvironmentId;
  readonly senderThreadId?: ThreadId;
  /** In a linked environment, opens only when this client is connected to it. */
  readonly linked?: boolean;
  /** A linked environment's sender title, for when this client cannot reach it. */
  readonly senderTitle?: string;
  readonly summary: string;
  readonly expanded: boolean;
  readonly onToggle: () => void;
  readonly iconSubtleColor: ColorValue;
}) {
  const senderShellTitle = useQuietThreadShellSelector(
    props.senderThreadId ? scopeThreadRef(props.environmentId, props.senderThreadId) : null,
    selectShellTitle,
  );
  const openLinkedThread = useOpenLinkedThread();
  const linkedEnvironment = useEnvironmentPresentation(props.linked ? props.environmentId : null);
  const gt = useGT();
  const label = senderShellTitle || props.senderTitle?.trim() || gt`Agent`;
  const sender =
    props.senderThreadId !== undefined
      ? {
          ref: scopeThreadRef(props.environmentId, props.senderThreadId),
          linked: props.linked === true,
          fallbackTitle: props.senderTitle?.trim() || undefined,
        }
      : null;
  const canOpenSender = canOpenInterAgentSender(sender, linkedEnvironment.presentation !== null);
  if (canOpenSender) {
    return (
      <View className="min-h-10 flex-row items-center gap-1.5 px-3.5 py-2">
        <Pressable
          accessibilityRole="link"
          accessibilityLabel={gt`Open ${{ title: label }}`}
          hitSlop={6}
          className="max-w-[50%] shrink-0 flex-row items-center gap-1.5 active:opacity-70"
          onPress={() => {
            void Haptics.selectionAsync();
            openLinkedThread({
              environmentId: String(props.environmentId),
              threadId: String(props.senderThreadId),
            });
          }}
        >
          <SymbolView
            name="bubble.left.and.bubble.right"
            size={14}
            weight="medium"
            tintColorClassName="accent-user-bubble-foreground-muted"
            type="monochrome"
          />
          <Text
            numberOfLines={1}
            className="shrink font-t3-medium text-sm text-user-bubble-foreground-muted underline"
          >
            {label}
          </Text>
        </Pressable>
        <Pressable
          accessibilityRole="button"
          accessibilityLabel={gt`${{ label }}: ${{ summary: props.summary }}`}
          accessibilityHint={
            props.expanded
              ? gt`Double tap to hide the message.`
              : gt`Double tap to show the message.`
          }
          accessibilityState={{ expanded: props.expanded }}
          hitSlop={4}
          className="min-w-0 flex-1 flex-row items-center gap-1.5"
          onPress={() => {
            void Haptics.selectionAsync();
            props.onToggle();
          }}
        >
          <Text numberOfLines={1} className="min-w-0 flex-1 text-sm text-user-bubble-foreground">
            {props.summary}
          </Text>
          <ThreadDisclosureChevron
            expanded={props.expanded}
            collapsedDirection="down"
            size={11}
            tintColor={props.iconSubtleColor}
          />
        </Pressable>
      </View>
    );
  }
  return (
    <Pressable
      accessibilityRole="button"
      accessibilityLabel={gt`${{ label }}: ${{ summary: props.summary }}`}
      accessibilityHint={
        props.expanded ? gt`Double tap to hide the message.` : gt`Double tap to show the message.`
      }
      accessibilityState={{ expanded: props.expanded }}
      hitSlop={4}
      className="min-h-10 flex-row items-center gap-1.5 px-3.5 py-2"
      onPress={() => {
        void Haptics.selectionAsync();
        props.onToggle();
      }}
    >
      <SymbolView
        name="bubble.left.and.bubble.right"
        size={14}
        weight="medium"
        tintColorClassName="accent-user-bubble-foreground-muted"
        type="monochrome"
      />
      <Text
        numberOfLines={1}
        className="max-w-[50%] shrink-0 font-t3-medium text-sm text-user-bubble-foreground-muted"
      >
        {label}
      </Text>
      <Text numberOfLines={1} className="min-w-0 shrink text-sm text-user-bubble-foreground">
        {props.summary}
      </Text>
      <ThreadDisclosureChevron
        expanded={props.expanded}
        collapsedDirection="down"
        size={11}
        tintColor={props.iconSubtleColor}
      />
    </Pressable>
  );
}
