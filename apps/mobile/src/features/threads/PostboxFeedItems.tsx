import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import {
  postboxDeliveryModeLabel,
  postboxStatusLabel,
  resolvePostboxDisplayParts,
} from "@t3tools/client-runtime/state/postbox";
import type { PostboxMailItem } from "@t3tools/contracts/agentCity";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type {
  PostboxMessageAttribution,
  PostboxMessageDeliveryMode,
} from "@t3tools/contracts/composerContext";
import { T, useGT, useMessages, Var } from "gt-react-native";
import { useState, type ReactNode } from "react";
import { Pressable, StyleSheet, View } from "react-native";

import { SymbolView, type AppSymbolName } from "../../components/ui/AppSymbol";
import { AppText as Text } from "../../components/ui/AppText";
import { useQuietThreadShell } from "../../state/entities";
import { useOpenLinkedThread } from "./useOpenLinkedThread";

function deliveryModeAppearance(mode: PostboxMessageDeliveryMode): {
  readonly icon: AppSymbolName;
  readonly borderColor: string;
  readonly backgroundColor: string;
  readonly badgeBackground: string;
  readonly accentColor: string;
} {
  switch (mode) {
    case "summary":
      return {
        icon: "doc.text",
        borderColor: "rgba(217, 119, 6, 0.42)",
        backgroundColor: "rgba(245, 158, 11, 0.08)",
        badgeBackground: "rgba(245, 158, 11, 0.16)",
        accentColor: "#b45309",
      };
    case "quoted":
      return {
        icon: "doc",
        borderColor: "rgba(2, 132, 199, 0.42)",
        backgroundColor: "rgba(14, 165, 233, 0.08)",
        badgeBackground: "rgba(14, 165, 233, 0.16)",
        accentColor: "#0369a1",
      };
    case "passthrough":
      return {
        icon: "arrow.uturn.forward",
        borderColor: "rgba(79, 70, 229, 0.42)",
        backgroundColor: "rgba(99, 102, 241, 0.08)",
        badgeBackground: "rgba(99, 102, 241, 0.16)",
        accentColor: "#4338ca",
      };
    case "escalated":
      return {
        icon: "exclamationmark.triangle",
        borderColor: "rgba(220, 38, 38, 0.42)",
        backgroundColor: "rgba(239, 68, 68, 0.08)",
        badgeBackground: "rgba(239, 68, 68, 0.16)",
        accentColor: "#dc2626",
      };
    case "redirected":
      return {
        icon: "arrow.up.right",
        borderColor: "rgba(100, 116, 139, 0.42)",
        backgroundColor: "rgba(148, 163, 184, 0.08)",
        badgeBackground: "rgba(148, 163, 184, 0.16)",
        accentColor: "#475569",
      };
  }
}

function SenderThreadLink(props: {
  readonly environmentId: EnvironmentId;
  readonly senderThreadId: ThreadId | null;
  readonly fallbackLabel: string;
  readonly onOpenThread: (threadId: ThreadId) => void;
}) {
  const shell = useQuietThreadShell(
    props.senderThreadId === null
      ? null
      : scopeThreadRef(props.environmentId, props.senderThreadId),
  );
  const { senderLabel: label } = resolvePostboxDisplayParts({
    senderShellTitle: shell?.title,
    fallbackSenderLabel: props.fallbackLabel,
  });
  if (props.senderThreadId === null) {
    return (
      <Text textRole="footnote" className="font-t3-bold text-foreground">
        {label}
      </Text>
    );
  }
  const targetId = props.senderThreadId;
  return (
    <Pressable
      accessibilityRole="link"
      onPress={() => props.onOpenThread(targetId)}
      hitSlop={6}
      className="active:opacity-70"
    >
      <Text textRole="footnote" className="font-t3-bold text-foreground underline">
        {label}
      </Text>
    </Pressable>
  );
}

export function MobilePostboxDeliveredBubble(props: {
  readonly environmentId: EnvironmentId;
  readonly postbox: PostboxMessageAttribution;
  readonly fallbackText: string;
  readonly timestampLabel: string;
  readonly bubbleMaxWidth: number | `${number}%`;
  readonly note?: ReactNode;
}) {
  const gt = useGT();
  const m = useMessages();
  const openLinkedThread = useOpenLinkedThread();
  const appearance = deliveryModeAppearance(props.postbox.deliveryMode);
  const modeLabel = postboxDeliveryModeLabel(props.postbox.deliveryMode, m);
  const { displayBody, quotedSpans } = resolvePostboxDisplayParts({
    fallbackSenderLabel: props.postbox.senderLabel,
    postbox: props.postbox,
    fallbackText: props.fallbackText,
  });
  const openThread = (threadId: ThreadId) =>
    openLinkedThread({ environmentId: props.environmentId, threadId });

  return (
    <View
      className="my-1.5 items-end"
      testID={`postbox-delivered-bubble-${props.postbox.messageId}`}
    >
      <View
        style={[
          styles.deliveredBubble,
          {
            maxWidth: props.bubbleMaxWidth,
            borderColor: appearance.borderColor,
            backgroundColor: appearance.backgroundColor,
          },
        ]}
      >
        <View className="flex-row flex-wrap items-center gap-1.5 border-b border-border/50 px-3 py-2">
          <SymbolView name="envelope" size={14} tintColor={appearance.accentColor} />
          <SenderThreadLink
            environmentId={props.environmentId}
            senderThreadId={props.postbox.senderThreadId}
            fallbackLabel={props.postbox.senderLabel}
            onOpenThread={openThread}
          />
          <View
            style={[
              styles.modePill,
              {
                borderColor: appearance.borderColor,
                backgroundColor: appearance.badgeBackground,
              },
            ]}
          >
            <SymbolView name={appearance.icon} size={11} tintColor={appearance.accentColor} />
            <Text
              textRole="label"
              style={{ color: appearance.accentColor }}
              className="text-[11px] font-medium"
            >
              {modeLabel}
            </Text>
          </View>
          <View className="ml-auto flex-row items-center gap-1.5">
            {props.postbox.triageForkThreadId !== null ? (
              <Pressable
                accessibilityRole="button"
                accessibilityLabel={gt`Open Postbox triage fork`}
                hitSlop={6}
                onPress={() => {
                  if (props.postbox.triageForkThreadId !== null) {
                    openThread(props.postbox.triageForkThreadId);
                  }
                }}
                className="flex-row items-center gap-1 rounded-md border border-border/60 bg-background/60 px-1.5 py-0.5 active:opacity-70"
              >
                <SymbolView
                  name="arrow.triangle.branch"
                  size={11}
                  tintColor={appearance.accentColor}
                />
                <Text textRole="label" className="text-[11px] text-foreground-muted">
                  <T>Fork</T>
                </Text>
              </Pressable>
            ) : null}
          </View>
        </View>

        <View className="gap-2 px-3 py-2.5">
          {props.postbox.subject ? (
            <Text textRole="footnote" className="font-t3-bold text-foreground">
              {props.postbox.subject}
            </Text>
          ) : null}
          {props.postbox.deliveryMode === "quoted" && quotedSpans.length > 0 ? (
            <View className="gap-1.5">
              {props.postbox.compactSummary ? (
                <Text textRole="body" className="text-foreground">
                  {props.postbox.compactSummary}
                </Text>
              ) : null}
              {quotedSpans.map((quote) => (
                <View
                  key={`${props.postbox.messageId}-quote-${quote}`}
                  style={[styles.quoteBlock, { borderLeftColor: appearance.borderColor }]}
                >
                  <Text textRole="footnote" className="italic text-foreground/90">
                    “{quote}”
                  </Text>
                </View>
              ))}
            </View>
          ) : (
            <Text textRole="body" className="text-foreground">
              {displayBody}
            </Text>
          )}
        </View>
      </View>

      <View className="mt-1 flex-row items-center gap-2 pr-1">
        <Text textRole="label" className="text-[11px] text-foreground-muted">
          <T>Handled by Postbox</T>
        </Text>
        <Text textRole="label" className="text-[11px] text-foreground-muted">
          {props.timestampLabel}
        </Text>
      </View>
      {props.note ? <View className="mt-0.5 items-end">{props.note}</View> : null}
    </View>
  );
}

export function MobilePostboxEscalationCard(props: {
  readonly environmentId: EnvironmentId;
  readonly item: PostboxMailItem;
}) {
  const gt = useGT();
  const openLinkedThread = useOpenLinkedThread();
  const { escalationTargetThreadId: targetThreadId } = resolvePostboxDisplayParts({
    fallbackSenderLabel: props.item.senderTitle,
    item: props.item,
  });
  const openThread = (threadId: ThreadId) =>
    openLinkedThread({ environmentId: props.environmentId, threadId });

  return (
    <View className="my-1.5 items-end" testID={`postbox-escalation-card-${props.item.id}`}>
      <View style={styles.escalationCard}>
        <View className="flex-row items-center justify-between gap-2">
          <View className="min-w-0 flex-1 flex-row flex-wrap items-center gap-1.5">
            <SymbolView name="exclamationmark.triangle" size={14} tintColor="#dc2626" />
            <Text textRole="footnote" className="font-t3-bold text-foreground">
              <T>Postbox escalated from</T>
            </Text>
            <SenderThreadLink
              environmentId={props.environmentId}
              senderThreadId={props.item.fromThreadId}
              fallbackLabel={props.item.senderTitle}
              onOpenThread={openThread}
            />
          </View>
          {props.item.triageForkThreadId !== null ? (
            <Pressable
              accessibilityRole="button"
              accessibilityLabel={gt`Open Postbox triage fork`}
              hitSlop={6}
              onPress={() => {
                if (props.item.triageForkThreadId !== null) {
                  openThread(props.item.triageForkThreadId);
                }
              }}
              className="rounded-md border border-border/60 bg-background/60 p-1 active:opacity-70"
            >
              <SymbolView name="arrow.triangle.branch" size={12} tintColor="#dc2626" />
            </Pressable>
          ) : null}
        </View>
        {props.item.triageReason || props.item.compactSummary ? (
          <Text textRole="footnote" numberOfLines={2} className="mt-1.5 text-foreground-muted">
            {props.item.triageReason ?? props.item.compactSummary}
          </Text>
        ) : null}
        {targetThreadId !== null ? (
          <Pressable
            accessibilityRole="button"
            onPress={() => openThread(targetThreadId)}
            className="mt-2 self-start flex-row items-center gap-1 rounded-lg bg-destructive/15 px-2.5 py-1.5 active:opacity-70"
          >
            <Text textRole="label" className="font-t3-bold text-destructive">
              <T>Open escalation thread</T>
            </Text>
            <SymbolView name="arrow.up.right" size={12} tintColor="#dc2626" />
          </Pressable>
        ) : null}
      </View>
    </View>
  );
}

export function MobilePostboxProcessingBubble(props: {
  readonly environmentId: EnvironmentId;
  readonly item: PostboxMailItem;
}) {
  const gt = useGT();
  const m = useMessages();
  const openLinkedThread = useOpenLinkedThread();
  const [expanded, setExpanded] = useState(false);
  const openThread = (threadId: ThreadId) =>
    openLinkedThread({ environmentId: props.environmentId, threadId });
  const livePreview = props.item.livePreview;
  const statusLabel = postboxStatusLabel(props.item.status, m);

  return (
    <View className="my-1.5 items-end" testID={`postbox-processing-bubble-${props.item.id}`}>
      <View style={styles.processingBubble}>
        <Pressable
          accessibilityRole="button"
          accessibilityState={{ expanded }}
          onPress={() => setExpanded((current) => !current)}
          className="flex-row items-center gap-2 px-3 py-2.5 active:opacity-75"
        >
          <SymbolView name="envelope.badge" size={15} tintColor="#0284c7" />
          <View className="min-w-0 flex-1">
            <Text textRole="footnote" className="font-medium text-foreground">
              <T>
                Message received from <Var>{props.item.senderTitle}</Var>: processing
              </T>
            </Text>
            {!expanded && livePreview ? (
              <Text
                textRole="label"
                numberOfLines={1}
                className="mt-0.5 text-[11px] text-foreground-muted"
              >
                {livePreview.activeToolLabel
                  ? `${livePreview.activeToolLabel}: ${livePreview.summary}`
                  : livePreview.summary}
              </Text>
            ) : null}
          </View>
          <SymbolView
            name={expanded ? "chevron.up" : "chevron.down"}
            size={13}
            tintColor="#64748b"
          />
        </Pressable>

        {expanded ? (
          <View className="gap-2 border-t border-border/50 px-3 py-2.5">
            <View className="flex-row flex-wrap items-center gap-1.5">
              <Text textRole="label" className="text-foreground-muted">
                <T>From</T>
              </Text>
              <SenderThreadLink
                environmentId={props.environmentId}
                senderThreadId={props.item.fromThreadId}
                fallbackLabel={props.item.senderTitle}
                onOpenThread={openThread}
              />
              <Text textRole="label" className="ml-auto text-[11px] text-foreground-muted">
                {statusLabel}
              </Text>
            </View>

            <View className="rounded-lg border border-border/60 bg-background/70 px-2.5 py-2">
              <Text textRole="label" className="font-medium text-foreground-muted">
                {livePreview?.activeToolLabel ??
                  gt`Postbox triage agent is reviewing this message…`}
              </Text>
              {livePreview?.summary ? (
                <Text textRole="footnote" numberOfLines={3} className="mt-1 text-foreground">
                  {livePreview.summary}
                </Text>
              ) : null}
            </View>

            {props.item.triageForkThreadId !== null ? (
              <Pressable
                accessibilityRole="button"
                onPress={() => {
                  if (props.item.triageForkThreadId !== null) {
                    openThread(props.item.triageForkThreadId);
                  }
                }}
                className="self-start flex-row items-center gap-1.5 rounded-lg border border-border/70 bg-background px-2.5 py-1.5 active:opacity-70"
              >
                <SymbolView name="arrow.triangle.branch" size={12} tintColor="#0284c7" />
                <Text textRole="label" className="font-medium text-foreground">
                  <T>Open triage fork</T>
                </Text>
              </Pressable>
            ) : null}
          </View>
        ) : null}
      </View>
    </View>
  );
}

export function MobilePostboxTimelineOverlay(props: {
  readonly environmentId: EnvironmentId;
  readonly processingItems: ReadonlyArray<PostboxMailItem>;
  readonly escalatedItems: ReadonlyArray<PostboxMailItem>;
}) {
  if (props.processingItems.length === 0 && props.escalatedItems.length === 0) {
    return null;
  }
  return (
    <View className="py-1" testID="postbox-timeline-overlay">
      {props.escalatedItems.map((item) => (
        <MobilePostboxEscalationCard
          key={`esc:${item.id}`}
          environmentId={props.environmentId}
          item={item}
        />
      ))}
      {props.processingItems.map((item) => (
        <MobilePostboxProcessingBubble
          key={`proc:${item.id}`}
          environmentId={props.environmentId}
          item={item}
        />
      ))}
    </View>
  );
}

const styles = StyleSheet.create({
  deliveredBubble: {
    width: "100%",
    borderRadius: 18,
    borderWidth: 1,
    overflow: "hidden",
  },
  modePill: {
    flexDirection: "row",
    alignItems: "center",
    gap: 4,
    borderRadius: 999,
    borderWidth: StyleSheet.hairlineWidth,
    paddingHorizontal: 7,
    paddingVertical: 2,
  },
  quoteBlock: {
    borderLeftWidth: 2,
    paddingLeft: 10,
    paddingVertical: 2,
  },
  escalationCard: {
    width: "100%",
    maxWidth: "88%",
    borderRadius: 16,
    borderWidth: 1,
    borderColor: "rgba(220, 38, 38, 0.35)",
    backgroundColor: "rgba(239, 68, 68, 0.07)",
    paddingHorizontal: 12,
    paddingVertical: 10,
  },
  processingBubble: {
    width: "100%",
    maxWidth: "88%",
    borderRadius: 16,
    borderWidth: 1,
    borderStyle: "dashed",
    borderColor: "rgba(2, 132, 199, 0.45)",
    backgroundColor: "rgba(14, 165, 233, 0.06)",
    overflow: "hidden",
  },
});
