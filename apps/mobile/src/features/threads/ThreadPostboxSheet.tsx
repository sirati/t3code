import { useAtomValue } from "@effect/atom-react";
import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import {
  postboxDeliveryModeLabel,
  postboxStatusLabel,
  resolvePostboxDisplayParts,
} from "@t3tools/client-runtime/state/postbox";
import type { PostboxMailItem } from "@t3tools/contracts/agentCity";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { part, plural, T, useGT, useMessages } from "gt-react-native";
import { use, useState } from "react";
import { Pressable, ScrollView, StyleSheet, View } from "react-native";
import { useSafeAreaInsets } from "react-native-safe-area-context";

import { AppBar } from "../../components/ui/AppBar";
import { SymbolView } from "../../components/ui/AppSymbol";
import { AppText as Text } from "../../components/ui/AppText";
import { ScreenContent } from "../../components/ui/ScreenContent";
import { SheetHeader } from "../../components/ui/SheetHeader";
import { SheetPane } from "../../components/ui/SheetPane";
import { postboxEnvironment } from "../../state/agent-city";
import { useQuietThreadShell } from "../../state/entities";
import { InspectorSheetContext } from "../layout/workspace-inspector-sheet";
import { useOpenLinkedThread } from "./useOpenLinkedThread";

function formatItemTimestamp(iso: string): string {
  const date = new Date(iso);
  if (Number.isNaN(date.getTime())) return iso;
  return date.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });
}

function statusAccentColor(status: PostboxMailItem["status"]): string {
  switch (status) {
    case "processing":
      return "#0284c7";
    case "delivered":
      return "#059669";
    case "escalated":
      return "#dc2626";
    case "replied":
      return "#4f46e5";
    case "held":
      return "#b45309";
    case "dismissed":
      return "#64748b";
  }
}

function PostboxFeedMessageCard(props: {
  readonly environmentId: EnvironmentId;
  readonly item: PostboxMailItem;
  readonly onOpenThread: (threadId: ThreadId) => void;
}) {
  const gt = useGT();
  const m = useMessages();
  const [detailsOpen, setDetailsOpen] = useState(false);
  const senderShell = useQuietThreadShell(
    props.item.fromThreadId === null
      ? null
      : scopeThreadRef(props.environmentId, props.item.fromThreadId),
  );
  const { senderLabel: senderName, sentToAgentText: sentBackText } = resolvePostboxDisplayParts({
    senderShellTitle: senderShell?.title,
    fallbackSenderLabel: props.item.senderTitle,
    item: props.item,
  });
  const statusLabel = postboxStatusLabel(props.item.status, m);
  const modeLabel =
    props.item.deliveryMode === null ? null : postboxDeliveryModeLabel(props.item.deliveryMode, m);
  const accent = statusAccentColor(props.item.status);

  return (
    <View style={styles.card} testID={`postbox-view-item-${props.item.id}`}>
      <View className="flex-row items-center justify-between gap-2">
        <View className="min-w-0 flex-1 flex-row items-center gap-1.5">
          {props.item.fromThreadId !== null ? (
            <Pressable
              accessibilityRole="link"
              onPress={() => {
                if (props.item.fromThreadId !== null) {
                  props.onOpenThread(props.item.fromThreadId);
                }
              }}
              className="active:opacity-70"
            >
              <Text
                textRole="footnote"
                numberOfLines={1}
                className="font-t3-bold text-foreground underline"
              >
                {senderName}
              </Text>
            </Pressable>
          ) : (
            <Text textRole="footnote" numberOfLines={1} className="font-t3-bold text-foreground">
              {senderName}
            </Text>
          )}
          <Text textRole="label" className="text-[11px] text-foreground-muted">
            {formatItemTimestamp(props.item.createdAt)}
          </Text>
        </View>
        <View style={[styles.statusBadge, { borderColor: accent }]}>
          <Text textRole="label" style={{ color: accent }} className="text-[11px] font-medium">
            {statusLabel}
          </Text>
        </View>
      </View>

      {props.item.subject ? (
        <Text textRole="footnote" className="mt-1.5 font-t3-bold text-foreground">
          {props.item.subject}
        </Text>
      ) : null}

      <Text textRole="body" className="mt-1.5 text-foreground">
        {props.item.rawBody}
      </Text>

      {props.item.status === "processing" && props.item.livePreview ? (
        <View className="mt-2 rounded-lg border border-border/60 bg-background/60 px-2.5 py-2">
          {props.item.livePreview.activeToolLabel ? (
            <Text textRole="label" className="font-medium text-foreground-muted">
              {props.item.livePreview.activeToolLabel}
            </Text>
          ) : null}
          <Text textRole="footnote" numberOfLines={2} className="mt-0.5 text-foreground">
            {props.item.livePreview.summary}
          </Text>
        </View>
      ) : null}

      <View className="mt-2.5 border-t border-border/50 pt-2">
        <Pressable
          accessibilityRole="button"
          accessibilityState={{ expanded: detailsOpen }}
          onPress={() => setDetailsOpen((open) => !open)}
          className="flex-row items-center gap-1.5 py-0.5 active:opacity-70"
          testID={`postbox-handling-toggle-${props.item.id}`}
        >
          <SymbolView
            name={detailsOpen ? "chevron.up" : "chevron.down"}
            size={13}
            tintColor="#64748b"
          />
          <Text textRole="label" className="font-medium text-foreground-muted">
            <T>Handling details</T>
          </Text>
          {modeLabel ? (
            <Text textRole="label" className="ml-auto text-[11px] text-foreground-muted">
              {modeLabel}
            </Text>
          ) : null}
        </Pressable>

        {detailsOpen ? (
          <View className="mt-2 gap-2.5" testID={`postbox-handling-details-${props.item.id}`}>
            <View className="gap-0.5">
              <Text textRole="label" className="font-t3-bold text-foreground-muted">
                <T>Decision</T>
              </Text>
              <Text textRole="footnote" className="text-foreground">
                {modeLabel ?? statusLabel}
                {props.item.triageReason ? `: ${props.item.triageReason}` : ""}
              </Text>
            </View>

            {sentBackText ? (
              <View className="gap-0.5">
                <Text textRole="label" className="font-t3-bold text-foreground-muted">
                  <T>Sent to agent</T>
                </Text>
                <View className="rounded-lg border border-border/60 bg-background/60 px-2.5 py-2">
                  <Text textRole="footnote" className="text-foreground">
                    {sentBackText}
                  </Text>
                </View>
              </View>
            ) : null}

            {props.item.replyToSenderText ? (
              <View className="gap-0.5">
                <Text textRole="label" className="font-t3-bold text-foreground-muted">
                  <T>Reply sent to sender</T>
                </Text>
                <View className="rounded-lg border border-border/60 bg-background/60 px-2.5 py-2">
                  <Text textRole="footnote" className="text-foreground">
                    {props.item.replyToSenderText}
                  </Text>
                </View>
              </View>
            ) : null}

            {props.item.actions.length > 0 ? (
              <View className="gap-1">
                <Text textRole="label" className="font-t3-bold text-foreground-muted">
                  <T>Actions taken</T>
                </Text>
                {props.item.actions.map((action) => (
                  <View
                    key={`${props.item.id}-${action.kind}-${action.label}-${action.detail ?? ""}`}
                    className="flex-row items-start gap-1.5"
                  >
                    <Text textRole="footnote" className="text-foreground-muted">
                      •
                    </Text>
                    <View className="min-w-0 flex-1">
                      <Text textRole="footnote" className="font-medium text-foreground">
                        {action.label}
                      </Text>
                      {action.detail ? (
                        <Text textRole="label" className="text-foreground-muted">
                          {action.detail}
                        </Text>
                      ) : null}
                    </View>
                  </View>
                ))}
              </View>
            ) : null}

            <View className="flex-row flex-wrap items-center gap-2 pt-0.5">
              {props.item.triageForkThreadId !== null ? (
                <Pressable
                  accessibilityRole="button"
                  onPress={() => {
                    if (props.item.triageForkThreadId !== null) {
                      props.onOpenThread(props.item.triageForkThreadId);
                    }
                  }}
                  className="flex-row items-center gap-1.5 rounded-lg border border-border/70 bg-background px-2.5 py-1.5 active:opacity-70"
                >
                  <SymbolView name="arrow.triangle.branch" size={12} tintColor="#64748b" />
                  <Text textRole="label" className="font-medium text-foreground">
                    {gt`Open triage fork`}
                  </Text>
                </Pressable>
              ) : null}
              {props.item.escalationThreadId !== null ? (
                <Pressable
                  accessibilityRole="button"
                  onPress={() => {
                    if (props.item.escalationThreadId !== null) {
                      props.onOpenThread(props.item.escalationThreadId);
                    }
                  }}
                  className="flex-row items-center gap-1.5 rounded-lg bg-destructive/12 px-2.5 py-1.5 active:opacity-70"
                >
                  <SymbolView name="exclamationmark.triangle" size={12} tintColor="#dc2626" />
                  <Text textRole="label" className="font-medium text-destructive">
                    <T>Open escalation</T>
                  </Text>
                </Pressable>
              ) : null}
              {props.item.redirectedToThreadId !== null ? (
                <Pressable
                  accessibilityRole="button"
                  onPress={() => {
                    if (props.item.redirectedToThreadId !== null) {
                      props.onOpenThread(props.item.redirectedToThreadId);
                    }
                  }}
                  className="flex-row items-center gap-1.5 rounded-lg border border-border/70 bg-background px-2.5 py-1.5 active:opacity-70"
                >
                  <SymbolView name="arrow.up.right" size={12} tintColor="#64748b" />
                  <Text textRole="label" className="font-medium text-foreground">
                    <T>Open redirected thread</T>
                  </Text>
                </Pressable>
              ) : null}
            </View>
          </View>
        ) : null}
      </View>
    </View>
  );
}

export function ThreadPostboxSheet(props: {
  readonly environmentId: EnvironmentId;
  readonly threadId: ThreadId;
  readonly presentation?: "inspector" | "sheet";
  readonly onClose?: () => void;
}) {
  const gt = useGT();
  const insets = useSafeAreaInsets();
  const openLinkedThread = useOpenLinkedThread();
  const closeInspectorSheet = use(InspectorSheetContext);
  const state = useAtomValue(postboxEnvironment.stateAtom(props.environmentId, props.threadId));
  const items = state?.items ?? [];
  const processingCount = state?.processingCount ?? 0;
  const totalCount = state?.totalCount ?? items.length;

  const openThread = (targetThreadId: ThreadId) => {
    closeInspectorSheet?.();
    props.onClose?.();
    openLinkedThread({ environmentId: props.environmentId, threadId: targetThreadId });
  };

  const subtitle =
    processingCount > 0
      ? gt`${plural(
          { count: processingCount },
          {
            one: part`${{ count: processingCount }} processing`,
            other: part`${{ count: processingCount }} processing`,
          },
        )}`
      : totalCount > 0
        ? gt`${plural(
            { count: totalCount },
            {
              one: part`${{ count: totalCount }} message`,
              other: part`${{ count: totalCount }} messages`,
            },
          )}`
        : undefined;

  const content = (
    <ScrollView
      contentInsetAdjustmentBehavior="automatic"
      contentContainerStyle={{
        paddingHorizontal: 16,
        paddingTop: 12,
        paddingBottom: Math.max(insets.bottom, 20) + 12,
        gap: 12,
      }}
    >
      {items.length === 0 ? (
        <View className="items-center justify-center py-12">
          <SymbolView name="envelope" size={28} tintColor="#64748b" />
          <Text textRole="footnote" className="mt-3 font-t3-bold text-foreground">
            <T>No mail received yet</T>
          </Text>
          <Text textRole="footnote" className="mt-1 text-center text-foreground-muted">
            <T>Incoming inter-agent messages handled by this mailbox appear here one at a time.</T>
          </Text>
        </View>
      ) : (
        items.map((item) => (
          <PostboxFeedMessageCard
            key={item.id}
            environmentId={props.environmentId}
            item={item}
            onOpenThread={openThread}
          />
        ))
      )}
    </ScrollView>
  );

  if (props.presentation === "inspector") {
    return (
      <SheetPane surface="screen">
        <AppBar title={gt`Mailbox agent`} subtitle={subtitle} />
        <ScreenContent insetHorizontal>{content}</ScreenContent>
      </SheetPane>
    );
  }

  return (
    <View collapsable={false} className="flex-1 bg-sheet">
      <SheetHeader
        title={gt`Mailbox agent`}
        subtitle={subtitle}
        onClose={props.onClose ?? (() => closeInspectorSheet?.())}
      />
      <ScreenContent>{content}</ScreenContent>
    </View>
  );
}

const styles = StyleSheet.create({
  card: {
    borderRadius: 16,
    borderWidth: StyleSheet.hairlineWidth,
    borderColor: "rgba(148, 163, 184, 0.35)",
    paddingHorizontal: 14,
    paddingVertical: 12,
  },
  statusBadge: {
    borderRadius: 999,
    borderWidth: StyleSheet.hairlineWidth,
    paddingHorizontal: 8,
    paddingVertical: 2,
  },
});
