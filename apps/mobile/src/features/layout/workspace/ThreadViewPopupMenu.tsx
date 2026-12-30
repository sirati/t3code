import { DEFAULT_THREAD_VIEW_ID, type ThreadView } from "@t3tools/contracts/threadViews";
import type { T3WorkspaceProfileId } from "@t3tools/contracts/workspaceProfileId";
import {
  getConcreteWorkspaceProfiles,
  isEverythingWorkspaceId,
  type T3WorkspaceProfile,
} from "@t3tools/contracts/workspaceProfiles";
import * as Haptics from "expo-haptics";
import { useGT } from "gt-react-native";
import { useEffect, useRef, useState } from "react";
import {
  BackHandler,
  Platform,
  Pressable,
  ScrollView,
  StyleSheet,
  useWindowDimensions,
  View,
  type LayoutChangeEvent,
  type ViewInstance,
} from "react-native";
import { useSafeAreaInsets } from "react-native-safe-area-context";

import { SymbolView } from "../../../components/ui/AppSymbol";
import { AppText as Text } from "../../../components/ui/AppText";
import { cn } from "../../../lib/cn";
import { useStableCallback } from "../../../lib/useStableCallback";
import { ThreadGroupIcon } from "../../threads/ThreadGroupEditSheet";
import { registerThreadViewPopupGestureController } from "./threadViewPopupController";
import { useAppearancePreferences } from "../../settings/appearance/AppearancePreferencesProvider";
import {
  computeThreadViewPopupFrame,
  getThreadViewPopupActions,
  resolvePopupMenuHit,
  resolvePopupReleaseOutcome,
  viewPopupTargetId,
  type PopupPoint,
  type PopupRect,
  type ThreadViewPopupAnchor,
  type ThreadViewPopupTarget,
  type ThreadViewPopupTargetBox,
} from "./threadViewPopupGeometry";

interface LocalLayoutRect {
  readonly x: number;
  readonly y: number;
  readonly width: number;
  readonly height: number;
}

export interface ThreadViewPopupMenuProps {
  readonly views: ReadonlyArray<ThreadView>;
  readonly activeView: ThreadView;
  readonly workspaces?: ReadonlyArray<T3WorkspaceProfile>;
  readonly activeWorkspace?: T3WorkspaceProfile;
  readonly onSelectWorkspace?: (workspaceId: T3WorkspaceProfileId) => void;
  readonly onManageWorkspaces?: () => void;
  readonly anchor: ThreadViewPopupAnchor | null;
  readonly gestureActive: boolean;
  readonly initialPointer: PopupPoint | null;
  readonly onSelectView: (viewId: string) => void;
  readonly onEditCurrentView: () => void;
  readonly onNewView: () => void;
  readonly onKeepOpenAfterGesture: () => void;
  readonly onClose: () => void;
}

function triggerSelectionHaptic() {
  void Haptics.selectionAsync().catch(() => {});
}

export function ThreadViewPopupMenu(props: ThreadViewPopupMenuProps) {
  const { views, activeView, anchor, gestureActive, initialPointer, onClose } = props;
  const gt = useGT();
  const insets = useSafeAreaInsets();
  const window = useWindowDimensions();
  const { themeAppearance } = useAppearancePreferences();

  const [hoveredTargetId, setHoveredTargetId] = useState<string | null>(null);
  const hoveredTargetRef = useRef<ThreadViewPopupTarget | null>(null);
  const latestPointerRef = useRef<PopupPoint | null>(initialPointer);

  const overlayRef = useRef<ViewInstance>(null);
  const cardRef = useRef<ViewInstance>(null);
  const overlayOriginRef = useRef<PopupPoint>({ x: 0, y: 0 });
  const cardLocalLayoutRef = useRef<LocalLayoutRect | null>(null);
  const cardWindowOriginRef = useRef<PopupPoint | null>(null);
  const actionRowLayoutRef = useRef<LocalLayoutRect | null>(null);
  const listContainerLayoutRef = useRef<LocalLayoutRect | null>(null);
  const listScrollOffsetRef = useRef(0);
  const actionLayoutsRef = useRef<Map<string, LocalLayoutRect>>(new Map());
  const viewRowLayoutsRef = useRef<Map<string, LocalLayoutRect>>(new Map());
  const targetBoxesRef = useRef<ReadonlyArray<ThreadViewPopupTargetBox>>([]);

  const canEditCurrent = activeView.id !== DEFAULT_THREAD_VIEW_ID;
  const [editAction, newAction] = getThreadViewPopupActions(canEditCurrent);
  const showWorkspacesStrip =
    props.workspaces !== undefined &&
    props.activeWorkspace !== undefined &&
    props.onSelectWorkspace !== undefined &&
    (getConcreteWorkspaceProfiles(props.workspaces).length > 1 ||
      isEverythingWorkspaceId(props.activeWorkspace.id));

  const estimatedHeight = Math.min(
    380,
    56 + (showWorkspacesStrip ? 44 : 0) + views.length * 46 + 16,
  );
  const frame = computeThreadViewPopupFrame({
    anchor,
    windowWidth: window.width,
    windowHeight: window.height,
    insets,
    estimatedHeight,
  });

  const getCardOrigin = useStableCallback((): PopupPoint | null => {
    if (cardWindowOriginRef.current !== null) {
      return cardWindowOriginRef.current;
    }
    const cardLocal = cardLocalLayoutRef.current;
    if (cardLocal === null) return null;
    return {
      x: overlayOriginRef.current.x + cardLocal.x,
      y: overlayOriginRef.current.y + cardLocal.y,
    };
  });

  const applyHitAtPoint = useStableCallback((point: PopupPoint | null) => {
    const hit = resolvePopupMenuHit(point, targetBoxesRef.current);
    const nextId = hit?.id ?? null;
    const prevId = hoveredTargetRef.current?.id ?? null;
    hoveredTargetRef.current = hit;
    if (nextId !== prevId) {
      setHoveredTargetId(nextId);
      if (nextId !== null) {
        triggerSelectionHaptic();
      }
    }
  });

  const rebuildTargetBoxes = useStableCallback(
    (currentViews: ReadonlyArray<ThreadView>, allowEditCurrent: boolean) => {
      const cardOrigin = getCardOrigin();
      if (cardOrigin === null) {
        targetBoxesRef.current = [];
        return;
      }

      const boxes: ThreadViewPopupTargetBox[] = [];
      const actionRow = actionRowLayoutRef.current;
      if (actionRow !== null) {
        const editLayout = actionLayoutsRef.current.get("action:edit-current");
        if (editLayout !== undefined) {
          const rect: PopupRect = {
            x: cardOrigin.x + actionRow.x + editLayout.x,
            y: cardOrigin.y + actionRow.y + editLayout.y,
            width: editLayout.width,
            height: editLayout.height,
          };
          boxes.push({
            target: { kind: "edit-current", id: "action:edit-current" },
            rect,
            disabled: !allowEditCurrent,
          });
        }
        const newLayout = actionLayoutsRef.current.get("action:new-view");
        if (newLayout !== undefined) {
          const rect: PopupRect = {
            x: cardOrigin.x + actionRow.x + newLayout.x,
            y: cardOrigin.y + actionRow.y + newLayout.y,
            width: newLayout.width,
            height: newLayout.height,
          };
          boxes.push({
            target: { kind: "new-view", id: "action:new-view" },
            rect,
          });
        }
      }

      const listContainer = listContainerLayoutRef.current;
      if (listContainer !== null) {
        const scrollY = listScrollOffsetRef.current;
        for (const view of currentViews) {
          const rowLayout = viewRowLayoutsRef.current.get(view.id);
          if (rowLayout === undefined) continue;
          const rect: PopupRect = {
            x: cardOrigin.x + listContainer.x + rowLayout.x,
            y: cardOrigin.y + listContainer.y + rowLayout.y - scrollY,
            width: rowLayout.width,
            height: rowLayout.height,
          };
          boxes.push({
            target: {
              kind: "view",
              id: viewPopupTargetId(view.id),
              viewId: view.id,
            },
            rect,
          });
        }
      }

      targetBoxesRef.current = boxes;
      if (gestureActive && latestPointerRef.current !== null) {
        applyHitAtPoint(latestPointerRef.current);
      }
    },
  );

  const handlePointerMove = useStableCallback((point: PopupPoint) => {
    latestPointerRef.current = point;
    applyHitAtPoint(point);
  });

  const handleGestureRelease = useStableCallback(
    (point: PopupPoint | null, _cancelled: boolean) => {
      const finalPoint = point ?? latestPointerRef.current;
      latestPointerRef.current = null;
      const finalHit =
        finalPoint !== null
          ? resolvePopupMenuHit(finalPoint, targetBoxesRef.current)
          : hoveredTargetRef.current;
      hoveredTargetRef.current = null;
      setHoveredTargetId(null);

      const outcome = resolvePopupReleaseOutcome(finalHit);
      switch (outcome.action) {
        case "select-view":
          props.onSelectView(outcome.viewId);
          props.onClose();
          return;
        case "edit-current":
          props.onEditCurrentView();
          return;
        case "new-view":
          props.onNewView();
          return;
        case "keep-open":
          props.onKeepOpenAfterGesture();
          return;
      }
    },
  );

  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- subscribes this floating popup to live hold-and-swipe pointer updates from the tab bar gesture
  useEffect(() => {
    return registerThreadViewPopupGestureController({
      onPointerMove: handlePointerMove,
      onGestureRelease: handleGestureRelease,
    });
  }, [handlePointerMove, handleGestureRelease]);

  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- rebuilds hit targets if the view list or editability changes while open
  useEffect(() => {
    rebuildTargetBoxes(views, canEditCurrent);
  }, [views, canEditCurrent, rebuildTargetBoxes]);

  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- closes the anchored pop-up menu when the user presses Android hardware Back
  useEffect(() => {
    if (Platform.OS !== "android") return;
    const subscription = BackHandler.addEventListener("hardwareBackPress", () => {
      onClose();
      return true;
    });
    return () => subscription.remove();
  }, [onClose]);

  const measureOverlay = () => {
    overlayRef.current?.measureInWindow((x, y) => {
      overlayOriginRef.current = { x, y };
      rebuildTargetBoxes(views, canEditCurrent);
    });
  };

  const handleCardLayout = (event: LayoutChangeEvent) => {
    cardLocalLayoutRef.current = event.nativeEvent.layout;
    rebuildTargetBoxes(views, canEditCurrent);
    cardRef.current?.measureInWindow((x, y) => {
      cardWindowOriginRef.current = { x, y };
      rebuildTargetBoxes(views, canEditCurrent);
    });
  };

  const handleActionRowLayout = (event: LayoutChangeEvent) => {
    actionRowLayoutRef.current = event.nativeEvent.layout;
    rebuildTargetBoxes(views, canEditCurrent);
  };

  const handleActionButtonLayout = (id: string, event: LayoutChangeEvent) => {
    actionLayoutsRef.current.set(id, event.nativeEvent.layout);
    rebuildTargetBoxes(views, canEditCurrent);
  };

  const handleListContainerLayout = (event: LayoutChangeEvent) => {
    listContainerLayoutRef.current = event.nativeEvent.layout;
    rebuildTargetBoxes(views, canEditCurrent);
  };

  const handleViewRowLayout = (viewId: string, event: LayoutChangeEvent) => {
    viewRowLayoutsRef.current.set(viewId, event.nativeEvent.layout);
    rebuildTargetBoxes(views, canEditCurrent);
  };

  const editHovered = hoveredTargetId === "action:edit-current";
  const newHovered = hoveredTargetId === "action:new-view";

  return (
    <View
      ref={overlayRef}
      collapsable={false}
      onLayout={measureOverlay}
      pointerEvents="box-none"
      style={StyleSheet.absoluteFill}
    >
      <Pressable
        testID="thread-view-popup-backdrop"
        accessibilityRole="button"
        accessibilityLabel={gt`Close views menu`}
        onPress={props.onClose}
        style={StyleSheet.absoluteFill}
      />
      <View
        ref={cardRef}
        collapsable={false}
        testID="thread-view-popup-menu"
        accessibilityViewIsModal
        onLayout={handleCardLayout}
        className="overflow-hidden rounded-2xl border border-border bg-card"
        style={{
          position: "absolute",
          left: frame.left,
          ...(frame.bottom !== undefined ? { bottom: frame.bottom } : { top: frame.top }),
          width: frame.width,
          maxHeight: frame.maxHeight,
          shadowColor: "#000000",
          shadowOpacity: themeAppearance === "dark" ? 0.45 : 0.16,
          shadowRadius: 16,
          shadowOffset: { width: 0, height: 6 },
          elevation: 12,
        }}
      >
        <View
          collapsable={false}
          onLayout={handleActionRowLayout}
          className="flex-row items-center gap-1.5 border-b border-border-subtle p-1.5"
        >
          <Pressable
            testID={editAction.testID}
            accessibilityRole="button"
            accessibilityLabel={gt`Edit current view`}
            accessibilityState={{ disabled: editAction.disabled, selected: editHovered }}
            disabled={editAction.disabled}
            onLayout={(event) => handleActionButtonLayout(editAction.id, event)}
            onPress={() => {
              if (editAction.disabled) return;
              props.onEditCurrentView();
            }}
            className={cn(
              "h-10 flex-1 items-center justify-center rounded-xl",
              editHovered && !editAction.disabled ? "bg-primary/15" : "bg-transparent",
              editAction.disabled && "opacity-35",
            )}
          >
            <SymbolView
              name={editAction.symbolName}
              size={18}
              tintColorClassName={
                editHovered && !editAction.disabled ? "accent-primary" : "accent-foreground"
              }
            />
          </Pressable>
          <View className="h-5 w-px bg-border-subtle" />
          <Pressable
            testID={newAction.testID}
            accessibilityRole="button"
            accessibilityLabel={gt`New view`}
            accessibilityState={{ selected: newHovered }}
            onLayout={(event) => handleActionButtonLayout(newAction.id, event)}
            onPress={props.onNewView}
            className={cn(
              "h-10 flex-1 items-center justify-center rounded-xl",
              newHovered ? "bg-primary/15" : "bg-transparent",
            )}
          >
            <SymbolView
              name={newAction.symbolName}
              size={18}
              tintColorClassName={newHovered ? "accent-primary" : "accent-foreground"}
            />
          </Pressable>
        </View>

        <View collapsable={false} onLayout={handleListContainerLayout} style={{ flexShrink: 1 }}>
          <ScrollView
            bounces={false}
            showsVerticalScrollIndicator={false}
            scrollEventThrottle={16}
            onScroll={(event) => {
              listScrollOffsetRef.current = event.nativeEvent.contentOffset.y;
              rebuildTargetBoxes(views, canEditCurrent);
            }}
            contentContainerStyle={{ padding: 6, gap: 2 }}
          >
            {props.views.map((view) => {
              const selected = view.id === props.activeView.id;
              const targetId = viewPopupTargetId(view.id);
              const hovered = hoveredTargetId === targetId;
              return (
                <Pressable
                  key={view.id}
                  testID={`thread-view-popup-item-${view.id}`}
                  accessibilityRole="button"
                  accessibilityState={{ selected }}
                  onLayout={(event) => handleViewRowLayout(view.id, event)}
                  onPress={() => {
                    props.onSelectView(view.id);
                    props.onClose();
                  }}
                  className={cn(
                    "min-h-11 flex-row items-center gap-2.5 rounded-xl px-2.5 py-2",
                    hovered ? "bg-primary/15" : selected ? "bg-subtle" : "bg-transparent",
                  )}
                >
                  {view.icon ? (
                    <ThreadGroupIcon icon={view.icon} size={16} />
                  ) : (
                    <SymbolView
                      name={view.mode === "mailbox" ? "envelope.badge" : "square.grid.2x2"}
                      size={16}
                      tintColorClassName={
                        hovered || view.mode === "mailbox"
                          ? "accent-primary"
                          : "accent-foreground-muted"
                      }
                    />
                  )}
                  <Text
                    className={cn(
                      "min-w-0 flex-1 text-sm font-t3-medium",
                      hovered ? "text-primary" : "text-foreground",
                    )}
                    numberOfLines={1}
                  >
                    {view.name}
                  </Text>
                  {selected ? (
                    <SymbolView name="checkmark" size={15} tintColorClassName="accent-primary" />
                  ) : null}
                </Pressable>
              );
            })}
          </ScrollView>
        </View>

        {showWorkspacesStrip ? (
          <View className="flex-row items-center gap-1.5 border-t border-border-subtle px-2 py-1.5">
            <ScrollView
              horizontal
              bounces={false}
              showsHorizontalScrollIndicator={false}
              className="flex-1"
              contentContainerStyle={{ gap: 6 }}
            >
              {props.workspaces!.map((workspace) => {
                const isSelected = workspace.id === props.activeWorkspace!.id;
                return (
                  <Pressable
                    key={workspace.id}
                    testID={`thread-view-popup-workspace-${workspace.id}`}
                    accessibilityRole="button"
                    accessibilityState={{ selected: isSelected }}
                    onPress={() => {
                      props.onSelectWorkspace!(workspace.id);
                      props.onClose();
                    }}
                    className={cn(
                      "rounded-full border px-2.5 py-1",
                      isSelected
                        ? "border-primary/40 bg-primary/15"
                        : "border-border-subtle bg-subtle",
                    )}
                  >
                    <Text
                      className={cn(
                        "text-xs font-t3-medium",
                        isSelected ? "text-primary" : "text-foreground",
                      )}
                      numberOfLines={1}
                    >
                      {workspace.name}
                    </Text>
                  </Pressable>
                );
              })}
            </ScrollView>
            {props.onManageWorkspaces ? (
              <Pressable
                testID="thread-view-popup-manage-workspaces"
                accessibilityRole="button"
                accessibilityLabel={gt`Manage workspaces`}
                onPress={() => {
                  props.onClose();
                  props.onManageWorkspaces?.();
                }}
                className="size-7 items-center justify-center rounded-full border border-border-subtle bg-subtle"
              >
                <SymbolView
                  name="gearshape"
                  size={13}
                  tintColorClassName="accent-foreground-muted"
                />
              </Pressable>
            ) : null}
          </View>
        ) : null}
      </View>
    </View>
  );
}
