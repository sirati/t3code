import { selectedNavigationTab, visibleNavigationTabs } from "./navigation-tab-order";
import { requireNativeView } from "expo";
import { useGT, useMessages } from "gt-react-native";
import * as Haptics from "expo-haptics";
import { useRef } from "react";
import { View, useWindowDimensions, type NativeSyntheticEvent, type ViewProps } from "react-native";
import { GestureDetector } from "react-native-gesture-handler";
import { useControlTheme } from "../../../components/ui/useControlTheme";
import { nativeSidebarColumnWidth } from "../../../lib/layout";
import { useDeviceType } from "../../../native/native-layout-metrics";
import {
  WORKSPACE_TAB_LABELS,
  useNavigationTabOrder,
  useHiddenNavigationTabs,
} from "./navigation-tabs";
import {
  finishThreadViewSwitcherGesture,
  openThreadViewSwitcher,
  updateThreadViewSwitcherPointer,
} from "../../../state/threadViews";
import { computeTabSlotWindowRect, isTouchInsideTabSlot } from "./mobileTabLongPress";
import { useTabSlotLongPressGesture } from "./useTabSlotLongPressGesture";
import { useWorkspaceTabs } from "./WorkspaceTabsContext";
import { useSelectWorkspaceTab } from "./useSelectWorkspaceTab";
import { useFloatingWorkspaceTabs, useSidebarWorkspaceTabs } from "./useSystemWorkspaceTabBar";
import { useWorkspaceCompose } from "./useWorkspaceCompose";
import { useAdaptiveWorkspaceLayout } from "../adaptive-workspace-context";

const NativeSidebarTabBar = requireNativeView<
  ViewProps & {
    tabs: readonly string[];
    selectedTab: string;
    tabLabels: Readonly<Record<string, string>>;
    selectedColor: string;
    appearance: string;
    showsCompose: boolean;
    composeLabel: string;
    compact?: boolean;
    onSelectionChange: (event: NativeSyntheticEvent<{ tab: string }>) => void;
    onCompose: () => void;
  }
>("T3NativeControls", "SidebarTabBar");

/**
 * The workspace tab bar wherever it's drawn. A sidebar column hosts it so it slides with the
 * column. A page uses that same width, or the whole window when the split is collapsed.
 */
export function WorkspaceTabDock(props: { readonly placement: "column" | "window" }) {
  const workspace = useWorkspaceTabs()!;
  const { layout } = useAdaptiveWorkspaceLayout();
  const deviceType = useDeviceType();
  const { width: windowWidth } = useWindowDimensions();
  const order = useNavigationTabOrder();
  const hidden = useHiddenNavigationTabs();
  const tabs = [...visibleNavigationTabs(order, hidden), "settings" as const];
  const selectTab = useSelectWorkspaceTab();
  const gt = useGT();
  const m = useMessages();
  const tabLabels = Object.fromEntries(
    tabs.map((tab) => [tab, tab === "settings" ? gt`Settings` : m(WORKSPACE_TAB_LABELS[tab])]),
  );
  const { colors, colorScheme } = useControlTheme();
  const compose = useWorkspaceCompose();
  // Floating tabs carry compose beside them, and keep its room when it's gone so the tabs hold still.
  const compact = useFloatingWorkspaceTabs();
  // A split view keeps compose in its sidebar, beside the tabs, and never in the detail column.
  const sidebarPicker = useSidebarWorkspaceTabs() === "picker";
  const sidebarCompose = sidebarPicker || (deviceType === "pad" && layout.usesSplitView);
  const onCompose = compact || sidebarCompose ? compose?.onPress : undefined;
  const width =
    props.placement === "column"
      ? undefined
      : layout.usesSplitView
        ? nativeSidebarColumnWidth(layout)
        : windowWidth;
  // UIKit loses accessible names when updating nil-titled items in place.
  const tabBarKey = tabs.map((tab) => `${tab}=${tabLabels[tab]}`).join(":");
  const barSizeRef = useRef({ width: 0, height: 0 });
  const showsCompose = onCompose !== undefined;
  const chatsLongPressGesture = useTabSlotLongPressGesture({
    onActivate: (point) => {
      const { width, height } = barSizeRef.current;
      const slotInput = {
        x: point.x,
        y: point.y,
        containerWidth: width,
        containerHeight: height,
        tabs,
        targetTab: "threads",
        trailingInset: showsCompose ? 64 : 0,
      };
      if (!isTouchInsideTabSlot(slotInput)) {
        return false;
      }
      void Haptics.impactAsync(Haptics.ImpactFeedbackStyle.Light).catch(() => {});
      const anchorRect = computeTabSlotWindowRect({
        ...slotInput,
        absoluteX: point.absoluteX,
        absoluteY: point.absoluteY,
      });
      openThreadViewSwitcher({
        anchor: anchorRect ? { rect: anchorRect, placement: "above" } : null,
        gestureActive: true,
        pointer: { x: point.absoluteX, y: point.absoluteY },
      });
      return true;
    },
    onMove: (point) => {
      updateThreadViewSwitcherPointer({ x: point.absoluteX, y: point.absoluteY });
    },
    onRelease: (point, cancelled) => {
      finishThreadViewSwitcherGesture(
        point ? { x: point.absoluteX, y: point.absoluteY } : null,
        cancelled,
      );
    },
  });
  return (
    <GestureDetector gesture={chatsLongPressGesture}>
      <View
        collapsable={false}
        pointerEvents="box-none"
        onLayout={(event) => {
          barSizeRef.current = {
            width: event.nativeEvent.layout.width,
            height: event.nativeEvent.layout.height,
          };
        }}
        style={{
          position: "absolute",
          left: 0,
          bottom: 0,
          height: 128,
          ...(width === undefined ? { right: 0 } : { width }),
        }}
      >
        <NativeSidebarTabBar
          key={tabBarKey}
          tabs={tabs}
          selectedTab={selectedNavigationTab(
            order,
            workspace.state.selectedTab,
            workspace.settingsOpen,
            hidden,
          )}
          tabLabels={tabLabels}
          selectedColor={colors["--color-primary"]}
          appearance={colorScheme}
          showsCompose={onCompose !== undefined}
          composeLabel={compose?.label ?? ""}
          compact={compact}
          onCompose={() => onCompose?.()}
          onSelectionChange={({ nativeEvent }) => {
            const tab = tabs.find((candidate) => candidate === nativeEvent.tab);
            if (tab) selectTab(tab);
          }}
          // Keep the host stable while UIKit updates the bars' intrinsic size and safe area together.
          style={{
            position: "absolute",
            bottom: 0,
            left: compact ? 8 : 0,
            maxWidth: layout.variant === "medium" && !sidebarCompose ? 280 : undefined,
            right: compact ? 12 + (onCompose ? 0 : 64) : sidebarCompose && !onCompose ? 74 : 0,
            height: 128,
          }}
        />
      </View>
    </GestureDetector>
  );
}
