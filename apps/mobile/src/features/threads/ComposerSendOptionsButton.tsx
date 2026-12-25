import {
  COMPOSER_SEND_OPTION_LABEL,
  COMPOSER_SEND_OPTION_SUBTITLE,
  computeComposerSendPopupFrame,
  type ComposerSendOption,
  type ComposerSendPopupOptionBox,
  type ComposerSendPopupPoint,
  type ComposerSendPopupRect,
  type ComposerSendRequest,
} from "@t3tools/client-runtime/state/composer-dispatch";
import * as Haptics from "expo-haptics";
import { useGT, useMessages } from "gt-react-native";
import { use, useEffect, useRef, useState } from "react";
import {
  Pressable,
  StyleSheet,
  useWindowDimensions,
  View,
  type LayoutChangeEvent,
  type ViewInstance,
} from "react-native";
import { Gesture, GestureDetector } from "react-native-gesture-handler";
import { useKeyboardState } from "react-native-keyboard-controller";
import Animated, {
  Easing,
  useAnimatedStyle,
  useReducedMotion,
  useSharedValue,
  withTiming,
} from "react-native-reanimated";
import { useSafeAreaInsets } from "react-native-safe-area-context";

import { ComposerActionButton } from "../../components/ComposerToolbar";
import { SymbolView } from "../../components/ui/AppSymbol";
import { AppText as Text } from "../../components/ui/AppText";
import { OverlayPortal } from "../../components/ui/OverlayPortal";
import { useHardwareBack } from "../../lib/backHandler";
import { cn } from "../../lib/cn";
import { useStableCallback } from "../../lib/useStableCallback";
import { WindowHingeContext } from "../../native/window-hinge-context";
import { useAppearancePreferences } from "../settings/appearance/AppearancePreferencesProvider";
import {
  configureComposerSendLongPressGesture,
  createComposerSendGestureSession,
} from "./composerSendPopupGesture";
import {
  resolveComposerSendOptionIcon,
  type ComposerSendPresentation,
} from "./composerSendPresentation";

const DESIRED_POPUP_WIDTH = 244;
const POPUP_PADDING = 6;
const POPUP_REVEAL_DURATION_MS = 140;

interface LocalLayoutRect {
  readonly x: number;
  readonly y: number;
  readonly width: number;
  readonly height: number;
}

interface PopupState {
  readonly anchor: ComposerSendPopupRect;
  readonly gestureActive: boolean;
  readonly keyboardWasVisible: boolean;
}

export interface ComposerSendOptionsButtonProps {
  readonly size?: "regular" | "large";
  readonly accessibilityLabel: string;
  readonly presentation: ComposerSendPresentation;
  readonly options: ReadonlyArray<ComposerSendOption>;
  readonly disabled: boolean;
  readonly onSend: (request?: ComposerSendRequest) => void;
}

export function ComposerSendOptionsButton(props: ComposerSendOptionsButtonProps) {
  if (props.disabled || props.options.length === 0) {
    return (
      <ComposerActionButton
        accessibilityLabel={props.accessibilityLabel}
        size={props.size}
        icon={props.presentation.icon}
        variant="primary"
        disabled={props.disabled}
        onPress={() => props.onSend()}
      />
    );
  }
  return <EnabledComposerSendOptionsButton {...props} />;
}

function EnabledComposerSendOptionsButton(props: ComposerSendOptionsButtonProps) {
  const gt = useGT();
  const m = useMessages();
  const { options, onSend } = props;
  const [popupState, setPopupState] = useState<PopupState | null>(null);
  const [hoveredOptionId, setHoveredOptionId] = useState<string | null>(null);

  const anchorViewRef = useRef<ViewInstance>(null);
  const anchorSizeRef = useRef({ width: 44, height: 44 });
  const optionBoxesRef = useRef<ReadonlyArray<ComposerSendPopupOptionBox>>([]);

  const keyboardVisible = useKeyboardState((state) => state.isVisible);
  const keyboardVisibleRef = useRef(keyboardVisible);
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- mirrors keyboard visibility for the long-press start callback
  useEffect(() => {
    keyboardVisibleRef.current = keyboardVisible;
  }, [keyboardVisible]);

  const readAnchorSize = useStableCallback(() => anchorSizeRef.current);
  const readOptionBoxes = useStableCallback(() => optionBoxesRef.current);
  const handleSessionOpen = useStableCallback(
    (
      anchor: ComposerSendPopupRect,
      _initialPoint: ComposerSendPopupPoint,
      refineAnchor: (nextAnchor: ComposerSendPopupRect) => void,
    ) => {
      void Haptics.impactAsync(Haptics.ImpactFeedbackStyle.Medium).catch(() => undefined);
      setHoveredOptionId(null);
      setPopupState({
        anchor,
        gestureActive: true,
        keyboardWasVisible: keyboardVisibleRef.current,
      });
      anchorViewRef.current?.measureInWindow((x, y, width, height) => {
        if (width <= 0 || height <= 0) return;
        const measured = { x, y, width, height };
        refineAnchor(measured);
        setPopupState((current) => (current === null ? null : { ...current, anchor: measured }));
      });
    },
  );
  const handleSessionHoverChange = useStableCallback((option: ComposerSendOption | null) => {
    setHoveredOptionId(option?.id ?? null);
    if (option !== null) {
      void Haptics.selectionAsync().catch(() => undefined);
    }
  });
  const handleSessionSelect = useStableCallback((option: ComposerSendOption) => {
    optionBoxesRef.current = [];
    setHoveredOptionId(null);
    setPopupState(null);
    onSend({
      followUp: option.followUp,
      stayInThread: option.stayInThread,
    });
  });
  const handleSessionKeepOpen = useStableCallback(() => {
    setHoveredOptionId(null);
    setPopupState((current) => (current === null ? null : { ...current, gestureActive: false }));
  });
  const handleSessionDismiss = useStableCallback(() => {
    optionBoxesRef.current = [];
    setHoveredOptionId(null);
    setPopupState(null);
  });
  const handleSessionQuickTap = useStableCallback(() => {
    onSend();
  });

  const [session] = useState(() =>
    createComposerSendGestureSession({
      readAnchorSize,
      readOptionBoxes,
      onOpen: handleSessionOpen,
      onHoverChange: handleSessionHoverChange,
      onSelect: handleSessionSelect,
      onKeepOpen: handleSessionKeepOpen,
      onDismiss: handleSessionDismiss,
      onQuickTap: handleSessionQuickTap,
    }),
  );

  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- closes the anchored popup if the keyboard hides and shifts the composer
  useEffect(() => {
    if (popupState?.keyboardWasVisible === true && !keyboardVisible) {
      session.onClose();
    }
  }, [popupState?.keyboardWasVisible, keyboardVisible, session]);

  useHardwareBack(popupState !== null, () => {
    session.onClose();
    return true;
  });

  const [gesture] = useState(() =>
    configureComposerSendLongPressGesture(Gesture.Pan(), {
      onBegin: session.onBegin,
      onStart: session.onStart,
      onUpdate: session.onUpdate,
      onEnd: session.onEnd,
      onFinalize: session.onFinalize,
    }),
  );

  const handleOptionBoxesChange = useStableCallback(
    (boxes: ReadonlyArray<ComposerSendPopupOptionBox>) => {
      optionBoxesRef.current = boxes;
      session.onOptionBoxesChanged();
    },
  );

  const accessibilityActions = options.map((option) => ({
    name: option.id,
    label: m(COMPOSER_SEND_OPTION_LABEL[option.kind]),
  }));

  return (
    <>
      <GestureDetector gesture={gesture}>
        <View
          ref={anchorViewRef}
          collapsable={false}
          onLayout={(event) => {
            const { width, height } = event.nativeEvent.layout;
            if (width > 0 && height > 0) {
              anchorSizeRef.current = { width, height };
            }
          }}
        >
          <ComposerActionButton
            accessibilityLabel={props.accessibilityLabel}
            accessibilityHint={gt`Hold for more send options`}
            accessibilityActions={accessibilityActions}
            onAccessibilityAction={({ nativeEvent }) => {
              const matched = options.find((option) => option.id === nativeEvent.actionName);
              if (matched) session.onSelectTap(matched);
            }}
            size={props.size}
            icon={props.presentation.icon}
            variant="primary"
            disabled={props.disabled}
            onPress={session.onPress}
          />
        </View>
      </GestureDetector>
      {popupState === null ? null : (
        <OverlayPortal>
          <ComposerSendOptionsPopup
            anchor={popupState.anchor}
            options={options}
            hoveredOptionId={hoveredOptionId}
            onOptionBoxesChange={handleOptionBoxesChange}
            onSelect={session.onSelectTap}
            onClose={session.onClose}
          />
        </OverlayPortal>
      )}
    </>
  );
}

function ComposerSendOptionsPopup(props: {
  readonly anchor: ComposerSendPopupRect;
  readonly options: ReadonlyArray<ComposerSendOption>;
  readonly hoveredOptionId: string | null;
  readonly onOptionBoxesChange: (boxes: ReadonlyArray<ComposerSendPopupOptionBox>) => void;
  readonly onSelect: (option: ComposerSendOption) => void;
  readonly onClose: () => void;
}) {
  const { anchor, options, hoveredOptionId, onOptionBoxesChange, onSelect, onClose } = props;
  const gt = useGT();
  const m = useMessages();
  const insets = useSafeAreaInsets();
  const window = useWindowDimensions();
  const windowHinge = use(WindowHingeContext);
  const { themeAppearance } = useAppearancePreferences();
  const reducedMotion = useReducedMotion();

  const overlayRef = useRef<ViewInstance>(null);
  const cardRef = useRef<ViewInstance>(null);
  const [overlayFrame, setOverlayFrame] = useState<ComposerSendPopupRect>({
    x: 0,
    y: 0,
    width: window.width,
    height: window.height,
  });
  const overlayOriginRef = useRef<ComposerSendPopupPoint>({ x: 0, y: 0 });
  const cardLocalLayoutRef = useRef<LocalLayoutRect | null>(null);
  const cardWindowOriginRef = useRef<ComposerSendPopupPoint | null>(null);
  const rowLayoutsRef = useRef<Map<string, LocalLayoutRect>>(new Map());

  const reveal = useSharedValue(reducedMotion ? 1 : 0);
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- drives the one-shot reveal animation when the popup mounts
  useEffect(() => {
    if (reducedMotion) return;
    reveal.set(
      withTiming(1, { duration: POPUP_REVEAL_DURATION_MS, easing: Easing.out(Easing.cubic) }),
    );
  }, [reveal, reducedMotion]);

  const revealStyle = useAnimatedStyle(() => ({
    opacity: reveal.value,
    transform: [{ translateY: (1 - reveal.value) * 8 }, { scale: 0.96 + reveal.value * 0.04 }],
  }));

  const rebuildOptionBoxes = useStableCallback(
    (currentOptions: ReadonlyArray<ComposerSendOption>) => {
      const cardOrigin =
        cardWindowOriginRef.current ??
        (cardLocalLayoutRef.current === null
          ? null
          : {
              x: overlayOriginRef.current.x + cardLocalLayoutRef.current.x,
              y: overlayOriginRef.current.y + cardLocalLayoutRef.current.y,
            });
      if (cardOrigin === null) {
        onOptionBoxesChange([]);
        return;
      }

      const boxes: ComposerSendPopupOptionBox[] = [];
      for (const option of currentOptions) {
        const rowLayout = rowLayoutsRef.current.get(option.id);
        if (rowLayout === undefined) continue;
        boxes.push({
          option,
          rect: {
            x: cardOrigin.x + rowLayout.x,
            y: cardOrigin.y + rowLayout.y,
            width: rowLayout.width,
            height: rowLayout.height,
          },
        });
      }
      onOptionBoxesChange(boxes);
    },
  );

  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- rebuilds option hit targets if available options change while open
  useEffect(() => {
    rebuildOptionBoxes(options);
  }, [options, rebuildOptionBoxes]);

  const localAnchor: ComposerSendPopupRect = {
    x: anchor.x - overlayFrame.x,
    y: anchor.y - overlayFrame.y,
    width: anchor.width,
    height: anchor.height,
  };
  const frame = computeComposerSendPopupFrame({
    anchor: localAnchor,
    viewportWidth: overlayFrame.width,
    viewportHeight: overlayFrame.height,
    desiredWidth: DESIRED_POPUP_WIDTH,
    insets,
    hinge: windowHinge ? { x: windowHinge.x - overlayFrame.x, width: windowHinge.width } : null,
  });

  const measureOverlay = () => {
    overlayRef.current?.measureInWindow((x, y, width, height) => {
      if (width <= 0 || height <= 0) return;
      overlayOriginRef.current = { x, y };
      setOverlayFrame({ x, y, width, height });
      rebuildOptionBoxes(options);
    });
  };

  const handleCardLayout = (event: LayoutChangeEvent) => {
    cardLocalLayoutRef.current = event.nativeEvent.layout;
    rebuildOptionBoxes(options);
    cardRef.current?.measureInWindow((x, y) => {
      cardWindowOriginRef.current = { x, y };
      rebuildOptionBoxes(options);
    });
  };

  const handleRowLayout = (optionId: string, event: LayoutChangeEvent) => {
    rowLayoutsRef.current.set(optionId, event.nativeEvent.layout);
    rebuildOptionBoxes(options);
  };

  return (
    <View
      ref={overlayRef}
      collapsable={false}
      onLayout={measureOverlay}
      pointerEvents="box-none"
      style={StyleSheet.absoluteFill}
    >
      <Pressable
        testID="composer-send-options-backdrop"
        accessibilityRole="button"
        accessibilityLabel={gt`Close send options`}
        onPress={onClose}
        style={StyleSheet.absoluteFill}
      />
      <View
        ref={cardRef}
        collapsable={false}
        testID="composer-send-options-popup"
        accessibilityViewIsModal
        accessibilityLabel={gt`Send options`}
        onLayout={handleCardLayout}
        style={{
          position: "absolute",
          left: frame.left,
          bottom: frame.bottom,
          width: frame.width,
          maxHeight: frame.maxHeight,
        }}
      >
        <Animated.View
          className="overflow-hidden rounded-2xl border border-border bg-card"
          style={[
            revealStyle,
            {
              padding: POPUP_PADDING,
              gap: 2,
              shadowColor: "#000000",
              shadowOpacity: themeAppearance === "dark" ? 0.45 : 0.16,
              shadowRadius: 16,
              shadowOffset: { width: 0, height: 6 },
              elevation: 12,
            },
          ]}
        >
          {options.map((option) => {
            const hovered = hoveredOptionId === option.id;
            const label = m(COMPOSER_SEND_OPTION_LABEL[option.kind]);
            const subtitle = m(COMPOSER_SEND_OPTION_SUBTITLE[option.kind]);
            return (
              <Pressable
                key={option.id}
                testID={`composer-send-option-${option.id}`}
                accessibilityRole="button"
                accessibilityLabel={label}
                accessibilityHint={subtitle}
                accessibilityState={{ selected: hovered }}
                onLayout={(event) => handleRowLayout(option.id, event)}
                onPress={() => onSelect(option)}
                className={cn(
                  "min-h-11 flex-row items-center gap-2.5 rounded-xl px-2.5 py-2",
                  hovered ? "bg-primary/15" : "bg-transparent active:bg-subtle",
                )}
              >
                <View className="size-5 items-center justify-center">
                  <SymbolView
                    name={resolveComposerSendOptionIcon(option.kind)}
                    size={16}
                    weight="semibold"
                    tintColorClassName={hovered ? "accent-primary" : "accent-foreground"}
                    type="monochrome"
                  />
                </View>
                <View className="min-w-0 flex-1 gap-0.5">
                  <Text
                    numberOfLines={1}
                    className={cn(
                      "text-sm font-t3-medium",
                      hovered ? "text-primary" : "text-foreground",
                    )}
                  >
                    {label}
                  </Text>
                  <Text numberOfLines={1} className="text-xs text-foreground-muted">
                    {subtitle}
                  </Text>
                </View>
                {option.stayInThread ? (
                  <SymbolView
                    name="pin"
                    size={13}
                    tintColorClassName={hovered ? "accent-primary" : "accent-foreground-muted"}
                    type="monochrome"
                  />
                ) : null}
              </Pressable>
            );
          })}
        </Animated.View>
      </View>
    </View>
  );
}
