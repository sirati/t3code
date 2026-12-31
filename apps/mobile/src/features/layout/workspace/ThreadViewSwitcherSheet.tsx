import { useAtomValue } from "@effect/atom-react";
import {
  createThreadViewId,
  sanitizeThreadViewName,
  threadViewNameError,
} from "@t3tools/client-runtime/state/thread-list";
import {
  editedThreadGroup,
  groupIconColorLabels,
  groupIconNames,
} from "@t3tools/client-runtime/thread-group-editor";
import { ProjectIconColor, type ProjectIconOverride } from "@t3tools/contracts/project";
import {
  DEFAULT_THREAD_VIEW_ID,
  THREAD_VIEW_NAME_MAX_LENGTH,
  type ThreadView,
  type ThreadViewGroupMode,
  type ThreadViewMode,
  type ThreadViewPinMode,
  type ThreadViewPinnedBehavior,
  type ThreadViewWorkingVisibility,
} from "@t3tools/contracts/threadViews";
import { PROJECT_ICON_COLORS } from "@t3tools/shared/mobileTheme";
import { projectMonogram } from "@t3tools/shared/projectMonogram";
import { T, useGT, useMessages } from "gt-react-native";
import { useEffect, useState } from "react";
import {
  BackHandler,
  KeyboardAvoidingView,
  Platform,
  Pressable,
  ScrollView,
  StyleSheet,
  View,
} from "react-native";
import { useSafeAreaInsets } from "react-native-safe-area-context";

import { SymbolView } from "../../../components/ui/AppSymbol";
import { AppText as Text, AppTextInput } from "../../../components/ui/AppText";
import { SegmentedControl } from "../../../components/ui/SegmentedControl";
import { ThemedSwitch } from "../../../components/ui/ThemedSwitch";
import { cn } from "../../../lib/cn";
import { rootNavigationRef } from "../../../lib/rootNavigation";
import { useProjects } from "../../../state/entities";
import {
  closeThreadViewSwitcher,
  keepThreadViewPopupOpenAfterGesture,
  openThreadViewEditor,
  threadViewSwitcherStateAtom,
  useMobileThreadViews,
} from "../../../state/threadViews";
import { useMobileWorkspaces } from "../../../state/workspaceProfiles";
import { openSettings } from "../../settings/settings-navigation";
import { ThreadGroupIcon } from "../../threads/ThreadGroupEditSheet";
import { ThreadViewPopupMenu } from "./ThreadViewPopupMenu";

export function ThreadViewSwitcherHost() {
  const switcherState = useAtomValue(threadViewSwitcherStateAtom);
  if (switcherState.mode === "closed") return null;
  return <ThreadViewSwitcherOverlay />;
}

function ThreadViewSwitcherOverlay() {
  const switcherState = useAtomValue(threadViewSwitcherStateAtom);
  const projects = useProjects();
  const { views, activeView, selectView, saveView, removeView } = useMobileThreadViews();
  const { workspaces, activeWorkspace, selectWorkspace } = useMobileWorkspaces();

  if (switcherState.mode === "popup") {
    return (
      <ThreadViewPopupMenu
        views={views}
        activeView={activeView}
        workspaces={workspaces}
        activeWorkspace={activeWorkspace}
        onSelectWorkspace={selectWorkspace}
        onManageWorkspaces={() => {
          if (rootNavigationRef.isReady()) {
            openSettings(rootNavigationRef, "SettingsWorkspaces");
          }
        }}
        anchor={switcherState.anchor}
        gestureActive={switcherState.gestureActive}
        initialPointer={switcherState.initialPointer}
        onSelectView={selectView}
        onEditCurrentView={() => {
          if (activeView.id !== DEFAULT_THREAD_VIEW_ID) {
            openThreadViewEditor(activeView);
          }
        }}
        onNewView={() => openThreadViewEditor("new")}
        onKeepOpenAfterGesture={keepThreadViewPopupOpenAfterGesture}
        onClose={closeThreadViewSwitcher}
      />
    );
  }

  if (switcherState.mode === "editor") {
    const editingView = switcherState.editingView;
    const initialView = editingView === "new" || editingView === null ? null : editingView;
    return (
      <MobileViewEditorOverlay
        key={initialView?.id ?? "new"}
        initialView={initialView}
        existingViews={views}
        projects={projects}
        onCancel={closeThreadViewSwitcher}
        onSave={(saved) => {
          saveView(saved);
          selectView(saved.id);
          closeThreadViewSwitcher();
        }}
        onDelete={
          initialView !== null && initialView.id !== DEFAULT_THREAD_VIEW_ID
            ? () => {
                removeView(initialView.id);
                closeThreadViewSwitcher();
              }
            : undefined
        }
      />
    );
  }

  return null;
}

function MobileViewEditorOverlay(props: {
  readonly initialView: ThreadView | null;
  readonly existingViews: ReadonlyArray<ThreadView>;
  readonly projects: ReadonlyArray<{
    readonly environmentId: string;
    readonly id: string;
    readonly title: string;
    readonly isScratch?: boolean;
  }>;
  readonly onCancel: () => void;
  readonly onSave: (view: ThreadView) => void;
  readonly onDelete?: () => void;
}) {
  const { onCancel } = props;
  const gt = useGT();
  const m = useMessages();
  const insets = useSafeAreaInsets();
  const initialIcon = props.initialView?.icon;
  const [name, setName] = useState(props.initialView?.name ?? "");
  const [iconMode, setIconMode] = useState<ProjectIconOverride["kind"]>(
    initialIcon?.kind ?? "lucide",
  );
  const [iconColor, setIconColor] = useState<ProjectIconColor>(
    initialIcon && initialIcon.kind !== "emoji" ? initialIcon.color : "blue",
  );
  const [iconName, setIconName] = useState<string | undefined>(
    initialIcon?.kind === "lucide" ? initialIcon.name : undefined,
  );
  const [iconEmoji, setIconEmoji] = useState(
    initialIcon?.kind === "emoji" ? initialIcon.emoji : "",
  );
  const [iconLetters, setIconLetters] = useState(
    initialIcon?.kind === "monogram"
      ? initialIcon.text
      : projectMonogram(props.initialView?.name ?? "View"),
  );
  const [iconSearch, setIconSearch] = useState("");
  const [mode, setMode] = useState<ThreadViewMode>(props.initialView?.mode ?? "standard");
  const [selectedProjects, setSelectedProjects] = useState<ReadonlySet<string>>(
    () => new Set(props.initialView?.projectKeys ?? []),
  );
  const [workingVisibility, setWorkingVisibility] = useState<ThreadViewWorkingVisibility>(
    props.initialView?.workingVisibility ?? "inherit",
  );
  const [pinnedBehavior, setPinnedBehavior] = useState<ThreadViewPinnedBehavior>(
    props.initialView?.pinnedBehavior ?? "top",
  );
  const [pinMode, setPinMode] = useState<ThreadViewPinMode>(
    props.initialView?.pinMode ?? "separate",
  );
  const [groupMode, setGroupMode] = useState<ThreadViewGroupMode>(
    props.initialView?.groupMode ?? "separate",
  );
  const [submitted, setSubmitted] = useState(false);

  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- dismisses the view editor overlay on Android hardware Back
  useEffect(() => {
    if (Platform.OS !== "android") return;
    const subscription = BackHandler.addEventListener("hardwareBackPress", () => {
      onCancel();
      return true;
    });
    return () => subscription.remove();
  }, [onCancel]);

  const error = threadViewNameError(name, props.existingViews, props.initialView?.id ?? null);
  const listedProjects = props.projects.filter((project) => !project.isScratch);
  const resolvedIconResult = editedThreadGroup({
    id: "view-icon",
    originalName: "View",
    originalIcon: initialIcon,
    name: "View",
    mode: iconMode,
    color: iconColor,
    iconName,
    emoji: iconEmoji,
    letters: iconLetters,
  });
  const resolvedIcon = resolvedIconResult?.icon;
  const hasCustomIcon = iconMode !== "lucide" || iconName !== undefined;
  const iconModes = [
    { value: "lucide", label: gt`Icon` },
    { value: "emoji", label: gt`Emoji` },
    { value: "monogram", label: gt`Monogram` },
  ] as const;
  const iconInputLabel =
    iconMode === "lucide" ? gt`Search` : iconMode === "emoji" ? gt`Emoji` : gt`Letters`;
  const iconNames = iconMode === "lucide" ? groupIconNames(iconSearch) : [];

  const handleSave = () => {
    setSubmitted(true);
    if (error !== null || resolvedIconResult === null) return;
    const sanitizedName = sanitizeThreadViewName(name);
    const id = props.initialView?.id ?? createThreadViewId(sanitizedName, props.existingViews);
    props.onSave({
      id,
      name: sanitizedName,
      ...(resolvedIcon ? { icon: resolvedIcon } : {}),
      mode,
      projectKeys: [...selectedProjects],
      hiddenThreadKeys: props.initialView?.hiddenThreadKeys ?? [],
      pinMode,
      pinnedThreadKeys: props.initialView?.pinnedThreadKeys ?? [],
      unpinnedThreadKeys: props.initialView?.unpinnedThreadKeys ?? [],
      groupMode,
      threadGroups: props.initialView?.threadGroups ?? [],
      ungroupedThreadKeys: props.initialView?.ungroupedThreadKeys ?? [],
      mailboxSnoozes: props.initialView?.mailboxSnoozes ?? [],
      workingVisibility:
        mode === "mailbox" && workingVisibility === "inline" ? "shelf" : workingVisibility,
      pinnedBehavior,
    });
  };

  return (
    <View style={StyleSheet.absoluteFill} className="bg-sheet-solid">
      <KeyboardAvoidingView
        behavior={Platform.OS === "ios" ? "padding" : undefined}
        style={{ flex: 1, paddingTop: insets.top, paddingBottom: insets.bottom }}
      >
        <View className="flex-row items-center gap-3 border-b border-border-subtle px-4 py-3">
          <Pressable
            accessibilityRole="button"
            accessibilityLabel={gt`Cancel`}
            onPress={props.onCancel}
            className="size-10 items-center justify-center rounded-full"
          >
            <SymbolView name="xmark" size={20} tintColorClassName="accent-foreground" />
          </Pressable>
          <Text numberOfLines={1} className="min-w-0 flex-1 text-base font-t3-bold text-foreground">
            {props.initialView ? gt`Edit view` : gt`New view`}
          </Text>
          <Pressable
            accessibilityRole="button"
            accessibilityLabel={gt`Save`}
            onPress={handleSave}
            className="rounded-full bg-primary px-4 py-2"
          >
            <Text className="text-sm font-t3-semibold text-primary-foreground">{gt`Save`}</Text>
          </Pressable>
        </View>

        <ScrollView
          className="flex-1"
          keyboardShouldPersistTaps="handled"
          contentContainerClassName="gap-4 px-4 py-4"
        >
          <View className="gap-1.5">
            <Text className="text-xs font-t3-medium text-foreground-muted">
              <T>Name</T>
            </Text>
            <AppTextInput
              value={name}
              onChangeText={setName}
              maxLength={THREAD_VIEW_NAME_MAX_LENGTH}
              placeholder={gt`e.g. Inbox, Reviews`}
              className="min-h-12 rounded-xl border border-border-subtle bg-card px-3.5 py-2.5 text-base text-foreground"
            />
            {submitted && error !== null ? (
              <Text className="text-xs text-danger-foreground">{error}</Text>
            ) : null}
          </View>

          <View className="flex-row items-center justify-between rounded-xl border border-border-subtle bg-card px-3.5 py-3">
            <View className="mr-3 flex-1 gap-0.5">
              <Text className="text-sm font-t3-medium text-foreground">
                <T>Mailbox mode</T>
              </Text>
              <Text className="text-xs text-foreground-muted">
                <T>
                  Order by unread / waiting on you, auto-advance on send, collapse read into Not
                  Settled.
                </T>
              </Text>
            </View>
            <ThemedSwitch
              accessibilityLabel={gt`Mailbox mode`}
              value={mode === "mailbox"}
              onValueChange={(checked) => {
                setMode(checked ? "mailbox" : "standard");
                if (checked && !props.initialView && pinnedBehavior === "top") {
                  setPinnedBehavior("follow-working");
                }
              }}
            />
          </View>

          <View className="gap-1.5">
            <Text className="text-xs font-t3-medium text-foreground-muted">
              <T>Projects (empty = all projects)</T>
            </Text>
            <View className="overflow-hidden rounded-xl border border-border-subtle bg-card">
              {listedProjects.length === 0 ? (
                <Text className="px-3.5 py-3 text-xs text-foreground-muted">
                  <T>No projects available</T>
                </Text>
              ) : (
                listedProjects.map((project, index) => {
                  const key = `${project.environmentId}:${project.id}`;
                  const checked = selectedProjects.has(key);
                  return (
                    <Pressable
                      key={key}
                      className={cn(
                        "flex-row items-center justify-between px-3.5 py-2.5",
                        index < listedProjects.length - 1 && "border-b border-border-subtle",
                      )}
                      onPress={() => {
                        setSelectedProjects((current) => {
                          const next = new Set(current);
                          if (!next.delete(key)) next.add(key);
                          return next;
                        });
                      }}
                    >
                      <Text className="flex-1 text-sm text-foreground" numberOfLines={1}>
                        {project.title}
                      </Text>
                      {checked ? (
                        <SymbolView
                          name="checkmark"
                          size={16}
                          tintColorClassName="accent-primary"
                        />
                      ) : null}
                    </Pressable>
                  );
                })
              )}
            </View>
          </View>

          <View className="gap-1.5">
            <Text className="text-xs font-t3-medium text-foreground-muted">
              <T>Pins</T>
            </Text>
            <View className="flex-row flex-wrap gap-2">
              {(
                [
                  ["separate", gt`Separate`],
                  ["inherit", gt`Inherit from default`],
                  ["same_as_default", gt`Same as default`],
                  ["disabled", gt`Disabled`],
                ] as ReadonlyArray<readonly [ThreadViewPinMode, string]>
              ).map(([option, label]) => (
                <Pressable
                  key={option}
                  onPress={() => setPinMode(option)}
                  className={cn(
                    "rounded-lg border px-3 py-1.5",
                    pinMode === option
                      ? "border-primary bg-primary/15"
                      : "border-border-subtle bg-card",
                  )}
                >
                  <Text className="text-xs font-t3-medium text-foreground">{label}</Text>
                </Pressable>
              ))}
            </View>
          </View>

          <View className="gap-1.5">
            <Text className="text-xs font-t3-medium text-foreground-muted">
              <T>Groups</T>
            </Text>
            <View className="flex-row flex-wrap gap-2">
              {(
                [
                  ["separate", gt`Separate`],
                  ["inherit", gt`Inherit from default`],
                  ["same_as_default", gt`Same as default`],
                  ["disabled", gt`Disabled`],
                ] as ReadonlyArray<readonly [ThreadViewGroupMode, string]>
              ).map(([option, label]) => (
                <Pressable
                  key={option}
                  onPress={() => setGroupMode(option)}
                  className={cn(
                    "rounded-lg border px-3 py-1.5",
                    groupMode === option
                      ? "border-primary bg-primary/15"
                      : "border-border-subtle bg-card",
                  )}
                >
                  <Text className="text-xs font-t3-medium text-foreground">{label}</Text>
                </Pressable>
              ))}
            </View>
          </View>

          <View className="gap-1.5">
            <Text className="text-xs font-t3-medium text-foreground-muted">
              <T>Working threads</T>
            </Text>
            <View className="flex-row flex-wrap gap-2">
              {(
                (mode === "mailbox"
                  ? ["inherit", "shelf", "hidden"]
                  : [
                      "inherit",
                      "shelf",
                      "inline",
                      "hidden",
                    ]) as ReadonlyArray<ThreadViewWorkingVisibility>
              ).map((option) => (
                <Pressable
                  key={option}
                  onPress={() => setWorkingVisibility(option)}
                  className={cn(
                    "rounded-lg border px-3 py-1.5",
                    workingVisibility === option
                      ? "border-primary bg-primary/15"
                      : "border-border-subtle bg-card",
                  )}
                >
                  <Text className="text-xs font-t3-medium text-foreground">{option}</Text>
                </Pressable>
              ))}
            </View>
          </View>

          {pinMode !== "disabled" ? (
            <View className="gap-1.5">
              <Text className="text-xs font-t3-medium text-foreground-muted">
                <T>Pinned threads</T>
              </Text>
              <View className="flex-row flex-wrap gap-2">
                {(
                  ["top", "follow-working", "ignore"] as ReadonlyArray<ThreadViewPinnedBehavior>
                ).map((option) => (
                  <Pressable
                    key={option}
                    onPress={() => setPinnedBehavior(option)}
                    className={cn(
                      "rounded-lg border px-3 py-1.5",
                      pinnedBehavior === option
                        ? "border-primary bg-primary/15"
                        : "border-border-subtle bg-card",
                    )}
                  >
                    <Text className="text-xs font-t3-medium text-foreground">{option}</Text>
                  </Pressable>
                ))}
              </View>
            </View>
          ) : null}

          <View className="gap-2">
            <View className="flex-row items-center justify-between">
              <Text className="text-xs font-t3-medium text-foreground-muted">
                <T>Icon & color</T>
              </Text>
              {hasCustomIcon ? (
                <Pressable
                  accessibilityRole="button"
                  onPress={() => {
                    setIconMode("lucide");
                    setIconName(undefined);
                  }}
                >
                  <Text className="text-xs font-t3-medium text-danger-foreground">
                    <T>Reset to default</T>
                  </Text>
                </Pressable>
              ) : null}
            </View>
            <View className="gap-3 rounded-xl border border-border-subtle bg-card p-3">
              <View className="flex-row items-center gap-2.5">
                {resolvedIcon ? (
                  <ThreadGroupIcon icon={resolvedIcon} size={20} />
                ) : (
                  <SymbolView
                    name={mode === "mailbox" ? "envelope.badge" : "square.grid.2x2"}
                    size={20}
                    tintColorClassName={
                      mode === "mailbox" ? "accent-primary" : "accent-foreground-muted"
                    }
                  />
                )}
                <Text
                  numberOfLines={1}
                  className="min-w-0 flex-1 text-sm font-t3-medium text-foreground"
                >
                  {name.trim() || gt`Untitled view`}
                </Text>
              </View>
              <SegmentedControl options={iconModes} selected={iconMode} onSelect={setIconMode} />
              <AppTextInput
                key={iconMode}
                autoCorrect={false}
                autoCapitalize="none"
                accessibilityLabel={iconInputLabel}
                placeholder={iconInputLabel}
                value={
                  iconMode === "lucide"
                    ? iconSearch
                    : iconMode === "emoji"
                      ? iconEmoji
                      : iconLetters
                }
                onChangeText={(value) => {
                  if (iconMode === "lucide") setIconSearch(value);
                  else if (iconMode === "emoji") setIconEmoji(value);
                  else setIconLetters(value);
                }}
                className="min-h-11 rounded-xl bg-subtle px-3.5 text-sm text-foreground"
              />
              {iconMode !== "emoji" ? (
                <View className="flex-row flex-wrap">
                  {ProjectIconColor.literals.map((color) => (
                    <Pressable
                      key={color}
                      accessibilityRole="button"
                      accessibilityLabel={m(groupIconColorLabels[color])}
                      accessibilityState={{ selected: iconColor === color }}
                      className="size-[40px] items-center justify-center"
                      onPress={() => {
                        setIconColor(color);
                        if (iconMode === "lucide" && iconName === undefined) {
                          setIconName("folder-code");
                        }
                      }}
                    >
                      <View
                        className="size-7 items-center justify-center rounded-full"
                        style={{
                          borderColor: PROJECT_ICON_COLORS[color],
                          borderWidth: iconColor === color ? 2 : 0,
                        }}
                      >
                        <View
                          className="size-5 rounded-full"
                          style={{ backgroundColor: PROJECT_ICON_COLORS[color] }}
                        />
                      </View>
                    </Pressable>
                  ))}
                </View>
              ) : null}
              {iconMode === "lucide" ? (
                <View className="flex-row flex-wrap">
                  {iconNames.length === 0 ? (
                    <Text className="text-xs text-foreground-muted">{gt`No results`}</Text>
                  ) : null}
                  {iconNames.map((optionName) => (
                    <Pressable
                      key={optionName}
                      accessibilityRole="button"
                      accessibilityLabel={optionName}
                      accessibilityState={{ selected: iconName === optionName }}
                      className={cn(
                        "size-[40px] items-center justify-center rounded-xl",
                        iconName === optionName && "bg-subtle",
                      )}
                      onPress={() => setIconName(optionName)}
                    >
                      <ThreadGroupIcon
                        icon={{ kind: "lucide", name: optionName, color: iconColor }}
                        size={20}
                      />
                    </Pressable>
                  ))}
                </View>
              ) : null}
            </View>
          </View>

          {props.onDelete ? (
            <Pressable
              onPress={props.onDelete}
              className="mt-2 items-center rounded-xl border border-danger-foreground/30 py-3"
            >
              <Text className="text-sm font-t3-medium text-danger-foreground">
                <T>Delete view</T>
              </Text>
            </Pressable>
          ) : null}
        </ScrollView>
      </KeyboardAvoidingView>
    </View>
  );
}
