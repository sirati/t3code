import { useAtomValue } from "@effect/atom-react";
import {
  createThreadViewId,
  sanitizeThreadViewName,
  threadViewNameError,
} from "@t3tools/client-runtime/state/thread-list";
import {
  DEFAULT_THREAD_VIEW_ID,
  THREAD_VIEW_NAME_MAX_LENGTH,
  type ThreadView,
  type ThreadViewGroupMode,
  type ThreadViewMode,
  type ThreadViewPinMode,
  type ThreadViewPinnedBehavior,
  type ThreadViewWorkingVisibility,
} from "@t3tools/contracts";
import { T, useGT } from "gt-react-native";
import { useState } from "react";
import { Modal, Pressable, ScrollView, Switch, TextInput, View } from "react-native";
import { SafeAreaProvider, SafeAreaView } from "react-native-safe-area-context";

import { SymbolView } from "../../../components/ui/AppSymbol";
import { AppText as Text } from "../../../components/ui/AppText";
import { SheetHeader } from "../../../components/ui/SheetHeader";
import { cn } from "../../../lib/cn";
import { useProjects } from "../../../state/entities";
import {
  closeThreadViewSwitcher,
  threadViewSwitcherOpenAtom,
  useMobileThreadViews,
} from "../../../state/threadViews";
import { useMobileWorkspaces } from "../../../state/workspaceProfiles";

export function ThreadViewSwitcherHost() {
  const open = useAtomValue(threadViewSwitcherOpenAtom);
  if (!open) return null;
  return <ThreadViewSwitcherModal />;
}

function ThreadViewSwitcherModal() {
  const gt = useGT();
  const projects = useProjects();
  const { views, activeView, selectView, saveView, removeView } = useMobileThreadViews();
  const { workspaces, activeWorkspace, selectWorkspace } = useMobileWorkspaces();
  const [editingView, setEditingView] = useState<ThreadView | "new" | null>(null);

  return (
    <Modal
      visible
      animationType="slide"
      presentationStyle="pageSheet"
      onRequestClose={closeThreadViewSwitcher}
    >
      <SafeAreaProvider>
        <SafeAreaView className="flex-1 bg-sheet" edges={["top", "bottom"]}>
          {editingView !== null ? (
            <MobileViewEditor
              initialView={editingView === "new" ? null : editingView}
              existingViews={views}
              projects={projects}
              onCancel={() => setEditingView(null)}
              onSave={(saved) => {
                saveView(saved);
                selectView(saved.id);
                setEditingView(null);
                closeThreadViewSwitcher();
              }}
              onDelete={
                editingView !== "new" && editingView.id !== DEFAULT_THREAD_VIEW_ID
                  ? () => {
                      removeView(editingView.id);
                      setEditingView(null);
                    }
                  : undefined
              }
            />
          ) : (
            <View className="flex-1">
              <SheetHeader
                presentation="inline"
                title={gt`Views`}
                onClose={closeThreadViewSwitcher}
                actions={[
                  {
                    icon: "plus",
                    accessibilityLabel: gt`New view`,
                    onPress: () => setEditingView("new"),
                  },
                ]}
              />
              <ScrollView className="flex-1" contentContainerClassName="gap-1.5 px-4 py-3">
                {workspaces.length > 1 ? (
                  <View className="mb-2 gap-1.5">
                    <Text className="px-1 text-xs font-medium text-foreground-muted">
                      <T>Workspaces</T>
                    </Text>
                    <View className="flex-row flex-wrap gap-1.5">
                      {workspaces.map((workspace) => {
                        const isSelected = workspace.id === activeWorkspace.id;
                        return (
                          <Pressable
                            key={workspace.id}
                            accessibilityRole="button"
                            accessibilityState={{ selected: isSelected }}
                            onPress={() => {
                              selectWorkspace(workspace.id);
                              closeThreadViewSwitcher();
                            }}
                            className={cn(
                              "rounded-full border px-3 py-1.5",
                              isSelected
                                ? "border-primary/40 bg-primary/15"
                                : "border-border-subtle bg-card",
                            )}
                          >
                            <Text
                              className={cn(
                                "text-xs font-medium",
                                isSelected ? "text-primary" : "text-foreground",
                              )}
                            >
                              {workspace.name}
                            </Text>
                          </Pressable>
                        );
                      })}
                    </View>
                  </View>
                ) : null}
                {views.map((view) => {
                  const selected = view.id === activeView.id;
                  const isCustom = view.id !== DEFAULT_THREAD_VIEW_ID;
                  return (
                    <View
                      key={view.id}
                      className={cn(
                        "flex-row items-center rounded-xl border px-3.5 py-3",
                        selected
                          ? "border-primary/40 bg-primary/10"
                          : "border-border-subtle bg-card",
                      )}
                    >
                      <Pressable
                        className="flex-1 flex-row items-center gap-3"
                        accessibilityRole="button"
                        accessibilityState={{ selected }}
                        onPress={() => {
                          selectView(view.id);
                          closeThreadViewSwitcher();
                        }}
                      >
                        <SymbolView
                          name={view.mode === "mailbox" ? "envelope.badge" : "square.grid.2x2"}
                          size={18}
                          tintColorClassName={
                            view.mode === "mailbox" ? "accent-primary" : "accent-foreground-muted"
                          }
                        />
                        <View className="min-w-0 flex-1">
                          <View className="flex-row items-center gap-2">
                            <Text
                              className="text-base font-t3-medium text-foreground"
                              numberOfLines={1}
                            >
                              {view.name}
                            </Text>
                            {view.mode === "mailbox" ? (
                              <View className="rounded bg-primary/15 px-1.5 py-0.5">
                                <Text className="text-[11px] font-t3-medium text-primary">
                                  <T>Mailbox</T>
                                </Text>
                              </View>
                            ) : null}
                          </View>
                          <Text className="text-xs text-foreground-muted" numberOfLines={1}>
                            {view.projectKeys.length === 0
                              ? gt`All projects`
                              : gt`${{ count: view.projectKeys.length }} selected projects`}
                          </Text>
                        </View>
                        {selected ? (
                          <SymbolView
                            name="checkmark"
                            size={16}
                            tintColorClassName="accent-primary"
                          />
                        ) : null}
                      </Pressable>
                      {isCustom ? (
                        <Pressable
                          className="ml-2 p-1.5"
                          accessibilityRole="button"
                          accessibilityLabel={gt`Edit ${{ name: view.name }}`}
                          onPress={() => setEditingView(view)}
                        >
                          <SymbolView
                            name="pencil"
                            size={16}
                            tintColorClassName="accent-foreground-muted"
                          />
                        </Pressable>
                      ) : null}
                    </View>
                  );
                })}
              </ScrollView>
            </View>
          )}
        </SafeAreaView>
      </SafeAreaProvider>
    </Modal>
  );
}

function MobileViewEditor(props: {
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
  const gt = useGT();
  const [name, setName] = useState(props.initialView?.name ?? "");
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

  const error = threadViewNameError(name, props.existingViews, props.initialView?.id ?? null);
  const listedProjects = props.projects.filter((project) => !project.isScratch);

  const handleSave = () => {
    setSubmitted(true);
    if (error !== null) return;
    const sanitizedName = sanitizeThreadViewName(name);
    const id = props.initialView?.id ?? createThreadViewId(sanitizedName, props.existingViews);
    props.onSave({
      id,
      name: sanitizedName,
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
    <View className="flex-1">
      <SheetHeader
        presentation="inline"
        title={props.initialView ? gt`Edit view` : gt`New view`}
        onCancel={props.onCancel}
        confirm={{ label: gt`Save`, onPress: handleSave }}
      />
      <ScrollView className="flex-1" contentContainerClassName="gap-4 px-4 py-3">
        <View className="gap-1.5">
          <Text className="text-xs font-t3-medium text-foreground-muted">
            <T>Name</T>
          </Text>
          <TextInput
            value={name}
            onChangeText={setName}
            maxLength={THREAD_VIEW_NAME_MAX_LENGTH}
            placeholder={gt`e.g. Inbox, Reviews`}
            className="rounded-xl border border-border-subtle bg-card px-3.5 py-2.5 text-base text-foreground"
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
          <Switch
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
              listedProjects.map((project) => {
                const key = `${project.environmentId}:${project.id}`;
                const checked = selectedProjects.has(key);
                return (
                  <Pressable
                    key={key}
                    className="flex-row items-center justify-between border-b border-border-subtle px-3.5 py-2.5 last:border-b-0"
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
                      <SymbolView name="checkmark" size={16} tintColorClassName="accent-primary" />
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
              {(["top", "follow-working", "ignore"] as ReadonlyArray<ThreadViewPinnedBehavior>).map(
                (option) => (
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
                ),
              )}
            </View>
          </View>
        ) : null}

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
    </View>
  );
}
