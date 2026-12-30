import { useAtomValue } from "@effect/atom-react";
import { randomUUID } from "../lib/utils";
import { thrownErrorMessage } from "@t3tools/client-runtime/errors";
import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/models";
import { squashAtomCommandFailure } from "@t3tools/client-runtime/state/runtime";
import { scopedThreadKey, scopeThreadRef } from "@t3tools/client-runtime/environment";
import { listedThreadGroups, threadGroupName } from "@t3tools/client-runtime/state/thread-groups";
import {
  filterVisibleThreadListThreads,
  isViewGroupingEnabled,
  projectThreadsForViewGroups,
  resolveThreadGroupInView,
  usesDefaultViewGroups,
} from "@t3tools/client-runtime/state/thread-list";
import type { ThreadGroup } from "@t3tools/contracts";
import { Atom } from "effect/reactivity";
import { T, useGT, useMessages } from "gt-react";
import { ListTreeIcon } from "lucide-react";
import { lazy, Suspense, useState } from "react";
import { create } from "zustand";

import { appAtomRegistry } from "../rpc/atomRegistry";
import { readEnvironmentThreadGroupsEnabled, readThreadShells } from "../state/entities";
import { readActiveThreadView, setThreadGroupsInViewImperative } from "../state/threadViews";
import { useThreadViews } from "../hooks/useThreadViews";
import { environmentThreadShells, threadEnvironment } from "../state/threads";
import { useOrchestrationCommand } from "../state/use-orchestration-command";
import { textDirection } from "../textDirection";
import { Button } from "./ui/button";
import { DialogWindow } from "./DialogWindow";
import {
  Dialog,
  DialogPopup,
  DialogHeader,
  DialogTitle,
  DialogDescription,
  DialogPanel,
  DialogFooter,
} from "./ui/dialog";
import { Input } from "./ui/input";
import { toastManager } from "./ui/toast";
import { ThreadGroupIcon } from "./ProjectFavicon";

// The full Lucide set loads only when a group is edited.
const GroupIconEditor = lazy(() => import("./ThreadGroupIconEditor"));

type Thread = EnvironmentThreadShell;
type Request =
  | { kind: "add"; threads: readonly Thread[] }
  | { kind: "rename" | "dissolve"; threads: readonly Thread[]; group: ThreadGroup };

const useRequest = create<{ request: (Request & { key: string }) | null }>(() => ({
  request: null,
}));
export function openThreadGroupDialog(request: Request) {
  useRequest.setState({ request: { ...request, key: randomUUID() } });
}

export function ThreadGroupDialogHost() {
  const request = useRequest((s) => s.request);
  if (!request) return null;
  const close = () => {
    if (useRequest.getState().request === request) useRequest.setState({ request: null });
  };
  return (
    <DialogWindow key={request.key} onWindowClosed={close}>
      <ThreadGroupDialog request={request} close={close} />
    </DialogWindow>
  );
}

type GroupChange = { readonly thread: Thread; readonly group: ThreadGroup | null };

/** The changes that take each grouped thread out of its group. */
export function ungrouped(threads: readonly Thread[]): GroupChange[] {
  const activeView = readActiveThreadView();
  if (!isViewGroupingEnabled(activeView)) return [];
  if (usesDefaultViewGroups(activeView)) {
    return threads.flatMap((thread) => (thread.group ? [{ thread, group: null }] : []));
  }
  return threads.flatMap((thread) => {
    const key = scopedThreadKey(scopeThreadRef(thread.environmentId, thread.id));
    return resolveThreadGroupInView(activeView, key, thread.group) ? [{ thread, group: null }] : [];
  });
}

/**
 * The groups a menu offers for `threads`, by name: each unsettled group that does not hold all
 * of them.
 * Null when grouping is disabled in the active view or (in default/same_as_default mode) a
 * thread's machine has Thread groups off, so the menu has no group items.
 */
export function joinableGroups(threads: readonly Thread[]): ThreadGroup[] | null {
  const activeView = readActiveThreadView();
  if (!isViewGroupingEnabled(activeView)) return null;
  if (usesDefaultViewGroups(activeView)) {
    if (!threads.every((thread) => readEnvironmentThreadGroupsEnabled(thread.environmentId)))
      return null;
    return appAtomRegistry
      .get(environmentThreadShells.listedThreadGroupsAtom)
      .filter((group) => threads.some((thread) => thread.group?.id !== group.id));
  }
  const visibleProjected = projectThreadsForViewGroups(
    filterVisibleThreadListThreads(readThreadShells(), {
      delegatedUnderParent: appAtomRegistry.get(environmentThreadShells.delegatedUnderParentAtom),
    }),
    activeView,
  );
  return listedThreadGroups(visibleProjected).filter((group) =>
    threads.some((thread) => {
      const key = scopedThreadKey(scopeThreadRef(thread.environmentId, thread.id));
      return resolveThreadGroupInView(activeView, key, thread.group)?.id !== group.id;
    }),
  );
}

/**
 * Moves threads into or out of groups, each on its own environment (or in the active custom view
 * when its groupMode is `separate` or `inherit`). A thread that changed group since the caller
 * read it keeps its newer group. Returns the changes that failed.
 */
export function useSetThreadGroups() {
  const gt = useGT();
  const m = useMessages();
  const setGroup = useOrchestrationCommand(threadEnvironment.setGroup, { reportFailure: false });
  return async (changes: readonly GroupChange[]): Promise<readonly GroupChange[]> => {
    const activeView = readActiveThreadView();
    if (!isViewGroupingEnabled(activeView)) return [];
    if (!usesDefaultViewGroups(activeView)) {
      setThreadGroupsInViewImperative(
        activeView.id,
        changes.map(({ thread, group }) => ({
          threadKey: scopedThreadKey(scopeThreadRef(thread.environmentId, thread.id)),
          group,
        })),
      );
      return [];
    }
    const results = await Promise.all(
      changes.map(({ thread, group }) =>
        setGroup({
          environmentId: thread.environmentId,
          input: { threadId: thread.id, group, expectedGroup: thread.group ?? null },
        }),
      ),
    );
    const failed = results.find((result) => result._tag === "Failure");
    if (failed) {
      toastManager.add({
        type: "error",
        title: gt`Some threads could not be updated`,
        description:
          thrownErrorMessage(squashAtomCommandFailure(failed), m) ??
          gt`Check the connection and try again.`,
      });
    }
    return changes.filter((_, index) => results[index]?._tag === "Failure");
  };
}

const EMPTY_THREAD_GROUPS_ATOM = Atom.make<ReadonlyArray<ThreadGroup>>(Object.freeze([]));
const ZERO_MEMBER_COUNT_ATOM = Atom.make(0);

const visibleThreadsAtom = Atom.make((get) =>
  filterVisibleThreadListThreads(get(environmentThreadShells.threadShellsAtom), {
    delegatedUnderParent: get(environmentThreadShells.delegatedUnderParentAtom),
  }),
);

const visibleGroupMemberCountAtom = Atom.family((groupId: string) =>
  Atom.make(
    (get) => get(visibleThreadsAtom).filter((thread) => thread.group?.id === groupId).length,
  ),
);

function ThreadGroupDialog({ request, close }: { request: Request; close: () => void }) {
  const gt = useGT();
  const {
    activeView,
    setThreadGroups: setViewThreadGroups,
    editThreadGroup: editViewThreadGroup,
  } = useThreadViews();
  const usesDefaultGroups = usesDefaultViewGroups(activeView);
  const defaultListedGroups = useAtomValue(
    usesDefaultGroups && request.kind === "add"
      ? environmentThreadShells.listedThreadGroupsAtom
      : EMPTY_THREAD_GROUPS_ATOM,
  );
  const defaultMemberCount = useAtomValue(
    usesDefaultGroups && request.kind === "rename"
      ? visibleGroupMemberCountAtom(request.group.id)
      : ZERO_MEMBER_COUNT_ATOM,
  );
  const allVisibleThreads = useAtomValue(visibleThreadsAtom);
  const projectedVisibleThreads = usesDefaultGroups
    ? allVisibleThreads
    : projectThreadsForViewGroups(allVisibleThreads, activeView);
  const listedGroups = usesDefaultGroups
    ? defaultListedGroups
    : request.kind === "add"
      ? listedThreadGroups(projectedVisibleThreads)
      : [];
  const memberCount = usesDefaultGroups
    ? defaultMemberCount
    : request.kind === "rename"
      ? projectedVisibleThreads.filter((thread) => thread.group?.id === request.group.id).length
      : 0;
  const [name, setName] = useState(request.kind === "rename" ? request.group.name : "");
  // The heading may miss the icon when a filter hides the member that holds it.
  const [icon, setIcon] = useState<ThreadGroup["icon"] | null>(() => {
    if (request.kind !== "rename") return undefined;
    if (request.group.icon) return request.group.icon;
    const shells = usesDefaultGroups
      ? readThreadShells()
      : projectThreadsForViewGroups(readThreadShells(), activeView);
    return shells.find((thread) => thread.group?.id === request.group.id && thread.group.icon)
      ?.group?.icon;
  });
  const [busy, setBusy] = useState(false);
  // A new group is in the list before the reply, but the dialog that makes it must not offer it.
  const [groups, setOfferedGroups] = useState(listedGroups);
  if (!busy && groups !== listedGroups) setOfferedGroups(listedGroups);
  // After a partial failure, retry only the threads that did not move: the moved ones no longer
  // match their snapshot group, so resending them would fail the server's membership check.
  const [pendingThreads, setPendingThreads] = useState(
    request.kind === "add" ? request.threads : [],
  );
  const setGroups = useSetThreadGroups();
  const removing = request.kind === "dissolve";
  const groupName = threadGroupName(name);
  // Match only offered groups so typing a name cannot silently reopen a settled group.
  const namedGroup =
    request.kind === "add"
      ? groups.find((g) => g.name.toLowerCase() === groupName?.toLowerCase())
      : undefined;

  const apply = async (target: ThreadGroup | null) => {
    if (!isViewGroupingEnabled(activeView)) {
      close();
      return;
    }
    setBusy(true);
    if (!usesDefaultGroups) {
      if (request.kind === "add") {
        setViewThreadGroups(
          activeView.id,
          pendingThreads.map((thread) => ({
            threadKey: scopedThreadKey(scopeThreadRef(thread.environmentId, thread.id)),
            group: target,
          })),
        );
      } else {
        editViewThreadGroup(activeView.id, request.group.id, target, readThreadShells());
      }
      close();
      return;
    }
    // A rename or ungroup covers every member, including threads a filter or the archive hides.
    const targets =
      request.kind === "add"
        ? pendingThreads
        : readThreadShells().filter((thread) => thread.group?.id === request.group.id);
    const failed = await setGroups(targets.map((thread) => ({ thread, group: target })));
    if (failed.length === 0) {
      close();
      return;
    }
    setPendingThreads(failed.map((change) => change.thread));
    setBusy(false);
  };

  const title =
    request.kind === "rename" ? gt`Edit group` : removing ? gt`Ungroup threads` : gt`Add to group`;
  const submit = () => {
    if (busy) return;
    if (removing) return void apply(null);
    if (groupName === null || icon === null) return;
    void apply(
      request.kind === "rename"
        ? { id: request.group.id, name: groupName, ...(icon ? { icon } : {}) }
        : (namedGroup ?? { id: randomUUID(), name: groupName }),
    );
  };
  return (
    <Dialog
      open
      onOpenChange={(open) => {
        if (!open && !busy) close();
      }}
    >
      <DialogPopup className={request.kind === "rename" ? "sm:w-[34rem]" : "sm:max-w-md"}>
        <form
          className="flex min-h-0 flex-col"
          onSubmit={(event) => {
            event.preventDefault();
            submit();
          }}
        >
          <DialogHeader>
            <DialogTitle>
              <span className="flex items-center gap-2">
                <ListTreeIcon className="size-4" />
                {title}
              </span>
            </DialogTitle>
            {removing ? (
              <DialogDescription>
                <T>Threads stay in their current lists.</T>
              </DialogDescription>
            ) : request.kind === "rename" ? (
              <DialogDescription>
                <T>Change the group's name, icon, and color.</T>
              </DialogDescription>
            ) : null}
          </DialogHeader>
          <DialogPanel>
            {request.kind === "rename" ? (
              <Suspense fallback={<div className="h-[34rem]" />}>
                <GroupIconEditor
                  name={name}
                  onNameChange={setName}
                  fallbackName={request.group.name}
                  icon={icon}
                  onIconChange={setIcon}
                  count={memberCount}
                />
              </Suspense>
            ) : removing ? null : (
              <Input
                aria-label={gt`Group name`}
                autoFocus
                placeholder={gt`Group name`}
                value={name}
                maxLength={80}
                onChange={(event) => setName(event.target.value)}
              />
            )}
            {request.kind === "add" && groups.length > 0 ? (
              <div className="mt-3 flex flex-col">
                {groups
                  .filter(
                    (g) =>
                      request.threads.some((t) => {
                        const key = scopedThreadKey(scopeThreadRef(t.environmentId, t.id));
                        return resolveThreadGroupInView(activeView, key, t.group)?.id !== g.id;
                      }) && g.name.toLowerCase().includes((groupName ?? "").toLowerCase()),
                  )
                  .map((g) => (
                    <button
                      key={g.id}
                      type="button"
                      disabled={busy}
                      onClick={() => void apply(g)}
                      className="flex h-9 cursor-pointer items-center gap-2 rounded-md px-2 text-left text-sm hover:bg-accent"
                    >
                      <ThreadGroupIcon
                        icon={g.icon}
                        className="size-4 shrink-0 text-muted-foreground"
                      />
                      <span className="truncate" dir={textDirection(g.name)}>
                        {g.name}
                      </span>
                    </button>
                  ))}
              </div>
            ) : null}
          </DialogPanel>
          <DialogFooter>
            <Button type="button" variant="outline" disabled={busy} onClick={close}>
              <T>Cancel</T>
            </Button>
            <Button
              type="submit"
              disabled={busy || (!removing && (groupName === null || icon === null))}
            >
              {removing
                ? title
                : request.kind === "rename"
                  ? gt`Save`
                  : namedGroup
                    ? gt`Add to group`
                    : gt`Create group`}
            </Button>
          </DialogFooter>
        </form>
      </DialogPopup>
    </Dialog>
  );
}
