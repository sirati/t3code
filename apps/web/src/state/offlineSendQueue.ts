import { scopedThreadKey } from "@t3tools/client-runtime/environment";
import type { ComposerDispatchMode } from "@t3tools/client-runtime/state/composer-dispatch";
import type { EnvironmentId, MessageId, ProjectId } from "@t3tools/contracts/baseSchemas";
import type {
  EnvironmentContextRecord,
  ResponseContextRecord,
  ThreadContextRecord,
} from "@t3tools/contracts/composerContext";
import type { ScopedThreadRef } from "@t3tools/contracts/environment";
import type { PreviewAnnotationPayload } from "@t3tools/contracts/ipc";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type { ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import type { ProviderInteractionMode, RuntimeMode } from "@t3tools/contracts/providerPolicy";
import type { ServerProvider } from "@t3tools/contracts/server";
import { trimMessageText } from "@t3tools/shared/model";
import { useStore } from "zustand";
import { createStore, type StoreApi } from "zustand/vanilla";

import type { ComposerSubmissionIntent } from "../composer-logic";
import type {
  ComposerFileAttachment,
  ComposerImageAttachment,
  DraftId,
  DraftSessionState,
  DraftThreadEnvMode,
} from "../composerDraftStore";
import type { TerminalContextDraft } from "../lib/terminalContext";
import { newMessageId, randomUUID } from "../lib/utils";
import type { ReviewCommentContext } from "../reviewCommentContext";

export type OfflineQueuedDeliveryIntent = ComposerDispatchMode;
export type OfflineQueuedItemStatus = "queued" | "sending" | "retry_pending";
export type OfflineQueuedFailureKind = "disconnected" | "error";

export interface OfflineQueuedMessageContext {
  readonly terminalContexts: ReadonlyArray<TerminalContextDraft>;
  readonly previewAnnotations: ReadonlyArray<PreviewAnnotationPayload>;
  readonly reviewComments: ReadonlyArray<ReviewCommentContext>;
  readonly threadContexts: ReadonlyArray<ThreadContextRecord>;
  readonly environmentContexts: ReadonlyArray<EnvironmentContextRecord>;
  readonly replyTo: ResponseContextRecord | null;
}

export interface OfflineQueuedDraftBootstrap {
  readonly draftId: DraftId | null;
  readonly projectId: ProjectId;
  readonly projectTitle: string;
  readonly projectWorkspaceRoot: string;
  readonly isScratchProject: boolean;
  readonly sendEnvMode: DraftThreadEnvMode;
  readonly branch: string | null;
  readonly worktreePath: string | null;
  readonly startFromOrigin: boolean;
  readonly worktreeRepositories?: ReadonlyArray<{ readonly path: string }> | undefined;
  readonly createdAt: string;
  readonly group?: DraftSessionState["group"] | undefined;
}

export interface OfflineQueuedProviderFormat {
  readonly provider: ProviderDriverKind;
  readonly model: string;
  readonly models: ReadonlyArray<ServerProvider["models"][number]>;
  readonly effort: string | null;
}

export interface OfflineQueuedMessage {
  readonly id: string;
  readonly messageId: MessageId;
  readonly threadRef: ScopedThreadRef;
  readonly text: string;
  readonly images: ReadonlyArray<ComposerImageAttachment>;
  readonly files: ReadonlyArray<ComposerFileAttachment>;
  readonly context: OfflineQueuedMessageContext;
  readonly deliveryIntent: OfflineQueuedDeliveryIntent;
  readonly submissionIntent: ComposerSubmissionIntent;
  readonly modelSelection: ModelSelection;
  readonly runtimeMode: RuntimeMode;
  readonly interactionMode: ProviderInteractionMode;
  readonly createdAt: string;
  readonly status: OfflineQueuedItemStatus;
  readonly failureKind: OfflineQueuedFailureKind | null;
  readonly lastError: string | null;
  readonly retryCount: number;
  readonly draftBootstrap: OfflineQueuedDraftBootstrap | null;
  readonly providerFormat: OfflineQueuedProviderFormat | null;
}

export interface OfflineQueueDragState {
  /** Stable id of the item currently held or dragged. */
  readonly itemId: string;
  /** Live index of the dragged item in the thread's queue. */
  readonly originIndex: number;
  /** Slot index where the item would land if released right now. */
  readonly dropIndex: number;
}

export interface OfflineThreadQueueState {
  readonly items: ReadonlyArray<OfflineQueuedMessage>;
  readonly editingItemId: string | null;
  readonly dragState: OfflineQueueDragState | null;
}

export interface OfflineSendQueueStoreState {
  readonly byThreadKey: Readonly<Record<string, OfflineThreadQueueState>>;
}

export type OfflineSendDispatchResult =
  | { readonly status: "sent" }
  | { readonly status: "disconnected"; readonly error?: string | null }
  | { readonly status: "failed"; readonly error: string };

export type OfflineSendQueueSaveEditResult =
  | { readonly ok: true; readonly item: OfflineQueuedMessage }
  | { readonly ok: false; readonly reason: "not_found" | "sending" | "empty" };

export interface EnqueueOfflineMessageInput {
  readonly id?: string;
  readonly messageId?: MessageId;
  readonly threadRef: ScopedThreadRef;
  readonly text: string;
  readonly images?: ReadonlyArray<ComposerImageAttachment>;
  readonly files?: ReadonlyArray<ComposerFileAttachment>;
  readonly context?: Partial<OfflineQueuedMessageContext>;
  readonly deliveryIntent?: OfflineQueuedDeliveryIntent;
  readonly submissionIntent?: ComposerSubmissionIntent;
  readonly modelSelection: ModelSelection;
  readonly runtimeMode: RuntimeMode;
  readonly interactionMode: ProviderInteractionMode;
  readonly createdAt?: string;
  readonly draftBootstrap?: OfflineQueuedDraftBootstrap | null;
  readonly providerFormat?: OfflineQueuedProviderFormat | null;
}

export type OfflineSendQueueStorage = Pick<Storage, "getItem" | "setItem" | "removeItem">;

export interface OfflineSendQueueControllerOptions {
  readonly dispatchItem: (item: OfflineQueuedMessage) => Promise<OfflineSendDispatchResult>;
  readonly isEnvironmentConnected?: (environmentId: EnvironmentId) => boolean;
  readonly storage?: OfflineSendQueueStorage | null;
  readonly storageKey?: string;
  readonly createId?: () => string;
  readonly createMessageId?: () => MessageId;
  readonly now?: () => string;
  readonly onQueuedEnvironmentsChange?: (environmentIds: ReadonlySet<EnvironmentId>) => void;
}

export const OFFLINE_SEND_QUEUE_STORAGE_KEY = "t3code:offline-send-queue:v1";

export const EMPTY_OFFLINE_QUEUE_CONTEXT: OfflineQueuedMessageContext = {
  terminalContexts: [],
  previewAnnotations: [],
  reviewComments: [],
  threadContexts: [],
  environmentContexts: [],
  replyTo: null,
};

export const EMPTY_OFFLINE_THREAD_QUEUE_STATE: OfflineThreadQueueState = {
  items: [],
  editingItemId: null,
  dragState: null,
};

const EMPTY_ITEMS: ReadonlyArray<OfflineQueuedMessage> = [];

/** Index of the item currently being edited, or Infinity when no edit is open. */
export function computeEditBarrierIndex(
  items: ReadonlyArray<Pick<OfflineQueuedMessage, "id">>,
  editingItemId: string | null,
): number {
  if (editingItemId === null) return Infinity;
  const idx = items.findIndex((item) => item.id === editingItemId);
  return idx >= 0 ? idx : Infinity;
}

/**
 * Dual-position drag barrier: protects every item at or after BOTH the item's
 * original position and its current drop preview slot.
 */
export function computeDragBarrierIndex(
  items: ReadonlyArray<Pick<OfflineQueuedMessage, "id">>,
  dragState: OfflineQueueDragState | null,
): number {
  if (dragState === null) return Infinity;
  const liveOriginIndex = items.findIndex((item) => item.id === dragState.itemId);
  if (liveOriginIndex < 0) return Infinity;
  return Math.min(liveOriginIndex, dragState.dropIndex);
}

/** Combined send barrier index across active inline editing and active pointer drag. */
export function computeSendBarrierIndex(state: {
  readonly items: ReadonlyArray<Pick<OfflineQueuedMessage, "id">>;
  readonly editingItemId: string | null;
  readonly dragState: OfflineQueueDragState | null;
}): number {
  return Math.min(
    computeEditBarrierIndex(state.items, state.editingItemId),
    computeDragBarrierIndex(state.items, state.dragState),
  );
}

/** Whether the queued item at `index` is strictly before the active send barrier. */
export function canSendQueuedItemAtIndex(index: number, sendBarrierIndex: number): boolean {
  return index >= 0 && index < sendBarrierIndex;
}

/**
 * Keeps an active drag's origin and drop indices locked onto the exact same boundary
 * after an item shifts out (e.g. an unblocked head item completes sending or is deleted).
 */
export function reconcileDragStateAfterRemoval(
  itemsAfterRemoval: ReadonlyArray<Pick<OfflineQueuedMessage, "id">>,
  dragState: OfflineQueueDragState | null,
  removedIndex: number,
  removedItemId: string,
): OfflineQueueDragState | null {
  if (dragState === null || dragState.itemId === removedItemId || itemsAfterRemoval.length === 0) {
    return null;
  }
  const nextOriginIndex = itemsAfterRemoval.findIndex((item) => item.id === dragState.itemId);
  if (nextOriginIndex < 0) {
    return null;
  }
  const shiftedDropIndex =
    removedIndex >= 0 && removedIndex < dragState.dropIndex
      ? dragState.dropIndex - 1
      : dragState.dropIndex;
  const clampedDropIndex = Math.max(0, Math.min(itemsAfterRemoval.length - 1, shiftedDropIndex));
  return {
    itemId: dragState.itemId,
    originIndex: nextOriginIndex,
    dropIndex: clampedDropIndex,
  };
}

/** Moves the item at `originIndex` to `dropIndex`, leaving any in-flight head item at index 0. */
export function reorderOfflineQueueItems(
  items: ReadonlyArray<OfflineQueuedMessage>,
  originIndex: number,
  dropIndex: number,
): ReadonlyArray<OfflineQueuedMessage> {
  if (originIndex < 0 || originIndex >= items.length) return items;
  const minTargetIndex = items[0]?.status === "sending" ? 1 : 0;
  if (originIndex < minTargetIndex) return items;
  const targetIndex = Math.max(minTargetIndex, Math.min(items.length - 1, Math.floor(dropIndex)));
  if (targetIndex === originIndex) return items;
  const next = [...items];
  const [moved] = next.splice(originIndex, 1);
  if (!moved) return items;
  next.splice(targetIndex, 0, moved);
  return next;
}

function revokeItemImagePreviews(item: Pick<OfflineQueuedMessage, "images">): void {
  if (typeof URL === "undefined" || typeof URL.revokeObjectURL !== "function") return;
  for (const image of item.images) {
    if (image.previewUrl.startsWith("blob:")) {
      URL.revokeObjectURL(image.previewUrl);
    }
  }
}

interface PersistedOfflineQueueItem {
  readonly id: string;
  readonly messageId: MessageId;
  readonly threadRef: ScopedThreadRef;
  readonly text: string;
  readonly context: OfflineQueuedMessageContext;
  readonly deliveryIntent: OfflineQueuedDeliveryIntent;
  readonly submissionIntent: ComposerSubmissionIntent;
  readonly modelSelection: ModelSelection;
  readonly runtimeMode: RuntimeMode;
  readonly interactionMode: ProviderInteractionMode;
  readonly createdAt: string;
  readonly failureKind: OfflineQueuedFailureKind | null;
  readonly lastError: string | null;
  readonly retryCount: number;
  readonly draftBootstrap: OfflineQueuedDraftBootstrap | null;
}

interface PersistedOfflineQueuePayload {
  readonly version: 1;
  readonly byThreadKey: Readonly<Record<string, ReadonlyArray<PersistedOfflineQueueItem>>>;
}

function isObjectRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null;
}

function hydrateFromStorage(
  storage: OfflineSendQueueStorage | null,
  storageKey: string,
): Record<string, OfflineThreadQueueState> {
  if (!storage) return {};
  try {
    const raw = storage.getItem(storageKey);
    if (!raw) return {};
    const parsed: unknown = JSON.parse(raw);
    if (!isObjectRecord(parsed) || parsed.version !== 1 || !isObjectRecord(parsed.byThreadKey)) {
      return {};
    }
    const byThreadKey: Record<string, OfflineThreadQueueState> = {};
    for (const [threadKey, entries] of Object.entries(parsed.byThreadKey)) {
      if (!Array.isArray(entries)) continue;
      const items: OfflineQueuedMessage[] = [];
      for (const entry of entries) {
        if (!isObjectRecord(entry)) continue;
        if (
          typeof entry.id !== "string" ||
          typeof entry.messageId !== "string" ||
          typeof entry.text !== "string" ||
          entry.text.trim().length === 0 ||
          !isObjectRecord(entry.threadRef) ||
          typeof entry.threadRef.environmentId !== "string" ||
          typeof entry.threadRef.threadId !== "string" ||
          !isObjectRecord(entry.modelSelection) ||
          typeof entry.runtimeMode !== "string" ||
          typeof entry.interactionMode !== "string" ||
          typeof entry.createdAt !== "string"
        ) {
          continue;
        }
        const persisted = entry as unknown as PersistedOfflineQueueItem;
        items.push({
          id: persisted.id,
          messageId: persisted.messageId,
          threadRef: persisted.threadRef,
          text: persisted.text,
          images: [],
          files: [],
          context: isObjectRecord(persisted.context)
            ? {
                terminalContexts: Array.isArray(persisted.context.terminalContexts)
                  ? persisted.context.terminalContexts
                  : [],
                previewAnnotations: Array.isArray(persisted.context.previewAnnotations)
                  ? persisted.context.previewAnnotations
                  : [],
                reviewComments: Array.isArray(persisted.context.reviewComments)
                  ? persisted.context.reviewComments
                  : [],
                threadContexts: Array.isArray(persisted.context.threadContexts)
                  ? persisted.context.threadContexts
                  : [],
                environmentContexts: Array.isArray(persisted.context.environmentContexts)
                  ? persisted.context.environmentContexts
                  : [],
                replyTo: persisted.context.replyTo ?? null,
              }
            : EMPTY_OFFLINE_QUEUE_CONTEXT,
          deliveryIntent: persisted.deliveryIntent ?? "auto",
          submissionIntent: persisted.submissionIntent ?? "foreground",
          modelSelection: persisted.modelSelection,
          runtimeMode: persisted.runtimeMode,
          interactionMode: persisted.interactionMode,
          createdAt: persisted.createdAt,
          status: persisted.failureKind === "error" ? "retry_pending" : "queued",
          failureKind: persisted.failureKind ?? null,
          lastError: typeof persisted.lastError === "string" ? persisted.lastError : null,
          retryCount: typeof persisted.retryCount === "number" ? persisted.retryCount : 0,
          draftBootstrap: persisted.draftBootstrap ?? null,
          providerFormat: null,
        });
      }
      if (items.length > 0) {
        byThreadKey[threadKey] = {
          items,
          editingItemId: null,
          dragState: null,
        };
      }
    }
    return byThreadKey;
  } catch {
    return {};
  }
}

function persistToStorage(
  storage: OfflineSendQueueStorage | null,
  storageKey: string,
  byThreadKey: Readonly<Record<string, OfflineThreadQueueState>>,
): void {
  if (!storage) return;
  try {
    const serialized: Record<string, PersistedOfflineQueueItem[]> = {};
    let totalSerializable = 0;
    for (const [threadKey, state] of Object.entries(byThreadKey)) {
      const items: PersistedOfflineQueueItem[] = [];
      for (const item of state.items) {
        // File/Blob attachments stay in memory; mirror serializable text/context items only.
        if (item.text.trim().length === 0) continue;
        items.push({
          id: item.id,
          messageId: item.messageId,
          threadRef: item.threadRef,
          text: item.text,
          context: item.context,
          deliveryIntent: item.deliveryIntent,
          submissionIntent: item.submissionIntent,
          modelSelection: item.modelSelection,
          runtimeMode: item.runtimeMode,
          interactionMode: item.interactionMode,
          createdAt: item.createdAt,
          failureKind: item.failureKind,
          lastError: item.lastError,
          retryCount: item.retryCount,
          draftBootstrap: item.draftBootstrap,
        });
      }
      if (items.length > 0) {
        serialized[threadKey] = items;
        totalSerializable += items.length;
      }
    }
    if (totalSerializable === 0) {
      storage.removeItem(storageKey);
      return;
    }
    const payload: PersistedOfflineQueuePayload = {
      version: 1,
      byThreadKey: serialized,
    };
    storage.setItem(storageKey, JSON.stringify(payload));
  } catch {
    // Ignore storage quota / private-mode errors so in-memory queue stays intact.
  }
}

function defaultSessionStorage(): OfflineSendQueueStorage | null {
  try {
    return typeof window !== "undefined" && window.sessionStorage ? window.sessionStorage : null;
  } catch {
    return null;
  }
}

export interface OfflineSendQueueController {
  readonly store: StoreApi<OfflineSendQueueStoreState>;
  readonly getThreadState: (threadKey: string) => OfflineThreadQueueState;
  readonly getItems: (threadKey: string) => ReadonlyArray<OfflineQueuedMessage>;
  readonly hasItems: (threadKey: string) => boolean;
  readonly getSendBarrierIndex: (threadKey: string) => number;
  readonly getQueuedEnvironmentIds: () => ReadonlySet<EnvironmentId>;
  readonly isEnvironmentConnected: (environmentId: EnvironmentId) => boolean;
  readonly setEnvironmentConnected: (environmentId: EnvironmentId, connected: boolean) => void;
  readonly configureRuntime: (runtime: {
    readonly dispatchItem?: (item: OfflineQueuedMessage) => Promise<OfflineSendDispatchResult>;
    readonly isEnvironmentConnected?: (environmentId: EnvironmentId) => boolean;
    readonly onQueuedEnvironmentsChange?: (environmentIds: ReadonlySet<EnvironmentId>) => void;
  }) => void;
  readonly enqueue: (input: EnqueueOfflineMessageInput) => OfflineQueuedMessage;
  readonly beginEdit: (threadKey: string, itemId: string) => boolean;
  readonly saveEdit: (
    threadKey: string,
    itemId: string,
    nextText: string,
  ) => OfflineSendQueueSaveEditResult;
  readonly cancelEdit: (threadKey: string) => void;
  readonly removeItem: (threadKey: string, itemId: string) => boolean;
  readonly beginDrag: (threadKey: string, itemId: string) => boolean;
  readonly updateDragTarget: (threadKey: string, dropIndex: number) => void;
  readonly commitDrag: (threadKey: string) => boolean;
  readonly cancelDrag: (threadKey: string) => void;
  readonly retryItem: (threadKey: string, itemId: string) => void;
  readonly drainThread: (threadKey: string) => Promise<void>;
  readonly drainEnvironment: (environmentId: EnvironmentId) => Promise<void>;
  readonly reset: () => void;
}

export function createOfflineSendQueueController(
  options: OfflineSendQueueControllerOptions,
): OfflineSendQueueController {
  const storage = options.storage === undefined ? null : options.storage;
  const storageKey = options.storageKey ?? OFFLINE_SEND_QUEUE_STORAGE_KEY;
  const createId = options.createId ?? randomUUID;
  const createMessageId = options.createMessageId ?? newMessageId;
  const now = options.now ?? (() => new Date().toISOString());

  let dispatchItemFn = options.dispatchItem;
  let externalIsConnected = options.isEnvironmentConnected;
  let onQueuedEnvironmentsChange = options.onQueuedEnvironmentsChange;

  const connectedByEnvironment = new Map<EnvironmentId, boolean>();
  const inFlightDrains = new Map<string, Promise<void>>();
  const pendingRedrain = new Set<string>();

  const store = createStore<OfflineSendQueueStoreState>(() => ({
    byThreadKey: hydrateFromStorage(storage, storageKey),
  }));

  const getThreadState = (threadKey: string): OfflineThreadQueueState =>
    store.getState().byThreadKey[threadKey] ?? EMPTY_OFFLINE_THREAD_QUEUE_STATE;

  const getItems = (threadKey: string): ReadonlyArray<OfflineQueuedMessage> =>
    getThreadState(threadKey).items;

  const hasItems = (threadKey: string): boolean => getItems(threadKey).length > 0;

  const getSendBarrierIndex = (threadKey: string): number =>
    computeSendBarrierIndex(getThreadState(threadKey));

  const getQueuedEnvironmentIds = (): ReadonlySet<EnvironmentId> => {
    const ids = new Set<EnvironmentId>();
    for (const threadState of Object.values(store.getState().byThreadKey)) {
      for (const item of threadState.items) {
        ids.add(item.threadRef.environmentId);
      }
    }
    return ids;
  };

  const notifyEnvironmentsChanged = () => {
    onQueuedEnvironmentsChange?.(getQueuedEnvironmentIds());
  };

  const isEnvironmentConnected = (environmentId: EnvironmentId): boolean => {
    if (connectedByEnvironment.has(environmentId)) {
      return connectedByEnvironment.get(environmentId) === true;
    }
    return externalIsConnected ? externalIsConnected(environmentId) : false;
  };

  const updateThreadState = (
    threadKey: string,
    updater: (current: OfflineThreadQueueState) => OfflineThreadQueueState | null,
    persist = true,
  ) => {
    let changed = false;
    store.setState((state) => {
      const current = state.byThreadKey[threadKey] ?? EMPTY_OFFLINE_THREAD_QUEUE_STATE;
      const next = updater(current);
      if (next === current) return state;
      changed = true;
      const byThreadKey = { ...state.byThreadKey };
      if (next === null || next.items.length === 0) {
        delete byThreadKey[threadKey];
      } else {
        byThreadKey[threadKey] = next;
      }
      return { byThreadKey };
    });
    if (changed) {
      if (persist) {
        persistToStorage(storage, storageKey, store.getState().byThreadKey);
      }
      notifyEnvironmentsChanged();
    }
  };

  const canDrainHeadNow = (threadKey: string): boolean => {
    const threadState = getThreadState(threadKey);
    const head = threadState.items[0];
    if (!head) return false;
    if (!isEnvironmentConnected(head.threadRef.environmentId)) return false;
    if (head.status === "sending") return false;
    if (head.status === "retry_pending" && head.failureKind === "error") return false;
    const barrierIndex = computeSendBarrierIndex(threadState);
    return canSendQueuedItemAtIndex(0, barrierIndex);
  };

  const drainThread = (threadKey: string): Promise<void> => {
    const active = inFlightDrains.get(threadKey);
    if (active) {
      pendingRedrain.add(threadKey);
      return active;
    }

    const run = (async () => {
      while (true) {
        const threadState = getThreadState(threadKey);
        const head = threadState.items[0];
        if (!head) break;
        if (!isEnvironmentConnected(head.threadRef.environmentId)) break;
        if (head.status === "sending") break;
        if (head.status === "retry_pending" && head.failureKind === "error") break;
        const barrierIndex = computeSendBarrierIndex(threadState);
        if (!canSendQueuedItemAtIndex(0, barrierIndex)) break;

        const sendingItemId = head.id;
        let sendingItem: OfflineQueuedMessage | null = null;
        updateThreadState(
          threadKey,
          (current) => {
            const first = current.items[0];
            if (!first || first.id !== sendingItemId || first.status === "sending") {
              return current;
            }
            const nextFirst: OfflineQueuedMessage = {
              ...first,
              status: "sending",
              failureKind: null,
              lastError: null,
            };
            sendingItem = nextFirst;
            return {
              ...current,
              items: [nextFirst, ...current.items.slice(1)],
            };
          },
          false,
        );
        if (sendingItem === null) break;
        const dispatchedItem: OfflineQueuedMessage = sendingItem;

        let result: OfflineSendDispatchResult;
        try {
          result = await dispatchItemFn(dispatchedItem);
        } catch (error) {
          const message = error instanceof Error ? error.message : String(error);
          result = isEnvironmentConnected(dispatchedItem.threadRef.environmentId)
            ? { status: "failed", error: message }
            : { status: "disconnected", error: message };
        }

        if (result.status === "sent") {
          let removedItem: OfflineQueuedMessage | null = null;
          updateThreadState(threadKey, (current) => {
            const sentIdx = current.items.findIndex((item) => item.id === dispatchedItem.id);
            if (sentIdx < 0) return current;
            removedItem = current.items[sentIdx] ?? null;
            const remaining = current.items
              .filter((item) => item.id !== dispatchedItem.id)
              .map((item) =>
                dispatchedItem.draftBootstrap !== null && item.draftBootstrap !== null
                  ? { ...item, draftBootstrap: null }
                  : item,
              );
            const nextDragState = reconcileDragStateAfterRemoval(
              remaining,
              current.dragState,
              sentIdx,
              dispatchedItem.id,
            );
            const nextEditingItemId =
              current.editingItemId === dispatchedItem.id ? null : current.editingItemId;
            return {
              items: remaining,
              editingItemId: nextEditingItemId,
              dragState: nextDragState,
            };
          });
          if (removedItem !== null) {
            revokeItemImagePreviews(removedItem);
          }
          // Continue loop to strictly drain the next head item if still connected and unblocked.
          continue;
        }

        // Failure or mid-send disconnect: preserve item at head, pause draining.
        const failureKind: OfflineQueuedFailureKind =
          result.status === "disconnected" ? "disconnected" : "error";
        const lastError = result.error ?? null;
        updateThreadState(threadKey, (current) => {
          const idx = current.items.findIndex((item) => item.id === dispatchedItem.id);
          if (idx < 0) return current;
          const nextItems = current.items.map((item) =>
            item.id === dispatchedItem.id
              ? {
                  ...item,
                  status: "retry_pending" as const,
                  failureKind,
                  lastError,
                  retryCount: item.retryCount + 1,
                }
              : item,
          );
          return { ...current, items: nextItems };
        });
        break;
      }
    })();

    const settled = run.finally(() => {
      inFlightDrains.delete(threadKey);
      if (pendingRedrain.delete(threadKey) && canDrainHeadNow(threadKey)) {
        void drainThread(threadKey);
      }
    });
    inFlightDrains.set(threadKey, settled);
    return settled;
  };

  const drainEnvironment = async (environmentId: EnvironmentId): Promise<void> => {
    const matchingThreadKeys = Object.entries(store.getState().byThreadKey)
      .filter(([, state]) =>
        state.items.some((item) => item.threadRef.environmentId === environmentId),
      )
      .map(([threadKey]) => threadKey);
    await Promise.all(matchingThreadKeys.map((threadKey) => drainThread(threadKey)));
  };

  const setEnvironmentConnected = (environmentId: EnvironmentId, connected: boolean): void => {
    const previouslyConnected = isEnvironmentConnected(environmentId);
    connectedByEnvironment.set(environmentId, connected);
    if (!connected) return;
    if (!previouslyConnected) {
      // Transitioning back to connected resets retry_pending items so FIFO drain resumes from head.
      for (const [threadKey, state] of Object.entries(store.getState().byThreadKey)) {
        if (!state.items.some((item) => item.threadRef.environmentId === environmentId)) continue;
        if (state.items.some((item) => item.status === "retry_pending")) {
          updateThreadState(threadKey, (current) => ({
            ...current,
            items: current.items.map((item) =>
              item.status === "retry_pending"
                ? { ...item, status: "queued", failureKind: null, lastError: null }
                : item,
            ),
          }));
        }
      }
    }
    void drainEnvironment(environmentId);
  };

  const enqueue = (input: EnqueueOfflineMessageInput): OfflineQueuedMessage => {
    const threadKey = scopedThreadKey(input.threadRef);
    const item: OfflineQueuedMessage = {
      id: input.id ?? createId(),
      messageId: input.messageId ?? createMessageId(),
      threadRef: input.threadRef,
      text: trimMessageText(input.text),
      images: input.images ? [...input.images] : [],
      files: input.files ? [...input.files] : [],
      context: {
        ...EMPTY_OFFLINE_QUEUE_CONTEXT,
        ...input.context,
      },
      deliveryIntent: input.deliveryIntent ?? "auto",
      submissionIntent: input.submissionIntent ?? "foreground",
      modelSelection: input.modelSelection,
      runtimeMode: input.runtimeMode,
      interactionMode: input.interactionMode,
      createdAt: input.createdAt ?? now(),
      status: "queued",
      failureKind: null,
      lastError: null,
      retryCount: 0,
      draftBootstrap: input.draftBootstrap ?? null,
      providerFormat: input.providerFormat ?? null,
    };
    updateThreadState(threadKey, (current) => ({
      ...current,
      items: [...current.items, item],
    }));
    if (isEnvironmentConnected(input.threadRef.environmentId)) {
      void drainThread(threadKey);
    }
    return item;
  };

  const beginEdit = (threadKey: string, itemId: string): boolean => {
    const state = getThreadState(threadKey);
    const target = state.items.find((item) => item.id === itemId);
    if (!target || target.status === "sending") return false;
    updateThreadState(
      threadKey,
      (current) =>
        current.editingItemId === itemId ? current : { ...current, editingItemId: itemId },
      false,
    );
    return true;
  };

  const saveEdit = (
    threadKey: string,
    itemId: string,
    nextText: string,
  ): OfflineSendQueueSaveEditResult => {
    const state = getThreadState(threadKey);
    const target = state.items.find((item) => item.id === itemId);
    if (!target) return { ok: false, reason: "not_found" };
    if (target.status === "sending") return { ok: false, reason: "sending" };
    const trimmed = trimMessageText(nextText);
    const hasAttachments = target.images.length > 0 || target.files.length > 0;
    if (trimmed.length === 0 && !hasAttachments) {
      return { ok: false, reason: "empty" };
    }
    const updatedItem: OfflineQueuedMessage = {
      ...target,
      text: trimmed,
      status: target.status === "retry_pending" ? "queued" : target.status,
      failureKind: null,
      lastError: null,
    };
    updateThreadState(threadKey, (current) => ({
      ...current,
      items: current.items.map((item) => (item.id === itemId ? updatedItem : item)),
      editingItemId: current.editingItemId === itemId ? null : current.editingItemId,
    }));
    void drainThread(threadKey);
    return { ok: true, item: updatedItem };
  };

  const cancelEdit = (threadKey: string): void => {
    const state = getThreadState(threadKey);
    if (state.editingItemId === null) return;
    updateThreadState(threadKey, (current) => ({ ...current, editingItemId: null }), false);
    void drainThread(threadKey);
  };

  const removeItem = (threadKey: string, itemId: string): boolean => {
    const state = getThreadState(threadKey);
    const removedIndex = state.items.findIndex((item) => item.id === itemId);
    if (removedIndex < 0) return false;
    const target = state.items[removedIndex];
    if (!target || target.status === "sending") return false;
    revokeItemImagePreviews(target);
    updateThreadState(threadKey, (current) => {
      const idx = current.items.findIndex((item) => item.id === itemId);
      if (idx < 0) return current;
      const nextItems = current.items.filter((item) => item.id !== itemId);
      const nextDragState = reconcileDragStateAfterRemoval(
        nextItems,
        current.dragState,
        idx,
        itemId,
      );
      return {
        items: nextItems,
        editingItemId: current.editingItemId === itemId ? null : current.editingItemId,
        dragState: nextDragState,
      };
    });
    void drainThread(threadKey);
    return true;
  };

  const beginDrag = (threadKey: string, itemId: string): boolean => {
    const state = getThreadState(threadKey);
    const originIndex = state.items.findIndex((item) => item.id === itemId);
    if (originIndex < 0) return false;
    const target = state.items[originIndex];
    if (!target || target.status === "sending") return false;
    updateThreadState(
      threadKey,
      (current) => {
        const liveOrigin = current.items.findIndex((item) => item.id === itemId);
        if (liveOrigin < 0 || current.items[liveOrigin]?.status === "sending") return current;
        return {
          ...current,
          dragState: { itemId, originIndex: liveOrigin, dropIndex: liveOrigin },
        };
      },
      false,
    );
    return true;
  };

  const updateDragTarget = (threadKey: string, dropIndex: number): void => {
    const state = getThreadState(threadKey);
    if (state.dragState === null) return;
    let shouldCheckDrain = false;
    updateThreadState(
      threadKey,
      (current) => {
        if (current.dragState === null) return current;
        const liveOrigin = current.items.findIndex((item) => item.id === current.dragState!.itemId);
        if (liveOrigin < 0) {
          shouldCheckDrain = true;
          return { ...current, dragState: null };
        }
        const clampedDrop = Math.max(0, Math.min(current.items.length - 1, Math.floor(dropIndex)));
        if (
          current.dragState.originIndex === liveOrigin &&
          current.dragState.dropIndex === clampedDrop
        ) {
          return current;
        }
        const prevBarrier = computeSendBarrierIndex(current);
        const nextDragState: OfflineQueueDragState = {
          itemId: current.dragState.itemId,
          originIndex: liveOrigin,
          dropIndex: clampedDrop,
        };
        const nextBarrier = computeSendBarrierIndex({ ...current, dragState: nextDragState });
        if (nextBarrier > prevBarrier) {
          shouldCheckDrain = true;
        }
        return { ...current, dragState: nextDragState };
      },
      false,
    );
    if (shouldCheckDrain) {
      void drainThread(threadKey);
    }
  };

  const commitDrag = (threadKey: string): boolean => {
    const state = getThreadState(threadKey);
    if (state.dragState === null) return false;
    updateThreadState(threadKey, (current) => {
      if (current.dragState === null) return current;
      const liveOrigin = current.items.findIndex((item) => item.id === current.dragState!.itemId);
      const nextItems =
        liveOrigin >= 0
          ? reorderOfflineQueueItems(current.items, liveOrigin, current.dragState.dropIndex)
          : current.items;
      return {
        ...current,
        items: nextItems,
        dragState: null,
      };
    });
    void drainThread(threadKey);
    return true;
  };

  const cancelDrag = (threadKey: string): void => {
    const state = getThreadState(threadKey);
    if (state.dragState === null) return;
    updateThreadState(threadKey, (current) => ({ ...current, dragState: null }), false);
    void drainThread(threadKey);
  };

  const retryItem = (threadKey: string, itemId: string): void => {
    const state = getThreadState(threadKey);
    const target = state.items.find((item) => item.id === itemId);
    if (!target || target.status !== "retry_pending") return;
    updateThreadState(threadKey, (current) => ({
      ...current,
      items: current.items.map((item) =>
        item.id === itemId
          ? { ...item, status: "queued", failureKind: null, lastError: null }
          : item,
      ),
    }));
    void drainThread(threadKey);
  };

  const configureRuntime = (runtime: {
    readonly dispatchItem?: (item: OfflineQueuedMessage) => Promise<OfflineSendDispatchResult>;
    readonly isEnvironmentConnected?: (environmentId: EnvironmentId) => boolean;
    readonly onQueuedEnvironmentsChange?: (environmentIds: ReadonlySet<EnvironmentId>) => void;
  }): void => {
    if (runtime.dispatchItem) dispatchItemFn = runtime.dispatchItem;
    if (runtime.isEnvironmentConnected) externalIsConnected = runtime.isEnvironmentConnected;
    if (runtime.onQueuedEnvironmentsChange) {
      onQueuedEnvironmentsChange = runtime.onQueuedEnvironmentsChange;
      notifyEnvironmentsChanged();
    }
  };

  const reset = (): void => {
    for (const threadState of Object.values(store.getState().byThreadKey)) {
      for (const item of threadState.items) {
        revokeItemImagePreviews(item);
      }
    }
    connectedByEnvironment.clear();
    inFlightDrains.clear();
    pendingRedrain.clear();
    store.setState({ byThreadKey: {} });
    persistToStorage(storage, storageKey, {});
    notifyEnvironmentsChanged();
  };

  return {
    store,
    getThreadState,
    getItems,
    hasItems,
    getSendBarrierIndex,
    getQueuedEnvironmentIds,
    isEnvironmentConnected,
    setEnvironmentConnected,
    configureRuntime,
    enqueue,
    beginEdit,
    saveEdit,
    cancelEdit,
    removeItem,
    beginDrag,
    updateDragTarget,
    commitDrag,
    cancelDrag,
    retryItem,
    drainThread,
    drainEnvironment,
    reset,
  };
}

/** Singleton offline send queue shared across threads within the browser session. */
export const offlineSendQueue = createOfflineSendQueueController({
  dispatchItem: async () => ({ status: "disconnected" }),
  storage: defaultSessionStorage(),
});

export function useOfflineThreadQueueState(
  threadKey: string,
  controller: OfflineSendQueueController = offlineSendQueue,
): OfflineThreadQueueState {
  return useStore(
    controller.store,
    (state) => state.byThreadKey[threadKey] ?? EMPTY_OFFLINE_THREAD_QUEUE_STATE,
  );
}

export function useOfflineQueuedMessages(
  threadKey: string,
  controller: OfflineSendQueueController = offlineSendQueue,
): ReadonlyArray<OfflineQueuedMessage> {
  return useStore(controller.store, (state) => state.byThreadKey[threadKey]?.items ?? EMPTY_ITEMS);
}

export function useOfflineQueueSendBarrierIndex(
  threadKey: string,
  controller: OfflineSendQueueController = offlineSendQueue,
): number {
  const threadState = useOfflineThreadQueueState(threadKey, controller);
  return computeSendBarrierIndex(threadState);
}
