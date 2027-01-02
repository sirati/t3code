import type { DesktopDictationContext } from "@t3tools/contracts/ipc";
import { Extension, type Editor } from "@tiptap/core";
import type { Node as ProseMirrorNode } from "@tiptap/pm/model";
import {
  Plugin,
  PluginKey,
  Selection,
  TextSelection,
  type EditorState,
  type Transaction,
} from "@tiptap/pm/state";
import { Decoration, DecorationSet, type EditorView } from "@tiptap/pm/view";
import { flushSync } from "react-dom";
import {
  buildDictationContext,
  isSecretDictationElement,
  sanitizeDisplayText,
  type DictationContextInput,
} from "./dictationContext";
import {
  computeMinimalTextPatch,
  mergeLiveTranscriptUpdate,
  reconcileLiveTranscriptUpdate,
} from "./dictationLiveMerge";
import { dictationState, dictationTargetIdForDraft } from "./dictationState";
import {
  registerDictationEditor,
  type DictationApplyOptions,
  type DictationLiveTranscriptUpdate,
  type DictationLiveTranscriptUserEdit,
  type DictationTarget,
} from "./dictationTargets";

type DetachedTarget = (before: EditorState, after: EditorState, submit: boolean) => boolean;

export type DictationTiptapContextMetaReader = () => Pick<
  DictationContextInput,
  "fieldKind" | "language" | "location" | "title" | "summary" | "items" | "vocabulary"
>;

interface LiveSpanState {
  readonly from: number;
  readonly to: number;
  readonly stableLength: number;
  readonly revision: number;
  readonly userEdited: boolean;
  readonly editedAtSpanStart: boolean;
  readonly touchedSeq: number;
}

interface ActiveAnchorEntry {
  readonly id: string;
  readonly from: number;
  readonly to: number;
  readonly liveSpan: LiveSpanState | null;
}

interface IdleAnchorState {
  readonly from: number;
  readonly to: number;
}

interface DragState {
  /** Active target id being dragged, or `null` when dragging the idle/unfocused anchor. */
  readonly targetId: string | null;
  readonly pos: number;
}

interface DictationPluginState {
  readonly active: ReadonlyMap<string, ActiveAnchorEntry>;
  readonly idleAnchor: IdleAnchorState | null;
  readonly drag: DragState | null;
  readonly focused: boolean;
  readonly dictationAvailable: boolean;
}

type DictationPluginAction =
  | {
      readonly type: "setActive";
      readonly entry: ActiveAnchorEntry;
      readonly clearIdleAnchor?: boolean;
      readonly clearDrag?: boolean;
    }
  | { readonly type: "removeActive"; readonly id: string }
  | { readonly type: "clearAll" }
  | { readonly type: "setIdleAnchor"; readonly anchor: IdleAnchorState | null }
  | { readonly type: "dragStart"; readonly targetId: string | null; readonly pos: number }
  | { readonly type: "dragMove"; readonly pos: number }
  | { readonly type: "dragEnd" }
  | {
      readonly type: "syncEnv";
      readonly focused?: boolean;
      readonly dictationAvailable?: boolean;
    };

const DICTATION_INTERNAL_META = "dictation-live-internal";

const dictationPreviewPluginKey = new PluginKey<DictationPluginState>("dictation-live-preview");

interface ActiveTargetController {
  readonly relocate: (pos: number) => void;
  readonly suspendLiveSpan: () => SuspendedLiveSpan | null;
  readonly restoreLiveSpan: (suspended: SuspendedLiveSpan) => void;
}

interface SuspendedLiveSpan {
  readonly relativeOffset: number;
  readonly text: string;
  readonly stableLength: number;
  readonly revision: number;
  readonly userEdited: boolean;
}

const activeControllers = new WeakMap<EditorView, Map<string, ActiveTargetController>>();

function getControllerMap(view: EditorView): Map<string, ActiveTargetController> {
  let map = activeControllers.get(view);
  if (!map) {
    map = new Map();
    activeControllers.set(view, map);
  }
  return map;
}

function isDictationAvailableForIdleAnchor(): boolean {
  const state = dictationState.getState();
  return (
    state.connected || state.externalActive || state.sessions.some((session) => session.canMove)
  );
}

function isDocEmpty(doc: ProseMirrorNode): boolean {
  return (
    doc.childCount === 1 &&
    doc.firstChild !== null &&
    doc.firstChild.isTextblock &&
    doc.firstChild.content.size === 0
  );
}

function clampTextPos(doc: ProseMirrorNode, pos: number): number {
  const clamped = Math.max(0, Math.min(pos, doc.content.size));
  const $pos = doc.resolve(clamped);
  if ($pos.parent.inlineContent) return clamped;
  return Selection.near($pos).from;
}

function mapLiveSpan(
  span: LiveSpanState,
  tr: Transaction,
): { readonly from: number; readonly to: number; readonly touched: boolean } {
  let from = span.from;
  let to = span.to;
  let touched = false;
  const preferLeftAtStart = span.editedAtSpanStart;

  for (const stepMap of tr.mapping.maps) {
    let stepTouched = false;
    let hadPureInsertAtStart = false;
    let hadReplacementTouchingStart = false;
    let hadChangeTouchingEnd = false;

    stepMap.forEach((oldStart, oldEnd, newStart, newEnd) => {
      const isPureInsert = oldStart === oldEnd && newEnd > newStart;
      if (isPureInsert) {
        if (oldStart > from && oldStart < to) {
          stepTouched = true;
        } else if (oldStart === to && to > from) {
          stepTouched = true;
          hadChangeTouchingEnd = true;
        } else if (oldStart === from) {
          hadPureInsertAtStart = true;
          if (preferLeftAtStart) {
            stepTouched = true;
          }
        }
      } else if (oldEnd > from && oldStart < to) {
        stepTouched = true;
        if (oldStart <= from) hadReplacementTouchingStart = true;
        if (oldEnd >= to) hadChangeTouchingEnd = true;
      }
    });

    if (stepTouched) touched = true;

    if (from === to) {
      if (preferLeftAtStart && hadPureInsertAtStart) {
        from = stepMap.map(from, -1);
        to = stepMap.map(to, 1);
      } else {
        const mapped = stepMap.map(from, 1);
        from = mapped;
        to = mapped;
      }
    } else {
      const startAssoc = hadReplacementTouchingStart
        ? -1
        : hadPureInsertAtStart && preferLeftAtStart
          ? -1
          : 1;
      const endAssoc = hadChangeTouchingEnd ? 1 : -1;
      from = stepMap.map(from, startAssoc);
      to = stepMap.map(to, endAssoc);
      if (to < from) to = from;
    }
  }

  return { from, to, touched };
}

function textOffsetToPmPos(
  doc: ProseMirrorNode,
  from: number,
  to: number,
  targetOffset: number,
): number {
  if (targetOffset <= 0) return from;
  const clampedFrom = Math.max(0, Math.min(from, doc.content.size));
  const clampedTo = Math.max(clampedFrom, Math.min(to, doc.content.size));
  const text = doc.textBetween(clampedFrom, clampedTo, "\n", "");
  if (targetOffset >= text.length) return clampedTo;
  if (
    clampedTo - clampedFrom === text.length &&
    doc.resolve(clampedFrom).sameParent(doc.resolve(clampedTo))
  ) {
    return clampedFrom + targetOffset;
  }
  let remaining = targetOffset;
  let result = clampedTo;
  let separated = false;
  doc.nodesBetween(clampedFrom, clampedTo, (node, pos) => {
    if (remaining <= 0) return false;
    if (node.isTextblock) {
      if (separated) {
        if (remaining <= 1) {
          result = pos + 1;
          remaining = 0;
          return false;
        }
        remaining -= 1;
      }
      separated = true;
      return true;
    }
    if (node.isText && node.text) {
      const nodeStart = Math.max(pos, clampedFrom);
      const nodeEnd = Math.min(pos + node.nodeSize, clampedTo);
      const sliceLen = Math.max(0, nodeEnd - nodeStart);
      if (remaining <= sliceLen) {
        result = nodeStart + remaining;
        remaining = 0;
        return false;
      }
      remaining -= sliceLen;
      return false;
    }
    return true;
  });
  return Math.max(clampedFrom, Math.min(result, clampedTo));
}

function createAnchorWidgetDom(
  ownerDoc: Document,
  options: {
    readonly targetId: string | null;
    readonly mode: "active" | "idle";
    readonly detached: boolean;
    readonly dragging: boolean;
  },
): HTMLElement {
  const anchor = ownerDoc.createElement("span");
  anchor.setAttribute("data-dictation-anchor", "");
  anchor.setAttribute("data-dictation-anchor-mode", options.mode);
  if (options.detached) {
    anchor.setAttribute("data-dictation-anchor-detached", "true");
  }
  if (options.dragging) {
    anchor.setAttribute("data-dictation-anchor-dragging", "true");
  }
  if (options.targetId !== null) {
    anchor.setAttribute("data-dictation-anchor-target", options.targetId);
  }
  anchor.setAttribute("aria-hidden", "true");
  anchor.contentEditable = "false";

  const bar = ownerDoc.createElement("span");
  bar.setAttribute("data-dictation-anchor-bar", "");
  anchor.appendChild(bar);

  const handle = ownerDoc.createElement("span");
  handle.setAttribute("data-dictation-anchor-handle", "");
  if (options.targetId !== null) {
    handle.setAttribute("data-dictation-anchor-target", options.targetId);
  }
  const pin = ownerDoc.createElement("span");
  pin.setAttribute("data-dictation-anchor-pin", "");
  handle.appendChild(pin);
  anchor.appendChild(handle);

  return anchor;
}

function resolveDropPos(view: EditorView, clientX: number, clientY: number): number | null {
  const rect = view.dom.getBoundingClientRect();
  const left =
    rect.width > 4 ? Math.max(rect.left + 2, Math.min(clientX, rect.right - 2)) : clientX;
  const top =
    rect.height > 4 ? Math.max(rect.top + 2, Math.min(clientY, rect.bottom - 2)) : clientY;
  const hit = view.posAtCoords({ left, top });
  if (!hit) return null;
  return clampTextPos(view.state.doc, hit.pos);
}

function findAnchorHandle(target: EventTarget | null): HTMLElement | null {
  if (!(target instanceof Element)) return null;
  return target.closest<HTMLElement>("[data-dictation-anchor-handle]");
}

function dispatchPluginAction(view: EditorView, action: DictationPluginAction) {
  if (!view.dom.isConnected || !dictationPreviewPluginKey.get(view.state)) return;
  const tr = view.state.tr
    .setMeta(dictationPreviewPluginKey, action)
    .setMeta(DICTATION_INTERNAL_META, true)
    .setMeta("addToHistory", false);
  view.dispatch(tr);
}

function createDictationPreviewPlugin() {
  let stopActiveDrag: (() => void) | null = null;

  const beginDrag = (view: EditorView, handle: HTMLElement, event: PointerEvent) => {
    stopActiveDrag?.();
    if (!view.editable) return;
    const targetId = handle.getAttribute("data-dictation-anchor-target");
    const pluginState = dictationPreviewPluginKey.getState(view.state);
    if (!pluginState) return;

    let currentPos: number;
    if (targetId !== null) {
      const activeEntry = pluginState.active.get(targetId);
      if (!activeEntry) return;
      currentPos = activeEntry.liveSpan ? activeEntry.liveSpan.from : activeEntry.to;
    } else {
      currentPos = pluginState.idleAnchor ? pluginState.idleAnchor.to : view.state.selection.to;
    }

    const ownerDoc = view.dom.ownerDocument;
    const ownerWin = ownerDoc.defaultView ?? window;
    const pointerId = event.pointerId;
    const previousCursor = ownerDoc.body.style.cursor;
    let capturedOnDom = false;
    try {
      view.dom.setPointerCapture?.(pointerId);
      capturedOnDom = true;
    } catch {
      // Synthetic PointerEvents in tests do not register an active pointer id.
    }
    ownerDoc.body.style.cursor = "grabbing";
    dispatchPluginAction(view, { type: "dragStart", targetId, pos: currentPos });

    let lastPos = currentPos;
    let cleanedUp = false;
    const cleanup = () => {
      if (cleanedUp) return;
      cleanedUp = true;
      ownerWin.removeEventListener("pointermove", onPointerMove, true);
      ownerWin.removeEventListener("pointerup", onPointerUp, true);
      ownerWin.removeEventListener("pointercancel", onPointerCancel, true);
      ownerDoc.body.style.cursor = previousCursor;
      if (capturedOnDom) {
        try {
          view.dom.releasePointerCapture?.(pointerId);
        } catch {
          // Ignore if capture was already released.
        }
      }
      if (stopActiveDrag === cleanup) stopActiveDrag = null;
    };

    const onPointerMove = (moveEvent: PointerEvent) => {
      if (moveEvent.pointerId !== pointerId) return;
      moveEvent.preventDefault();
      const pos = resolveDropPos(view, moveEvent.clientX, moveEvent.clientY);
      if (pos === null || pos === lastPos) return;
      lastPos = pos;
      dispatchPluginAction(view, { type: "dragMove", pos });
    };

    const onPointerUp = (upEvent: PointerEvent) => {
      if (upEvent.pointerId !== pointerId) return;
      upEvent.preventDefault();
      const resolved = resolveDropPos(view, upEvent.clientX, upEvent.clientY);
      const finalPos = resolved ?? lastPos;
      cleanup();
      if (!view.dom.isConnected) return;
      if (targetId !== null) {
        const controller = activeControllers.get(view)?.get(targetId);
        if (controller) {
          controller.relocate(finalPos);
        } else {
          dispatchPluginAction(view, { type: "dragEnd" });
        }
      } else {
        const currentState = dictationPreviewPluginKey.getState(view.state);
        const sel = view.state.selection;
        // Re-attach when dropped back onto the focused typing cursor.
        const shouldReattach = Boolean(currentState?.focused) && sel.empty && sel.from === finalPos;
        dispatchPluginAction(view, {
          type: "setIdleAnchor",
          anchor: shouldReattach ? null : { from: finalPos, to: finalPos },
        });
      }
    };

    const onPointerCancel = (cancelEvent: PointerEvent) => {
      if (cancelEvent.pointerId !== pointerId) return;
      cleanup();
      if (view.dom.isConnected) {
        dispatchPluginAction(view, { type: "dragEnd" });
      }
    };

    stopActiveDrag = cleanup;
    ownerWin.addEventListener("pointermove", onPointerMove, true);
    ownerWin.addEventListener("pointerup", onPointerUp, true);
    ownerWin.addEventListener("pointercancel", onPointerCancel, true);
  };

  return new Plugin<DictationPluginState>({
    key: dictationPreviewPluginKey,
    state: {
      init: () => ({
        active: new Map(),
        idleAnchor: null,
        drag: null,
        focused: false,
        dictationAvailable: isDictationAvailableForIdleAnchor(),
      }),
      apply(tr, prev) {
        const action = tr.getMeta(dictationPreviewPluginKey) as DictationPluginAction | undefined;
        let active = prev.active;
        let idleAnchor = prev.idleAnchor;
        let drag = prev.drag;
        let focused = prev.focused;
        let dictationAvailable = prev.dictationAvailable;

        const actionTargetId =
          action && (action.type === "setActive" || action.type === "removeActive")
            ? action.type === "setActive"
              ? action.entry.id
              : action.id
            : null;

        if (tr.docChanged) {
          if (active.size > 0) {
            const mappedActive = new Map<string, ActiveAnchorEntry>();
            for (const [id, entry] of active) {
              if (id === actionTargetId) {
                mappedActive.set(id, entry);
                continue;
              }
              if (entry.liveSpan) {
                const mappedSpan = mapLiveSpan(entry.liveSpan, tr);
                const nextFrom =
                  entry.from === entry.to
                    ? mappedSpan.from
                    : Math.min(mappedSpan.from, tr.mapping.map(entry.from, 1));
                const nextEditedAtStart = mappedSpan.touched
                  ? tr.selection.empty && tr.selection.from === mappedSpan.from
                  : entry.liveSpan.editedAtSpanStart &&
                    (!tr.selectionSet || tr.selection.from === mappedSpan.from);
                mappedActive.set(id, {
                  id,
                  from: nextFrom,
                  to: mappedSpan.from,
                  liveSpan: {
                    ...entry.liveSpan,
                    from: mappedSpan.from,
                    to: mappedSpan.to,
                    editedAtSpanStart: nextEditedAtStart,
                    touchedSeq: mappedSpan.touched
                      ? entry.liveSpan.touchedSeq + 1
                      : entry.liveSpan.touchedSeq,
                  },
                });
              } else {
                const nextFrom = tr.mapping.map(entry.from);
                const nextTo = tr.mapping.map(entry.to);
                mappedActive.set(id, {
                  ...entry,
                  from: Math.min(nextFrom, nextTo),
                  to: Math.max(nextFrom, nextTo),
                });
              }
            }
            active = mappedActive;
          }

          if (isDocEmpty(tr.doc)) {
            idleAnchor = null;
          } else if (idleAnchor) {
            const nextFrom = tr.mapping.map(idleAnchor.from);
            const nextTo = tr.mapping.map(idleAnchor.to);
            idleAnchor = { from: Math.min(nextFrom, nextTo), to: Math.max(nextFrom, nextTo) };
          }

          if (drag) {
            drag = { ...drag, pos: tr.mapping.map(drag.pos) };
          }
        } else if (tr.selectionSet && active.size > 0) {
          let changed = false;
          for (const entry of active.values()) {
            if (entry.liveSpan?.editedAtSpanStart && tr.selection.from !== entry.liveSpan.from) {
              changed = true;
              break;
            }
          }
          if (changed) {
            const nextActive = new Map(active);
            for (const [id, entry] of active) {
              if (entry.liveSpan?.editedAtSpanStart && tr.selection.from !== entry.liveSpan.from) {
                nextActive.set(id, {
                  ...entry,
                  liveSpan: { ...entry.liveSpan, editedAtSpanStart: false },
                });
              }
            }
            active = nextActive;
          }
        }

        if (!action) {
          if (
            active === prev.active &&
            idleAnchor === prev.idleAnchor &&
            drag === prev.drag &&
            focused === prev.focused &&
            dictationAvailable === prev.dictationAvailable
          ) {
            return prev;
          }
          return { active, idleAnchor, drag, focused, dictationAvailable };
        }

        switch (action.type) {
          case "setActive": {
            const copy = new Map(active);
            copy.set(action.entry.id, action.entry);
            active = copy;
            if (action.clearIdleAnchor) idleAnchor = null;
            if (action.clearDrag) drag = null;
            break;
          }
          case "removeActive": {
            if (active.has(action.id)) {
              const copy = new Map(active);
              copy.delete(action.id);
              active = copy;
            }
            if (drag?.targetId === action.id) drag = null;
            break;
          }
          case "clearAll": {
            active = new Map();
            idleAnchor = null;
            drag = null;
            break;
          }
          case "setIdleAnchor": {
            idleAnchor = action.anchor && !isDocEmpty(tr.doc) ? action.anchor : null;
            if (drag?.targetId === null) drag = null;
            break;
          }
          case "dragStart": {
            drag = { targetId: action.targetId, pos: action.pos };
            break;
          }
          case "dragMove": {
            if (drag) drag = { ...drag, pos: action.pos };
            break;
          }
          case "dragEnd": {
            drag = null;
            break;
          }
          case "syncEnv": {
            if (action.focused !== undefined) focused = action.focused;
            if (action.dictationAvailable !== undefined) {
              dictationAvailable = action.dictationAvailable;
            }
            break;
          }
        }

        return { active, idleAnchor, drag, focused, dictationAvailable };
      },
    },
    view() {
      return {
        destroy() {
          stopActiveDrag?.();
        },
      };
    },
    props: {
      handleDOMEvents: {
        focus(view) {
          const pluginState = dictationPreviewPluginKey.getState(view.state);
          if (pluginState && !pluginState.focused) {
            dispatchPluginAction(view, { type: "syncEnv", focused: true });
          }
          return false;
        },
        blur(view) {
          const pluginState = dictationPreviewPluginKey.getState(view.state);
          if (pluginState?.focused) {
            dispatchPluginAction(view, { type: "syncEnv", focused: false });
          }
          return false;
        },
        pointerdown(view, event) {
          if (event.button !== 0) return false;
          const handle = findAnchorHandle(event.target);
          if (!handle) return false;
          event.preventDefault();
          event.stopPropagation();
          beginDrag(view, handle, event);
          return true;
        },
        mousedown(_view, event) {
          if (!findAnchorHandle(event.target)) return false;
          event.preventDefault();
          event.stopPropagation();
          return true;
        },
        click(_view, event) {
          if (!findAnchorHandle(event.target)) return false;
          event.preventDefault();
          event.stopPropagation();
          return true;
        },
      },
      decorations(state) {
        const pluginState = dictationPreviewPluginKey.getState(state);
        if (!pluginState) return DecorationSet.empty;

        const decorations: Decoration[] = [];
        const docSize = state.doc.content.size;

        if (pluginState.active.size > 0) {
          for (const [id, entry] of pluginState.active) {
            const isDraggingThis = pluginState.drag?.targetId === id;
            const replaceFrom = Math.max(0, Math.min(entry.from, docSize));
            const replaceTo = Math.max(replaceFrom, Math.min(entry.to, docSize));

            if (!isDraggingThis && replaceFrom < replaceTo) {
              decorations.push(
                Decoration.inline(replaceFrom, replaceTo, {
                  "data-dictation-replace-range": "",
                }),
              );
            }

            const anchorPos = isDraggingThis
              ? Math.max(0, Math.min(pluginState.drag!.pos, docSize))
              : entry.liveSpan
                ? Math.max(0, Math.min(entry.liveSpan.from, docSize))
                : replaceTo;

            decorations.push(
              Decoration.widget(
                anchorPos,
                (view) =>
                  createAnchorWidgetDom(view.dom.ownerDocument, {
                    targetId: id,
                    mode: "active",
                    detached: true,
                    dragging: isDraggingThis,
                  }),
                {
                  side: -1,
                  ignoreSelection: true,
                  key: `dictation-anchor:${id}:active:${isDraggingThis ? "drag" : "rest"}`,
                },
              ),
            );

            if (entry.liveSpan) {
              const sFrom = Math.max(0, Math.min(entry.liveSpan.from, docSize));
              const sTo = Math.max(sFrom, Math.min(entry.liveSpan.to, docSize));
              if (sFrom < sTo) {
                const splitPos = textOffsetToPmPos(
                  state.doc,
                  sFrom,
                  sTo,
                  entry.liveSpan.stableLength,
                );
                const containerAttrs: Record<string, string> = {
                  "data-dictation-live-span": "",
                };
                if (entry.liveSpan.userEdited) {
                  containerAttrs["data-dictation-live-edited"] = "true";
                }
                if (isDraggingThis) {
                  containerAttrs["data-dictation-live-moving"] = "true";
                }
                decorations.push(Decoration.inline(sFrom, sTo, containerAttrs));

                if (sFrom < splitPos) {
                  decorations.push(
                    Decoration.inline(sFrom, splitPos, {
                      "data-dictation-preview-stable": "",
                    }),
                  );
                }
                if (splitPos < sTo) {
                  decorations.push(
                    Decoration.inline(splitPos, sTo, {
                      "data-dictation-preview-tentative": "",
                    }),
                  );
                }
              }
            }
          }
          return decorations.length > 0
            ? DecorationSet.create(state.doc, decorations)
            : DecorationSet.empty;
        }

        // Idle / unfocused saved insertion indicator when document has content.
        if (isDocEmpty(state.doc)) return DecorationSet.empty;

        const isDraggingIdle = pluginState.drag !== null && pluginState.drag.targetId === null;
        const idleAnchor = pluginState.idleAnchor;
        const detachedFromCursor =
          idleAnchor !== null &&
          (idleAnchor.from !== state.selection.from || idleAnchor.to !== state.selection.to);

        const shouldShowIdleAnchor =
          isDraggingIdle ||
          (idleAnchor !== null && (!pluginState.focused || detachedFromCursor)) ||
          (!pluginState.focused && pluginState.dictationAvailable);

        if (!shouldShowIdleAnchor) return DecorationSet.empty;

        const rangeFrom = isDraggingIdle
          ? Math.max(0, Math.min(pluginState.drag!.pos, docSize))
          : Math.max(0, Math.min((idleAnchor ?? state.selection).from, docSize));
        const rangeTo = isDraggingIdle
          ? rangeFrom
          : Math.max(rangeFrom, Math.min((idleAnchor ?? state.selection).to, docSize));

        if (!isDraggingIdle && rangeFrom < rangeTo) {
          decorations.push(
            Decoration.inline(rangeFrom, rangeTo, {
              "data-dictation-replace-range": "",
            }),
          );
        }

        decorations.push(
          Decoration.widget(
            rangeTo,
            (view) =>
              createAnchorWidgetDom(view.dom.ownerDocument, {
                targetId: null,
                mode: "idle",
                detached: idleAnchor !== null,
                dragging: isDraggingIdle,
              }),
            {
              side: -1,
              ignoreSelection: true,
              key: `dictation-anchor:idle:${idleAnchor ? "detached" : "saved"}:${isDraggingIdle ? "drag" : "rest"}`,
            },
          ),
        );

        return DecorationSet.create(state.doc, decorations);
      },
    },
  });
}

export const ComposerDictationPreviewExtension = Extension.create({
  name: "composer-dictation-preview",
  addProseMirrorPlugins() {
    return [createDictationPreviewPlugin()];
  },
});

/**
 * Returns a pure view of `state.doc` with any provisional inline live transcript spans removed,
 * so controlled draft serialization never persists uncommitted live dictation text.
 */
export function stripDictationLiveSpans(state: EditorState): {
  readonly doc: ProseMirrorNode;
  readonly mapPos: (pos: number) => number;
  readonly hasLiveSpan: boolean;
} {
  const pluginState = dictationPreviewPluginKey.getState(state);
  if (!pluginState || pluginState.active.size === 0) {
    return { doc: state.doc, mapPos: (pos) => pos, hasLiveSpan: false };
  }
  const spans: Array<{ readonly from: number; readonly to: number }> = [];
  for (const entry of pluginState.active.values()) {
    if (entry.liveSpan && entry.liveSpan.from < entry.liveSpan.to) {
      spans.push({ from: entry.liveSpan.from, to: entry.liveSpan.to });
    }
  }
  if (spans.length === 0) {
    return { doc: state.doc, mapPos: (pos) => pos, hasLiveSpan: false };
  }
  spans.sort((a, b) => b.from - a.from);
  let tr = state.tr;
  for (const span of spans) {
    const from = Math.max(0, Math.min(span.from, tr.doc.content.size));
    const to = Math.max(from, Math.min(span.to, tr.doc.content.size));
    if (from < to) tr = tr.delete(from, to);
  }
  return {
    doc: tr.doc,
    mapPos: (pos: number) => tr.mapping.map(pos),
    hasLiveSpan: true,
  };
}

/**
 * Suspends active inline live transcript spans around a controlled full-document replacement
 * (such as inserting a suggestion chip) and restores them afterwards.
 */
export function preserveDictationLiveSpans(editor: Editor, mutate: () => void): void {
  if (editor.isDestroyed) {
    mutate();
    return;
  }
  const controllers = activeControllers.get(editor.view);
  if (!controllers || controllers.size === 0) {
    mutate();
    return;
  }
  const suspended: Array<{
    readonly controller: ActiveTargetController;
    readonly data: SuspendedLiveSpan;
  }> = [];
  for (const controller of controllers.values()) {
    const data = controller.suspendLiveSpan();
    if (data) suspended.push({ controller, data });
  }
  try {
    mutate();
  } finally {
    if (!editor.isDestroyed) {
      for (const item of suspended) {
        item.controller.restoreLiveSpan(item.data);
      }
    }
  }
}

const pendingDraftTargets = new Map<string, Set<(editor: Editor) => void>>();
// Targets bound to an editor. A composer keeps its editor when it switches drafts, so ending the
// editor's registration for a draft lets go of them, as an unmount does.
const boundTargets = new WeakMap<Editor, Set<() => void>>();
let nextPreviewTargetId = 0;

function ensurePreviewPlugin(editor: Editor): boolean {
  if (dictationPreviewPluginKey.get(editor.state)) return false;
  editor.registerPlugin(createDictationPreviewPlugin());
  return true;
}

export function registerDictationTiptap(
  editor: Editor,
  captureDetached?: () => DetachedTarget | undefined,
  draftKey?: string,
  readContextMeta?: DictationTiptapContextMetaReader,
) {
  const registeredDynamicPlugin = ensurePreviewPlugin(editor);
  let lastAvailable = isDictationAvailableForIdleAnchor();

  const syncEnvironment = () => {
    if (editor.isDestroyed || !editor.view.dom.isConnected) return;
    lastAvailable = isDictationAvailableForIdleAnchor();
    dispatchPluginAction(editor.view, {
      type: "syncEnv",
      focused: editor.view.hasFocus(),
      dictationAvailable: lastAvailable,
    });
  };
  syncEnvironment();

  const unsubscribeDictation = dictationState.subscribe(() => {
    if (editor.isDestroyed) return;
    const nextAvailable = isDictationAvailableForIdleAnchor();
    if (nextAvailable === lastAvailable) return;
    lastAvailable = nextAvailable;
    dispatchPluginAction(editor.view, {
      type: "syncEnv",
      dictationAvailable: nextAvailable,
    });
  });

  // A remounted editor shows the draft already; a reused one only after its content swap.
  const attachPending = () => {
    if (draftKey) for (const attach of pendingDraftTargets.get(draftKey) ?? []) attach(editor);
  };
  attachPending();
  editor.on("transaction", attachPending);

  const unregister = registerDictationEditor(
    editor.view.dom,
    () => captureTiptapTarget(editor, captureDetached?.(), draftKey, readContextMeta),
    draftKey ? dictationTargetIdForDraft(draftKey) : undefined,
  );

  return () => {
    unsubscribeDictation();
    editor.off("transaction", attachPending);
    for (const release of boundTargets.get(editor) ?? []) release();
    if (!editor.isDestroyed && editor.view.dom.isConnected) {
      const pluginState = dictationPreviewPluginKey.getState(editor.state);
      if (pluginState?.idleAnchor) {
        dispatchPluginAction(editor.view, { type: "setIdleAnchor", anchor: null });
      }
    }
    unregister();
    if (registeredDynamicPlugin && !editor.isDestroyed) {
      editor.unregisterPlugin(dictationPreviewPluginKey);
    }
  };
}

function readTiptapContext(
  editor: Editor,
  bookmark: ReturnType<EditorState["selection"]["getBookmark"]>,
  liveSpan: { readonly from: number; readonly to: number } | null,
  readContextMeta?: DictationTiptapContextMetaReader,
): DesktopDictationContext | null {
  if (editor.isDestroyed || !editor.view.dom.isConnected) return null;
  if (isSecretDictationElement(editor.view.dom)) return null;
  const doc = editor.state.doc;
  const selection = bookmark.resolve(doc);
  const meta = readContextMeta?.();
  const replaceFrom = Math.max(0, Math.min(selection.from, doc.content.size));
  const replaceTo = Math.max(replaceFrom, Math.min(selection.to, doc.content.size));
  const afterStart = liveSpan
    ? Math.max(replaceTo, Math.min(liveSpan.to, doc.content.size))
    : replaceTo;
  // doc.textBetween skips non-text atom nodes such as composer-secret chips; liveSpan is excluded
  // so provisional transcript text is never echoed back as surrounding context.
  const beforeCursor = doc.textBetween(0, replaceFrom, "\n", "");
  const selected = doc.textBetween(replaceFrom, replaceTo, "\n", "");
  const afterCursor = doc.textBetween(afterStart, doc.content.size, "\n", "");
  const location = meta?.location ?? editor.view.dom.getAttribute("aria-label") ?? null;

  return buildDictationContext({
    fieldKind: meta?.fieldKind ?? "prompt",
    language: meta?.language,
    location,
    title: meta?.title,
    summary: meta?.summary,
    beforeCursor,
    selected,
    afterCursor,
    items: meta?.items,
    vocabulary: meta?.vocabulary,
  });
}

function isFlatSingleBlockText(
  doc: ProseMirrorNode,
  from: number,
  to: number,
  text: string,
): boolean {
  if (to - from !== text.length) return false;
  return doc.resolve(from).sameParent(doc.resolve(to));
}

// Session closures must not inherit the registration callback's mounted component scope.
function captureTiptapTarget(
  editor: Editor,
  detached: DetachedTarget | undefined,
  draftKey?: string,
  readContextMeta?: DictationTiptapContextMetaReader,
): DictationTarget | null {
  if (!editor.isEditable || editor.isDestroyed) return null;
  ensurePreviewPlugin(editor);

  const targetId = `tiptap-preview-${++nextPreviewTargetId}`;
  const initialPluginState = dictationPreviewPluginKey.getState(editor.state);
  const initialAnchor = initialPluginState?.idleAnchor;
  let bookmark = initialAnchor
    ? TextSelection.create(
        editor.state.doc,
        clampTextPos(editor.state.doc, initialAnchor.from),
        clampTextPos(editor.state.doc, initialAnchor.to),
      ).getBookmark()
    : editor.state.selection.getBookmark();

  let state: EditorState | null = editor.state;
  let currentEditor: Editor | null = editor;
  let form = editor.view.dom.closest("form");
  let disposed = false;
  let bound = false;
  let failure: string | null = null;

  let activePreview: DictationLiveTranscriptUpdate | null = null;
  let lastProviderRevision = 0;
  let baseProviderText = "";
  let currentUserText = "";
  let currentStableLength = 0;
  let hasUnackedUserEdit = false;
  let localEditRevision = 0;
  let seenTouchedSeq = 0;
  const editHistory = new Map<
    number,
    { readonly text: string; readonly providerRevision: number }
  >();

  const contextListeners = new Set<() => void>();
  const liveEditListeners = new Set<(edit: DictationLiveTranscriptUserEdit) => void>();

  const notifyContextListeners = () => {
    for (const listener of contextListeners) listener();
  };

  const getActiveEntry = (targetEditor: Editor | null): ActiveAnchorEntry | null => {
    if (!targetEditor || targetEditor.isDestroyed) return null;
    return dictationPreviewPluginKey.getState(targetEditor.state)?.active.get(targetId) ?? null;
  };

  const removeLiveSpanFromEditor = (
    targetEditor: Editor | null,
    removeAnchor: boolean,
  ): boolean => {
    if (!targetEditor || targetEditor.isDestroyed || !targetEditor.view.dom.isConnected) {
      return false;
    }
    const entry = getActiveEntry(targetEditor);
    const liveSpan = entry?.liveSpan ?? null;
    const action: DictationPluginAction = removeAnchor
      ? { type: "removeActive", id: targetId }
      : {
          type: "setActive",
          entry: {
            id: targetId,
            from: entry ? entry.from : bookmark.resolve(targetEditor.state.doc).from,
            to: entry ? entry.to : bookmark.resolve(targetEditor.state.doc).to,
            liveSpan: null,
          },
        };
    let tr = targetEditor.state.tr
      .setMeta(dictationPreviewPluginKey, action)
      .setMeta(DICTATION_INTERNAL_META, true)
      .setMeta("addToHistory", false);
    if (liveSpan && liveSpan.from < liveSpan.to) {
      const from = Math.max(0, Math.min(liveSpan.from, tr.doc.content.size));
      const to = Math.max(from, Math.min(liveSpan.to, tr.doc.content.size));
      if (from < to) {
        tr = tr.delete(from, to);
      }
    }
    targetEditor.view.dispatch(tr);
    return true;
  };

  const syncLiveSpanInEditor = (
    targetEditor: Editor | null,
    nextText: string,
    stableLength: number,
    revision: number,
  ) => {
    if (!targetEditor || targetEditor.isDestroyed || !targetEditor.view.dom.isConnected || !bound) {
      return;
    }
    const entry = getActiveEntry(targetEditor);
    const existingSpan = entry?.liveSpan ?? null;

    if (nextText.length === 0) {
      removeLiveSpanFromEditor(targetEditor, false);
      return;
    }

    const doc = targetEditor.state.doc;
    if (!existingSpan) {
      const sel = bookmark.resolve(doc);
      const insertAt = clampTextPos(doc, sel.to);
      const tr = targetEditor.state.tr
        .insertText(nextText, insertAt, insertAt)
        .setMeta(DICTATION_INTERNAL_META, true)
        .setMeta("addToHistory", false);
      const spanTo = insertAt + nextText.length;
      tr.setMeta(dictationPreviewPluginKey, {
        type: "setActive",
        entry: {
          id: targetId,
          from: sel.from,
          to: insertAt,
          liveSpan: {
            from: insertAt,
            to: spanTo,
            stableLength,
            revision,
            userEdited: hasUnackedUserEdit,
            editedAtSpanStart: false,
            touchedSeq: seenTouchedSeq,
          },
        },
      } satisfies DictationPluginAction);
      targetEditor.view.dispatch(tr);
      bookmark = TextSelection.create(targetEditor.state.doc, sel.from, insertAt).getBookmark();
      return;
    }

    const existingFrom = Math.max(0, Math.min(existingSpan.from, doc.content.size));
    const existingTo = Math.max(existingFrom, Math.min(existingSpan.to, doc.content.size));
    const existingText = doc.textBetween(existingFrom, existingTo, "\n", "");
    const nextLiveSpan: LiveSpanState = {
      from: existingFrom,
      to: existingFrom + nextText.length,
      stableLength,
      revision,
      userEdited: hasUnackedUserEdit,
      editedAtSpanStart: existingSpan.editedAtSpanStart,
      touchedSeq: seenTouchedSeq,
    };

    if (existingText === nextText) {
      dispatchPluginAction(targetEditor.view, {
        type: "setActive",
        entry: {
          id: targetId,
          from: entry?.from ?? existingFrom,
          to: entry?.to ?? existingFrom,
          liveSpan: { ...nextLiveSpan, to: existingTo },
        },
      });
      return;
    }

    let tr = targetEditor.state.tr
      .setMeta(DICTATION_INTERNAL_META, true)
      .setMeta("addToHistory", false);

    if (isFlatSingleBlockText(doc, existingFrom, existingTo, existingText)) {
      const patch = computeMinimalTextPatch(existingText, nextText);
      if (patch) {
        tr = tr.insertText(patch.replacement, existingFrom + patch.start, existingFrom + patch.end);
      }
    } else {
      tr = tr.insertText(nextText, existingFrom, existingTo);
    }

    const replaceFrom = entry ? Math.min(entry.from, existingFrom) : existingFrom;
    tr.setMeta(dictationPreviewPluginKey, {
      type: "setActive",
      entry: {
        id: targetId,
        from: replaceFrom,
        to: existingFrom,
        liveSpan: nextLiveSpan,
      },
    } satisfies DictationPluginAction);
    targetEditor.view.dispatch(tr);
    bookmark = TextSelection.create(
      targetEditor.state.doc,
      replaceFrom,
      existingFrom,
    ).getBookmark();
  };

  const relocate = (rawTargetPos: number) => {
    if (disposed || !bound || !currentEditor || currentEditor.isDestroyed) return;
    const editorInstance = currentEditor;
    const doc = editorInstance.state.doc;
    const targetPos = clampTextPos(doc, rawTargetPos);
    const entry = getActiveEntry(editorInstance);
    const liveSpan = entry?.liveSpan ?? null;

    if (!liveSpan || liveSpan.from >= liveSpan.to) {
      bookmark = TextSelection.create(doc, targetPos).getBookmark();
      state = editorInstance.state;
      dispatchPluginAction(editorInstance.view, {
        type: "setActive",
        entry: { id: targetId, from: targetPos, to: targetPos, liveSpan: null },
        clearDrag: true,
      });
      notifyContextListeners();
      return;
    }

    const sFrom = Math.max(0, Math.min(liveSpan.from, doc.content.size));
    const sTo = Math.max(sFrom, Math.min(liveSpan.to, doc.content.size));
    if (targetPos >= sFrom && targetPos <= sTo) {
      dispatchPluginAction(editorInstance.view, { type: "dragEnd" });
      return;
    }

    const spanText = doc.textBetween(sFrom, sTo, "\n", "");
    let tr = editorInstance.state.tr
      .delete(sFrom, sTo)
      .setMeta(DICTATION_INTERNAL_META, true)
      .setMeta("addToHistory", false);
    const insertAt = clampTextPos(tr.doc, tr.mapping.map(targetPos));
    tr = tr.insertText(spanText, insertAt, insertAt);
    const nextSpanTo = insertAt + spanText.length;

    tr.setMeta(dictationPreviewPluginKey, {
      type: "setActive",
      entry: {
        id: targetId,
        from: insertAt,
        to: insertAt,
        liveSpan: {
          ...liveSpan,
          from: insertAt,
          to: nextSpanTo,
          editedAtSpanStart: false,
          touchedSeq: seenTouchedSeq,
        },
      },
      clearDrag: true,
    } satisfies DictationPluginAction);
    editorInstance.view.dispatch(tr);
    bookmark = TextSelection.create(editorInstance.state.doc, insertAt).getBookmark();
    notifyContextListeners();
  };

  const suspendLiveSpan = (): SuspendedLiveSpan | null => {
    if (!bound || !currentEditor || currentEditor.isDestroyed) return null;
    const entry = getActiveEntry(currentEditor);
    const liveSpan = entry?.liveSpan;
    if (!liveSpan || liveSpan.from >= liveSpan.to) return null;
    const doc = currentEditor.state.doc;
    const text = doc.textBetween(liveSpan.from, liveSpan.to, "\n", "");
    const relativeOffset = doc.textBetween(0, liveSpan.from, "\n", "").length;
    removeLiveSpanFromEditor(currentEditor, false);
    return {
      relativeOffset,
      text,
      stableLength: liveSpan.stableLength,
      revision: liveSpan.revision,
      userEdited: liveSpan.userEdited,
    };
  };

  const restoreLiveSpan = (suspended: SuspendedLiveSpan) => {
    if (disposed || !bound || !currentEditor || currentEditor.isDestroyed) return;
    const doc = currentEditor.state.doc;
    const insertAt = textOffsetToPmPos(doc, 0, doc.content.size, suspended.relativeOffset);
    const clampedPos = clampTextPos(doc, insertAt);
    bookmark = TextSelection.create(doc, clampedPos).getBookmark();
    syncLiveSpanInEditor(currentEditor, suspended.text, suspended.stableLength, suspended.revision);
  };

  const controller: ActiveTargetController = {
    relocate,
    suspendLiveSpan,
    restoreLiveSpan,
  };

  const handleTransaction = ({ transaction }: { transaction: Transaction }) => {
    if (!currentEditor || !bound) return;
    if (transaction.getMeta(DICTATION_INTERNAL_META)) return;

    const entry = getActiveEntry(currentEditor);
    const doc = currentEditor.state.doc;

    if (entry?.liveSpan) {
      const span = entry.liveSpan;
      const replaceFrom = Math.max(0, Math.min(entry.from, span.from));
      const replaceTo = Math.max(replaceFrom, Math.min(span.from, doc.content.size));
      bookmark = TextSelection.create(doc, replaceFrom, replaceTo).getBookmark();

      if (span.touchedSeq !== seenTouchedSeq) {
        seenTouchedSeq = span.touchedSeq;
        const nextText = doc.textBetween(span.from, span.to, "\n", "");
        if (nextText !== currentUserText) {
          const mappedStable = reconcileLiveTranscriptUpdate({
            baseProviderText: currentUserText,
            currentUserText: nextText,
            nextProviderText: currentUserText,
            nextStableLength: currentStableLength,
          }).stableLength;
          currentUserText = nextText;
          currentStableLength = mappedStable;
          hasUnackedUserEdit = true;
          localEditRevision += 1;
          editHistory.set(localEditRevision, {
            text: nextText,
            providerRevision: lastProviderRevision,
          });
          dispatchPluginAction(currentEditor.view, {
            type: "setActive",
            entry: {
              ...entry,
              liveSpan: {
                ...span,
                stableLength: mappedStable,
                userEdited: true,
              },
            },
          });
          const payload: DictationLiveTranscriptUserEdit = {
            edit_revision: localEditRevision,
            base_revision: lastProviderRevision,
            text: nextText,
          };
          for (const listener of liveEditListeners) listener(payload);
        }
      }
      if (transaction.docChanged) {
        const cleanSpan = getActiveEntry(currentEditor)?.liveSpan;
        if (cleanSpan && cleanSpan.from < cleanSpan.to) {
          const from = Math.max(0, Math.min(cleanSpan.from, currentEditor.state.doc.content.size));
          const to = Math.max(from, Math.min(cleanSpan.to, currentEditor.state.doc.content.size));
          state =
            from < to
              ? currentEditor.state.apply(
                  currentEditor.state.tr.delete(from, to).setMeta(DICTATION_INTERNAL_META, true),
                )
              : currentEditor.state;
        } else {
          state = currentEditor.state;
        }
      }
    } else {
      bookmark = bookmark.map(transaction.mapping);
      state = currentEditor.state;
    }

    if (transaction.docChanged || transaction.selectionSet) {
      notifyContextListeners();
    }
  };

  // Keeps the draft's last clean state and selection; delivery then goes to the saved draft.
  const release = () => {
    if (!bound || !currentEditor) return;
    const editorInstance = currentEditor;
    if (!editorInstance.isDestroyed && editorInstance.view.dom.isConnected) {
      removeLiveSpanFromEditor(editorInstance, true);
      state = editorInstance.state;
    }
    const map = activeControllers.get(editorInstance.view);
    map?.delete(targetId);
    bound = false;
    editorInstance.off("transaction", handleTransaction);
    boundTargets.get(editorInstance)?.delete(release);
  };

  const bind = (next: Editor) => {
    ensurePreviewPlugin(next);
    currentEditor = next;
    bound = true;
    getControllerMap(next.view).set(targetId, controller);
    next.on("transaction", handleTransaction);
    const targets = boundTargets.get(next) ?? new Set();
    targets.add(release);
    boundTargets.set(next, targets);

    const sel = bookmark.resolve(next.state.doc);
    dispatchPluginAction(next.view, {
      type: "setActive",
      entry: {
        id: targetId,
        from: sel.from,
        to: sel.to,
        liveSpan: null,
      },
      clearIdleAnchor: true,
    });
    if (currentUserText.length > 0 && activePreview) {
      syncLiveSpanInEditor(next, currentUserText, currentStableLength, lastProviderRevision);
    }
  };

  const attach = (next: Editor) => {
    if (disposed || !state || (bound && currentEditor === next)) return;
    if (JSON.stringify(state.doc.toJSON()) !== JSON.stringify(next.state.doc.toJSON())) return;
    release();
    form = next.view.dom.closest("form");
    state = next.state;
    bind(next);
  };

  if (draftKey) {
    const targets = pendingDraftTargets.get(draftKey) ?? new Set();
    targets.add(attach);
    pendingDraftTargets.set(draftKey, targets);
  }
  bind(editor);

  const pruneEditHistoryBelow = (rev: number) => {
    for (const key of editHistory.keys()) {
      if (key < rev) editHistory.delete(key);
    }
  };

  return {
    rendersLivePreviewInline: true,
    initLiveEditRevision(lastEditRevision: number) {
      if (!Number.isFinite(lastEditRevision) || lastEditRevision < 0) return;
      localEditRevision = Math.max(localEditRevision, Math.floor(lastEditRevision));
    },
    subscribeLiveTranscriptEdit(onEdit) {
      liveEditListeners.add(onEdit);
      return () => {
        liveEditListeners.delete(onEdit);
      };
    },
    readContext() {
      if (disposed || !currentEditor || !bound) return null;
      const liveSpan = getActiveEntry(currentEditor)?.liveSpan ?? null;
      return readTiptapContext(currentEditor, bookmark, liveSpan, readContextMeta);
    },
    subscribeContext(onChange) {
      contextListeners.add(onChange);
      return () => {
        contextListeners.delete(onChange);
      };
    },
    setLivePreview(preview) {
      if (disposed) return;
      if (preview === null) {
        activePreview = null;
        if (bound && currentEditor) {
          removeLiveSpanFromEditor(currentEditor, false);
          state = currentEditor.state;
        }
        return;
      }

      if (activePreview !== null && preview.revision < lastProviderRevision) {
        return;
      }

      const stable = sanitizeDisplayText(preview.stable);
      const tentative = sanitizeDisplayText(preview.tentative);
      const nextProviderText = stable + tentative;
      const ackedRev = preview.acked_edit_revision;
      const providerAckedLatest = ackedRev != null && ackedRev >= localEditRevision;

      let mergeBase = baseProviderText;
      if (providerAckedLatest) {
        editHistory.clear();
        hasUnackedUserEdit = false;
        mergeBase = nextProviderText;
      } else if (ackedRev != null && ackedRev > 0) {
        const ackedEntry = editHistory.get(ackedRev);
        pruneEditHistoryBelow(ackedRev);
        if (ackedEntry !== undefined && ackedEntry.providerRevision === lastProviderRevision) {
          mergeBase = ackedEntry.text;
        }
      }

      activePreview = preview;
      lastProviderRevision = preview.revision;

      if (nextProviderText.length === 0 && (!hasUnackedUserEdit || providerAckedLatest)) {
        baseProviderText = "";
        currentUserText = "";
        currentStableLength = 0;
        if (bound && currentEditor) {
          removeLiveSpanFromEditor(currentEditor, false);
          state = currentEditor.state;
        }
        return;
      }

      const merged = reconcileLiveTranscriptUpdate({
        baseProviderText: mergeBase,
        currentUserText: hasUnackedUserEdit ? currentUserText : mergeBase,
        nextProviderText,
        nextStableLength: stable.length,
        providerAckedEdit: providerAckedLatest,
      });

      baseProviderText = nextProviderText;
      currentUserText = merged.text;
      currentStableLength = merged.stableLength;

      if (bound && currentEditor) {
        syncLiveSpanInEditor(currentEditor, merged.text, merged.stableLength, preview.revision);
      }
    },
    apply(text: string, submit: boolean, options?: DictationApplyOptions) {
      failure = null;
      const ackedRev = options?.acked_edit_revision;
      const providerAckedLatest = ackedRev != null && ackedRev >= localEditRevision;

      let finalText = text;
      if (hasUnackedUserEdit && !providerAckedLatest) {
        if (text.length > 0) {
          const ackedEntry =
            ackedRev != null && ackedRev > 0 ? editHistory.get(ackedRev) : undefined;
          const mergeBase =
            ackedEntry !== undefined && ackedEntry.providerRevision === lastProviderRevision
              ? ackedEntry.text
              : baseProviderText;
          finalText = mergeLiveTranscriptUpdate({
            baseProviderText: mergeBase,
            currentUserText,
            nextProviderText: text,
            providerAckedEdit: false,
          });
        } else if (!submit && currentUserText.length > 0) {
          finalText = currentUserText;
        }
      }

      activePreview = null;
      hasUnackedUserEdit = false;
      currentUserText = "";
      currentStableLength = 0;
      baseProviderText = "";
      editHistory.clear();

      const targetEditor = currentEditor;
      if (disposed || !targetEditor || !state) {
        failure = "The captured editor state was released before delivery.";
        return false;
      }

      if (!bound || targetEditor.isDestroyed || !targetEditor.view.dom.isConnected) {
        if (!detached) {
          failure = "The original editor unmounted without a saved draft destination.";
          return false;
        }
        const selection = bookmark.resolve(state.doc);
        // RFC §5.4.4: empty text with submit=true submits existing content without deleting selection.
        const nextState =
          finalText.length > 0
            ? state.apply(state.tr.insertText(finalText, selection.from, selection.to))
            : state;
        const applied = detached(state, nextState, submit);
        if (!applied) failure = "The saved draft changed after its editor unmounted.";
        return applied;
      }

      if (!targetEditor.isEditable) {
        removeLiveSpanFromEditor(targetEditor, true);
        failure = "The original editor is now read-only.";
        return false;
      }

      const activeEntry = getActiveEntry(targetEditor);
      const liveSpan = activeEntry?.liveSpan ?? null;
      const selection = bookmark.resolve(targetEditor.state.doc);

      if (finalText.length > 0) {
        const replaceFrom = selection.from;
        const replaceTo = liveSpan ? Math.max(selection.to, liveSpan.to) : selection.to;
        const tr = targetEditor.state.tr
          .insertText(finalText, replaceFrom, replaceTo)
          .setMeta(dictationPreviewPluginKey, {
            type: "removeActive",
            id: targetId,
          } satisfies DictationPluginAction);
        flushSync(() => targetEditor.view.dispatch(tr));
      } else {
        // RFC §5.4.4: empty text + submit keeps selection intact while clearing any provisional span.
        flushSync(() => removeLiveSpanFromEditor(targetEditor, true));
      }

      if (submit) {
        if (form?.isConnected) form.requestSubmit();
        else
          targetEditor.view.dom.dispatchEvent(
            new KeyboardEvent("keydown", {
              key: "Enter",
              code: "Enter",
              bubbles: true,
              cancelable: true,
            }),
          );
      }
      return true;
    },
    failureReason: () => failure,
    dispose() {
      if (disposed) return;
      disposed = true;
      activePreview = null;
      hasUnackedUserEdit = false;
      currentUserText = "";
      currentStableLength = 0;
      baseProviderText = "";
      editHistory.clear();
      contextListeners.clear();
      liveEditListeners.clear();
      try {
        release();
      } finally {
        currentEditor = null;
        state = null;
        form = null;
        detached = undefined;
        if (draftKey) {
          const targets = pendingDraftTargets.get(draftKey);
          targets?.delete(attach);
          if (targets?.size === 0) pendingDraftTargets.delete(draftKey);
        }
      }
    },
  };
}
