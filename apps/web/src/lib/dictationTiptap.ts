import type { DesktopDictationContext, DesktopDictationLiveTranscript } from "@t3tools/contracts";
import { Extension, type Editor } from "@tiptap/core";
import { Plugin, PluginKey, type EditorState, type Transaction } from "@tiptap/pm/state";
import { Decoration, DecorationSet } from "@tiptap/pm/view";
import { flushSync } from "react-dom";
import {
  buildDictationContext,
  isSecretDictationElement,
  sanitizeDisplayText,
  type DictationContextInput,
} from "./dictationContext";
import { dictationTargetIdForDraft } from "./dictationState";
import { registerDictationEditor, type DictationTarget } from "./dictationTargets";

type DetachedTarget = (before: EditorState, after: EditorState, submit: boolean) => boolean;

export type DictationTiptapContextMetaReader = () => Pick<
  DictationContextInput,
  "fieldKind" | "location" | "surrounding" | "vocabulary"
>;

interface PreviewEntry {
  readonly pos: number;
  readonly revision: number;
  readonly stable: string;
  readonly tentative: string;
}

type PreviewAction =
  | {
      readonly type: "set";
      readonly id: string;
      readonly pos: number;
      readonly revision: number;
      readonly stable: string;
      readonly tentative: string;
    }
  | { readonly type: "clear"; readonly id: string }
  | { readonly type: "clearAll" };

export const dictationPreviewPluginKey = new PluginKey<Map<string, PreviewEntry>>(
  "dictation-live-preview",
);

function createPreviewWidgetDom(entry: PreviewEntry): HTMLElement {
  const wrapper = document.createElement("span");
  wrapper.setAttribute("data-dictation-live-preview", "");
  wrapper.setAttribute("aria-live", "polite");
  wrapper.contentEditable = "false";
  wrapper.className = "pointer-events-none select-none";
  const stable = sanitizeDisplayText(entry.stable);
  const tentative = sanitizeDisplayText(entry.tentative);
  if (stable.length > 0) {
    const stableEl = document.createElement("span");
    stableEl.setAttribute("data-dictation-preview-stable", "");
    stableEl.className = "text-foreground";
    stableEl.textContent = stable;
    wrapper.appendChild(stableEl);
  }
  if (tentative.length > 0) {
    const tentativeEl = document.createElement("span");
    tentativeEl.setAttribute("data-dictation-preview-tentative", "");
    tentativeEl.className = "text-muted-foreground/75 italic";
    tentativeEl.textContent = tentative;
    wrapper.appendChild(tentativeEl);
  }
  return wrapper;
}

export function createDictationPreviewPlugin() {
  return new Plugin<Map<string, PreviewEntry>>({
    key: dictationPreviewPluginKey,
    state: {
      init: () => new Map(),
      apply(tr, prev) {
        let next = prev;
        if (tr.docChanged && prev.size > 0) {
          next = new Map();
          for (const [id, entry] of prev) {
            next.set(id, { ...entry, pos: tr.mapping.map(entry.pos) });
          }
        }
        const action = tr.getMeta(dictationPreviewPluginKey) as PreviewAction | undefined;
        if (!action) return next;
        if (action.type === "clearAll") {
          return next.size === 0 ? next : new Map();
        }
        if (action.type === "clear") {
          if (!next.has(action.id)) return next;
          const copy = new Map(next);
          copy.delete(action.id);
          return copy;
        }
        if (action.stable.length === 0 && action.tentative.length === 0) {
          if (!next.has(action.id)) return next;
          const copy = new Map(next);
          copy.delete(action.id);
          return copy;
        }
        const copy = new Map(next);
        copy.set(action.id, {
          pos: action.pos,
          revision: action.revision,
          stable: action.stable,
          tentative: action.tentative,
        });
        return copy;
      },
    },
    props: {
      decorations(state) {
        const previews = dictationPreviewPluginKey.getState(state);
        if (!previews || previews.size === 0) return DecorationSet.empty;
        const widgets: Decoration[] = [];
        for (const [id, entry] of previews) {
          const pos = Math.max(0, Math.min(entry.pos, state.doc.content.size));
          widgets.push(
            Decoration.widget(pos, () => createPreviewWidgetDom(entry), {
              side: 1,
              key: `dictation-preview:${id}:${entry.revision}:${entry.stable.length}:${entry.tentative.length}`,
            }),
          );
        }
        return DecorationSet.create(state.doc, widgets);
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
    editor.off("transaction", attachPending);
    for (const release of boundTargets.get(editor) ?? []) release();
    unregister();
    if (registeredDynamicPlugin && !editor.isDestroyed) {
      editor.unregisterPlugin(dictationPreviewPluginKey);
    }
  };
}

function readTiptapContext(
  editor: Editor,
  bookmark: ReturnType<EditorState["selection"]["getBookmark"]>,
  readContextMeta?: DictationTiptapContextMetaReader,
): DesktopDictationContext | null {
  if (editor.isDestroyed || !editor.view.dom.isConnected) return null;
  if (isSecretDictationElement(editor.view.dom)) return null;
  const doc = editor.state.doc;
  const selection = bookmark.resolve(doc);
  const meta = readContextMeta?.();
  // doc.textBetween skips non-text atom nodes such as composer-secret chips.
  const beforeCursor = doc.textBetween(0, selection.from, "\n", "");
  const selected = doc.textBetween(selection.from, selection.to, "\n", "");
  const afterCursor = doc.textBetween(selection.to, doc.content.size, "\n", "");
  const location = meta?.location ?? editor.view.dom.getAttribute("aria-label") ?? null;

  return buildDictationContext({
    fieldKind: meta?.fieldKind ?? "prompt",
    location,
    beforeCursor,
    selected,
    afterCursor,
    surrounding: meta?.surrounding,
    vocabulary: meta?.vocabulary,
  });
}

// Session closures must not inherit the registration callback's mounted component scope.
function captureTiptapTarget(
  editor: Editor,
  detached: DetachedTarget | undefined,
  draftKey?: string,
  readContextMeta?: DictationTiptapContextMetaReader,
): DictationTarget | null {
  if (!editor.isEditable || editor.isDestroyed) return null;
  const previewId = `tiptap-preview-${++nextPreviewTargetId}`;
  let bookmark = editor.state.selection.getBookmark();
  let state: EditorState | null = editor.state;
  let currentEditor: Editor | null = editor;
  let form = editor.view.dom.closest("form");
  let disposed = false;
  let bound = false;
  let failure: string | null = null;
  let activePreview: DesktopDictationLiveTranscript | null = null;
  const contextListeners = new Set<() => void>();

  const dispatchPreviewAction = (targetEditor: Editor | null, action: PreviewAction) => {
    if (!targetEditor || targetEditor.isDestroyed || !targetEditor.view.dom.isConnected) return;
    if (!dictationPreviewPluginKey.get(targetEditor.state)) return;
    const tr = targetEditor.state.tr
      .setMeta(dictationPreviewPluginKey, action)
      .setMeta("addToHistory", false);
    targetEditor.view.dispatch(tr);
  };

  const syncPreviewToEditor = (targetEditor: Editor | null) => {
    if (!targetEditor || targetEditor.isDestroyed || !bound) return;
    if (!activePreview || (activePreview.stable === "" && activePreview.tentative === "")) {
      dispatchPreviewAction(targetEditor, { type: "clear", id: previewId });
      return;
    }
    const selection = bookmark.resolve(targetEditor.state.doc);
    dispatchPreviewAction(targetEditor, {
      type: "set",
      id: previewId,
      pos: selection.to,
      revision: activePreview.revision,
      stable: activePreview.stable,
      tentative: activePreview.tentative,
    });
  };

  const map = ({ transaction }: { transaction: Transaction }) => {
    if (!currentEditor) return;
    bookmark = bookmark.map(transaction.mapping);
    state = currentEditor.state;
    if (transaction.docChanged || transaction.selectionSet) {
      for (const listener of contextListeners) listener();
    }
  };

  // Keeps the draft's last state and selection; delivery then goes to the saved draft.
  const release = () => {
    if (!bound || !currentEditor) return;
    dispatchPreviewAction(currentEditor, { type: "clear", id: previewId });
    bound = false;
    currentEditor.off("transaction", map);
    boundTargets.get(currentEditor)?.delete(release);
  };

  const bind = (next: Editor) => {
    ensurePreviewPlugin(next);
    currentEditor = next;
    bound = true;
    next.on("transaction", map);
    const targets = boundTargets.get(next) ?? new Set();
    targets.add(release);
    boundTargets.set(next, targets);
    if (activePreview) syncPreviewToEditor(next);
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

  return {
    rendersLivePreviewInline: true,
    readContext() {
      if (disposed || !currentEditor || !bound) return null;
      return readTiptapContext(currentEditor, bookmark, readContextMeta);
    },
    subscribeContext(onChange) {
      contextListeners.add(onChange);
      return () => {
        contextListeners.delete(onChange);
      };
    },
    setLivePreview(preview) {
      activePreview = preview;
      if (disposed) return;
      syncPreviewToEditor(currentEditor);
    },
    apply(text: string, submit: boolean) {
      failure = null;
      activePreview = null;
      if (bound && currentEditor) {
        dispatchPreviewAction(currentEditor, { type: "clear", id: previewId });
      }
      const editor = currentEditor;
      if (disposed || !editor || !state) {
        failure = "The captured editor state was released before delivery.";
        return false;
      }
      if (!bound || editor.isDestroyed || !editor.view.dom.isConnected) {
        if (!detached) {
          failure = "The original editor unmounted without a saved draft destination.";
          return false;
        }
        const selection = bookmark.resolve(state.doc);
        // RFC §5.4.4: empty text with submit=true submits existing content without deleting selection.
        const nextState =
          text.length > 0
            ? state.apply(state.tr.insertText(text, selection.from, selection.to))
            : state;
        const applied = detached(state, nextState, submit);
        if (!applied) failure = "The saved draft changed after its editor unmounted.";
        return applied;
      }
      if (!editor.isEditable) {
        failure = "The original editor is now read-only.";
        return false;
      }
      if (text.length > 0) {
        const selection = bookmark.resolve(editor.state.doc);
        flushSync(() =>
          editor.view.dispatch(editor.state.tr.insertText(text, selection.from, selection.to)),
        );
      }
      if (submit) {
        if (form?.isConnected) form.requestSubmit();
        else
          editor.view.dom.dispatchEvent(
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
      contextListeners.clear();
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
