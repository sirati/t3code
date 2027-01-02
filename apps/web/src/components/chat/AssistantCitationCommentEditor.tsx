import {
  ASSISTANT_CITATION_MAX_COMMENT_LENGTH,
  type AssistantCitation,
} from "@t3tools/contracts/assistantCitations";
import {
  formatAssistantCitationHref,
  withAssistantCitationComment,
} from "@t3tools/shared/assistantCitations";
import { T, useGT, Var } from "gt-react";
import {
  use,
  useEffect,
  useImperativeHandle,
  useLayoutEffect,
  useRef,
  useState,
  type Ref,
  type RefObject,
} from "react";
import { flushSync } from "react-dom";

import { useFormattingLocale } from "~/i18n/I18nProvider";
import { buildConversationTurnItems } from "~/lib/dictationContext";
import {
  armCitationDictationPendingSend,
  cancelCitationDictationPendingSend,
  markCitationDictationDiscarded,
  markCitationDictationSaved,
  registerDictationCitation,
  toggleCitationDictationPendingSend,
  useCitationDictationState,
  type CitationDictationTargetConfig,
  type CitationSavedDraftTarget,
} from "~/lib/dictationCitation";
import { dictationState, dictationTargetIdForCitation } from "~/lib/dictationState";
import { readThreadMessages, readThreadShell } from "~/state/entities";
import { isMacPlatform } from "~/lib/utils";
import type { VoiceInputPersistentDraft } from "~/speech/useEnvironmentSpeechInput";
import {
  TextFieldDictationCover,
  TextFieldSpeechControls,
  useTextFieldSpeech,
} from "~/speech/useTextFieldSpeech";
import { textDirection } from "~/textDirection";

import { ComposerContextActionsContext } from "../composerContextActions";
import { Button } from "../ui/button";
import { SharedTooltipTrigger } from "../ui/shared-tooltip";
import { Spinner } from "../ui/spinner";
import { Tooltip, TooltipPopup, TooltipTrigger } from "../ui/tooltip";
import { assistantCitationCommentChanged } from "./assistantCitationCommentDismissal";
import { ComposerDictationLevel } from "./ComposerSpeechButton";

/** Lets the popover settle the editor's draft when the popover itself is dismissed. */
export type AssistantCitationCommentEditorHandle = {
  /** False when nothing is being dictated; otherwise `settle` gets the comment once it is transcribed. */
  finish: (settle: (comment: string) => void) => boolean;
  /** Cancels any active dictation when the popover itself is dismissed via Escape. */
  cancelDictation: () => void;
  /** Cancels a pending Send that is waiting for desktop dictation to finish; returns true if one was active. */
  cancelPendingDictationSend: () => boolean;
  /** True while Send is waiting for active desktop dictation to finish. */
  isWaitingForDictation: () => boolean;
  /** Marks active desktop dictation as saved before closing so transcripts land on the saved citation. */
  markDictationSaved: () => void;
  /** True when the comment has unsaved changes, after asking whether to discard them. */
  confirmDiscard: () => boolean;
};

export type AssistantCitationSpeechTarget = {
  readonly ownerKey: string;
  readonly label?: string | null | undefined;
  readonly persistentDraft?: VoiceInputPersistentDraft | undefined;
};

export function AssistantCitationCommentEditor({
  citation,
  inputRef,
  speechTarget,
  dictationTarget,
  onSubmit,
  onSubmitAndSend,
  onCancel,
  onDraftChange,
  onVoiceSetupOpenChange,
  editorRef,
}: {
  citation: AssistantCitation;
  inputRef?: RefObject<HTMLTextAreaElement | null>;
  speechTarget?: AssistantCitationSpeechTarget | undefined;
  dictationTarget?: CitationDictationTargetConfig | undefined;
  onSubmit: (comment: string) => boolean;
  onSubmitAndSend?: (comment: string) => boolean;
  onCancel: () => void;
  onDraftChange?: (comment: string) => void;
  onVoiceSetupOpenChange?: (open: boolean) => void;
  editorRef?: Ref<AssistantCitationCommentEditorHandle>;
}) {
  const gt = useGT();
  const locale = useFormattingLocale();
  const [comment, setComment] = useState(citation.comment ?? "");
  const [confirmingDiscard, setConfirmingDiscard] = useState(false);
  const [sendTooltipOpen, setSendTooltipOpen] = useState(false);
  const keepEditingRef = useRef<HTMLButtonElement>(null);
  const localInputRef = useRef<HTMLTextAreaElement | null>(null);
  const textareaRef = inputRef ?? localInputRef;
  const mountedRef = useRef(true);
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- tracks mount state so a queued dictation callback does not dispatch into an editor that already closed during a thread switch
  useEffect(() => {
    mountedRef.current = true;
    return () => {
      mountedRef.current = false;
    };
  }, []);
  const { environmentId, projectId } = use(ComposerContextActionsContext);
  const citationTargetId =
    dictationTarget?.targetId ??
    dictationTargetIdForCitation(
      "standalone",
      speechTarget?.ownerKey ??
        formatAssistantCitationHref(withAssistantCitationComment(citation, "")),
    );
  const brokerDictation = useCitationDictationState(citationTargetId);
  const brokerDictationActive = brokerDictation.active;
  const pendingBrokerSend = brokerDictation.pendingSend;
  const updateComment = (text: string) => {
    setComment(text);
    onDraftChange?.(text);
  };
  const speech = useTextFieldSpeech({
    environmentId: environmentId ?? citation.environmentId,
    projectId,
    ownerKey:
      speechTarget?.ownerKey ??
      JSON.stringify([
        "citation",
        environmentId,
        citation.threadId,
        citation.messageId,
        citation.start,
        citation.end,
      ]),
    label: speechTarget?.label,
    persistentDraft: speechTarget?.persistentDraft,
    disabled: brokerDictationActive,
    text: comment,
    textareaRef,
    onTextChange: updateComment,
  });
  const setupOpen = speech.setup.open;
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- keeps the citation popover open while the voice setup dialog owns focus
  useEffect(() => {
    onVoiceSetupOpenChange?.(setupOpen);
    return () => onVoiceSetupOpenChange?.(false);
  }, [onVoiceSetupOpenChange, setupOpen]);
  const confirmDiscard = () => {
    if (!assistantCitationCommentChanged(comment, citation.comment)) return false;
    flushSync(() => setConfirmingDiscard(true));
    keepEditingRef.current?.focus();
    return true;
  };
  const discard = () => {
    markCitationDictationDiscarded(citationTargetId);
    setSendTooltipOpen(false);
    speech.cancel();
    onCancel();
  };
  const cancel = () => {
    if (!confirmDiscard()) discard();
  };
  // The textarea keeps its caret and selection while blurred, so focusing it resumes exactly there.
  const keepEditing = () => {
    flushSync(() => setConfirmingDiscard(false));
    textareaRef.current?.focus();
  };
  useImperativeHandle(editorRef, () => ({
    finish: (settle) => {
      if (!speech.blocksSubmission || speech.preparing) return false;
      speech.submitAfterDictation((text) => {
        if (mountedRef.current) settle(text);
      });
      return true;
    },
    cancelDictation: () => {
      markCitationDictationDiscarded(citationTargetId);
      setSendTooltipOpen(false);
      speech.cancel();
    },
    cancelPendingDictationSend: () => {
      setSendTooltipOpen(false);
      return cancelCitationDictationPendingSend(citationTargetId);
    },
    isWaitingForDictation: () => pendingBrokerSend,
    markDictationSaved: () => {
      setSendTooltipOpen(false);
      markCitationDictationSaved(citationTargetId);
    },
    confirmDiscard,
  }));
  const commentTooLong = comment.length > ASSISTANT_CITATION_MAX_COMMENT_LENGTH;
  const submitDisabled = speech.preparing || (commentTooLong && !speech.blocksSubmission);
  const saveShortcut = "↵";
  const sendShortcut = isMacPlatform(navigator.platform) ? "⌘↵" : "Ctrl+↵";
  const canSend = onSubmitAndSend !== undefined && !commentTooLong;
  const liveDictationCallbacksRef = useRef<{
    getComment: () => string;
    updateComment: (next: string) => void;
    submitComment: (next: string) => boolean;
    submitAndSend: (next: string) => boolean;
    canSend: () => boolean;
    captureSavedTarget: (() => CitationSavedDraftTarget) | undefined;
  }>({
    getComment: () => "",
    updateComment: () => {},
    submitComment: () => false,
    submitAndSend: () => false,
    canSend: () => false,
    captureSavedTarget: undefined,
  });
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- publishes committed citation comment callbacks to the desktop dictation target before registering
  useLayoutEffect(() => {
    liveDictationCallbacksRef.current = {
      getComment: () => comment,
      updateComment: (next) => {
        setConfirmingDiscard(false);
        updateComment(next);
      },
      submitComment: (next) =>
        mountedRef.current && next.length <= ASSISTANT_CITATION_MAX_COMMENT_LENGTH
          ? onSubmit(next)
          : false,
      submitAndSend: (next) =>
        mountedRef.current &&
        onSubmitAndSend !== undefined &&
        next.length <= ASSISTANT_CITATION_MAX_COMMENT_LENGTH
          ? onSubmitAndSend(next)
          : false,
      canSend: () => onSubmitAndSend !== undefined,
      captureSavedTarget: dictationTarget?.captureSavedTarget,
    };
  });
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- registers the citation textarea with the desktop dictation target registry while mounted
  useLayoutEffect(() => {
    const textarea = textareaRef.current;
    if (!textarea) return;
    return registerDictationCitation(
      citationTargetId,
      {
        textarea,
        citationText: citation.text,
        readContextMeta: () => {
          const ref = { environmentId: citation.environmentId, threadId: citation.threadId };
          const threadTitle = readThreadShell(ref)?.title?.trim() || null;
          const messages = readThreadMessages(ref);
          const citedIndex = messages.findIndex((message) => message.id === citation.messageId);
          const relevantMessages = citedIndex >= 0 ? messages.slice(0, citedIndex + 1) : messages;
          const items = buildConversationTurnItems(relevantMessages, 6);
          return {
            title: threadTitle,
            items: items.length > 0 ? items : undefined,
          };
        },
        getComment: () => liveDictationCallbacksRef.current.getComment(),
        updateComment: (next) => liveDictationCallbacksRef.current.updateComment(next),
        submitComment: (next) => liveDictationCallbacksRef.current.submitComment(next),
        submitAndSend: (next) => liveDictationCallbacksRef.current.submitAndSend(next),
        canSend: () => liveDictationCallbacksRef.current.canSend(),
      },
      () => liveDictationCallbacksRef.current.captureSavedTarget?.() ?? null,
    );
  }, [
    citation.environmentId,
    citation.messageId,
    citation.text,
    citation.threadId,
    citationTargetId,
    textareaRef,
  ]);
  const submit = () => {
    markCitationDictationSaved(citationTargetId);
    setSendTooltipOpen(false);
    if (brokerDictationActive) {
      if (mountedRef.current && comment.length <= ASSISTANT_CITATION_MAX_COMMENT_LENGTH) {
        onSubmit(comment);
      }
      return;
    }
    speech.submitAfterDictation((text) => {
      if (mountedRef.current && text.length <= ASSISTANT_CITATION_MAX_COMMENT_LENGTH) {
        onSubmit(text);
      }
    });
  };
  const submitAndSend = () => {
    if (onSubmitAndSend && !commentTooLong && brokerDictationActive) {
      setSendTooltipOpen(false);
      const state = dictationState.getState();
      const capturingSession = state.sessions.find(
        (session) =>
          session.targetId === citationTargetId &&
          session.phase === "capturing" &&
          session.endIntentSupported,
      );
      if (capturingSession && !pendingBrokerSend && state.end) {
        // Non-optimistic (RFC §6.4): arm pending send ONLY after Broker confirms end.
        void state.end(capturingSession.session).then((reply) => {
          if (reply.accepted) {
            armCitationDictationPendingSend(citationTargetId);
          }
        });
        return;
      }
      toggleCitationDictationPendingSend(citationTargetId);
      return;
    }
    if (!onSubmitAndSend) {
      submit();
      return;
    }
    markCitationDictationSaved(citationTargetId);
    setSendTooltipOpen(false);
    speech.submitAfterDictation((text) => {
      if (mountedRef.current && text.length <= ASSISTANT_CITATION_MAX_COMMENT_LENGTH) {
        onSubmitAndSend(text);
      }
    });
  };

  return (
    <div
      data-citation-comment-editor="true"
      onKeyDown={(event) => {
        event.stopPropagation();
        if (event.nativeEvent.isComposing || event.keyCode === 229) return;
        if (event.key === "Escape") {
          event.preventDefault();
          if (event.repeat || event.metaKey || event.ctrlKey || event.altKey || event.shiftKey) {
            return;
          }
          if (confirmingDiscard) keepEditing();
          else if (pendingBrokerSend) {
            setSendTooltipOpen(false);
            cancelCitationDictationPendingSend(citationTargetId);
          } else if (speech.state.phase !== "idle") speech.cancel();
          else cancel();
          return;
        }
        if (
          !event.defaultPrevented &&
          event.key === "Enter" &&
          (event.metaKey || event.ctrlKey) &&
          !event.shiftKey &&
          !event.altKey
        ) {
          event.preventDefault();
          submitAndSend();
        }
      }}
    >
      <TextFieldDictationCover speech={speech} inset="flush">
        <textarea
          ref={textareaRef}
          readOnly={speech.freezesEditor}
          aria-label={gt`Comment on selected text`}
          aria-description={gt`Enter to save the citation comment; Command/Ctrl+Enter to save and send; Shift+Enter for a new line.`}
          aria-invalid={commentTooLong || undefined}
          placeholder={gt`Add an optional comment...`}
          rows={2}
          dir={textDirection(comment)}
          className="field-sizing-content block max-h-40 min-h-16 w-full resize-none bg-transparent px-1 py-1.5 text-base outline-none placeholder:text-muted-foreground sm:text-sm"
          value={comment}
          // Only user input ends the question; dictation focuses the field programmatically when it lands.
          onChange={(event) => {
            setConfirmingDiscard(false);
            updateComment(event.currentTarget.value);
          }}
          onPointerDown={() => flushSync(() => setConfirmingDiscard(false))}
          // Late dictation refocuses the field; keep the question in control so Enter cannot save it.
          onFocus={() => {
            if (confirmingDiscard) keepEditingRef.current?.focus();
          }}
          onKeyDown={(event) => {
            if (
              event.key === "Enter" &&
              !event.shiftKey &&
              !event.altKey &&
              !event.nativeEvent.isComposing &&
              event.keyCode !== 229
            ) {
              event.preventDefault();
              if (event.repeat) return;
              if (event.metaKey || event.ctrlKey) {
                submitAndSend();
              } else {
                submit();
              }
            }
          }}
        />
      </TextFieldDictationCover>
      {commentTooLong ? (
        <p role="status" className="pt-1 text-xs text-destructive">
          <T>
            Comments can contain up to{" "}
            <Var>{ASSISTANT_CITATION_MAX_COMMENT_LENGTH.toLocaleString(locale)}</Var> characters.
          </T>
        </p>
      ) : null}
      <div className="mt-2 flex flex-wrap items-center justify-end gap-2">
        {confirmingDiscard ? (
          <p role="status" className="me-auto text-xs text-muted-foreground">
            <T>Discard your comment?</T>
          </p>
        ) : null}
        {speech.draftHadText &&
        (speech.state.phase === "recording" || speech.state.phase === "transcribing") ? (
          <ComposerDictationLevel
            ownerKey={speech.ownerKey}
            live={speech.state.phase === "recording"}
            size="compact"
          />
        ) : null}
        <TextFieldSpeechControls speech={speech} />
        {/* Wrap as a pair so the recording pill never pushes Save alone onto a new row under Cancel. */}
        {confirmingDiscard ? (
          <div className="flex flex-wrap justify-end gap-2">
            <Button variant="destructive-outline" size="xs" onClick={discard}>
              <T>Discard</T>
            </Button>
            <Button ref={keepEditingRef} size="xs" onClick={keepEditing}>
              <T>Keep editing</T>
            </Button>
          </div>
        ) : (
          <div className="flex items-center gap-1.5">
            <Button
              variant="ghost-muted"
              size="xs"
              // Escape cancels; keep Tab from the comment on Save so Enter cannot discard a new citation.
              tabIndex={-1}
              onPointerDown={(event) => event.preventDefault()}
              onClick={cancel}
            >
              <T>Cancel</T>
            </Button>
            <SharedTooltipTrigger
              disabled={commentTooLong}
              label={gt`Save to composer (${{ shortcut: saveShortcut }})`}
              // Above, it would cover the comment: Save can open under the pointer that clicked Cite.
              side="bottom"
              render={
                <Button
                  size="xs"
                  disabled={submitDisabled}
                  onPointerDown={(event) => event.preventDefault()}
                  data-citation-save=""
                  onClick={submit}
                />
              }
            >
              {commentTooLong ? (
                gt`Shorten comment`
              ) : (
                <>
                  {gt({ context: "verb, saves the comment" })`Save`}
                  {canSend ? (
                    <span
                      aria-hidden="true"
                      className="hidden text-primary-foreground/70 sm:inline"
                    >
                      {saveShortcut}
                    </span>
                  ) : null}
                </>
              )}
            </SharedTooltipTrigger>
            {canSend ? (
              <Tooltip
                open={pendingBrokerSend || sendTooltipOpen}
                onOpenChange={(open) => {
                  if (!pendingBrokerSend) setSendTooltipOpen(open);
                }}
              >
                <TooltipTrigger
                  render={
                    <Button
                      variant={pendingBrokerSend ? "secondary" : "outline"}
                      size="xs"
                      disabled={submitDisabled}
                      aria-pressed={pendingBrokerSend || undefined}
                      data-citation-send=""
                      data-waiting-for-dictation={pendingBrokerSend ? "true" : undefined}
                      onPointerDown={(event) => event.preventDefault()}
                      onClick={submitAndSend}
                    />
                  }
                >
                  {pendingBrokerSend ? <Spinner aria-hidden size="xs" /> : null}
                  {gt({ context: "verb, saves the citation comment and sends the message" })`Send`}
                  <span aria-hidden="true" className="hidden text-muted-foreground sm:inline">
                    {sendShortcut}
                  </span>
                </TooltipTrigger>
                <TooltipPopup side="bottom" role="tooltip" instantPosition={pendingBrokerSend}>
                  {pendingBrokerSend
                    ? gt`Waiting for dictation to finish`
                    : gt`Save and send (${{ shortcut: sendShortcut }})`}
                </TooltipPopup>
              </Tooltip>
            ) : null}
          </div>
        )}
      </div>
    </div>
  );
}
