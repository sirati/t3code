import { thrownErrorMessage } from "@t3tools/client-runtime/errors";
import { settlePromise, squashAtomCommandFailure } from "@t3tools/client-runtime/state/runtime";
import { msg, T, useMessages } from "gt-react";
import { useEffect, useRef, useState } from "react";
import { useStore } from "zustand";

import type { MessageResolver } from "../i18n/messages";
import { dictationState } from "../lib/dictationState";
import { useDesktopUpdateState } from "../state/desktopUpdate";
import {
  DICTATION_PROMPT_SETTLE_DELAY_MS,
  formatDesktopExternalUpdateLabel,
  isDictationActiveForUpdatePrompt,
  resolveExternalUpdatePromptVisibility,
} from "./desktopExternalUpdate.logic";
import {
  AlertDialog,
  AlertDialogClose,
  AlertDialogDescription,
  AlertDialogFooter,
  AlertDialogHeader,
  AlertDialogPopup,
  AlertDialogTitle,
} from "./ui/alert-dialog";
import { Button } from "./ui/button";
import { stackedThreadToast, toastManager } from "./ui/toast";

export async function applyExternalDesktopUpdate(messages: MessageResolver): Promise<boolean> {
  const applyExternalUpdate = window.desktopBridge?.applyExternalUpdate;
  if (!applyExternalUpdate) {
    toastManager.add(
      stackedThreadToast({
        type: "error",
        title: messages(msg("Could not restart to update")),
        description: messages(msg("The update is no longer ready to apply.")),
      }),
    );
    return false;
  }

  const settled = await settlePromise(() => applyExternalUpdate());
  if (settled._tag === "Failure") {
    const error = squashAtomCommandFailure(settled);
    toastManager.add(
      stackedThreadToast({
        type: "error",
        title: messages(msg("Could not restart to update")),
        description:
          thrownErrorMessage(error, messages) ?? messages(msg("An unexpected error occurred.")),
      }),
    );
    return false;
  }

  if (!settled.value.accepted) {
    toastManager.add(
      stackedThreadToast({
        type: "error",
        title: messages(msg("Could not restart to update")),
        description: messages(msg("The update is no longer ready to apply.")),
      }),
    );
    return false;
  }

  return true;
}

export function DesktopExternalUpdatePrompt() {
  const updateState = useDesktopUpdateState();
  const externalUpdate = updateState?.externalUpdate ?? null;
  const dictationActive = useStore(dictationState, isDictationActiveForUpdatePrompt);
  const messages = useMessages();
  const laterRef = useRef<HTMLButtonElement>(null);

  const [dismissedBuildId, setDismissedBuildId] = useState<string | null>(null);
  const [isApplying, setIsApplying] = useState(false);
  const [settledAfterDictation, setSettledAfterDictation] = useState(!dictationActive);
  const [prevDictationActive, setPrevDictationActive] = useState(dictationActive);
  if (prevDictationActive !== dictationActive) {
    setPrevDictationActive(dictationActive);
    if (dictationActive) {
      setSettledAfterDictation(false);
    }
  }

  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- waits for a short settle timer after dictation ends before opening the upgrade prompt
  useEffect(() => {
    if (dictationActive || settledAfterDictation) return;
    const timer = window.setTimeout(() => {
      setSettledAfterDictation(true);
    }, DICTATION_PROMPT_SETTLE_DELAY_MS);
    return () => {
      window.clearTimeout(timer);
    };
  }, [dictationActive, settledAfterDictation]);

  const visibility = resolveExternalUpdatePromptVisibility({
    externalUpdate,
    dismissedBuildId,
    dictationActive,
    settledAfterDictation,
  });
  const open = visibility === "visible" && externalUpdate !== null;
  const updateLabel = externalUpdate ? formatDesktopExternalUpdateLabel(externalUpdate) : null;

  const dismiss = () => {
    if (!externalUpdate || isApplying) return;
    setDismissedBuildId(externalUpdate.targetBuildId);
  };

  const handleApply = async () => {
    if (!externalUpdate || isApplying) return;
    setIsApplying(true);
    const accepted = await applyExternalDesktopUpdate(messages);
    if (!accepted) {
      setIsApplying(false);
    }
  };

  return (
    <AlertDialog
      open={open}
      onOpenChange={(nextOpen) => {
        if (!nextOpen) dismiss();
      }}
    >
      <AlertDialogPopup className="sm:max-w-md" initialFocus={laterRef}>
        <AlertDialogHeader>
          <AlertDialogTitle>
            <T>Update available</T>
          </AlertDialogTitle>
          <AlertDialogDescription>
            <T>A new version of T3 Code is ready. Do you want to upgrade now?</T>
            {updateLabel ? (
              <span className="mt-2 block font-mono text-xs text-muted-foreground">
                {updateLabel}
              </span>
            ) : null}
          </AlertDialogDescription>
        </AlertDialogHeader>
        <AlertDialogFooter>
          <AlertDialogClose
            ref={laterRef}
            render={<Button variant="outline" disabled={isApplying} />}
          >
            <T>Later</T>
          </AlertDialogClose>
          <Button disabled={isApplying} onClick={() => void handleApply()}>
            <T>Update now</T>
          </Button>
        </AlertDialogFooter>
      </AlertDialogPopup>
    </AlertDialog>
  );
}
