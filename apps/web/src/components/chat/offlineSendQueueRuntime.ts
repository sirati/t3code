import { thrownErrorMessage } from "@t3tools/client-runtime/errors";
import {
  isAtomCommandInterrupted,
  runAtomCommand,
  squashAtomCommandFailure,
} from "@t3tools/client-runtime/state/runtime";
import { AuthOrchestrationOperateScope } from "@t3tools/contracts/auth";
import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import { ATTACHMENT_ONLY_BOOTSTRAP_PROMPT } from "@t3tools/shared/composerContextReferences";
import { getMessages, msg } from "gt-react";

import {
  clearBackgroundDraftSubmissionByRef,
  finalizePromotedDraftThreadByRef,
  markPromotedDraftThreadByRef,
} from "../../composerDraftStore";
import {
  readAttachmentUpload,
  releaseDraftAttachments,
  retryAttachmentUpload,
  startAttachmentUpload,
} from "../../lib/attachmentUploadQueue";
import { buildMessageContext } from "../../lib/composerContextRecords";
import { draftSendGroup } from "../../lib/draftThreadGroup";
import { appAtomRegistry } from "../../rpc/atomRegistry";
import {
  offlineSendQueue,
  type OfflineQueuedMessage,
  type OfflineSendDispatchResult,
} from "../../state/offlineSendQueue";
import { environmentPresentations } from "../../state/presentation";
import { environmentServerConfigsAtom } from "../../state/server";
import { environmentSession, readEnvironmentScope } from "../../state/session";
import { startComposerTurn } from "../../state/threads";
import {
  boundAttachmentIds,
  deriveComposerSendTitle,
  formatOutgoingPrompt,
  withMessageContext,
} from "../ChatView.logic";
import { recordPromptSent } from "../GitHubStarPrompt";
import { prepareTurnAttachments } from "./chatViewSend";

let runtimeInstalled = false;
const environmentUnsubscribers = new Map<EnvironmentId, () => void>();

function isEnvironmentReadyForOfflineDrain(environmentId: EnvironmentId): boolean {
  const phase = appAtomRegistry.get(environmentPresentations.connectionPhaseAtom(environmentId));
  if (phase !== "connected") return false;
  return readEnvironmentScope(environmentId, AuthOrchestrationOperateScope);
}

function syncEnvironmentConnectionWatchers(environmentIds: ReadonlySet<EnvironmentId>): void {
  for (const [environmentId, unsubscribe] of environmentUnsubscribers) {
    if (environmentIds.has(environmentId)) continue;
    unsubscribe();
    environmentUnsubscribers.delete(environmentId);
  }
  for (const environmentId of environmentIds) {
    if (environmentUnsubscribers.has(environmentId)) continue;
    const sync = () => {
      offlineSendQueue.setEnvironmentConnected(
        environmentId,
        isEnvironmentReadyForOfflineDrain(environmentId),
      );
    };
    const unsubscribePhase = appAtomRegistry.subscribe(
      environmentPresentations.connectionPhaseAtom(environmentId),
      sync,
    );
    const unsubscribeSession = appAtomRegistry.subscribe(
      environmentSession.sessionStateAtom(environmentId),
      sync,
    );
    environmentUnsubscribers.set(environmentId, () => {
      unsubscribePhase();
      unsubscribeSession();
    });
    sync();
  }
}

async function dispatchOfflineQueuedMessage(
  item: OfflineQueuedMessage,
): Promise<OfflineSendDispatchResult> {
  const { environmentId, threadId } = item.threadRef;
  if (!isEnvironmentReadyForOfflineDrain(environmentId)) {
    return { status: "disconnected" };
  }

  const m = await getMessages();
  const attachments = [...item.images, ...item.files];
  const draftTarget = item.draftBootstrap?.draftId ?? item.threadRef;
  const serverConfig = appAtomRegistry.get(environmentServerConfigsAtom).get(environmentId) ?? null;
  const usesAttachmentUploads = serverConfig !== null;

  if (usesAttachmentUploads) {
    for (const attachment of attachments) {
      const upload =
        readAttachmentUpload(attachment.id)?.status === "failed"
          ? retryAttachmentUpload
          : startAttachmentUpload;
      upload({ environmentId, image: attachment, draftTarget });
    }
  }

  let turnAttachments;
  try {
    turnAttachments = await prepareTurnAttachments({
      environmentId,
      attachments,
      usesAttachmentUploads,
      draftTarget,
    });
  } catch (error) {
    const errorMessage = thrownErrorMessage(error, m) ?? m(msg("Failed to upload attachments."));
    if (!isEnvironmentReadyForOfflineDrain(environmentId)) {
      return { status: "disconnected", error: errorMessage };
    }
    return { status: "failed", error: errorMessage };
  }

  if (!isEnvironmentReadyForOfflineDrain(environmentId)) {
    return { status: "disconnected" };
  }

  const boundIds = boundAttachmentIds(turnAttachments, attachments);
  const outgoingMessageContext = buildMessageContext({
    terminalContexts: item.context.terminalContexts,
    reviewComments: item.context.reviewComments,
    previewAnnotations: item.context.previewAnnotations,
    threadContexts: item.context.threadContexts,
    environmentContexts: item.context.environmentContexts,
    replyTo: item.context.replyTo,
    attachments: attachments.map((attachment, index) => ({
      attachment,
      attachmentId: boundIds[index] ?? attachment.id,
    })),
  });
  const baseText = item.text || ATTACHMENT_ONLY_BOOTSTRAP_PROMPT;
  const outgoingMessageText = item.providerFormat
    ? formatOutgoingPrompt({
        provider: item.providerFormat.provider,
        model: item.providerFormat.model,
        models: item.providerFormat.models,
        effort: item.providerFormat.effort,
        text: baseText,
      })
    : baseText;
  const titleSeed = deriveComposerSendTitle(
    {
      images: [...item.images],
      files: [...item.files],
      attachments,
      terminalContexts: [...item.context.terminalContexts],
      previewAnnotations: [...item.context.previewAnnotations],
      reviewComments: [...item.context.reviewComments],
      threadContexts: [...item.context.threadContexts],
      environmentContexts: [...item.context.environmentContexts],
      replyTo: item.context.replyTo,
      messageText: item.text,
      draftText: item.text,
    },
    m,
  );

  const draftBootstrap = item.draftBootstrap;
  const sendGroup = draftBootstrap
    ? draftSendGroup(draftBootstrap.group, environmentId)
    : undefined;
  const shouldPrepareWorktree =
    draftBootstrap !== null &&
    draftBootstrap.sendEnvMode === "worktree" &&
    !draftBootstrap.worktreePath;
  const bootstrap = draftBootstrap
    ? {
        createThread: {
          projectId: draftBootstrap.projectId,
          title: titleSeed,
          modelSelection: item.modelSelection,
          runtimeMode: item.runtimeMode,
          interactionMode: item.interactionMode,
          branch: draftBootstrap.branch,
          worktreePath: draftBootstrap.worktreePath,
          createdAt: draftBootstrap.createdAt,
          ...(sendGroup ? { group: sendGroup } : {}),
        },
        ...(shouldPrepareWorktree
          ? {
              prepareWorktree: {
                projectCwd: draftBootstrap.projectWorkspaceRoot,
                ...(draftBootstrap.branch ? { baseBranch: draftBootstrap.branch } : {}),
                ...(draftBootstrap.startFromOrigin ? { startFromOrigin: true } : {}),
                ...(draftBootstrap.worktreeRepositories
                  ? { repositories: draftBootstrap.worktreeRepositories }
                  : {}),
              },
              runSetupScript: true,
            }
          : {}),
      }
    : undefined;

  if (draftBootstrap) {
    markPromotedDraftThreadByRef(item.threadRef);
  }

  const result = await runAtomCommand(
    appAtomRegistry,
    startComposerTurn,
    {
      environmentId,
      input: {
        threadId,
        message: {
          messageId: item.messageId,
          role: "user",
          attachments: turnAttachments,
          ...withMessageContext({
            text: outgoingMessageText,
            context: outgoingMessageContext,
          }),
        },
        modelSelection: item.modelSelection,
        titleSeed,
        runtimeMode: item.runtimeMode,
        interactionMode: item.interactionMode,
        dispatchMode: item.deliveryIntent,
        ...(bootstrap ? { bootstrap } : {}),
        createdAt: item.createdAt,
        waitForSession: true,
      },
    },
    { reportFailure: false },
  );

  if (result._tag === "Success") {
    if (usesAttachmentUploads && attachments.length > 0) {
      releaseDraftAttachments(attachments);
    }
    if (draftBootstrap) {
      finalizePromotedDraftThreadByRef(item.threadRef);
    }
    void recordPromptSent(environmentId);
    return { status: "sent" };
  }

  if (draftBootstrap) {
    clearBackgroundDraftSubmissionByRef(item.threadRef);
  }
  const error = squashAtomCommandFailure(result);
  const errorMessage = thrownErrorMessage(error, m) ?? m(msg("Failed to send queued message."));
  if (isAtomCommandInterrupted(result) || !isEnvironmentReadyForOfflineDrain(environmentId)) {
    return { status: "disconnected", error: errorMessage };
  }
  return { status: "failed", error: errorMessage };
}

/** Wires the singleton offline send queue to live environment connectivity and turn dispatch. */
export function ensureOfflineSendQueueRuntimeInstalled(): void {
  if (runtimeInstalled) return;
  runtimeInstalled = true;
  offlineSendQueue.configureRuntime({
    dispatchItem: dispatchOfflineQueuedMessage,
    isEnvironmentConnected: isEnvironmentReadyForOfflineDrain,
    onQueuedEnvironmentsChange: syncEnvironmentConnectionWatchers,
  });
}
