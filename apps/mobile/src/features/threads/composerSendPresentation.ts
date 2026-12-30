import {
  alternateComposerDispatchAction,
  resolveComposerSendOptions,
  type ActiveTurnComposerAction,
  type ComposerRequeueOptionKind,
  type ComposerSendOption,
  type ComposerSendOptionKind,
} from "@t3tools/client-runtime/state/composer-dispatch";
import { canShowMailboxComposerRequeue } from "@t3tools/client-runtime/state/thread-list";
import { mSource, msg, type Msg } from "gt-react-native";

import type { MessageResolver } from "../../i18n/messages";

import type { FollowUpBehavior } from "../../lib/followUpBehavior";

export type ComposerSendOptionSymbol = "arrow.up" | "list.number" | "arrow.turn.left.up";
export type ComposerRequeueOptionSymbol = "envelope.open" | "checkmark.circle" | "archivebox";

export interface ComposerSendPresentation {
  readonly label: string;
  readonly icon:
    | "arrow.up"
    | "tray.and.arrow.up"
    | "checkmark"
    | "list.number"
    | "arrow.turn.left.up";
  readonly action: ActiveTurnComposerAction | null;
  readonly alternate: ActiveTurnComposerAction | null;
  readonly offersFollowUpChoice: boolean;
  readonly options: ReadonlyArray<ComposerSendOption>;
}

const ACTION_LABEL: Record<ActiveTurnComposerAction, string | Msg> = {
  queue: msg({ context: "verb, sends the message after the current turn" })`Queue`,
  steer: msg({ context: "verb, sends the message into the running turn" })`Steer`,
  restart: msg({ context: "verb, restarts the turn with the message" })`Restart`,
};

export function resolveComposerSendOptionIcon(
  kind: ComposerSendOptionKind,
): ComposerSendOptionSymbol {
  switch (kind) {
    case "send_stay":
      return "arrow.up";
    case "steer":
    case "steer_stay":
      return "arrow.turn.left.up";
    case "queue":
    case "queue_stay":
      return "list.number";
  }
}

export function resolveComposerRequeueOptionIcon(
  kind: ComposerRequeueOptionKind,
): ComposerRequeueOptionSymbol {
  switch (kind) {
    case "mark_read":
      return "envelope.open";
    case "settle":
      return "checkmark.circle";
    case "archive":
      return "archivebox";
  }
}

export function resolveComposerSendPresentation(
  input: {
    readonly editingQueuedMessage: boolean;
    readonly running: boolean;
    readonly canSteer: boolean;
    readonly followUpBehavior: FollowUpBehavior;
    readonly deliveryDeferred: boolean;
    readonly isMailboxMode?: boolean | undefined;
    readonly isMailboxAdvanceEligible?: boolean | undefined;
  },
  resolve: MessageResolver = mSource,
): ComposerSendPresentation {
  const options = resolveComposerSendOptions({
    editingQueuedMessage: input.editingQueuedMessage,
    running: input.running,
    canSteer: input.canSteer,
    followUpBehavior: input.followUpBehavior,
    isMailboxMode: input.isMailboxMode === true,
    isMailboxAdvanceEligible: input.isMailboxAdvanceEligible === true,
    deliveryDeferred: input.deliveryDeferred,
  });
  if (input.editingQueuedMessage) {
    return {
      label: resolve(msg("Update queued message")),
      icon: "checkmark",
      action: null,
      alternate: null,
      offersFollowUpChoice: false,
      options,
    };
  }
  if (!input.running) {
    return {
      label: input.deliveryDeferred
        ? resolve(ACTION_LABEL.queue)
        : resolve(msg({ context: "verb, sends the message" })`Send`),
      icon: input.deliveryDeferred ? "tray.and.arrow.up" : "arrow.up",
      action: null,
      alternate: null,
      offersFollowUpChoice: false,
      options,
    };
  }
  const action: ActiveTurnComposerAction = input.canSteer ? input.followUpBehavior : "queue";
  const alternate = alternateComposerDispatchAction(action);
  return {
    label: resolve(ACTION_LABEL[action]),
    icon: action === "steer" ? "arrow.turn.left.up" : "list.number",
    action,
    alternate: input.canSteer ? alternate : null,
    offersFollowUpChoice: input.canSteer,
    options,
  };
}

export type ComposerRequeueMode = "hidden" | "primary-pill" | "primary-icon" | "beside-primary";

const REQUEUE_PILL_MIN_ROW_WIDTH = 320;

export function resolveComposerRequeueMode(input: {
  readonly isMailboxMode: boolean;
  readonly isDraft: boolean;
  readonly queueable: boolean;
  readonly hasContent: boolean;
  readonly editingQueuedMessage: boolean;
  readonly dictationActive: boolean;
  readonly pendingInput: boolean;
  readonly interactionLocked: boolean;
  readonly primaryActionOccupied: boolean;
  readonly compactRowWidth: number;
}): ComposerRequeueMode {
  if (!canShowMailboxComposerRequeue(input)) return "hidden";
  if (input.primaryActionOccupied) return "beside-primary";
  if (input.compactRowWidth > 0 && input.compactRowWidth < REQUEUE_PILL_MIN_ROW_WIDTH) {
    return "primary-icon";
  }
  return "primary-pill";
}
