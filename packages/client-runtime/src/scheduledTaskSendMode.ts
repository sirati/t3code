import type { ScheduledTaskSendMode } from "@t3tools/contracts/scheduledTask";
import { msg, type Msg } from "gt-i18n";

const BASE_SCHEDULED_TASK_SEND_MODES: ReadonlyArray<ScheduledTaskSendMode> = ["queue", "auto"];
const ALL_SCHEDULED_TASK_SEND_MODES: ReadonlyArray<ScheduledTaskSendMode> = [
  "queue",
  "auto",
  "fork_rejoin",
];

export function availableScheduledTaskSendModes(input: {
  readonly supportsForkRejoin: boolean;
  readonly isWebhook: boolean;
}): ReadonlyArray<ScheduledTaskSendMode> {
  return input.supportsForkRejoin && !input.isWebhook
    ? ALL_SCHEDULED_TASK_SEND_MODES
    : BASE_SCHEDULED_TASK_SEND_MODES;
}

export function normalizeScheduledTaskSendMode(
  sendMode: ScheduledTaskSendMode,
  input: {
    readonly supportsForkRejoin: boolean;
    readonly isWebhook: boolean;
  },
): ScheduledTaskSendMode {
  return sendMode === "fork_rejoin" && (!input.supportsForkRejoin || input.isWebhook)
    ? "queue"
    : sendMode;
}

export const SCHEDULED_TASK_SEND_MODE_COPY: Record<
  ScheduledTaskSendMode,
  { readonly label: string | Msg; readonly description: string }
> = {
  queue: {
    label: msg({ context: "scheduled task delivery mode" })`Queue`,
    description: msg("Waits for the current turn to finish, then starts a new turn."),
  },
  auto: {
    label: msg({ context: "scheduled task delivery mode" })`Steer or start`,
    description: msg(
      "Steers the current turn when it can take new input. Otherwise works like Queue, which starts a new turn when the thread is idle.",
    ),
  },
  fork_rejoin: {
    label: msg({ context: "scheduled task delivery mode" })`Fork & rejoin`,
    description: msg(
      "Checks the reminder in an isolated fork first, and only wakes the thread or notifies you when action is needed.",
    ),
  },
};
