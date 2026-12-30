export const ASYNC_INBOX_WAIT_PATH = "/api/internal/async-inbox/wait";
export const ASYNC_INBOX_LISTENER_ID_PARAM = "inbox_listener_id";

// Matches T3's async inbox wait endpoint with a non-empty inbox_listener_id parameter
// within the same URL query string (no intervening whitespace or shell quote characters).
const ASYNC_INBOX_WAIT_URL_PATTERN =
  /\/api\/internal\/async-inbox\/wait\?(?:[^\s"'`]*&)?inbox_listener_id=([^\s"'`&]+)/;

export interface PassiveBackgroundTaskCandidate {
  readonly detail?: string | null | undefined;
  readonly title?: string | null | undefined;
  readonly command?: string | null | undefined;
  readonly description?: string | null | undefined;
}

/**
 * Returns true when `commandOrDetail` invokes T3's run-scoped async inbox wait endpoint
 * (`/api/internal/async-inbox/wait?...&inbox_listener_id=<id>`).
 */
export function isAsyncInboxListenerCommand(commandOrDetail: string | null | undefined): boolean {
  if (typeof commandOrDetail !== "string" || commandOrDetail.length === 0) {
    return false;
  }
  return ASYNC_INBOX_WAIT_URL_PATTERN.test(commandOrDetail);
}

/**
 * Returns true when a background task represents a passive T3 async inbox listener command
 * that must never hold turn completion or mark a thread as "Waiting" in server/UI state.
 */
export function isPassiveBackgroundTask(
  task: PassiveBackgroundTaskCandidate | null | undefined,
): boolean {
  if (task == null) {
    return false;
  }
  return (
    isAsyncInboxListenerCommand(task.command) ||
    isAsyncInboxListenerCommand(task.detail) ||
    isAsyncInboxListenerCommand(task.description) ||
    isAsyncInboxListenerCommand(task.title)
  );
}

/** Returns only non-passive background tasks for completion holding and UI presentation. */
export function filterActiveBackgroundTasks<T extends PassiveBackgroundTaskCandidate>(
  tasks: ReadonlyArray<T>,
): Array<T> {
  return tasks.filter((task) => !isPassiveBackgroundTask(task));
}
