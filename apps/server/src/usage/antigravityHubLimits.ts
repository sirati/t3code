import type {
  ServerProviderUsageLimits,
  ServerProviderUsageWindow,
} from "@t3tools/contracts/providerUsageLimits";
import * as DateTime from "effect/DateTime";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

import {
  clampPercent,
  makeUnavailableUsageLimits,
  makeUsageLimits,
} from "@t3tools/provider-core/server/usageLimits";

const Quota = {
  remaining_fraction: Schema.optional(Schema.NullOr(Schema.Number)),
  reset_time: Schema.optional(Schema.NullOr(Schema.String)),
};
const QueriedAt = Schema.optional(Schema.NullOr(Schema.String));
const AntigravityQuotaCredential = Schema.Struct({
  auth_index: Schema.String,
  auth_name: Schema.optional(Schema.String),
  models: Schema.optional(
    Schema.Struct({
      queried_at: QueriedAt,
      items: Schema.optional(
        Schema.NullOr(Schema.Array(Schema.Struct({ model: Schema.String, ...Quota }))),
      ),
    }),
  ),
  summary: Schema.optional(
    Schema.Struct({
      queried_at: QueriedAt,
      groups: Schema.optional(
        Schema.NullOr(
          Schema.Array(
            Schema.Struct({
              display_name: Schema.optional(Schema.NullOr(Schema.String)),
              buckets: Schema.optional(
                Schema.NullOr(
                  Schema.Array(
                    Schema.Struct({
                      bucket_id: Schema.String,
                      display_name: Schema.optional(Schema.NullOr(Schema.String)),
                      window: Schema.optional(Schema.NullOr(Schema.String)),
                      remaining_amount: Schema.optional(Schema.Unknown),
                      disabled: Schema.optional(Schema.NullOr(Schema.Boolean)),
                      ...Quota,
                    }),
                  ),
                ),
              ),
            }),
          ),
        ),
      ),
    }),
  ),
});
type AntigravityQuotaCredential = typeof AntigravityQuotaCredential.Type;
type SummaryGroup = NonNullable<
  NonNullable<AntigravityQuotaCredential["summary"]>["groups"]
>[number];
type SummaryBucket = NonNullable<SummaryGroup["buckets"]>[number];

/** `GET /v8/management/antigravity/quota`: what the hub's relay saw the official client fetch. */
export const AntigravityHubQuota = Schema.Struct({
  credentials: Schema.Array(AntigravityQuotaCredential),
});

const ANTIGRAVITY_HUB_NO_DATA =
  "Antigravity limits appear once Antigravity runs a session through this hub.";

const SUMMARY_WINDOW_MINS = new Map([
  ["5h", 5 * 60],
  ["weekly", 7 * 24 * 60],
]);

function iso(value: string | null | undefined): string | undefined {
  const parsed = value ? DateTime.make(value) : Option.none();
  return Option.isSome(parsed) ? DateTime.formatIso(parsed.value) : undefined;
}

// Google's JSON leaves out a zero fraction, so a spent quota arrives with only its reset time.
export function remainingFraction(quota: {
  readonly remaining_fraction?: unknown;
  readonly reset_time?: unknown;
  readonly remaining_amount?: unknown;
}): number | undefined {
  if (typeof quota.remaining_fraction === "number" && Number.isFinite(quota.remaining_fraction)) {
    return Math.max(0, Math.min(1, quota.remaining_fraction));
  }
  return typeof quota.reset_time === "string" &&
    quota.reset_time.trim() !== "" &&
    (quota.remaining_amount ?? null) === null
    ? 0
    : undefined;
}

function quotaWindow(
  id: string,
  label: string,
  remaining: number | undefined,
  resetTime: string | null | undefined,
  kind: ServerProviderUsageWindow["kind"] = "other",
  windowDurationMins?: number,
): ServerProviderUsageWindow | undefined {
  if (remaining === undefined) return undefined;
  const resetsAt = iso(resetTime);
  return {
    id,
    label,
    kind,
    usedPercent: clampPercent((1 - remaining) * 100),
    ...(resetsAt ? { resetsAt } : {}),
    ...(windowDurationMins === undefined ? {} : { windowDurationMins }),
  };
}

// Untouched summary buckets report a rolling full-window reset, measured from the client's request.
function summaryResetTime(
  bucket: SummaryBucket,
  remaining: number,
  windowDurationMins: number | undefined,
  queriedAt: number,
): string | null | undefined {
  const untouched =
    remaining === 1 &&
    windowDurationMins !== undefined &&
    Math.abs(Date.parse(bucket.reset_time ?? "") - queriedAt - windowDurationMins * 60_000) <=
      60_000;
  return untouched ? undefined : bucket.reset_time;
}

function summaryWindows(groups: ReadonlyArray<SummaryGroup>, queriedAt: number) {
  const windows = new Map<string, ServerProviderUsageWindow>();
  for (const group of groups) {
    for (const bucket of group.buckets ?? []) {
      if (bucket.disabled) continue;
      // Argon and Carbon are metered separately from the default Gemini buckets.
      const family = bucket.bucket_id.startsWith("gemini-argon-")
        ? group.display_name?.trim() || "Gemini Argon"
        : bucket.bucket_id.startsWith("gemini-carbon-")
          ? group.display_name?.trim() || "Gemini Carbon"
          : bucket.bucket_id.startsWith("gemini-")
            ? "Gemini"
            : bucket.bucket_id.startsWith("3p-")
              ? "Claude & GPT (shared)"
              : group.display_name?.trim() || bucket.bucket_id;
      const windowKey = bucket.window?.trim().toLowerCase() ?? "";
      const weekly = windowKey === "weekly";
      const session = windowKey === "5h";
      const windowDurationMins = SUMMARY_WINDOW_MINS.get(windowKey);
      const remaining = remainingFraction(bucket);
      const window = quotaWindow(
        bucket.bucket_id,
        `${family} · ${weekly ? "Weekly" : session ? "5-hour" : bucket.display_name?.trim() || "Quota"}`,
        remaining,
        remaining === undefined
          ? undefined
          : summaryResetTime(bucket, remaining, windowDurationMins, queriedAt),
        weekly ? "weekly" : session ? "session" : "other",
        windowDurationMins,
      );
      if (window) windows.set(window.id, window);
    }
  }
  return [...windows.values()];
}

/** Per-model quotas carry no window length, so no reset cadence is invented for them. */
function modelWindows(
  items: NonNullable<NonNullable<AntigravityQuotaCredential["models"]>["items"]>,
) {
  const windows = new Map<string, ServerProviderUsageWindow>();
  for (const item of items) {
    const family = item.model.startsWith("gemini-")
      ? "Gemini"
      : item.model.startsWith("claude-")
        ? "Claude"
        : item.model.startsWith("gpt-")
          ? "GPT"
          : undefined;
    if (!family) continue;
    const window = quotaWindow(
      `${family.toLowerCase()}-quota`,
      `${family} · Reported quota`,
      remainingFraction(item),
      item.reset_time,
    );
    if (!window) continue;
    const previous = windows.get(window.id);
    if (!previous || window.usedPercent > previous.usedPercent) windows.set(window.id, window);
  }
  return [...windows.values()];
}

/**
 * Limits from the quota the official client last fetched through the hub, checked when it asked.
 * The summary's 5-hour and weekly buckets win; per-model quotas stand in when it has none.
 */
export function antigravityHubLimits(
  credential: AntigravityQuotaCredential | undefined,
  readAt: string,
): ServerProviderUsageLimits {
  const summaryAt = iso(credential?.summary?.queried_at);
  const modelsAt = iso(credential?.models?.queried_at);
  if (summaryAt !== undefined) {
    const windows = summaryWindows(credential?.summary?.groups ?? [], Date.parse(summaryAt));
    if (windows.length > 0) return makeUsageLimits({ checkedAt: summaryAt, windows });
  }
  if (modelsAt !== undefined) {
    const windows = modelWindows(credential?.models?.items ?? []);
    if (windows.length > 0) return makeUsageLimits({ checkedAt: modelsAt, windows });
  }
  const checkedAt = [summaryAt, modelsAt]
    .filter((value) => value !== undefined)
    .toSorted()
    .at(-1);
  return makeUnavailableUsageLimits({
    checkedAt: checkedAt ?? readAt,
    reason: "probeFailed",
    message:
      checkedAt === undefined
        ? ANTIGRAVITY_HUB_NO_DATA
        : "Antigravity did not report usable quota information.",
  });
}
