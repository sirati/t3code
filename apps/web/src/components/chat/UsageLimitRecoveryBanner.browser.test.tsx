import { RunId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2LimitRecoveryUpdate } from "@t3tools/contracts/orchestrationV2";
import { expect, it, vi } from "vite-plus/test";

import { fakeTimers, render } from "../../../test/render";
import { ComposerBannerStack } from "./ComposerBannerStack";
import { useUsageLimitRecoveryBannerItem } from "./UsageLimitRecoveryBanner";

function Harness(props: {
  readonly resetAt: string;
  readonly onChange: (recovery: OrchestrationV2LimitRecoveryUpdate) => Promise<void>;
}) {
  const item = useUsageLimitRecoveryBannerItem({
    runId: RunId.make("run:err-1"),
    errorCode: "ZINVALID_ARGUMENT",
    resetAt: props.resetAt,
    isRetry: false,
    stoppedAt: new Date(1_000_000).toISOString(),
    settled: false,
    requestPending: false,
    snoozedUntil: null,
    recovery: {
      runId: RunId.make("run:err-1"),
      resetAt: props.resetAt,
      source: "provider_error",
      autoResume: true,
      snooze: false,
    },
    timestampFormat: "24-hour",
    onChange: props.onChange,
  });
  return item === null ? null : <ComposerBannerStack items={[item]} />;
}

it("renders a live provider-error countdown banner and invokes Retry now and Cancel", async () => {
  using _timers = fakeTimers({ now: 1_000_000 });
  const updates: Array<OrchestrationV2LimitRecoveryUpdate> = [];
  const resetAt = new Date(1_000_000 + 3_000).toISOString();

  await using screen = await render(
    <Harness
      resetAt={resetAt}
      onChange={async (update) => {
        updates.push(update);
      }}
    />,
  );

  await expect.element(screen.getByText("Provider error, retrying in 3 seconds")).toBeVisible();

  await vi.advanceTimersByTimeAsync(2_000);
  await expect.element(screen.getByText("Provider error, retrying in 1 second")).toBeVisible();

  await vi.advanceTimersByTimeAsync(1_000);
  await expect.element(screen.getByText("Provider error, retrying now...")).toBeVisible();

  await screen.getByRole("button", { name: "Cancel" }).click();
  expect(updates.at(-1)).toEqual({
    runId: RunId.make("run:err-1"),
    resetAt,
    source: "provider_error",
    autoResume: false,
    snooze: false,
  });

  await screen.getByRole("button", { name: "Retry now" }).click();
  expect(updates.at(-1)).toMatchObject({
    runId: RunId.make("run:err-1"),
    source: "provider_error",
    autoResume: true,
    snooze: false,
  });
  expect(Date.parse(updates.at(-1)!.resetAt!)).toBeGreaterThanOrEqual(1_003_000);
  expect(Date.parse(updates.at(-1)!.resetAt!)).toBeLessThanOrEqual(1_004_000);
});
