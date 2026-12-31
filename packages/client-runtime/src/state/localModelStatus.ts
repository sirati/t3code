import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type { OrchestrationV2RunStatus } from "@t3tools/contracts/orchestrationV2";
import type {
  LocalModelServingState,
  ServerProvider,
  ServerProviderLocalModelInfo,
} from "@t3tools/contracts/server";
import { mSource, msg, type M } from "gt-i18n";

export type LocalModelProviderLookup = Pick<ServerProvider, "instanceId" | "models">;
export type LocalModelSelectionLookup = Pick<ModelSelection, "instanceId" | "model">;

export interface ResolvedLocalModelInfo {
  readonly modelName: string;
  readonly localModel: ServerProviderLocalModelInfo;
}

export interface ResolveActiveLocalModelBannerInput {
  readonly providers: ReadonlyArray<LocalModelProviderLookup> | null | undefined;
  readonly modelSelection: LocalModelSelectionLookup | null | undefined;
  readonly isRunning: boolean;
}

export interface ActiveLocalModelBanner {
  readonly servingState: "queued" | "inactive";
  readonly provider: string;
  readonly modelName: string;
  readonly phase: string | null;
  readonly reason: string | null;
  readonly queuePosition: number | null;
  readonly estimatedStartAt: string | null;
}

export interface ActiveLocalModelBannerCopy {
  readonly title: string;
  readonly body: string;
  readonly description: string;
}

const ACTIVE_LOCAL_MODEL_RUN_STATUSES: ReadonlySet<OrchestrationV2RunStatus> = new Set([
  "preparing",
  "starting",
  "running",
  "waiting",
]);

function normalizeOptionalText(value: string | null | undefined): string | null {
  if (value === null || value === undefined) return null;
  const trimmed = value.trim();
  return trimmed.length > 0 ? trimmed : null;
}

export function findActiveLocalModelRun<
  R extends {
    readonly status: OrchestrationV2RunStatus;
    readonly modelSelection: ModelSelection;
  },
>(runs: ReadonlyArray<R> | null | undefined): R | null {
  if (!runs) return null;
  for (let index = runs.length - 1; index >= 0; index -= 1) {
    const run = runs[index];
    if (run !== undefined && ACTIVE_LOCAL_MODEL_RUN_STATUSES.has(run.status)) {
      return run;
    }
  }
  return null;
}

export function findLocalModelInfo(
  providers: ReadonlyArray<LocalModelProviderLookup> | null | undefined,
  modelSelection: LocalModelSelectionLookup | null | undefined,
): ResolvedLocalModelInfo | null {
  if (!providers || !modelSelection) return null;
  const provider = providers.find(
    (candidate) => candidate.instanceId === modelSelection.instanceId,
  );
  if (!provider) return null;
  const target = modelSelection.model.trim();
  if (target.length === 0) return null;
  const model =
    provider.models.find((candidate) => candidate.slug === target) ??
    provider.models.find((candidate) => candidate.aliases?.includes(target));
  if (!model?.localModel) return null;
  return {
    modelName: model.name,
    localModel: model.localModel,
  };
}

export function resolveActiveLocalModelBanner(
  input: ResolveActiveLocalModelBannerInput,
): ActiveLocalModelBanner | null {
  if (!input.isRunning) return null;
  const info = findLocalModelInfo(input.providers, input.modelSelection);
  if (info === null) return null;
  const { servingState, servingDetail, provider } = info.localModel;
  if (servingState !== "queued" && servingState !== "inactive") return null;
  return {
    servingState,
    provider,
    modelName: info.modelName,
    phase: normalizeOptionalText(servingDetail?.phase),
    reason: normalizeOptionalText(servingDetail?.reason),
    queuePosition: servingDetail?.queuePosition ?? null,
    estimatedStartAt: normalizeOptionalText(servingDetail?.estimatedStartAt),
  };
}

export function formatLocalModelServingStateLabel(
  servingState: LocalModelServingState,
  resolve: M = mSource,
): string {
  switch (servingState) {
    case "serving":
      return resolve(msg({ context: "local LLM status in model picker" })`Serving`);
    case "queued":
      return resolve(msg({ context: "local LLM status in model picker" })`Queued`);
    case "inactive":
      return resolve(msg({ context: "local LLM status in model picker" })`Inactive`);
  }
}

export function formatActiveLocalModelBannerCopy(
  banner: ActiveLocalModelBanner,
  resolve: M = mSource,
): ActiveLocalModelBannerCopy {
  if (banner.servingState === "queued") {
    const title =
      banner.queuePosition !== null && banner.queuePosition > 0
        ? resolve(msg`Local model queued · Queue #${{ position: banner.queuePosition }}`)
        : resolve(msg("Local model queued"));
    const body = resolve(
      msg("This model is currently queued. No progress is happening while it waits to be served."),
    );
    const description =
      banner.reason !== null
        ? resolve(
            msg`This model is currently queued. No progress is happening while it waits to be served. ${{ reason: banner.reason }}`,
          )
        : body;
    return { title, body, description };
  }
  const title = resolve(msg("Local model inactive"));
  const body = resolve(
    msg("Waiting for local model to start. No progress is happening until it is served."),
  );
  const description =
    banner.reason !== null
      ? resolve(
          msg`Waiting for local model to start. No progress is happening until it is served. ${{ reason: banner.reason }}`,
        )
      : body;
  return { title, body, description };
}
