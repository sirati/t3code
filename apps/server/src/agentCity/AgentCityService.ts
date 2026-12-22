import {
  type AgentCityCreateInput,
  AgentCityError,
  AgentCityId,
  type AgentCityPostboxRoute,
  type AgentCityRole,
  type AgentCityRouteDecision,
  type AgentCityRouteMessageInput,
  type AgentCitySummary,
  type AgentCityWorker,
  CommandId,
  IsoDateTime,
  type MailboxListInput,
  type MailboxMessage,
  MailboxMessageId,
  type MailboxSendInput,
  type MailboxSendResult,
  MailboxTriageAction,
  MessageId,
  type ModelSelection,
  PostboxId,
  type ProjectId,
  type RunId,
  ThreadId,
  TrimmedNonEmptyString,
} from "@t3tools/contracts";
import { randomUuidV4 } from "@t3tools/provider-core/server/randomUuid";
import { resolveProjectSettings } from "@t3tools/shared/projectSettings";
import { resolveNewThreadModelSelection } from "@t3tools/shared/usageLimits";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as SecureRandom from "effect/crypto/SecureRandom";

import * as ThreadLaunch from "../orchestration-v2/ThreadLaunchService.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ServerSettings from "../serverSettings.ts";
import {
  AGENT_CITY_ROLE_SPECS,
  buildPostboxDeliveredText,
  DEFAULT_CITY_ROLES,
  resolveLightweightModelSelection,
} from "./AgentCityPresets.ts";
import * as AgentCityStore from "./AgentCityStore.ts";
import * as ThreadCompactService from "./ThreadCompactService.ts";

const TriageJsonOutput = Schema.Struct({
  action: MailboxTriageAction,
  summary: Schema.String,
  reason: Schema.String,
});
const decodeTriageJson = Schema.decodeUnknownOption(TriageJsonOutput);

const mapError = (code: NonNullable<AgentCityError["code"]>, prefix: string) => (error: unknown) =>
  new AgentCityError({
    code,
    message: `${prefix}: ${error instanceof Error ? error.message : String(error)}`,
  });

/**
 * Deterministic fallback triage when a lightweight model reply cannot be parsed
 * or the postbox base thread has not been primed yet.
 */
export function heuristicMailboxTriage(input: {
  readonly subject: string | null;
  readonly body: string;
}): {
  readonly action: MailboxTriageAction;
  readonly summary: string;
  readonly reason: string;
} {
  const combined = `${input.subject ?? ""} ${input.body}`.trim();
  const normalized = combined.toLowerCase();
  const compactSummary =
    input.body.trim().length <= 240 ? input.body.trim() : `${input.body.trim().slice(0, 237)}...`;

  if (
    /\b(no action|nothing to report|all clear|heartbeat ok|status ok|no changes|still waiting)\b/i.test(
      normalized,
    ) &&
    input.body.trim().length < 280
  ) {
    return {
      action: "drop",
      summary: compactSummary,
      reason: "Routine no-op or heartbeat status; dropped to avoid context noise.",
    };
  }

  if (
    /\b(urgent|blocker|blocked|off[- ]?track|drift|failed|crash|regression|critical|abort|stop immediately|approval needed)\b/i.test(
      normalized,
    )
  ) {
    return {
      action: "urgent",
      summary: compactSummary,
      reason: "Detected blocker, failure, or drift signal requiring immediate attention.",
    };
  }

  return {
    action: "digest",
    summary: compactSummary,
    reason: "Delivered as a concise digest with UUID reference to preserve recipient context.",
  };
}

/**
 * Classifies whether a user message belongs in `main` (concrete work, orchestration,
 * planning handoff, implementation) or `research` (open-ended exploration / discussion).
 */
export function classifyUserMessageDestination(message: string): {
  readonly destination: "main" | "research";
  readonly confidence: "high" | "medium" | "low";
  readonly reason: string;
} {
  const trimmed = message.trim();
  const lower = trimmed.toLowerCase();

  const researchSignals = [
    /\b(brainstorm|explore|open[- ]?ended|what do you think|let's discuss|let us discuss|compare options|trade[- ]?offs?|pros and cons|curious about|thinking about|research|ideate|hypothetical|just wondering|could we maybe)\b/i,
  ];
  const mainSignals = [
    /\b(implement|build|fix|deploy|ship|merge|commit|push|refactor|create a pr|open a pr|plan ready|ready to plan|start planning|run tests|kick off|handoff|hand off|assign|delegate|schedule|compact|fork)\b/i,
  ];

  const isResearch = researchSignals.some((pattern) => pattern.test(lower));
  const isMain = mainSignals.some((pattern) => pattern.test(lower));

  if (isResearch && !isMain) {
    return {
      destination: "research",
      confidence: "high",
      reason:
        "Message looks like open-ended exploration or discussion; routing to Research keeps Main focused.",
    };
  }
  if (isMain && !isResearch) {
    return {
      destination: "main",
      confidence: "high",
      reason: "Message requests concrete execution, planning handoff, or orchestration for Main.",
    };
  }
  if (trimmed.endsWith("?") && trimmed.length > 20 && !isMain) {
    return {
      destination: "research",
      confidence: "medium",
      reason: "Open question without an execution directive; suggested for Open Research.",
    };
  }
  return {
    destination: "main",
    confidence: "low",
    reason: "Defaulting to Main Agent for general workspace coordination.",
  };
}

function parseTriageFromReply(reply: string): {
  readonly action: MailboxTriageAction;
  readonly summary: string;
  readonly reason: string;
} | null {
  const match = reply.match(/\{[\s\S]*\}/);
  if (!match) return null;
  try {
    const parsed = decodeTriageJson(JSON.parse(match[0]));
    return parsed._tag === "Some" ? parsed.value : null;
  } catch {
    return null;
  }
}

export interface AgentCityServiceShape {
  readonly createCity: (
    input: AgentCityCreateInput,
  ) => Effect.Effect<AgentCitySummary, AgentCityError>;
  readonly getCity: (input: {
    readonly cityId?: AgentCityId | undefined;
    readonly threadId?: ThreadId | undefined;
  }) => Effect.Effect<AgentCitySummary | null, AgentCityError>;
  readonly listCities: (
    projectId?: ProjectId,
  ) => Effect.Effect<ReadonlyArray<AgentCitySummary>, AgentCityError>;
  readonly sendThroughPostbox: (
    input: MailboxSendInput,
  ) => Effect.Effect<MailboxSendResult, AgentCityError>;
  readonly readMailboxMessage: (
    messageId: MailboxMessageId,
  ) => Effect.Effect<MailboxMessage | null, AgentCityError>;
  readonly listMailboxMessages: (
    input: MailboxListInput,
  ) => Effect.Effect<ReadonlyArray<MailboxMessage>, AgentCityError>;
  readonly routeUserMessage: (
    input: AgentCityRouteMessageInput,
  ) => Effect.Effect<AgentCityRouteDecision, AgentCityError>;
}

export class AgentCityService extends Context.Service<AgentCityService, AgentCityServiceShape>()(
  "t3/agentCity/AgentCityService",
) {}

const make = Effect.gen(function* () {
  const store = yield* AgentCityStore.AgentCityStore;
  const compact = yield* ThreadCompactService.ThreadCompactService;
  const launches = yield* ThreadLaunch.ThreadLaunchService;
  const threads = yield* ThreadManagement.ThreadManagementService;
  const projects = yield* ProjectService.ProjectService;
  const providers = yield* ProviderRegistry.ProviderRegistry;
  const settings = yield* ServerSettings.ServerSettingsService;
  const random = yield* SecureRandom.SecureRandom;

  const newUuid = randomUuidV4.pipe(Effect.provideService(SecureRandom.SecureRandom, random));

  const createCity = Effect.fn("AgentCityService.createCity")(function* (
    input: AgentCityCreateInput,
  ): Effect.fn.Return<AgentCitySummary, AgentCityError> {
    const project = yield* projects
      .getById(input.projectId)
      .pipe(Effect.mapError(mapError("not_found", "Could not read project")));
    if (Option.isNone(project)) {
      return yield* new AgentCityError({
        code: "not_found",
        message: `Project ${input.projectId} was not found.`,
      });
    }

    const currentSettings = yield* settings.getSettings.pipe(
      Effect.mapError(mapError("internal", "Could not read server settings")),
    );
    const resolvedDefaults = resolveProjectSettings(
      currentSettings,
      input.projectId,
      project.value,
    ).settings;
    const providerList = yield* providers.getProviders;
    const nowUtc = yield* DateTime.now;
    const nowIso = IsoDateTime.make(DateTime.formatIso(nowUtc));

    const primaryModel: ModelSelection | undefined =
      input.modelSelection ??
      resolveNewThreadModelSelection({
        defaultSelection: resolvedDefaults.defaultModelSelection,
        fallbackSelection: resolvedDefaults.fallbackModelSelection,
        providers: providerList,
        settings: resolvedDefaults,
        projectId: input.projectId,
        now: DateTime.toEpochMillis(nowUtc),
      }).selection ??
      undefined;
    if (primaryModel === undefined) {
      return yield* new AgentCityError({
        code: "invalid_request",
        message: "No available model is configured for this project. Choose a model first.",
      });
    }

    const triageModel = resolveLightweightModelSelection({
      override: input.triageModelSelection,
      settings: currentSettings,
      providers: providerList,
      fallback: primaryModel,
    });

    const requestedRoles: ReadonlyArray<AgentCityRole> =
      input.roles !== undefined && input.roles.length > 0
        ? Array.from(new Set<AgentCityRole>(["main", ...input.roles]))
        : DEFAULT_CITY_ROLES;

    const cityId = AgentCityId.make(`city:${yield* newUuid}`);
    const runtimeMode = input.runtimeMode ?? resolvedDefaults.defaultRuntimeMode;
    const interactionMode = input.interactionMode ?? "default";

    // Create Main as a normal top-level thread, and all other City roles as standard
    // `app_owned` subagents in its hierarchy so both fork and non-fork clients can navigate them.
    const threadIdByRole = new Map<AgentCityRole, ThreadId>();
    const workers: AgentCityWorker[] = [];

    const orderedRoles: AgentCityRole[] = [
      "main",
      ...requestedRoles.filter(
        (role) => role !== "main" && AGENT_CITY_ROLE_SPECS[role].defaultParent === "main",
      ),
      ...requestedRoles.filter(
        (role) => role !== "main" && AGENT_CITY_ROLE_SPECS[role].defaultParent !== "main",
      ),
    ];

    for (const role of orderedRoles) {
      const spec = AGENT_CITY_ROLE_SPECS[role];
      const threadId = ThreadId.make(`city-worker:${yield* newUuid}`);
      const commandId = CommandId.make(`city:create:${yield* newUuid}`);
      const parentRole = spec.defaultParent;
      const parentThreadId =
        parentRole === null
          ? null
          : (threadIdByRole.get(parentRole) ?? threadIdByRole.get("main") ?? null);
      const rootThreadId = threadIdByRole.get("main") ?? threadId;
      const title = `${spec.titlePrefix} ${input.name}`;
      const modelSelection = spec.usesTriageModel ? triageModel : primaryModel;

      const initialText =
        role === "main" && input.initialBrief !== undefined && input.initialBrief.trim().length > 0
          ? `${spec.bootstrapInstructions}\n\nInitial brief:\n${input.initialBrief.trim()}`
          : undefined;

      yield* launches
        .launch({
          commandId,
          threadId,
          projectId: input.projectId,
          title,
          titleRenamed: true,
          modelSelection,
          runtimeMode,
          interactionMode,
          workspaceStrategy: { type: "root" },
          ...(parentThreadId === null ? {} : { subagentParent: { parentThreadId, rootThreadId } }),
          ...(initialText === undefined
            ? {}
            : {
                initialMessage: {
                  messageId: MessageId.make(`city:init:${yield* newUuid}`),
                  text: initialText,
                  attachments: [],
                },
              }),
          createdBy: "system",
          creationSource: "server",
        })
        .pipe(Effect.mapError(mapError("internal", `Could not launch ${role} worker`)));

      threadIdByRole.set(role, threadId);
      workers.push({
        role,
        label: TrimmedNonEmptyString.make(spec.shortLabel),
        threadId,
        parentThreadId,
        createdAt: nowIso,
      });
    }

    const rootThreadId = threadIdByRole.get("main")!;
    const postboxBaseThreadId = threadIdByRole.get("postbox") ?? null;

    // Default Postbox routes shield Keep-on-Track and Main from noisy status updates.
    const routePairs: ReadonlyArray<readonly [AgentCityRole, AgentCityRole]> = [
      ["implementer", "keep_on_track"],
      ["research", "main"],
      ["planner", "main"],
      ["plan_pm", "main"],
      ["impl_pm", "main"],
    ];
    const routes: AgentCityPostboxRoute[] = [];
    for (const [fromRole, toRole] of routePairs) {
      const toThreadId = threadIdByRole.get(toRole);
      if (toThreadId === undefined || !threadIdByRole.has(fromRole)) continue;
      routes.push({
        postboxId: PostboxId.make(`postbox:${cityId}:${fromRole}-to-${toRole}`),
        cityId,
        fromRole,
        toRole,
        toThreadId,
        baseThreadId: postboxBaseThreadId,
        enabled: true,
        createdAt: nowIso,
      });
    }

    return yield* store.createCity({
      id: cityId,
      name: input.name,
      projectId: input.projectId,
      rootThreadId,
      triageModelSelection: input.triageModelSelection ?? triageModel,
      now: nowIso,
      workers,
      routes,
    });
  });

  const getCity = Effect.fn("AgentCityService.getCity")(function* (input: {
    readonly cityId?: AgentCityId | undefined;
    readonly threadId?: ThreadId | undefined;
  }) {
    if (input.cityId !== undefined) {
      return yield* store.getCityById(input.cityId);
    }
    if (input.threadId !== undefined) {
      return yield* store.getCityByThreadId(input.threadId);
    }
    return null;
  });

  const listCities = Effect.fn("AgentCityService.listCities")(function* (projectId?: ProjectId) {
    return yield* store.listCities(projectId);
  });

  const sendThroughPostbox = Effect.fn("AgentCityService.sendThroughPostbox")(function* (
    input: MailboxSendInput,
  ): Effect.fn.Return<MailboxSendResult, AgentCityError> {
    const recipientShell = yield* threads
      .getThreadShell(input.toThreadId)
      .pipe(Effect.mapError(mapError("not_found", "Could not read recipient thread")));
    if (recipientShell === null || recipientShell.deletedAt !== null) {
      return yield* new AgentCityError({
        code: "not_found",
        message: `Recipient thread ${input.toThreadId} was not found.`,
      });
    }

    const fromShell =
      input.fromThreadId !== undefined && input.fromThreadId !== null
        ? yield* threads.getThreadShell(input.fromThreadId).pipe(Effect.orElseSucceed(() => null))
        : null;
    const fromLabel = fromShell?.title ?? input.fromThreadId ?? "agent";

    const route = yield* store.findRouteForRecipient(input.toThreadId, input.postboxId);
    const city =
      input.cityId !== undefined && input.cityId !== null
        ? yield* store.getCityById(input.cityId)
        : route?.cityId !== undefined && route.cityId !== null
          ? yield* store.getCityById(route.cityId)
          : yield* store.getCityByThreadId(input.toThreadId);

    const postboxId =
      input.postboxId ?? route?.postboxId ?? PostboxId.make(`postbox:direct:${input.toThreadId}`);
    const messageId = MailboxMessageId.make(yield* newUuid);
    const createdAt = IsoDateTime.make(DateTime.formatIso(yield* DateTime.now));

    yield* store.insertMailboxMessage({
      id: messageId,
      postboxId,
      cityId: city?.id ?? null,
      fromThreadId: input.fromThreadId ?? null,
      toThreadId: input.toThreadId,
      subject: input.subject ?? null,
      rawBody: input.body,
      createdAt,
    });

    let triage = heuristicMailboxTriage({
      subject: input.subject ?? null,
      body: input.body,
    });

    if (!input.bypassTriage && route?.baseThreadId !== null && route?.baseThreadId !== undefined) {
      // Run lightweight triage inside the context-preserving fork loop when the postbox base
      // thread already has an active session/history so past triage runs never poison it.
      const baseShell = yield* threads
        .getThreadShell(route.baseThreadId)
        .pipe(Effect.orElseSucceed(() => null));
      if (baseShell !== null && baseShell.latestRunId !== null) {
        const triagePrompt = [
          "Triage this incoming inter-agent postbox message and respond ONLY with JSON matching:",
          '{"action":"urgent"|"digest"|"batch"|"drop","summary":"<very short brief>","reason":"<one sentence why>"}',
          "",
          `From: ${fromLabel}`,
          `To: ${recipientShell.title}`,
          input.subject ? `Subject: ${input.subject}` : "",
          "Message:",
          input.body,
        ]
          .filter(Boolean)
          .join("\n");

        const loopAttempt = yield* compact
          .runForkLoop({
            baseThreadId: route.baseThreadId,
            taskPrompt: triagePrompt,
            title: TrimmedNonEmptyString.make(`[Postbox Triage] ${messageId.slice(0, 8)}`),
            ...(city?.triageModelSelection ? { modelSelection: city.triageModelSelection } : {}),
          })
          .pipe(Effect.option);

        if (Option.isSome(loopAttempt)) {
          const parsed = parseTriageFromReply(loopAttempt.value.taskReply);
          if (parsed !== null) {
            triage = parsed;
          }
        }
      }
    }

    let delivered = false;
    let deliveredAt: IsoDateTime | null = null;
    let deliveredRunId: RunId | null = null;

    if (triage.action === "urgent" || triage.action === "digest") {
      const deliveredText = buildPostboxDeliveredText({
        messageId,
        action: triage.action,
        fromLabel,
        subject: input.subject ?? null,
        summary: triage.summary,
      });
      const sent = yield* threads
        .sendToThread({
          projectId: recipientShell.projectId,
          commandId: CommandId.make(`postbox:deliver:${messageId}`),
          threadId: input.toThreadId,
          messageId: MessageId.make(`postbox:msg:${messageId}`),
          text: deliveredText,
          attachments: [],
          mode: triage.action === "urgent" ? "auto" : "queue",
          ...(input.fromThreadId !== undefined && input.fromThreadId !== null
            ? { senderThreadId: input.fromThreadId }
            : {}),
          createdBy: "agent",
          creationSource: "mcp",
        })
        .pipe(Effect.mapError(mapError("internal", "Could not deliver postbox message")));
      delivered = true;
      deliveredAt = IsoDateTime.make(DateTime.formatIso(yield* DateTime.now));
      deliveredRunId = sent.run.id;
    }

    const updated = yield* store.updateMailboxTriage({
      id: messageId,
      triageAction: triage.action,
      triageSummary: triage.summary,
      triageReason: triage.reason,
      deliveredAt,
      deliveredRunId,
    });

    return {
      message: updated,
      delivered,
    };
  });

  const routeUserMessage = Effect.fn("AgentCityService.routeUserMessage")(function* (
    input: AgentCityRouteMessageInput,
  ): Effect.fn.Return<AgentCityRouteDecision, AgentCityError> {
    const city = yield* store.getCityById(input.cityId);
    if (city === null) {
      return yield* new AgentCityError({
        code: "not_found",
        message: `Agent City ${input.cityId} was not found.`,
      });
    }

    const classification = classifyUserMessageDestination(input.message);
    const targetWorker =
      city.workers.find((worker) => worker.role === classification.destination) ??
      city.workers.find((worker) => worker.role === "main");
    const targetThreadId = targetWorker?.threadId ?? city.rootThreadId;

    let dispatchedRunId: RunId | null = null;
    if (input.dispatch) {
      const targetShell = yield* threads
        .getThreadShell(targetThreadId)
        .pipe(Effect.mapError(mapError("not_found", "Could not read destination thread")));
      if (targetShell === null || targetShell.deletedAt !== null) {
        return yield* new AgentCityError({
          code: "not_found",
          message: `Target thread ${targetThreadId} was not found.`,
        });
      }
      const id = yield* newUuid;
      const sent = yield* threads
        .sendToThread({
          projectId: targetShell.projectId,
          commandId: CommandId.make(`city:route:${id}`),
          threadId: targetThreadId,
          messageId: MessageId.make(`city:route-msg:${id}`),
          text: input.message,
          attachments: [],
          mode: "auto",
          createdBy: "user",
          creationSource: "web",
        })
        .pipe(Effect.mapError(mapError("internal", "Could not dispatch routed message")));
      dispatchedRunId = sent.run.id;
    }

    return {
      destination: classification.destination,
      targetThreadId,
      confidence: classification.confidence,
      reason: classification.reason,
      ...(dispatchedRunId === null ? {} : { dispatchedRunId }),
    };
  });

  return AgentCityService.of({
    createCity,
    getCity,
    listCities,
    sendThroughPostbox,
    readMailboxMessage: store.getMailboxMessage,
    listMailboxMessages: store.listMailboxMessages,
    routeUserMessage,
  });
});

export const layer = Layer.effect(AgentCityService, make);
