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
  type AgentMailbox,
  MailboxDeliveryId,
  type MailboxDeliveryMethod,
  type MailboxInstructInput,
  type MailboxInstructResult,
  type MailboxListInput,
  type MailboxMessage,
  MailboxMessageId,
  type MailboxReAuditItemResult,
  type MailboxSearchInput,
  type MailboxSearchResult,
  type MailboxSendInput,
  type MailboxSendResult,
  type MailboxSetupInput,
  type MailboxSetupResult,
  type MailboxStatusResult,
  type MailboxSummaryEntry,
  MailboxTriageAction,
  type MailboxTriageActionResult,
  type MailboxTriageToolAction,
  type PostboxDeliveryMode,
  type PostboxGetStateInput,
  PostboxId,
  type PostboxLivePreview,
  type PostboxMailItem,
  type PostboxMessageStatus,
  type PostboxSubscribeStateInput,
  type PostboxThreadState,
  type PostboxTriageActionSummary,
} from "@t3tools/contracts/agentCity";
import {
  CommandId,
  type EnvironmentId,
  IsoDateTime,
  MessageId,
  NonNegativeInt,
  type ProjectId,
  type RunId,
  ThreadId,
  TrimmedNonEmptyString,
} from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationMessageContext,
  PostboxMessageDeliveryMode,
} from "@t3tools/contracts/composerContext";
import type {
  BusyForkPolicy,
  BusyForkPolicyPatch,
  BusyForkStrategy,
} from "@t3tools/contracts/forkCacheMonitor";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type {
  OrchestrationV2DomainEvent,
  OrchestrationV2ThreadShell,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { randomUuidV4 } from "@t3tools/provider-core/server/randomUuid";
import * as KeyedLock from "@t3tools/shared/KeyedLock";
import { modelSelectionCommandType } from "@t3tools/shared/model";
import { resolveProjectSettings } from "@t3tools/shared/projectSettings";
import { formatThreadLink } from "@t3tools/shared/threadLinks";
import { resolveNewThreadModelSelection } from "@t3tools/shared/usageLimits";
import * as Cause from "effect/Cause";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as PubSub from "effect/PubSub";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Stream from "effect/Stream";

import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import { clearThreadAccountPin, isThreadBusy } from "../orchestration-v2/forkHelpers.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as SideChatCacheForkService from "../orchestration-v2/SideChatCacheForkService.ts";
import { ForkAttachParentOverride } from "../orchestration-v2/ThreadForkService.ts";
import * as ThreadLaunch from "../orchestration-v2/ThreadLaunchService.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import { forkParked, withoutParentSpan } from "../serverActivation.ts";
import * as ProjectService from "../project/ProjectService.ts";
import { CliproxyAccountPinStore } from "../provider/antigravityAuthSupport.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ServerSettings from "../serverSettings.ts";
import {
  AGENT_CITY_ROLE_SPECS,
  buildPostboxBootstrapPrompt,
  buildPostboxDeliveredText,
  buildPostboxEscalationPrompt,
  buildPostboxForwardText,
  buildPostboxInstructionUpdateText,
  buildPostboxRedirectText,
  buildPostboxSelfClarificationText,
  buildPostboxTriagePrompt,
  buildPostboxTrimDisplayBody,
  buildPostboxTrimText,
  DEFAULT_CITY_ROLES,
  resolveLightweightModelSelection,
} from "./AgentCityPresets.ts";
import {
  POSTBOX_TRIAGE_THREAD_ID_PREFIX,
  VANILLA_POSTBOX_TITLE,
} from "./PostboxVanillaProjection.ts";
import * as AgentCityStore from "./AgentCityStore.ts";
import { MailboxInboxConfigOverride, makeMailboxInboxBroker } from "./MailboxInboxBroker.ts";
import {
  fallbackEntryToModelSelection,
  isUsageLimitErrorMessage,
  isUsageLimitRunFailure,
  mailboxModelSelectionKey,
  readMailboxHarnessConfigsFromSettings,
  resolveMailboxModelPlan,
  selectAvailableMailboxModel,
} from "./MailboxModelPolicy.ts";
import {
  formatCompactSummaryValidationError,
  validateCompactMailboxSummary,
} from "./MailboxSummaryValidation.ts";
import * as ThreadCompactService from "./ThreadCompactService.ts";

export { MailboxInboxConfigOverride } from "./MailboxInboxBroker.ts";

const POSTBOX_TURN_WAIT_TIMEOUT_MS = Duration.toMillis(Duration.minutes(10));
const MAX_TRIAGE_REMINDERS = 2;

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

export interface ExecuteMailboxTriageInput {
  readonly callerThreadId: ThreadId;
  readonly action: MailboxTriageToolAction;
  readonly messageId?: MailboxMessageId | undefined;
  readonly compactSummary?: string | undefined;
  readonly steer?: boolean | undefined;
  readonly trimmedSummary?: string | undefined;
  readonly quotedSpans?: ReadonlyArray<string> | undefined;
  readonly escalationReason?: string | undefined;
  readonly questions?: ReadonlyArray<string> | undefined;
  readonly targetThreadId?: ThreadId | undefined;
  readonly redirectReason?: string | undefined;
  readonly clarification?: string | undefined;
  readonly unclearInstructionRef?: string | undefined;
  readonly reason?: string | undefined;
  readonly replyToSender?: string | undefined;
  readonly environmentId?: EnvironmentId | undefined;
  readonly busyForkStrategy?: BusyForkStrategy | undefined;
  readonly busyForkPolicy?: Partial<BusyForkPolicy> | undefined;
}

interface ActiveTriageSession {
  readonly forkThreadId: ThreadId;
  readonly messageId: MailboxMessageId;
  readonly mailbox: AgentMailbox;
  readonly ownerThreadId: ThreadId;
  readonly ownerTitle: string;
  readonly fromThreadId: ThreadId | null;
  readonly externalSource: string | null;
  readonly fromLabel: string;
  readonly subject: string | null;
  readonly rawBody: string;
  readonly attemptedSteer: boolean;
  readonly isReAudit: boolean;
  readonly environmentId: EnvironmentId | null;
  readonly busyForkStrategy?: BusyForkStrategy | undefined;
  readonly busyForkPolicy?: Partial<BusyForkPolicy> | undefined;
  readonly actionsById: Map<string, PostboxTriageActionSummary>;
  livePreview: PostboxLivePreview | null;
  lastPreviewPublishMs: number;
  summarySubmitted: string | null;
  decisionResult: MailboxTriageActionResult | null;
  selfClarified: boolean;
}

function compactPreviewSnippet(text: string, maxChars = 160): string {
  const cleaned = text.replace(/\s+/gu, " ").trim();
  if (cleaned.length <= maxChars) return cleaned;
  return `${cleaned.slice(0, maxChars - 1).trimEnd()}…`;
}

function turnItemStatusToActionStatus(
  status: OrchestrationV2TurnItem["status"],
): "running" | "completed" | "failed" {
  if (status === "failed") return "failed";
  if (status === "completed") return "completed";
  return "running";
}

function summarizeTurnItemForPostbox(item: OrchestrationV2TurnItem): {
  readonly action?: PostboxTriageActionSummary;
  readonly previewSummary?: string;
  readonly activeToolLabel?: string | null;
} {
  const status = turnItemStatusToActionStatus(item.status);
  switch (item.type) {
    case "command_execution": {
      const label = compactPreviewSnippet(item.description || item.input || "Run command", 84);
      return {
        action: {
          kind: "command",
          label,
          detail: item.input ? compactPreviewSnippet(item.input, 160) : null,
          status,
        },
        previewSummary: `Running command: ${label}`,
        activeToolLabel: status === "running" ? label : null,
      };
    }
    case "file_search": {
      const label = item.pattern
        ? `Search files: ${compactPreviewSnippet(item.pattern, 64)}`
        : "Search files";
      return {
        action: { kind: "file_read", label, status },
        previewSummary: label,
        activeToolLabel: status === "running" ? label : null,
      };
    }
    case "web_search": {
      const query = item.patterns?.[0];
      const label = query ? `Web search: ${compactPreviewSnippet(query, 64)}` : "Web search";
      return {
        action: { kind: "web_search", label, status },
        previewSummary: label,
        activeToolLabel: status === "running" ? label : null,
      };
    }
    case "dynamic_tool": {
      const rawName = item.toolName ?? item.title ?? "Tool call";
      const label = compactPreviewSnippet(rawName, 84);
      return {
        action: { kind: "tool", label, status },
        previewSummary: `Calling ${label}`,
        activeToolLabel: status === "running" ? label : null,
      };
    }
    case "assistant_message": {
      const snippet = compactPreviewSnippet(item.text, 160);
      return snippet.length > 0 ? { previewSummary: snippet, activeToolLabel: null } : {};
    }
    case "reasoning": {
      const snippet = compactPreviewSnippet(item.text, 160);
      return snippet.length > 0 ? { previewSummary: snippet, activeToolLabel: null } : {};
    }
    default:
      return {};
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
  readonly setupMailbox: (
    input: MailboxSetupInput,
    options?: { readonly environmentId?: EnvironmentId | undefined },
  ) => Effect.Effect<MailboxSetupResult, AgentCityError>;
  readonly getMailboxStatus: (input: {
    readonly ownerThreadId?: ThreadId | undefined;
    readonly postboxId?: PostboxId | undefined;
  }) => Effect.Effect<MailboxStatusResult, AgentCityError>;
  readonly instructMailbox: (
    input: MailboxInstructInput,
    options?: { readonly environmentId?: EnvironmentId | undefined },
  ) => Effect.Effect<MailboxInstructResult, AgentCityError>;
  readonly enqueueMailboxInstruction: (
    input: {
      readonly ownerThreadId: ThreadId;
      readonly postboxId?: PostboxId | undefined;
      readonly instructions: string;
      readonly requestId?: string | undefined;
    },
    options?: { readonly environmentId?: EnvironmentId | undefined },
  ) => Effect.Effect<
    {
      readonly postboxId: PostboxId;
      readonly baseThreadId: ThreadId;
      readonly ownerThreadId: ThreadId;
      readonly replayed: boolean;
    },
    AgentCityError
  >;
  readonly enqueueMailboxMessage: (
    input: {
      readonly messageId?: MailboxMessageId | undefined;
      readonly toThreadId: ThreadId;
      readonly fromThreadId?: ThreadId | null | undefined;
      readonly externalSource?: string | null | undefined;
      readonly postboxId?: PostboxId | undefined;
      readonly cityId?: AgentCityId | null | undefined;
      readonly subject?: string | null | undefined;
      readonly body: string;
      readonly attemptedSteer?: boolean | undefined;
      readonly busyForkStrategy?: BusyForkStrategy | undefined;
      readonly busyForkPolicy?: Partial<BusyForkPolicy> | undefined;
    },
    options?: { readonly environmentId?: EnvironmentId | undefined },
  ) => Effect.Effect<
    {
      readonly messageId: MailboxMessageId;
      readonly postboxId: PostboxId;
      readonly ownerThreadId: ThreadId;
      readonly replayed: boolean;
    },
    AgentCityError
  >;
  readonly sendThroughPostbox: (
    input: MailboxSendInput,
    options?: { readonly environmentId?: EnvironmentId | undefined },
  ) => Effect.Effect<MailboxSendResult, AgentCityError>;
  readonly executeMailboxTriageAction: (
    input: ExecuteMailboxTriageInput,
  ) => Effect.Effect<MailboxTriageActionResult, AgentCityError>;
  readonly readMailboxMessage: (
    messageId: MailboxMessageId,
    options?: { readonly environmentId?: EnvironmentId | undefined },
  ) => Effect.Effect<MailboxMessage | null, AgentCityError>;
  readonly listMailboxMessages: (
    input: MailboxListInput,
    options?: { readonly environmentId?: EnvironmentId | undefined },
  ) => Effect.Effect<ReadonlyArray<MailboxMessage>, AgentCityError>;
  readonly browseMailboxMessages: (
    input: MailboxListInput,
    options?: { readonly environmentId?: EnvironmentId | undefined },
  ) => Effect.Effect<ReadonlyArray<MailboxSummaryEntry>, AgentCityError>;
  readonly searchMailboxMessages: (
    input: MailboxSearchInput,
    options?: { readonly environmentId?: EnvironmentId | undefined },
  ) => Effect.Effect<MailboxSearchResult, AgentCityError>;
  readonly getActiveTriageSession: (forkThreadId: ThreadId) => Effect.Effect<
    | {
        readonly forkThreadId: ThreadId;
        readonly messageId: MailboxMessageId;
        readonly ownerThreadId: ThreadId;
      }
    | undefined
  >;
  readonly routeUserMessage: (
    input: AgentCityRouteMessageInput,
  ) => Effect.Effect<AgentCityRouteDecision, AgentCityError>;
  readonly getPostboxState: (
    input: PostboxGetStateInput,
  ) => Effect.Effect<PostboxThreadState, AgentCityError>;
  readonly subscribePostboxState: (
    input: PostboxSubscribeStateInput,
  ) => Stream.Stream<PostboxThreadState, AgentCityError>;
  readonly listPostboxBaseThreadMap: () => Effect.Effect<
    ReadonlyMap<ThreadId, ThreadId>,
    AgentCityError
  >;
  readonly observeTriageTurnItem: (
    threadId: ThreadId,
    item: OrchestrationV2TurnItem,
  ) => Effect.Effect<void>;
}

export class AgentCityService extends Context.Service<AgentCityService, AgentCityServiceShape>()(
  "t3/agentCity/AgentCityService",
) {}

const make = Effect.gen(function* () {
  const scope = yield* Effect.scope;
  const store = yield* AgentCityStore.AgentCityStore;
  const compact = yield* ThreadCompactService.ThreadCompactService;
  const launches = yield* ThreadLaunch.ThreadLaunchService;
  const threads = yield* ThreadManagement.ThreadManagementService;
  const projects = yield* ProjectService.ProjectService;
  const providers = yield* ProviderRegistry.ProviderRegistry;
  const settings = yield* ServerSettings.ServerSettingsService;
  const random = yield* SecureRandom.SecureRandom;
  const pinStore = yield* CliproxyAccountPinStore;
  const cachePreservingFork = yield* Effect.serviceOption(
    SideChatCacheForkService.SideChatCacheForkService,
  );
  const inboxConfigOverride = yield* MailboxInboxConfigOverride;
  const serverEnvironmentOpt = yield* Effect.serviceOption(ServerEnvironment.ServerEnvironment);
  const orchestratorOpt = yield* Effect.serviceOption(Orchestrator.OrchestratorV2);

  const inboxBroker = makeMailboxInboxBroker(scope, inboxConfigOverride);
  const baseThreadLock = yield* KeyedLock.make<ThreadId>();
  const messageEnqueueLock = yield* KeyedLock.make<MailboxMessageId>();
  const instructionRequests = new Map<
    string,
    { readonly postboxId: PostboxId; readonly instructions: string }
  >();
  const activeTriageSessionsByFork = new Map<ThreadId, ActiveTriageSession>();
  const activeTriageSessionsByMessage = new Map<MailboxMessageId, ActiveTriageSession>();
  const postboxStatePubSub = yield* PubSub.unbounded<ThreadId>();

  const notifyPostboxOwner = (ownerThreadId: ThreadId) =>
    PubSub.publish(postboxStatePubSub, ownerThreadId).pipe(Effect.asVoid);

  const newUuid = randomUuidV4.pipe(Effect.provideService(SecureRandom.SecureRandom, random));
  const nowIsoEffect = DateTime.now.pipe(
    Effect.map((utc) => IsoDateTime.make(DateTime.formatIso(utc))),
  );

  const observeTriageTurnItem: AgentCityServiceShape["observeTriageTurnItem"] = Effect.fnUntraced(
    // Per-turn-item live preview hook; hot path on every streaming delta.
    function* (threadId, item) {
      const session = activeTriageSessionsByFork.get(threadId);
      if (session === undefined) return;
      const summarized = summarizeTurnItemForPostbox(item);
      let changed = false;
      if (summarized.action !== undefined) {
        const prev = session.actionsById.get(item.id);
        if (
          prev === undefined ||
          prev.status !== summarized.action.status ||
          prev.label !== summarized.action.label
        ) {
          session.actionsById.set(item.id, summarized.action);
          changed = true;
        }
      }
      const nowUtc = yield* DateTime.now;
      const nowMs = DateTime.toEpochMillis(nowUtc);
      const nowIso = IsoDateTime.make(DateTime.formatIso(nowUtc));
      if (summarized.previewSummary !== undefined) {
        const nextPreview: PostboxLivePreview = {
          summary: summarized.previewSummary,
          ...(summarized.activeToolLabel === undefined
            ? {}
            : { activeToolLabel: summarized.activeToolLabel }),
          updatedAt: nowIso,
        };
        if (
          session.livePreview === null ||
          session.livePreview.summary !== nextPreview.summary ||
          session.livePreview.activeToolLabel !== nextPreview.activeToolLabel
        ) {
          session.livePreview = nextPreview;
          changed = true;
        }
      }
      if (changed && nowMs - session.lastPreviewPublishMs >= 120) {
        session.lastPreviewPublishMs = nowMs;
        yield* notifyPostboxOwner(session.ownerThreadId);
      }
    },
  );

  if (Option.isSome(orchestratorOpt)) {
    const orchestrator = orchestratorOpt.value;
    yield* forkParked(
      Stream.runForEach(
        orchestrator.streamReactorEvents("withTurnItems"),
        (event: OrchestrationV2DomainEvent) =>
          event.type === "turn-item.updated" && activeTriageSessionsByFork.has(event.threadId)
            ? observeTriageTurnItem(event.threadId, event.payload).pipe(Effect.ignore)
            : Effect.void,
      ).pipe(Effect.ignore),
    ).pipe(Effect.provideService(Scope.Scope, scope));
  }

  const collectForkActions = Effect.fn("AgentCityService.collectForkActions")(function* (input: {
    readonly forkThreadId: ThreadId | null;
    readonly session: ActiveTriageSession | undefined;
    readonly decisionLabel: string;
    readonly decisionDetail?: string | null | undefined;
    readonly replySent?: boolean | undefined;
  }): Effect.fn.Return<ReadonlyArray<PostboxTriageActionSummary>> {
    const actionsByKey = new Map<string, PostboxTriageActionSummary>();
    if (input.session !== undefined) {
      for (const [id, action] of input.session.actionsById.entries()) {
        actionsByKey.set(id, action);
      }
    }
    const records =
      input.forkThreadId === null
        ? undefined
        : yield* threads
            .getThreadRecords(input.forkThreadId, ["turnItems"])
            .pipe(Effect.orElseSucceed(() => undefined));
    for (const item of records?.turnItems ?? []) {
      const summarized = summarizeTurnItemForPostbox(item);
      if (summarized.action !== undefined) {
        actionsByKey.set(item.id, {
          ...summarized.action,
          status: summarized.action.status === "failed" ? "failed" : "completed",
        });
      }
    }
    const actions = Array.from(actionsByKey.values());
    if (input.replySent) {
      actions.push({
        kind: "reply",
        label: "Replied to sender",
        status: "completed",
      });
    }
    actions.push({
      kind: "decision",
      label: input.decisionLabel,
      ...(input.decisionDetail ? { detail: compactPreviewSnippet(input.decisionDetail, 180) } : {}),
      status: "completed",
    });
    return actions;
  });

  const buildPostboxDeliveryContext = (input: {
    readonly messageId: MailboxMessageId;
    readonly postboxId: PostboxId;
    readonly deliveryMode: PostboxMessageDeliveryMode;
    readonly fromThreadId: ThreadId | null;
    readonly fromLabel: string;
    readonly triageForkThreadId: ThreadId | null;
    readonly escalationThreadId?: ThreadId | null | undefined;
    readonly subject: string | null;
    readonly displayBody: string;
    readonly quotedSpans?: ReadonlyArray<string> | undefined;
    readonly compactSummary: string | null;
  }): OrchestrationMessageContext => ({
    version: 1,
    postbox: {
      messageId: input.messageId,
      postboxId: input.postboxId,
      deliveryMode: input.deliveryMode,
      senderThreadId: input.fromThreadId,
      senderLabel: TrimmedNonEmptyString.make(input.fromLabel.trim() || "Agent"),
      triageForkThreadId: input.triageForkThreadId,
      ...(input.escalationThreadId === undefined
        ? {}
        : { escalationThreadId: input.escalationThreadId }),
      ...(input.subject === null ? {} : { subject: input.subject }),
      displayBody: input.displayBody,
      ...(input.quotedSpans !== undefined && input.quotedSpans.length > 0
        ? { quotedSpans: [...input.quotedSpans] }
        : {}),
      ...(input.compactSummary === null ? {} : { compactSummary: input.compactSummary }),
    },
    records: [],
  });

  const maybeSendReplyToSender = Effect.fn("AgentCityService.maybeSendReplyToSender")(
    function* (input: {
      readonly replyToSender?: string | undefined;
      readonly fromThreadId: ThreadId | null;
      readonly ownerThreadId: ThreadId;
      readonly messageId: MailboxMessageId;
    }): Effect.fn.Return<string | null> {
      const trimmed = input.replyToSender?.trim() ?? "";
      if (trimmed.length === 0) return null;
      if (input.fromThreadId !== null) {
        const senderShell = yield* threads
          .getThreadShell(input.fromThreadId)
          .pipe(Effect.orElseSucceed(() => null));
        if (senderShell !== null && senderShell.deletedAt === null) {
          const uid = yield* newUuid;
          yield* threads
            .sendToThread({
              projectId: senderShell.projectId,
              commandId: CommandId.make(`postbox:reply:${input.messageId}:${uid}`),
              threadId: input.fromThreadId,
              messageId: MessageId.make(`postbox:reply-msg:${input.messageId}:${uid}`),
              text: trimmed,
              attachments: [],
              mode: "queue",
              senderThreadId: input.ownerThreadId,
              createdBy: "agent",
              creationSource: "mcp",
            })
            .pipe(Effect.ignore);
        }
      }
      return trimmed;
    },
  );

  const resolveEnvironmentId = Effect.fn("AgentCityService.resolveEnvironmentId")(function* (
    explicit?: EnvironmentId | null,
  ) {
    if (explicit !== undefined && explicit !== null) return explicit;
    if (Option.isNone(serverEnvironmentOpt)) return null;
    return yield* serverEnvironmentOpt.value.getEnvironmentId.pipe(
      Effect.orElseSucceed(() => null),
    );
  });

  const buildClickableThreadLink = Effect.fn("AgentCityService.buildClickableThreadLink")(
    function* (threadId: ThreadId, title: string, explicitEnvironmentId?: EnvironmentId | null) {
      const environmentId = yield* resolveEnvironmentId(explicitEnvironmentId);
      return formatThreadLink({ environmentId, threadId }, title);
    },
  );

  const attachTriageForkLinks = Effect.fn("AgentCityService.attachTriageForkLinks")(function* <
    T extends {
      readonly id: MailboxMessageId;
      readonly triageForkThreadId?: ThreadId | null | undefined;
    },
  >(entries: ReadonlyArray<T>, explicitEnvironmentId?: EnvironmentId | null) {
    const forkIds = Array.from(
      new Set(
        entries.flatMap((entry) =>
          entry.triageForkThreadId !== undefined && entry.triageForkThreadId !== null
            ? [entry.triageForkThreadId]
            : [],
        ),
      ),
    );
    if (forkIds.length === 0) {
      return entries.map((entry) => ({ ...entry }));
    }
    const environmentId = yield* resolveEnvironmentId(explicitEnvironmentId);
    const titlesById = new Map<ThreadId, string>();
    if (typeof threads.getThreadTitles === "function") {
      const titles = yield* threads
        .getThreadTitles(forkIds)
        .pipe(Effect.orElseSucceed(() => ({}) as Record<ThreadId, string>));
      for (const forkId of forkIds) {
        const title = titles[forkId];
        if (title !== undefined) titlesById.set(forkId, title);
      }
    }
    for (const forkId of forkIds) {
      if (titlesById.has(forkId)) continue;
      const shell = yield* threads.getThreadShell(forkId).pipe(Effect.orElseSucceed(() => null));
      if (shell !== null) titlesById.set(forkId, shell.title);
    }
    return entries.map((entry) => {
      const forkId = entry.triageForkThreadId ?? null;
      if (forkId === null) return { ...entry };
      const title = titlesById.get(forkId) ?? `[Postbox Triage] ${entry.id.slice(0, 8)}`;
      return {
        ...entry,
        triageForkLink: formatThreadLink({ environmentId, threadId: forkId }, title),
      };
    });
  });

  const switchThreadModelSelection = Effect.fn("AgentCityService.switchThreadModelSelection")(
    function* (
      threadId: ThreadId,
      currentProviderInstanceId: ProviderInstanceId,
      modelSelection: ModelSelection,
    ) {
      const commandId = CommandId.make(`mailbox:model-switch:${yield* newUuid}`);
      const type = modelSelectionCommandType(currentProviderInstanceId, modelSelection);
      yield* threads
        .dispatch({
          type,
          commandId,
          threadId,
          modelSelection,
        })
        .pipe(Effect.mapError(mapError("internal", "Could not switch mailbox model/harness")));
    },
  );

  const ensurePlanInteractionMode = Effect.fn("AgentCityService.ensurePlanInteractionMode")(
    function* (threadId: ThreadId, currentMode: OrchestrationV2ThreadShell["interactionMode"]) {
      if (currentMode === "plan") return;
      yield* threads
        .dispatch({
          type: "thread.interaction-mode.set",
          commandId: CommandId.make(`mailbox:plan-mode:${yield* newUuid}`),
          threadId,
          interactionMode: "plan",
        })
        .pipe(Effect.ignore);
    },
  );

  const buildMailboxCandidates = (input: {
    readonly mailbox: AgentMailbox;
    readonly baseShell: OrchestrationV2ThreadShell;
    readonly settingsValue: unknown;
  }): ReadonlyArray<ModelSelection> => {
    const liveSelection = input.baseShell.modelSelection;
    const storedFallbacks = input.mailbox.fallbackChain.map(fallbackEntryToModelSelection);
    const settingsByHarness = readMailboxHarnessConfigsFromSettings(input.settingsValue);
    const harnessFallbacks =
      input.mailbox.harness !== null
        ? (settingsByHarness[input.mailbox.harness]?.fallbacks ?? []).map(
            fallbackEntryToModelSelection,
          )
        : [];
    return [liveSelection, input.mailbox.modelSelection, ...storedFallbacks, ...harnessFallbacks];
  };

  const ensureAvailableMailboxModel = Effect.fn("AgentCityService.ensureAvailableMailboxModel")(
    function* (input: {
      readonly mailbox: AgentMailbox;
      readonly baseShell: OrchestrationV2ThreadShell;
      readonly excludedKeys: ReadonlySet<string>;
    }) {
      const currentSettings = yield* settings.getSettings.pipe(
        Effect.mapError(mapError("internal", "Could not read server settings")),
      );
      const providerList = yield* providers.getProviders;
      const nowMs = DateTime.toEpochMillis(yield* DateTime.now);
      const candidates = buildMailboxCandidates({
        mailbox: input.mailbox,
        baseShell: input.baseShell,
        settingsValue: currentSettings,
      });

      const selected = selectAvailableMailboxModel({
        candidates,
        providers: providerList,
        nowMs,
        settings: currentSettings,
        projectId: input.baseShell.projectId,
        excludedKeys: input.excludedKeys,
      });

      if (selected === null) {
        return yield* new AgentCityError({
          code: "quota_exhausted",
          message: `All configured models and fallbacks for mailbox ${input.mailbox.postboxId} are currently quota-exhausted or unavailable.`,
        });
      }

      const liveKey = mailboxModelSelectionKey(input.baseShell.modelSelection);
      const selectedKey = mailboxModelSelectionKey(selected.selection);
      let updatedMailbox = input.mailbox;
      let switched = false;

      if (liveKey !== selectedKey) {
        yield* switchThreadModelSelection(
          input.mailbox.baseThreadId,
          input.baseShell.providerInstanceId,
          selected.selection,
        );
        switched = true;
      }

      if (
        switched ||
        mailboxModelSelectionKey(input.mailbox.modelSelection) !== selectedKey ||
        input.mailbox.activeFallbackIndex !== selected.candidateIndex
      ) {
        const now = yield* nowIsoEffect;
        updatedMailbox = yield* store.updateMailboxModelState({
          postboxId: input.mailbox.postboxId,
          modelSelection: selected.selection,
          activeFallbackIndex: selected.candidateIndex,
          now,
        });
      }

      return {
        mailbox: updatedMailbox,
        activeSelection: selected.selection,
        switched,
      };
    },
  );

  const checkRunUsageLimitFailure = Effect.fn("AgentCityService.checkRunUsageLimitFailure")(
    function* (
      threadId: ThreadId,
      run: { readonly id: RunId; readonly status: string; readonly rootNodeId?: unknown },
    ) {
      if (run.status !== "failed") return false;
      const [shell, records] = yield* Effect.all([
        threads.getThreadShell(threadId).pipe(Effect.orElseSucceed(() => null)),
        threads
          .getThreadRecords(threadId, ["turnItems"], {
            turnItemRunId: run.id,
            turnItemTypes: ["error"],
          })
          .pipe(Effect.orElseSucceed(() => undefined)),
      ]);
      return isUsageLimitRunFailure({
        run: run as never,
        turnItems: records?.turnItems,
        shell,
      });
    },
  );

  /**
   * Sends a message directly to the unforked base Postbox thread and waits for completion,
   * automatically switching to the next available fallback model/harness if quota is hit.
   * Caller must hold `baseThreadLock` for `mailbox.baseThreadId`.
   */
  const runBasePostboxTurnWithFallback = Effect.fn(
    "AgentCityService.runBasePostboxTurnWithFallback",
  )(function* (input: {
    readonly mailbox: AgentMailbox;
    readonly text: string;
    readonly timeoutMs?: number | undefined;
  }): Effect.fn.Return<
    {
      readonly mailbox: AgentMailbox;
      readonly runId: RunId;
      readonly switchedModel: ModelSelection | null;
    },
    AgentCityError
  > {
    const excludedKeys = new Set<string>();
    let currentMailbox = input.mailbox;
    let switchedModel: ModelSelection | null = null;

    while (true) {
      const baseShell = yield* threads
        .getThreadShell(currentMailbox.baseThreadId)
        .pipe(Effect.mapError(mapError("not_found", "Could not read postbox base thread")));
      if (baseShell === null || baseShell.deletedAt !== null) {
        return yield* new AgentCityError({
          code: "not_found",
          message: `Postbox base thread ${currentMailbox.baseThreadId} was not found.`,
        });
      }

      const modelReady = yield* ensureAvailableMailboxModel({
        mailbox: currentMailbox,
        baseShell,
        excludedKeys,
      });
      currentMailbox = modelReady.mailbox;
      if (modelReady.switched) {
        switchedModel = modelReady.activeSelection;
      }

      const activeKey = mailboxModelSelectionKey(modelReady.activeSelection);
      const sendExit = yield* Effect.exit(
        Effect.gen(function* () {
          const sent = yield* threads.sendToThread({
            projectId: baseShell.projectId,
            commandId: CommandId.make(`mailbox:base:${yield* newUuid}`),
            threadId: currentMailbox.baseThreadId,
            messageId: MessageId.make(`mailbox:base-msg:${yield* newUuid}`),
            text: input.text,
            attachments: [],
            mode: "queue",
            createdBy: "system",
            creationSource: "server",
          });
          const waited = yield* threads.waitForThread({
            projectId: baseShell.projectId,
            threadId: currentMailbox.baseThreadId,
            runId: sent.run.id,
            timeoutMs: input.timeoutMs ?? POSTBOX_TURN_WAIT_TIMEOUT_MS,
          });
          return waited.run ?? sent.run;
        }),
      );

      if (sendExit._tag === "Failure") {
        const message = String(sendExit.cause);
        if (isUsageLimitErrorMessage(message)) {
          excludedKeys.add(activeKey);
          continue;
        }
        return yield* new AgentCityError({
          code: "internal",
          message: `Postbox base turn failed: ${message}`,
        });
      }

      const finalRun = sendExit.value;
      if (finalRun.status === "failed") {
        const isQuota = yield* checkRunUsageLimitFailure(currentMailbox.baseThreadId, finalRun);
        if (isQuota) {
          excludedKeys.add(activeKey);
          continue;
        }
        return yield* new AgentCityError({
          code: "internal",
          message: `Postbox base turn ${finalRun.id} failed.`,
        });
      }

      const now = yield* nowIsoEffect;
      currentMailbox = yield* store.updateMailboxBaseForkRun({
        postboxId: currentMailbox.postboxId,
        baseForkRunId: finalRun.id,
        now,
      });

      return {
        mailbox: currentMailbox,
        runId: finalRun.id,
        switchedModel,
      };
    }
  });

  /**
   * Delivers a triaged (or redirected/bypassed) message to a recipient thread.
   * Respects active async inbox receivers and the 1-minute steer fallback for urgent messages.
   */
  const deliverToRecipient = Effect.fn("AgentCityService.deliverToRecipient")(function* (input: {
    readonly messageId: MailboxMessageId;
    readonly postboxId: PostboxId;
    readonly targetThreadId: ThreadId;
    readonly targetProjectId: ProjectId;
    readonly fromThreadId: ThreadId | null;
    readonly externalSource: string | null;
    readonly fromLabel: string;
    readonly subject: string | null;
    readonly compactSummary: string | null;
    readonly deliveredText: string;
    readonly context?: OrchestrationMessageContext | undefined;
    readonly triageAction: MailboxTriageAction;
    readonly steer: boolean;
    readonly isRedirect?: boolean | undefined;
  }): Effect.fn.Return<
    {
      readonly delivered: boolean;
      readonly deliveryMethod: MailboxDeliveryMethod;
      readonly deliveredAt: IsoDateTime;
      readonly deliveredRunId: RunId | null;
      readonly deliveredMessageId: MessageId | null;
    },
    AgentCityError
  > {
    const deliveryId = MailboxDeliveryId.make(`mbx-del:${yield* newUuid}`);
    const outcome = yield* inboxBroker.enqueueOrClassify({
      deliveryId,
      messageId: input.messageId,
      postboxId: input.postboxId,
      fromThreadId: input.fromThreadId,
      externalSource: input.externalSource,
      fromLabel: input.fromLabel,
      toThreadId: input.targetThreadId,
      subject: input.subject,
      compactSummary: input.compactSummary,
      deliveredText: input.deliveredText,
      triageAction: input.triageAction,
      urgent: input.steer,
      onSteerFallback: Effect.fn("AgentCityService.onSteerFallback")(
        function* (delivery) {
          const fallbackUid = yield* newUuid;
          const sent = yield* threads.sendToThread({
            projectId: input.targetProjectId,
            commandId: CommandId.make(
              `postbox:steer-fallback:${delivery.messageId}:${fallbackUid}`,
            ),
            threadId: input.targetThreadId,
            messageId: MessageId.make(
              `postbox:steer-fallback-msg:${delivery.messageId}:${fallbackUid}`,
            ),
            text: delivery.deliveredText,
            ...(input.context === undefined ? {} : { context: input.context }),
            attachments: [],
            mode: "steer",
            ...(input.fromThreadId === null ? {} : { senderThreadId: input.fromThreadId }),
            createdBy: "agent",
            creationSource: "mcp",
          });
          const fallbackNow = yield* nowIsoEffect;
          yield* store.updateMailboxDelivery({
            id: delivery.messageId,
            deliveredAt: fallbackNow,
            deliveredRunId: sent.run.id,
            deliveryMethod: "steer_fallback",
            steered: true,
            updatedAt: fallbackNow,
          });
          yield* notifyPostboxOwner(input.targetThreadId);
        },
        Effect.catchCause((cause) =>
          Effect.logWarning("Postbox 1-minute steer fallback dispatch failed", {
            messageId: input.messageId,
            targetThreadId: input.targetThreadId,
            cause,
          }),
        ),
      ),
    });

    const now = yield* nowIsoEffect;
    if (outcome.mode === "async_inbox") {
      return {
        delivered: true,
        deliveryMethod: input.isRedirect ? "redirected" : "async_inbox",
        deliveredAt: now,
        deliveredRunId: null,
        deliveredMessageId: null,
      };
    }

    const sendMode = outcome.mode === "requires_direct_steer" ? "steer" : "queue";
    const sendUid = yield* newUuid;
    const deliveredMessageId = MessageId.make(`postbox:msg:${input.messageId}:${sendUid}`);
    const sent = yield* threads
      .sendToThread({
        projectId: input.targetProjectId,
        commandId: CommandId.make(`postbox:deliver:${input.messageId}:${sendUid}`),
        threadId: input.targetThreadId,
        messageId: deliveredMessageId,
        text: input.deliveredText,
        ...(input.context === undefined ? {} : { context: input.context }),
        attachments: [],
        mode: sendMode,
        ...(input.fromThreadId === null ? {} : { senderThreadId: input.fromThreadId }),
        createdBy: "agent",
        creationSource: "mcp",
      })
      .pipe(Effect.mapError(mapError("internal", "Could not deliver postbox message")));

    return {
      delivered: true,
      deliveryMethod: input.isRedirect
        ? "redirected"
        : outcome.mode === "requires_direct_steer"
          ? "direct_steer"
          : "chat_queue",
      deliveredAt: yield* nowIsoEffect,
      deliveredRunId: sent.run.id,
      deliveredMessageId,
    };
  });

  const requireValidCompactSummary = Effect.fn("AgentCityService.requireValidCompactSummary")(
    function* (input: {
      readonly session: ActiveTriageSession | undefined;
      readonly message: MailboxMessage;
      readonly inlineCompactSummary?: string | undefined;
    }) {
      if (input.inlineCompactSummary !== undefined) {
        const validation = validateCompactMailboxSummary(input.inlineCompactSummary);
        if (!validation.valid) {
          return yield* new AgentCityError({
            code: "summary_invalid",
            message: formatCompactSummaryValidationError(validation),
          });
        }
        const now = yield* nowIsoEffect;
        yield* store.updateMailboxCompactSummary({
          id: input.message.id,
          compactSummary: validation.normalized,
          now,
        });
        if (input.session !== undefined) {
          input.session.summarySubmitted = validation.normalized;
        }
        return validation.normalized;
      }

      const existing = input.session?.summarySubmitted ?? input.message.compactSummary ?? null;
      if (existing !== null && existing.trim().length > 0) {
        return existing;
      }

      return yield* new AgentCityError({
        code: "summary_invalid",
        message:
          'A valid compact summary is mandatory before completing triage. Submit one via `t3_mailbox_triage` (`action: "submit_summary"` or inline `compactSummary`): max 3 sentences, max 30 words, NO numbers, NO stats, NO task-specific abbreviations.',
      });
    },
  );

  const executeMailboxTriageAction: AgentCityServiceShape["executeMailboxTriageAction"] = Effect.fn(
    "AgentCityService.executeMailboxTriageAction",
  )(function* (input) {
    const session =
      (input.callerThreadId !== undefined
        ? activeTriageSessionsByFork.get(input.callerThreadId)
        : undefined) ??
      (input.messageId !== undefined
        ? Array.from(activeTriageSessionsByFork.values()).find(
            (candidate) => candidate.messageId === input.messageId,
          )
        : undefined);

    // Self-clarification targets the unforked base postbox thread directly and updates the fork point.
    if (input.action === "self_clarify") {
      const clarification = input.clarification?.trim() ?? "";
      if (clarification.length === 0) {
        return yield* new AgentCityError({
          code: "invalid_request",
          message: 'Action "self_clarify" requires non-empty `clarification`.',
        });
      }

      let mailbox = session?.mailbox ?? null;
      if (mailbox === null) {
        const callerShell = yield* threads
          .getThreadShell(input.callerThreadId)
          .pipe(Effect.orElseSucceed(() => null));
        const parentId = callerShell?.lineage.parentThreadId ?? null;
        if (parentId !== null) {
          mailbox = yield* store.getMailboxByBaseThreadId(parentId);
        }
      }
      if (mailbox === null) {
        return yield* new AgentCityError({
          code: "invalid_request",
          message:
            "Only a forked postbox triage thread can send a self-clarification to its unforked base postbox thread.",
        });
      }

      const wrappedText = buildPostboxSelfClarificationText({
        clarification,
        unclearInstructionRef: input.unclearInstructionRef,
      });

      const baseTurn = yield* baseThreadLock.withLock(
        mailbox.baseThreadId,
        runBasePostboxTurnWithFallback({
          mailbox,
          text: wrappedText,
        }),
      );

      if (session !== undefined) {
        session.selfClarified = true;
      }

      return {
        action: "self_clarify",
        messageId: session?.messageId ?? input.messageId ?? null,
        compactSummary: session?.summarySubmitted ?? null,
        delivered: true,
        deliveryMethod: null,
        steered: null,
        targetThreadId: mailbox.baseThreadId,
        escalationThreadId: null,
        newBaseForkRunId: baseTurn.runId,
        deliveredRunId: baseTurn.runId,
      };
    }

    const messageId = input.messageId ?? session?.messageId;
    if (messageId === undefined) {
      return yield* new AgentCityError({
        code: "invalid_request",
        message:
          "This triage action requires `messageId` or an active forked postbox triage session.",
      });
    }

    const message = yield* store.getMailboxMessage(messageId);
    if (message === null) {
      return yield* new AgentCityError({
        code: "not_found",
        message: `Mailbox message ${messageId} was not found.`,
      });
    }

    if (input.action === "submit_summary") {
      const rawSummary = input.compactSummary ?? "";
      const validation = validateCompactMailboxSummary(rawSummary);
      if (!validation.valid) {
        return yield* new AgentCityError({
          code: "summary_invalid",
          message: formatCompactSummaryValidationError(validation),
        });
      }
      const now = yield* nowIsoEffect;
      yield* store.updateMailboxCompactSummary({
        id: message.id,
        compactSummary: validation.normalized,
        now,
      });
      if (session !== undefined && session.messageId === message.id) {
        session.summarySubmitted = validation.normalized;
      }
      return {
        action: "submit_summary",
        messageId: message.id,
        compactSummary: validation.normalized,
        delivered: false,
        deliveryMethod: null,
        steered: null,
        targetThreadId: null,
        escalationThreadId: null,
        deliveredRunId: null,
      };
    }

    // All remaining actions (forward, trim, escalate, redirect, withhold) require a validated compact summary.
    const compactSummary = yield* requireValidCompactSummary({
      session: session?.messageId === message.id ? session : undefined,
      message,
      inlineCompactSummary: input.compactSummary,
    });

    const ownerThreadId = session?.ownerThreadId ?? message.toThreadId;
    const ownerShell = yield* threads
      .getThreadShell(ownerThreadId)
      .pipe(Effect.mapError(mapError("not_found", "Could not read mailbox owner thread")));
    if (ownerShell === null || ownerShell.deletedAt !== null) {
      return yield* new AgentCityError({
        code: "not_found",
        message: `Owner thread ${ownerThreadId} was not found.`,
      });
    }

    const fromLabel =
      session?.fromLabel ??
      message.externalSource ??
      (message.fromThreadId !== null
        ? ((yield* threads
            .getThreadShell(message.fromThreadId)
            .pipe(Effect.orElseSucceed(() => null)))?.title ?? message.fromThreadId)
        : "external");
    const envId = input.environmentId ?? session?.environmentId ?? null;
    const fromLink =
      message.fromThreadId !== null
        ? yield* buildClickableThreadLink(message.fromThreadId, fromLabel, envId)
        : undefined;
    const forkThreadId =
      session?.forkThreadId ?? input.callerThreadId ?? message.triageForkThreadId ?? null;
    const incrementReAuditCount = session?.isReAudit === true;
    const now = yield* nowIsoEffect;

    if (input.action === "forward") {
      const steer = input.steer ?? false;
      const deliveredText = buildPostboxForwardText({
        messageId: message.id,
        fromLabel,
        ...(fromLink === undefined ? {} : { fromLink }),
        subject: message.subject,
        rawBody: message.rawBody,
      });
      const replyToSenderText = yield* maybeSendReplyToSender({
        replyToSender: input.replyToSender,
        fromThreadId: message.fromThreadId,
        ownerThreadId,
        messageId: message.id,
      });
      const postboxContext = buildPostboxDeliveryContext({
        messageId: message.id,
        postboxId: message.postboxId,
        deliveryMode: "passthrough",
        fromThreadId: message.fromThreadId,
        fromLabel,
        triageForkThreadId: forkThreadId,
        subject: message.subject,
        displayBody: message.rawBody,
        compactSummary,
      });
      const delivery = yield* deliverToRecipient({
        messageId: message.id,
        postboxId: message.postboxId,
        targetThreadId: ownerThreadId,
        targetProjectId: ownerShell.projectId,
        fromThreadId: message.fromThreadId,
        externalSource: message.externalSource ?? null,
        fromLabel,
        subject: message.subject,
        compactSummary,
        deliveredText,
        context: postboxContext,
        triageAction: "forward",
        steer,
      });
      const triageReason = input.reason?.trim() || "Forwarded unmodified by Postbox.";
      const actions = yield* collectForkActions({
        forkThreadId,
        session: session?.messageId === message.id ? session : undefined,
        decisionLabel: "Forwarded full message",
        decisionDetail: triageReason,
        replySent: replyToSenderText !== null,
      });
      yield* store.updateMailboxTriage({
        id: message.id,
        triageAction: "forward",
        triageSummary: compactSummary,
        triageReason,
        deliveredAt: delivery.deliveredAt,
        deliveredRunId: delivery.deliveredRunId,
        compactSummary,
        steered: steer,
        deliveredText,
        deliveryMethod: delivery.deliveryMethod,
        triageForkThreadId: forkThreadId,
        status: "delivered",
        deliveryMode: "passthrough",
        senderTitle: fromLabel,
        quotedSpans: [],
        actions,
        replyToSenderText,
        deliveredMessageId: delivery.deliveredMessageId,
        incrementReAuditCount,
        updatedAt: now,
      });
      const result: MailboxTriageActionResult = {
        action: "forward",
        messageId: message.id,
        compactSummary,
        delivered: delivery.delivered,
        deliveryMethod: delivery.deliveryMethod,
        steered: steer,
        targetThreadId: ownerThreadId,
        escalationThreadId: null,
        deliveredRunId: delivery.deliveredRunId,
      };
      if (session !== undefined && session.messageId === message.id) {
        session.decisionResult = result;
        session.livePreview = null;
      }
      yield* notifyPostboxOwner(ownerThreadId);
      return result;
    }

    if (input.action === "trim") {
      const trimmedSummary = input.trimmedSummary?.trim() ?? "";
      if (trimmedSummary.length === 0) {
        return yield* new AgentCityError({
          code: "invalid_request",
          message:
            'Action "trim" requires a non-empty `trimmedSummary`. If the message is already short, use action "forward" unmodified instead.',
        });
      }
      const steer = input.steer ?? false;
      const quotedSpans = (input.quotedSpans ?? [])
        .map((span) => span.trim())
        .filter((span) => span.length > 0);
      const deliveryMode: PostboxMessageDeliveryMode =
        quotedSpans.length > 0 ? "quoted" : "summary";
      const displayBody = buildPostboxTrimDisplayBody({
        trimmedSummary,
        quotedSpans,
      });
      const deliveredText = buildPostboxTrimText({
        messageId: message.id,
        fromLabel,
        ...(fromLink === undefined ? {} : { fromLink }),
        subject: message.subject,
        trimmedSummary,
        quotedSpans,
      });
      const replyToSenderText = yield* maybeSendReplyToSender({
        replyToSender: input.replyToSender,
        fromThreadId: message.fromThreadId,
        ownerThreadId,
        messageId: message.id,
      });
      const postboxContext = buildPostboxDeliveryContext({
        messageId: message.id,
        postboxId: message.postboxId,
        deliveryMode,
        fromThreadId: message.fromThreadId,
        fromLabel,
        triageForkThreadId: forkThreadId,
        subject: message.subject,
        displayBody,
        quotedSpans,
        compactSummary,
      });
      const delivery = yield* deliverToRecipient({
        messageId: message.id,
        postboxId: message.postboxId,
        targetThreadId: ownerThreadId,
        targetProjectId: ownerShell.projectId,
        fromThreadId: message.fromThreadId,
        externalSource: message.externalSource ?? null,
        fromLabel,
        subject: message.subject,
        compactSummary,
        deliveredText,
        context: postboxContext,
        triageAction: "trim",
        steer,
      });
      const triageReason =
        input.reason?.trim() || "Trimmed to essential summary and quotes by Postbox.";
      const actions = yield* collectForkActions({
        forkThreadId,
        session: session?.messageId === message.id ? session : undefined,
        decisionLabel:
          deliveryMode === "quoted" ? "Delivered quoted excerpts" : "Delivered summary",
        decisionDetail: triageReason,
        replySent: replyToSenderText !== null,
      });
      yield* store.updateMailboxTriage({
        id: message.id,
        triageAction: "trim",
        triageSummary: trimmedSummary,
        triageReason,
        deliveredAt: delivery.deliveredAt,
        deliveredRunId: delivery.deliveredRunId,
        compactSummary,
        steered: steer,
        deliveredText,
        deliveryMethod: delivery.deliveryMethod,
        triageForkThreadId: forkThreadId,
        status: "delivered",
        deliveryMode,
        senderTitle: fromLabel,
        quotedSpans,
        actions,
        replyToSenderText,
        deliveredMessageId: delivery.deliveredMessageId,
        incrementReAuditCount,
        updatedAt: now,
      });
      const result: MailboxTriageActionResult = {
        action: "trim",
        messageId: message.id,
        compactSummary,
        delivered: delivery.delivered,
        deliveryMethod: delivery.deliveryMethod,
        steered: steer,
        targetThreadId: ownerThreadId,
        escalationThreadId: null,
        deliveredRunId: delivery.deliveredRunId,
      };
      if (session !== undefined && session.messageId === message.id) {
        session.decisionResult = result;
        session.livePreview = null;
      }
      yield* notifyPostboxOwner(ownerThreadId);
      return result;
    }

    if (input.action === "escalate") {
      const escalationReason = input.escalationReason?.trim() || input.reason?.trim() || "";
      if (escalationReason.length === 0) {
        return yield* new AgentCityError({
          code: "invalid_request",
          message:
            'Action "escalate" requires `escalationReason` explaining why the Postbox genuinely cannot decide itself.',
        });
      }

      const ownerBusy = isThreadBusy(ownerShell);
      const escalationTitle = `[Postbox Escalation] ${message.id.slice(0, 8)}`;
      const candidateForkId = ThreadId.make(`postbox-escalation:${yield* newUuid}`);
      const escalationBaseThreadId =
        session?.mailbox.baseThreadId ??
        (yield* store
          .getMailboxByOwnerThreadId(ownerThreadId)
          .pipe(Effect.orElseSucceed(() => null)))?.baseThreadId ??
        null;
      const pinnedAccount = yield* pinStore
        .resolveBoundAccount(ownerThreadId)
        .pipe(Effect.orElseSucceed(() => undefined));
      if (pinnedAccount !== undefined) {
        pinStore.pinThreadAccount(candidateForkId, pinnedAccount);
      }

      let escalationThreadId = candidateForkId;
      let usedCachePreservingFork = false;

      const escalationBusyForkStrategy = input.busyForkStrategy ?? session?.busyForkStrategy;
      const escalationBusyForkPolicy = input.busyForkPolicy ?? session?.busyForkPolicy;
      if (ownerBusy && Option.isSome(cachePreservingFork)) {
        const busyForkPolicy: BusyForkPolicyPatch | undefined =
          escalationBusyForkPolicy === undefined
            ? undefined
            : {
                ...(escalationBusyForkPolicy.defaultStrategy === undefined
                  ? {}
                  : { defaultStrategy: escalationBusyForkPolicy.defaultStrategy }),
                ...(escalationBusyForkPolicy.maxNewTokensForDirectFork === undefined
                  ? {}
                  : {
                      maxNewTokensForDirectFork: escalationBusyForkPolicy.maxNewTokensForDirectFork,
                    }),
                ...(escalationBusyForkPolicy.maxActiveTurnAgeMsForDirectFork === undefined
                  ? {}
                  : {
                      maxActiveTurnAgeMsForDirectFork:
                        escalationBusyForkPolicy.maxActiveTurnAgeMsForDirectFork,
                    }),
              };
        const forkResult = yield* cachePreservingFork.value
          .forkPreservingCache({
            threadId: ownerThreadId,
            targetThreadId: candidateForkId,
            forkKind: "escalate",
            title: TrimmedNonEmptyString.make(escalationTitle),
            asSubagent: true,
            ...(escalationBaseThreadId === null
              ? {}
              : { attachParentThreadId: escalationBaseThreadId }),
            ...(escalationBusyForkStrategy === undefined
              ? {}
              : { busyForkStrategy: escalationBusyForkStrategy }),
            ...(busyForkPolicy === undefined || Object.keys(busyForkPolicy).length === 0
              ? {}
              : { busyForkPolicy }),
            createdBy: "system",
            creationSource: "server",
            fallbackOnYieldTimeout: true,
          })
          .pipe(
            Effect.tapError(() =>
              Effect.sync(() => {
                clearThreadAccountPin(pinStore, candidateForkId);
              }),
            ),
            Effect.mapError(
              (error) =>
                new AgentCityError({
                  code: "fork_failed",
                  message: `Could not fork busy thread ${ownerThreadId} for mailbox escalation: ${error.message}`,
                }),
            ),
          );
        escalationThreadId = forkResult.targetThreadId;
        usedCachePreservingFork =
          forkResult.strategy !== "antigravity_yield_timeout_fallback" &&
          forkResult.strategy !== "yield_timeout_fallback" &&
          forkResult.strategy !== "busy_portable_fallback";
        if (pinnedAccount !== undefined && escalationThreadId !== candidateForkId) {
          pinStore.clearPinnedAccount(candidateForkId);
          pinStore.pinThreadAccount(escalationThreadId, pinnedAccount);
        }
      } else {
        const dispatchFork = threads
          .dispatch({
            type: "thread.fork",
            commandId: CommandId.make(`postbox:escalate-fork:${yield* newUuid}`),
            sourceThreadId: ownerThreadId,
            targetThreadId: escalationThreadId,
            sourcePoint: { type: "latest_stable" },
            title: TrimmedNonEmptyString.make(escalationTitle),
            asSubagent: true,
            createdBy: "system",
            creationSource: "server",
          })
          .pipe(
            Effect.tapError(() =>
              Effect.sync(() => {
                clearThreadAccountPin(pinStore, candidateForkId);
              }),
            ),
            Effect.mapError(mapError("fork_failed", "Could not fork main thread for escalation")),
          );
        yield* escalationBaseThreadId === null
          ? dispatchFork
          : dispatchFork.pipe(
              Effect.provideService(ForkAttachParentOverride, escalationBaseThreadId),
            );
      }

      const ownerThreadLink = yield* buildClickableThreadLink(
        ownerThreadId,
        ownerShell.title,
        envId,
      );
      const escalationPrompt = buildPostboxEscalationPrompt({
        messageId: message.id,
        ownerThreadId,
        baseThreadId: escalationBaseThreadId,
        ownerThreadLink,
        ownerTitle: ownerShell.title,
        fromLabel,
        subject: message.subject,
        rawBody: message.rawBody,
        attemptedSteer: message.attemptedSteer === true,
        compactSummary,
        escalationReason,
        questions: input.questions,
      });

      const sent = yield* threads
        .sendToThread({
          projectId: ownerShell.projectId,
          commandId: CommandId.make(`postbox:escalate-send:${yield* newUuid}`),
          threadId: escalationThreadId,
          messageId: MessageId.make(`postbox:escalate-msg:${yield* newUuid}`),
          text: escalationPrompt,
          attachments: [],
          mode: "auto",
          createdBy: "system",
          creationSource: "server",
        })
        .pipe(Effect.mapError(mapError("internal", "Could not dispatch escalation prompt")));

      const replyToSenderText = yield* maybeSendReplyToSender({
        replyToSender: input.replyToSender,
        fromThreadId: message.fromThreadId,
        ownerThreadId,
        messageId: message.id,
      });
      const actions = yield* collectForkActions({
        forkThreadId,
        session: session?.messageId === message.id ? session : undefined,
        decisionLabel: "Escalated to owner fork",
        decisionDetail: escalationReason,
        replySent: replyToSenderText !== null,
      });

      yield* store.updateMailboxTriage({
        id: message.id,
        triageAction: "escalate",
        triageSummary: compactSummary,
        triageReason: escalationReason,
        deliveredAt: now,
        deliveredRunId: sent.run.id,
        compactSummary,
        steered: false,
        deliveredText: escalationPrompt,
        deliveryMethod: "escalated",
        escalatedThreadId: escalationThreadId,
        triageForkThreadId: forkThreadId,
        status: "escalated",
        deliveryMode: "escalated",
        senderTitle: fromLabel,
        quotedSpans: [],
        actions,
        replyToSenderText,
        incrementReAuditCount,
        updatedAt: now,
      });

      const result: MailboxTriageActionResult = {
        action: "escalate",
        messageId: message.id,
        compactSummary,
        delivered: true,
        deliveryMethod: "escalated",
        steered: false,
        targetThreadId: ownerThreadId,
        escalationThreadId,
        usedCachePreservingFork,
        deliveredRunId: sent.run.id,
      };
      if (session !== undefined && session.messageId === message.id) {
        session.decisionResult = result;
        session.livePreview = null;
      }
      yield* notifyPostboxOwner(ownerThreadId);
      return result;
    }

    if (input.action === "redirect") {
      if (input.targetThreadId === undefined) {
        return yield* new AgentCityError({
          code: "invalid_request",
          message: 'Action "redirect" requires `targetThreadId`.',
        });
      }
      if (input.targetThreadId === ownerThreadId) {
        return yield* new AgentCityError({
          code: "invalid_request",
          message:
            'Cannot redirect a message to its original recipient thread. Use action "forward" or "trim" instead.',
        });
      }
      const targetShell = yield* threads
        .getThreadShell(input.targetThreadId)
        .pipe(Effect.mapError(mapError("not_found", "Could not read redirect target thread")));
      if (targetShell === null || targetShell.deletedAt !== null) {
        return yield* new AgentCityError({
          code: "not_found",
          message: `Redirect target thread ${input.targetThreadId} was not found.`,
        });
      }

      const redirectReason =
        input.redirectReason?.trim() ||
        input.reason?.trim() ||
        "Target agent is better suited to handle this message.";
      const originalOwnerThreadLink = yield* buildClickableThreadLink(
        ownerThreadId,
        ownerShell.title,
        envId,
      );
      const redirectedText = buildPostboxRedirectText({
        messageId: message.id,
        originalOwnerThreadLink,
        fromLabel,
        ...(fromLink === undefined ? {} : { fromLink }),
        subject: message.subject,
        rawBody: message.rawBody,
        redirectReason,
      });
      const steer = input.steer ?? false;
      const replyToSenderText = yield* maybeSendReplyToSender({
        replyToSender: input.replyToSender,
        fromThreadId: message.fromThreadId,
        ownerThreadId,
        messageId: message.id,
      });
      const postboxContext = buildPostboxDeliveryContext({
        messageId: message.id,
        postboxId: message.postboxId,
        deliveryMode: "redirected",
        fromThreadId: message.fromThreadId,
        fromLabel,
        triageForkThreadId: forkThreadId,
        subject: message.subject,
        displayBody: message.rawBody,
        compactSummary,
      });
      const delivery = yield* deliverToRecipient({
        messageId: message.id,
        postboxId: message.postboxId,
        targetThreadId: input.targetThreadId,
        targetProjectId: targetShell.projectId,
        fromThreadId: message.fromThreadId,
        externalSource: message.externalSource ?? null,
        fromLabel,
        subject: message.subject,
        compactSummary,
        deliveredText: redirectedText,
        context: postboxContext,
        triageAction: "redirect",
        steer,
        isRedirect: true,
      });
      const actions = yield* collectForkActions({
        forkThreadId,
        session: session?.messageId === message.id ? session : undefined,
        decisionLabel: `Redirected to ${targetShell.title}`,
        decisionDetail: redirectReason,
        replySent: replyToSenderText !== null,
      });

      yield* store.updateMailboxTriage({
        id: message.id,
        triageAction: "redirect",
        triageSummary: compactSummary,
        triageReason: redirectReason,
        deliveredAt: delivery.deliveredAt,
        deliveredRunId: delivery.deliveredRunId,
        compactSummary,
        steered: steer,
        deliveredText: redirectedText,
        deliveryMethod: "redirected",
        redirectedToThreadId: input.targetThreadId,
        triageForkThreadId: forkThreadId,
        status: "delivered",
        deliveryMode: "redirected",
        senderTitle: fromLabel,
        quotedSpans: [],
        actions,
        replyToSenderText,
        deliveredMessageId: delivery.deliveredMessageId,
        incrementReAuditCount,
        updatedAt: now,
      });

      const result: MailboxTriageActionResult = {
        action: "redirect",
        messageId: message.id,
        compactSummary,
        delivered: delivery.delivered,
        deliveryMethod: "redirected",
        steered: steer,
        targetThreadId: input.targetThreadId,
        escalationThreadId: null,
        deliveredRunId: delivery.deliveredRunId,
      };
      if (session !== undefined && session.messageId === message.id) {
        session.decisionResult = result;
        session.livePreview = null;
      }
      yield* notifyPostboxOwner(ownerThreadId);
      return result;
    }

    // action === "withhold"
    const reason = input.reason?.trim() || "Archived in mailbox without disrupting the main agent.";
    const replyToSenderText = yield* maybeSendReplyToSender({
      replyToSender: input.replyToSender,
      fromThreadId: message.fromThreadId,
      ownerThreadId,
      messageId: message.id,
    });
    const status: PostboxMessageStatus = replyToSenderText !== null ? "replied" : "held";
    const deliveryMode: PostboxDeliveryMode = replyToSenderText !== null ? "replied" : "held";
    const actions = yield* collectForkActions({
      forkThreadId,
      session: session?.messageId === message.id ? session : undefined,
      decisionLabel: replyToSenderText !== null ? "Auto-replied to sender" : "Held in mailbox",
      decisionDetail: reason,
      replySent: replyToSenderText !== null,
    });
    yield* store.updateMailboxTriage({
      id: message.id,
      triageAction: "withhold",
      triageSummary: compactSummary,
      triageReason: reason,
      deliveredAt: null,
      deliveredRunId: null,
      compactSummary,
      steered: false,
      deliveredText: null,
      deliveryMethod: "withheld",
      triageForkThreadId: forkThreadId,
      status,
      deliveryMode,
      senderTitle: fromLabel,
      quotedSpans: [],
      actions,
      replyToSenderText,
      incrementReAuditCount,
      updatedAt: now,
    });
    const result: MailboxTriageActionResult = {
      action: "withhold",
      messageId: message.id,
      compactSummary,
      delivered: false,
      deliveryMethod: "withheld",
      steered: false,
      targetThreadId: ownerThreadId,
      escalationThreadId: null,
      deliveredRunId: null,
    };
    if (session !== undefined && session.messageId === message.id) {
      session.decisionResult = result;
      session.livePreview = null;
    }
    yield* notifyPostboxOwner(ownerThreadId);
    return result;
  });

  /**
   * Executes forked read-only Postbox triage with quota fallback and mandatory summary reminders.
   */
  const runForkedPostboxTriage = Effect.fn("AgentCityService.runForkedPostboxTriage")(
    function* (input: {
      readonly mailbox: AgentMailbox;
      readonly message: MailboxMessage;
      readonly ownerShell: OrchestrationV2ThreadShell;
      readonly fromLabel: string;
      readonly isReAudit?: boolean | undefined;
      readonly environmentId?: EnvironmentId | null | undefined;
      readonly busyForkStrategy?: BusyForkStrategy | undefined;
      readonly busyForkPolicy?: Partial<BusyForkPolicy> | undefined;
    }): Effect.fn.Return<
      {
        readonly message: MailboxMessage;
        readonly delivered: boolean;
        readonly deliveryMethod: MailboxDeliveryMethod | null;
        readonly switchedModel: ModelSelection | null;
      },
      AgentCityError
    > {
      const excludedKeys = new Set<string>();
      let currentMailbox = input.mailbox;
      let switchedModel: ModelSelection | null = null;

      while (true) {
        const prepared = yield* baseThreadLock.withLock(
          currentMailbox.baseThreadId,
          Effect.gen(function* () {
            yield* Effect.yieldNow;
            const ownerThreadLink = yield* buildClickableThreadLink(
              input.ownerShell.id,
              input.ownerShell.title,
              input.environmentId,
            );
            const latestMailbox =
              (yield* store.getMailboxByPostboxId(currentMailbox.postboxId)) ?? currentMailbox;
            let baseShell = yield* threads
              .getThreadShell(latestMailbox.baseThreadId)
              .pipe(Effect.mapError(mapError("not_found", "Could not read postbox base thread")));
            if (baseShell === null || baseShell.deletedAt !== null) {
              return yield* new AgentCityError({
                code: "not_found",
                message: `Postbox base thread ${latestMailbox.baseThreadId} was not found.`,
              });
            }

            const ready = yield* ensureAvailableMailboxModel({
              mailbox: latestMailbox,
              baseShell,
              excludedKeys,
            });
            let mailboxAfterReady = ready.mailbox;
            if (ready.switched) {
              switchedModel = ready.activeSelection;
            }

            // Prime an uninitialized base thread once so it has a forkable stable run.
            if (baseShell.latestRunId === null && mailboxAfterReady.baseForkRunId === null) {
              const primed = yield* runBasePostboxTurnWithFallback({
                mailbox: mailboxAfterReady,
                text: buildPostboxBootstrapPrompt({
                  ownerThreadLink,
                  ownerTitle: input.ownerShell.title,
                  initialInstructions:
                    mailboxAfterReady.additionalInstructions.length > 0
                      ? mailboxAfterReady.additionalInstructions.join("\n\n")
                      : undefined,
                }),
              });
              mailboxAfterReady = primed.mailbox;
              if (primed.switchedModel !== null) {
                switchedModel = primed.switchedModel;
              }
              const refreshedShell = yield* threads
                .getThreadShell(mailboxAfterReady.baseThreadId)
                .pipe(Effect.orElseSucceed(() => baseShell));
              if (refreshedShell !== null) {
                baseShell = refreshedShell;
              }
            }

            const forkThreadId = ThreadId.make(`postbox-triage:${yield* newUuid}`);
            const pinnedAccount = yield* pinStore
              .resolveBoundAccount(mailboxAfterReady.baseThreadId)
              .pipe(Effect.orElseSucceed(() => undefined));
            if (pinnedAccount !== undefined) {
              pinStore.pinThreadAccount(forkThreadId, pinnedAccount);
            }

            yield* threads
              .dispatch({
                type: "thread.fork",
                commandId: CommandId.make(`postbox:triage-fork:${yield* newUuid}`),
                sourceThreadId: mailboxAfterReady.baseThreadId,
                targetThreadId: forkThreadId,
                sourcePoint:
                  mailboxAfterReady.baseForkRunId !== null
                    ? { type: "run", runId: mailboxAfterReady.baseForkRunId }
                    : { type: "latest_stable" },
                title: TrimmedNonEmptyString.make(
                  `[Postbox Triage] ${input.message.id.slice(0, 8)}`,
                ),
                asSubagent: true,
                createdBy: "system",
                creationSource: "server",
              })
              .pipe(
                Effect.tapError(() =>
                  Effect.sync(() => {
                    clearThreadAccountPin(pinStore, forkThreadId);
                  }),
                ),
                Effect.mapError(mapError("fork_failed", "Could not fork base postbox thread")),
              );

            // Enforce read-only plan mode on the triage fork even if base thread mode was modified.
            yield* ensurePlanInteractionMode(forkThreadId, baseShell.interactionMode);

            return {
              mailbox: mailboxAfterReady,
              baseShell,
              forkThreadId,
              ownerThreadLink,
              activeSelection: ready.activeSelection,
            };
          }),
        );

        currentMailbox = prepared.mailbox;
        const activeKey = mailboxModelSelectionKey(prepared.activeSelection);
        const forkThreadId = prepared.forkThreadId;
        const processingNow = yield* nowIsoEffect;

        yield* store.markMailboxProcessing({
          id: input.message.id,
          triageForkThreadId: forkThreadId,
          senderTitle: input.fromLabel,
          now: processingNow,
        });

        const session: ActiveTriageSession = {
          forkThreadId,
          messageId: input.message.id,
          mailbox: currentMailbox,
          ownerThreadId: input.ownerShell.id,
          ownerTitle: input.ownerShell.title,
          fromThreadId: input.message.fromThreadId,
          externalSource: input.message.externalSource ?? null,
          fromLabel: input.fromLabel,
          subject: input.message.subject,
          rawBody: input.message.rawBody,
          attemptedSteer: input.message.attemptedSteer === true,
          isReAudit: input.isReAudit === true,
          environmentId: yield* resolveEnvironmentId(input.environmentId),
          ...(input.busyForkStrategy === undefined
            ? {}
            : { busyForkStrategy: input.busyForkStrategy }),
          ...(input.busyForkPolicy === undefined ? {} : { busyForkPolicy: input.busyForkPolicy }),
          actionsById: new Map(),
          livePreview: {
            summary: `Reviewing message from ${input.fromLabel}…`,
            activeToolLabel: null,
            updatedAt: processingNow,
          },
          lastPreviewPublishMs: 0,
          summarySubmitted: input.isReAudit ? null : (input.message.compactSummary ?? null),
          decisionResult: null,
          selfClarified: false,
        };
        activeTriageSessionsByFork.set(forkThreadId, session);
        activeTriageSessionsByMessage.set(input.message.id, session);
        yield* notifyPostboxOwner(input.ownerShell.id);

        const triagePrompt = buildPostboxTriagePrompt({
          messageId: input.message.id,
          ownerThreadLink: prepared.ownerThreadLink,
          ownerTitle: input.ownerShell.title,
          fromLabel: input.fromLabel,
          fromThreadId: input.message.fromThreadId,
          externalSource: input.message.externalSource ?? null,
          subject: input.message.subject,
          rawBody: input.message.rawBody,
          attemptedSteer: input.message.attemptedSteer === true,
          isReAudit: input.isReAudit,
          previousAction: input.message.triageAction,
          previousSummary: input.message.compactSummary ?? input.message.triageSummary,
        });

        const attemptOutcome = yield* Effect.gen(function* () {
          const runForkPrompt = Effect.fn("AgentCityService.runForkPrompt")(function* (
            text: string,
          ) {
            const sent = yield* threads.sendToThread({
              projectId: prepared.baseShell.projectId,
              commandId: CommandId.make(`postbox:triage-send:${yield* newUuid}`),
              threadId: forkThreadId,
              messageId: MessageId.make(`postbox:triage-msg:${yield* newUuid}`),
              text,
              attachments: [],
              mode: "queue",
              createdBy: "system",
              creationSource: "server",
            });
            const waited = yield* threads.waitForThread({
              projectId: prepared.baseShell.projectId,
              threadId: forkThreadId,
              runId: sent.run.id,
              timeoutMs: POSTBOX_TURN_WAIT_TIMEOUT_MS,
            });
            return waited.run ?? sent.run;
          });

          const initialExit = yield* Effect.exit(runForkPrompt(triagePrompt));
          if (initialExit._tag === "Failure") {
            const errText = String(initialExit.cause);
            if (isUsageLimitErrorMessage(errText)) {
              return { kind: "quota_retry" as const };
            }
            return yield* new AgentCityError({
              code: "internal",
              message: `Postbox triage fork failed: ${errText}`,
            });
          }

          let lastRun = initialExit.value;
          if (lastRun.status === "failed") {
            const isQuota = yield* checkRunUsageLimitFailure(forkThreadId, lastRun);
            if (isQuota) {
              return { kind: "quota_retry" as const };
            }
            return yield* new AgentCityError({
              code: "internal",
              message: `Postbox triage fork run ${lastRun.id} failed.`,
            });
          }

          // Remind the forked postbox if it ended without submitting summary or decision.
          for (let attempt = 0; attempt < MAX_TRIAGE_REMINDERS; attempt += 1) {
            if (session.summarySubmitted !== null && session.decisionResult !== null) {
              break;
            }
            const missing: string[] = [];
            if (session.summarySubmitted === null) {
              missing.push(
                'submit a valid compact summary (`action: "submit_summary"` or inline `compactSummary`: max 3 sentences, max 30 words, no numbers, no stats, no task-specific abbreviations)',
              );
            }
            if (session.decisionResult === null) {
              missing.push(
                "execute a triage action (`forward`, `trim`, `escalate`, `redirect`, or `withhold`)",
              );
            }
            const reminderExit = yield* Effect.exit(
              runForkPrompt(
                `Triage for message ${input.message.id} is incomplete. Call \`t3_mailbox_triage\` to ${missing.join(" and ")}.`,
              ),
            );
            if (reminderExit._tag === "Failure") {
              if (isUsageLimitErrorMessage(String(reminderExit.cause))) {
                return { kind: "quota_retry" as const };
              }
              break;
            }
            lastRun = reminderExit.value;
            if (lastRun.status === "failed") {
              const isQuota = yield* checkRunUsageLimitFailure(forkThreadId, lastRun);
              if (isQuota) {
                return { kind: "quota_retry" as const };
              }
              break;
            }
          }

          return { kind: "done" as const };
        }).pipe(
          Effect.ensuring(
            Effect.sync(() => {
              activeTriageSessionsByFork.delete(forkThreadId);
              if (activeTriageSessionsByMessage.get(input.message.id) === session) {
                activeTriageSessionsByMessage.delete(input.message.id);
              }
              clearThreadAccountPin(pinStore, forkThreadId);
            }),
          ),
        );

        if (attemptOutcome.kind === "quota_retry") {
          excludedKeys.add(activeKey);
          continue;
        }

        if (session.decisionResult !== null) {
          const updatedMessage =
            (yield* store.getMailboxMessage(input.message.id)) ?? input.message;
          return {
            message: updatedMessage,
            delivered: session.decisionResult.delivered,
            deliveryMethod: session.decisionResult.deliveryMethod,
            switchedModel,
          };
        }

        // Safe fallback if the model finished all reminders without invoking an MCP triage tool.
        const fallbackSummary =
          session.summarySubmitted ?? "Incoming message archived by the postbox for later review.";
        const fallbackReason =
          "Postbox fork completed without choosing an explicit triage action; archived safely.";
        const fallbackActions = yield* collectForkActions({
          forkThreadId,
          session,
          decisionLabel: "Held in mailbox",
          decisionDetail: fallbackReason,
        });
        const now = yield* nowIsoEffect;
        const updatedMessage = yield* store.updateMailboxTriage({
          id: input.message.id,
          triageAction: "withhold",
          triageSummary: fallbackSummary,
          triageReason: fallbackReason,
          deliveredAt: null,
          deliveredRunId: null,
          compactSummary: fallbackSummary,
          steered: false,
          deliveryMethod: "withheld",
          triageForkThreadId: forkThreadId,
          status: "held",
          deliveryMode: "held",
          senderTitle: input.fromLabel,
          quotedSpans: [],
          actions: fallbackActions,
          incrementReAuditCount: input.isReAudit === true,
          updatedAt: now,
        });
        yield* notifyPostboxOwner(input.ownerShell.id);

        return {
          message: updatedMessage,
          delivered: false,
          deliveryMethod: "withheld",
          switchedModel,
        };
      }
    },
  );

  const setupMailbox: AgentCityServiceShape["setupMailbox"] = Effect.fn(
    "AgentCityService.setupMailbox",
  )(function* (input, options) {
    const ownerShell = yield* threads
      .getThreadShell(input.ownerThreadId)
      .pipe(Effect.mapError(mapError("not_found", "Could not read owner thread")));
    if (ownerShell === null || ownerShell.deletedAt !== null) {
      return yield* new AgentCityError({
        code: "not_found",
        message: `Owner thread ${input.ownerThreadId} was not found.`,
      });
    }

    const existing = yield* store.getMailboxByOwnerThreadId(input.ownerThreadId);
    const currentSettings = yield* settings.getSettings.pipe(
      Effect.mapError(mapError("internal", "Could not read server settings")),
    );
    const providerList = yield* providers.getProviders;
    const nowUtc = yield* DateTime.now;
    const nowIso = IsoDateTime.make(DateTime.formatIso(nowUtc));
    const nowMs = DateTime.toEpochMillis(nowUtc);

    if (existing !== null) {
      let currentMailbox = existing;
      let switchedFallback = false;

      const baseShell = yield* threads
        .getThreadShell(existing.baseThreadId)
        .pipe(Effect.orElseSucceed(() => null));

      if (input.modelSelection !== undefined || input.fallbackChain !== undefined) {
        const nextSelection =
          input.modelSelection ?? baseShell?.modelSelection ?? existing.modelSelection;
        const nextFallbacks = input.fallbackChain ?? existing.fallbackChain;
        if (
          baseShell !== null &&
          mailboxModelSelectionKey(baseShell.modelSelection) !==
            mailboxModelSelectionKey(nextSelection)
        ) {
          yield* switchThreadModelSelection(
            existing.baseThreadId,
            baseShell.providerInstanceId,
            nextSelection,
          );
        }
        currentMailbox = yield* store.updateMailboxModelState({
          postboxId: existing.postboxId,
          modelSelection: nextSelection,
          activeFallbackIndex: 0,
          fallbackChain: nextFallbacks,
          now: nowIso,
        });
      }

      if (input.enabled !== undefined && input.enabled !== currentMailbox.enabled) {
        currentMailbox = yield* store.upsertMailbox({
          postboxId: currentMailbox.postboxId,
          ownerThreadId: currentMailbox.ownerThreadId,
          baseThreadId: currentMailbox.baseThreadId,
          cityId: currentMailbox.cityId,
          harness: currentMailbox.harness,
          modelSelection: currentMailbox.modelSelection,
          fallbackChain: currentMailbox.fallbackChain,
          activeFallbackIndex: currentMailbox.activeFallbackIndex,
          baseForkRunId: currentMailbox.baseForkRunId,
          additionalInstructions: currentMailbox.additionalInstructions,
          enabled: input.enabled,
          now: nowIso,
        });
      }

      if (input.instructions !== undefined && input.instructions.trim().length > 0) {
        const instructed = yield* instructMailbox(
          {
            ownerThreadId: input.ownerThreadId,
            postboxId: currentMailbox.postboxId,
            type: "additional_instructions",
            instructions: TrimmedNonEmptyString.make(input.instructions.trim()),
          },
          options,
        );
        switchedFallback = instructed.switchedModel !== null;
        currentMailbox =
          (yield* store.getMailboxByPostboxId(currentMailbox.postboxId)) ?? currentMailbox;
      }

      return {
        mailbox: currentMailbox,
        created: false,
        switchedFallback,
      };
    }

    const plan = resolveMailboxModelPlan({
      ownerProviderInstanceId: ownerShell.providerInstanceId,
      ownerModelFallback: ownerShell.modelSelection,
      settings: currentSettings,
      providers: providerList,
      overrideModelSelection: input.modelSelection,
      overrideFallbacks: input.fallbackChain,
    });

    const selected = selectAvailableMailboxModel({
      candidates: plan.orderedCandidates,
      providers: providerList,
      nowMs,
      settings: currentSettings,
      projectId: ownerShell.projectId,
    });
    const chosenSelection = selected?.selection ?? plan.primary;
    const activeFallbackIndex = selected?.candidateIndex ?? 0;
    const switchedFallback = selected?.switched ?? false;

    const city = yield* store.getCityByThreadId(input.ownerThreadId);
    const postboxId = PostboxId.make(`postbox:${yield* newUuid}`);
    const baseThreadId = ThreadId.make(`postbox-base:${yield* newUuid}`);
    const title = input.title ?? TrimmedNonEmptyString.make(VANILLA_POSTBOX_TITLE);
    const ownerThreadLink = yield* buildClickableThreadLink(
      ownerShell.id,
      ownerShell.title,
      options?.environmentId,
    );
    const bootstrapPrompt = buildPostboxBootstrapPrompt({
      ownerThreadLink,
      ownerTitle: ownerShell.title,
      initialInstructions: input.instructions,
    });

    const workspaceStrategy =
      ownerShell.worktreePath !== null
        ? {
            type: "existing_worktree" as const,
            worktreePath: ownerShell.worktreePath,
            ...(ownerShell.branch === null ? {} : { branch: ownerShell.branch }),
          }
        : { type: "root" as const };

    const launched = yield* launches
      .launch({
        commandId: CommandId.make(`mailbox:setup:${yield* newUuid}`),
        threadId: baseThreadId,
        projectId: ownerShell.projectId,
        title,
        titleRenamed: true,
        modelSelection: chosenSelection,
        runtimeMode: ownerShell.runtimeMode,
        interactionMode: "plan",
        workspaceStrategy,
        subagentParent: {
          parentThreadId: ownerShell.id,
          rootThreadId: ownerShell.lineage.rootThreadId,
        },
        initialMessage: {
          messageId: MessageId.make(`mailbox:init:${yield* newUuid}`),
          text: bootstrapPrompt,
          attachments: [],
        },
        createdBy: "agent",
        creationSource: "mcp",
      })
      .pipe(Effect.mapError(mapError("internal", "Could not launch postbox base thread")));

    const initialInstructions =
      input.instructions !== undefined && input.instructions.trim().length > 0
        ? [input.instructions.trim()]
        : [];
    const initialRun = launched.projection?.runs?.at(-1);

    let mailbox = yield* store.upsertMailbox({
      postboxId,
      ownerThreadId: input.ownerThreadId,
      baseThreadId,
      cityId: city?.id ?? null,
      harness: plan.harness,
      modelSelection: chosenSelection,
      fallbackChain: plan.fallbackChain,
      activeFallbackIndex,
      baseForkRunId: initialRun?.id ?? null,
      additionalInstructions: initialInstructions,
      enabled: input.enabled ?? true,
      now: nowIso,
    });

    let finalSwitched = switchedFallback;
    if (input.waitForBootstrap !== false && initialRun !== undefined) {
      const waited = yield* threads
        .waitForThread({
          projectId: ownerShell.projectId,
          threadId: baseThreadId,
          runId: initialRun.id,
          timeoutMs: POSTBOX_TURN_WAIT_TIMEOUT_MS,
        })
        .pipe(Effect.orElseSucceed(() => null));
      const finalRun = waited?.run ?? initialRun;
      if (finalRun.status === "failed") {
        const isQuota = yield* checkRunUsageLimitFailure(baseThreadId, finalRun);
        if (isQuota) {
          const retry = yield* baseThreadLock.withLock(
            baseThreadId,
            runBasePostboxTurnWithFallback({
              mailbox,
              text: bootstrapPrompt,
            }),
          );
          mailbox = retry.mailbox;
          if (retry.switchedModel !== null) {
            finalSwitched = true;
          }
        }
      } else {
        mailbox = yield* store.updateMailboxBaseForkRun({
          postboxId: mailbox.postboxId,
          baseForkRunId: finalRun.id,
          now: yield* nowIsoEffect,
        });
      }
    }

    yield* notifyPostboxOwner(input.ownerThreadId);
    return {
      mailbox,
      created: true,
      switchedFallback: finalSwitched,
    };
  });

  const getMailboxStatus: AgentCityServiceShape["getMailboxStatus"] = Effect.fn(
    "AgentCityService.getMailboxStatus",
  )(function* (input) {
    const mailbox =
      input.postboxId !== undefined
        ? yield* store.getMailboxByPostboxId(input.postboxId)
        : input.ownerThreadId !== undefined
          ? yield* store.getMailboxByOwnerThreadId(input.ownerThreadId)
          : null;
    const ownerThreadId = mailbox?.ownerThreadId ?? input.ownerThreadId;
    const activeAsyncListener =
      ownerThreadId === undefined ? false : yield* inboxBroker.hasActiveListener(ownerThreadId);
    const pendingAsyncDeliveries =
      ownerThreadId === undefined ? 0 : yield* inboxBroker.pendingCount(ownerThreadId);
    return {
      mailbox,
      activeAsyncListener,
      pendingAsyncDeliveries: NonNegativeInt.make(pendingAsyncDeliveries),
    };
  });

  const instructMailbox: AgentCityServiceShape["instructMailbox"] = Effect.fn(
    "AgentCityService.instructMailbox",
  )(function* (input, options) {
    const mailbox =
      input.postboxId !== undefined
        ? yield* store.getMailboxByPostboxId(input.postboxId)
        : yield* store.getMailboxByOwnerThreadId(input.ownerThreadId);
    if (mailbox === null) {
      return yield* new AgentCityError({
        code: "not_found",
        message: `No mailbox is configured for thread ${input.ownerThreadId}. Call \`t3_mailbox\` with \`action: "setup"\` first.`,
      });
    }

    let currentMailbox = mailbox;
    let newForkRunId: RunId | null = mailbox.baseForkRunId;
    let switchedModel: ModelSelection | null = null;

    if (input.type === "additional_instructions") {
      const instructions = input.instructions?.trim() ?? "";
      if (instructions.length === 0) {
        return yield* new AgentCityError({
          code: "invalid_request",
          message: 'Instruction type "additional_instructions" requires non-empty `instructions`.',
        });
      }
      const updated = yield* baseThreadLock.withLock(
        currentMailbox.baseThreadId,
        Effect.gen(function* () {
          const latestMailbox =
            (yield* store.getMailboxByPostboxId(currentMailbox.postboxId)) ?? currentMailbox;
          const baseTurn = yield* runBasePostboxTurnWithFallback({
            mailbox: latestMailbox,
            text: buildPostboxInstructionUpdateText({ instructions }),
          });
          const appended = yield* store.appendMailboxInstruction({
            postboxId: latestMailbox.postboxId,
            instruction: instructions,
            baseForkRunId: baseTurn.runId,
            now: yield* nowIsoEffect,
          });
          return { mailbox: appended, baseTurn };
        }),
      );
      currentMailbox = updated.mailbox;
      newForkRunId = updated.baseTurn.runId;
      switchedModel = updated.baseTurn.switchedModel;
      return {
        type: "additional_instructions",
        postboxId: currentMailbox.postboxId,
        baseThreadId: currentMailbox.baseThreadId,
        newForkRunId,
        reAuditedCount: NonNegativeInt.make(0),
        reAudited: [],
        ...(switchedModel === null ? {} : { switchedModel }),
      };
    }

    // type === "re_audit_mail"
    if (input.instructions !== undefined && input.instructions.trim().length > 0) {
      const trimmedInstructions = input.instructions.trim();
      const updated = yield* baseThreadLock.withLock(
        currentMailbox.baseThreadId,
        Effect.gen(function* () {
          const latestMailbox =
            (yield* store.getMailboxByPostboxId(currentMailbox.postboxId)) ?? currentMailbox;
          const baseTurn = yield* runBasePostboxTurnWithFallback({
            mailbox: latestMailbox,
            text: buildPostboxInstructionUpdateText({ instructions: trimmedInstructions }),
          });
          const appended = yield* store.appendMailboxInstruction({
            postboxId: latestMailbox.postboxId,
            instruction: trimmedInstructions,
            baseForkRunId: baseTurn.runId,
            now: yield* nowIsoEffect,
          });
          return { mailbox: appended, baseTurn };
        }),
      );
      currentMailbox = updated.mailbox;
      newForkRunId = updated.baseTurn.runId;
      if (updated.baseTurn.switchedModel !== null) {
        switchedModel = updated.baseTurn.switchedModel;
      }
    }

    const ownerShell = yield* threads
      .getThreadShell(currentMailbox.ownerThreadId)
      .pipe(Effect.mapError(mapError("not_found", "Could not read mailbox owner thread")));
    if (ownerShell === null || ownerShell.deletedAt !== null) {
      return yield* new AgentCityError({
        code: "not_found",
        message: `Owner thread ${currentMailbox.ownerThreadId} was not found.`,
      });
    }

    const candidates = yield* store.listMessagesForReAudit({
      postboxId: currentMailbox.postboxId,
      toThreadId: currentMailbox.ownerThreadId,
      messageIds: input.messageIds,
      since: input.since,
      limit: input.limit,
    });

    const reAudited: MailboxReAuditItemResult[] = [];
    for (const message of candidates) {
      const previousAction = message.triageAction;
      const fromLabel =
        message.externalSource ??
        (message.fromThreadId !== null
          ? ((yield* threads
              .getThreadShell(message.fromThreadId)
              .pipe(Effect.orElseSucceed(() => null)))?.title ?? message.fromThreadId)
          : "external");
      const triageResult = yield* runForkedPostboxTriage({
        mailbox: currentMailbox,
        message,
        ownerShell,
        fromLabel,
        isReAudit: true,
        environmentId: options?.environmentId,
      });
      if (triageResult.switchedModel !== null) {
        switchedModel = triageResult.switchedModel;
      }
      currentMailbox =
        (yield* store.getMailboxByPostboxId(currentMailbox.postboxId)) ?? currentMailbox;
      reAudited.push({
        messageId: message.id,
        previousAction,
        newAction: triageResult.message.triageAction,
        delivered: triageResult.delivered,
        compactSummary: triageResult.message.compactSummary ?? triageResult.message.triageSummary,
      });
    }

    return {
      type: "re_audit_mail",
      postboxId: currentMailbox.postboxId,
      baseThreadId: currentMailbox.baseThreadId,
      newForkRunId,
      reAuditedCount: NonNegativeInt.make(reAudited.length),
      reAudited,
      ...(switchedModel === null ? {} : { switchedModel }),
    };
  });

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
    const postboxPlan = resolveMailboxModelPlan({
      ownerProviderInstanceId: primaryModel.instanceId,
      ownerModelFallback: primaryModel,
      settings: currentSettings,
      providers: providerList,
      overrideModelSelection: input.triageModelSelection ?? undefined,
    });

    const requestedRoles: ReadonlyArray<AgentCityRole> =
      input.roles !== undefined && input.roles.length > 0
        ? Array.from(new Set<AgentCityRole>(["main", ...input.roles]))
        : DEFAULT_CITY_ROLES;

    const cityId = AgentCityId.make(`city:${yield* newUuid}`);
    const runtimeMode = input.runtimeMode ?? resolvedDefaults.defaultRuntimeMode;
    const interactionMode = input.interactionMode ?? "default";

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
      const threadId =
        role === "postbox"
          ? ThreadId.make(`postbox-base:${yield* newUuid}`)
          : ThreadId.make(`city-worker:${yield* newUuid}`);
      const commandId = CommandId.make(`city:create:${yield* newUuid}`);
      const parentRole = spec.defaultParent;
      const parentThreadId =
        parentRole === null
          ? null
          : (threadIdByRole.get(parentRole) ?? threadIdByRole.get("main") ?? null);
      const rootThreadId = threadIdByRole.get("main") ?? threadId;
      const title =
        role === "postbox" ? VANILLA_POSTBOX_TITLE : `${spec.titlePrefix} ${input.name}`;
      const modelSelection =
        role === "postbox"
          ? postboxPlan.primary
          : spec.usesTriageModel
            ? triageModel
            : primaryModel;
      const roleInteractionMode = role === "postbox" ? ("plan" as const) : interactionMode;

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
          interactionMode: roleInteractionMode,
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

    const created = yield* store.createCity({
      id: cityId,
      name: input.name,
      projectId: input.projectId,
      rootThreadId,
      triageModelSelection: input.triageModelSelection ?? postboxPlan.primary,
      now: nowIso,
      workers,
      routes,
    });

    if (postboxBaseThreadId !== null) {
      yield* store.upsertMailbox({
        postboxId: PostboxId.make(`postbox:${cityId}:main`),
        ownerThreadId: rootThreadId,
        baseThreadId: postboxBaseThreadId,
        cityId,
        harness: postboxPlan.harness,
        modelSelection: postboxPlan.primary,
        fallbackChain: postboxPlan.fallbackChain,
        activeFallbackIndex: 0,
        baseForkRunId: null,
        additionalInstructions: [],
        enabled: true,
        now: nowIso,
      });
      yield* notifyPostboxOwner(rootThreadId);
    }

    return created;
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

  const sendThroughPostbox: AgentCityServiceShape["sendThroughPostbox"] = Effect.fn(
    "AgentCityService.sendThroughPostbox",
  )(function* (input, options) {
    const recipientShell = yield* threads
      .getThreadShell(input.toThreadId)
      .pipe(Effect.mapError(mapError("not_found", "Could not read recipient thread")));
    if (recipientShell === null || recipientShell.deletedAt !== null) {
      return yield* new AgentCityError({
        code: "not_found",
        message: `Recipient thread ${input.toThreadId} was not found.`,
      });
    }

    const toThreadIdLower = input.toThreadId.toLowerCase();
    if (toThreadIdLower.startsWith("postbox-triage:")) {
      const parentId = recipientShell.lineage.parentThreadId;
      const triageMailbox =
        parentId !== null ? yield* store.getMailboxByBaseThreadId(parentId) : null;
      const hint =
        triageMailbox !== null
          ? ` Send to the owning thread ${triageMailbox.ownerThreadId} with normal \`t3_thread_send\` instead.`
          : " Send to the owning thread with normal `t3_thread_send` instead.";
      return yield* new AgentCityError({
        code: "invalid_request",
        message: `Cannot send mailbox mail to ephemeral postbox triage fork ${input.toThreadId}.${hint}`,
      });
    }

    const mailboxByBase = yield* store.getMailboxByBaseThreadId(input.toThreadId);
    if (mailboxByBase !== null || toThreadIdLower.startsWith("postbox-base:")) {
      const hint =
        mailboxByBase !== null
          ? ` Send to owner thread ${mailboxByBase.ownerThreadId} with normal \`t3_thread_send\` instead (or send normal \`t3_thread_send\` from the owner thread to update postbox instructions).`
          : " Send to the owning thread with normal `t3_thread_send` instead.";
      return yield* new AgentCityError({
        code: "invalid_request",
        message: `Cannot send mailbox mail directly to postbox base thread ${input.toThreadId}.${hint}`,
      });
    }

    const fromShell =
      input.fromThreadId !== undefined && input.fromThreadId !== null
        ? yield* threads.getThreadShell(input.fromThreadId).pipe(Effect.orElseSucceed(() => null))
        : null;
    const fromLabel = input.externalSource ?? fromShell?.title ?? input.fromThreadId ?? "agent";

    const mailboxByOwner = yield* store.getMailboxByOwnerThreadId(input.toThreadId);
    const mailboxByPostbox =
      mailboxByOwner === null && input.postboxId !== undefined
        ? yield* store.getMailboxByPostboxId(input.postboxId)
        : null;
    const mailbox = mailboxByOwner ?? mailboxByPostbox;

    const route = yield* store.findRouteForRecipient(input.toThreadId, input.postboxId);
    const city =
      input.cityId !== undefined && input.cityId !== null
        ? yield* store.getCityById(input.cityId)
        : mailbox?.cityId !== undefined && mailbox.cityId !== null
          ? yield* store.getCityById(mailbox.cityId)
          : route?.cityId !== undefined && route.cityId !== null
            ? yield* store.getCityById(route.cityId)
            : yield* store.getCityByThreadId(input.toThreadId);

    const postboxId =
      input.postboxId ??
      mailbox?.postboxId ??
      route?.postboxId ??
      PostboxId.make(`postbox:direct:${input.toThreadId}`);
    const messageId = MailboxMessageId.make(yield* newUuid);
    const createdAt = yield* nowIsoEffect;
    const attemptedSteer = input.attemptedSteer === true;

    let validatedInitialSummary: string | null = null;
    if (input.compactSummary !== undefined) {
      const check = validateCompactMailboxSummary(input.compactSummary);
      if (!check.valid) {
        return yield* new AgentCityError({
          code: "summary_invalid",
          message: formatCompactSummaryValidationError(check),
        });
      }
      validatedInitialSummary = check.normalized;
    }

    const inserted = yield* store.insertMailboxMessage({
      id: messageId,
      postboxId,
      cityId: city?.id ?? null,
      fromThreadId: input.fromThreadId ?? null,
      externalSource: input.externalSource ?? null,
      toThreadId: input.toThreadId,
      subject: input.subject ?? null,
      rawBody: input.body,
      senderTitle: fromLabel,
      attemptedSteer,
      compactSummary: validatedInitialSummary,
      createdAt,
    });
    const fromLink =
      input.fromThreadId !== undefined && input.fromThreadId !== null
        ? yield* buildClickableThreadLink(input.fromThreadId, fromLabel, options?.environmentId)
        : undefined;

    // Direct delivery when triage is explicitly bypassed (e.g. escalation fork sending back to main).
    if (input.bypassTriage === true) {
      const deliveredText = buildPostboxForwardText({
        messageId,
        fromLabel,
        ...(fromLink === undefined ? {} : { fromLink }),
        subject: input.subject ?? null,
        rawBody: input.body,
      });
      const postboxContext = buildPostboxDeliveryContext({
        messageId,
        postboxId,
        deliveryMode: "passthrough",
        fromThreadId: input.fromThreadId ?? null,
        fromLabel,
        triageForkThreadId: null,
        subject: input.subject ?? null,
        displayBody: input.body,
        compactSummary: validatedInitialSummary,
      });
      const delivery = yield* deliverToRecipient({
        messageId,
        postboxId,
        targetThreadId: input.toThreadId,
        targetProjectId: recipientShell.projectId,
        fromThreadId: input.fromThreadId ?? null,
        externalSource: input.externalSource ?? null,
        fromLabel,
        subject: input.subject ?? null,
        compactSummary: validatedInitialSummary,
        deliveredText,
        context: postboxContext,
        triageAction: "forward",
        steer: attemptedSteer,
      });
      const updated = yield* store.updateMailboxTriage({
        id: messageId,
        triageAction: "forward",
        triageSummary: validatedInitialSummary ?? input.body.trim().slice(0, 200),
        triageReason: "Bypassed postbox triage as requested.",
        deliveredAt: delivery.deliveredAt,
        deliveredRunId: delivery.deliveredRunId,
        compactSummary: validatedInitialSummary,
        steered: attemptedSteer,
        deliveredText,
        deliveryMethod: delivery.deliveryMethod,
        status: "delivered",
        deliveryMode: "passthrough",
        senderTitle: fromLabel,
        quotedSpans: [],
        actions: [
          {
            kind: "decision",
            label: "Forwarded full message",
            detail: "Bypassed postbox triage as requested.",
            status: "completed",
          },
        ],
        deliveredMessageId: delivery.deliveredMessageId,
        updatedAt: delivery.deliveredAt,
      });
      yield* notifyPostboxOwner(input.toThreadId);
      return {
        message: updated,
        delivered: delivery.delivered,
        deliveryMethod: delivery.deliveryMethod,
      };
    }

    // Upgraded forked read-only Postbox triage path whenever a configured mailbox exists and is enabled.
    if (mailbox !== null && mailbox.enabled) {
      const triaged = yield* runForkedPostboxTriage({
        mailbox,
        message: inserted,
        ownerShell: recipientShell,
        fromLabel,
        environmentId: options?.environmentId,
        ...(input.busyForkStrategy === undefined
          ? {}
          : { busyForkStrategy: input.busyForkStrategy }),
        ...(input.busyForkPolicy === undefined ? {} : { busyForkPolicy: input.busyForkPolicy }),
      });
      const [messageWithLink] = yield* attachTriageForkLinks(
        [triaged.message],
        options?.environmentId,
      );
      return {
        message: messageWithLink ?? triaged.message,
        delivered: triaged.delivered,
        deliveryMethod: triaged.deliveryMethod,
        ...(triaged.switchedModel === null ? {} : { switchedModel: triaged.switchedModel }),
      };
    }

    // Legacy route-only / heuristic fallback when no AgentMailbox is attached.
    let triage = heuristicMailboxTriage({
      subject: input.subject ?? null,
      body: input.body,
    });
    let legacyTriageForkThreadId: ThreadId | null = null;

    if (route?.baseThreadId !== null && route?.baseThreadId !== undefined) {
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
            ...(input.busyForkStrategy === undefined
              ? {}
              : { busyForkStrategy: input.busyForkStrategy }),
            ...(input.busyForkPolicy === undefined ? {} : { busyForkPolicy: input.busyForkPolicy }),
          })
          .pipe(Effect.option);

        if (Option.isSome(loopAttempt)) {
          legacyTriageForkThreadId = loopAttempt.value.forkThreadId;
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
    let deliveredMessageId: MessageId | null = null;
    let deliveryMethod: MailboxDeliveryMethod | null = null;
    let deliveredText: string | null = null;
    const isUrgent = triage.action === "urgent" || attemptedSteer;

    if (triage.action === "urgent" || triage.action === "digest") {
      deliveredText = buildPostboxDeliveredText({
        messageId,
        action: triage.action,
        fromLabel,
        ...(fromLink === undefined ? {} : { fromLink }),
        subject: input.subject ?? null,
        summary: triage.summary,
      });
      const postboxContext = buildPostboxDeliveryContext({
        messageId,
        postboxId,
        deliveryMode: "summary",
        fromThreadId: input.fromThreadId ?? null,
        fromLabel,
        triageForkThreadId: legacyTriageForkThreadId,
        subject: input.subject ?? null,
        displayBody: triage.summary.trim(),
        compactSummary: validatedInitialSummary ?? triage.summary.trim(),
      });
      const delivery = yield* deliverToRecipient({
        messageId,
        postboxId,
        targetThreadId: input.toThreadId,
        targetProjectId: recipientShell.projectId,
        fromThreadId: input.fromThreadId ?? null,
        externalSource: input.externalSource ?? null,
        fromLabel,
        subject: input.subject ?? null,
        compactSummary: validatedInitialSummary,
        deliveredText,
        context: postboxContext,
        triageAction: triage.action,
        steer: isUrgent,
      });
      delivered = delivery.delivered;
      deliveredAt = delivery.deliveredAt;
      deliveredRunId = delivery.deliveredRunId;
      deliveredMessageId = delivery.deliveredMessageId;
      deliveryMethod = delivery.deliveryMethod;
    } else {
      deliveryMethod = "withheld";
    }

    const updated = yield* store.updateMailboxTriage({
      id: messageId,
      triageAction: triage.action,
      triageSummary: triage.summary,
      triageReason: triage.reason,
      deliveredAt,
      deliveredRunId,
      compactSummary: validatedInitialSummary,
      steered: isUrgent && delivered,
      deliveredText,
      deliveryMethod,
      triageForkThreadId: legacyTriageForkThreadId,
      status: delivered ? "delivered" : triage.action === "drop" ? "dismissed" : "held",
      deliveryMode: delivered ? "summary" : triage.action === "drop" ? "dismissed" : "held",
      senderTitle: fromLabel,
      quotedSpans: [],
      actions: [
        {
          kind: "decision",
          label: delivered
            ? "Delivered summary"
            : triage.action === "drop"
              ? "Dismissed message"
              : "Held in mailbox",
          detail: triage.reason,
          status: "completed",
        },
      ],
      deliveredMessageId,
      updatedAt: deliveredAt ?? createdAt,
    });
    yield* notifyPostboxOwner(input.toThreadId);
    const [updatedWithLink] = yield* attachTriageForkLinks([updated], options?.environmentId);

    return {
      message: updatedWithLink ?? updated,
      delivered,
      deliveryMethod,
    };
  });

  const readMailboxMessage: AgentCityServiceShape["readMailboxMessage"] = Effect.fn(
    "AgentCityService.readMailboxMessage",
  )(function* (messageId, options) {
    const message = yield* store.getMailboxMessage(messageId);
    if (message === null) return null;
    const [enriched] = yield* attachTriageForkLinks([message], options?.environmentId);
    return enriched ?? message;
  });

  const listMailboxMessages: AgentCityServiceShape["listMailboxMessages"] = Effect.fn(
    "AgentCityService.listMailboxMessages",
  )(function* (input, options) {
    const messages = yield* store.listMailboxMessages(input);
    return yield* attachTriageForkLinks(messages, options?.environmentId);
  });

  const browseMailboxMessages: AgentCityServiceShape["browseMailboxMessages"] = Effect.fn(
    "AgentCityService.browseMailboxMessages",
  )(function* (input, options) {
    const entries = yield* store.browseMailboxMessages(input);
    return yield* attachTriageForkLinks(entries, options?.environmentId);
  });

  const searchMailboxMessages: AgentCityServiceShape["searchMailboxMessages"] = Effect.fn(
    "AgentCityService.searchMailboxMessages",
  )(function* (input, options) {
    const matches = yield* store.searchMailboxMessages({
      query: input.query,
      cityId: input.cityId,
      postboxId: input.postboxId,
      toThreadId: input.toThreadId,
      limit: input.limit,
    });
    const enrichedMatches = yield* attachTriageForkLinks(matches, options?.environmentId);
    return {
      query: input.query,
      matches: enrichedMatches,
    };
  });

  const getActiveTriageSession: AgentCityServiceShape["getActiveTriageSession"] = Effect.fn(
    "AgentCityService.getActiveTriageSession",
  )(function* (forkThreadId) {
    const session = activeTriageSessionsByFork.get(forkThreadId);
    if (session !== undefined) {
      return {
        forkThreadId: session.forkThreadId,
        messageId: session.messageId,
        ownerThreadId: session.ownerThreadId,
      };
    }
    if (!forkThreadId.startsWith(POSTBOX_TRIAGE_THREAD_ID_PREFIX)) {
      return undefined;
    }
    const persisted = yield* store
      .findActiveTriageMessageByFork(forkThreadId)
      .pipe(Effect.orElseSucceed(() => null));
    if (persisted === null) return undefined;
    return {
      forkThreadId,
      messageId: persisted.id,
      ownerThreadId: persisted.toThreadId,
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

  const getPostboxState: AgentCityServiceShape["getPostboxState"] = Effect.fn(
    "AgentCityService.getPostboxState",
  )(function* (input) {
    const mailbox = yield* store.getMailboxByOwnerThreadId(input.ownerThreadId);
    const route = mailbox === null ? yield* store.findRouteForRecipient(input.ownerThreadId) : null;
    const postboxId = mailbox?.postboxId ?? route?.postboxId ?? null;
    const baseThreadId = mailbox?.baseThreadId ?? route?.baseThreadId ?? null;
    const hasPostbox = mailbox !== null || baseThreadId !== null;
    const now = yield* nowIsoEffect;

    if (!hasPostbox) {
      return {
        ownerThreadId: input.ownerThreadId,
        hasPostbox: false,
        postboxId: null,
        baseThreadId: null,
        enabled: false,
        processingCount: NonNegativeInt.make(0),
        totalCount: NonNegativeInt.make(0),
        items: [],
        updatedAt: now,
      };
    }

    const rawMessages = yield* store.listMailboxMessages({
      ...(postboxId === null ? { toThreadId: input.ownerThreadId } : { postboxId }),
      limit: input.limit ?? 100,
    });

    const missingSenderTitleIds = Array.from(
      new Set(
        rawMessages.flatMap((message) =>
          message.fromThreadId !== null && !message.senderTitle ? [message.fromThreadId] : [],
        ),
      ),
    );
    const resolvedTitles =
      missingSenderTitleIds.length > 0 && typeof threads.getThreadTitles === "function"
        ? yield* threads
            .getThreadTitles(missingSenderTitleIds)
            .pipe(Effect.orElseSucceed(() => ({}) as Record<ThreadId, string>))
        : ({} as Record<ThreadId, string>);

    const items: PostboxMailItem[] = rawMessages.map((message) => {
      const activeSession = activeTriageSessionsByMessage.get(message.id);
      const isLiveProcessing = activeSession !== undefined && activeSession.decisionResult === null;
      const status: PostboxMessageStatus = isLiveProcessing
        ? "processing"
        : (message.status ?? (message.triageAction === null ? "processing" : "delivered"));
      const liveActions =
        isLiveProcessing && activeSession.actionsById.size > 0
          ? Array.from(activeSession.actionsById.values())
          : (message.actions ?? []);
      const senderTitle =
        message.senderTitle ??
        activeSession?.fromLabel ??
        message.externalSource ??
        (message.fromThreadId !== null ? resolvedTitles[message.fromThreadId] : undefined) ??
        message.fromThreadId ??
        "Agent";

      return {
        id: message.id,
        postboxId: message.postboxId,
        ownerThreadId: message.toThreadId,
        fromThreadId: message.fromThreadId,
        senderTitle,
        externalSource: message.externalSource ?? null,
        subject: message.subject,
        rawBody: message.rawBody,
        status,
        deliveryMode: isLiveProcessing ? null : (message.deliveryMode ?? null),
        triageAction: message.triageAction,
        triageReason: message.triageReason,
        compactSummary: message.compactSummary ?? message.triageSummary,
        forwardedBody: message.deliveredText ?? null,
        quotedSpans: [...(message.quotedSpans ?? [])],
        replyToSenderText: message.replyToSenderText ?? null,
        actions: [...liveActions],
        triageForkThreadId: activeSession?.forkThreadId ?? message.triageForkThreadId ?? null,
        escalationThreadId: message.escalatedThreadId ?? null,
        redirectedToThreadId: message.redirectedToThreadId ?? null,
        deliveredMessageId: message.deliveredMessageId ?? null,
        steered: message.steered ?? null,
        livePreview: isLiveProcessing ? activeSession.livePreview : null,
        createdAt: message.createdAt,
        deliveredAt: message.deliveredAt,
        updatedAt: message.updatedAt ?? message.createdAt,
      };
    });

    const processingCount = items.filter((item) => item.status === "processing").length;
    return {
      ownerThreadId: input.ownerThreadId,
      hasPostbox: true,
      postboxId,
      baseThreadId,
      enabled: mailbox?.enabled ?? route?.enabled ?? true,
      processingCount: NonNegativeInt.make(processingCount),
      totalCount: NonNegativeInt.make(items.length),
      items,
      updatedAt: items[0]?.updatedAt ?? mailbox?.updatedAt ?? now,
    };
  });

  const subscribePostboxState: AgentCityServiceShape["subscribePostboxState"] = (input) =>
    Stream.concat(
      Stream.fromEffect(getPostboxState(input)),
      Stream.fromPubSub(postboxStatePubSub).pipe(
        Stream.filter((changedOwnerThreadId) => changedOwnerThreadId === input.ownerThreadId),
        Stream.mapEffect(() => getPostboxState(input)),
      ),
    );

  const listPostboxBaseThreadMap: AgentCityServiceShape["listPostboxBaseThreadMap"] = () =>
    store.listPostboxBaseThreadMap();

  const enqueueMailboxInstruction: AgentCityServiceShape["enqueueMailboxInstruction"] = Effect.fn(
    "AgentCityService.enqueueMailboxInstruction",
  )(function* (input) {
    const mailbox =
      input.postboxId !== undefined
        ? yield* store.getMailboxByPostboxId(input.postboxId)
        : yield* store.getMailboxByOwnerThreadId(input.ownerThreadId);
    if (mailbox === null) {
      return yield* new AgentCityError({
        code: "not_found",
        message: `No mailbox is configured for thread ${input.ownerThreadId}. Call \`t3_mailbox\` with \`action: "setup"\` first.`,
      });
    }

    const instructions = input.instructions.trim();
    if (instructions.length === 0) {
      return yield* new AgentCityError({
        code: "invalid_request",
        message: "Postbox instruction update requires non-empty instructions.",
      });
    }

    if (input.requestId !== undefined) {
      const existing = instructionRequests.get(input.requestId);
      if (existing !== undefined) {
        if (existing.postboxId !== mailbox.postboxId || existing.instructions !== instructions) {
          return yield* new AgentCityError({
            code: "invalid_request",
            message: "clientRequestId conflict: already used for a different instruction update.",
          });
        }
        return {
          postboxId: mailbox.postboxId,
          baseThreadId: mailbox.baseThreadId,
          ownerThreadId: mailbox.ownerThreadId,
          replayed: true,
        };
      }
      instructionRequests.set(input.requestId, {
        postboxId: mailbox.postboxId,
        instructions,
      });
    }

    // Start immediately so this instruction queues on baseThreadLock's FIFO semaphore
    // before returning, while yielding before the turn executes so callers never block.
    yield* withoutParentSpan(
      baseThreadLock
        .withLock(
          mailbox.baseThreadId,
          Effect.yieldNow.pipe(
            Effect.andThen(
              Effect.gen(function* () {
                const latestMailbox =
                  (yield* store.getMailboxByPostboxId(mailbox.postboxId)) ?? mailbox;
                const baseTurn = yield* runBasePostboxTurnWithFallback({
                  mailbox: latestMailbox,
                  text: buildPostboxInstructionUpdateText({ instructions }),
                });
                yield* store.appendMailboxInstruction({
                  postboxId: latestMailbox.postboxId,
                  instruction: instructions,
                  baseForkRunId: baseTurn.runId,
                  now: yield* nowIsoEffect,
                });
                yield* notifyPostboxOwner(latestMailbox.ownerThreadId);
              }),
            ),
          ),
        )
        .pipe(
          Effect.catchCause((cause) =>
            Cause.hasInterruptsOnly(cause)
              ? Effect.void
              : Effect.logWarning("Async postbox instruction update failed", {
                  postboxId: mailbox.postboxId,
                  baseThreadId: mailbox.baseThreadId,
                  ownerThreadId: mailbox.ownerThreadId,
                  cause,
                }),
          ),
        ),
    ).pipe(Effect.forkIn(scope, { startImmediately: true }));

    return {
      postboxId: mailbox.postboxId,
      baseThreadId: mailbox.baseThreadId,
      ownerThreadId: mailbox.ownerThreadId,
      replayed: false,
    };
  });

  const enqueueMailboxMessage: AgentCityServiceShape["enqueueMailboxMessage"] = Effect.fn(
    "AgentCityService.enqueueMailboxMessage",
  )(function* (input, options) {
    const toThreadIdLower = input.toThreadId.toLowerCase();
    if (toThreadIdLower.startsWith("postbox-triage:")) {
      const targetShell = yield* threads
        .getThreadShell(input.toThreadId)
        .pipe(Effect.orElseSucceed(() => null));
      const parentId = targetShell?.lineage.parentThreadId ?? null;
      const triageMailbox =
        parentId !== null ? yield* store.getMailboxByBaseThreadId(parentId) : null;
      const hint =
        triageMailbox !== null
          ? ` Send to the owning thread ${triageMailbox.ownerThreadId} with normal \`t3_thread_send\` instead.`
          : " Send to the owning thread with normal `t3_thread_send` instead.";
      return yield* new AgentCityError({
        code: "invalid_request",
        message: `Cannot send mailbox mail to ephemeral postbox triage fork ${input.toThreadId}.${hint}`,
      });
    }

    const mailboxByBase = yield* store.getMailboxByBaseThreadId(input.toThreadId);
    if (mailboxByBase === null && toThreadIdLower.startsWith("postbox-base:")) {
      return yield* new AgentCityError({
        code: "invalid_request",
        message: `Postbox base thread ${input.toThreadId} has no registered mailbox. Send to the owning thread with normal \`t3_thread_send\` instead.`,
      });
    }

    const resolvedMailbox =
      mailboxByBase ??
      (yield* store.getMailboxByOwnerThreadId(input.toThreadId)) ??
      (input.postboxId !== undefined ? yield* store.getMailboxByPostboxId(input.postboxId) : null);

    if (resolvedMailbox === null || !resolvedMailbox.enabled) {
      return yield* new AgentCityError({
        code: "not_found",
        message: `No enabled postbox is configured for thread ${input.toThreadId}.`,
      });
    }

    const ownerThreadId = resolvedMailbox.ownerThreadId;
    const ownerShell = yield* threads
      .getThreadShell(ownerThreadId)
      .pipe(Effect.mapError(mapError("not_found", "Could not read recipient thread")));
    if (ownerShell === null || ownerShell.deletedAt !== null) {
      return yield* new AgentCityError({
        code: "not_found",
        message: `Recipient thread ${ownerThreadId} was not found.`,
      });
    }

    const messageId = input.messageId ?? MailboxMessageId.make(yield* newUuid);

    return yield* messageEnqueueLock.withLock(
      messageId,
      Effect.gen(function* () {
        const existing = yield* store.getMailboxMessage(messageId);
        if (existing !== null) {
          if (existing.toThreadId !== ownerThreadId || existing.rawBody !== input.body) {
            return yield* new AgentCityError({
              code: "invalid_request",
              message: "clientRequestId conflict: already used for a different message.",
            });
          }
          return {
            messageId: existing.id,
            postboxId: existing.postboxId,
            ownerThreadId: existing.toThreadId,
            replayed: true,
          };
        }

        const fromShell =
          input.fromThreadId !== undefined && input.fromThreadId !== null
            ? yield* threads
                .getThreadShell(input.fromThreadId)
                .pipe(Effect.orElseSucceed(() => null))
            : null;
        const fromLabel = input.externalSource ?? fromShell?.title ?? input.fromThreadId ?? "agent";

        const route = yield* store.findRouteForRecipient(ownerThreadId, resolvedMailbox.postboxId);
        const city =
          input.cityId !== undefined && input.cityId !== null
            ? yield* store.getCityById(input.cityId)
            : resolvedMailbox.cityId !== null
              ? yield* store.getCityById(resolvedMailbox.cityId)
              : route?.cityId !== undefined && route.cityId !== null
                ? yield* store.getCityById(route.cityId)
                : yield* store.getCityByThreadId(ownerThreadId);

        const createdAt = yield* nowIsoEffect;
        const inserted = yield* store.insertMailboxMessage({
          id: messageId,
          postboxId: resolvedMailbox.postboxId,
          cityId: city?.id ?? null,
          fromThreadId: input.fromThreadId ?? null,
          externalSource: input.externalSource ?? null,
          toThreadId: ownerThreadId,
          subject: input.subject ?? null,
          rawBody: input.body,
          senderTitle: fromLabel,
          attemptedSteer: input.attemptedSteer === true,
          compactSummary: null,
          createdAt,
        });

        yield* notifyPostboxOwner(ownerThreadId);

        // Start immediately so runForkedPostboxTriage queues onto baseThreadLock behind any
        // prior instruction update, then yields before forking so callers return immediately.
        yield* withoutParentSpan(
          runForkedPostboxTriage({
            mailbox: resolvedMailbox,
            message: inserted,
            ownerShell,
            fromLabel,
            environmentId: options?.environmentId,
            ...(input.busyForkStrategy === undefined
              ? {}
              : { busyForkStrategy: input.busyForkStrategy }),
            ...(input.busyForkPolicy === undefined ? {} : { busyForkPolicy: input.busyForkPolicy }),
          }).pipe(
            Effect.asVoid,
            Effect.catchCause((cause) =>
              Cause.hasInterruptsOnly(cause)
                ? Effect.void
                : Effect.gen(function* () {
                    const reason = `Postbox triage failed: ${Cause.pretty(cause).slice(0, 500)}`;
                    yield* Effect.logWarning("Async postbox triage failed", {
                      messageId: inserted.id,
                      postboxId: resolvedMailbox.postboxId,
                      ownerThreadId,
                      cause,
                    });
                    const latest = yield* store
                      .getMailboxMessage(inserted.id)
                      .pipe(Effect.orElseSucceed(() => null));
                    if (latest !== null && latest.triageAction === null) {
                      const now = yield* nowIsoEffect;
                      yield* store
                        .updateMailboxTriage({
                          id: inserted.id,
                          triageAction: "withhold",
                          triageSummary: "Postbox triage failed; message retained in mailbox.",
                          triageReason: reason,
                          deliveredAt: null,
                          deliveredRunId: null,
                          compactSummary:
                            latest.compactSummary ??
                            "Postbox triage failed and message was held for review.",
                          steered: false,
                          deliveryMethod: "withheld",
                          status: "held",
                          deliveryMode: "held",
                          senderTitle: fromLabel,
                          quotedSpans: [],
                          actions: [
                            {
                              kind: "decision",
                              label: "Triage failed; held in mailbox",
                              detail: reason,
                              status: "failed",
                            },
                          ],
                          updatedAt: now,
                        })
                        .pipe(Effect.ignore);
                      yield* notifyPostboxOwner(ownerThreadId).pipe(Effect.ignore);
                    }
                  }),
            ),
          ),
        ).pipe(Effect.forkIn(scope, { startImmediately: true }));

        return {
          messageId: inserted.id,
          postboxId: resolvedMailbox.postboxId,
          ownerThreadId,
          replayed: false,
        };
      }),
    );
  });

  return AgentCityService.of({
    createCity,
    getCity,
    listCities,
    setupMailbox,
    getMailboxStatus,
    instructMailbox,
    enqueueMailboxInstruction,
    enqueueMailboxMessage,
    sendThroughPostbox,
    executeMailboxTriageAction,
    readMailboxMessage,
    listMailboxMessages,
    browseMailboxMessages,
    searchMailboxMessages,
    getActiveTriageSession,
    routeUserMessage,
    getPostboxState,
    subscribePostboxState,
    listPostboxBaseThreadMap,
    observeTriageTurnItem,
  });
});

export const layer = Layer.effect(AgentCityService, make);
