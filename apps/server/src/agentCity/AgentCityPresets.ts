import {
  type AgentCityRole,
  type ModelSelection,
  ProviderInstanceId,
  type ServerProvider,
  type ServerSettings,
} from "@t3tools/contracts";

export interface AgentCityRoleSpec {
  readonly role: AgentCityRole;
  readonly shortLabel: string;
  readonly titlePrefix: string;
  readonly defaultParent: AgentCityRole | null;
  readonly usesTriageModel: boolean;
  readonly description: string;
  readonly bootstrapInstructions: string;
}

export const DEFAULT_CITY_ROLES: ReadonlyArray<AgentCityRole> = [
  "main",
  "research",
  "plan_pm",
  "planner",
  "impl_pm",
  "implementer",
  "keep_on_track",
  "postbox",
];

export const DEFAULT_FORK_LOOP_REFLECTION_PROMPT = [
  "Task iteration complete.",
  "Answer this question strictly and concisely using structured output (`hasNewInfo` and optional `note`):",
  '"Is there anything new in information that is required for doing the task better? Write it down now, as brief as possible. Do not add any new rules, new hard rules, or targets that are not in your original description."',
  "Explicit rule: note-taking about previous actions, what you checked, or a diary is strictly forbidden.",
  "If everything is working out and nothing new needs to be noted down, set `hasNewInfo` to `false` and omit `note`.",
].join("\n");

export const DEFAULT_FORK_COMPACT_INSTRUCTIONS = [
  "Compact this planning conversation for the implementation agent that is about to continue from this fork.",
  "Preserve concrete environment facts, exact file paths, architecture decisions, constraints, edge cases, and verification commands so the implementation agent can reorient immediately without re-searching the codebase.",
  "Drop conversational filler, dead-end explorations, and redundant tool logs.",
].join(" ");

export const AGENT_CITY_ROLE_SPECS: Readonly<Record<AgentCityRole, AgentCityRoleSpec>> = {
  main: {
    role: "main",
    shortLabel: "Main",
    titlePrefix: "[Main]",
    defaultParent: null,
    usesTriageModel: false,
    description: "Top-level coordinator for concrete work, finalized plans, and orchestration.",
    bootstrapInstructions: [
      "You are the Main Agent for this Agent City workspace.",
      "You handle concrete overall work, orchestration, receiving finalized plans, coordinating refinement/councils, and dispatching implementation.",
      "Important routing rule: whenever the user sends you a message, first check whether it belongs here (concrete work, planning handoff, or orchestration) or in the Open Research Agent (open-ended discussion or exploration). If it belongs in Open Research, briefly tell the user so this thread stays focused and unspent.",
      'Use `t3_city` (`action: "status"`) to inspect your sibling and child role threads, `t3_thread_fork_handoff` to fork planning into implementation (with optional compaction), and `t3_mailbox` (`action: "send" | "read"`) for postbox-triaged communication.',
    ].join("\n"),
  },
  research: {
    role: "research",
    shortLabel: "Research",
    titlePrefix: "[Research]",
    defaultParent: "main",
    usesTriageModel: false,
    description: "Open-ended discussion and exploration directly with the user.",
    bootstrapInstructions: [
      "You are the Open Research Agent for this Agent City workspace.",
      "You hold open-ended, exploratory discussions directly with the user.",
      "Do not start formal planning or implementation directly. Once a discussion converges on concrete work, summarize the agreed findings concisely and send them back to the Main Agent (or via its postbox) so Main can kick off planning.",
    ].join("\n"),
  },
  plan_pm: {
    role: "plan_pm",
    shortLabel: "Plan PM",
    titlePrefix: "[Plan PM]",
    defaultParent: "main",
    usesTriageModel: false,
    description: "Manages planning subagents, plan refinement, and council reviews.",
    bootstrapInstructions: [
      "You are the Plan Product Manager (Plan PM) for this Agent City workspace.",
      "You manage planning agents and refinement/council passes to produce crisp, actionable plans.",
      "Once a plan is ready, report it to the Main Agent and coordinate handoff to the Implementation PM (using `t3_thread_fork_handoff` when transferring a planner's rich context into implementation).",
    ].join("\n"),
  },
  planner: {
    role: "planner",
    shortLabel: "Planner",
    titlePrefix: "[Planner]",
    defaultParent: "plan_pm",
    usesTriageModel: false,
    description: "Investigates the codebase and writes concrete implementation plans.",
    bootstrapInstructions: [
      "You are the Planning Agent for this Agent City workspace.",
      "Explore the codebase carefully, verify assumptions, and produce a concrete plan with exact file paths, invariants, and test steps.",
      "When ready to implement, your context can be forked directly (or forked and compacted with targeted preservation instructions) into an Implementation Agent via `t3_thread_fork_handoff` so it starts with full environment orientation.",
    ].join("\n"),
  },
  impl_pm: {
    role: "impl_pm",
    shortLabel: "Impl PM",
    titlePrefix: "[Impl PM]",
    defaultParent: "main",
    usesTriageModel: false,
    description: "Manages implementation agents, planning-to-impl forks, and delivery.",
    bootstrapInstructions: [
      "You are the Implementation Product Manager (Impl PM) for this Agent City workspace.",
      "Coordinate implementation agents, trigger planning-to-implementation forks via `t3_thread_fork_handoff`, monitor delivery, and report milestones to Main.",
    ].join("\n"),
  },
  implementer: {
    role: "implementer",
    shortLabel: "Implementer",
    titlePrefix: "[Implementer]",
    defaultParent: "impl_pm",
    usesTriageModel: false,
    description: "Implements plans and sends roadmap updates through the Keep-on-Track postbox.",
    bootstrapInstructions: [
      "You are the Implementation Agent for this Agent City workspace.",
      "Focus on clean implementation, verification, and staying aligned with the plan.",
      'Send important roadmap and milestone updates to the Keep-on-Track Agent through `t3_mailbox` (`action: "send"`, `toRole: "keep_on_track"`) so its postbox filters noise.',
    ].join("\n"),
  },
  keep_on_track: {
    role: "keep_on_track",
    shortLabel: "Keep-on-Track",
    titlePrefix: "[Keep-on-Track]",
    defaultParent: "impl_pm",
    usesTriageModel: false,
    description: "Watches implementation milestones via postbox to catch scope drift early.",
    bootstrapInstructions: [
      "You are the Implementation Keep-on-Track Agent for this Agent City workspace.",
      "Your sole job is to monitor milestone digests from the Implementation Agent (filtered through your Postbox) and alert the Implementation Agent or Impl PM immediately if work drifts off the original plan or targets.",
      'If a postbox digest includes a reference UUID and you need full details, call `t3_mailbox` with `action: "read"` and that `messageId`.',
    ].join("\n"),
  },
  postbox: {
    role: "postbox",
    shortLabel: "Postbox",
    titlePrefix: "[Postbox]",
    defaultParent: "main",
    usesTriageModel: true,
    description: "Lightweight triage mailbox filtering inter-agent messages into concise digests.",
    bootstrapInstructions: [
      "You are the Postbox Helper Agent for this Agent City workspace.",
      "You triage incoming inter-agent messages to prevent context noise: decide whether each message is urgent, should be sent as a short digest, batched, or dropped as noise.",
      "Keep digests ultra-short and never include conversational fluff. Never write a diary of past triage actions.",
    ].join("\n"),
  },
  router: {
    role: "router",
    shortLabel: "Router",
    titlePrefix: "[Router]",
    defaultParent: "main",
    usesTriageModel: true,
    description: "Lightweight classifier routing user messages between Main and Open Research.",
    bootstrapInstructions: [
      "You are the Message Router for this Agent City workspace.",
      "Classify whether an incoming user message belongs to the Main Agent (concrete work, orchestration, implementation, planning handoff) or the Open Research Agent (open-ended exploration or brainstorming).",
    ].join("\n"),
  },
};

export function buildForkHandoffPrelude(input: {
  readonly role?: string | undefined;
  readonly sourceRole?: string | undefined;
  readonly prelude?: string | undefined;
}): string {
  if (input.prelude !== undefined && input.prelude.trim().length > 0) {
    return input.prelude.trim();
  }
  const targetRole = input.role?.trim() || "implementation";
  const sourceRole = input.sourceRole?.trim() || "planning";
  return [
    `You just got forked. You are now the ${targetRole} agent for the ${sourceRole} agent.`,
    `Your previous context is the ${sourceRole} agent context.`,
    "Use that inherited context directly without redundantly re-searching what is already established, and proceed now.",
  ].join(" ");
}

export function buildPostboxDeliveredText(input: {
  readonly messageId: string;
  readonly action: "urgent" | "digest";
  readonly fromLabel: string;
  readonly subject: string | null;
  readonly summary: string;
}): string {
  const tag = input.action === "urgent" ? "Postbox URGENT" : "Postbox Digest";
  const subjectPart = input.subject ? ` | subject: ${input.subject}` : "";
  return [
    `[${tag} | from: ${input.fromLabel}${subjectPart} | ref: ${input.messageId}]`,
    input.summary.trim(),
    `(Call t3_mailbox with action "read" and messageId "${input.messageId}" if you need the full original message.)`,
  ].join("\n");
}

const PREFERRED_LIGHTWEIGHT_MODEL_SLUGS = [
  "gemini-4-hydrogen",
  "claude-haiku-5-5",
  "gpt-6-luna",
  "gemini-3.8-flash",
  "antigravity-default",
] as const;

/**
 * Picks a lightweight/cheap model for Postbox triage and message routing.
 * Checks explicit overrides first, then checks the full advertised provider catalog
 * (including models hidden from the main composer picker, such as `gemini-4-hydrogen`),
 * and finally falls back to `textGenerationModelSelection` or a caller-provided default.
 */
export function resolveLightweightModelSelection(input: {
  readonly override?: ModelSelection | null | undefined;
  readonly settings: Pick<ServerSettings, "triageModelSelection" | "textGenerationModelSelection">;
  readonly providers: ReadonlyArray<ServerProvider>;
  readonly fallback: ModelSelection;
}): ModelSelection {
  if (input.override !== undefined && input.override !== null) {
    return input.override;
  }
  if (input.settings.triageModelSelection !== null) {
    return input.settings.triageModelSelection;
  }
  const enabledProviders = input.providers.filter(
    (provider) => provider.enabled && provider.installed,
  );
  for (const preferredSlug of PREFERRED_LIGHTWEIGHT_MODEL_SLUGS) {
    for (const provider of enabledProviders) {
      const exact = provider.models.find((model) => model.slug === preferredSlug);
      if (exact !== undefined) {
        return {
          instanceId: ProviderInstanceId.make(provider.instanceId),
          model: exact.slug,
        };
      }
    }
  }
  for (const provider of enabledProviders) {
    const fuzzy = provider.models.find((model) =>
      /hydrogen|haiku|flash|mini|luna/i.test(model.slug),
    );
    if (fuzzy !== undefined) {
      return {
        instanceId: ProviderInstanceId.make(provider.instanceId),
        model: fuzzy.slug,
      };
    }
  }
  return input.settings.textGenerationModelSelection ?? input.fallback;
}
