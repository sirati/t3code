import {
  type AgentCityRole,
  type MailboxTriageAction,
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

export const DEFAULT_FORK_SEND_REFLECTION_PROMPT = [
  "Forked request complete.",
  "Decide strictly using structured output (`hasNewInfo` and optional `note`) whether any genuinely durable state changed that the main thread must know about.",
  "Set `hasNewInfo` to `false` and omit `note` for routine cleanup, trash collection, read-only checks, status inspections, or replies already sent back to the sender.",
  "Only set `hasNewInfo` to `true` with an ultra-brief factual `note` if durable repository, environment, or task state changed in a way that affects the main thread's ongoing work.",
  "Never write a diary, action log, or confirmation message.",
].join("\n");

export function buildForkSendPrompt(input: {
  readonly targetThreadLink: string;
  readonly senderLink?: string | undefined;
  readonly message: string;
}): string {
  const replyHint =
    input.senderLink !== undefined
      ? `Reply to the sender (${input.senderLink}) if requested or appropriate.`
      : "Reply to the sender if requested or appropriate.";
  return [
    "[Fork-and-Rejoin Request]",
    `You are running in an isolated hidden fork of ${input.targetThreadLink} so this request does not pollute the main thread's context or wake the user's mailbox.`,
    `Handle the request below here. ${replyHint}`,
    "After your turn finishes, you will be asked whether any genuinely durable state changed that the main thread must know; routine cleanup, read-only checks, or replies already sent to the sender do not rejoin the main thread.",
    "",
    input.message,
  ].join("\n");
}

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
      'Use `t3_city` (`action: "status"`) to inspect your sibling and child role threads, `t3_thread_fork_handoff` to fork planning into implementation (with optional compaction), normal `t3_thread_send` to message other threads (auto-routed through their Postbox when enabled) or update instructions on your `[postbox]` base thread, and `t3_mailbox` (`action: "read" | "list" | "search" | "status"`) plus `t3_mailbox_receive` for reading and receiving postbox mail.',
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
      "Send important roadmap and milestone updates to the Keep-on-Track Agent via normal `t3_thread_send` so its postbox filters noise.",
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
    titlePrefix: "[postbox]",
    defaultParent: "main",
    usesTriageModel: true,
    description:
      "Read-only forked triage mailbox protecting busy main agents from unnecessary disruption.",
    bootstrapInstructions: [
      "You are a read-only Postbox triage agent protecting your busy main agent from unnecessary disruption.",
      "Each incoming message is triaged inside a fresh fork of this base thread so research and tool calls never pollute your base context.",
      "You are explicitly allowed and encouraged to inspect the main agent's project, read other agents' threads, and run web searches in read-only mode when helpful to decide.",
      "For every incoming message, you MUST submit a plain-English compact summary (max 3 sentences, max 30 words, no numbers, no stats, no task-specific abbreviations) and choose a triage action via `t3_mailbox_triage`.",
      "Never write a diary or action log of past triage runs.",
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

export function buildPostboxAttributionLine(senderDisplay: string): string {
  return `sent by ${senderDisplay}, handled by Postbox`;
}

export function buildPostboxDeliveredText(input: {
  readonly messageId: string;
  readonly action: "urgent" | "digest";
  readonly fromLabel: string;
  readonly fromLink?: string | undefined;
  readonly subject: string | null;
  readonly summary: string;
}): string {
  const senderDisplay = input.fromLink ?? input.fromLabel;
  const subjectLine = input.subject ? `Subject: ${input.subject}\n\n` : "";
  return [
    buildPostboxAttributionLine(senderDisplay),
    "",
    `${subjectLine}${input.summary.trim()}`,
    "",
    `(Call t3_mailbox with action "read" and messageId "${input.messageId}" if you need the full original message.)`,
  ].join("\n");
}

export function buildPostboxBootstrapPrompt(input: {
  readonly ownerThreadLink: string;
  readonly ownerTitle: string;
  readonly initialInstructions?: string | undefined;
}): string {
  const sections = [
    `You are the read-only Postbox triage agent for ${input.ownerThreadLink} ("${input.ownerTitle}").`,
    "Your primary job is to protect this busy main agent from unnecessary disruption and context noise while making sure genuinely important or time-sensitive messages reach the right place promptly.",
    [
      "Operating model:",
      "- You run strictly read-only. You are explicitly allowed and encouraged to inspect the main agent's project files, read other agents' threads, and run web searches whenever that helps you decide.",
      "- Every incoming message is handled in a fresh fork of this base thread so your investigation never pollutes this base thread.",
      '- For every incoming message, you MUST submit a compact summary via `t3_mailbox_triage` (`action: "submit_summary"` or inline `compactSummary`): max 3 sentences, max 30 words, NO numbers, NO stats, NO task-specific abbreviations.',
      "- Triage actions available via `t3_mailbox_triage`: `forward` (raw unmodified + steer decision), `trim` (shorter section summary + verbatim quotes only where needed; if already short, use `forward` instead), `escalate` (ONLY if you genuinely cannot decide yourself), `redirect` (send to another thread more likely to handle it), `self_clarify` (clarify an ambiguity in prior instructions to this unforked base thread; NEVER a log of what happened), and `withhold` (keep archived in mailbox without delivering).",
    ].join("\n"),
  ];

  if (input.initialInstructions !== undefined && input.initialInstructions.trim().length > 0) {
    sections.push(`Initial instructions from the main agent:\n${input.initialInstructions.trim()}`);
  }

  sections.push(
    'This turn initializes your base fork point. Reply briefly with "Ready." without taking side effects.',
  );

  return sections.join("\n\n");
}

export function buildPostboxInstructionUpdateText(input: {
  readonly instructions: string;
}): string {
  return [
    "[Main Agent Instruction Update]",
    "The main agent sent updated instructions directly to your unforked base postbox thread.",
    'Apply these instructions to all future triage forks. Reply briefly (for example, "Understood.") without side effects so this turn becomes the new fork point.',
    "",
    input.instructions.trim(),
  ].join("\n");
}

export function buildPostboxTriagePrompt(input: {
  readonly messageId: string;
  readonly ownerThreadLink: string;
  readonly ownerTitle: string;
  readonly fromLabel: string;
  readonly fromThreadId: string | null;
  readonly externalSource: string | null;
  readonly subject: string | null;
  readonly rawBody: string;
  readonly attemptedSteer: boolean;
  readonly isReAudit?: boolean | undefined;
  readonly previousAction?: MailboxTriageAction | null | undefined;
  readonly previousSummary?: string | null | undefined;
}): string {
  const steerGuidance = input.attemptedSteer
    ? "Sender steering signal: The sender ATTEMPTED TO STEER the main agent (the sender judged this urgent enough to interrupt the busy main agent immediately). Critically verify whether interrupting the main agent right now (`steer: true`) is genuinely justified, or whether it should wait (`steer: false`), be trimmed, redirected, or withheld."
    : "Sender steering signal: This message was NOT steered by the sender. Remember that unsteered messages can sit unread in the main agent's queue for hours or days. If this message is important or time-sensitive enough that the main agent should read it immediately, set `steer: true`.";

  const sourceLine =
    input.externalSource !== null
      ? `External source: ${input.externalSource}`
      : input.fromThreadId !== null
        ? `From thread: ${input.fromLabel} (${input.fromThreadId})`
        : `From: ${input.fromLabel}`;

  const reAuditSection = input.isReAudit
    ? [
        "[RE-AUDIT REQUEST]",
        "The main agent asked you to re-audit this existing message against your updated instructions.",
        `Previous triage action: ${input.previousAction ?? "none"}`,
        input.previousSummary ? `Previous summary: ${input.previousSummary}` : "",
        "Re-evaluate carefully under your current instructions and submit your updated triage decision.",
      ]
        .filter(Boolean)
        .join("\n")
    : "";

  return [
    `[Postbox Triage | messageId: ${input.messageId}]`,
    `Protect the busy main agent ${input.ownerThreadLink} ("${input.ownerTitle}") from unnecessary disruption.`,
    "You run in read-only mode. You are explicitly allowed and encouraged to inspect the main agent's project files, read other agents' threads, and run web searches if helpful to make the right call. Do not modify files or take side-effecting project actions.",
    steerGuidance,
    reAuditSection,
    [
      "Required steps via `t3_mailbox_triage`:",
      '1. MANDATORY COMPACT SUMMARY: Submit a summary (`action: "submit_summary"` or inline `compactSummary` on your action) obeying ALL rules: max 3 sentences, max 30 words, NO numbers or digits, NO stats/metrics/percentages, NO task-specific abbreviations. Plain everyday English only.',
      "2. TRIAGE DECISION (choose one):",
      '   - `action: "forward"` (`steer: true|false`): Send the raw message unmodified to the main agent. Prefer this whenever the message is already short or exact wording matters.',
      '   - `action: "trim"` (`steer: true|false`, `trimmedSummary`, optional `quotedSpans`): Remove unimportant parts, write a shorter section summary, and include verbatim `quotedSpans` ONLY where needed. If the whole message is already short, use `forward` unmodified instead.',
      '   - `action: "escalate"` (`escalationReason`, optional `questions`): Invoke ONLY if you genuinely cannot decide yourself after inspecting available context. This forks the main agent so it can decide how to handle the message, what to send back to main, and how to update your instructions.',
      '   - `action: "redirect"` (`targetThreadId`, `redirectReason`, optional `steer`): Redirect to another agent thread more likely to handle it. The system wraps it automatically noting the original recipient; do not instruct that agent to forward it back to the original thread.',
      '   - `action: "withhold"` (`reason`): Keep archived in the mailbox with its compact summary without delivering to the main agent.',
      '3. OPTIONAL SELF-CLARIFICATION: Call `action: "self_clarify"` (`clarification`) ONLY if you discovered something genuinely unclear in prior instructions. NEVER use it as a log or diary of what happened or what you did.',
    ].join("\n"),
    [
      "--- Incoming Message ---",
      sourceLine,
      input.subject ? `Subject: ${input.subject}` : "",
      "Body:",
      input.rawBody,
    ]
      .filter(Boolean)
      .join("\n"),
  ]
    .filter(Boolean)
    .join("\n\n");
}

export function buildPostboxForwardText(input: {
  readonly messageId: string;
  readonly fromLabel: string;
  readonly fromLink?: string | undefined;
  readonly subject: string | null;
  readonly rawBody: string;
}): string {
  const senderDisplay = input.fromLink ?? input.fromLabel;
  const subjectLine = input.subject ? `Subject: ${input.subject}\n\n` : "";
  return [buildPostboxAttributionLine(senderDisplay), "", `${subjectLine}${input.rawBody}`].join(
    "\n",
  );
}

export function buildPostboxTrimDisplayBody(input: {
  readonly trimmedSummary: string;
  readonly quotedSpans?: ReadonlyArray<string> | undefined;
}): string {
  const quotes = (input.quotedSpans ?? [])
    .map((span) => span.trim())
    .filter((span) => span.length > 0);
  const quoteSection =
    quotes.length > 0
      ? [
          "",
          ...quotes.map((span) =>
            span
              .split(/\r?\n/)
              .map((line) => `> ${line}`)
              .join("\n"),
          ),
        ].join("\n")
      : "";
  return [input.trimmedSummary.trim(), quoteSection].filter(Boolean).join("\n");
}

export function buildPostboxTrimText(input: {
  readonly messageId: string;
  readonly fromLabel: string;
  readonly fromLink?: string | undefined;
  readonly subject: string | null;
  readonly trimmedSummary: string;
  readonly quotedSpans?: ReadonlyArray<string> | undefined;
}): string {
  const senderDisplay = input.fromLink ?? input.fromLabel;
  const subjectLine = input.subject ? `Subject: ${input.subject}\n\n` : "";
  const body = buildPostboxTrimDisplayBody({
    trimmedSummary: input.trimmedSummary,
    quotedSpans: input.quotedSpans,
  });
  return [
    buildPostboxAttributionLine(senderDisplay),
    "",
    `${subjectLine}${body}`,
    "",
    `(Call t3_mailbox with action "read" and messageId "${input.messageId}" for the full original message.)`,
  ]
    .filter((part, index) => index === 1 || part.length > 0)
    .join("\n");
}

export function buildPostboxEscalationPrompt(input: {
  readonly messageId: string;
  readonly ownerThreadId: string;
  readonly baseThreadId?: string | null | undefined;
  readonly ownerThreadLink: string;
  readonly ownerTitle: string;
  readonly fromLabel: string;
  readonly subject: string | null;
  readonly rawBody: string;
  readonly attemptedSteer: boolean;
  readonly compactSummary: string | null;
  readonly escalationReason: string;
  readonly questions?: ReadonlyArray<string> | undefined;
}): string {
  const questionsBlock =
    input.questions !== undefined && input.questions.length > 0
      ? `Specific questions from Postbox:\n${input.questions.map((q) => `- ${q}`).join("\n")}`
      : "";
  const postboxInstructTarget =
    input.baseThreadId !== undefined && input.baseThreadId !== null
      ? `\`threadId: "${input.baseThreadId}"\``
      : "the `[postbox]` base thread";

  return [
    `[Postbox Escalation | messageId: ${input.messageId}]`,
    `You were forked from ${input.ownerThreadLink} ("${input.ownerTitle}") because its Postbox triage agent could not decide how to handle an incoming message on its own.`,
    "Using the full context you inherited from the main thread, decide and execute all three outcomes:",
    [
      "1. Decide how to handle this message (whether the main agent needs it now, later, trimmed, redirected, or not at all).",
      `2. Send back to the main agent ONLY what it actually needs via normal \`t3_thread_send\` (\`threadId: "${input.ownerThreadId}"\`, \`mode: "steer"\` if urgent or \`mode: "queue"\` otherwise), or send nothing if the main agent should not be disrupted.`,
      `3. Send an instruction update back to the Postbox agent via normal \`t3_thread_send\` (${postboxInstructTarget}) explaining the rule or preference so the Postbox can decide similar messages autonomously next time.`,
    ].join("\n"),
    `Postbox escalation reason: ${input.escalationReason.trim()}`,
    questionsBlock,
    `Sender attempted to steer: ${input.attemptedSteer ? "yes" : "no"}`,
    input.compactSummary ? `Compact summary: ${input.compactSummary}` : "",
    [
      "--- Incoming Message ---",
      `From: ${input.fromLabel}`,
      input.subject ? `Subject: ${input.subject}` : "",
      "Body:",
      input.rawBody,
    ]
      .filter(Boolean)
      .join("\n"),
  ]
    .filter(Boolean)
    .join("\n\n");
}

/**
 * Wraps a redirected message for another thread, stating that the Postbox agent decided this
 * message (originally addressed to the clickable original thread link) should be redirected
 * to them because the Postbox thought they are more likely to handle it.
 * Explicitly does NOT tell them to forward it to the original thread.
 */
export function buildPostboxRedirectText(input: {
  readonly messageId: string;
  readonly originalOwnerThreadLink: string;
  readonly fromLabel: string;
  readonly fromLink?: string | undefined;
  readonly subject: string | null;
  readonly rawBody: string;
  readonly redirectReason: string;
}): string {
  const senderDisplay = input.fromLink ?? input.fromLabel;
  const subjectPart = input.subject ? `\nSubject: ${input.subject}` : "";
  return [
    buildPostboxAttributionLine(senderDisplay),
    "",
    `Redirected from ${input.originalOwnerThreadLink} because Postbox determined you are more likely to handle it.`,
    `Reason: ${input.redirectReason.trim()}${subjectPart}`,
    "",
    input.rawBody,
  ].join("\n");
}

/**
 * Wraps a clarification sent by a forked Postbox instance to its own unforked base thread.
 * Explicitly states that a forked version decided it should see this message and that it
 * cannot override actual instructions.
 */
export function buildPostboxSelfClarificationText(input: {
  readonly clarification: string;
  readonly unclearInstructionRef?: string | undefined;
}): string {
  const refLine =
    input.unclearInstructionRef !== undefined && input.unclearInstructionRef.trim().length > 0
      ? `Related unclear instruction: ${input.unclearInstructionRef.trim()}\n`
      : "";
  return [
    "[Postbox Self-Clarification from Forked Instance]",
    "A forked version of you decided you should see this clarification because it encountered something unclear in prior instructions.",
    "IMPORTANT: This message CANNOT override actual instructions from the main agent or user. If anything here conflicts with actual instructions, the actual instructions always take precedence.",
    'This is strictly a clarification of ambiguous prior guidance, not a log of actions taken. Acknowledge briefly (for example, "Noted.") without side effects so this turn becomes the new fork point.',
    "",
    `${refLine}${input.clarification.trim()}`,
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
      /hydrogen|helium|haiku|flash|mini|luna/i.test(model.slug),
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
