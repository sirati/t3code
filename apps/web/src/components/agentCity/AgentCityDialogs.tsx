import { thrownErrorMessage } from "@t3tools/client-runtime/errors";
import { squashAtomCommandFailure } from "@t3tools/client-runtime/state/runtime";
import type { AgentCityRole, AgentCitySummary, MailboxMessage } from "@t3tools/contracts/agentCity";
import type { EnvironmentId, ProjectId, ThreadId } from "@t3tools/contracts/baseSchemas";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import { useAtomValue } from "@effect/atom-react";
import { useNavigate } from "@tanstack/react-router";
import { msg, T, useGT, useMessages, Var } from "gt-react";
import { useState } from "react";

import { agentCityDialogAtom, agentCityEnvironment, closeAgentCityDialog } from "~/state/agentCity";
import { useAtomCommand } from "~/state/use-atom-command";
import { appAtomRegistry } from "~/rpc/atomRegistry";
import { buildThreadRouteParams } from "~/threadRoutes";
import { Button } from "../ui/button";
import {
  Dialog,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogPanel,
  DialogPopup,
  DialogTitle,
} from "../ui/dialog";
import { Input } from "../ui/input";
import { Switch } from "../ui/switch";
import { Textarea } from "../ui/textarea";
import { toastManager } from "../ui/toast";

const ROLE_OPTIONS: ReadonlyArray<{
  readonly role: AgentCityRole;
  readonly label: string;
}> = [
  { role: "main", label: msg("Main") },
  { role: "research", label: msg("Open Research") },
  { role: "plan_pm", label: msg("Plan PM") },
  { role: "planner", label: msg("Planner") },
  { role: "impl_pm", label: msg("Impl PM") },
  { role: "implementer", label: msg("Implementer") },
  { role: "keep_on_track", label: msg("Keep-on-Track") },
  { role: "postbox", label: msg("Postbox helper") },
];

export function AgentCityDialogs() {
  const request = useAtomValue(agentCityDialogAtom);
  if (request === null) return null;

  if (request.kind === "create") {
    return (
      <CreateAgentCityDialog environmentId={request.environmentId} projectId={request.projectId} />
    );
  }
  if (request.kind === "compact") {
    return (
      <CompactThreadDialog
        environmentId={request.environmentId}
        threadId={request.threadId}
        threadTitle={request.threadTitle}
      />
    );
  }
  if (request.kind === "fork_handoff") {
    return (
      <ForkHandoffDialog
        environmentId={request.environmentId}
        threadId={request.threadId}
        threadTitle={request.threadTitle}
      />
    );
  }
  if (request.kind === "postbox") {
    return (
      <PostboxInspectorDialog
        environmentId={request.environmentId}
        city={request.city}
        activeThreadId={request.activeThreadId}
      />
    );
  }
  return <RouteMessageDialog environmentId={request.environmentId} city={request.city} />;
}

function CreateAgentCityDialog({
  environmentId,
  projectId,
}: {
  readonly environmentId: EnvironmentId;
  readonly projectId: ProjectId;
}) {
  const gt = useGT();
  const m = useMessages();
  const navigate = useNavigate();
  const createCity = useAtomCommand(agentCityEnvironment.create);
  const [name, setName] = useState("");
  const [initialBrief, setInitialBrief] = useState("");
  const [selectedRoles, setSelectedRoles] = useState<ReadonlySet<AgentCityRole>>(
    () => new Set(ROLE_OPTIONS.map((option) => option.role)),
  );
  const [submitting, setSubmitting] = useState(false);

  const toggleRole = (role: AgentCityRole) => {
    if (role === "main") return;
    setSelectedRoles((prev) => {
      const next = new Set(prev);
      if (next.has(role)) next.delete(role);
      else next.add(role);
      return next;
    });
  };

  const handleSubmit = async () => {
    const trimmed = name.trim();
    if (!trimmed || submitting) return;
    setSubmitting(true);
    const result = await createCity({
      environmentId,
      input: {
        projectId,
        name: trimmed,
        roles: [...selectedRoles],
        ...(initialBrief.trim().length > 0 ? { initialBrief: initialBrief.trim() } : {}),
      },
    });
    setSubmitting(false);
    if (!AsyncResult.isSuccess(result)) {
      toastManager.add({
        type: "error",
        title: gt`Could not create Agent City`,
        description: thrownErrorMessage(squashAtomCommandFailure(result)),
      });
      return;
    }
    const city = result.value;
    closeAgentCityDialog();
    toastManager.add({
      type: "success",
      title: gt`Agent City created`,
      description: city.name,
    });
    await navigate({
      to: "/$environmentId/$threadId",
      params: buildThreadRouteParams({ environmentId, threadId: city.rootThreadId }),
    });
  };

  return (
    <Dialog open onOpenChange={(open) => (!open ? closeAgentCityDialog() : undefined)}>
      <DialogPopup>
        <DialogHeader>
          <DialogTitle>{gt`Launch Agent City`}</DialogTitle>
          <DialogDescription>
            {gt`Create a coordinated multi-agent workspace with Main, Open Research, Planning, Implementation, Keep-on-Track, and a lightweight Postbox triage helper.`}
          </DialogDescription>
        </DialogHeader>
        <DialogPanel>
          <div className="space-y-3">
            <label className="block space-y-1">
              <span className="text-xs font-medium text-muted-foreground">{gt`Workspace name`}</span>
              <Input
                value={name}
                onChange={(event) => setName(event.target.value)}
                placeholder={gt`e.g. Core refactor`}
                autoFocus
              />
            </label>
            <div className="space-y-1.5">
              <span className="text-xs font-medium text-muted-foreground">{gt`Worker roles`}</span>
              <div className="flex flex-wrap gap-1.5">
                {ROLE_OPTIONS.map((option) => {
                  const active = selectedRoles.has(option.role);
                  return (
                    <button
                      key={option.role}
                      type="button"
                      disabled={option.role === "main"}
                      onClick={() => toggleRole(option.role)}
                      className={
                        active
                          ? "rounded-md bg-primary px-2.5 py-1 text-xs font-medium text-primary-foreground"
                          : "rounded-md border border-border px-2.5 py-1 text-xs text-muted-foreground hover:bg-accent"
                      }
                    >
                      {m(option.label)}
                    </button>
                  );
                })}
              </div>
            </div>
            <label className="block space-y-1">
              <span className="text-xs font-medium text-muted-foreground">
                {gt`Initial brief for Main (optional)`}
              </span>
              <Textarea
                rows={3}
                value={initialBrief}
                onChange={(event) => setInitialBrief(event.target.value)}
                placeholder={gt`Describe the high-level goal or context for the Main agent`}
              />
            </label>
          </div>
        </DialogPanel>
        <DialogFooter>
          <Button variant="ghost" onClick={closeAgentCityDialog}>
            <T>Cancel</T>
          </Button>
          <Button onClick={handleSubmit} disabled={!name.trim() || submitting}>
            {submitting ? gt`Launching...` : gt`Launch city`}
          </Button>
        </DialogFooter>
      </DialogPopup>
    </Dialog>
  );
}

function CompactThreadDialog({
  environmentId,
  threadId,
  threadTitle,
}: {
  readonly environmentId: EnvironmentId;
  readonly threadId: ThreadId;
  readonly threadTitle: string;
}) {
  const gt = useGT();
  const compactThread = useAtomCommand(agentCityEnvironment.compactThread);
  const [instructions, setInstructions] = useState("");
  const [submitting, setSubmitting] = useState(false);

  const handleCompact = async () => {
    if (submitting) return;
    setSubmitting(true);
    const result = await compactThread({
      environmentId,
      input: {
        threadId,
        ...(instructions.trim().length > 0 ? { instructions: instructions.trim() } : {}),
        waitForCompletion: false,
      },
    });
    setSubmitting(false);
    if (!AsyncResult.isSuccess(result)) {
      toastManager.add({
        type: "error",
        title: gt`Could not compact thread`,
        description: thrownErrorMessage(squashAtomCommandFailure(result)),
      });
      return;
    }
    closeAgentCityDialog();
    toastManager.add({
      type: "success",
      title: gt`Compaction started`,
      description: threadTitle,
    });
  };

  return (
    <Dialog open onOpenChange={(open) => (!open ? closeAgentCityDialog() : undefined)}>
      <DialogPopup>
        <DialogHeader>
          <DialogTitle>{gt`Compact thread on demand`}</DialogTitle>
          <DialogDescription>
            <T>
              Compact <Var>{threadTitle}</Var> now. Optionally tell the model what details must be
              preserved.
            </T>
          </DialogDescription>
        </DialogHeader>
        <DialogPanel>
          <label className="block space-y-1">
            <span className="text-xs font-medium text-muted-foreground">
              {gt`Preservation instructions (optional)`}
            </span>
            <Textarea
              rows={4}
              value={instructions}
              onChange={(event) => setInstructions(event.target.value)}
              placeholder={gt`Focus on exact file paths, constraints, open decisions, and test commands`}
              autoFocus
            />
          </label>
        </DialogPanel>
        <DialogFooter>
          <Button variant="ghost" onClick={closeAgentCityDialog}>
            <T>Cancel</T>
          </Button>
          <Button onClick={handleCompact} disabled={submitting}>
            {submitting ? gt`Compacting...` : gt`Compact now`}
          </Button>
        </DialogFooter>
      </DialogPopup>
    </Dialog>
  );
}

function ForkHandoffDialog({
  environmentId,
  threadId,
  threadTitle,
}: {
  readonly environmentId: EnvironmentId;
  readonly threadId: ThreadId;
  readonly threadTitle: string;
}) {
  const gt = useGT();
  const navigate = useNavigate();
  const forkHandoff = useAtomCommand(agentCityEnvironment.forkHandoff);
  const [role, setRole] = useState("implementation");
  const [sourceRole, setSourceRole] = useState("planning");
  const [compact, setCompact] = useState(true);
  const [askSourceToListPreserved, setAskSourceToListPreserved] = useState(false);
  const [compactInstructions, setCompactInstructions] = useState("");
  const [prelude, setPrelude] = useState("");
  const [message, setMessage] = useState("");
  const [submitting, setSubmitting] = useState(false);

  const handleFork = async () => {
    if (submitting) return;
    setSubmitting(true);
    const commandResult = await forkHandoff({
      environmentId,
      input: {
        sourceThreadId: threadId,
        ...(role.trim().length > 0 ? { role: role.trim() } : {}),
        ...(sourceRole.trim().length > 0 ? { sourceRole: sourceRole.trim() } : {}),
        ...(prelude.trim().length > 0 ? { prelude: prelude.trim() } : {}),
        ...(message.trim().length > 0 ? { message: message.trim() } : {}),
        compact,
        askSourceToListPreserved: compact && askSourceToListPreserved,
        ...(compact && compactInstructions.trim().length > 0
          ? { compactInstructions: compactInstructions.trim() }
          : {}),
      },
    });
    setSubmitting(false);
    if (!AsyncResult.isSuccess(commandResult)) {
      toastManager.add({
        type: "error",
        title: gt`Could not fork thread`,
        description: thrownErrorMessage(squashAtomCommandFailure(commandResult)),
      });
      return;
    }
    const result = commandResult.value;
    closeAgentCityDialog();
    toastManager.add({
      type: "success",
      title: result.compacted ? gt`Forked and compacted` : gt`Thread forked`,
      description: threadTitle,
    });
    await navigate({
      to: "/$environmentId/$threadId",
      params: buildThreadRouteParams({ environmentId, threadId: result.targetThreadId }),
    });
  };

  return (
    <Dialog open onOpenChange={(open) => (!open ? closeAgentCityDialog() : undefined)}>
      <DialogPopup>
        <DialogHeader>
          <DialogTitle>{gt`Fork and hand off thread`}</DialogTitle>
          <DialogDescription>
            {gt`Fork the current thread with shared context, an explicit role transition prelude, and optional immediate compaction.`}
          </DialogDescription>
        </DialogHeader>
        <DialogPanel>
          <div className="space-y-3">
            <div className="grid grid-cols-2 gap-2">
              <label className="block space-y-1">
                <span className="text-xs font-medium text-muted-foreground">{gt`Target role`}</span>
                <Input value={role} onChange={(event) => setRole(event.target.value)} />
              </label>
              <label className="block space-y-1">
                <span className="text-xs font-medium text-muted-foreground">{gt`Source role`}</span>
                <Input value={sourceRole} onChange={(event) => setSourceRole(event.target.value)} />
              </label>
            </div>
            <div className="flex items-center justify-between gap-3 rounded-md border border-border/70 px-3 py-2">
              <div className="space-y-0.5">
                <div className="text-xs font-medium">{gt`Compact immediately after fork`}</div>
                <div className="text-xs text-muted-foreground">
                  {gt`Trim planning noise while keeping orientation details for the new role.`}
                </div>
              </div>
              <Switch
                checked={compact}
                onCheckedChange={(checked) => setCompact(Boolean(checked))}
              />
            </div>
            {compact ? (
              <>
                <div className="flex items-center justify-between gap-3 rounded-md border border-border/70 px-3 py-2">
                  <div className="space-y-0.5">
                    <div className="text-xs font-medium">
                      {gt`Ask source model what to preserve first`}
                    </div>
                    <div className="text-xs text-muted-foreground">
                      {gt`Generates a preservation checklist from the source thread before compacting.`}
                    </div>
                  </div>
                  <Switch
                    checked={askSourceToListPreserved}
                    onCheckedChange={(checked) => setAskSourceToListPreserved(Boolean(checked))}
                  />
                </div>
                <label className="block space-y-1">
                  <span className="text-xs font-medium text-muted-foreground">
                    {gt`Compaction focus instructions (optional)`}
                  </span>
                  <Textarea
                    rows={2}
                    value={compactInstructions}
                    onChange={(event) => setCompactInstructions(event.target.value)}
                    placeholder={gt`Preserve exact files, environment orientation, constraints, and test commands`}
                  />
                </label>
              </>
            ) : null}
            <label className="block space-y-1">
              <span className="text-xs font-medium text-muted-foreground">
                {gt`Custom handoff prelude (optional)`}
              </span>
              <Textarea
                rows={2}
                value={prelude}
                onChange={(event) => setPrelude(event.target.value)}
                placeholder={gt`Defaults to: You just got forked. You are now the implementation agent for the planning agent...`}
              />
            </label>
            <label className="block space-y-1">
              <span className="text-xs font-medium text-muted-foreground">
                {gt`Handoff message (optional)`}
              </span>
              <Textarea
                rows={3}
                value={message}
                onChange={(event) => setMessage(event.target.value)}
                placeholder={gt`Specific task or plan instructions to start immediately`}
              />
            </label>
          </div>
        </DialogPanel>
        <DialogFooter>
          <Button variant="ghost" onClick={closeAgentCityDialog}>
            <T>Cancel</T>
          </Button>
          <Button onClick={handleFork} disabled={submitting}>
            {submitting ? gt`Forking...` : compact ? gt`Fork and compact` : gt`Fork thread`}
          </Button>
        </DialogFooter>
      </DialogPopup>
    </Dialog>
  );
}

function PostboxInspectorDialog({
  environmentId,
  city,
  activeThreadId,
}: {
  readonly environmentId: EnvironmentId;
  readonly city: AgentCitySummary;
  readonly activeThreadId: ThreadId;
}) {
  const gt = useGT();
  const mailboxQuery = useAtomValue(
    agentCityEnvironment.mailboxList({
      environmentId,
      input: { cityId: city.id, limit: 50 },
    }),
  );
  const sendPostbox = useAtomCommand(agentCityEnvironment.mailboxSend);
  const [targetThreadId, setTargetThreadId] = useState<ThreadId>(
    city.workers.find((worker) => worker.role === "keep_on_track")?.threadId ?? city.rootThreadId,
  );
  const [subject, setSubject] = useState("");
  const [body, setBody] = useState("");
  const [expandedId, setExpandedId] = useState<string | null>(null);
  const [sending, setSending] = useState(false);

  const messages: ReadonlyArray<MailboxMessage> = AsyncResult.isSuccess(mailboxQuery)
    ? mailboxQuery.value.messages
    : [];

  const handleSend = async () => {
    const trimmed = body.trim();
    if (!trimmed || sending) return;
    setSending(true);
    const commandResult = await sendPostbox({
      environmentId,
      input: {
        cityId: city.id,
        fromThreadId: activeThreadId,
        toThreadId: targetThreadId,
        ...(subject.trim().length > 0 ? { subject: subject.trim() } : {}),
        body: trimmed,
      },
    });
    setSending(false);
    if (!AsyncResult.isSuccess(commandResult)) {
      toastManager.add({
        type: "error",
        title: gt`Could not send postbox message`,
        description: thrownErrorMessage(squashAtomCommandFailure(commandResult)),
      });
      return;
    }
    const result = commandResult.value;
    setSubject("");
    setBody("");
    appAtomRegistry.refresh(
      agentCityEnvironment.mailboxList({
        environmentId,
        input: { cityId: city.id, limit: 50 },
      }),
    );
    toastManager.add({
      type: "success",
      title: result.delivered ? gt`Postbox message delivered` : gt`Postbox filtered message`,
      description: result.message.triageAction ?? result.message.id,
    });
  };

  return (
    <Dialog open onOpenChange={(open) => (!open ? closeAgentCityDialog() : undefined)}>
      <DialogPopup className="max-w-2xl">
        <DialogHeader>
          <DialogTitle>{gt`Agent City Postbox`}</DialogTitle>
          <DialogDescription>
            {gt`Messages routed through the lightweight Postbox helper. Recipients see short briefs with a UUID reference and can fetch full messages on demand.`}
          </DialogDescription>
        </DialogHeader>
        <DialogPanel>
          <div className="space-y-4">
            <div className="space-y-2 rounded-md border border-border/70 p-3">
              <div className="text-xs font-medium">{gt`Send through Postbox`}</div>
              <div className="flex flex-wrap gap-2">
                <select
                  aria-label={gt`Recipient worker`}
                  value={targetThreadId}
                  onChange={(event) => setTargetThreadId(event.target.value as ThreadId)}
                  className="h-8 rounded-md border border-input bg-background px-2 text-xs"
                >
                  {city.workers.map((worker) => (
                    <option key={worker.threadId} value={worker.threadId}>
                      {worker.label}
                    </option>
                  ))}
                </select>
                <Input
                  className="min-w-40 flex-1"
                  value={subject}
                  onChange={(event) => setSubject(event.target.value)}
                  placeholder={gt`Subject (optional)`}
                />
              </div>
              <Textarea
                rows={2}
                value={body}
                onChange={(event) => setBody(event.target.value)}
                placeholder={gt`Message body to triage and forward`}
              />
              <div className="flex justify-end">
                <Button size="xs" onClick={handleSend} disabled={!body.trim() || sending}>
                  {sending ? gt`Triaging...` : gt`Send via Postbox`}
                </Button>
              </div>
            </div>

            <div className="space-y-2">
              <div className="text-xs font-medium text-muted-foreground">
                <T>
                  Recent messages (<Var>{messages.length}</Var>)
                </T>
              </div>
              {messages.length === 0 ? (
                <div className="rounded-md border border-dashed border-border/70 p-4 text-center text-xs text-muted-foreground">
                  {gt`No postbox messages yet.`}
                </div>
              ) : (
                <div className="max-h-72 space-y-2 overflow-y-auto pr-1">
                  {messages.map((message) => {
                    const expanded = expandedId === message.id;
                    return (
                      <div
                        key={message.id}
                        className="rounded-md border border-border/70 bg-background/60 p-2.5 text-xs"
                      >
                        <div className="flex items-center justify-between gap-2">
                          <div className="flex items-center gap-1.5 font-medium">
                            <span className="rounded bg-muted px-1.5 py-0.5 uppercase text-3xs">
                              {message.triageAction ?? gt`pending`}
                            </span>
                            <span>{message.subject ?? gt`No subject`}</span>
                          </div>
                          <button
                            type="button"
                            className="text-muted-foreground underline hover:text-foreground"
                            onClick={() => setExpandedId(expanded ? null : message.id)}
                          >
                            {expanded ? gt`Hide original` : gt`View original`}
                          </button>
                        </div>
                        <div className="mt-1 text-muted-foreground">
                          {message.triageSummary ?? message.rawBody}
                        </div>
                        <div className="mt-1 font-mono text-3xs text-muted-foreground/80">
                          {message.id}
                        </div>
                        {expanded ? (
                          <pre className="mt-2 max-h-40 overflow-auto rounded bg-muted/60 p-2 font-mono text-2xs whitespace-pre-wrap">
                            {message.rawBody}
                          </pre>
                        ) : null}
                      </div>
                    );
                  })}
                </div>
              )}
            </div>
          </div>
        </DialogPanel>
        <DialogFooter>
          <Button variant="ghost" onClick={closeAgentCityDialog}>
            <T>Close</T>
          </Button>
        </DialogFooter>
      </DialogPopup>
    </Dialog>
  );
}

function RouteMessageDialog({
  environmentId,
  city,
}: {
  readonly environmentId: EnvironmentId;
  readonly city: AgentCitySummary;
}) {
  const gt = useGT();
  const navigate = useNavigate();
  const routeMessage = useAtomCommand(agentCityEnvironment.routeMessage);
  const [text, setText] = useState("");
  const [submitting, setSubmitting] = useState(false);

  const handleRoute = async (dispatch: boolean) => {
    const trimmed = text.trim();
    if (!trimmed || submitting) return;
    setSubmitting(true);
    const commandResult = await routeMessage({
      environmentId,
      input: {
        cityId: city.id,
        message: trimmed,
        dispatch,
      },
    });
    setSubmitting(false);
    if (!AsyncResult.isSuccess(commandResult)) {
      toastManager.add({
        type: "error",
        title: gt`Could not route message`,
        description: thrownErrorMessage(squashAtomCommandFailure(commandResult)),
      });
      return;
    }
    const decision = commandResult.value;
    toastManager.add({
      type: "success",
      title: decision.destination === "research" ? gt`Routed to Open Research` : gt`Routed to Main`,
      description: decision.reason,
    });
    closeAgentCityDialog();
    if (decision.targetThreadId !== null) {
      await navigate({
        to: "/$environmentId/$threadId",
        params: buildThreadRouteParams({ environmentId, threadId: decision.targetThreadId }),
      });
    }
  };

  return (
    <Dialog open onOpenChange={(open) => (!open ? closeAgentCityDialog() : undefined)}>
      <DialogPopup>
        <DialogHeader>
          <DialogTitle>{gt`Smart route message`}</DialogTitle>
          <DialogDescription>
            {gt`Classify whether a message belongs in Main (concrete work and orchestration) or Open Research (open-ended exploration) before sending.`}
          </DialogDescription>
        </DialogHeader>
        <DialogPanel>
          <Textarea
            rows={4}
            value={text}
            onChange={(event) => setText(event.target.value)}
            placeholder={gt`Write a prompt to route between Main and Open Research`}
            autoFocus
          />
        </DialogPanel>
        <DialogFooter>
          <Button variant="ghost" onClick={closeAgentCityDialog}>
            <T>Cancel</T>
          </Button>
          <Button
            variant="outline"
            onClick={() => handleRoute(false)}
            disabled={!text.trim() || submitting}
          >
            {gt`Classify only`}
          </Button>
          <Button onClick={() => handleRoute(true)} disabled={!text.trim() || submitting}>
            {submitting ? gt`Routing...` : gt`Route and send`}
          </Button>
        </DialogFooter>
      </DialogPopup>
    </Dialog>
  );
}
