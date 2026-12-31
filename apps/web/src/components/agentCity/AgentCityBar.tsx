import type { AgentCityRole } from "@t3tools/contracts/agentCity";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import { useAtomValue } from "@effect/atom-react";
import { msg, useGT, useMessages } from "gt-react";
import { Building2Icon, GitForkIcon, InboxIcon, Minimize2Icon, RouteIcon } from "lucide-react";

import { cn } from "~/lib/utils";
import { agentCityEnvironment, openAgentCityDialog } from "~/state/agentCity";
import { Button } from "../ui/button";

const ROLE_LABELS: Readonly<Record<AgentCityRole, string>> = {
  main: msg("Main"),
  research: msg("Research"),
  plan_pm: msg("Plan PM"),
  planner: msg("Planner"),
  impl_pm: msg("Impl PM"),
  implementer: msg("Implementer"),
  keep_on_track: msg("Keep-on-Track"),
  postbox: msg("Postbox"),
  router: msg("Router"),
};

interface AgentCityBarProps {
  readonly environmentId: EnvironmentId;
  readonly threadId: ThreadId;
  readonly threadTitle: string;
  readonly onOpenThread: (threadId: ThreadId) => void;
}

export function AgentCityBar({
  environmentId,
  threadId,
  threadTitle,
  onOpenThread,
}: AgentCityBarProps) {
  const gt = useGT();
  const m = useMessages();
  const query = useAtomValue(agentCityEnvironment.get({ environmentId, input: { threadId } }));
  const city = AsyncResult.isSuccess(query) ? query.value.city : null;
  if (city === null) return null;

  return (
    <div
      data-slot="agent-city-bar"
      className="flex flex-wrap items-center justify-between gap-2 border-b border-border/70 bg-muted/30 px-3 py-1.5 text-xs"
    >
      <div className="flex min-w-0 flex-wrap items-center gap-1.5">
        <span className="inline-flex items-center gap-1.5 font-medium text-foreground/90">
          <Building2Icon className="size-3.5 text-primary" />
          <span className="max-w-36 truncate">{city.name}</span>
        </span>
        <span className="h-3.5 w-px bg-border/80" aria-hidden="true" />
        <div
          role="tablist"
          aria-label={gt`Agent City workers`}
          className="flex flex-wrap items-center gap-1"
        >
          {city.workers.map((worker) => {
            const active = worker.threadId === threadId;
            return (
              <button
                key={worker.threadId}
                type="button"
                role="tab"
                aria-selected={active}
                onClick={() => {
                  if (!active) onOpenThread(worker.threadId);
                }}
                className={cn(
                  "inline-flex items-center gap-1 rounded-md px-2 py-0.5 font-medium transition-colors",
                  active
                    ? "bg-primary text-primary-foreground shadow-xs"
                    : "bg-background/80 text-muted-foreground hover:bg-accent hover:text-foreground",
                )}
              >
                <span>{m(ROLE_LABELS[worker.role])}</span>
              </button>
            );
          })}
        </div>
      </div>

      <div className="flex shrink-0 items-center gap-1">
        <Button
          size="xs"
          variant="ghost"
          onClick={() => openAgentCityDialog({ kind: "route", environmentId, city })}
        >
          <RouteIcon className="size-3.5" />
          <span>{gt`Route`}</span>
        </Button>
        <Button
          size="xs"
          variant="ghost"
          onClick={() =>
            openAgentCityDialog({
              kind: "postbox",
              environmentId,
              city,
              activeThreadId: threadId,
            })
          }
        >
          <InboxIcon className="size-3.5" />
          <span>{gt`Postbox`}</span>
        </Button>
        <Button
          size="xs"
          variant="ghost"
          onClick={() =>
            openAgentCityDialog({
              kind: "compact",
              environmentId,
              threadId,
              threadTitle,
            })
          }
        >
          <Minimize2Icon className="size-3.5" />
          <span>{gt`Compact`}</span>
        </Button>
        <Button
          size="xs"
          variant="ghost"
          onClick={() =>
            openAgentCityDialog({
              kind: "fork_handoff",
              environmentId,
              threadId,
              threadTitle,
            })
          }
        >
          <GitForkIcon className="size-3.5" />
          <span>{gt`Fork & compact`}</span>
        </Button>
      </div>
    </div>
  );
}
