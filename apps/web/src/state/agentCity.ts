import { createPostboxEnvironmentAtoms } from "@t3tools/client-runtime/state/postbox";
import {
  createEnvironmentRpcCommand,
  createEnvironmentRpcQueryAtomFamily,
} from "@t3tools/client-runtime/state/runtime";
import {
  type AgentCitySummary,
  type EnvironmentId,
  type ProjectId,
  type ThreadId,
  WS_METHODS,
} from "@t3tools/contracts";
import { Atom } from "effect/reactivity";

import { connectionAtomRuntime } from "../connection/runtime";
import { appAtomRegistry } from "../rpc/atomRegistry";

export const agentCityEnvironment = {
  list: createEnvironmentRpcQueryAtomFamily(connectionAtomRuntime, {
    label: "environment-data:agent-city:list",
    tag: WS_METHODS.agentCityList,
    staleTimeMs: 10_000,
  }),
  get: createEnvironmentRpcQueryAtomFamily(connectionAtomRuntime, {
    label: "environment-data:agent-city:get",
    tag: WS_METHODS.agentCityGet,
    staleTimeMs: 5_000,
  }),
  mailboxList: createEnvironmentRpcQueryAtomFamily(connectionAtomRuntime, {
    label: "environment-data:agent-city:mailbox-list",
    tag: WS_METHODS.agentCityMailboxList,
    staleTimeMs: 3_000,
  }),
  create: createEnvironmentRpcCommand(connectionAtomRuntime, {
    label: "environment-command:agent-city:create",
    tag: WS_METHODS.agentCityCreate,
  }),
  routeMessage: createEnvironmentRpcCommand(connectionAtomRuntime, {
    label: "environment-command:agent-city:route-message",
    tag: WS_METHODS.agentCityRouteMessage,
  }),
  compactThread: createEnvironmentRpcCommand(connectionAtomRuntime, {
    label: "environment-command:agent-city:compact-thread",
    tag: WS_METHODS.agentCityCompactThread,
  }),
  forkHandoff: createEnvironmentRpcCommand(connectionAtomRuntime, {
    label: "environment-command:agent-city:fork-handoff",
    tag: WS_METHODS.agentCityForkHandoff,
  }),
  mailboxSend: createEnvironmentRpcCommand(connectionAtomRuntime, {
    label: "environment-command:agent-city:mailbox-send",
    tag: WS_METHODS.agentCityMailboxSend,
  }),
  mailboxRead: createEnvironmentRpcCommand(connectionAtomRuntime, {
    label: "environment-command:agent-city:mailbox-read",
    tag: WS_METHODS.agentCityMailboxRead,
  }),
  forkLoopRun: createEnvironmentRpcCommand(connectionAtomRuntime, {
    label: "environment-command:agent-city:fork-loop-run",
    tag: WS_METHODS.agentCityForkLoopRun,
  }),
};

export const postboxEnvironment = createPostboxEnvironmentAtoms(connectionAtomRuntime);

export type AgentCityDialogRequest =
  | {
      readonly kind: "create";
      readonly environmentId: EnvironmentId;
      readonly projectId: ProjectId;
    }
  | {
      readonly kind: "compact";
      readonly environmentId: EnvironmentId;
      readonly threadId: ThreadId;
      readonly threadTitle: string;
    }
  | {
      readonly kind: "fork_handoff";
      readonly environmentId: EnvironmentId;
      readonly threadId: ThreadId;
      readonly threadTitle: string;
    }
  | {
      readonly kind: "postbox";
      readonly environmentId: EnvironmentId;
      readonly city: AgentCitySummary;
      readonly activeThreadId: ThreadId;
    }
  | {
      readonly kind: "route";
      readonly environmentId: EnvironmentId;
      readonly city: AgentCitySummary;
    };

export const agentCityDialogAtom = Atom.make<AgentCityDialogRequest | null>(null).pipe(
  Atom.keepAlive,
  Atom.withLabel("agent-city:dialog"),
);

export function openAgentCityDialog(request: AgentCityDialogRequest): void {
  appAtomRegistry.set(agentCityDialogAtom, request);
}

export function closeAgentCityDialog(): void {
  appAtomRegistry.set(agentCityDialogAtom, null);
}
