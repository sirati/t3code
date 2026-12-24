import { createPostboxEnvironmentAtoms } from "@t3tools/client-runtime/state/postbox";
import {
  createEnvironmentRpcCommand,
  createEnvironmentRpcQueryAtomFamily,
} from "@t3tools/client-runtime/state/runtime";
import { WS_METHODS } from "@t3tools/contracts";

import { connectionAtomRuntime } from "../connection/runtime";

export const agentCityEnvironment = {
  list: createEnvironmentRpcQueryAtomFamily(connectionAtomRuntime, {
    label: "mobile-environment-data:agent-city:list",
    tag: WS_METHODS.agentCityList,
    staleTimeMs: 10_000,
  }),
  get: createEnvironmentRpcQueryAtomFamily(connectionAtomRuntime, {
    label: "mobile-environment-data:agent-city:get",
    tag: WS_METHODS.agentCityGet,
    staleTimeMs: 5_000,
  }),
  mailboxList: createEnvironmentRpcQueryAtomFamily(connectionAtomRuntime, {
    label: "mobile-environment-data:agent-city:mailbox-list",
    tag: WS_METHODS.agentCityMailboxList,
    staleTimeMs: 3_000,
  }),
  create: createEnvironmentRpcCommand(connectionAtomRuntime, {
    label: "mobile-environment-command:agent-city:create",
    tag: WS_METHODS.agentCityCreate,
  }),
  routeMessage: createEnvironmentRpcCommand(connectionAtomRuntime, {
    label: "mobile-environment-command:agent-city:route-message",
    tag: WS_METHODS.agentCityRouteMessage,
  }),
  compactThread: createEnvironmentRpcCommand(connectionAtomRuntime, {
    label: "mobile-environment-command:agent-city:compact-thread",
    tag: WS_METHODS.agentCityCompactThread,
  }),
  forkHandoff: createEnvironmentRpcCommand(connectionAtomRuntime, {
    label: "mobile-environment-command:agent-city:fork-handoff",
    tag: WS_METHODS.agentCityForkHandoff,
  }),
  mailboxSend: createEnvironmentRpcCommand(connectionAtomRuntime, {
    label: "mobile-environment-command:agent-city:mailbox-send",
    tag: WS_METHODS.agentCityMailboxSend,
  }),
  forkLoopRun: createEnvironmentRpcCommand(connectionAtomRuntime, {
    label: "mobile-environment-command:agent-city:fork-loop-run",
    tag: WS_METHODS.agentCityForkLoopRun,
  }),
};

export const postboxEnvironment = createPostboxEnvironmentAtoms(connectionAtomRuntime);
