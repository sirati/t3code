import { AgentCityError, WS_METHODS, WsRpcGroup } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import { RpcGroup } from "effect/rpc";
import * as Stream from "effect/Stream";

import * as RpcInstrumentation from "../observability/RpcInstrumentation.ts";
import * as AgentCityService from "./AgentCityService.ts";
import * as ThreadCompactService from "./ThreadCompactService.ts";

export const AGENT_CITY_WS_RPC_TAGS = [
  WS_METHODS.agentCityList,
  WS_METHODS.agentCityGet,
  WS_METHODS.agentCityCreate,
  WS_METHODS.agentCityRouteMessage,
  WS_METHODS.agentCityCompactThread,
  WS_METHODS.agentCityForkHandoff,
  WS_METHODS.agentCityMailboxSend,
  WS_METHODS.agentCityMailboxRead,
  WS_METHODS.agentCityMailboxList,
  WS_METHODS.agentCityForkLoopRun,
  WS_METHODS.agentCityPostboxGetState,
  WS_METHODS.agentCityPostboxSubscribe,
] as const;

const ServerWsRpcGroup = WsRpcGroup.middleware(RpcInstrumentation.RpcInstrumentation);
type ServerWsRpc = RpcGroup.Rpcs<typeof ServerWsRpcGroup>;
const agentCityTagSet = new Set<string>(AGENT_CITY_WS_RPC_TAGS);
const AgentCityWsRpcGroup = RpcGroup.make(
  ...Array.from(ServerWsRpcGroup.requests.values()).filter(
    (
      rpc,
    ): rpc is Extract<ServerWsRpc, { readonly _tag: (typeof AGENT_CITY_WS_RPC_TAGS)[number] }> =>
      agentCityTagSet.has(rpc._tag),
  ),
);

export const layerAgentCityWsRpc = AgentCityWsRpcGroup.toLayer(
  Effect.gen(function* () {
    const agentCityService = Option.getOrUndefined(
      yield* Effect.serviceOption(AgentCityService.AgentCityService),
    );
    const threadCompactService = Option.getOrUndefined(
      yield* Effect.serviceOption(ThreadCompactService.ThreadCompactService),
    );
    const requireAgentCity = (): Effect.Effect<
      AgentCityService.AgentCityServiceShape,
      AgentCityError
    > =>
      agentCityService !== undefined
        ? Effect.succeed(agentCityService)
        : Effect.fail(
            new AgentCityError({
              code: "internal",
              message: "Agent City service is not available on this server.",
            }),
          );
    const requireThreadCompact = (): Effect.Effect<
      ThreadCompactService.ThreadCompactServiceShape,
      AgentCityError
    > =>
      threadCompactService !== undefined
        ? Effect.succeed(threadCompactService)
        : Effect.fail(
            new AgentCityError({
              code: "internal",
              message: "Thread compaction service is not available on this server.",
            }),
          );

    return AgentCityWsRpcGroup.of({
      [WS_METHODS.agentCityList]: (input) =>
        requireAgentCity().pipe(
          Effect.flatMap((service) => service.listCities(input.projectId)),
          Effect.map((cities) => ({ cities })),
        ),
      [WS_METHODS.agentCityGet]: (input) =>
        requireAgentCity().pipe(
          Effect.flatMap((service) => service.getCity(input)),
          Effect.map((city) => ({ city })),
        ),
      [WS_METHODS.agentCityCreate]: (input) =>
        requireAgentCity().pipe(Effect.flatMap((service) => service.createCity(input))),
      [WS_METHODS.agentCityRouteMessage]: (input) =>
        requireAgentCity().pipe(Effect.flatMap((service) => service.routeUserMessage(input))),
      [WS_METHODS.agentCityCompactThread]: (input) =>
        requireThreadCompact().pipe(Effect.flatMap((service) => service.compactThread(input))),
      [WS_METHODS.agentCityForkHandoff]: (input) =>
        requireThreadCompact().pipe(Effect.flatMap((service) => service.forkWithHandoff(input))),
      [WS_METHODS.agentCityMailboxSend]: (input) =>
        requireAgentCity().pipe(Effect.flatMap((service) => service.sendThroughPostbox(input))),
      [WS_METHODS.agentCityMailboxRead]: (input) =>
        requireAgentCity().pipe(
          Effect.flatMap((service) => service.readMailboxMessage(input.messageId)),
          Effect.map((message) => ({ message })),
        ),
      [WS_METHODS.agentCityMailboxList]: (input) =>
        requireAgentCity().pipe(
          Effect.flatMap((service) => service.listMailboxMessages(input)),
          Effect.map((messages) => ({ messages })),
        ),
      [WS_METHODS.agentCityForkLoopRun]: (input) =>
        requireThreadCompact().pipe(Effect.flatMap((service) => service.runForkLoop(input))),
      [WS_METHODS.agentCityPostboxGetState]: (input) =>
        requireAgentCity().pipe(Effect.flatMap((service) => service.getPostboxState(input))),
      [WS_METHODS.agentCityPostboxSubscribe]: (input) =>
        Stream.unwrap(
          requireAgentCity().pipe(Effect.map((service) => service.subscribePostboxState(input))),
        ),
    });
  }),
);
