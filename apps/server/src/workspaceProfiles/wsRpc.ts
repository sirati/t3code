import {
  type OrchestrationV2Command,
  WorkspaceProfileError,
  WS_METHODS,
  WsRpcGroup,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import { RpcGroup } from "effect/rpc";
import * as Stream from "effect/Stream";

import * as ServerConfig from "../config.ts";
import * as RpcInstrumentation from "../observability/RpcInstrumentation.ts";
import { CanRememberProjectApproval } from "../orchestration-v2/CommandPolicy.ts";
import * as ThreadLaunchService from "../orchestration-v2/ThreadLaunchService.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as ThreadMessageIntake from "../orchestration-v2/ThreadMessageIntake.ts";
import * as DocumentText from "../provider/DocumentText.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as WorkspaceProfileService from "./WorkspaceProfileService.ts";

export const WORKSPACE_PROFILES_WS_RPC_TAGS = [
  WS_METHODS.workspaceProfilesCreate,
  WS_METHODS.workspaceProfilesRename,
  WS_METHODS.workspaceProfilesDelete,
  WS_METHODS.workspaceProfilesSetDefault,
  WS_METHODS.workspaceProfilesSetThreadVisibility,
  WS_METHODS.workspaceProfilesListThreadStates,
  WS_METHODS.workspaceProfilesSubscribeThreadStates,
] as const;

const ServerWsRpcGroup = WsRpcGroup.middleware(RpcInstrumentation.RpcInstrumentation);
type ServerWsRpc = RpcGroup.Rpcs<typeof ServerWsRpcGroup>;
const workspaceProfileTagSet = new Set<string>(WORKSPACE_PROFILES_WS_RPC_TAGS);
const WorkspaceProfilesWsRpcGroup = RpcGroup.make(
  ...Array.from(ServerWsRpcGroup.requests.values()).filter(
    (
      rpc,
    ): rpc is Extract<
      ServerWsRpc,
      { readonly _tag: (typeof WORKSPACE_PROFILES_WS_RPC_TAGS)[number] }
    > => workspaceProfileTagSet.has(rpc._tag),
  ),
);

export const layerWorkspaceProfilesWsRpc = WorkspaceProfilesWsRpcGroup.toLayer(
  Effect.gen(function* () {
    const intakeContext = yield* Effect.context<
      | ThreadManagementService.ThreadManagementService
      | ThreadLaunchService.ThreadLaunchService
      | FileSystem.FileSystem
      | ServerConfig.ServerConfig
      | ServerSettings.ServerSettingsService
      | DocumentText.DocumentText
    >();
    const workspaceProfilesOption = yield* Effect.serviceOption(
      WorkspaceProfileService.WorkspaceProfileService,
    );
    const requireWorkspaceProfiles = Effect.fn("ws.requireWorkspaceProfiles")(function* (
      operation: string,
    ) {
      if (Option.isSome(workspaceProfilesOption)) {
        return workspaceProfilesOption.value;
      }
      return yield* new WorkspaceProfileError({
        operation,
        message: "Workspace profiles service is unavailable.",
      });
    });
    const dispatchReconcileCommands = (commands: ReadonlyArray<OrchestrationV2Command>) =>
      Effect.forEach(
        commands,
        (command) =>
          ThreadMessageIntake.dispatchCommand(command, { managesProviders: false }).pipe(
            Effect.provide(intakeContext),
            Effect.provideService(CanRememberProjectApproval, false),
            Effect.ignore,
          ),
        { discard: true },
      );

    return WorkspaceProfilesWsRpcGroup.of({
      [WS_METHODS.workspaceProfilesCreate]: (input) =>
        requireWorkspaceProfiles("createWorkspace").pipe(
          Effect.flatMap((service) => service.createWorkspace(input)),
        ),
      [WS_METHODS.workspaceProfilesRename]: (input) =>
        requireWorkspaceProfiles("renameWorkspace").pipe(
          Effect.flatMap((service) => service.renameWorkspace(input)),
        ),
      [WS_METHODS.workspaceProfilesDelete]: (input) =>
        requireWorkspaceProfiles("deleteWorkspace").pipe(
          Effect.flatMap((service) => service.deleteWorkspace(input, dispatchReconcileCommands)),
        ),
      [WS_METHODS.workspaceProfilesSetDefault]: (input) =>
        requireWorkspaceProfiles("setDefaultWorkspace").pipe(
          Effect.flatMap((service) => service.setDefaultWorkspace(input)),
        ),
      [WS_METHODS.workspaceProfilesSetThreadVisibility]: (input) =>
        requireWorkspaceProfiles("setThreadVisibility").pipe(
          Effect.flatMap((service) =>
            service.setThreadVisibility(input, dispatchReconcileCommands),
          ),
        ),
      [WS_METHODS.workspaceProfilesListThreadStates]: () =>
        requireWorkspaceProfiles("listThreadStates").pipe(
          Effect.flatMap((service) => service.listThreadStates()),
        ),
      [WS_METHODS.workspaceProfilesSubscribeThreadStates]: () =>
        Stream.unwrap(
          requireWorkspaceProfiles("subscribeThreadStates").pipe(
            Effect.map((service) => service.subscribeThreadStates()),
          ),
        ),
    });
  }),
);
