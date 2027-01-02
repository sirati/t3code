import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import { SELF_FORK_TOOL_NAME } from "@t3tools/contracts/selfFork";
import { isTurnCompletionVerifierThreadId } from "@t3tools/contracts/turnCompletionVerifier";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";

import * as SelfForkService from "../../../orchestration-v2/SelfForkService.ts";
import * as ProviderRegistry from "../../../provider/ProviderRegistry.ts";
import {
  providerOptionDescriptors,
  refuseAgentModePick,
  resolveInteractionMode,
} from "../../delegatedTaskModes.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import { readCaller } from "../../threadAccess.ts";
import { SelfForkToolkit } from "./tools.ts";

export const layer = McpToolAccess.toLayer(SelfForkToolkit, {
  [SELF_FORK_TOOL_NAME]: McpToolAccess.actsAsCaller((input, activeRunId) =>
    Effect.gen(function* () {
      const { scope, caller, limits } = yield* readCaller();
      if (scope.thread === undefined || caller === undefined) {
        return yield* new OrchestratorMcpFailure({
          code: "thread_credential_required",
          message:
            "t3_thread_fork_self acts as the calling T3 thread, so it needs an agent running inside T3 Code.",
        });
      }
      if (
        scope.turnCompletionVerifier !== undefined ||
        isTurnCompletionVerifierThreadId(caller.id)
      ) {
        return yield* new OrchestratorMcpFailure({
          code: "invalid_request",
          message: "Turn-completion verifier threads cannot fork themselves.",
        });
      }
      if (caller.lineage.sideChat === true) {
        return yield* new OrchestratorMcpFailure({
          code: "invalid_request",
          message: "Side chats cannot fork themselves.",
        });
      }
      if (caller.archivedAt !== null) {
        return yield* new OrchestratorMcpFailure({
          code: "invalid_request",
          message: "Archived threads cannot fork themselves.",
        });
      }

      const interactionMode =
        input.interactionMode === undefined
          ? undefined
          : yield* resolveInteractionMode(limits.interactionMode, input.interactionMode);

      if (input.modelSelection !== undefined) {
        const providerRegistry = yield* Effect.serviceOption(ProviderRegistry.ProviderRegistry);
        const providers = Option.isSome(providerRegistry)
          ? yield* providerRegistry.value.getProviders.pipe(Effect.orElseSucceed(() => []))
          : [];
        yield* refuseAgentModePick({
          callerRuntimeMode: limits.runtimeMode,
          picked: input.modelSelection.options,
          descriptors: providerOptionDescriptors(
            providers.find((provider) => provider.instanceId === input.modelSelection?.instanceId),
          ),
          held:
            caller.modelSelection.instanceId === input.modelSelection.instanceId
              ? caller.modelSelection.options
              : undefined,
        });
      }

      const service = yield* SelfForkService.SelfForkService;
      return yield* service.requestSelfFork({
        sourceThreadId: caller.id,
        activeRunId,
        forkPrompt: input.forkPrompt,
        ...(input.parentContinuePrompt === undefined
          ? {}
          : { parentContinuePrompt: input.parentContinuePrompt }),
        ...(input.title === undefined ? {} : { title: input.title }),
        ...(input.mode === undefined ? {} : { mode: input.mode }),
        ...(input.clientRequestId === undefined ? {} : { clientRequestId: input.clientRequestId }),
        ...(input.autoResumeParent === undefined
          ? {}
          : { autoResumeParent: input.autoResumeParent }),
        ...(input.modelSelection === undefined ? {} : { modelSelection: input.modelSelection }),
        ...(interactionMode === undefined ? {} : { interactionMode }),
        formatLink: (threadId, title) => McpInvocationContext.threadLinkFor(scope, threadId, title),
      });
    }),
  ),
});
