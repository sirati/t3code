import { describe, expect, it } from "@effect/vitest";
import {
  CommandId,
  ContextHandoffId,
  ContextTransferId,
  EnvironmentId,
  EventId,
  MessageId,
  NodeId,
  NonNegativeInt,
  PositiveInt,
  ProjectId,
  ProviderThreadId,
  RunId,
  ScheduledTaskId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type {
  OrchestrationV2ContextHandoff,
  OrchestrationV2ConversationMessage,
  OrchestrationV2DomainEvent,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import { OrchestratorMcpThreadReadPage } from "@t3tools/contracts/orchestratorMcp";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";

import * as McpToolkitSupport from "../../testkit/McpToolkitSupport.ts";
import {
  makeRun,
  makeThread,
  runEvent,
  threadCreatedEvent,
} from "../../testkit/PersistenceFixtures.ts";
import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import { descriptorOf } from "../peer/PeerLinks.testkit.ts";
import type * as McpInvocationContext from "./McpInvocationContext.ts";
import * as OrchestratorMcpService from "./OrchestratorMcpService.ts";

const encodeThreadRead = Schema.encodeEffect(OrchestratorMcpThreadReadPage);
const environmentId = EnvironmentId.make("environment:fork-delta-read-test");
const environmentDescriptor = descriptorOf(environmentId, "Fork Delta Read Test");
const projectId = ProjectId.make("project:fork-delta-read");
const providerInstanceId = ProviderInstanceId.make("codex");
const modelSelection = {
  instanceId: providerInstanceId,
  model: "gpt-5.4",
} satisfies ModelSelection;

const makeTestLayer = () => {
  const base = McpToolkitSupport.makeMcpTestBaseLayer({
    prefix: "t3-fork-delta-read-",
    name: "fork-delta-read-test",
    environmentDescriptor,
  });
  return Layer.mergeAll(base, OrchestratorMcpService.layer.pipe(Layer.provide(base)));
};

const makeScope = (threadId: ThreadId): McpInvocationContext.McpInvocationScope => ({
  environmentId,
  requestNamespace: `session:${threadId}`,
  thread: {
    threadId,
    providerSessionId: `session:${threadId}`,
    providerInstanceId,
  },
  client: undefined,
  capabilities: new Set(["orchestration"]),
  issuedAt: 1_766_500_000_000,
});

const at = (offsetSeconds: number): DateTime.Utc =>
  DateTime.makeUnsafe(Date.parse("2026-09-01T12:00:00.000Z") + offsetSeconds * 1_000);

function makeUserMessage(input: {
  readonly id: MessageId;
  readonly threadId: ThreadId;
  readonly runId: RunId;
  readonly text: string;
  readonly createdAt: DateTime.Utc;
  readonly scheduledTaskId?: ScheduledTaskId;
}): OrchestrationV2ConversationMessage {
  return {
    id: input.id,
    threadId: input.threadId,
    runId: input.runId,
    nodeId: null,
    role: "user",
    text: input.text,
    attachments: [],
    streaming: false,
    createdBy: "user",
    creationSource: "web",
    ...(input.scheduledTaskId === undefined ? {} : { scheduledTaskId: input.scheduledTaskId }),
    createdAt: input.createdAt,
    updatedAt: input.createdAt,
  };
}

function makeAssistantMessage(input: {
  readonly id: MessageId;
  readonly threadId: ThreadId;
  readonly runId: RunId;
  readonly text: string;
  readonly createdAt: DateTime.Utc;
}): OrchestrationV2ConversationMessage {
  return {
    id: input.id,
    threadId: input.threadId,
    runId: input.runId,
    nodeId: null,
    role: "assistant",
    text: input.text,
    attachments: [],
    streaming: false,
    createdBy: "agent",
    creationSource: "provider",
    createdAt: input.createdAt,
    updatedAt: input.createdAt,
  };
}

function makeUserTurnItem(input: {
  readonly id: TurnItemId;
  readonly threadId: ThreadId;
  readonly runId: RunId;
  readonly messageId: MessageId;
  readonly ordinal: number;
  readonly text: string;
  readonly now: DateTime.Utc;
}): OrchestrationV2TurnItem {
  return {
    id: input.id,
    threadId: input.threadId,
    runId: input.runId,
    nodeId: null,
    providerThreadId: null,
    providerTurnId: null,
    nativeItemRef: null,
    parentItemId: null,
    ordinal: input.ordinal,
    type: "user_message",
    messageId: input.messageId,
    text: input.text,
    attachments: [],
    createdBy: "user",
    creationSource: "web",
    inputIntent: "turn_start",
    status: "completed",
    title: null,
    startedAt: input.now,
    completedAt: input.now,
    updatedAt: input.now,
  };
}

function makeAssistantTurnItem(input: {
  readonly id: TurnItemId;
  readonly threadId: ThreadId;
  readonly runId: RunId;
  readonly messageId: MessageId;
  readonly ordinal: number;
  readonly text: string;
  readonly now: DateTime.Utc;
}): OrchestrationV2TurnItem {
  return {
    id: input.id,
    threadId: input.threadId,
    runId: input.runId,
    nodeId: null,
    providerThreadId: null,
    providerTurnId: null,
    nativeItemRef: null,
    parentItemId: null,
    ordinal: input.ordinal,
    type: "assistant_message",
    messageId: input.messageId,
    text: input.text,
    streaming: false,
    status: "completed",
    title: null,
    startedAt: input.now,
    completedAt: input.now,
    updatedAt: input.now,
  };
}

function makeCommandTurnItem(input: {
  readonly id: TurnItemId;
  readonly threadId: ThreadId;
  readonly runId: RunId;
  readonly ordinal: number;
  readonly command: string;
  readonly output: string;
  readonly now: DateTime.Utc;
}): OrchestrationV2TurnItem {
  return {
    id: input.id,
    threadId: input.threadId,
    runId: input.runId,
    nodeId: null,
    providerThreadId: null,
    providerTurnId: null,
    nativeItemRef: null,
    parentItemId: null,
    ordinal: input.ordinal,
    type: "command_execution",
    status: "completed",
    title: "Shell command",
    input: input.command,
    output: input.output,
    startedAt: input.now,
    completedAt: input.now,
    updatedAt: input.now,
  };
}

function makeReasoningTurnItem(input: {
  readonly id: TurnItemId;
  readonly threadId: ThreadId;
  readonly runId: RunId;
  readonly ordinal: number;
  readonly text: string;
  readonly now: DateTime.Utc;
}): OrchestrationV2TurnItem {
  return {
    id: input.id,
    threadId: input.threadId,
    runId: input.runId,
    nodeId: null,
    providerThreadId: null,
    providerTurnId: null,
    nativeItemRef: null,
    parentItemId: null,
    ordinal: input.ordinal,
    type: "reasoning",
    status: "completed",
    title: null,
    text: input.text,
    streaming: false,
    startedAt: input.now,
    completedAt: input.now,
    updatedAt: input.now,
  };
}

const runCreatedEvent = (
  eventId: string,
  run: ReturnType<typeof makeRun>,
): OrchestrationV2DomainEvent => runEvent(eventId, "run.created", run);

const seedEvents = Effect.fn("seedEvents")(function* (
  events: ReadonlyArray<OrchestrationV2DomainEvent>,
) {
  const sink = yield* EventSink.EventSinkV2;
  yield* sink.write({ events });
});

describe("delta-only fork reads, child-fork discovery, and ephemeral fork retention", () => {
  it.effect(
    "defaults forked t3_thread_read to local delta with exact forkPrefix pointer, round-trips beforePosition on parent, and supports includeInheritedPrefix=true",
    () =>
      Effect.gen(function* () {
        const mcp = yield* OrchestratorMcpService.OrchestratorMcpService;
        const sql = yield* SqlClient.SqlClient;

        const parentId = ThreadId.make("thread:parent-root");
        const forkId = ThreadId.make("thread:regular-fork");
        const grandForkId = ThreadId.make("thread:grand-fork");
        const sideChatForkId = ThreadId.make("postbox-triage:msg-sidechat");
        const subagentId = ThreadId.make("thread:delegated-subagent");

        const runP1 = RunId.make("run:parent-1");
        const runP2 = RunId.make("run:parent-2");
        const runP3 = RunId.make("run:parent-3");
        const runF1 = RunId.make("run:fork-1");
        const runG1 = RunId.make("run:grandfork-1");
        const runS1 = RunId.make("run:sidechat-1");
        const runSub1 = RunId.make("run:subagent-1");

        const msgP1U = MessageId.make("msg:p1:u");
        const msgP1A = MessageId.make("msg:p1:a");
        const msgP2U = MessageId.make("msg:p2:u");
        const msgP2A = MessageId.make("msg:p2:a");
        const msgP3U = MessageId.make("msg:p3:u");
        const msgP3A = MessageId.make("msg:p3:a");
        const msgF1U = MessageId.make("msg:f1:u");
        const msgF1A = MessageId.make("msg:f1:a");
        const msgG1U = MessageId.make("msg:g1:u");
        const msgG1A = MessageId.make("msg:g1:a");
        const msgS1U = MessageId.make("msg:s1:u");
        const msgS1A = MessageId.make("msg:s1:a");
        const msgSubU = MessageId.make("msg:sub:u");
        const msgSubA = MessageId.make("msg:sub:a");

        // Parent thread with 3 runs:
        //   Run 1: pos 0 (user), pos 1 (reasoning), pos 2 (assistant)
        //   Run 2: pos 3 (user), pos 4 (command_execution), pos 5 (assistant -> msgP2A)  <-- fork boundary!
        //   Run 3: pos 6 (user), pos 7 (assistant)  <-- occurred AFTER fork
        yield* seedEvents([
          threadCreatedEvent(
            "evt:parent:create",
            makeThread(parentId, at(0), { projectId, title: "Main Parent Thread" }),
          ),
          runCreatedEvent(
            "evt:p1:run",
            makeRun(parentId, runP1, at(1), { ordinal: 1, userMessageId: msgP1U }),
          ),
          {
            id: EventId.make("evt:p1:mu"),
            type: "message.updated",
            threadId: parentId,
            runId: runP1,
            occurredAt: at(1),
            payload: makeUserMessage({
              id: msgP1U,
              threadId: parentId,
              runId: runP1,
              text: "Parent prompt 1",
              createdAt: at(1),
            }),
          },
          {
            id: EventId.make("evt:p1:tu"),
            type: "turn-item.updated",
            threadId: parentId,
            runId: runP1,
            occurredAt: at(1),
            payload: makeUserTurnItem({
              id: TurnItemId.make("ti:p1:u"),
              threadId: parentId,
              runId: runP1,
              messageId: msgP1U,
              ordinal: 1,
              text: "Parent prompt 1",
              now: at(1),
            }),
          },
          {
            id: EventId.make("evt:p1:tr"),
            type: "turn-item.updated",
            threadId: parentId,
            runId: runP1,
            occurredAt: at(2),
            payload: makeReasoningTurnItem({
              id: TurnItemId.make("ti:p1:r"),
              threadId: parentId,
              runId: runP1,
              ordinal: 2,
              text: "Parent reasoning 1",
              now: at(2),
            }),
          },
          {
            id: EventId.make("evt:p1:ma"),
            type: "message.updated",
            threadId: parentId,
            runId: runP1,
            occurredAt: at(3),
            payload: makeAssistantMessage({
              id: msgP1A,
              threadId: parentId,
              runId: runP1,
              text: "Parent reply 1",
              createdAt: at(3),
            }),
          },
          {
            id: EventId.make("evt:p1:ta"),
            type: "turn-item.updated",
            threadId: parentId,
            runId: runP1,
            occurredAt: at(3),
            payload: makeAssistantTurnItem({
              id: TurnItemId.make("ti:p1:a"),
              threadId: parentId,
              runId: runP1,
              messageId: msgP1A,
              ordinal: 3,
              text: "Parent reply 1",
              now: at(3),
            }),
          },
          runCreatedEvent(
            "evt:p2:run",
            makeRun(parentId, runP2, at(10), { ordinal: 2, userMessageId: msgP2U }),
          ),
          {
            id: EventId.make("evt:p2:mu"),
            type: "message.updated",
            threadId: parentId,
            runId: runP2,
            occurredAt: at(10),
            payload: makeUserMessage({
              id: msgP2U,
              threadId: parentId,
              runId: runP2,
              text: "Parent prompt 2",
              createdAt: at(10),
            }),
          },
          {
            id: EventId.make("evt:p2:tu"),
            type: "turn-item.updated",
            threadId: parentId,
            runId: runP2,
            occurredAt: at(10),
            payload: makeUserTurnItem({
              id: TurnItemId.make("ti:p2:u"),
              threadId: parentId,
              runId: runP2,
              messageId: msgP2U,
              ordinal: 4,
              text: "Parent prompt 2",
              now: at(10),
            }),
          },
          {
            id: EventId.make("evt:p2:tc"),
            type: "turn-item.updated",
            threadId: parentId,
            runId: runP2,
            occurredAt: at(11),
            payload: makeCommandTurnItem({
              id: TurnItemId.make("ti:p2:c"),
              threadId: parentId,
              runId: runP2,
              ordinal: 5,
              command: "git status",
              output: "clean",
              now: at(11),
            }),
          },
          {
            id: EventId.make("evt:p2:ma"),
            type: "message.updated",
            threadId: parentId,
            runId: runP2,
            occurredAt: at(12),
            payload: makeAssistantMessage({
              id: msgP2A,
              threadId: parentId,
              runId: runP2,
              text: "Parent boundary reply 2",
              createdAt: at(12),
            }),
          },
          {
            id: EventId.make("evt:p2:ta"),
            type: "turn-item.updated",
            threadId: parentId,
            runId: runP2,
            occurredAt: at(12),
            payload: makeAssistantTurnItem({
              id: TurnItemId.make("ti:p2:a"),
              threadId: parentId,
              runId: runP2,
              messageId: msgP2A,
              ordinal: 6,
              text: "Parent boundary reply 2",
              now: at(12),
            }),
          },
          runCreatedEvent(
            "evt:p3:run",
            makeRun(parentId, runP3, at(30), { ordinal: 3, userMessageId: msgP3U }),
          ),
          {
            id: EventId.make("evt:p3:mu"),
            type: "message.updated",
            threadId: parentId,
            runId: runP3,
            occurredAt: at(30),
            payload: makeUserMessage({
              id: msgP3U,
              threadId: parentId,
              runId: runP3,
              text: "Parent prompt 3 AFTER fork",
              createdAt: at(30),
            }),
          },
          {
            id: EventId.make("evt:p3:tu"),
            type: "turn-item.updated",
            threadId: parentId,
            runId: runP3,
            occurredAt: at(30),
            payload: makeUserTurnItem({
              id: TurnItemId.make("ti:p3:u"),
              threadId: parentId,
              runId: runP3,
              messageId: msgP3U,
              ordinal: 7,
              text: "Parent prompt 3 AFTER fork",
              now: at(30),
            }),
          },
          {
            id: EventId.make("evt:p3:ma"),
            type: "message.updated",
            threadId: parentId,
            runId: runP3,
            occurredAt: at(31),
            payload: makeAssistantMessage({
              id: msgP3A,
              threadId: parentId,
              runId: runP3,
              text: "Parent reply 3 AFTER fork",
              createdAt: at(31),
            }),
          },
          {
            id: EventId.make("evt:p3:ta"),
            type: "turn-item.updated",
            threadId: parentId,
            runId: runP3,
            occurredAt: at(31),
            payload: makeAssistantTurnItem({
              id: TurnItemId.make("ti:p3:a"),
              threadId: parentId,
              runId: runP3,
              messageId: msgP3A,
              ordinal: 8,
              text: "Parent reply 3 AFTER fork",
              now: at(31),
            }),
          },
          // Regular fork from parentId at runP2 (3 local items: user, command, assistant).
          threadCreatedEvent(
            "evt:fork:create",
            makeThread(forkId, at(15), {
              projectId,
              title: "Forked Investigation",
              lineage: {
                parentThreadId: parentId,
                relationshipToParent: "fork",
                rootThreadId: parentId,
              },
              forkedFrom: {
                type: "run",
                threadId: parentId,
                runId: runP2,
              },
            }),
          ),
          runCreatedEvent(
            "evt:f1:run",
            makeRun(forkId, runF1, at(16), { ordinal: 1, userMessageId: msgF1U }),
          ),
          {
            id: EventId.make("evt:f1:mu"),
            type: "message.updated",
            threadId: forkId,
            runId: runF1,
            occurredAt: at(16),
            payload: makeUserMessage({
              id: msgF1U,
              threadId: forkId,
              runId: runF1,
              text: "Fork local question",
              createdAt: at(16),
            }),
          },
          {
            id: EventId.make("evt:f1:tu"),
            type: "turn-item.updated",
            threadId: forkId,
            runId: runF1,
            occurredAt: at(16),
            payload: makeUserTurnItem({
              id: TurnItemId.make("ti:f1:u"),
              threadId: forkId,
              runId: runF1,
              messageId: msgF1U,
              ordinal: 1,
              text: "Fork local question",
              now: at(16),
            }),
          },
          {
            id: EventId.make("evt:f1:tc"),
            type: "turn-item.updated",
            threadId: forkId,
            runId: runF1,
            occurredAt: at(17),
            payload: makeCommandTurnItem({
              id: TurnItemId.make("ti:f1:c"),
              threadId: forkId,
              runId: runF1,
              ordinal: 2,
              command: "rg needle",
              output: "found",
              now: at(17),
            }),
          },
          {
            id: EventId.make("evt:f1:ma"),
            type: "message.updated",
            threadId: forkId,
            runId: runF1,
            occurredAt: at(18),
            payload: makeAssistantMessage({
              id: msgF1A,
              threadId: forkId,
              runId: runF1,
              text: "Fork local answer",
              createdAt: at(18),
            }),
          },
          {
            id: EventId.make("evt:f1:ta"),
            type: "turn-item.updated",
            threadId: forkId,
            runId: runF1,
            occurredAt: at(18),
            payload: makeAssistantTurnItem({
              id: TurnItemId.make("ti:f1:a"),
              threadId: forkId,
              runId: runF1,
              messageId: msgF1A,
              ordinal: 3,
              text: "Fork local answer",
              now: at(18),
            }),
          },
          // Multi-hop grandchild fork from forkId at runF1.
          threadCreatedEvent(
            "evt:grandfork:create",
            makeThread(grandForkId, at(20), {
              projectId,
              title: "Grandchild Fork",
              lineage: {
                parentThreadId: forkId,
                relationshipToParent: "fork",
                rootThreadId: parentId,
              },
              forkedFrom: {
                type: "run",
                threadId: forkId,
                runId: runF1,
              },
            }),
          ),
          runCreatedEvent(
            "evt:g1:run",
            makeRun(grandForkId, runG1, at(21), { ordinal: 1, userMessageId: msgG1U }),
          ),
          {
            id: EventId.make("evt:g1:mu"),
            type: "message.updated",
            threadId: grandForkId,
            runId: runG1,
            occurredAt: at(21),
            payload: makeUserMessage({
              id: msgG1U,
              threadId: grandForkId,
              runId: runG1,
              text: "Grandfork prompt",
              createdAt: at(21),
            }),
          },
          {
            id: EventId.make("evt:g1:tu"),
            type: "turn-item.updated",
            threadId: grandForkId,
            runId: runG1,
            occurredAt: at(21),
            payload: makeUserTurnItem({
              id: TurnItemId.make("ti:g1:u"),
              threadId: grandForkId,
              runId: runG1,
              messageId: msgG1U,
              ordinal: 1,
              text: "Grandfork prompt",
              now: at(21),
            }),
          },
          {
            id: EventId.make("evt:g1:ma"),
            type: "message.updated",
            threadId: grandForkId,
            runId: runG1,
            occurredAt: at(22),
            payload: makeAssistantMessage({
              id: msgG1A,
              threadId: grandForkId,
              runId: runG1,
              text: "Grandfork conclusion",
              createdAt: at(22),
            }),
          },
          {
            id: EventId.make("evt:g1:ta"),
            type: "turn-item.updated",
            threadId: grandForkId,
            runId: runG1,
            occurredAt: at(22),
            payload: makeAssistantTurnItem({
              id: TurnItemId.make("ti:g1:a"),
              threadId: grandForkId,
              runId: runG1,
              messageId: msgG1A,
              ordinal: 2,
              text: "Grandfork conclusion",
              now: at(22),
            }),
          },
          // Ephemeral side-chat fork from parentId at runP2.
          threadCreatedEvent(
            "evt:sidechat:create",
            makeThread(sideChatForkId, at(25), {
              projectId,
              title: "[Postbox Triage] Release check",
              lineage: {
                parentThreadId: parentId,
                relationshipToParent: "fork",
                rootThreadId: parentId,
                sideChat: true,
              },
              forkedFrom: {
                type: "run",
                threadId: parentId,
                runId: runP2,
              },
            }),
          ),
          runCreatedEvent(
            "evt:s1:run",
            makeRun(sideChatForkId, runS1, at(26), { ordinal: 1, userMessageId: msgS1U }),
          ),
          {
            id: EventId.make("evt:s1:mu"),
            type: "message.updated",
            threadId: sideChatForkId,
            runId: runS1,
            occurredAt: at(26),
            payload: makeUserMessage({
              id: msgS1U,
              threadId: sideChatForkId,
              runId: runS1,
              text: "Triage incoming release mail",
              createdAt: at(26),
            }),
          },
          {
            id: EventId.make("evt:s1:tu"),
            type: "turn-item.updated",
            threadId: sideChatForkId,
            runId: runS1,
            occurredAt: at(26),
            payload: makeUserTurnItem({
              id: TurnItemId.make("ti:s1:u"),
              threadId: sideChatForkId,
              runId: runS1,
              messageId: msgS1U,
              ordinal: 1,
              text: "Triage incoming release mail",
              now: at(26),
            }),
          },
          {
            id: EventId.make("evt:s1:ma"),
            type: "message.updated",
            threadId: sideChatForkId,
            runId: runS1,
            occurredAt: at(27),
            payload: makeAssistantMessage({
              id: msgS1A,
              threadId: sideChatForkId,
              runId: runS1,
              text: "Forwarded with summary",
              createdAt: at(27),
            }),
          },
          {
            id: EventId.make("evt:s1:ta"),
            type: "turn-item.updated",
            threadId: sideChatForkId,
            runId: runS1,
            occurredAt: at(27),
            payload: makeAssistantTurnItem({
              id: TurnItemId.make("ti:s1:a"),
              threadId: sideChatForkId,
              runId: runS1,
              messageId: msgS1A,
              ordinal: 2,
              text: "Forwarded with summary",
              now: at(27),
            }),
          },
          // Delegated subagent (must NOT be treated as a fork).
          threadCreatedEvent(
            "evt:subagent:create",
            makeThread(subagentId, at(28), {
              projectId,
              title: "Delegated Worker",
              lineage: {
                parentThreadId: parentId,
                relationshipToParent: "subagent",
                rootThreadId: parentId,
              },
              forkedFrom: {
                type: "node",
                nodeId: NodeId.make("node:delegate-1"),
              },
            }),
          ),
          runCreatedEvent(
            "evt:sub1:run",
            makeRun(subagentId, runSub1, at(29), { ordinal: 1, userMessageId: msgSubU }),
          ),
          {
            id: EventId.make("evt:sub1:mu"),
            type: "message.updated",
            threadId: subagentId,
            runId: runSub1,
            occurredAt: at(29),
            payload: makeUserMessage({
              id: msgSubU,
              threadId: subagentId,
              runId: runSub1,
              text: "Subagent task",
              createdAt: at(29),
            }),
          },
          {
            id: EventId.make("evt:sub1:tu"),
            type: "turn-item.updated",
            threadId: subagentId,
            runId: runSub1,
            occurredAt: at(29),
            payload: makeUserTurnItem({
              id: TurnItemId.make("ti:sub1:u"),
              threadId: subagentId,
              runId: runSub1,
              messageId: msgSubU,
              ordinal: 1,
              text: "Subagent task",
              now: at(29),
            }),
          },
          {
            id: EventId.make("evt:sub1:ma"),
            type: "message.updated",
            threadId: subagentId,
            runId: runSub1,
            occurredAt: at(30),
            payload: makeAssistantMessage({
              id: msgSubA,
              threadId: subagentId,
              runId: runSub1,
              text: "Subagent done",
              createdAt: at(30),
            }),
          },
          {
            id: EventId.make("evt:sub1:ta"),
            type: "turn-item.updated",
            threadId: subagentId,
            runId: runSub1,
            occurredAt: at(30),
            payload: makeAssistantTurnItem({
              id: TurnItemId.make("ti:sub1:a"),
              threadId: subagentId,
              runId: runSub1,
              messageId: msgSubA,
              ordinal: 2,
              text: "Subagent done",
              now: at(30),
            }),
          },
        ]);

        // Verify native forks store ZERO duplicated parent messages/turn_items in SQLite.
        const forkStoredMessages = yield* sql<{ readonly message_id: string }>`
          SELECT message_id FROM orchestration_v2_projection_messages WHERE thread_id = ${forkId}
        `;
        expect(forkStoredMessages.map((row) => row.message_id).toSorted()).toEqual([
          msgF1A,
          msgF1U,
        ]);
        const forkStoredItems = yield* sql<{ readonly turn_item_id: string }>`
          SELECT turn_item_id FROM orchestration_v2_projection_turn_items WHERE thread_id = ${forkId}
        `;
        expect(forkStoredItems.map((row) => row.turn_item_id).toSorted()).toEqual([
          "ti:f1:a",
          "ti:f1:c",
          "ti:f1:u",
        ]);

        const scope = makeScope(parentId);

        // 1. Default t3_thread_read on regular fork returns ONLY fork-local items + accurate forkPrefix.
        const forkDeltaRead = yield* mcp.readThread(scope, { threadId: forkId });
        yield* encodeThreadRead(forkDeltaRead);
        expect(forkDeltaRead.items.map((item) => item.text)).toEqual([
          "Fork local question",
          "Fork local answer",
        ]);
        expect(forkDeltaRead.thread.itemCount).toBe(3);
        expect(forkDeltaRead.forkPrefix).toBeDefined();
        expect(forkDeltaRead.forkPrefix?.parentThreadId).toBe(parentId);
        expect(forkDeltaRead.forkPrefix?.parentLink).toContain(parentId);
        expect(forkDeltaRead.forkPrefix?.parentLink).toContain("Main Parent Thread");
        expect(forkDeltaRead.forkPrefix?.forkedFromRunId).toBe(runP2);
        expect(forkDeltaRead.forkPrefix?.forkedFromMessageId).toBe(msgP2A);
        expect(forkDeltaRead.forkPrefix?.forkedFromPosition).toBe(5);
        expect(forkDeltaRead.forkPrefix?.omittedPrefixItemCount).toBe(6);
        expect(forkDeltaRead.forkPrefix?.instruction).toContain("3 local items");
        expect(forkDeltaRead.forkPrefix?.instruction).toContain("6 shared prefix items omitted");
        expect(forkDeltaRead.forkPrefix?.instruction).toContain(`beforePosition=6`);
        expect(forkDeltaRead.note).toBe(forkDeltaRead.forkPrefix?.instruction);

        // Follow the EXACT beforePosition from forkPrefix.instruction on parentThreadId!
        const beforeMatch = forkDeltaRead.forkPrefix?.instruction.match(/beforePosition=(\d+)/);
        expect(beforeMatch?.[1]).toBe("6");
        const prefixBeforePosition = Number(beforeMatch![1]);

        const parentPrefixMessages = yield* mcp.readThread(scope, {
          threadId: forkDeltaRead.forkPrefix!.parentThreadId,
          beforePosition: prefixBeforePosition,
        });
        expect(parentPrefixMessages.items.map((item) => item.text)).toEqual([
          "Parent prompt 1",
          "Parent reply 1",
          "Parent prompt 2",
          "Parent boundary reply 2",
        ]);
        expect(parentPrefixMessages.items.at(-1)?.position).toBe(5);
        expect(parentPrefixMessages.hasMore).toBe(true);

        const parentPrefixActivity = yield* mcp.readThread(scope, {
          threadId: forkDeltaRead.forkPrefix!.parentThreadId,
          beforePosition: prefixBeforePosition,
          view: "activity",
        });
        expect(parentPrefixActivity.items.map((item) => item.position)).toEqual([0, 1, 2, 3, 4, 5]);
        expect(parentPrefixActivity.items.map((item) => item.type)).toEqual([
          "user_message",
          "reasoning",
          "assistant_message",
          "user_message",
          "command_execution",
          "assistant_message",
        ]);

        // 1b. Multi-hop grandchild fork (parent -> fork -> grandFork) points to forkId's local boundary!
        const grandForkRead = yield* mcp.readThread(scope, { threadId: grandForkId });
        expect(grandForkRead.items.map((item) => item.text)).toEqual([
          "Grandfork prompt",
          "Grandfork conclusion",
        ]);
        expect(grandForkRead.forkPrefix?.parentThreadId).toBe(forkId);
        expect(grandForkRead.forkPrefix?.forkedFromRunId).toBe(runF1);
        expect(grandForkRead.forkPrefix?.forkedFromMessageId).toBe(msgF1A);
        expect(grandForkRead.forkPrefix?.forkedFromPosition).toBe(2);
        expect(grandForkRead.forkPrefix?.omittedPrefixItemCount).toBe(9);
        const hopUpRead = yield* mcp.readThread(scope, {
          threadId: grandForkRead.forkPrefix!.parentThreadId,
          beforePosition: grandForkRead.forkPrefix!.forkedFromPosition! + 1,
        });
        expect(hopUpRead.items.map((item) => item.text)).toEqual([
          "Fork local question",
          "Fork local answer",
        ]);
        expect(hopUpRead.forkPrefix?.parentThreadId).toBe(parentId);
        expect(hopUpRead.forkPrefix?.forkedFromPosition).toBe(5);

        // 2. includeInheritedPrefix: true returns full stitched parent prefix + fork local messages (excluding Run 3).
        const fullForkRead = yield* mcp.readThread(scope, {
          threadId: forkId,
          includeInheritedPrefix: true,
          limit: 20,
        });
        expect(fullForkRead.forkPrefix).toBeUndefined();
        expect(fullForkRead.items.map((item) => item.text)).toEqual([
          "Parent prompt 1",
          "Parent reply 1",
          "Parent prompt 2",
          "Parent boundary reply 2",
          "Fork local question",
          "Fork local answer",
        ]);

        // 2b. sideChat: true fork defaults to delta-only + forkPrefix, and includeInheritedPrefix: true stitches parent prefix!
        const sideChatDelta = yield* mcp.readThread(scope, { threadId: sideChatForkId });
        expect(sideChatDelta.items.map((item) => item.text)).toEqual([
          "Triage incoming release mail",
          "Forwarded with summary",
        ]);
        expect(sideChatDelta.forkPrefix?.parentThreadId).toBe(parentId);
        expect(sideChatDelta.forkPrefix?.forkedFromPosition).toBe(5);
        expect(sideChatDelta.forkPrefix?.omittedPrefixItemCount).toBe(6);

        const sideChatFull = yield* mcp.readThread(scope, {
          threadId: sideChatForkId,
          includeInheritedPrefix: true,
          limit: 20,
        });
        expect(sideChatFull.forkPrefix).toBeUndefined();
        expect(sideChatFull.items.map((item) => item.text)).toEqual([
          "Parent prompt 1",
          "Parent reply 1",
          "Parent prompt 2",
          "Parent boundary reply 2",
          "Triage incoming release mail",
          "Forwarded with summary",
        ]);

        // 2c. Delegated subagent is NOT a fork and never receives forkPrefix.
        const subagentRead = yield* mcp.readThread(scope, { threadId: subagentId });
        expect(subagentRead.forkPrefix).toBeUndefined();
        expect(subagentRead.items.map((item) => item.text)).toEqual([
          "Subagent task",
          "Subagent done",
        ]);
      }).pipe(Effect.provide(makeTestLayer())),
  );

  it.effect(
    "lists childForks with kinds/metadata on parent/mailbox threads and allows reading archived ephemeral forks as delta-only",
    () =>
      Effect.gen(function* () {
        const mcp = yield* OrchestratorMcpService.OrchestratorMcpService;

        const mailboxBaseId = ThreadId.make("thread:mailbox-base");
        const baseRunId = RunId.make("run:mailbox-base-1");
        const baseMsgU = MessageId.make("msg:mb:u");
        const baseMsgA = MessageId.make("msg:mb:a");

        const triageForkId = ThreadId.make("postbox-triage:msg-001");
        const verifierForkId = ThreadId.make("t3-verifier:check-001");
        const reminderForkId = ThreadId.make("scheduled-reminder:daily-001");
        const sideChatForkId = ThreadId.make("thread:quick-sidechat");
        const plainForkId = ThreadId.make("thread:manual-fork");
        const subagentId = ThreadId.make("thread:mailbox-subagent");

        yield* seedEvents([
          threadCreatedEvent(
            "evt:mb:create",
            makeThread(mailboxBaseId, at(0), { projectId, title: "Mailbox Postbox Base" }),
          ),
          runCreatedEvent(
            "evt:mb:run",
            makeRun(mailboxBaseId, baseRunId, at(1), { ordinal: 1, userMessageId: baseMsgU }),
          ),
          {
            id: EventId.make("evt:mb:mu"),
            type: "message.updated",
            threadId: mailboxBaseId,
            runId: baseRunId,
            occurredAt: at(1),
            payload: makeUserMessage({
              id: baseMsgU,
              threadId: mailboxBaseId,
              runId: baseRunId,
              text: "Postbox system rules",
              createdAt: at(1),
            }),
          },
          {
            id: EventId.make("evt:mb:tu"),
            type: "turn-item.updated",
            threadId: mailboxBaseId,
            runId: baseRunId,
            occurredAt: at(1),
            payload: makeUserTurnItem({
              id: TurnItemId.make("ti:mb:u"),
              threadId: mailboxBaseId,
              runId: baseRunId,
              messageId: baseMsgU,
              ordinal: 1,
              text: "Postbox system rules",
              now: at(1),
            }),
          },
          {
            id: EventId.make("evt:mb:ma"),
            type: "message.updated",
            threadId: mailboxBaseId,
            runId: baseRunId,
            occurredAt: at(2),
            payload: makeAssistantMessage({
              id: baseMsgA,
              threadId: mailboxBaseId,
              runId: baseRunId,
              text: "Mailbox ready",
              createdAt: at(2),
            }),
          },
          {
            id: EventId.make("evt:mb:ta"),
            type: "turn-item.updated",
            threadId: mailboxBaseId,
            runId: baseRunId,
            occurredAt: at(2),
            payload: makeAssistantTurnItem({
              id: TurnItemId.make("ti:mb:a"),
              threadId: mailboxBaseId,
              runId: baseRunId,
              messageId: baseMsgA,
              ordinal: 2,
              text: "Mailbox ready",
              now: at(2),
            }),
          },
          // 1. Archived & settled postbox triage fork (2 local items)
          threadCreatedEvent(
            "evt:cf1:create",
            makeThread(triageForkId, at(10), {
              projectId,
              title: "[Postbox Triage] Build failure",
              lineage: {
                parentThreadId: mailboxBaseId,
                relationshipToParent: "fork",
                rootThreadId: mailboxBaseId,
                sideChat: true,
              },
              forkedFrom: { type: "run", threadId: mailboxBaseId, runId: baseRunId },
              archivedAt: at(12),
              settledOverride: "settled",
              settledAt: at(12),
              updatedAt: at(12),
            }),
          ),
          runCreatedEvent(
            "evt:cf1:run",
            makeRun(triageForkId, RunId.make("run:cf1"), at(11), {
              ordinal: 1,
              userMessageId: MessageId.make("msg:cf1:u"),
            }),
          ),
          {
            id: EventId.make("evt:cf1:mu"),
            type: "message.updated",
            threadId: triageForkId,
            runId: RunId.make("run:cf1"),
            occurredAt: at(11),
            payload: makeUserMessage({
              id: MessageId.make("msg:cf1:u"),
              threadId: triageForkId,
              runId: RunId.make("run:cf1"),
              text: "Triage CI build alert",
              createdAt: at(11),
            }),
          },
          {
            id: EventId.make("evt:cf1:tu"),
            type: "turn-item.updated",
            threadId: triageForkId,
            runId: RunId.make("run:cf1"),
            occurredAt: at(11),
            payload: makeUserTurnItem({
              id: TurnItemId.make("ti:cf1:u"),
              threadId: triageForkId,
              runId: RunId.make("run:cf1"),
              messageId: MessageId.make("msg:cf1:u"),
              ordinal: 1,
              text: "Triage CI build alert",
              now: at(11),
            }),
          },
          {
            id: EventId.make("evt:cf1:ma"),
            type: "message.updated",
            threadId: triageForkId,
            runId: RunId.make("run:cf1"),
            occurredAt: at(12),
            payload: makeAssistantMessage({
              id: MessageId.make("msg:cf1:a"),
              threadId: triageForkId,
              runId: RunId.make("run:cf1"),
              text: "Escalated urgent build alert",
              createdAt: at(12),
            }),
          },
          {
            id: EventId.make("evt:cf1:ta"),
            type: "turn-item.updated",
            threadId: triageForkId,
            runId: RunId.make("run:cf1"),
            occurredAt: at(12),
            payload: makeAssistantTurnItem({
              id: TurnItemId.make("ti:cf1:a"),
              threadId: triageForkId,
              runId: RunId.make("run:cf1"),
              messageId: MessageId.make("msg:cf1:a"),
              ordinal: 2,
              text: "Escalated urgent build alert",
              now: at(12),
            }),
          },
          // 2. Archived verifier fork (3 local items)
          threadCreatedEvent(
            "evt:cf2:create",
            makeThread(verifierForkId, at(20), {
              projectId,
              title: "[Verifier] Check release artifacts",
              lineage: {
                parentThreadId: mailboxBaseId,
                relationshipToParent: "fork",
                rootThreadId: mailboxBaseId,
                sideChat: true,
              },
              forkedFrom: { type: "run", threadId: mailboxBaseId, runId: baseRunId },
              archivedAt: at(22),
              updatedAt: at(22),
            }),
          ),
          runCreatedEvent(
            "evt:cf2:run",
            makeRun(verifierForkId, RunId.make("run:cf2"), at(21), {
              ordinal: 1,
              userMessageId: MessageId.make("msg:cf2:u"),
            }),
          ),
          {
            id: EventId.make("evt:cf2:mu"),
            type: "message.updated",
            threadId: verifierForkId,
            runId: RunId.make("run:cf2"),
            occurredAt: at(21),
            payload: makeUserMessage({
              id: MessageId.make("msg:cf2:u"),
              threadId: verifierForkId,
              runId: RunId.make("run:cf2"),
              text: "Verify checksums",
              createdAt: at(21),
            }),
          },
          {
            id: EventId.make("evt:cf2:tu"),
            type: "turn-item.updated",
            threadId: verifierForkId,
            runId: RunId.make("run:cf2"),
            occurredAt: at(21),
            payload: makeUserTurnItem({
              id: TurnItemId.make("ti:cf2:u"),
              threadId: verifierForkId,
              runId: RunId.make("run:cf2"),
              messageId: MessageId.make("msg:cf2:u"),
              ordinal: 1,
              text: "Verify checksums",
              now: at(21),
            }),
          },
          {
            id: EventId.make("evt:cf2:tc"),
            type: "turn-item.updated",
            threadId: verifierForkId,
            runId: RunId.make("run:cf2"),
            occurredAt: at(21),
            payload: makeCommandTurnItem({
              id: TurnItemId.make("ti:cf2:c"),
              threadId: verifierForkId,
              runId: RunId.make("run:cf2"),
              ordinal: 2,
              command: "sha256sum",
              output: "ok",
              now: at(21),
            }),
          },
          {
            id: EventId.make("evt:cf2:ma"),
            type: "message.updated",
            threadId: verifierForkId,
            runId: RunId.make("run:cf2"),
            occurredAt: at(22),
            payload: makeAssistantMessage({
              id: MessageId.make("msg:cf2:a"),
              threadId: verifierForkId,
              runId: RunId.make("run:cf2"),
              text: "Checksums valid",
              createdAt: at(22),
            }),
          },
          {
            id: EventId.make("evt:cf2:ta"),
            type: "turn-item.updated",
            threadId: verifierForkId,
            runId: RunId.make("run:cf2"),
            occurredAt: at(22),
            payload: makeAssistantTurnItem({
              id: TurnItemId.make("ti:cf2:a"),
              threadId: verifierForkId,
              runId: RunId.make("run:cf2"),
              messageId: MessageId.make("msg:cf2:a"),
              ordinal: 3,
              text: "Checksums valid",
              now: at(22),
            }),
          },
          // 3. Settled (unarchived) scheduled reminder fork (2 local items)
          threadCreatedEvent(
            "evt:cf3:create",
            makeThread(reminderForkId, at(30), {
              projectId,
              title: "Daily Digest Check",
              lineage: {
                parentThreadId: mailboxBaseId,
                relationshipToParent: "fork",
                rootThreadId: mailboxBaseId,
                sideChat: true,
              },
              forkedFrom: { type: "run", threadId: mailboxBaseId, runId: baseRunId },
              settledOverride: "settled",
              settledAt: at(32),
              updatedAt: at(32),
            }),
          ),
          runCreatedEvent(
            "evt:cf3:run",
            makeRun(reminderForkId, RunId.make("run:cf3"), at(31), {
              ordinal: 1,
              userMessageId: MessageId.make("msg:cf3:u"),
            }),
          ),
          {
            id: EventId.make("evt:cf3:mu"),
            type: "message.updated",
            threadId: reminderForkId,
            runId: RunId.make("run:cf3"),
            occurredAt: at(31),
            payload: makeUserMessage({
              id: MessageId.make("msg:cf3:u"),
              threadId: reminderForkId,
              runId: RunId.make("run:cf3"),
              text: "Scheduled reminder fired",
              scheduledTaskId: ScheduledTaskId.make("sched:daily"),
              createdAt: at(31),
            }),
          },
          {
            id: EventId.make("evt:cf3:tu"),
            type: "turn-item.updated",
            threadId: reminderForkId,
            runId: RunId.make("run:cf3"),
            occurredAt: at(31),
            payload: makeUserTurnItem({
              id: TurnItemId.make("ti:cf3:u"),
              threadId: reminderForkId,
              runId: RunId.make("run:cf3"),
              messageId: MessageId.make("msg:cf3:u"),
              ordinal: 1,
              text: "Scheduled reminder fired",
              now: at(31),
            }),
          },
          {
            id: EventId.make("evt:cf3:ma"),
            type: "message.updated",
            threadId: reminderForkId,
            runId: RunId.make("run:cf3"),
            occurredAt: at(32),
            payload: makeAssistantMessage({
              id: MessageId.make("msg:cf3:a"),
              threadId: reminderForkId,
              runId: RunId.make("run:cf3"),
              text: "Reminder acknowledged",
              createdAt: at(32),
            }),
          },
          {
            id: EventId.make("evt:cf3:ta"),
            type: "turn-item.updated",
            threadId: reminderForkId,
            runId: RunId.make("run:cf3"),
            occurredAt: at(32),
            payload: makeAssistantTurnItem({
              id: TurnItemId.make("ti:cf3:a"),
              threadId: reminderForkId,
              runId: RunId.make("run:cf3"),
              messageId: MessageId.make("msg:cf3:a"),
              ordinal: 2,
              text: "Reminder acknowledged",
              now: at(32),
            }),
          },
          // 4. Generic side_chat fork (1 local item)
          threadCreatedEvent(
            "evt:cf4:create",
            makeThread(sideChatForkId, at(40), {
              projectId,
              title: "Quick Side Question",
              lineage: {
                parentThreadId: mailboxBaseId,
                relationshipToParent: "fork",
                rootThreadId: mailboxBaseId,
                sideChat: true,
              },
              forkedFrom: { type: "run", threadId: mailboxBaseId, runId: baseRunId },
              updatedAt: at(41),
            }),
          ),
          runCreatedEvent(
            "evt:cf4:run",
            makeRun(sideChatForkId, RunId.make("run:cf4"), at(41), {
              ordinal: 1,
              userMessageId: MessageId.make("msg:cf4:u"),
            }),
          ),
          {
            id: EventId.make("evt:cf4:mu"),
            type: "message.updated",
            threadId: sideChatForkId,
            runId: RunId.make("run:cf4"),
            occurredAt: at(41),
            payload: makeUserMessage({
              id: MessageId.make("msg:cf4:u"),
              threadId: sideChatForkId,
              runId: RunId.make("run:cf4"),
              text: "Side question",
              createdAt: at(41),
            }),
          },
          {
            id: EventId.make("evt:cf4:tu"),
            type: "turn-item.updated",
            threadId: sideChatForkId,
            runId: RunId.make("run:cf4"),
            occurredAt: at(41),
            payload: makeUserTurnItem({
              id: TurnItemId.make("ti:cf4:u"),
              threadId: sideChatForkId,
              runId: RunId.make("run:cf4"),
              messageId: MessageId.make("msg:cf4:u"),
              ordinal: 1,
              text: "Side question",
              now: at(41),
            }),
          },
          // 5. Regular non-ephemeral fork (0 local items)
          threadCreatedEvent(
            "evt:cf5:create",
            makeThread(plainForkId, at(50), {
              projectId,
              title: "Manual Exploration Fork",
              lineage: {
                parentThreadId: mailboxBaseId,
                relationshipToParent: "fork",
                rootThreadId: mailboxBaseId,
              },
              forkedFrom: { type: "run", threadId: mailboxBaseId, runId: baseRunId },
              updatedAt: at(50),
            }),
          ),
          // Subagent child (must NOT appear in childForks)
          threadCreatedEvent(
            "evt:sub:create",
            makeThread(subagentId, at(55), {
              projectId,
              title: "Not A Fork",
              lineage: {
                parentThreadId: mailboxBaseId,
                relationshipToParent: "subagent",
                rootThreadId: mailboxBaseId,
              },
              forkedFrom: {
                type: "node",
                nodeId: NodeId.make("node:sub-mb"),
              },
              updatedAt: at(55),
            }),
          ),
        ]);

        const scope = makeScope(mailboxBaseId);

        // Reading mailbox base thread lists only genuine conversation/side-chat forks (excluding
        // implicit job forks such as postbox-triage, verifier, and scheduled-reminder forks).
        const baseRead = yield* mcp.readThread(scope, { threadId: mailboxBaseId });
        yield* encodeThreadRead(baseRead);
        expect(baseRead.totalForkCount).toBe(2);
        expect(
          baseRead.childForks?.map((f) => [f.threadId, f.kind, f.archived, f.localItemCount]),
        ).toEqual([
          [plainForkId, "fork", false, 0],
          [sideChatForkId, "side_chat", false, 1],
        ]);
        for (const fork of baseRead.childForks ?? []) {
          expect(fork.link).toContain(fork.threadId);
          expect(fork.forkedFromRunId).toBe(baseRunId);
        }

        // forksLimit bounds returned entries while keeping accurate totalForkCount.
        const boundedRead = yield* mcp.readThread(scope, {
          threadId: mailboxBaseId,
          forksLimit: 1,
        });
        expect(boundedRead.childForks).toHaveLength(1);
        expect(boundedRead.totalForkCount).toBe(2);

        // includeArchivedForks: false filters out archived forks.
        const unarchivedOnlyRead = yield* mcp.readThread(scope, {
          threadId: mailboxBaseId,
          includeArchivedForks: false,
        });
        expect(unarchivedOnlyRead.totalForkCount).toBe(2);
        expect(unarchivedOnlyRead.childForks?.every((f) => !f.archived)).toBe(true);

        // includeForks: false omits childForks and totalForkCount.
        const withoutForksRead = yield* mcp.readThread(scope, {
          threadId: mailboxBaseId,
          includeForks: false,
        });
        expect(withoutForksRead.childForks).toBeUndefined();
        expect(withoutForksRead.totalForkCount).toBeUndefined();

        // Reading an archived & settled ephemeral triage fork succeeds cleanly and returns ONLY its delta!
        const archivedForkRead = yield* mcp.readThread(scope, { threadId: triageForkId });
        yield* encodeThreadRead(archivedForkRead);
        expect(archivedForkRead.items.map((item) => item.text)).toEqual([
          "Triage CI build alert",
          "Escalated urgent build alert",
        ]);
        expect(archivedForkRead.forkPrefix?.parentThreadId).toBe(mailboxBaseId);
        expect(archivedForkRead.forkPrefix?.forkedFromRunId).toBe(baseRunId);
        expect(archivedForkRead.forkPrefix?.forkedFromPosition).toBe(1);
        expect(archivedForkRead.forkPrefix?.omittedPrefixItemCount).toBe(2);
      }).pipe(Effect.provide(makeTestLayer())),
  );

  it.effect(
    "compacts redundant prefix handoffs on archived/settled ephemeral forks while preserving 100% of local messages, tool calls, and forkedFrom pointers",
    () =>
      Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const projections = yield* ProjectionStore.ProjectionStoreV2;
        const mcp = yield* OrchestratorMcpService.OrchestratorMcpService;
        const sql = yield* SqlClient.SqlClient;

        const parentId = ThreadId.make("thread:compact-parent");
        const parentRunId = RunId.make("run:compact-parent-1");
        const parentMsgU = MessageId.make("msg:cp:u");
        const parentMsgA = MessageId.make("msg:cp:a");

        const immediateForkId = ThreadId.make("postbox-triage:compact-immediate");
        const sweepForkId = ThreadId.make("t3-verifier:compact-sweep");
        const activeEphemeralId = ThreadId.make("postbox-triage:still-active");
        const regularArchivedForkId = ThreadId.make("thread:regular-archived-fork");

        const largePrefixCopy = `COPIED PARENT TRANSCRIPT BLOB: ${"X".repeat(6_000)}`;
        const largeSideChatCopy = `COPIED SIDECHAT CONTEXT BLOB: ${"Y".repeat(6_000)}`;

        const fromProviderThreadId = ProviderThreadId.make("pt:compact-parent");
        const toProviderThreadId = ProviderThreadId.make("pt:compact-fork");

        const makeFullSummaryHandoff = (
          id: ContextHandoffId,
          threadId: ThreadId,
          targetRunId: RunId,
        ): OrchestrationV2ContextHandoff => ({
          id,
          threadId,
          targetRunId,
          fromProviderThreadIds: [fromProviderThreadId],
          toProviderThreadId,
          coveredRunOrdinals: {
            from: PositiveInt.make(1),
            to: PositiveInt.make(1),
          },
          strategy: "full_thread_summary",
          status: "ready",
          summaryMessageId: null,
          summaryText: largePrefixCopy,
          history: {
            messages: [
              {
                role: "user",
                text: largePrefixCopy,
                threadId: parentId,
                runId: parentRunId,
                itemId: TurnItemId.make("ti:cp:u"),
                providerThreadId: fromProviderThreadId,
                status: "completed",
                kind: "user_message",
              },
            ],
            coverage: "runs 1..1",
            omittedItems: NonNegativeInt.make(0),
          },
          delivery: {
            nativeThreadId: "native:compact-fork",
            status: "injected",
            runId: targetRunId,
            itemIds: [TurnItemId.make("ti:cp:u")],
          },
          createdByProviderInstanceId: providerInstanceId,
          createdAt: at(10),
          updatedAt: at(10),
        });

        const makeSideChatHandoff = (
          id: ContextHandoffId,
          threadId: ThreadId,
          targetRunId: RunId,
          transferId: ContextTransferId,
        ): OrchestrationV2ContextHandoff => ({
          id,
          threadId,
          targetRunId,
          transferId,
          fromProviderThreadIds: [fromProviderThreadId],
          toProviderThreadId,
          coveredRunOrdinals: {
            from: PositiveInt.make(1),
            to: PositiveInt.make(1),
          },
          strategy: "manual_context",
          status: "ready",
          summaryMessageId: null,
          summaryText: largeSideChatCopy,
          createdByProviderInstanceId: providerInstanceId,
          createdAt: at(10),
          updatedAt: at(10),
        });

        const makeHandoffTurnItem = (
          id: TurnItemId,
          threadId: ThreadId,
          runId: RunId,
          contextHandoffId: ContextHandoffId,
          ordinal: number,
        ): OrchestrationV2TurnItem => ({
          id,
          threadId,
          runId,
          nodeId: null,
          providerThreadId: null,
          providerTurnId: null,
          nativeItemRef: null,
          parentItemId: null,
          ordinal,
          type: "handoff",
          contextHandoffId,
          fromProviderThreadIds: [fromProviderThreadId],
          toProviderThreadId,
          fromProviderInstanceIds: [providerInstanceId],
          toProviderInstanceId: providerInstanceId,
          toModel: modelSelection.model,
          strategy: "full_thread_summary",
          summary: largePrefixCopy,
          status: "completed",
          title: "Context handoff",
          startedAt: at(10),
          completedAt: at(10),
          updatedAt: at(10),
        });

        const makeDynamicToolItem = (
          id: TurnItemId,
          threadId: ThreadId,
          runId: RunId,
          ordinal: number,
        ): OrchestrationV2TurnItem => ({
          id,
          threadId,
          runId,
          nodeId: null,
          providerThreadId: null,
          providerTurnId: null,
          nativeItemRef: null,
          parentItemId: null,
          ordinal,
          type: "dynamic_tool",
          status: "completed",
          title: null,
          toolName: "t3_mailbox_triage",
          input: { action: "forward", compactSummary: "Important release review." },
          output: { forwarded: true },
          startedAt: at(11),
          completedAt: at(11),
          updatedAt: at(11),
        });

        const immRunId = RunId.make("run:imm-1");
        const immSummaryId = ContextHandoffId.make("ch:imm-summary");
        const immSideId = ContextHandoffId.make("ch:imm-side");
        const immHandoffItemId = TurnItemId.make("ti:imm:handoff");
        const immToolItemId = TurnItemId.make("ti:imm:tool");

        const sweepRunId = RunId.make("run:sweep-1");
        const sweepSummaryId = ContextHandoffId.make("ch:sweep-summary");
        const sweepHandoffItemId = TurnItemId.make("ti:sweep:handoff");

        const activeRunId = RunId.make("run:active-eph-1");
        const activeSummaryId = ContextHandoffId.make("ch:active-summary");

        const regularRunId = RunId.make("run:reg-arch-1");
        const regularSummaryId = ContextHandoffId.make("ch:reg-summary");

        yield* seedEvents([
          threadCreatedEvent(
            "evt:cp:create",
            makeThread(parentId, at(0), { projectId, title: "Compact Parent" }),
          ),
          runCreatedEvent(
            "evt:cp:run",
            makeRun(parentId, parentRunId, at(1), { ordinal: 1, userMessageId: parentMsgU }),
          ),
          {
            id: EventId.make("evt:cp:mu"),
            type: "message.updated",
            threadId: parentId,
            runId: parentRunId,
            occurredAt: at(1),
            payload: makeUserMessage({
              id: parentMsgU,
              threadId: parentId,
              runId: parentRunId,
              text: "Parent original prompt",
              createdAt: at(1),
            }),
          },
          {
            id: EventId.make("evt:cp:tu"),
            type: "turn-item.updated",
            threadId: parentId,
            runId: parentRunId,
            occurredAt: at(1),
            payload: makeUserTurnItem({
              id: TurnItemId.make("ti:cp:u"),
              threadId: parentId,
              runId: parentRunId,
              messageId: parentMsgU,
              ordinal: 1,
              text: "Parent original prompt",
              now: at(1),
            }),
          },
          {
            id: EventId.make("evt:cp:ma"),
            type: "message.updated",
            threadId: parentId,
            runId: parentRunId,
            occurredAt: at(2),
            payload: makeAssistantMessage({
              id: parentMsgA,
              threadId: parentId,
              runId: parentRunId,
              text: "Parent original reply",
              createdAt: at(2),
            }),
          },
          {
            id: EventId.make("evt:cp:ta"),
            type: "turn-item.updated",
            threadId: parentId,
            runId: parentRunId,
            occurredAt: at(2),
            payload: makeAssistantTurnItem({
              id: TurnItemId.make("ti:cp:a"),
              threadId: parentId,
              runId: parentRunId,
              messageId: parentMsgA,
              ordinal: 2,
              text: "Parent original reply",
              now: at(2),
            }),
          },
          // Ephemeral fork #1: will be archived via orchestrator.dispatch("thread.archive") -> immediate compaction!
          threadCreatedEvent(
            "evt:imm:create",
            makeThread(immediateForkId, at(10), {
              projectId,
              title: "[Postbox Triage] Immediate Compaction",
              lineage: {
                parentThreadId: parentId,
                relationshipToParent: "fork",
                rootThreadId: parentId,
                sideChat: true,
              },
              forkedFrom: { type: "run", threadId: parentId, runId: parentRunId },
            }),
          ),
          runCreatedEvent(
            "evt:imm:run",
            makeRun(immediateForkId, immRunId, at(11), {
              ordinal: 1,
              userMessageId: MessageId.make("msg:imm:u"),
              contextHandoffId: immSummaryId,
            }),
          ),
          {
            id: EventId.make("evt:imm:ch1"),
            type: "context-handoff.updated",
            threadId: immediateForkId,
            runId: immRunId,
            occurredAt: at(11),
            payload: makeFullSummaryHandoff(immSummaryId, immediateForkId, immRunId),
          },
          {
            id: EventId.make("evt:imm:ch2"),
            type: "context-handoff.updated",
            threadId: immediateForkId,
            runId: immRunId,
            occurredAt: at(11),
            payload: makeSideChatHandoff(
              immSideId,
              immediateForkId,
              immRunId,
              ContextTransferId.make("ct:imm-side"),
            ),
          },
          {
            id: EventId.make("evt:imm:th"),
            type: "turn-item.updated",
            threadId: immediateForkId,
            runId: immRunId,
            occurredAt: at(11),
            payload: makeHandoffTurnItem(
              immHandoffItemId,
              immediateForkId,
              immRunId,
              immSummaryId,
              1,
            ),
          },
          {
            id: EventId.make("evt:imm:mu"),
            type: "message.updated",
            threadId: immediateForkId,
            runId: immRunId,
            occurredAt: at(11),
            payload: makeUserMessage({
              id: MessageId.make("msg:imm:u"),
              threadId: immediateForkId,
              runId: immRunId,
              text: "Incoming mail to triage",
              createdAt: at(11),
            }),
          },
          {
            id: EventId.make("evt:imm:tu"),
            type: "turn-item.updated",
            threadId: immediateForkId,
            runId: immRunId,
            occurredAt: at(11),
            payload: makeUserTurnItem({
              id: TurnItemId.make("ti:imm:u"),
              threadId: immediateForkId,
              runId: immRunId,
              messageId: MessageId.make("msg:imm:u"),
              ordinal: 2,
              text: "Incoming mail to triage",
              now: at(11),
            }),
          },
          {
            id: EventId.make("evt:imm:ttool"),
            type: "turn-item.updated",
            threadId: immediateForkId,
            runId: immRunId,
            occurredAt: at(12),
            payload: makeDynamicToolItem(immToolItemId, immediateForkId, immRunId, 3),
          },
          {
            id: EventId.make("evt:imm:ma"),
            type: "message.updated",
            threadId: immediateForkId,
            runId: immRunId,
            occurredAt: at(13),
            payload: makeAssistantMessage({
              id: MessageId.make("msg:imm:a"),
              threadId: immediateForkId,
              runId: immRunId,
              text: "Decision: forwarded to main agent",
              createdAt: at(13),
            }),
          },
          {
            id: EventId.make("evt:imm:ta"),
            type: "turn-item.updated",
            threadId: immediateForkId,
            runId: immRunId,
            occurredAt: at(13),
            payload: makeAssistantTurnItem({
              id: TurnItemId.make("ti:imm:a"),
              threadId: immediateForkId,
              runId: immRunId,
              messageId: MessageId.make("msg:imm:a"),
              ordinal: 4,
              text: "Decision: forwarded to main agent",
              now: at(13),
            }),
          },
          // Ephemeral fork #2: already settled (pre-existing) -> compacted by ProjectionStore.compactEphemeralForkHandoffs() sweep!
          threadCreatedEvent(
            "evt:sweep:create",
            makeThread(sweepForkId, at(20), {
              projectId,
              title: "[Verifier] Pre-existing Settled Fork",
              lineage: {
                parentThreadId: parentId,
                relationshipToParent: "fork",
                rootThreadId: parentId,
                sideChat: true,
              },
              forkedFrom: { type: "run", threadId: parentId, runId: parentRunId },
              settledOverride: "settled",
              settledAt: at(22),
            }),
          ),
          runCreatedEvent(
            "evt:sweep:run",
            makeRun(sweepForkId, sweepRunId, at(21), {
              ordinal: 1,
              userMessageId: MessageId.make("msg:sweep:u"),
              contextHandoffId: sweepSummaryId,
            }),
          ),
          {
            id: EventId.make("evt:sweep:ch"),
            type: "context-handoff.updated",
            threadId: sweepForkId,
            runId: sweepRunId,
            occurredAt: at(21),
            payload: makeFullSummaryHandoff(sweepSummaryId, sweepForkId, sweepRunId),
          },
          {
            id: EventId.make("evt:sweep:th"),
            type: "turn-item.updated",
            threadId: sweepForkId,
            runId: sweepRunId,
            occurredAt: at(21),
            payload: makeHandoffTurnItem(
              sweepHandoffItemId,
              sweepForkId,
              sweepRunId,
              sweepSummaryId,
              1,
            ),
          },
          {
            id: EventId.make("evt:sweep:mu"),
            type: "message.updated",
            threadId: sweepForkId,
            runId: sweepRunId,
            occurredAt: at(21),
            payload: makeUserMessage({
              id: MessageId.make("msg:sweep:u"),
              threadId: sweepForkId,
              runId: sweepRunId,
              text: "Verify migration script",
              createdAt: at(21),
            }),
          },
          {
            id: EventId.make("evt:sweep:tu"),
            type: "turn-item.updated",
            threadId: sweepForkId,
            runId: sweepRunId,
            occurredAt: at(21),
            payload: makeUserTurnItem({
              id: TurnItemId.make("ti:sweep:u"),
              threadId: sweepForkId,
              runId: sweepRunId,
              messageId: MessageId.make("msg:sweep:u"),
              ordinal: 2,
              text: "Verify migration script",
              now: at(21),
            }),
          },
          {
            id: EventId.make("evt:sweep:ma"),
            type: "message.updated",
            threadId: sweepForkId,
            runId: sweepRunId,
            occurredAt: at(22),
            payload: makeAssistantMessage({
              id: MessageId.make("msg:sweep:a"),
              threadId: sweepForkId,
              runId: sweepRunId,
              text: "Migration verified cleanly",
              createdAt: at(22),
            }),
          },
          {
            id: EventId.make("evt:sweep:ta"),
            type: "turn-item.updated",
            threadId: sweepForkId,
            runId: sweepRunId,
            occurredAt: at(22),
            payload: makeAssistantTurnItem({
              id: TurnItemId.make("ti:sweep:a"),
              threadId: sweepForkId,
              runId: sweepRunId,
              messageId: MessageId.make("msg:sweep:a"),
              ordinal: 3,
              text: "Migration verified cleanly",
              now: at(22),
            }),
          },
          // Active (not archived, not settled) ephemeral fork -> must NOT be compacted yet.
          threadCreatedEvent(
            "evt:act:create",
            makeThread(activeEphemeralId, at(30), {
              projectId,
              title: "[Postbox Triage] Active",
              lineage: {
                parentThreadId: parentId,
                relationshipToParent: "fork",
                rootThreadId: parentId,
                sideChat: true,
              },
              forkedFrom: { type: "run", threadId: parentId, runId: parentRunId },
            }),
          ),
          runCreatedEvent(
            "evt:act:run",
            makeRun(activeEphemeralId, activeRunId, at(31), {
              ordinal: 1,
              userMessageId: MessageId.make("msg:act:u"),
              contextHandoffId: activeSummaryId,
            }),
          ),
          {
            id: EventId.make("evt:act:ch"),
            type: "context-handoff.updated",
            threadId: activeEphemeralId,
            runId: activeRunId,
            occurredAt: at(31),
            payload: makeFullSummaryHandoff(activeSummaryId, activeEphemeralId, activeRunId),
          },
          // Archived non-ephemeral user fork -> must NOT be compacted.
          threadCreatedEvent(
            "evt:reg:create",
            makeThread(regularArchivedForkId, at(40), {
              projectId,
              title: "User Archived Branch",
              lineage: {
                parentThreadId: parentId,
                relationshipToParent: "fork",
                rootThreadId: parentId,
              },
              forkedFrom: { type: "run", threadId: parentId, runId: parentRunId },
              archivedAt: at(42),
            }),
          ),
          runCreatedEvent(
            "evt:reg:run",
            makeRun(regularArchivedForkId, regularRunId, at(41), {
              ordinal: 1,
              userMessageId: MessageId.make("msg:reg:u"),
              contextHandoffId: regularSummaryId,
            }),
          ),
          {
            id: EventId.make("evt:reg:ch"),
            type: "context-handoff.updated",
            threadId: regularArchivedForkId,
            runId: regularRunId,
            occurredAt: at(41),
            payload: makeFullSummaryHandoff(regularSummaryId, regularArchivedForkId, regularRunId),
          },
        ]);

        // 1. Archiving immediateForkId via Orchestrator compacts its redundant prefix handoffs immediately!
        yield* orchestrator.dispatch({
          type: "thread.archive",
          commandId: CommandId.make("cmd:archive-imm"),
          threadId: immediateForkId,
        });

        const immRecords = yield* projections.getThreadRecords(immediateForkId, [
          "contextHandoffs",
          "messages",
          "turnItems",
        ]);
        expect(immRecords.thread.archivedAt).not.toBeNull();
        expect(immRecords.thread.forkedFrom).toEqual({
          type: "run",
          threadId: parentId,
          runId: parentRunId,
        });
        expect(immRecords.contextHandoffs).toHaveLength(2);
        for (const handoff of immRecords.contextHandoffs) {
          expect(handoff.compactedPrefixPointer).toBe(true);
          expect(handoff.sourceThreadId).toBe(parentId);
          expect(handoff.sourceRunId).toBe(parentRunId);
          expect(handoff.history).toBeUndefined();
          expect(JSON.parse(handoff.summaryText)).toEqual({
            compactedPrefixPointer: true,
            sourceThreadId: parentId,
            sourceRunId: parentRunId,
          });
        }
        const immHandoffItem = immRecords.turnItems.find((item) => item.id === immHandoffItemId);
        expect(immHandoffItem?.type).toBe("handoff");
        if (immHandoffItem?.type === "handoff") {
          expect(immHandoffItem.summary).toBeDefined();
          expect(JSON.parse(immHandoffItem.summary ?? "")).toEqual({
            compactedPrefixPointer: true,
            sourceThreadId: parentId,
            sourceRunId: parentRunId,
          });
        }
        // 100% of local messages & tool calls remain intact!
        expect(immRecords.messages.map((m) => m.text)).toEqual([
          "Incoming mail to triage",
          "Decision: forwarded to main agent",
        ]);
        const immTool = immRecords.turnItems.find((item) => item.id === immToolItemId);
        expect(immTool?.type).toBe("dynamic_tool");
        if (immTool?.type === "dynamic_tool") {
          expect(immTool.toolName).toBe("t3_mailbox_triage");
          expect(immTool.output).toEqual({ forwarded: true });
        }

        // 2. Sweep compaction compacts pre-existing settled ephemeral fork (sweepForkId), leaving active & regular forks untouched.
        const sweepBeforeBytes = (yield* sql<{ readonly payload_json: string }>`
            SELECT payload_json FROM orchestration_v2_projection_context_handoffs
            WHERE context_handoff_id = ${sweepSummaryId}
          `)[0]!.payload_json.length;

        const firstSweep = yield* projections.compactEphemeralForkHandoffs!();
        expect(firstSweep.compactedThreadCount).toBe(1);
        expect(firstSweep.compactedHandoffCount).toBe(1);
        expect(firstSweep.compactedTurnItemCount).toBe(1);
        expect(firstSweep.bytesSaved).toBeGreaterThan(10_000);

        const sweepAfterBytes = (yield* sql<{ readonly payload_json: string }>`
            SELECT payload_json FROM orchestration_v2_projection_context_handoffs
            WHERE context_handoff_id = ${sweepSummaryId}
          `)[0]!.payload_json.length;
        expect(sweepAfterBytes).toBeLessThan(1_000);
        expect(sweepBeforeBytes - sweepAfterBytes).toBeGreaterThan(10_000);

        // Idempotent on second sweep.
        const secondSweep = yield* projections.compactEphemeralForkHandoffs!();
        expect(secondSweep).toEqual({
          compactedHandoffCount: 0,
          compactedTurnItemCount: 0,
          compactedThreadCount: 0,
          bytesSaved: 0,
        });

        // Active ephemeral fork and non-ephemeral archived fork kept their original handoff text.
        const activeRecords = yield* projections.getThreadRecords(activeEphemeralId, [
          "contextHandoffs",
        ]);
        expect(activeRecords.contextHandoffs[0]?.compactedPrefixPointer).toBeUndefined();
        expect(activeRecords.contextHandoffs[0]?.summaryText).toBe(largePrefixCopy);

        const regularRecords = yield* projections.getThreadRecords(regularArchivedForkId, [
          "contextHandoffs",
        ]);
        expect(regularRecords.contextHandoffs[0]?.compactedPrefixPointer).toBeUndefined();
        expect(regularRecords.contextHandoffs[0]?.summaryText).toBe(largePrefixCopy);

        // 3. Both compacted ephemeral forks remain queryable via t3_thread_read (messages + tool activity) and retain forkPrefix!
        const scope = makeScope(parentId);
        const immActivityRead = yield* mcp.readThread(scope, {
          threadId: immediateForkId,
          view: "activity",
        });
        expect(immActivityRead.forkPrefix?.parentThreadId).toBe(parentId);
        expect(immActivityRead.forkPrefix?.forkedFromRunId).toBe(parentRunId);
        expect(immActivityRead.items.some((item) => item.type === "dynamic_tool")).toBe(true);
        expect(immActivityRead.items.map((item) => item.text)).toContain(
          "Decision: forwarded to main agent",
        );

        const sweepRead = yield* mcp.readThread(scope, { threadId: sweepForkId });
        expect(sweepRead.items.map((item) => item.text)).toEqual([
          "Verify migration script",
          "Migration verified cleanly",
        ]);
        expect(sweepRead.forkPrefix?.parentThreadId).toBe(parentId);
        expect(sweepRead.forkPrefix?.omittedPrefixItemCount).toBe(2);
      }).pipe(Effect.provide(makeTestLayer())),
  );
});
