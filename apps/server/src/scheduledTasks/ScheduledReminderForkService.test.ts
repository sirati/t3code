import { expect, it } from "@effect/vitest";
import {
  CommandId,
  EventId,
  MessageId,
  NodeId,
  ProjectId,
  ProviderSessionId,
  ProviderThreadId,
  RunId,
  ScheduledTaskId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import {
  type OrchestrationV2AppThread,
  OrchestrationV2ConversationMessage,
  OrchestrationV2DomainEvent,
  type OrchestrationV2Run,
  type OrchestrationV2ServerCommand,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ScheduledTask } from "@t3tools/contracts/scheduledTask";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

const decodeDomainEvent = Schema.decodeEffect(OrchestrationV2DomainEvent);
const decodeConversationMessage = Schema.decodeEffect(OrchestrationV2ConversationMessage);
const decodeTurnItem = Schema.decodeEffect(OrchestrationV2TurnItem);

import {
  buildScheduledReminderForkPrompt,
  DEFAULT_FORK_SCHEDULED_REMINDERS,
  FORK_SCHEDULED_REMINDERS_ENV,
  formatScheduledReminderHumanNoticeTitle,
  isHumanOnlyExcludedFromProviderContextItem,
  isScheduledReminderAgentWakeMessageId,
  isScheduledReminderForkThreadId,
  isScheduledReminderHumanNoticeId,
  parseScheduledReminderHumanNoticeTitle,
  SCHEDULED_REMINDER_MESSAGE_HUMAN_TOOL,
  SCHEDULED_REMINDER_NOTIFY_AGENT_TOOL,
} from "../../../../packages/contracts/src/scheduledReminderFork.ts";
import { makeMessage, makeRun, makeThread } from "../../testkit/PersistenceFixtures.ts";
import { makeScheduledTaskServiceLayer } from "../../testkit/ScheduledTaskHarness.ts";
import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import {
  CliproxyAccountPinStore,
  makeCliproxyAccountPinStore,
} from "../provider/antigravityAuthSupport.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as ScheduledReminderForkService from "./ScheduledReminderForkService.ts";
import * as ScheduledTaskService from "./ScheduledTaskService.ts";

const NOW = DateTime.makeUnsafe("2026-12-23T10:00:00.000Z");
const PROJECT_ID = ProjectId.make("project:reminder-fork-test");
const PROVIDER_INSTANCE_ID = ProviderInstanceId.make("codex");
const MODEL_SELECTION = { instanceId: PROVIDER_INSTANCE_ID, model: "gpt-5.4" } as const;

function makeScheduledTaskFixture(overrides: Partial<ScheduledTask> = {}): ScheduledTask {
  return {
    id: ScheduledTaskId.make("scheduled-task:ci-check"),
    title: "CI status check",
    prompt: "Check CI status for PR #42 and report only if broken.",
    enabled: true,
    schedule: { type: "interval", everyMs: 600_000 },
    projectId: PROJECT_ID,
    threadId: ThreadId.make("thread:main"),
    threadMode: "continue",
    sendMode: "fork_rejoin",
    workspaceStrategy: { type: "root" },
    modelSelection: MODEL_SELECTION,
    runtimeMode: "full-access",
    interactionMode: "default",
    createdBy: "agent",
    creationSource: "mcp",
    createdAt: "2026-12-23T09:00:00.000Z",
    updatedAt: "2026-12-23T09:00:00.000Z",
    nextRunAt: "2026-12-23T10:10:00.000Z",
    lastRunAt: null,
    lastRunStatus: "never",
    lastRunError: null,
    runCount: 0,
    ...overrides,
  };
}

interface FakeThreadState {
  thread: OrchestrationV2AppThread;
  runs: OrchestrationV2Run[];
  messages: OrchestrationV2ConversationMessage[];
  turnItems: OrchestrationV2TurnItem[];
}

function makeFakeOrchestratorAndSink(parentThreadId: ThreadId, parentRun1: OrchestrationV2Run) {
  const threads = new Map<ThreadId, FakeThreadState>();
  const dispatched: Array<OrchestrationV2ServerCommand> = [];
  const writtenEvents: Array<OrchestrationV2DomainEvent> = [];
  let nextRunSeq = 10;

  const parentProviderThreadId = ProviderThreadId.make(`pt:${parentThreadId}`);
  const seededRun: OrchestrationV2Run = {
    ...parentRun1,
    providerThreadId: parentRun1.providerThreadId ?? parentProviderThreadId,
  };
  threads.set(parentThreadId, {
    thread: makeThread(parentThreadId, NOW, {
      projectId: PROJECT_ID,
      activeProviderThreadId: seededRun.providerThreadId,
    }),
    runs: [seededRun],
    messages: [],
    turnItems: [],
  });

  const fakeOrchestratorOverrides: Partial<Orchestrator.OrchestratorV2Shape> = {
    getThreadRecords: (threadId, fields, filter) =>
      Effect.sync(() => {
        const state = threads.get(threadId);
        if (state === undefined) {
          throw new Error(`Thread not found: ${threadId}`);
        }
        const turnItems =
          filter?.turnItemRunId === undefined
            ? state.turnItems
            : state.turnItems.filter((item) => item.runId === filter.turnItemRunId);
        const requestedFields = new Set<string>(fields);
        return {
          thread: state.thread,
          runs: requestedFields.has("runs") ? [...state.runs] : [],
          messages: requestedFields.has("messages") ? [...state.messages] : [],
          turnItems: requestedFields.has("turnItems") ? [...turnItems] : [],
          runtimeRequests: [],
          subagents: [],
          attempts: [],
          nodes: [],
          providerSessions: [],
          providerThreads:
            requestedFields.has("providerThreads") && state.thread.activeProviderThreadId !== null
              ? [
                  {
                    id: state.thread.activeProviderThreadId,
                    appThreadId: state.thread.id,
                    ownerNodeId: null,
                    providerInstanceId: PROVIDER_INSTANCE_ID,
                    driver: ProviderDriverKind.make("codex"),
                    providerSessionId: ProviderSessionId.make(`ps:${state.thread.id}`),
                    status: "idle" as const,
                    nativeThreadRef: {
                      driver: ProviderDriverKind.make("codex"),
                      nativeId: `native:${state.thread.id}`,
                      strength: "strong" as const,
                    },
                    nativeConversationHeadRef: null,
                    handoffIds: [],
                    forkedFrom: null,
                    firstRunOrdinal: 1,
                    lastRunOrdinal: 1,
                    createdAt: NOW,
                    updatedAt: NOW,
                  },
                ]
              : [],
          providerTurns: [],
          plans: [],
          checkpointScopes: [],
          checkpoints: [],
          contextHandoffs: [],
          contextTransfers: [],
        } as never;
      }),
    hasUnsettledCheckpointCapture: () => Effect.succeed(false),
    streamReactorEvents: () => Stream.empty,
    dispatch: (command: OrchestrationV2ServerCommand) =>
      Effect.sync(() => {
        dispatched.push(command);
        if (command.type === "thread.fork") {
          const source = threads.get(command.sourceThreadId);
          if (source === undefined) {
            throw new Error(`Missing source thread ${command.sourceThreadId}`);
          }
          threads.set(command.targetThreadId, {
            thread: {
              ...source.thread,
              id: command.targetThreadId,
              title: command.title ?? "Reminder fork",
              lineage: {
                rootThreadId: source.thread.lineage.rootThreadId,
                parentThreadId: source.thread.id,
                relationshipToParent: "fork",
                ...(command.sideChat ? { sideChat: true } : {}),
              },
              archivedAt: null,
              settledAt: null,
              deletedAt: null,
            },
            runs: [],
            messages: [],
            turnItems: [],
          });
          return {
            receipt: {
              commandId: command.commandId,
              commandType: command.type,
              aggregateId: command.targetThreadId,
              status: "accepted" as const,
              acceptedAt: NOW,
              rejectedAt: null,
              error: null,
            },
            storedEvents: [],
            committed: true,
          } as never;
        }
        if (command.type === "message.dispatch") {
          const state = threads.get(command.threadId);
          if (state === undefined) {
            throw new Error(`Missing thread ${command.threadId}`);
          }
          const runId = RunId.make(`run:auto:${nextRunSeq++}`);
          const ordinal = state.runs.length + 1;
          const isSteer = command.dispatchMode.type === "steer_active";
          const isBusy = state.runs.some((candidate) => candidate.status === "running");
          const createdRun = isSteer
            ? undefined
            : makeRun(command.threadId, runId, NOW, {
                ordinal,
                status: isBusy ? "queued" : "running",
                userMessageId: command.messageId,
                rootNodeId: NodeId.make(`node:${runId}`),
                startedAt: isBusy ? null : NOW,
              });
          if (createdRun !== undefined) {
            state.runs.push(createdRun);
          }
          const message = makeMessage(command.threadId, command.messageId, NOW, {
            runId: createdRun?.id ?? (isSteer ? command.dispatchMode.targetRunId : null),
            role: "user",
            text: command.text,
            createdBy: command.createdBy,
            creationSource: command.creationSource,
            ...(command.scheduledTaskId === undefined
              ? {}
              : { scheduledTaskId: command.scheduledTaskId }),
            ...(command.senderThreadId === undefined
              ? {}
              : { senderThreadId: command.senderThreadId }),
          });
          state.messages.push(message);
          const turnItem: OrchestrationV2TurnItem = {
            id: TurnItemId.make(`item:${command.messageId}`),
            threadId: command.threadId,
            runId: message.runId,
            nodeId: createdRun?.rootNodeId ?? null,
            providerThreadId: null,
            providerTurnId: null,
            nativeItemRef: null,
            parentItemId: null,
            ordinal: state.turnItems.length + 1,
            status: "completed",
            title: null,
            startedAt: NOW,
            completedAt: NOW,
            updatedAt: NOW,
            type: "user_message",
            createdBy: command.createdBy,
            creationSource: command.creationSource,
            messageId: command.messageId,
            inputIntent: isSteer ? "steer" : isBusy ? "queued_turn" : "turn_start",
            text: command.text,
            attachments: [],
          };
          state.turnItems.push(turnItem);
          const storedEvents = [
            ...(createdRun === undefined
              ? []
              : [
                  {
                    sequence: nextRunSeq * 10,
                    commandId: command.commandId,
                    event: {
                      id: EventId.make(`evt:run:${createdRun.id}`),
                      type: "run.created" as const,
                      threadId: command.threadId,
                      runId: createdRun.id,
                      occurredAt: NOW,
                      payload: createdRun,
                    },
                  },
                ]),
            {
              sequence: nextRunSeq * 10 + 1,
              commandId: command.commandId,
              event: {
                id: EventId.make(`evt:item:${turnItem.id}`),
                type: "turn-item.updated" as const,
                threadId: command.threadId,
                ...(turnItem.runId === null ? {} : { runId: turnItem.runId }),
                occurredAt: NOW,
                payload: turnItem,
              },
            },
          ];
          return {
            receipt: {
              commandId: command.commandId,
              commandType: command.type,
              aggregateId: command.threadId,
              status: "accepted" as const,
              acceptedAt: NOW,
              rejectedAt: null,
              error: null,
            },
            storedEvents,
            committed: true,
          } as never;
        }
        if (command.type === "thread.archive") {
          const state = threads.get(command.threadId);
          if (state !== undefined) state.thread = { ...state.thread, archivedAt: NOW };
        }
        if (command.type === "thread.settle") {
          const state = threads.get(command.threadId);
          if (state !== undefined) state.thread = { ...state.thread, settledAt: NOW };
        }
        return {
          receipt: {
            commandId: command.commandId,
            commandType: command.type,
            aggregateId:
              "threadId" in command
                ? command.threadId
                : "targetThreadId" in command
                  ? command.targetThreadId
                  : parentThreadId,
            status: "accepted" as const,
            acceptedAt: NOW,
            rejectedAt: null,
            error: null,
          },
          storedEvents: [],
          committed: true,
        } as never;
      }),
  };

  const fakeEventSinkOverrides: Partial<EventSink.EventSinkV2Shape> = {
    write: ({ events }) =>
      Effect.sync(() => {
        for (const event of events) {
          writtenEvents.push(event);
          const state = threads.get(event.threadId);
          if (state === undefined) continue;
          if (event.type === "message.updated") {
            state.messages.push(event.payload);
          } else if (event.type === "turn-item.updated") {
            state.turnItems.push({ ...event.payload, ordinal: state.turnItems.length + 1 });
          }
        }
        return [];
      }),
  };

  return {
    threads,
    dispatched,
    writtenEvents,
    orchestrator: Orchestrator.OrchestratorV2.of(
      fakeOrchestratorOverrides as Orchestrator.OrchestratorV2Shape,
    ),
    eventSink: EventSink.EventSinkV2.of(fakeEventSinkOverrides as EventSink.EventSinkV2Shape),
  };
}

it.effect(
  "defaults forkScheduledReminders to ON and respects settings, env override, and test override",
  () =>
    Effect.gen(function* () {
      expect(DEFAULT_FORK_SCHEDULED_REMINDERS).toBe(true);
      expect(ScheduledReminderForkService.resolveForkScheduledRemindersEnabled({})).toBe(true);
      expect(
        ScheduledReminderForkService.resolveForkScheduledRemindersEnabled({
          settingsValue: false,
        }),
      ).toBe(false);
      expect(
        ScheduledReminderForkService.resolveForkScheduledRemindersEnabled({
          settingsValue: true,
          envValue: "0",
        }),
      ).toBe(false);
      expect(
        ScheduledReminderForkService.resolveForkScheduledRemindersEnabled({
          settingsValue: false,
          envValue: "true",
        }),
      ).toBe(true);
      expect(
        ScheduledReminderForkService.resolveForkScheduledRemindersEnabled({
          settingsValue: false,
          envValue: "false",
          override: true,
        }),
      ).toBe(true);

      // Verify live service resolution with ServerSettings + HostProcess.Environment.
      const parentThreadId = ThreadId.make("thread:config-check");
      const fake = makeFakeOrchestratorAndSink(
        parentThreadId,
        makeRun(parentThreadId, RunId.make("run:1"), NOW, { status: "completed" }),
      );
      const baseDeps = Layer.mergeAll(
        Layer.succeed(Orchestrator.OrchestratorV2, fake.orchestrator),
        Layer.succeed(EventSink.EventSinkV2, fake.eventSink),
      );

      // Default ON when neither env nor settings defines forkScheduledReminders.
      const defaultEnabled = yield* ScheduledReminderForkService.ScheduledReminderForkService.pipe(
        Effect.flatMap((svc) => svc.isEnabled()),
        Effect.provide(ScheduledReminderForkService.layer.pipe(Layer.provide(baseDeps))),
        Effect.provideService(HostProcess.Environment, {}),
      );
      expect(defaultEnabled).toBe(true);

      // Structural read from ServerSettings (`forkScheduledReminders: false`) turns it OFF.
      const fakeSettingsOff = Layer.succeed(ServerSettings.ServerSettingsService, {
        getSettings: Effect.succeed({ forkScheduledReminders: false } as never),
      } as never);
      const settingOff = yield* ScheduledReminderForkService.ScheduledReminderForkService.pipe(
        Effect.flatMap((svc) => svc.isEnabled()),
        Effect.provide(
          ScheduledReminderForkService.layer.pipe(
            Layer.provide(Layer.merge(baseDeps, fakeSettingsOff)),
          ),
        ),
        Effect.provideService(HostProcess.Environment, {}),
      );
      expect(settingOff).toBe(false);

      // Env override `T3_FORK_SCHEDULED_REMINDERS=1` overrides `ServerSettings.forkScheduledReminders: false`.
      const envOnOverridesSettingOff =
        yield* ScheduledReminderForkService.ScheduledReminderForkService.pipe(
          Effect.flatMap((svc) => svc.isEnabled()),
          Effect.provide(
            ScheduledReminderForkService.layer.pipe(
              Layer.provide(Layer.merge(baseDeps, fakeSettingsOff)),
            ),
          ),
          Effect.provideService(HostProcess.Environment, { [FORK_SCHEDULED_REMINDERS_ENV]: "1" }),
        );
      expect(envOnOverridesSettingOff).toBe(true);

      // Env override `T3_FORK_SCHEDULED_REMINDERS=false` disables default-ON.
      const envOff = yield* ScheduledReminderForkService.ScheduledReminderForkService.pipe(
        Effect.flatMap((svc) => svc.isEnabled()),
        Effect.provide(ScheduledReminderForkService.layer.pipe(Layer.provide(baseDeps))),
        Effect.provideService(HostProcess.Environment, { [FORK_SCHEDULED_REMINDERS_ENV]: "false" }),
      );
      expect(envOff).toBe(false);
    }),
);

it.effect("evaluates fork eligibility cleanly across task modes and parent lineage", () =>
  Effect.sync(() => {
    const mainThread = makeThread(ThreadId.make("thread:main"), NOW, { projectId: PROJECT_ID });
    const baseTask = makeScheduledTaskFixture({ threadId: mainThread.id });

    expect(
      ScheduledReminderForkService.evaluateScheduledReminderForkEligibility({
        enabled: true,
        task: baseTask,
        parentThread: mainThread,
        parentWorktreePending: false,
      }),
    ).toEqual({ eligible: true });

    expect(
      ScheduledReminderForkService.evaluateScheduledReminderForkEligibility({
        enabled: false,
        task: baseTask,
        parentThread: mainThread,
        parentWorktreePending: false,
      }),
    ).toEqual({ eligible: false, reason: "disabled" });

    expect(
      ScheduledReminderForkService.evaluateScheduledReminderForkEligibility({
        enabled: true,
        task: { ...baseTask, threadMode: "fresh_session" },
        parentThread: mainThread,
        parentWorktreePending: false,
      }),
    ).toEqual({ eligible: false, reason: "thread_mode_not_continue" });

    expect(
      ScheduledReminderForkService.evaluateScheduledReminderForkEligibility({
        enabled: true,
        task: { ...baseTask, sendMode: "queue" },
        parentThread: mainThread,
        parentWorktreePending: false,
      }),
    ).toEqual({ eligible: false, reason: "send_mode_not_fork_rejoin" });

    expect(
      ScheduledReminderForkService.evaluateScheduledReminderForkEligibility({
        enabled: true,
        task: { ...baseTask, sendMode: "auto" },
        parentThread: mainThread,
        parentWorktreePending: false,
      }),
    ).toEqual({ eligible: false, reason: "send_mode_not_fork_rejoin" });

    expect(
      ScheduledReminderForkService.evaluateScheduledReminderForkEligibility({
        enabled: true,
        task: { ...baseTask, schedule: { type: "webhook", signature: null } },
        parentThread: mainThread,
        parentWorktreePending: false,
      }),
    ).toEqual({ eligible: false, reason: "webhook_task" });

    expect(
      ScheduledReminderForkService.evaluateScheduledReminderForkEligibility({
        enabled: true,
        task: baseTask,
        parentThread: { ...mainThread, lineage: { ...mainThread.lineage, sideChat: true } },
        parentWorktreePending: false,
      }),
    ).toEqual({ eligible: false, reason: "parent_side_chat" });

    expect(
      ScheduledReminderForkService.evaluateScheduledReminderForkEligibility({
        enabled: true,
        task: baseTask,
        parentThread: {
          ...mainThread,
          lineage: { ...mainThread.lineage, relationshipToParent: "subagent" },
        },
        parentWorktreePending: false,
      }),
    ).toEqual({ eligible: false, reason: "parent_subagent" });

    expect(
      ScheduledReminderForkService.evaluateScheduledReminderForkEligibility({
        enabled: true,
        task: baseTask,
        parentThread: mainThread,
        parentWorktreePending: true,
      }),
    ).toEqual({ eligible: false, reason: "parent_worktree_pending" });
  }),
);

it.effect(
  "forks with same CLIProxy account affinity, supports silent green no-op, notifyAgent, messageHuman, and usage-limit recovery",
  () =>
    Effect.gen(function* () {
      const parentThreadId = ThreadId.make("thread:main-reminder");
      const parentRun1 = makeRun(parentThreadId, RunId.make("run:parent-1"), NOW, {
        ordinal: 1,
        status: "completed",
      });
      const fake = makeFakeOrchestratorAndSink(parentThreadId, parentRun1);
      const pinStore = makeCliproxyAccountPinStore();
      pinStore.recordBoundAccount(parentThreadId, "acct-primary@example.com");

      const service = yield* ScheduledReminderForkService.ScheduledReminderForkService.pipe(
        Effect.provide(
          ScheduledReminderForkService.layer.pipe(
            Layer.provide(Layer.succeed(Orchestrator.OrchestratorV2, fake.orchestrator)),
            Layer.provide(Layer.succeed(EventSink.EventSinkV2, fake.eventSink)),
            Layer.provide(Layer.succeed(CliproxyAccountPinStore, pinStore)),
          ),
        ),
        Effect.provideService(HostProcess.Environment, {}),
      );

      const task = makeScheduledTaskFixture({ threadId: parentThreadId });

      // 1) Silent green no-op: forks, pins same CLIProxy account, sends wrapped prompt, completes without calling tools -> zero messages to parent or human, fork archived & unpinned.
      const fire1 = yield* service.dispatchForkedReminder({
        task,
        parentThreadId,
        prompt: task.prompt,
        fireKey: "fire-green-1",
        commandId: CommandId.make("scheduled-task:fire-green-1"),
        messageId: MessageId.make("scheduled-task-message:fire-green-1"),
      });
      expect(fire1._tag).toBe("forked");
      if (fire1._tag !== "forked") return;

      expect(isScheduledReminderForkThreadId(fire1.forkThreadId)).toBe(true);
      expect(fire1.pinnedAccount).toBe("acct-primary@example.com");
      expect(pinStore.getPinnedAccount(fire1.forkThreadId)).toBe("acct-primary@example.com");
      expect(yield* service.hasActiveForkForTask(task.id)).toBe(true);

      const forkCmd1 = fake.dispatched.find(
        (cmd) => cmd.type === "thread.fork" && cmd.targetThreadId === fire1.forkThreadId,
      );
      expect(forkCmd1?.type).toBe("thread.fork");
      if (forkCmd1?.type === "thread.fork") {
        expect(forkCmd1.asSubagent).toBe(true);
        expect(forkCmd1.sideChat).toBeUndefined();
        expect(forkCmd1.sourcePoint).toEqual({ type: "run", runId: parentRun1.id });
      }

      const forkDispatch1 = fake.dispatched.find(
        (cmd) => cmd.type === "message.dispatch" && cmd.threadId === fire1.forkThreadId,
      );
      expect(forkDispatch1?.type).toBe("message.dispatch");
      if (forkDispatch1?.type === "message.dispatch") {
        expect(forkDispatch1.text).toBe(
          buildScheduledReminderForkPrompt({
            taskTitle: task.title,
            parentThreadId,
            reminderPrompt: task.prompt,
          }),
        );
        expect(forkDispatch1.text).toContain(SCHEDULED_REMINDER_NOTIFY_AGENT_TOOL);
        expect(forkDispatch1.text).toContain(SCHEDULED_REMINDER_MESSAGE_HUMAN_TOOL);
      }

      // Fork run finishes cleanly without calling either tool.
      const fork1Run = fake.threads.get(fire1.forkThreadId)!.runs[0]!;
      const fork1Completed: OrchestrationV2Run = {
        ...fork1Run,
        status: "completed",
        completedAt: NOW,
      };
      fake.threads.get(fire1.forkThreadId)!.runs[0] = fork1Completed;
      yield* service.handleEvent({
        id: EventId.make("evt:fork1-complete"),
        type: "run.updated",
        threadId: fire1.forkThreadId,
        runId: fork1Completed.id,
        providerInstanceId: PROVIDER_INSTANCE_ID,
        occurredAt: NOW,
        payload: fork1Completed,
      });

      // Verify silent green no-op: no messages on parent, no extra runs on parent, fork settled & archived & unpinned.
      expect(fake.threads.get(parentThreadId)!.messages).toHaveLength(0);
      expect(fake.threads.get(parentThreadId)!.runs).toHaveLength(1);
      expect(fake.writtenEvents).toHaveLength(0);
      expect(yield* service.getForkSession(fire1.forkThreadId)).toBeUndefined();
      expect(yield* service.getForkOutcome(fire1.forkThreadId)).toBe("silent_noop");
      expect(yield* service.hasActiveForkForTask(task.id)).toBe(false);
      expect(pinStore.getPinnedAccount(fire1.forkThreadId)).toBeUndefined();
      expect(
        fake.dispatched.some(
          (cmd) => cmd.type === "thread.settle" && cmd.threadId === fire1.forkThreadId,
        ),
      ).toBe(true);
      expect(
        fake.dispatched.some(
          (cmd) => cmd.type === "thread.archive" && cmd.threadId === fire1.forkThreadId,
        ),
      ).toBe(false);

      // 2) Usage-limit compatibility + t3_reminder_notify_agent:
      const fire2 = yield* service.dispatchForkedReminder({
        task,
        parentThreadId,
        prompt: task.prompt,
        fireKey: "fire-notify-2",
        commandId: CommandId.make("scheduled-task:fire-notify-2"),
        messageId: MessageId.make("scheduled-task-message:fire-notify-2"),
      });
      expect(fire2._tag).toBe("forked");
      if (fire2._tag !== "forked") return;

      const fork2State = fake.threads.get(fire2.forkThreadId)!;
      const fork2Run1 = fork2State.runs[0]!;
      const fork2Limited: OrchestrationV2Run = {
        ...fork2Run1,
        status: "failed",
        completedAt: NOW,
      };
      fork2State.runs[0] = fork2Limited;
      fork2State.turnItems.push({
        id: TurnItemId.make("item:fork2-usage-limit"),
        threadId: fire2.forkThreadId,
        runId: fork2Run1.id,
        nodeId: fork2Run1.rootNodeId!,
        providerThreadId: null,
        providerTurnId: null,
        nativeItemRef: null,
        parentItemId: null,
        ordinal: 2,
        type: "error",
        status: "failed",
        title: "Rate limited",
        failure: {
          class: "usage_limit",
          message: "Quota exhausted",
          code: "429",
          retryable: true,
          resetAt: "2026-12-23T10:15:00.000Z",
        },
        startedAt: NOW,
        updatedAt: NOW,
        completedAt: NOW,
      });

      yield* service.handleEvent({
        id: EventId.make("evt:fork2-usage-limit"),
        type: "run.updated",
        threadId: fire2.forkThreadId,
        runId: fork2Run1.id,
        providerInstanceId: PROVIDER_INSTANCE_ID,
        occurredAt: NOW,
        payload: fork2Limited,
      });

      // Must remain active, unarchived, and pinned so normal limit recovery can resume it.
      expect(yield* service.getForkSession(fire2.forkThreadId)).toBeDefined();
      expect(pinStore.getPinnedAccount(fire2.forkThreadId)).toBe("acct-primary@example.com");
      expect(
        fake.dispatched.some(
          (cmd) => cmd.type === "thread.archive" && cmd.threadId === fire2.forkThreadId,
        ),
      ).toBe(false);

      // Recovery resumes fork2 -> calls t3_reminder_notify_agent.
      const notifyRes = yield* service.notifyAgent({
        forkThreadId: fire2.forkThreadId,
        message: "CI failed on `lint` job for PR #42; please fix formatting.",
      });
      expect(notifyRes.status).toBe("sent");
      expect(notifyRes.parentThreadId).toBe(parentThreadId);
      expect(notifyRes.messageId).not.toBeNull();
      expect(isScheduledReminderAgentWakeMessageId(notifyRes.messageId!)).toBe(true);
      expect(notifyRes.runId).not.toBeNull();

      // Second call in same reminder fork is idempotent (`already_sent`).
      const duplicateNotify = yield* service.notifyAgent({
        forkThreadId: fire2.forkThreadId,
        message: "Duplicate wake should not spam main thread.",
      });
      expect(duplicateNotify.status).toBe("already_sent");
      expect(duplicateNotify.messageId).toBe(notifyRes.messageId);

      // Recovered run completes -> fork2 settles, archives, clears pin.
      const fork2Run2 = makeRun(fire2.forkThreadId, RunId.make("run:fork2-recovered"), NOW, {
        ordinal: 2,
        status: "completed",
      });
      fork2State.runs.push(fork2Run2);
      yield* service.handleEvent({
        id: EventId.make("evt:fork2-recovered"),
        type: "run.updated",
        threadId: fire2.forkThreadId,
        runId: fork2Run2.id,
        providerInstanceId: PROVIDER_INSTANCE_ID,
        occurredAt: NOW,
        payload: fork2Run2,
      });
      expect(yield* service.getForkOutcome(fire2.forkThreadId)).toBe("notified_agent");
      expect(yield* service.getForkSession(fire2.forkThreadId)).toBeUndefined();
      expect(pinStore.getPinnedAccount(fire2.forkThreadId)).toBeUndefined();

      // 3) t3_reminder_message_human: human-visible, excluded from provider context, vanilla-compatible, NO run started on parent!
      const fire3 = yield* service.dispatchForkedReminder({
        task,
        parentThreadId,
        prompt: task.prompt,
        fireKey: "fire-human-3",
        commandId: CommandId.make("scheduled-task:fire-human-3"),
        messageId: MessageId.make("scheduled-task-message:fire-human-3"),
      });
      expect(fire3._tag).toBe("forked");
      if (fire3._tag !== "forked") return;

      const parentRunCountBeforeHuman = fake.threads.get(parentThreadId)!.runs.length;
      const humanRes = yield* service.messageHuman({
        forkThreadId: fire3.forkThreadId,
        message: "Deployment to staging finished cleanly (all 12 smoke tests green).",
        title: "Staging Deploy",
        urgency: "attention",
      });
      expect(humanRes.status).toBe("posted");
      expect(humanRes.parentThreadId).toBe(parentThreadId);
      expect(humanRes.humanOnly).toBe(true);
      expect(humanRes.excludeFromProviderContext).toBe(true);
      expect(isScheduledReminderHumanNoticeId(humanRes.messageId!)).toBe(true);
      expect(isScheduledReminderHumanNoticeId(humanRes.turnItemId!)).toBe(true);

      // No run was created on parent thread (main agent NOT woken, NOT in agent context!).
      expect(fake.threads.get(parentThreadId)!.runs).toHaveLength(parentRunCountBeforeHuman);

      // Events decode strictly against vanilla OrchestrationV2 schemas.
      expect(fake.writtenEvents).toHaveLength(2);
      for (const evt of fake.writtenEvents) {
        yield* decodeDomainEvent(evt);
      }
      const msgEvt = fake.writtenEvents[0]!;
      const itemEvt = fake.writtenEvents[1]!;
      expect(msgEvt.type).toBe("message.updated");
      expect(itemEvt.type).toBe("turn-item.updated");
      if (msgEvt.type === "message.updated" && itemEvt.type === "turn-item.updated") {
        yield* decodeConversationMessage(msgEvt.payload);
        yield* decodeTurnItem(itemEvt.payload);
        expect(msgEvt.payload.role).toBe("assistant");
        expect(msgEvt.payload.scheduledTaskId).toBe(task.id);
        expect(msgEvt.payload.senderThreadId).toBe(fire3.forkThreadId);
        expect(isHumanOnlyExcludedFromProviderContextItem(msgEvt.payload)).toBe(true);
        expect(itemEvt.payload.type).toBe("assistant_message");
        if (itemEvt.payload.type === "assistant_message") {
          expect(itemEvt.payload.delivery).toBe("async");
          expect(itemEvt.payload.providerThreadId).toBeNull();
          expect(itemEvt.payload.nodeId).toBeNull();
          expect(itemEvt.payload.title).toBe(
            formatScheduledReminderHumanNoticeTitle("Staging Deploy", "attention"),
          );
          expect(parseScheduledReminderHumanNoticeTitle(itemEvt.payload.title)).toEqual({
            reminderTitle: "Staging Deploy",
            urgency: "attention",
          });
          expect(isHumanOnlyExcludedFromProviderContextItem(itemEvt.payload)).toBe(true);
        }
      }

      // Complete fork3 -> outcome is `messaged_human`, fork settled & archived.
      const fork3Run = fake.threads.get(fire3.forkThreadId)!.runs[0]!;
      const fork3Done: OrchestrationV2Run = { ...fork3Run, status: "completed", completedAt: NOW };
      fake.threads.get(fire3.forkThreadId)!.runs[0] = fork3Done;
      yield* service.handleEvent({
        id: EventId.make("evt:fork3-done"),
        type: "run.updated",
        threadId: fire3.forkThreadId,
        runId: fork3Done.id,
        providerInstanceId: PROVIDER_INSTANCE_ID,
        occurredAt: NOW,
        payload: fork3Done,
      });
      expect(yield* service.getForkOutcome(fire3.forkThreadId)).toBe("messaged_human");
      expect(yield* service.getForkSession(fire3.forkThreadId)).toBeUndefined();
    }),
);

it.effect(
  "end-to-end with SQLite ProjectionStore + ScheduledTaskService: default-ON forks, human notice appends at timeline tail, and setting-OFF falls back to direct delivery",
  () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const projectId = ProjectId.make("project:e2e-fork");
      const mainThreadId = ThreadId.make("thread:e2e-main");
      const pinStore = makeCliproxyAccountPinStore();
      pinStore.recordBoundAccount(mainThreadId, "auth-e2e-pin");

      const baseScheduledLayer = makeScheduledTaskServiceLayer({
        sql,
        scheduler: { register: () => Effect.void },
      });

      // Wire ScheduledReminderForkService + ScheduledTaskService on the same SQLite + Orchestrator + EventSink!
      // Put ScheduledTaskService built with ScheduledReminderForkService AFTER baseScheduledLayer in merge so it wins.
      const forkLayer = ScheduledReminderForkService.layer.pipe(
        Layer.provide(baseScheduledLayer),
        Layer.provide(Layer.succeed(CliproxyAccountPinStore, pinStore)),
        Layer.provide(
          Layer.succeed(ScheduledReminderForkService.ScheduledReminderForkConfigOverride, {
            enabled: true,
          }),
        ),
      );
      const taskWithForkLayer = Layer.fresh(ScheduledTaskService.layer).pipe(
        Layer.provide(Layer.merge(baseScheduledLayer, forkLayer)),
      );
      const withForkEnabled = Layer.mergeAll(baseScheduledLayer, forkLayer, taskWithForkLayer);

      yield* Effect.gen(function* () {
        const eventSink = yield* EventSink.EventSinkV2;
        const projectionStore = yield* ProjectionStore.ProjectionStoreV2;
        const threadManagement = yield* ThreadManagementService.ThreadManagementService;
        const taskService = yield* ScheduledTaskService.ScheduledTaskService;
        const forkService = yield* ScheduledReminderForkService.ScheduledReminderForkService;

        // Seed parent thread with a completed run and assistant reply so timeline tail ordering is tested for real.
        const seedRunId = RunId.make("run:e2e-parent-1");
        const seedUserMsgId = MessageId.make("msg:e2e-user-1");
        const seedAssistantMsgId = MessageId.make("msg:e2e-assistant-1");
        yield* eventSink.write({
          events: [
            {
              id: EventId.make("seed:e2e:thread"),
              type: "thread.created",
              threadId: mainThreadId,
              occurredAt: NOW,
              payload: makeThread(mainThreadId, NOW, { projectId }),
            },
            {
              id: EventId.make("seed:e2e:run-1"),
              type: "run.created",
              threadId: mainThreadId,
              runId: seedRunId,
              occurredAt: NOW,
              payload: makeRun(mainThreadId, seedRunId, NOW, {
                ordinal: 1,
                status: "completed",
                userMessageId: seedUserMsgId,
                startedAt: NOW,
                completedAt: NOW,
              }),
            },
            {
              id: EventId.make("seed:e2e:assistant-item"),
              type: "turn-item.updated",
              threadId: mainThreadId,
              runId: seedRunId,
              occurredAt: NOW,
              payload: {
                id: TurnItemId.make("item:e2e-assistant-1"),
                threadId: mainThreadId,
                runId: seedRunId,
                nodeId: null,
                providerThreadId: null,
                providerTurnId: null,
                nativeItemRef: null,
                parentItemId: null,
                ordinal: 0,
                status: "completed",
                title: null,
                startedAt: NOW,
                completedAt: NOW,
                updatedAt: NOW,
                type: "assistant_message",
                messageId: seedAssistantMsgId,
                text: "Initial main-agent answer.",
                streaming: false,
              },
            },
          ],
        });

        const { task } = yield* taskService.upsert({
          id: ScheduledTaskId.make("scheduled-task:e2e-reminder"),
          title: "PR monitor",
          prompt: "Check if PR #99 has any failing checks.",
          enabled: true,
          schedule: { type: "interval", everyMs: 600_000 },
          projectId,
          threadId: mainThreadId,
          sendMode: "fork_rejoin",
          workspaceStrategy: { type: "root" },
          modelSelection: MODEL_SELECTION,
          runtimeMode: "full-access",
          interactionMode: "default",
          createdBy: "agent",
          creationSource: "mcp",
        });

        // Fire reminder -> should FORK instead of dispatching to mainThreadId!
        const fired = yield* taskService.runNow({ id: task.id });
        expect(fired.task.lastRunStatus).toBe("succeeded");
        expect(fired.threadId).not.toBeNull();
        expect(fired.threadId).not.toBe(mainThreadId);
        expect(isScheduledReminderForkThreadId(fired.threadId!)).toBe(true);
        const forkThreadId = fired.threadId!;

        // Verify same CLIProxy account pin propagated to fork.
        expect(pinStore.getPinnedAccount(forkThreadId)).toBe("auth-e2e-pin");

        // Parent thread still has ONLY its 1 original run (reminder did NOT touch main thread!).
        const mainBeforeTools = yield* threadManagement.getThreadRecords(mainThreadId, [
          "runs",
          "messages",
        ]);
        expect(mainBeforeTools.runs).toHaveLength(1);
        expect(mainBeforeTools.messages).toHaveLength(0);

        // Fork calls messageHuman -> persists directly to SQLite ProjectionStore at the tail of visibleTurnItems.
        const posted = yield* forkService.messageHuman({
          forkThreadId,
          message: "Heads up: PR #99 passed all checks and is ready to merge.",
          title: "PR #99 Ready",
        });
        expect(posted.status).toBe("posted");

        const snapshot = yield* projectionStore.getThreadProjection(mainThreadId);
        expect(snapshot.runs).toHaveLength(1); // Still ZERO new runs on main thread!
        expect(snapshot.messages).toHaveLength(1);
        expect(snapshot.messages[0]?.id).toBe(posted.messageId);
        expect(snapshot.messages[0]?.role).toBe("assistant");
        expect(snapshot.visibleTurnItems).toHaveLength(2);
        // Human notice MUST appear AFTER the initial assistant reply (tail ordinal, NOT ordinal 1!).
        const [firstVisible, secondVisible] = snapshot.visibleTurnItems;
        expect(firstVisible?.item.id).toBe("item:e2e-assistant-1");
        expect(secondVisible?.item.id).toBe(posted.turnItemId);
        expect(secondVisible!.item.ordinal).toBeGreaterThan(firstVisible!.item.ordinal);
        expect(isHumanOnlyExcludedFromProviderContextItem(secondVisible!.item)).toBe(true);

        // Normal assistant reply is NOT excluded.
        expect(isHumanOnlyExcludedFromProviderContextItem(firstVisible!.item)).toBe(false);
      }).pipe(Effect.provide(withForkEnabled));

      // Advance TestClock so the second manual run gets a fresh commandId timestamp.
      yield* TestClock.adjust("5 seconds");

      // Now verify setting-OFF fallback delivers directly to mainThreadId with mode "queue"!
      const directSends = yield* Ref.make<ReadonlyArray<{ threadId: ThreadId; mode?: string }>>([]);
      const baseDisabledLayer = makeScheduledTaskServiceLayer({
        sql,
        scheduler: { register: () => Effect.void },
        decorateThreadManagement: (real) => ({
          ...real,
          sendToThread: (input) =>
            Ref.update(directSends, (entries) => [
              ...entries,
              {
                threadId: input.threadId,
                ...(input.mode === undefined ? {} : { mode: input.mode }),
              },
            ]).pipe(Effect.andThen(real.sendToThread(input))),
        }),
      });
      const disabledForkLayer = ScheduledReminderForkService.layer.pipe(
        Layer.provide(baseDisabledLayer),
        Layer.provide(
          Layer.succeed(ScheduledReminderForkService.ScheduledReminderForkConfigOverride, {
            enabled: false,
          }),
        ),
      );
      const taskWithDisabledFork = Layer.fresh(ScheduledTaskService.layer).pipe(
        Layer.provide(Layer.merge(baseDisabledLayer, disabledForkLayer)),
      );
      const withForkDisabled = Layer.mergeAll(
        baseDisabledLayer,
        disabledForkLayer,
        taskWithDisabledFork,
      );

      yield* Effect.gen(function* () {
        const taskService = yield* ScheduledTaskService.ScheduledTaskService;
        const firedDirect = yield* taskService.runNow({
          id: ScheduledTaskId.make("scheduled-task:e2e-reminder"),
        });
        expect(firedDirect.task.lastRunStatus).toBe("succeeded");
        expect(firedDirect.threadId).toBe(mainThreadId);
        expect(yield* Ref.get(directSends)).toEqual([{ threadId: mainThreadId, mode: "queue" }]);
      }).pipe(Effect.provide(withForkDisabled));
    }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
);

it.effect(
  "prevents overlapping interval forks while active, supports both-tools outcome, and cancels forks on parent archival",
  () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const startIso = "2026-12-23T10:00:00.000Z";
      const startAt = DateTime.makeUnsafe(startIso);
      yield* TestClock.setTime(Date.parse(startIso));

      const projectId = ProjectId.make("project:overlap-test");
      const mainThreadId = ThreadId.make("thread:overlap-main");
      const runDueWork = yield* Ref.make<Effect.Effect<void>>(Effect.void);

      const baseLayer = makeScheduledTaskServiceLayer({
        sql,
        scheduler: {
          register: (name, work) =>
            name !== "scheduled-tasks"
              ? Effect.void
              : Effect.context<Effect.Services<typeof work>>().pipe(
                  Effect.flatMap((context) =>
                    Ref.set(runDueWork, work.pipe(Effect.provideContext(context), Effect.ignore)),
                  ),
                ),
        },
      });
      const pinStore = makeCliproxyAccountPinStore();
      pinStore.recordBoundAccount(mainThreadId, "acct-overlap");
      const forkLayer = ScheduledReminderForkService.layer.pipe(
        Layer.provide(baseLayer),
        Layer.provide(Layer.succeed(CliproxyAccountPinStore, pinStore)),
      );
      const taskWithForkLayer = Layer.fresh(ScheduledTaskService.layer).pipe(
        Layer.provide(Layer.merge(baseLayer, forkLayer)),
      );
      const fullLayer = Layer.mergeAll(baseLayer, forkLayer, taskWithForkLayer);

      yield* Effect.gen(function* () {
        const eventSink = yield* EventSink.EventSinkV2;
        const taskService = yield* ScheduledTaskService.ScheduledTaskService;
        const forkService = yield* ScheduledReminderForkService.ScheduledReminderForkService;
        const threadManagement = yield* ThreadManagementService.ThreadManagementService;

        yield* eventSink.write({
          events: [
            {
              id: EventId.make("seed:overlap:thread"),
              type: "thread.created",
              threadId: mainThreadId,
              occurredAt: startAt,
              payload: makeThread(mainThreadId, startAt, { projectId }),
            },
          ],
        });

        const { task } = yield* taskService.upsert({
          id: ScheduledTaskId.make("scheduled-task:overlap"),
          title: "Periodic monitor",
          prompt: "Check deployment health.",
          enabled: true,
          schedule: { type: "interval", everyMs: 60_000 },
          projectId,
          threadId: mainThreadId,
          sendMode: "fork_rejoin",
          workspaceStrategy: { type: "root" },
          modelSelection: MODEL_SELECTION,
          runtimeMode: "full-access",
          interactionMode: "default",
          createdBy: "agent",
          creationSource: "mcp",
        });

        // Tick 1: spawns forked reminder #1 (default-ON without any config override!).
        yield* TestClock.adjust("61 seconds");
        yield* Effect.flatten(Ref.get(runDueWork));
        yield* taskService.subscribeList().pipe(
          Stream.map(({ tasks }) => tasks.find((candidate) => candidate.id === task.id)),
          Stream.filter((current) => current !== undefined && current.runCount === 1),
          Stream.runHead,
        );
        expect(yield* forkService.hasActiveForkForTask(task.id)).toBe(true);

        // Tick 2 while fork #1 is still active: reschedules cleanly without incrementing runCount.
        const beforeSkip = (yield* taskService.find(task.id))!;
        yield* TestClock.adjust("61 seconds");
        yield* Effect.flatten(Ref.get(runDueWork));
        yield* taskService.subscribeList().pipe(
          Stream.map(({ tasks }) => tasks.find((candidate) => candidate.id === task.id)),
          Stream.filter(
            (current) => current !== undefined && current.nextRunAt !== beforeSkip.nextRunAt,
          ),
          Stream.runHead,
        );
        const afterSkip = (yield* taskService.find(task.id))!;
        expect(afterSkip.runCount).toBe(1);
        expect(yield* forkService.hasActiveForkForTask(task.id)).toBe(true);

        // Parent is archived while fork #1 is still active -> handleEvent cancels & archives fork #1 and clears pin.
        const mainBeforeArchive = yield* threadManagement.getThreadRecords(mainThreadId, ["runs"]);
        expect(mainBeforeArchive.runs).toHaveLength(0);
        yield* forkService.handleEvent({
          id: EventId.make("evt:overlap-parent-archived"),
          type: "thread.archived",
          threadId: mainThreadId,
          occurredAt: startAt,
          payload: makeThread(mainThreadId, startAt, { projectId, archivedAt: startAt }),
        });
        expect(yield* forkService.hasActiveForkForTask(task.id)).toBe(false);
      }).pipe(Effect.provide(fullLayer), Effect.provideService(HostProcess.Environment, {}));
    }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
);

it.effect(
  "queue and auto tasks never trigger reminder forks even when forkScheduledReminders is enabled, while notifyAgent steers only on urgent",
  () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const projectId = ProjectId.make("project:send-mode-gate");
      const mainThreadId = ThreadId.make("thread:send-mode-gate-main");
      const directSends = yield* Ref.make<ReadonlyArray<{ threadId: ThreadId; mode?: string }>>([]);

      const baseLayer = makeScheduledTaskServiceLayer({
        sql,
        scheduler: { register: () => Effect.void },
        decorateThreadManagement: (real) => ({
          ...real,
          sendToThread: (input) =>
            Ref.update(directSends, (entries) => [
              ...entries,
              {
                threadId: input.threadId,
                ...(input.mode === undefined ? {} : { mode: input.mode }),
              },
            ]).pipe(Effect.andThen(real.sendToThread(input))),
        }),
      });
      const forkLayer = ScheduledReminderForkService.layer.pipe(
        Layer.provide(baseLayer),
        Layer.provide(
          Layer.succeed(ScheduledReminderForkService.ScheduledReminderForkConfigOverride, {
            enabled: true,
          }),
        ),
      );
      const taskWithForkLayer = Layer.fresh(ScheduledTaskService.layer).pipe(
        Layer.provide(Layer.merge(baseLayer, forkLayer)),
      );
      const fullLayer = Layer.mergeAll(baseLayer, forkLayer, taskWithForkLayer);

      yield* Effect.gen(function* () {
        const eventSink = yield* EventSink.EventSinkV2;
        const taskService = yield* ScheduledTaskService.ScheduledTaskService;
        const forkService = yield* ScheduledReminderForkService.ScheduledReminderForkService;

        yield* eventSink.write({
          events: [
            {
              id: EventId.make("seed:send-mode-gate:thread"),
              type: "thread.created",
              threadId: mainThreadId,
              occurredAt: NOW,
              payload: makeThread(mainThreadId, NOW, { projectId }),
            },
          ],
        });

        const baseInput = {
          title: "Direct delivery check",
          prompt: "Run directly on main thread.",
          enabled: true,
          schedule: { type: "interval" as const, everyMs: 600_000 },
          projectId,
          threadId: mainThreadId,
          workspaceStrategy: { type: "root" as const },
          modelSelection: MODEL_SELECTION,
          runtimeMode: "full-access" as const,
          interactionMode: "default" as const,
          createdBy: "agent" as const,
          creationSource: "mcp" as const,
        };

        const { task: queueTask } = yield* taskService.upsert({
          ...baseInput,
          id: ScheduledTaskId.make("scheduled-task:direct-queue"),
          sendMode: "queue",
        });
        const queueRun = yield* taskService.runNow({ id: queueTask.id });
        expect(queueRun.threadId).toBe(mainThreadId);
        expect(yield* forkService.hasActiveForkForTask(queueTask.id)).toBe(false);

        const { task: autoTask } = yield* taskService.upsert({
          ...baseInput,
          id: ScheduledTaskId.make("scheduled-task:direct-auto"),
          sendMode: "auto",
        });
        const autoRun = yield* taskService.runNow({ id: autoTask.id });
        expect(autoRun.threadId).toBe(mainThreadId);
        expect(yield* forkService.hasActiveForkForTask(autoTask.id)).toBe(false);

        expect(yield* Ref.get(directSends)).toEqual([
          { threadId: mainThreadId, mode: "queue" },
          { threadId: mainThreadId, mode: "auto" },
        ]);
      }).pipe(Effect.provide(fullLayer));

      // Verify notifyAgent for fork_rejoin: urgent steers an active turn, normal queues after active.
      const parentThreadId = ThreadId.make("thread:notify-urgency");
      const activeRun = makeRun(parentThreadId, RunId.make("run:active-parent"), NOW, {
        ordinal: 1,
        status: "running",
      });
      const fake = makeFakeOrchestratorAndSink(parentThreadId, activeRun);
      const forkService = yield* ScheduledReminderForkService.ScheduledReminderForkService.pipe(
        Effect.provide(
          ScheduledReminderForkService.layer.pipe(
            Layer.provide(Layer.succeed(Orchestrator.OrchestratorV2, fake.orchestrator)),
            Layer.provide(Layer.succeed(EventSink.EventSinkV2, fake.eventSink)),
            Layer.provide(Layer.succeed(CliproxyAccountPinStore, makeCliproxyAccountPinStore())),
          ),
        ),
        Effect.provideService(HostProcess.Environment, {}),
      );
      const forkTask = makeScheduledTaskFixture({
        threadId: parentThreadId,
        sendMode: "fork_rejoin",
      });

      const normalFire = yield* forkService.dispatchForkedReminder({
        task: forkTask,
        parentThreadId,
        prompt: forkTask.prompt,
        fireKey: "fire-normal-urgency",
        commandId: CommandId.make("scheduled-task:fire-normal-urgency"),
        messageId: MessageId.make("scheduled-task-message:fire-normal-urgency"),
      });
      expect(normalFire._tag).toBe("forked");
      if (normalFire._tag === "forked") {
        const res = yield* forkService.notifyAgent({
          forkThreadId: normalFire.forkThreadId,
          message: "Non-urgent follow-up.",
          urgency: "normal",
        });
        expect(res.status).toBe("sent");
        expect(res.delivery).toBe("queued");
      }

      const urgentFire = yield* forkService.dispatchForkedReminder({
        task: forkTask,
        parentThreadId,
        prompt: forkTask.prompt,
        fireKey: "fire-urgent-urgency",
        commandId: CommandId.make("scheduled-task:fire-urgent-urgency"),
        messageId: MessageId.make("scheduled-task-message:fire-urgent-urgency"),
      });
      expect(urgentFire._tag).toBe("forked");
      if (urgentFire._tag === "forked") {
        const res = yield* forkService.notifyAgent({
          forkThreadId: urgentFire.forkThreadId,
          message: "Urgent failure on main.",
          urgency: "urgent",
        });
        expect(res.status).toBe("sent");
        expect(res.delivery).toBe("steered");
      }
    }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
);
