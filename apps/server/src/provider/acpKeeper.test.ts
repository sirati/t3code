import { assert, it } from "@effect/vitest";
import { ProviderSessionId, ProviderThreadId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import { AgentScope } from "@t3tools/shared/AgentScope";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Queue from "effect/Queue";
import * as Sink from "effect/Sink";
import * as Stream from "effect/Stream";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import { AcpReattachment, makeAcpKeeperSpawner, reattachedStdout } from "./acpKeeper.ts";
import { PendingRequests, type KeptSession, type SessionKeeperShape } from "./SessionKeeper.ts";

const HANDSHAKE = new Set(["initialize", "authenticate", "session/new", "session/resume"]);
const initialize = '{"jsonrpc":"2.0","id":1073741824,"method":"initialize","params":{}}';
const newSession = '{"jsonrpc":"2.0","id":1073741826,"method":"session/new","params":{}}';
const prompt = '{"jsonrpc":"2.0","id":1073741827,"method":"session/prompt","params":{}}';
const update = '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s1"}}';
const permission = '{"jsonrpc":"2.0","id":5,"method":"session/request_permission","params":{}}';
const promptDone = '{"jsonrpc":"2.0","id":1073741827,"result":{"stopReason":"end_turn"}}';
const record = {
  replies: [
    { method: "initialize", result: '{"protocolVersion":1}' },
    { method: "session/new", result: '{"sessionId":"s1"}' },
  ],
  clientRequests: [{ id: "1073741827", method: "session/prompt" }],
};

it("records the handshake and the client's open prompt for a restart", () => {
  const pending = new PendingRequests(HANDSHAKE);
  pending.input(`${initialize}\n${newSession}\n`);
  pending.output('{"jsonrpc":"2.0","id":1073741824,"result":{"protocolVersion":1}}\n');
  pending.output('{"jsonrpc":"2.0","id":1073741826,"result":{"sessionId":"s1"}}\n');
  pending.input(`${prompt}\n`);
  pending.output(`${update}\n${permission}\n`);
  assert.deepEqual(pending.replyResults(), record.replies);
  assert.deepEqual(pending.clientRequests(), record.clientRequests);
  assert.deepEqual(pending.lines(), [permission]);

  // A successor takes the record over, so a second restart still has it.
  const successor = new PendingRequests(HANDSHAKE);
  successor.restore(record);
  assert.deepEqual(successor.replyResults(), record.replies);
  successor.output(`${promptDone}\n`);
  assert.deepEqual(successor.clientRequests(), []);
});

it("answers a reattached handshake itself and splices the continuation prompt", () => {
  const rewrite = new AcpReattachment(record);
  // The agent is initialized and mid-prompt: neither the handshake nor the prompt reach it.
  const answered = rewrite.fromClient(
    '{"jsonrpc":"2.0","id":1073741824,"method":"initialize","params":{}}',
  );
  assert.isUndefined(answered.forward);
  assert.deepEqual(answered.answers, [
    '{"jsonrpc":"2.0","id":1073741824,"result":{"protocolVersion":1}}',
  ]);
  assert.deepEqual(
    rewrite.fromClient('{"jsonrpc":"2.0","id":1073741825,"method":"authenticate","params":{}}')
      .answers,
    ['{"jsonrpc":"2.0","id":1073741825,"result":{}}'],
  );
  // A resume gets the session the first server created.
  assert.deepEqual(
    rewrite.fromClient('{"jsonrpc":"2.0","id":1073741826,"method":"session/resume","params":{}}')
      .answers,
    ['{"jsonrpc":"2.0","id":1073741826,"result":{"sessionId":"s1"}}'],
  );
  // Answered before the continuation prompt: held, then given to it.
  assert.deepEqual(rewrite.fromAgent(promptDone), { line: undefined });
  const spliced = rewrite.fromClient(
    '{"jsonrpc":"2.0","id":1073741830,"method":"session/prompt","params":{}}',
  );
  assert.isUndefined(spliced.forward);
  assert.strictEqual(
    spliced.promptAnswer,
    '{"jsonrpc":"2.0","id":1073741830,"result":{"stopReason":"end_turn"}}',
  );
  // Later traffic passes unchanged.
  assert.strictEqual(rewrite.fromClient(prompt).forward, prompt);
  assert.deepEqual(rewrite.fromAgent(update), { line: update });
});

it("moves a new request off an id the agent still owes the previous server", () => {
  const rewrite = new AcpReattachment({
    clientRequests: [
      { id: "1073741827", method: "session/prompt" },
      { id: "1073741828", method: "session/set_mode" },
    ],
  });
  const moved = rewrite.fromClient(
    '{"jsonrpc":"2.0","id":1073741828,"method":"session/set_model","params":{}}',
  );
  assert.strictEqual(
    moved.forward,
    '{"jsonrpc":"2.0","id":2147483648,"method":"session/set_model","params":{}}',
  );
  // The old server's answer is dropped; the moved request's answer gets its id back.
  assert.deepEqual(rewrite.fromAgent('{"jsonrpc":"2.0","id":1073741828,"result":{}}'), {
    line: undefined,
  });
  assert.deepEqual(rewrite.fromAgent('{"jsonrpc":"2.0","id":2147483648,"result":{}}'), {
    line: '{"jsonrpc":"2.0","id":1073741828,"result":{}}',
  });
});

it("does not swallow the next real prompt on idle reattach with a detached open prompt", () => {
  const rewrite = new AcpReattachment({
    ...record,
    continueRun: false,
  });
  assert.isUndefined(rewrite.keptPrompt);
  // Handshake is still answered synthetically.
  assert.deepEqual(
    rewrite.fromClient('{"jsonrpc":"2.0","id":1073741824,"method":"initialize","params":{}}')
      .answers,
    ['{"jsonrpc":"2.0","id":1073741824,"result":{"protocolVersion":1}}'],
  );
  // A new prompt that reuses the old detached prompt's id is remapped and forwarded, never dropped.
  const next = rewrite.fromClient(
    '{"jsonrpc":"2.0","id":1073741827,"method":"session/prompt","params":{"prompt":[{"type":"text","text":"hi"}]}}',
  );
  assert.strictEqual(
    next.forward,
    '{"jsonrpc":"2.0","id":2147483648,"method":"session/prompt","params":{"prompt":[{"type":"text","text":"hi"}]}}',
  );
  assert.deepEqual(next.answers, []);
  assert.isUndefined(next.promptAnswer);
  // Late answer to the old detached prompt is dropped; answer to the new prompt is remapped back.
  assert.deepEqual(rewrite.fromAgent(promptDone), { line: undefined });
  assert.deepEqual(
    rewrite.fromAgent('{"jsonrpc":"2.0","id":2147483648,"result":{"stopReason":"end_turn"}}'),
    { line: '{"jsonrpc":"2.0","id":1073741827,"result":{"stopReason":"end_turn"}}' },
  );
});

it("does not splice an open prompt when the adopted turn already settled its prompt", () => {
  const rewrite = new AcpReattachment({
    ...record,
    continueRun: true,
    consumers: [
      {
        threadId: ThreadId.make("thread-1"),
        providerThreadId: ProviderThreadId.make("provider-thread-1"),
        nativeTurnIds: [],
        acpTurn: {
          nativeTurnId: "s1:turn:1",
          nextAssistantSegment: 1,
          nextReasoningSegment: 0,
          nextUserSegment: 0,
          itemOrdinals: [],
          promptSettled: true,
        },
      },
    ],
  });
  assert.isUndefined(rewrite.keptPrompt);
  const next = rewrite.fromClient(
    '{"jsonrpc":"2.0","id":1073741830,"method":"session/prompt","params":{}}',
  );
  assert.strictEqual(
    next.forward,
    '{"jsonrpc":"2.0","id":1073741830,"method":"session/prompt","params":{}}',
  );
  assert.deepEqual(rewrite.fromAgent(promptDone), { line: undefined });
});

it("splices onto the latest open prompt when an older detached prompt is also still open", () => {
  const rewrite = new AcpReattachment({
    replies: record.replies,
    continueRun: true,
    clientRequests: [
      { id: "1073741827", method: "session/prompt" },
      { id: "2147483648", method: "session/prompt" },
    ],
  });
  assert.strictEqual(rewrite.keptPrompt, "2147483648");
  // Old detached prompt finishing must be dropped, not complete the adopted turn.
  assert.deepEqual(rewrite.fromAgent(promptDone), { line: undefined });
  const spliced = rewrite.fromClient(
    '{"jsonrpc":"2.0","id":1073741830,"method":"session/prompt","params":{}}',
  );
  assert.isUndefined(spliced.forward);
  assert.isUndefined(spliced.promptAnswer);
  // Active prompt finishing answers the spliced continuation prompt.
  assert.deepEqual(
    rewrite.fromAgent('{"jsonrpc":"2.0","id":2147483648,"result":{"stopReason":"end_turn"}}'),
    {
      line: '{"jsonrpc":"2.0","id":1073741830,"result":{"stopReason":"end_turn"}}',
      promptAnswer: true,
    },
  );
});

it.effect(
  "holds a reattached session's output for the turn and ends it with the kept prompt's result",
  () =>
    Effect.gen(function* () {
      const rewrite = new AcpReattachment(record);
      const answers = yield* Queue.unbounded<{
        readonly line: string;
        readonly afterHeld: boolean;
      }>();
      const released = yield* Deferred.make<void>();
      const offer = (result: ReturnType<AcpReattachment["fromClient"]>) => {
        for (const line of result.answers) Queue.offerUnsafe(answers, { line, afterHeld: false });
        if (result.promptAnswer !== undefined) {
          Queue.offerUnsafe(answers, { line: result.promptAnswer, afterHeld: true });
        }
      };
      offer(rewrite.fromClient(initialize));
      const output = `${update}\n${promptDone}\n`;
      const stdout = Stream.make(output).pipe(
        Stream.encodeText,
        // The turn registers once the output was read, then sends its prompt. The agent keeps
        // running, so the stream stays open: four lines end the test.
        Stream.concat(
          Stream.fromEffect(
            Deferred.succeed(released, undefined).pipe(
              Effect.andThen(Effect.yieldNow),
              Effect.andThen(
                Effect.sync(() =>
                  offer(
                    rewrite.fromClient(
                      '{"jsonrpc":"2.0","id":1073741830,"method":"session/prompt","params":{}}',
                    ),
                  ),
                ),
              ),
            ),
          ).pipe(Stream.drain),
        ),
        Stream.concat(Stream.never),
      );
      const lines = yield* reattachedStdout(stdout, {
        rewrite,
        answers,
        released: Deferred.await(released),
        replay: [permission],
      }).pipe(Stream.decodeText, Stream.splitLines, Stream.take(4), Stream.runCollect);
      assert.deepEqual(lines, [
        '{"jsonrpc":"2.0","id":1073741824,"result":{"protocolVersion":1}}',
        permission,
        update,
        '{"jsonrpc":"2.0","id":1073741830,"result":{"stopReason":"end_turn"}}',
      ]);
    }),
);

it.effect(
  "uses reattach.socket, preserves scope unit, and stops scope only on non-detached exit",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const providerSessionId = ProviderSessionId.make("provider-session:test-acp");
        const driver = ProviderDriverKind.make("antigravity");
        const stoppedUnits: Array<string> = [];
        const launchedCommands: Array<ChildProcess.StandardCommand> = [];
        const registeredUnits: Array<string | undefined> = [];
        const registeredExits: Array<Promise<void>> = [];
        const exitDeferreds: Array<Deferred.Deferred<ChildProcessSpawner.ExitCode>> = [];
        let reattachRecord: KeptSession | undefined;
        let nextSocket = 0;

        const fakeSpawner = ChildProcessSpawner.make((command) =>
          Effect.gen(function* () {
            if (ChildProcess.isStandardCommand(command)) launchedCommands.push(command);
            const exitDeferred = yield* Deferred.make<ChildProcessSpawner.ExitCode>();
            exitDeferreds.push(exitDeferred);
            return ChildProcessSpawner.makeHandle({
              pid: ChildProcessSpawner.ProcessId(1000 + exitDeferreds.length),
              exitCode: Deferred.await(exitDeferred),
              exitStatus: Effect.map(Deferred.await(exitDeferred), (code) => ({
                _tag: "Exited",
                code,
              })),
              isRunning: Deferred.isDone(exitDeferred).pipe(Effect.map((done) => !done)),
              kill: () => Effect.void,
              unref: Effect.succeed(Effect.void),
              stdin: Sink.drain,
              stdout: Stream.empty,
              stderr: Stream.empty,
              all: Stream.empty,
              getInputFd: () => Sink.drain,
              getOutputFd: () => Stream.empty,
            });
          }),
        );
        const agentScope = {
          ...AgentScope.defaultValue(),
          wrap: ({
            command,
            args,
          }: {
            readonly command: string;
            readonly args: ReadonlyArray<string>;
          }) => Effect.succeed({ command, args, unit: `t3code-acp-${nextSocket}.scope` }),
          stop: (unit: string) =>
            Effect.sync(() => {
              stoppedUnits.push(unit);
            }),
        };
        const keeper: SessionKeeperShape = {
          keeperPath: "/bin/t3-session-keeper",
          socketFor: () => `/tmp/fresh-${++nextSocket}.sock`,
          register: (session) => {
            registeredUnits.push(session.unit);
            registeredExits.push(session.exited);
            return () => {};
          },
          takeReattach: () => {
            const current = reattachRecord;
            reattachRecord = undefined;
            return current;
          },
          detachBusy: Effect.succeed(new Set()),
          keptThreadIds: () => new Set(),
          resumeKept: Effect.void,
          holdReattached: () => Promise.resolve(),
          whenReattached: () => undefined,
          reattachedTurns: () => undefined,
          isSessionAlive: () => Effect.succeed(false),
        };

        const spawner = makeAcpKeeperSpawner({
          spawner: fakeSpawner,
          keeper,
          keeperPath: "/bin/t3-session-keeper",
          agentScope,
          threadId: "thread-1",
          providerSessionId,
          driver,
          activity: Effect.undefined,
        });

        // Fresh launch: non-detached exit stops its systemd scope unit.
        yield* spawner.spawn(ChildProcess.make("agy", ["acp"]));
        assert.deepEqual(launchedCommands[0]?.args.slice(0, 2), ["launch", "/tmp/fresh-1.sock"]);
        assert.deepEqual(registeredUnits, ["t3code-acp-1.scope"]);
        yield* Deferred.succeed(exitDeferreds[0]!, ChildProcessSpawner.ExitCode(143));
        yield* Effect.promise(() => registeredExits[0]!);
        assert.deepEqual(stoppedUnits, ["t3code-acp-1.scope"]);

        // Reattach: attaches to reattach.socket, carries reattach.unit, and keeps scope alive on exit 75.
        reattachRecord = {
          providerSessionId,
          driver,
          threadId: ThreadId.make("thread-1"),
          providerThreadId: ProviderThreadId.make("provider-thread-1"),
          socket: "/tmp/kept-old.sock",
          unit: "t3code-acp-kept.scope",
          pending: [],
          nativeTurnIds: [],
          continueRun: false,
        };
        yield* spawner.spawn(ChildProcess.make("agy", ["acp"]));
        assert.deepEqual(launchedCommands[1]?.args, ["attach", "/tmp/kept-old.sock"]);
        assert.deepEqual(registeredUnits, ["t3code-acp-1.scope", "t3code-acp-kept.scope"]);
        yield* Deferred.succeed(exitDeferreds[1]!, ChildProcessSpawner.ExitCode(75));
        yield* Effect.promise(() => registeredExits[1]!);
        assert.deepEqual(stoppedUnits, ["t3code-acp-1.scope"]);

        // Second consecutive hop (Instance 1 -> Instance 2 -> Instance 3): attaches again to the
        // same keeper socket and still preserves the original scope unit across another exit 75.
        reattachRecord = {
          providerSessionId,
          driver,
          threadId: ThreadId.make("thread-1"),
          providerThreadId: ProviderThreadId.make("provider-thread-1"),
          socket: "/tmp/kept-old.sock",
          unit: "t3code-acp-kept.scope",
          pending: [],
          nativeTurnIds: [],
          continueRun: false,
          replies: record.replies,
          clientRequests: record.clientRequests,
        };
        yield* spawner.spawn(ChildProcess.make("agy", ["acp"]));
        assert.deepEqual(launchedCommands[2]?.args, ["attach", "/tmp/kept-old.sock"]);
        assert.deepEqual(registeredUnits, [
          "t3code-acp-1.scope",
          "t3code-acp-kept.scope",
          "t3code-acp-kept.scope",
        ]);
        yield* Deferred.succeed(exitDeferreds[2]!, ChildProcessSpawner.ExitCode(75));
        yield* Effect.promise(() => registeredExits[2]!);
        assert.deepEqual(stoppedUnits, ["t3code-acp-1.scope"]);
      }),
    ),
);
