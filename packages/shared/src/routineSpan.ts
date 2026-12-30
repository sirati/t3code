export const SLOW_ROUTINE_SPAN_NANOS = 25_000_000n;

/** Keep one in 256 even for fast, successful routine work. */
export const keepRoutineSample = (spanId: string) => spanId.endsWith("00");

export const ROUTINE_ATTRIBUTE = "t3.trace.routine";
/** Marks high-volume bookkeeping spans the local trace file may sample. SQLite spans count without it. */
export const routineSpan = { [ROUTINE_ATTRIBUTE]: true } as const;

/** High-frequency internal bookkeeping span names sampled by the local trace sink when fast and successful. */
export const ROUTINE_SPAN_NAMES: ReadonlySet<string> = new Set([
  "SqliteClient.withAtomicBatches",
  "orchestrationV2.EventSink.write",
  "orchestrationV2.EventSink.writeIfRunCurrent",
  "orchestrationV2.EventSink.writeIfProviderThreadOwner",
  "orchestrationV2.EventSink.writeIfProviderThreadUnchanged",
  "orchestrationV2.EventSink.writeIfTurnItemUnchanged",
  "orchestrationV2.EventSink.writeIfSubagentUnchanged",
  "orchestrationV2.EventSink.providerBatch",
  "orchestrationV2.ProviderCommitBatch.flush",
  "ProjectionStore.readCanonicalProjection",
  "ProjectionStore.getThread",
  "ProjectionStore.shellForkCounts",
  "ProjectionStore.pendingBackgroundDataByThreadId",
  "ProjectionStore.readShellRows",
  "ProjectionStore.decodeShells",
  "NonBlockingSpawner.spawn",
  "runGitCommand",
  "publishThreadUnsafe",
  "AgentAwarenessRelay.publishThread",
  "ModelCatalog.current",
  "ws.orchestrationV2.projectShellItems",
  "ThreadSettlementServiceV2.sweep",
  "OrchestratorV2.getThreadShell",
  "processRunner.runProcessCore",
  "scanAntigravitySkillDirectory",
  "AntigravityAdapter.readSubagentTranscript",
  "readAntigravitySubagentTranscript",
  "VcsProcess.run",
  "VcsProcess.runUnbounded",
]);
