import type { ThreadId } from "@t3tools/contracts/baseSchemas";
import * as Effect from "effect/Effect";
import type * as Option from "effect/Option";

import type { RemoteEnvironmentAuthorization } from "../authorization/service.ts";
import type { PreparedConnection } from "../connection/model.ts";
import type { ManagedRelayDpopSigner } from "../relay/managedRelay.ts";
import {
  executeAuthenticatedEnvironmentHttpRequest,
  withOrchestrationProtocolHeader,
} from "./environmentHttpAuth.ts";

const DEFAULT_THREAD_DIFF_TIMEOUT_MS = 20_000;

/**
 * Fetch a checkpoint turn-span or full-thread diff over HTTP so multi-megabyte patches
 * run in parallel over the QUIC bulk sidecar instead of head-of-line blocking `/ws`.
 */
export const fetchEnvironmentThreadDiff = Effect.fn(
  "clientRuntime.state.fetchEnvironmentThreadDiff",
)(function* (input: {
  readonly prepared: PreparedConnection;
  readonly threadId: ThreadId;
  readonly fromTurnCount?: number;
  readonly toTurnCount: number;
  readonly ignoreWhitespace?: boolean;
  readonly signer: Option.Option<ManagedRelayDpopSigner["Service"]>;
  readonly remoteAuthorization?: Option.Option<RemoteEnvironmentAuthorization["Service"]>;
  readonly timeoutMs?: number;
}) {
  const endpoint = {
    params: { threadId: input.threadId },
    query: {
      ...(input.fromTurnCount === undefined ? {} : { fromTurnCount: String(input.fromTurnCount) }),
      toTurnCount: String(input.toTurnCount),
      ...(input.ignoreWhitespace === true ? { ignoreWhitespace: "1" } : {}),
    },
  };
  return yield* executeAuthenticatedEnvironmentHttpRequest({
    ...input,
    group: "orchestration",
    method: "GET",
    url: (urls) => urls.threadDiff(endpoint),
    timeoutMs: input.timeoutMs ?? DEFAULT_THREAD_DIFF_TIMEOUT_MS,
    request: ({ client, headers }) =>
      client.threadDiff({
        ...endpoint,
        headers: withOrchestrationProtocolHeader(headers),
      }),
  });
});
