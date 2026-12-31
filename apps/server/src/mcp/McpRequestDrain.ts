import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import * as HttpBody from "effect/http/HttpBody";
import * as HttpServerResponse from "effect/http/HttpServerResponse";

const DEFAULT_MCP_SHUTDOWN_DRAIN_TIMEOUT = Duration.millis(3_000);

export interface McpRequestDrainShape {
  /** Tracks an in-flight MCP HTTP response (including streaming bodies) until completion. */
  readonly trackResponse: <E, R>(
    effect: Effect.Effect<HttpServerResponse.HttpServerResponse, E, R>,
    options?: { readonly trackStreamBody?: boolean },
  ) => Effect.Effect<HttpServerResponse.HttpServerResponse, E, R>;
  /** Waits up to `timeout` only while MCP requests are in flight; exits in 0 ms when idle. */
  readonly drain: (timeout?: Duration.Input) => Effect.Effect<void>;
  readonly inFlightCount: Effect.Effect<number>;
}

export class McpRequestDrain extends Context.Service<McpRequestDrain, McpRequestDrainShape>()(
  "t3/mcp/McpRequestDrain",
) {}

const make = Effect.sync(() => {
  let inFlight = 0;
  const waiters = new Set<Deferred.Deferred<void>>();

  const increment = () => {
    inFlight += 1;
  };

  const decrement = () => {
    inFlight = Math.max(0, inFlight - 1);
    if (inFlight === 0 && waiters.size > 0) {
      for (const deferred of waiters) {
        Deferred.doneUnsafe(deferred, Exit.void);
      }
      waiters.clear();
    }
  };

  const trackResponse: McpRequestDrainShape["trackResponse"] = (effect, options) =>
    Effect.suspend(() => {
      let released = false;
      const release = () => {
        if (released) return;
        released = true;
        decrement();
      };
      increment();
      let handedToStream = false;
      return effect.pipe(
        Effect.map((response) => {
          if (options?.trackStreamBody !== false && response.body._tag === "Stream") {
            handedToStream = true;
            return HttpServerResponse.setBody(
              response,
              HttpBody.stream(
                Stream.ensuring(response.body.stream, Effect.sync(release)),
                response.body.contentType,
                response.body.contentLength,
              ),
            );
          }
          return response;
        }),
        Effect.ensuring(
          Effect.sync(() => {
            if (!handedToStream) release();
          }),
        ),
      );
    });

  const drain: McpRequestDrainShape["drain"] = Effect.fn("McpRequestDrain.drain")(function* (
    timeout: Duration.Input = DEFAULT_MCP_SHUTDOWN_DRAIN_TIMEOUT,
  ) {
    if (inFlight === 0) return;
    const deferred = yield* Deferred.make<void>();
    waiters.add(deferred);
    if (inFlight === 0) {
      waiters.delete(deferred);
      return;
    }
    yield* Deferred.await(deferred).pipe(
      Effect.timeoutOption(timeout),
      Effect.ensuring(
        Effect.sync(() => {
          waiters.delete(deferred);
        }),
      ),
      Effect.asVoid,
    );
  });

  return McpRequestDrain.of({
    trackResponse,
    drain,
    inFlightCount: Effect.sync(() => inFlight),
  });
});

export const layer = Layer.effect(McpRequestDrain, make);
