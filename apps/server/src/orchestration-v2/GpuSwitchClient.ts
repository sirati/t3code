import * as NodeNet from "node:net";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

const MAX_REPLY_BYTES = 64 * 1024;
const REQUEST_TIMEOUT = "10 seconds";

export const GpuSwitchServeStatus = Schema.Struct({
  phase: Schema.String,
  profile_current: Schema.optional(Schema.NullOr(Schema.String)),
  profile_pending: Schema.optional(Schema.NullOr(Schema.String)),
});
export type GpuSwitchServeStatus = typeof GpuSwitchServeStatus.Type;

export const GpuSwitchReply = Schema.Struct({
  ok: Schema.Boolean,
  error: Schema.optional(Schema.NullOr(Schema.String)),
  message: Schema.optional(Schema.NullOr(Schema.String)),
  serve: Schema.optional(Schema.NullOr(GpuSwitchServeStatus)),
});
export type GpuSwitchReply = typeof GpuSwitchReply.Type;

const encodeRequestJson = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));
const decodeReplyJson = Schema.decodeUnknownEffect(Schema.fromJsonString(GpuSwitchReply));

export const isGpuSwitchServing = (reply: GpuSwitchReply): boolean =>
  reply.ok && reply.serve?.phase.trim().toUpperCase() === "SERVING";

export const isGpuSwitchFailed = (reply: GpuSwitchReply): boolean =>
  !reply.ok || reply.serve?.phase.trim().toUpperCase() === "FAILED";

export class GpuSwitchError extends Schema.TaggedError<GpuSwitchError>()("GpuSwitchError", {
  operation: Schema.Literals(["connect", "request", "decode", "rejected"]),
  socketPath: Schema.String,
  reason: Schema.optional(Schema.String),
  cause: Schema.optional(Schema.Defect()),
}) {
  override get message(): string {
    return this.reason
      ? `gpu-switch ${this.operation} failed at ${this.socketPath}: ${this.reason}`
      : `gpu-switch ${this.operation} failed at ${this.socketPath}.`;
  }
}

export class GpuSwitchClient extends Context.Service<
  GpuSwitchClient,
  {
    readonly emergencyNinfer: (input: {
      readonly socketPath: string;
      readonly reason?: string | undefined;
    }) => Effect.Effect<GpuSwitchReply, GpuSwitchError>;
    readonly serveStatus: (input: {
      readonly socketPath: string;
    }) => Effect.Effect<GpuSwitchReply, GpuSwitchError>;
  }
>()("t3/orchestration-v2/GpuSwitchClient") {}

const sendNdjsonRequest = Effect.fn("GpuSwitchClient.sendNdjsonRequest")(function* (
  socketPath: string,
  payload: Readonly<Record<string, unknown>>,
) {
  const encoded = `${encodeRequestJson(payload)}\n`;
  const rawLine = yield* Effect.callback<string, GpuSwitchError>((resume) => {
    const socket = NodeNet.createConnection({ path: socketPath });
    let connected = false;
    let settled = false;
    let buffer = "";
    let totalBytes = 0;

    const finish = (effect: Effect.Effect<string, GpuSwitchError>) => {
      if (settled) return;
      settled = true;
      socket.destroy();
      resume(effect);
    };

    socket.on("connect", () => {
      connected = true;
      socket.write(encoded, "utf8");
    });

    socket.on("data", (chunk: Buffer | string) => {
      const text = typeof chunk === "string" ? chunk : chunk.toString("utf8");
      totalBytes += Buffer.byteLength(text, "utf8");
      if (totalBytes > MAX_REPLY_BYTES) {
        finish(
          Effect.fail(
            new GpuSwitchError({
              operation: "decode",
              socketPath,
              reason: "Reply exceeded 64 KiB limit.",
            }),
          ),
        );
        return;
      }
      buffer += text;
      const newlineIndex = buffer.indexOf("\n");
      if (newlineIndex !== -1) {
        const line = buffer.slice(0, newlineIndex).replace(/\r$/, "");
        finish(Effect.succeed(line));
      }
    });

    socket.on("end", () => {
      if (settled) return;
      const trimmed = buffer.trim();
      if (trimmed.length > 0) {
        finish(Effect.succeed(trimmed));
      } else {
        finish(
          Effect.fail(
            new GpuSwitchError({
              operation: "request",
              socketPath,
              reason: "Socket closed before sending a reply.",
            }),
          ),
        );
      }
    });

    socket.on("close", () => {
      if (settled) return;
      finish(
        Effect.fail(
          new GpuSwitchError({
            operation: connected ? "request" : "connect",
            socketPath,
            reason: "Socket closed before completing request.",
          }),
        ),
      );
    });

    socket.on("error", (cause) => {
      finish(
        Effect.fail(
          new GpuSwitchError({
            operation: connected ? "request" : "connect",
            socketPath,
            cause,
          }),
        ),
      );
    });

    return Effect.sync(() => {
      settled = true;
      socket.destroy();
    });
  }).pipe(
    Effect.timeoutOption(REQUEST_TIMEOUT),
    Effect.flatMap(
      Option.match({
        onNone: () =>
          Effect.fail(
            new GpuSwitchError({
              operation: "request",
              socketPath,
              reason: "Timed out waiting for gpu-switch reply.",
            }),
          ),
        onSome: Effect.succeed,
      }),
    ),
  );

  const reply = yield* decodeReplyJson(rawLine).pipe(
    Effect.mapError(
      (cause) =>
        new GpuSwitchError({
          operation: "decode",
          socketPath,
          cause,
        }),
    ),
  );

  if (!reply.ok) {
    return yield* new GpuSwitchError({
      operation: "rejected",
      socketPath,
      reason: reply.error?.trim().slice(0, 256) || "gpu-switch returned ok=false.",
    });
  }

  return reply;
});

export const layer = Layer.succeed(
  GpuSwitchClient,
  GpuSwitchClient.of({
    emergencyNinfer: Effect.fn("GpuSwitchClient.emergencyNinfer")(function* (input) {
      const trimmedReason = input.reason?.trim();
      return yield* sendNdjsonRequest(input.socketPath, {
        op: "emergency_ninfer",
        ...(trimmedReason ? { reason: trimmedReason } : {}),
      });
    }),
    serveStatus: Effect.fn("GpuSwitchClient.serveStatus")(function* (input) {
      return yield* sendNdjsonRequest(input.socketPath, { op: "serve_status" });
    }),
  }),
);
