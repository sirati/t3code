import type { AuthClientPresentationMetadata } from "@t3tools/contracts/auth";
import { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import type {
  DesktopSshEnvironmentBootstrap,
  DesktopSshEnvironmentTarget,
} from "@t3tools/contracts/ipc";
import type {
  QuicRpcStreamEvent,
  QuicRpcStreamOpenRequest,
} from "@t3tools/contracts/quicTransport";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

import type { ConnectionAttemptError } from "../connection/model.ts";

export interface PreparedSshEnvironment {
  readonly bootstrap: DesktopSshEnvironmentBootstrap;
  readonly bearerToken: string;
}

export interface ProvisionedSshEnvironment extends PreparedSshEnvironment {
  /** Settles the tunnel opened for this add after the save succeeds or fails. */
  readonly finishTunnelClaim?: (retain: boolean) => Effect.Effect<void>;
  readonly environmentId: EnvironmentId;
  readonly label: string;
}

/** Stable for one signed-in session, including same-account token refreshes. */
export interface CloudSessionIdentity {
  readonly accountId: string;
}

/** One sign-in to the account on this device. */
export interface AccountSignIn {
  readonly id: string;
  /**
   * A token that proves to a host that this sign-in is live, and nothing more: the relay refuses it.
   * Hosts must never see `CloudSession.clerkToken`, which acts for the account.
   */
  readonly proveLive: Effect.Effect<Option.Option<string>>;
}

export class CloudSession extends Context.Service<
  CloudSession,
  {
    readonly identity: Effect.Effect<Option.Option<CloudSessionIdentity>>;
    readonly clerkToken: Effect.Effect<string, ConnectionAttemptError>;
    /** Without it, hosts can't renew this device's access while the relay is out. */
    readonly signIn?: Effect.Effect<Option.Option<AccountSignIn>>;
  }
>()("@t3tools/client-runtime/platform/capabilities/CloudSession") {}

export class RelayDeviceIdentity extends Context.Service<
  RelayDeviceIdentity,
  {
    readonly deviceId: Effect.Effect<Option.Option<string>, ConnectionAttemptError>;
  }
>()("@t3tools/client-runtime/platform/capabilities/RelayDeviceIdentity") {}

/**
 * A random id this client keeps across launches. Environments it connects to
 * record its hash, so two environments opened from one device share an owner
 * in analytics even when nobody is signed in.
 */
export class AnalyticsDevice extends Context.Reference<{
  /** A client with its own telemetry level supplies it. Without it, the host's level decides. */
  readonly enabled?: () => boolean;
  readonly id: Effect.Effect<Option.Option<string>>;
  /** Names of the Labs toggles that are on in this client. Empty unless the client is at Full. */
  readonly labs?: () => ReadonlyArray<string>;
}>("@t3tools/client-runtime/platform/capabilities/AnalyticsDevice", {
  defaultValue: () => ({ id: Effect.succeedNone }),
}) {}

/**
 * The client's timeline draws history gaps. A thread whose newest turn is too long to load
 * then opens with that turn's prompt, a gap, and its latest rows.
 */
export class TimelineHistoryGaps extends Context.Reference<boolean>(
  "@t3tools/client-runtime/platform/capabilities/TimelineHistoryGaps",
  { defaultValue: () => false },
) {}

export class ClientPresentation extends Context.Service<
  ClientPresentation,
  {
    readonly metadata: AuthClientPresentationMetadata;
  }
>()("@t3tools/client-runtime/platform/capabilities/ClientPresentation") {}

export class PrimaryEnvironmentAuth extends Context.Service<
  PrimaryEnvironmentAuth,
  {
    readonly bearerToken: Effect.Effect<Option.Option<string>, ConnectionAttemptError>;
  }
>()("@t3tools/client-runtime/platform/capabilities/PrimaryEnvironmentAuth") {}

export class SshEnvironmentGateway extends Context.Service<
  SshEnvironmentGateway,
  {
    /**
     * With `expectedEnvironmentId`, a server that is a different machine fails
     * before its one-time pairing credential is spent.
     */
    readonly provision: (
      target: DesktopSshEnvironmentTarget,
      expectedEnvironmentId?: EnvironmentId,
    ) => Effect.Effect<ProvisionedSshEnvironment, ConnectionAttemptError>;
    /**
     * Starts or reuses the remote server for a saved connection. Returns
     * `bearerToken`, the token this client saved from an earlier pairing, while
     * the host still accepts it with the standard scopes, and pairs again only
     * when it does not, so a reconnect adds no session on the host.
     */
    readonly prepare: (input: {
      readonly connectionId: string;
      readonly expectedEnvironmentId: EnvironmentId;
      readonly target: DesktopSshEnvironmentTarget;
      readonly bearerToken?: string;
    }) => Effect.Effect<PreparedSshEnvironment, ConnectionAttemptError>;
    readonly disconnect: (
      target: DesktopSshEnvironmentTarget,
    ) => Effect.Effect<void, ConnectionAttemptError>;
  }
>()("@t3tools/client-runtime/platform/capabilities/SshEnvironmentGateway") {}

export interface QuicTunneledEndpoint {
  readonly httpBaseUrl: string;
  readonly wsBaseUrl: string;
  readonly tunnelKey?: string;
  readonly quicRpcStreams?: boolean;
  readonly quicChannelPool?: boolean;
}

export class QuicRpcTransportError extends Schema.TaggedError<QuicRpcTransportError>()(
  "QuicRpcTransportError",
  {
    message: Schema.String,
    cause: Schema.optional(Schema.Defect()),
  },
) {}

export interface QuicRpcTransportService {
  readonly available: boolean;
  readonly openStream: (
    request: QuicRpcStreamOpenRequest,
  ) => Effect.Effect<number, QuicRpcTransportError>;
  readonly closeStream: (streamId: number) => Effect.Effect<void>;
  readonly subscribeEvents: (listener: (event: QuicRpcStreamEvent) => void) => () => void;
  readonly resolveCookieRpcTicket?: (
    httpBaseUrl: string,
  ) => Effect.Effect<string, QuicRpcTransportError>;
}

/**
 * Optional native direct QUIC RPC stream transport provided by Desktop (Electron IPC -> N-API)
 * and Mobile (Expo NativeModule -> JNI / C-FFI). Defaults to unavailable so plain web browsers
 * and tests keep using WebSocket `/ws`.
 */
export class QuicRpcTransport extends Context.Reference<QuicRpcTransportService>(
  "@t3tools/client-runtime/platform/capabilities/QuicRpcTransport",
  {
    defaultValue: () => ({
      available: false,
      openStream: () =>
        Effect.fail(
          new QuicRpcTransportError({ message: "QUIC RPC stream transport is unavailable." }),
        ),
      closeStream: () => Effect.void,
      subscribeEvents: () => () => {},
    }),
  },
) {}

/**
 * Optional native QUIC flaky-link tunnel gateway provided by Desktop and Mobile.
 * Defaults to a no-op so browser clients and tests keep using direct TCP.
 */
export class QuicTunnelGateway extends Context.Reference<{
  /**
   * Dial QUIC immediately using a previously pinned certificate fingerprint (no prior HTTPS
   * discovery round-trip). Returns `Option.none()` when no pin exists yet or dialing fails.
   */
  readonly resolvePinned?: (input: {
    readonly httpBaseUrl: string;
    readonly wsBaseUrl: string;
  }) => Effect.Effect<Option.Option<QuicTunneledEndpoint>>;
  readonly resolve: (input: {
    readonly httpBaseUrl: string;
    readonly wsBaseUrl: string;
  }) => Effect.Effect<Option.Option<QuicTunneledEndpoint>>;
}>("@t3tools/client-runtime/platform/capabilities/QuicTunnelGateway", {
  defaultValue: () => ({
    resolvePinned: () => Effect.succeed(Option.none<QuicTunneledEndpoint>()),
    resolve: () => Effect.succeed(Option.none<QuicTunneledEndpoint>()),
  }),
}) {}
