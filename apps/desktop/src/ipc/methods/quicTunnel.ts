import {
  DesktopQuicTunnelEnsureInputSchema,
  DesktopQuicTunnelEnsureResultSchema,
  DesktopQuicTunnelStatusSchema,
  QuicRedundancyMode,
  QuicTransportClass,
} from "@t3tools/contracts/quicTransport";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

import * as DesktopQuicTunnel from "../../quic/DesktopQuicTunnel.ts";
import * as IpcChannels from "../channels.ts";
import * as DesktopIpc from "../DesktopIpc.ts";

export const ensureQuicTunnel = DesktopIpc.makeIpcMethod({
  channel: IpcChannels.QUIC_ENSURE_TUNNEL_CHANNEL,
  payload: DesktopQuicTunnelEnsureInputSchema,
  result: Schema.NullOr(DesktopQuicTunnelEnsureResultSchema),
  handler: Effect.fn("desktop.ipc.quic.ensureTunnel")(function* (input) {
    return yield* (yield* DesktopQuicTunnel.DesktopQuicTunnel).ensureTunnel(input);
  }),
});

export const getQuicTunnelStatuses = DesktopIpc.makeIpcMethod({
  channel: IpcChannels.QUIC_GET_TUNNEL_STATUSES_CHANNEL,
  payload: Schema.UndefinedOr(
    Schema.Struct({
      includeHistory: Schema.optionalKey(Schema.Boolean),
    }),
  ),
  result: Schema.Array(DesktopQuicTunnelStatusSchema),
  handler: Effect.fn("desktop.ipc.quic.getTunnelStatuses")(function* (options) {
    return yield* (yield* DesktopQuicTunnel.DesktopQuicTunnel).getTunnelStatuses(options);
  }),
});

export const migrateQuicTunnels = DesktopIpc.makeIpcMethod({
  channel: IpcChannels.QUIC_MIGRATE_TUNNELS_CHANNEL,
  payload: Schema.Void,
  result: Schema.Void,
  handler: Effect.fn("desktop.ipc.quic.migrateTunnels")(function* () {
    yield* (yield* DesktopQuicTunnel.DesktopQuicTunnel).migrateTunnels;
  }),
});

export const setQuicRedundancyMode = DesktopIpc.makeIpcMethod({
  channel: IpcChannels.QUIC_SET_REDUNDANCY_MODE_CHANNEL,
  payload: QuicRedundancyMode,
  result: Schema.Void,
  handler: Effect.fn("desktop.ipc.quic.setRedundancyMode")(function* (mode) {
    yield* (yield* DesktopQuicTunnel.DesktopQuicTunnel).setRedundancyMode(mode);
  }),
});

export const setQuicDisabledClasses = DesktopIpc.makeIpcMethod({
  channel: IpcChannels.QUIC_SET_DISABLED_CLASSES_CHANNEL,
  payload: Schema.Array(QuicTransportClass),
  result: Schema.Void,
  handler: Effect.fn("desktop.ipc.quic.setDisabledClasses")(function* (classes) {
    yield* (yield* DesktopQuicTunnel.DesktopQuicTunnel).setDisabledClasses(classes);
  }),
});
