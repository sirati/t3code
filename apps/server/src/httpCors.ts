import { T3_UPDATE_TRANSFER_ID_HEADER } from "@t3tools/contracts/androidUpdateProfile";
import {
  CLIENT_CAPABILITIES_HEADER,
  ORCHESTRATION_PROTOCOL_HEADER,
} from "@t3tools/contracts/environment";
import {
  T3_BULK_COMPRESSION_HEADER,
  T3_BULK_PRIORITY_HEADER,
  T3_RPC_LANE_HEADER,
  T3_TRANSPORT_CLASS_HEADER,
} from "@t3tools/contracts/quicTransport";

export const browserApiCorsAllowedMethods = ["GET", "POST", "OPTIONS"] as const;
export const browserApiCorsAllowedHeaders = [
  "authorization",
  "b3",
  "traceparent",
  "content-type",
  "content-encoding",
  "dpop",
  "if-none-match",
  "if-modified-since",
  // Disk-image previews probe with a suffix range (`bytes=-512`), which is not CORS-safelisted.
  "range",
  ORCHESTRATION_PROTOCOL_HEADER,
  CLIENT_CAPABILITIES_HEADER,
  T3_TRANSPORT_CLASS_HEADER,
  T3_BULK_PRIORITY_HEADER,
  T3_BULK_COMPRESSION_HEADER,
  T3_RPC_LANE_HEADER,
  T3_UPDATE_TRANSFER_ID_HEADER,
] as const;
export const browserApiCorsExposedHeaders = [
  "etag",
  "content-range",
  "content-encoding",
  T3_TRANSPORT_CLASS_HEADER,
  T3_BULK_PRIORITY_HEADER,
  T3_BULK_COMPRESSION_HEADER,
  T3_UPDATE_TRANSFER_ID_HEADER,
] as const;

export const DESKTOP_RENDERER_ORIGINS = ["t3code://app", "t3code-dev://app"] as const;

/** MCP refuses every browser Origin with 403, so the browser CORS layer must not answer for it. */
export const MCP_HTTP_PATH = "/mcp";
