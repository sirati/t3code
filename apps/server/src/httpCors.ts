import {
  ORCHESTRATION_PROTOCOL_HEADER,
  T3_BULK_COMPRESSION_HEADER,
  T3_BULK_PRIORITY_HEADER,
  T3_TRANSPORT_CLASS_HEADER,
} from "@t3tools/contracts";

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
  ORCHESTRATION_PROTOCOL_HEADER,
  T3_TRANSPORT_CLASS_HEADER,
  T3_BULK_PRIORITY_HEADER,
  T3_BULK_COMPRESSION_HEADER,
] as const;
export const browserApiCorsExposedHeaders = [
  "etag",
  T3_TRANSPORT_CLASS_HEADER,
  T3_BULK_PRIORITY_HEADER,
  T3_BULK_COMPRESSION_HEADER,
] as const;

export const DESKTOP_RENDERER_ORIGINS = ["t3code://app", "t3code-dev://app"] as const;

/** MCP refuses every browser Origin with 403, so the browser CORS layer must not answer for it. */
export const MCP_HTTP_PATH = "/mcp";
