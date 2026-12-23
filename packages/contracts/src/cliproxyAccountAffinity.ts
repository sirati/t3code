export const CLIPROXY_PREFERRED_ACCOUNT_HEADER = "X-CLIProxy-Preferred-Account";
export const CLIPROXY_PIN_ACCOUNT_HEADER = "X-CLIProxy-Pin-Account";
export const CLIPROXY_PARENT_SESSION_ID_HEADER = "X-CLIProxy-Parent-Session-ID";
export const CLIPROXY_PROVIDER_HEADER = "X-CLIProxy-Provider";
export const CLIPROXY_AUTH_ID_HEADER = "X-CLIProxy-Auth-ID";
export const ANTIGRAVITY_RELAY_PIN_ACCOUNT_ENV = "AGY_RELAY_PIN_ACCOUNT";

const CLIPROXY_PIN_ACCOUNT_PATTERN = /^[A-Za-z0-9._@+:-]{1,256}$/;
const CLIPROXY_PROVIDER_PATTERN = /^[a-z0-9._-]{1,64}$/;

function isRfc2606InvalidDomain(value: string): boolean {
  const atIndex = value.lastIndexOf("@");
  const candidate = (atIndex === -1 ? value : value.slice(atIndex + 1))
    .toLowerCase()
    .replace(/\.+$/, "");
  if (atIndex !== -1) {
    return candidate === "invalid" || candidate.endsWith(".invalid");
  }
  return candidate.endsWith(".invalid");
}

export function sanitizeCliproxySessionId(
  sessionId: string | null | undefined,
): string | undefined {
  const trimmed = sessionId?.trim();
  if (!trimmed || trimmed === "." || trimmed === "..") {
    return undefined;
  }
  return CLIPROXY_PIN_ACCOUNT_PATTERN.test(trimmed) ? trimmed : undefined;
}

export function sanitizeCliproxyPinAccount(account: string | null | undefined): string | undefined {
  const trimmed = account?.trim();
  if (!trimmed || trimmed === "." || trimmed === "..") {
    return undefined;
  }
  if (!CLIPROXY_PIN_ACCOUNT_PATTERN.test(trimmed) || isRfc2606InvalidDomain(trimmed)) {
    return undefined;
  }
  return trimmed;
}

export function sanitizeCliproxyProvider(provider: string | null | undefined): string | undefined {
  const trimmed = provider?.trim().toLowerCase();
  if (!trimmed || trimmed === "." || trimmed === "..") {
    return undefined;
  }
  return CLIPROXY_PROVIDER_PATTERN.test(trimmed) ? trimmed : undefined;
}

export function buildCliproxyPinHeaders(
  pinAccount: string | null | undefined,
  options?: {
    readonly parentSessionId?: string | null | undefined;
    readonly provider?: string | null | undefined;
  },
): Record<string, string> {
  const safeProvider = sanitizeCliproxyProvider(options?.provider);
  const safeAccount = sanitizeCliproxyPinAccount(pinAccount);
  const safeParentSessionId = sanitizeCliproxySessionId(options?.parentSessionId);
  return {
    ...(safeProvider === undefined ? {} : { [CLIPROXY_PROVIDER_HEADER]: safeProvider }),
    ...(safeAccount === undefined ? {} : { [CLIPROXY_PREFERRED_ACCOUNT_HEADER]: safeAccount }),
    ...(safeParentSessionId === undefined
      ? {}
      : { [CLIPROXY_PARENT_SESSION_ID_HEADER]: safeParentSessionId }),
  };
}

export function readCliproxyAuthIdFromHeaders(
  headers:
    | Headers
    | Readonly<Record<string, string | ReadonlyArray<string> | undefined>>
    | null
    | undefined,
): string | undefined {
  if (!headers) return undefined;
  if (typeof (headers as Headers).get === "function") {
    return sanitizeCliproxyPinAccount((headers as Headers).get(CLIPROXY_AUTH_ID_HEADER));
  }
  const target = CLIPROXY_AUTH_ID_HEADER.toLowerCase();
  for (const [key, value] of Object.entries(headers)) {
    if (key.toLowerCase() !== target) continue;
    const raw = Array.isArray(value) ? value[0] : value;
    if (typeof raw === "string") {
      return sanitizeCliproxyPinAccount(raw);
    }
  }
  return undefined;
}
