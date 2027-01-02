// oxlint-disable-next-line effecttsgo/node-builtin-import -- Mock HTTP server tests zero-upstream Antigravity relay /status probes.
import * as NodeHttp from "node:http";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as HostProcess from "@t3tools/shared/HostProcess";
import { describe, expect, it } from "@effect/vitest";
import * as Cause from "effect/Cause";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as PlatformError from "effect/PlatformError";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as Tracer from "effect/Tracer";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import * as AcpErrors from "effect-acp/errors";
import { symlinksSupported } from "@t3tools/shared/testing/symlinks";

import {
  ANTIGRAVITY_AUTH_BROWSER_MARKER,
  ANTIGRAVITY_AUTH_STDOUT_PREFIX,
  ANTIGRAVITY_RELAY_ACCOUNT_ENV,
  ANTIGRAVITY_RELAY_INSTANCE_ENV,
  ANTIGRAVITY_RELAY_PREFERRED_ACCOUNT_ENV,
  ANTIGRAVITY_RELAY_TARGET_MODEL_ENV,
  ANTIGRAVITY_SIGN_IN_REQUIRED_MESSAGE,
  type AntigravityAuthConfig,
  type AntigravityProfile,
  appendAntigravityRelayTargetModelToUrl,
  buildAntigravityAcpSpawnInput,
  deriveAntigravityRelayInstanceId,
  extractAntigravityRelayAccountFromLog,
  extractAntigravityRelayAccountFromStatus,
  extractAntigravityRelayUrlFromLog,
  isAntigravitySignInRequiredError,
  makeAntigravityStderrHandler,
  makeAntigravityStdoutTransform,
  antigravityLoginResponse,
  parseAntigravityAuthorizationUrl,
  parseAntigravityOAuthTokenFile,
  prepareAntigravityProfile,
  hasAntigravityRelayUrl,
  probeAntigravityRelayStatusAccount,
  sanitizeAntigravityRelayInstance,
  sanitizeAntigravityRelayTargetModel,
  splitSessionEnvironment,
} from "./antigravityAuthSupport.ts";
import {
  ANTIGRAVITY_RELAY_PIN_ACCOUNT_ENV,
  buildCliproxyPinHeaders,
  CLIPROXY_AUTH_ID_HEADER,
  CLIPROXY_PARENT_SESSION_ID_HEADER,
  CLIPROXY_PREFERRED_ACCOUNT_HEADER,
  sanitizeCliproxyPinAccount,
} from "../usage/cliproxyAccountAffinity.ts";

const authorizationUrl =
  "https://accounts.google.com/o/oauth2/v2/auth?response_type=code" +
  "&client_id=test-client&redirect_uri=http%3A%2F%2F127.0.0.1%3A46353%2F" +
  "&state=test-opaque-state&code_challenge=test-challenge&code_challenge_method=S256";
const authLine = `${ANTIGRAVITY_AUTH_STDOUT_PREFIX}${authorizationUrl}\n`;
const encode = (text: string) => new TextEncoder().encode(text);
const encodeUnknownJson = Schema.encodeUnknownSync(Schema.fromJsonString(Schema.Unknown));

const decodeJson = Schema.decodeUnknownSync(Schema.fromJsonString(Schema.Unknown));

describe("Antigravity process environment", () => {
  const profile: AntigravityProfile = {
    platform: "linux",
    geminiHome: "/t3/userdata/providers/antigravity/profile",
    acpDirectory: "/t3/userdata/providers/antigravity/profile/antigravity-acp",
    tokenPath: "/t3/userdata/providers/antigravity/profile/antigravity-acp/acp_token.json",
    browserCommand: "managed-browser-helper",
  };

  it("runs `agy acp` with an isolated profile without changing the base environment", () => {
    const baseEnv = {
      HOME: "/home/developer",
      PATH: "/usr/bin",
      TMPDIR: "/var/folders/xy/T/",
      GEMINI_API_KEY: "do-not-use-api-billing",
      google_api_key: "case-insensitive-api-key",
      GOOGLE_CLOUD_PROJECT: "do-not-use-project",
      GOOGLE_CLOUD_LOCATION: "do-not-use-location",
      GOOGLE_APPLICATION_CREDENTIALS: "/credentials.json",
      GOOGLE_CLOUD_QUOTA_PROJECT: "do-not-use-quota-project",
      GOOGLE_GENAI_USE_VERTEXAI: "true",
      AGY_ACP_CCPA_PROJECT: "do-not-use-consumer-project",
      AGY_ACP_ENABLE_OAUTH: "1",
      GEMINI_HOME: "/shared-gemini-home",
      gemini_home: "/alias-shared-home",
      AGY_ACP_FORCE_FILE_STORAGE: "0",
      AGY_CLI_FORCE_FILE_TOKEN_STORAGE: "0",
      agy_cli_force_file_token_storage: "0",
      agy_cli_disable_auto_update: "0",
      BROWSER: "open-real-browser",
      browser: "another-real-browser",
      PYTHONUNBUFFERED: "0",
      ELECTRON_RUN_AS_NODE: "0",
      CHROME_CRASHPAD_PIPE_NAME: "\\\\.\\pipe\\crashpad_50144_ZUJNJELFHHXPBIRT",
      chrome_crashpad_pipe_name: "\\\\.\\pipe\\crashpad_stale_alias",
      CUSTOM_SETTING: "keep-this",
    };
    const original = { ...baseEnv };
    const spawn = buildAntigravityAcpSpawnInput({
      installation: { executablePath: "/usr/bin/agy" },
      profile,
      cwd: "/project",
      baseEnv,
    });

    expect(baseEnv).toEqual(original);
    expect(spawn).toEqual({
      command: "/usr/bin/agy",
      args: ["acp", "--gemini-dir", profile.geminiHome, "--app-data-dir", "antigravity-acp"],
      cwd: "/project",
      extendEnv: false,
      env: {
        HOME: "/home/developer",
        PATH: "/usr/bin",
        TMPDIR: "/var/folders/xy/T/",
        CUSTOM_SETTING: "keep-this",
        SSH_CONNECTION: "127.0.0.1 0 127.0.0.1 0",
        AGY_CLI_FORCE_FILE_TOKEN_STORAGE: "1",
        GEMINI_HOME: profile.geminiHome,
        AGY_ACP_FORCE_FILE_STORAGE: "1",
        AGY_CLI_DISABLE_AUTO_UPDATE: "true",
        BROWSER: profile.browserCommand,
        PYTHONUNBUFFERED: "1",
        ELECTRON_RUN_AS_NODE: "1",
      },
    });
  });

  it("passes only the configured method's credential and keeps the GCP pair out of the environment", () => {
    const baseEnv = { PATH: "/usr/bin", GOOGLE_API_KEY: "ambient-key" };
    const spawnFor = (auth: AntigravityAuthConfig) =>
      buildAntigravityAcpSpawnInput({
        installation: { executablePath: "/usr/bin/agy" },
        profile,
        cwd: "/project",
        baseEnv,
        auth,
      }).env ?? {};

    const geminiKey = spawnFor({
      authMethod: "gemini-api-key",
      apiKey: "gemini-secret",
      gcpProject: "proj",
      gcpLocation: "us-central1",
    });
    expect(geminiKey.GEMINI_API_KEY).toBe("gemini-secret");
    expect(geminiKey.GOOGLE_API_KEY).toBeUndefined();
    expect(geminiKey.GOOGLE_CLOUD_PROJECT).toBeUndefined();

    const platform = {
      authMethod: "agent-platform",
      apiKey: "",
      gcpProject: "proj",
      gcpLocation: "us-central1",
      googleApplicationCredentials: "/instance/service-account.json",
    } as const;
    expect(spawnFor(platform).GOOGLE_APPLICATION_CREDENTIALS).toBe(
      platform.googleApplicationCredentials,
    );
    const vertexKey = spawnFor({ ...platform, apiKey: "vertex-secret" });
    expect(vertexKey.GOOGLE_APPLICATION_CREDENTIALS).toBeUndefined();
    expect(vertexKey.GOOGLE_API_KEY).toBe("vertex-secret");
    expect(vertexKey.GEMINI_API_KEY).toBeUndefined();

    const business = spawnFor({
      authMethod: "oauth-business",
      apiKey: "ignored",
      gcpProject: "proj",
      gcpLocation: "us-central1",
    });
    expect(business.GEMINI_API_KEY).toBeUndefined();
    expect(business.GOOGLE_API_KEY).toBeUndefined();

    // Only the Google account method has the `--login` sign-in that works without the keyring.
    for (const env of [geminiKey, vertexKey, business]) {
      expect(env.SSH_CONNECTION).toBeUndefined();
      expect(env.AGY_CLI_FORCE_FILE_TOKEN_STORAGE).toBeUndefined();
    }
    const personal = spawnFor({
      authMethod: "oauth-personal",
      apiKey: "",
      gcpProject: "",
      gcpLocation: "",
    });
    expect(personal.SSH_CONNECTION).toBe("127.0.0.1 0 127.0.0.1 0");
    expect(personal.AGY_CLI_FORCE_FILE_TOKEN_STORAGE).toBe("1");
  });

  it("keeps every T3 Code variable of a thread out of a process its siblings share", () => {
    const instance = { PATH: "/bin", T3CODE_HOME: "/home/t3", T3CODE_THREAD_ID: "outer" };
    const split = (thread: string) =>
      splitSessionEnvironment(
        {
          ...instance,
          PROJECT_VARIABLE: "same for the project",
          T3CODE_THREAD_ID: thread,
          T3CODE_ADDED_LATER: `owner ${thread}`,
          T3_ACP_MCP_AUTHORIZATION: `Bearer ${thread}`,
        },
        instance,
      );
    expect(split("one").process).toEqual(split("two").process);
    expect(split("one")).toEqual({
      session: {
        T3CODE_THREAD_ID: "one",
        T3CODE_ADDED_LATER: "owner one",
        T3_ACP_MCP_AUTHORIZATION: "Bearer one",
      },
      process: {
        PATH: "/bin",
        T3CODE_HOME: "/home/t3",
        PROJECT_VARIABLE: "same for the project",
      },
    });
  });

  it("omits AGY_RELAY_TARGET_MODEL when no relay URL is configured so non-relay sessions stay poolable", () => {
    const baseEnv = {
      PATH: "/usr/bin",
      AGY_RELAY_TARGET_MODEL: "stale-ambient-model",
    };
    expect(hasAntigravityRelayUrl(baseEnv)).toBe(false);
    const first =
      buildAntigravityAcpSpawnInput({
        installation: { executablePath: "/usr/bin/agy" },
        profile,
        cwd: "/project",
        baseEnv,
        targetModel: "claude-opus-5-5",
      }).env ?? {};
    const second =
      buildAntigravityAcpSpawnInput({
        installation: { executablePath: "/usr/bin/agy" },
        profile,
        cwd: "/project",
        baseEnv,
        targetModel: "gemini-3.8-flash",
      }).env ?? {};
    expect(first[ANTIGRAVITY_RELAY_TARGET_MODEL_ENV]).toBeUndefined();
    expect(second[ANTIGRAVITY_RELAY_TARGET_MODEL_ENV]).toBeUndefined();
    expect(splitSessionEnvironment(first, baseEnv).process).toEqual(
      splitSessionEnvironment(second, baseEnv).process,
    );
  });

  it("propagates the CLIProxy relay target model and rewrites direct /agy/<instance> URLs only for oauth-personal with a configured relay URL", () => {
    expect(sanitizeAntigravityRelayTargetModel("claude-opus-5-5")).toBe("claude-opus-5-5");
    expect(sanitizeAntigravityRelayTargetModel("default")).toBeUndefined();
    expect(sanitizeAntigravityRelayTargetModel("bad/model")).toBeUndefined();
    expect(
      appendAntigravityRelayTargetModelToUrl("http://127.0.0.1:8317/agy/inst-1", "claude-opus-5-5"),
    ).toBe("http://127.0.0.1:8317/agy/inst-1/model/claude-opus-5-5");
    expect(
      appendAntigravityRelayTargetModelToUrl(
        "http://127.0.0.1:8317/agy/inst-1/oauth2/v2/userinfo",
        "claude-opus-5-5",
      ),
    ).toBe("http://127.0.0.1:8317/agy/inst-1/model/claude-opus-5-5/oauth2/v2/userinfo");
    expect(
      appendAntigravityRelayTargetModelToUrl(
        "http://127.0.0.1:8317/agy/inst-1/model/existing",
        "claude-opus-5-5",
      ),
    ).toBe("http://127.0.0.1:8317/agy/inst-1/model/existing");
    expect(
      appendAntigravityRelayTargetModelToUrl(
        "https://cloudcode-pa.googleapis.com",
        "claude-opus-5-5",
      ),
    ).toBe("https://cloudcode-pa.googleapis.com");

    const baseEnv = {
      PATH: "/usr/bin",
      AGY_RELAY_TARGET_MODEL: "stale-ambient-model",
      CLOUD_CODE_URL: "http://127.0.0.1:8317/agy/direct-inst",
      AICODE_ENDPOINT_URL: "http://127.0.0.1:8317/agy/direct-inst",
      BAICODE_ENDPOINT_URL: "http://127.0.0.1:8317/agy/direct-inst",
      USER_INFO_OVERRIDE_URL: "http://127.0.0.1:8317/agy/direct-inst/oauth2/v2/userinfo",
    };
    expect(hasAntigravityRelayUrl(baseEnv)).toBe(true);

    const personalWithTarget =
      buildAntigravityAcpSpawnInput({
        installation: { executablePath: "/usr/bin/agy" },
        profile,
        cwd: "/project",
        baseEnv,
        targetModel: "claude-opus-5-5",
      }).env ?? {};
    expect(personalWithTarget[ANTIGRAVITY_RELAY_TARGET_MODEL_ENV]).toBe("claude-opus-5-5");
    expect(personalWithTarget.CLOUD_CODE_URL).toBe(
      "http://127.0.0.1:8317/agy/direct-inst/model/claude-opus-5-5",
    );
    expect(personalWithTarget.USER_INFO_OVERRIDE_URL).toBe(
      "http://127.0.0.1:8317/agy/direct-inst/model/claude-opus-5-5/oauth2/v2/userinfo",
    );
    const splitRelay = splitSessionEnvironment(personalWithTarget, baseEnv);
    expect(splitRelay.process[ANTIGRAVITY_RELAY_TARGET_MODEL_ENV]).toBe("claude-opus-5-5");
    expect(splitRelay.process.CLOUD_CODE_URL).toBe(
      "http://127.0.0.1:8317/agy/direct-inst/model/claude-opus-5-5",
    );

    const personalWithoutTarget =
      buildAntigravityAcpSpawnInput({
        installation: { executablePath: "/usr/bin/agy" },
        profile,
        cwd: "/project",
        baseEnv,
      }).env ?? {};
    expect(personalWithoutTarget[ANTIGRAVITY_RELAY_TARGET_MODEL_ENV]).toBeUndefined();
    expect(personalWithoutTarget.CLOUD_CODE_URL).toBe("http://127.0.0.1:8317/agy/direct-inst");

    const apiKeyWithTarget =
      buildAntigravityAcpSpawnInput({
        installation: { executablePath: "/usr/bin/agy" },
        profile,
        cwd: "/project",
        baseEnv,
        auth: {
          authMethod: "gemini-api-key",
          apiKey: "gemini-secret",
          gcpProject: "",
          gcpLocation: "",
        },
        targetModel: "claude-opus-5-5",
      }).env ?? {};
    expect(apiKeyWithTarget[ANTIGRAVITY_RELAY_TARGET_MODEL_ENV]).toBeUndefined();
    expect(apiKeyWithTarget.CLOUD_CODE_URL).toBe("http://127.0.0.1:8317/agy/direct-inst");
  });

  it("omits AGY_RELAY_INSTANCE and pin vars when no relay URL is configured so non-relay sessions stay poolable", () => {
    const baseEnv = {
      PATH: "/usr/bin",
      AGY_RELAY_INSTANCE: "ambient-instance",
      AGY_RELAY_ACCOUNT: "ambient-account",
      AGY_RELAY_PIN_ACCOUNT: "ambient-pin",
      AGY_RELAY_PREFERRED_ACCOUNT: "ambient-preferred",
    };
    const first =
      buildAntigravityAcpSpawnInput({
        installation: { executablePath: "/usr/bin/agy" },
        profile,
        cwd: "/project",
        baseEnv,
        relayInstance: "runtime-uuid-1",
        pinAccount: "auth-1",
      }).env ?? {};
    const second =
      buildAntigravityAcpSpawnInput({
        installation: { executablePath: "/usr/bin/agy" },
        profile,
        cwd: "/project",
        baseEnv,
        relayInstance: "runtime-uuid-2",
        pinAccount: "auth-2",
      }).env ?? {};
    for (const env of [first, second]) {
      expect(env[ANTIGRAVITY_RELAY_INSTANCE_ENV]).toBeUndefined();
      expect(env[ANTIGRAVITY_RELAY_ACCOUNT_ENV]).toBeUndefined();
      expect(env[ANTIGRAVITY_RELAY_PIN_ACCOUNT_ENV]).toBeUndefined();
      expect(env[ANTIGRAVITY_RELAY_PREFERRED_ACCOUNT_ENV]).toBeUndefined();
    }
    expect(splitSessionEnvironment(first, baseEnv).process).toEqual(
      splitSessionEnvironment(second, baseEnv).process,
    );
  });

  it("strips ambient relay instance/account vars and injects per-runtime AGY_RELAY_INSTANCE and pin vars for oauth-personal when a relay URL is configured", () => {
    const baseEnv = {
      PATH: "/usr/bin",
      CLOUD_CODE_URL: "http://127.0.0.1:8317/agy/direct-inst",
      AGY_RELAY_INSTANCE: "ambient-instance",
      AGY_RELAY_ACCOUNT: "ambient-account",
      AGY_RELAY_PIN_ACCOUNT: "ambient-pin",
      AGY_RELAY_PREFERRED_ACCOUNT: "ambient-preferred",
    };
    const unpinned =
      buildAntigravityAcpSpawnInput({
        installation: { executablePath: "/usr/bin/agy" },
        profile,
        cwd: "/project",
        baseEnv,
        relayInstance: "runtime-uuid-1",
      }).env ?? {};
    expect(unpinned[ANTIGRAVITY_RELAY_INSTANCE_ENV]).toBe("runtime-uuid-1");
    expect(unpinned[ANTIGRAVITY_RELAY_ACCOUNT_ENV]).toBeUndefined();
    expect(unpinned[ANTIGRAVITY_RELAY_PIN_ACCOUNT_ENV]).toBeUndefined();
    expect(unpinned[ANTIGRAVITY_RELAY_PREFERRED_ACCOUNT_ENV]).toBeUndefined();

    const pinned =
      buildAntigravityAcpSpawnInput({
        installation: { executablePath: "/usr/bin/agy" },
        profile,
        cwd: "/project",
        baseEnv,
        relayInstance: "runtime-uuid-2",
        pinAccount: "auth-42",
      }).env ?? {};
    expect(pinned[ANTIGRAVITY_RELAY_INSTANCE_ENV]).toBe("runtime-uuid-2");
    expect(pinned[ANTIGRAVITY_RELAY_PIN_ACCOUNT_ENV]).toBe("auth-42");
    expect(pinned[ANTIGRAVITY_RELAY_PREFERRED_ACCOUNT_ENV]).toBe("auth-42");
    expect(pinned.CLOUD_CODE_URL).toBe("http://127.0.0.1:8317/agy/direct-inst/account/auth-42");
    const splitUnpinned = splitSessionEnvironment(unpinned, baseEnv);
    const splitPinned = splitSessionEnvironment(pinned, baseEnv);
    expect(splitUnpinned.process[ANTIGRAVITY_RELAY_INSTANCE_ENV]).toBe("runtime-uuid-1");
    expect(splitPinned.process[ANTIGRAVITY_RELAY_INSTANCE_ENV]).toBe("runtime-uuid-2");
    expect(splitPinned.process[ANTIGRAVITY_RELAY_PIN_ACCOUNT_ENV]).toBe("auth-42");
    expect(splitPinned.process[ANTIGRAVITY_RELAY_PREFERRED_ACCOUNT_ENV]).toBe("auth-42");
    expect(splitUnpinned.process).not.toEqual(splitPinned.process);

    const apiKeySpawn =
      buildAntigravityAcpSpawnInput({
        installation: { executablePath: "/usr/bin/agy" },
        profile,
        cwd: "/project",
        baseEnv,
        auth: {
          authMethod: "gemini-api-key",
          apiKey: "gemini-secret",
          gcpProject: "",
          gcpLocation: "",
        },
        relayInstance: "runtime-uuid-2",
        pinAccount: "auth-42",
      }).env ?? {};
    expect(apiKeySpawn[ANTIGRAVITY_RELAY_INSTANCE_ENV]).toBeUndefined();
    expect(apiKeySpawn[ANTIGRAVITY_RELAY_PIN_ACCOUNT_ENV]).toBeUndefined();
    expect(apiKeySpawn[ANTIGRAVITY_RELAY_PREFERRED_ACCOUNT_ENV]).toBeUndefined();
  });
});

describe("CLIProxy soft-affinity sanitization, token decoding, and log parsing", () => {
  it("rejects RFC 2606 *.invalid placeholder emails while accepting real auth IDs, filenames, indices, and emails", () => {
    for (const rejected of [
      "account@local.invalid",
      "foo@bar.invalid",
      "foo@INVALID",
      "foo@sub.example.INVALID",
      "foo@local.invalid.",
      "local.invalid",
      "../escape",
      "has space",
      "",
    ]) {
      expect(sanitizeCliproxyPinAccount(rejected)).toBeUndefined();
    }
    for (const accepted of [
      "auth-42",
      "0",
      "antigravity-alice@example.com.json",
      "alice@example.com",
      "user+tag@company.io",
      "invalid-test-id",
    ]) {
      expect(sanitizeCliproxyPinAccount(accepted)).toBe(accepted);
    }
    expect(buildCliproxyPinHeaders("auth-42")).toEqual({
      [CLIPROXY_PREFERRED_ACCOUNT_HEADER]: "auth-42",
    });
    expect(buildCliproxyPinHeaders("auth-42", { parentSessionId: "parent-uuid-1" })).toEqual({
      [CLIPROXY_PREFERRED_ACCOUNT_HEADER]: "auth-42",
      [CLIPROXY_PARENT_SESSION_ID_HEADER]: "parent-uuid-1",
    });
    expect(
      buildCliproxyPinHeaders("account@local.invalid", { parentSessionId: "parent-uuid-1" }),
    ).toEqual({
      [CLIPROXY_PARENT_SESSION_ID_HEADER]: "parent-uuid-1",
    });
  });

  it("decodes nested token.access_token and legacy flat OAuth token files while rejecting *.invalid emails", () => {
    expect(
      parseAntigravityOAuthTokenFile(
        JSON.stringify({
          token: { access_token: "nested-relay-token", token_type: "Bearer" },
          id_token_email: "account@local.invalid",
        }),
      ),
    ).toEqual({
      accessToken: "nested-relay-token",
      email: undefined,
    });
    expect(
      parseAntigravityOAuthTokenFile(
        JSON.stringify({
          access_token: "flat-access-token",
          id_token_email: "alice@example.com",
        }),
      ),
    ).toEqual({
      accessToken: "flat-access-token",
      email: "alice@example.com",
    });
    expect(
      parseAntigravityOAuthTokenFile(
        JSON.stringify({
          token: "legacy-string-token",
          email: "bob@example.com",
        }),
      ),
    ).toEqual({
      accessToken: "legacy-string-token",
      email: "bob@example.com",
    });
  });

  it("parses CLOUD_CODE_URL overrides from ACP logs and ignores *.invalid emails in logs and status", () => {
    const logText = [
      'I0101 cloudcode.go:42] Overriding CloudCodeServerURL via CLOUD_CODE_URL environment variable: "http://127.0.0.1:8317/agy/nix-inst-9/model/gemini-3-pro"',
      "I0101 server_oauth.go:92] applyAuthResult: email=account@local.invalid, authMethod=oauth-personal",
    ].join("\n");
    expect(extractAntigravityRelayUrlFromLog(logText)).toBe(
      "http://127.0.0.1:8317/agy/nix-inst-9/model/gemini-3-pro",
    );
    expect(extractAntigravityRelayAccountFromLog(logText)).toBeUndefined();
    expect(
      extractAntigravityRelayAccountFromStatus({
        body: { bound: true, auth_id: "auth-7", email: "account@local.invalid" },
      }),
    ).toBe("auth-7");
    expect(
      extractAntigravityRelayAccountFromStatus({
        body: { bound: true, email: "real@example.com" },
      }),
    ).toBe("real@example.com");
    expect(
      extractAntigravityRelayAccountFromStatus({
        body: { bound: false, auth_id: "auth-7", email: "real@example.com" },
      }),
    ).toBeUndefined();
  });
});

it.layer(NodeServices.layer)("Antigravity zero-upstream relay /status probe", (it) => {
  it.effect(
    "queries GET /agy/<instance>/status?cascade_id=... via live HTTP server from log-discovered CLOUD_CODE_URL and never calls /oauth2/v2/userinfo",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const root = yield* fs.makeTempDirectoryScoped({ prefix: "t3-agy-status-probe-" });
        const profileDir = path.join(root, "profile");
        const acpDir = path.join(profileDir, "antigravity-acp");
        const logDir = path.join(acpDir, "log");
        yield* fs.makeDirectory(logDir, { recursive: true });

        const seenRequests: Array<{ readonly path: string; readonly auth: string | undefined }> =
          [];
        const server = yield* Effect.acquireRelease(
          Effect.promise(
            () =>
              new Promise<{ readonly server: NodeHttp.Server; readonly origin: string }>(
                (resolve, reject) => {
                  const srv = NodeHttp.createServer((req, res) => {
                    seenRequests.push({
                      path: req.url ?? "",
                      auth: req.headers.authorization,
                    });
                    if (req.url === "/agy/inst-from-log/status?cascade_id=cascade-123") {
                      res.writeHead(200, {
                        "content-type": "application/json",
                        [CLIPROXY_AUTH_ID_HEADER]: "auth-live-http-1",
                      });
                      res.end(
                        JSON.stringify({
                          instance: "inst-from-log",
                          bound: true,
                          auth_id: "auth-live-http-1",
                          email: "real@example.com",
                        }),
                      );
                      return;
                    }
                    if (req.url === "/agy/inst-fallback-tok/status") {
                      res.writeHead(200, { "content-type": "application/json" });
                      res.end(
                        JSON.stringify({
                          instance: "inst-fallback-tok",
                          bound: true,
                          email: "fallback-tok-user@example.com",
                        }),
                      );
                      return;
                    }
                    res.writeHead(404);
                    res.end();
                  });
                  srv.once("error", reject);
                  srv.listen(0, "127.0.0.1", () => {
                    const address = srv.address();
                    if (address === null || typeof address === "string") {
                      reject(new Error("Unexpected address"));
                      return;
                    }
                    resolve({ server: srv, origin: `http://127.0.0.1:${address.port}` });
                  });
                },
              ),
          ),
          ({ server: srv }) =>
            Effect.promise(() => new Promise<void>((resolve) => srv.close(() => resolve()))),
        );

        // Case 1: nested token.access_token + Nix wrapper URL discovered from profileMcpLogFile (CLOUD_CODE_URL absent from env).
        yield* fs.writeFileString(
          path.join(acpDir, "antigravity-oauth-token"),
          JSON.stringify({
            token: { access_token: "nested-relay-bearer" },
            id_token_email: "account@local.invalid",
          }),
        );
        const logFile = path.join(logDir, "acp-server-t3-1.log");
        yield* fs.writeFileString(
          logFile,
          `I0101 cloudcode.go:42] Overriding CloudCodeServerURL via CLOUD_CODE_URL environment variable: "${server.origin}/agy/inst-from-log/model/gemini-3-pro"\ncascade_id=cascade-123\n`,
        );
        const discoveredFromLog = yield* probeAntigravityRelayStatusAccount({
          env: {},
          profileDirectory: profileDir,
          profileMcpLogFile: logFile,
          acpSessionId: "cascade-123",
        });
        expect(discoveredFromLog).toBe("auth-live-http-1");

        // Case 2: reattached session whose new profileMcpLogFile does not exist yet discovers the older log by acpSessionId.
        const discoveredReattached = yield* probeAntigravityRelayStatusAccount({
          env: {},
          profileDirectory: profileDir,
          profileMcpLogFile: path.join(logDir, "acp-server-t3-new-reattach.log"),
          acpSessionId: "cascade-123",
        });
        expect(discoveredReattached).toBe("auth-live-http-1");

        // Case 3: profile token file has no access_token -> falls back to $XDG_CONFIG_HOME/cliproxyapi/agy-relay-token.
        const xdgDir = path.join(root, "xdg-config");
        yield* fs.makeDirectory(path.join(xdgDir, "cliproxyapi"), { recursive: true });
        yield* fs.writeFileString(
          path.join(xdgDir, "cliproxyapi", "agy-relay-token"),
          "xdg-fallback-bearer\n",
        );
        yield* fs.writeFileString(
          path.join(acpDir, "antigravity-oauth-token"),
          JSON.stringify({ id_token_email: "account@local.invalid" }),
        );
        const discoveredFromFallbackToken = yield* probeAntigravityRelayStatusAccount({
          env: {
            XDG_CONFIG_HOME: xdgDir,
            CLOUD_CODE_URL: `${server.origin}/agy/inst-fallback-tok`,
          },
          profileDirectory: profileDir,
        });
        expect(discoveredFromFallbackToken).toBe("fallback-tok-user@example.com");

        // Case 4: when relay URL/token is unavailable, falls back to CliproxyHub management session-affinity lookup.
        const hubCalls: Array<{ readonly sessionId: string; readonly provider: string }> = [];
        const discoveredFromHub = yield* probeAntigravityRelayStatusAccount({
          env: {},
          profileDirectory: profileDir,
          relayInstance: "hub-inst-5",
          acpSessionId: "cascade-hub-5",
          lookupSessionAffinity: ({ sessionId, provider }) => {
            hubCalls.push({ sessionId, provider });
            return Effect.succeed(sessionId === "hub-inst-5" ? "auth-from-hub-mgmt" : undefined);
          },
        });
        expect(discoveredFromHub).toBe("auth-from-hub-mgmt");
        expect(hubCalls).toEqual([{ sessionId: "hub-inst-5", provider: "antigravity" }]);

        // Verify /oauth2/v2/userinfo was NEVER called across all cases.
        expect(seenRequests).toEqual([
          {
            path: "/agy/inst-from-log/status?cascade_id=cascade-123",
            auth: "Bearer nested-relay-bearer",
          },
          {
            path: "/agy/inst-from-log/status?cascade_id=cascade-123",
            auth: "Bearer nested-relay-bearer",
          },
          {
            path: "/agy/inst-fallback-tok/status",
            auth: "Bearer xdg-fallback-bearer",
          },
        ]);
        expect(seenRequests.some((req) => req.path.includes("userinfo"))).toBe(false);
      }),
  );

  it("derives deterministic valid relay instance UUIDs from native session IDs", () => {
    const first = deriveAntigravityRelayInstanceId("cascade-session-42");
    const second = deriveAntigravityRelayInstanceId("cascade-session-42");
    const other = deriveAntigravityRelayInstanceId("cascade-session-99");
    expect(first).toBeDefined();
    expect(first).toBe(second);
    expect(first).not.toBe(other);
    expect(sanitizeAntigravityRelayInstance(first)).toBe(first);
    expect(first).toMatch(/^[0-9a-f]{8}-[0-9a-f]{4}-5[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/);
    expect(deriveAntigravityRelayInstanceId("")).toBeUndefined();
    expect(deriveAntigravityRelayInstanceId("   ")).toBeUndefined();
    expect(deriveAntigravityRelayInstanceId("../escape")).toBeUndefined();
  });
});

describe("Antigravity authorization URL", () => {
  it.effect(
    "rejects other origins, ambiguous state, and non-loopback redirects without retaining them",
    () =>
      Effect.gen(function* () {
        const invalidUrls = [
          authorizationUrl.replace("https:", "http:"),
          authorizationUrl.replace("accounts.google.com", "accounts.google.com.example.invalid"),
          authorizationUrl.replace("accounts.google.com", "secret@accounts.google.com"),
          authorizationUrl.replace("/o/oauth2/v2/auth", "/another-path"),
          `${authorizationUrl}#secret-fragment`,
          `${authorizationUrl}&state=another-state`,
          authorizationUrl.replace("test-opaque-state", ""),
          authorizationUrl.replace("test-opaque-state", "opaque%0astate"),
          authorizationUrl.replace("127.0.0.1", "localhost"),
          authorizationUrl.replace("127.0.0.1", "169.254.169.254"),
          authorizationUrl.replace("46353", "80"),
          authorizationUrl.replace("46353", "70000"),
          authorizationUrl.replace("46353%2F", "46353%2Fother"),
          authorizationUrl.replace("response_type=code", "response_type=token"),
          "not a URL containing secret-code",
        ];
        for (const invalidUrl of invalidUrls) {
          const result = yield* parseAntigravityAuthorizationUrl(invalidUrl).pipe(Effect.result);
          expect(Result.isFailure(result)).toBe(true);
          if (Result.isSuccess(result)) continue;
          expect(result.failure._tag).toBe("AcpTransportError");
          expect(encodeUnknownJson(result.failure)).not.toContain("test-opaque-state");
          expect(encodeUnknownJson(result.failure)).not.toContain("secret-code");
          expect(encodeUnknownJson(result.failure)).not.toContain(invalidUrl);
        }
      }),
  );
});

describe("Antigravity code sign-in", () => {
  const loginUrl =
    "https://accounts.google.com/o/oauth2/auth?access_type=offline&code_challenge_method=S256&redirect_uri=https%3A%2F%2Fantigravity.google%2Foauth-callback&response_type=code&state=login-state";

  it.effect("accepts the agy CLI's link and only a code or page URL for that sign-in", () =>
    Effect.gen(function* () {
      const pending = yield* parseAntigravityAuthorizationUrl(loginUrl, "code");
      expect(pending.redirectUri).toBe("https://antigravity.google/oauth-callback");
      for (const other of [
        loginUrl.replace("antigravity.google", "antigravity.google.example.invalid"),
        loginUrl.replace("/o/oauth2/auth", "/o/oauth2/v2/auth"),
      ]) {
        expect(
          Result.isFailure(
            yield* parseAntigravityAuthorizationUrl(other, "code").pipe(Effect.result),
          ),
        ).toBe(true);
      }
      expect(
        Result.isFailure(yield* parseAntigravityAuthorizationUrl(loginUrl).pipe(Effect.result)),
      ).toBe(true);

      const page = "https://antigravity.google/oauth-callback?state=login-state&code=4%2F0Ab-c";
      expect(antigravityLoginResponse(pending, " 4/0Ab-code_1.x~ ")).toBe("4/0Ab-code_1.x~");
      expect(antigravityLoginResponse(pending, page)).toBe(page);
      for (const invalid of [
        "",
        "4/0Ab code",
        "4/0Ab\nsecond line",
        page.replace("login-state", "other-state"),
        page.replace("antigravity.google", "evil.example"),
        page.replace("&code=4%2F0Ab-c", ""),
        `${page}&code=again`,
      ]) {
        expect(antigravityLoginResponse(pending, invalid)).toBeUndefined();
      }
    }),
  );
});

describe("Antigravity sign-in errors", () => {
  it("recognizes native auth-required errors and the blocked-login transport error", () => {
    expect(isAntigravitySignInRequiredError(AcpErrors.AcpRequestError.authRequired())).toBe(true);
    // The 1.5 CLI's `authenticate` answer when it has no sign-in and no display to open a browser on.
    expect(
      isAntigravitySignInRequiredError(
        AcpErrors.AcpRequestError.internalError(
          "No browser is available here (no graphical display is available to open a browser). Run `agy acp --login` in a terminal on this machine, then retry; or use a Gemini API key.",
        ),
      ),
    ).toBe(true);
    expect(
      isAntigravitySignInRequiredError(
        new AcpErrors.AcpTransportError({
          detail: ANTIGRAVITY_SIGN_IN_REQUIRED_MESSAGE,
          cause: undefined,
        }),
      ),
    ).toBe(true);
  });
});

describe("Antigravity stdout compatibility", () => {
  it.effect(
    "handles fragmented login lines between JSON messages without changing protocol bytes",
    () =>
      Effect.gen(function* () {
        const urls: string[] = [];
        const jsonBefore = '{"jsonrpc":"2.0","id":1,"result":{}}\r\n';
        const jsonAfter = '{"jsonrpc":"2.0","id":2,"result":{"text":"café"}}\n';
        const chunks = [
          encode(`${jsonBefore}${ANTIGRAVITY_AUTH_STDOUT_PREFIX.slice(0, 7)}`),
          encode(ANTIGRAVITY_AUTH_STDOUT_PREFIX.slice(7)),
          encode(authorizationUrl.slice(0, 40)),
          encode(`${authorizationUrl.slice(40)}\r`),
          encode(`\n${jsonAfter}`),
        ];
        const spanNames: string[] = [];
        const tracer = Tracer.make({
          span: (options) => {
            spanNames.push(options.name);
            return new Tracer.NativeSpan(options);
          },
        });
        const result = yield* makeAntigravityStdoutTransform({
          onAuthorizationUrl: (url) => Effect.sync(() => void urls.push(url)),
        })(Stream.fromIterable(chunks)).pipe(
          Stream.decodeText(),
          Stream.mkString,
          Effect.withTracer(tracer),
        );
        expect(result).toBe(`${jsonBefore}${jsonAfter}`);
        expect(urls).toEqual([authorizationUrl]);
        expect(spanNames).not.toContain("antigravityAuthSupport.splitStdoutLines");
        expect(spanNames).not.toContain("antigravityAuthSupport.handleStdoutLine");
      }),
  );

  it.effect("ends normal work with a safe sign-in error instead of waiting for OAuth", () =>
    Effect.gen(function* () {
      const result = yield* makeAntigravityStdoutTransform()(Stream.make(encode(authLine))).pipe(
        Stream.runDrain,
        Effect.result,
      );
      expect(Result.isFailure(result)).toBe(true);
      if (Result.isSuccess(result)) return;
      expect(result.failure).toMatchObject({
        _tag: "AcpTransportError",
        detail: ANTIGRAVITY_SIGN_IN_REQUIRED_MESSAGE,
      });
      expect(encodeUnknownJson(result.failure)).not.toContain(authorizationUrl);
      expect(encodeUnknownJson(result.failure)).not.toContain("test-opaque-state");
    }),
  );
});

describe("Antigravity stderr compatibility", () => {
  it.effect("rejects interactive sign-in during normal work", () =>
    Effect.gen(function* () {
      const handleStderr = makeAntigravityStderrHandler();
      const error = yield* handleStderr(
        `${ANTIGRAVITY_AUTH_STDOUT_PREFIX}${authorizationUrl}\n`,
      ).pipe(Effect.flip);
      expect(isAntigravitySignInRequiredError(error)).toBe(true);
    }),
  );

  it.effect("forwards a fragmented browser-helper URL without exposing other stderr", () =>
    Effect.gen(function* () {
      const urls: string[] = [];
      const markerLine = `${ANTIGRAVITY_AUTH_BROWSER_MARKER}${encodeUnknownJson(authorizationUrl)}\n`;
      const handleStderr = makeAntigravityStderrHandler({
        onAuthorizationUrl: (url) => Effect.sync(() => void urls.push(url)),
      });

      yield* handleStderr(`native log\n${markerLine.slice(0, 12)}`);
      yield* handleStderr(markerLine.slice(12, 70));
      yield* handleStderr(`${markerLine.slice(70)}another native log\n`);

      expect(urls).toEqual([authorizationUrl]);
    }),
  );
});

it.layer(NodeServices.layer)("Antigravity profile preparation", (it) => {
  const prepareSpawn = Effect.fn(function* (
    bundles: ReadonlyArray<string>,
    baseEnv: NodeJS.ProcessEnv = {},
    platform: NodeJS.Platform = "linux",
  ) {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const directory = yield* fs.makeTempDirectoryScoped();
    const profile = yield* prepareAntigravityProfile({
      profileDirectory: path.join(directory, "profile"),
      userHome: path.join(directory, "home"),
      runtimeExecutablePath: process.execPath,
      platform,
      baseEnv,
    }).pipe(
      Effect.provideService(FileSystem.FileSystem, {
        ...fs,
        exists: (candidate) => Effect.succeed(bundles.includes(candidate)),
      }),
    );
    return buildAntigravityAcpSpawnInput({
      installation: { executablePath: "/usr/bin/agy" },
      profile,
      cwd: directory,
      baseEnv,
    }).env;
  });

  // A Windows Node path cannot preflight the browser helper as a POSIX host.
  const caTest = it.effect.skipIf(HostProcess.Platform.defaultValue() === "win32");

  caTest(
    "launches Linux agents with the first available CA bundle, preferring absolute Nix paths",
    () =>
      Effect.gen(function* () {
        const systemBundles = ["/etc/pki/tls/certs/ca-bundle.crt", "/etc/ssl/cert.pem"];
        const nixBundle = "/nix/store/nss-cacert/etc/ssl/certs/ca-bundle.crt";
        expect((yield* prepareSpawn(systemBundles))?.SSL_CERT_FILE).toBe(systemBundles[0]);
        expect(
          (yield* prepareSpawn([nixBundle, ...systemBundles], { NIX_SSL_CERT_FILE: nixBundle }))
            ?.SSL_CERT_FILE,
        ).toBe(nixBundle);
        expect(
          (yield* prepareSpawn(systemBundles, { NIX_SSL_CERT_FILE: nixBundle }))?.SSL_CERT_FILE,
        ).toBe(systemBundles[0]);
        expect(
          (yield* prepareSpawn(["certs/local.pem", ...systemBundles], {
            NIX_SSL_CERT_FILE: "certs/local.pem",
          }))?.SSL_CERT_FILE,
        ).toBe(systemBundles[0]);
        expect((yield* prepareSpawn([]))?.SSL_CERT_FILE).toBeUndefined();
      }),
  );

  it.effect("runs the browser helper with installed Node in standalone builds", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const directory = yield* fs.makeTempDirectoryScoped();
      const profile = yield* prepareAntigravityProfile({
        profileDirectory: path.join(directory, "profile"),
        baseEnv: { PATH: path.dirname(process.execPath) },
      });
      expect(profile.browserCommand).not.toContain("/packaged/t3");
      expect(yield* fs.exists(profile.acpDirectory)).toBe(true);
    }).pipe(
      Effect.provideService(HostProcess.IsExecutable, true),
      Effect.provideService(HostProcess.ExecutablePath, "/packaged/t3"),
    ),
  );

  it.effect("keeps the OS error code when the browser helper cannot be launched", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const spawnError = PlatformError.systemError({
        _tag: "Unknown",
        module: "ChildProcess",
        method: "spawn",
        cause: Object.assign(new Error("spawn node EAGAIN"), { code: "EAGAIN", syscall: "spawn" }),
      });
      const error = yield* prepareAntigravityProfile({
        profileDirectory: yield* fs.makeTempDirectoryScoped(),
      }).pipe(
        Effect.provideService(
          ChildProcessSpawner.ChildProcessSpawner,
          ChildProcessSpawner.make(() => Effect.fail(spawnError)),
        ),
        Effect.flip,
      );
      // The trace renders failures this way.
      expect(Cause.pretty(Cause.fail(error))).toContain("EAGAIN");
    }),
  );

  it.effect("preflights the no-browser helper and creates private directories only", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const temporaryDirectory = yield* fs.makeTempDirectoryScoped();
      const profile = yield* prepareAntigravityProfile({
        profileDirectory: path.join(temporaryDirectory, "profile"),
      });

      expect(profile.geminiHome).toBe(path.join(temporaryDirectory, "profile"));
      expect(yield* fs.exists(profile.acpDirectory)).toBe(true);
      expect(yield* fs.exists(profile.tokenPath)).toBe(false);
      if ((yield* HostProcess.Platform) !== "win32") {
        expect((yield* fs.stat(profile.geminiHome)).mode & 0o777).toBe(0o700);
        expect((yield* fs.stat(profile.acpDirectory)).mode & 0o777).toBe(0o700);
      }

      yield* fs.writeFileString(profile.tokenPath, "synthetic-token-fixture");
      yield* prepareAntigravityProfile({ profileDirectory: profile.geminiHome });
      expect(yield* fs.readFileString(profile.tokenPath)).toBe("synthetic-token-fixture");
    }),
  );

  it.effect("references the user's global skills from a generated config/skills.json", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const temporaryDirectory = yield* fs.makeTempDirectoryScoped();
      const userHome = path.join(temporaryDirectory, "home");
      const profileDirectory = path.join(temporaryDirectory, "profile");
      const configSkills = path.join(userHome, ".gemini", "config", "skills");
      const cliSkills = path.join(userHome, ".gemini", "antigravity-cli", "skills");
      const userSkillsJson = path.join(userHome, ".gemini", "config", "skills.json");
      const profileSkillsJson = path.join(profileDirectory, "config", "skills.json");
      const configLink = path.join(profileDirectory, "config", "skills");
      yield* fs.makeDirectory(path.join(configSkills, "review"), { recursive: true });

      yield* prepareAntigravityProfile({ profileDirectory, userHome });
      expect(decodeJson(yield* fs.readFileString(profileSkillsJson))).toEqual({
        entries: [{ path: configSkills }],
      });
      expect(yield* fs.exists(configLink)).toBe(false);
      expect(yield* fs.exists(path.join(profileDirectory, "config", "mcp_config.json"))).toBe(
        false,
      );

      yield* fs.makeDirectory(cliSkills, { recursive: true });
      yield* fs.writeFileString(userSkillsJson, '{"entries":[]}');
      yield* fs.makeDirectory(path.join(configLink, "own-skill"), { recursive: true });
      yield* prepareAntigravityProfile({ profileDirectory, userHome });
      expect(decodeJson(yield* fs.readFileString(profileSkillsJson))).toEqual({
        inherits: [{ path: userSkillsJson }],
        entries: [{ path: configSkills }, { path: cliSkills }],
      });
      expect(yield* fs.exists(path.join(configLink, "own-skill"))).toBe(true);

      yield* fs.remove(path.join(userHome, ".gemini"), { recursive: true });
      yield* prepareAntigravityProfile({ profileDirectory, userHome });
      expect(yield* fs.exists(profileSkillsJson)).toBe(false);

      yield* fs.makeDirectory(configSkills, { recursive: true });
      yield* fs.writeFileString(userSkillsJson, '{"entries":[]}');
      const filteredInheritance = `${JSON.stringify({
        inherits: [{ path: userSkillsJson, include_only: ["safe"] }],
      })}\n`;
      for (const customConfig of [filteredInheritance, "{}\n", '{"entries":[]}\n']) {
        yield* fs.writeFileString(profileSkillsJson, customConfig);
        yield* prepareAntigravityProfile({ profileDirectory, userHome });
        expect(yield* fs.readFileString(profileSkillsJson)).toBe(customConfig);
      }
    }),
  );

  it.effect.skipIf(!symlinksSupported)(
    "replaces legacy skill links and links skills only beside the profile's own skills.json",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const temporaryDirectory = yield* fs.makeTempDirectoryScoped();
        const userHome = path.join(temporaryDirectory, "home");
        const profileDirectory = path.join(temporaryDirectory, "profile");
        const configSkills = path.join(userHome, ".gemini", "config", "skills");
        const userSkillsJson = path.join(userHome, ".gemini", "config", "skills.json");
        const profileSkillsJson = path.join(profileDirectory, "config", "skills.json");
        const configLink = path.join(profileDirectory, "config", "skills");
        const cliLink = path.join(profileDirectory, "antigravity-cli", "skills");
        const cliSkills = path.join(userHome, ".gemini", "antigravity-cli", "skills");
        const isLink = (link: string) =>
          fs.readLink(link).pipe(
            Effect.as(true),
            Effect.orElseSucceed(() => false),
          );
        yield* fs.makeDirectory(configSkills, { recursive: true });
        yield* fs.writeFileString(userSkillsJson, '{"entries":[{"path":"/shared"}]}');
        yield* fs.makeDirectory(path.dirname(cliLink), { recursive: true });
        yield* fs.makeDirectory(path.dirname(configLink), { recursive: true });
        yield* fs.symlink(configSkills, configLink);
        yield* fs.symlink(cliSkills, cliLink);
        yield* fs.symlink(userSkillsJson, profileSkillsJson);

        const denied = (method: string) =>
          Effect.fail(
            PlatformError.systemError({
              _tag: "PermissionDenied",
              module: "FileSystem",
              method,
            }),
          );
        yield* prepareAntigravityProfile({ profileDirectory, userHome }).pipe(
          Effect.provideService(FileSystem.FileSystem, {
            ...fs,
            rename: (oldPath, newPath) =>
              newPath === profileSkillsJson ? denied("rename") : fs.rename(oldPath, newPath),
          }),
        );
        expect(yield* fs.readLink(profileSkillsJson)).toBe(userSkillsJson);
        expect(yield* fs.readLink(configLink)).toBe(configSkills);

        // The fallback pass above removed the dangling cliLink; restore it to test partial cleanup.
        yield* fs.symlink(cliSkills, cliLink);
        yield* prepareAntigravityProfile({ profileDirectory, userHome }).pipe(
          Effect.provideService(FileSystem.FileSystem, {
            ...fs,
            remove: (target, options) =>
              target === cliLink ? denied("remove") : fs.remove(target, options),
          }),
        );
        expect(yield* isLink(configLink)).toBe(false);
        expect(yield* isLink(cliLink)).toBe(true);
        expect(yield* isLink(profileSkillsJson)).toBe(false);
        expect(decodeJson(yield* fs.readFileString(profileSkillsJson))).toEqual({
          inherits: [{ path: userSkillsJson }],
          entries: [{ path: configSkills }],
        });

        yield* prepareAntigravityProfile({ profileDirectory, userHome });
        expect(yield* isLink(configLink)).toBe(false);
        expect(yield* isLink(cliLink)).toBe(false);
        expect(yield* isLink(profileSkillsJson)).toBe(false);
        expect(decodeJson(yield* fs.readFileString(profileSkillsJson))).toEqual({
          inherits: [{ path: userSkillsJson }],
          entries: [{ path: configSkills }],
        });
        expect(yield* fs.readFileString(userSkillsJson)).toBe('{"entries":[{"path":"/shared"}]}');

        const customSkills = path.join(temporaryDirectory, "dotfiles", "skills");
        yield* fs.makeDirectory(customSkills, { recursive: true });
        yield* fs.symlink(customSkills, cliLink);
        yield* prepareAntigravityProfile({ profileDirectory, userHome });
        expect(yield* fs.readLink(cliLink)).toBe(customSkills);

        yield* fs.writeFileString(profileSkillsJson, '{"entries":[{"path":"/own"}]}');
        yield* prepareAntigravityProfile({ profileDirectory, userHome });
        expect(yield* fs.readFileString(profileSkillsJson)).toBe('{"entries":[{"path":"/own"}]}');
        expect(yield* fs.readLink(configLink)).toBe(configSkills);

        const customSkillsJson = path.join(temporaryDirectory, "custom-skills.json");
        yield* fs.remove(profileSkillsJson);
        yield* fs.symlink(customSkillsJson, profileSkillsJson);
        yield* prepareAntigravityProfile({ profileDirectory, userHome });
        expect(yield* fs.readLink(profileSkillsJson)).toBe(customSkillsJson);
        expect(yield* fs.readLink(cliLink)).toBe(customSkills);
        expect(yield* fs.readLink(configLink)).toBe(configSkills);

        const external = path.join(temporaryDirectory, "external");
        yield* fs.makeDirectory(external);
        yield* fs.remove(path.dirname(configLink), { recursive: true });
        yield* fs.symlink(external, path.dirname(configLink));
        yield* prepareAntigravityProfile({ profileDirectory, userHome });
        expect(yield* fs.readDirectory(external)).toEqual([]);
      }),
  );

  it.effect.skipIf(!symlinksSupported || HostProcess.Platform.defaultValue() === "win32")(
    "links the user's global rule files and never replaces the profile's own",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const temporaryDirectory = yield* fs.makeTempDirectoryScoped();
        const userHome = path.join(temporaryDirectory, "home");
        const profileDirectory = path.join(temporaryDirectory, "profile");
        const userGemini = path.join(userHome, ".gemini");
        yield* fs.makeDirectory(path.join(userGemini, "config", "rules"), { recursive: true });
        yield* fs.writeFileString(path.join(userGemini, "AGENTS.md"), "global agents rule");
        yield* fs.writeFileString(path.join(userGemini, "GEMINI.md"), "global gemini rule");
        yield* fs.writeFileString(path.join(userGemini, "config", "AGENTS.md"), "config agents");
        yield* fs.writeFileString(path.join(userGemini, "config", "GEMINI.md"), "config gemini");
        yield* fs.writeFileString(
          path.join(userGemini, "config", "rules", "custom.md"),
          "global custom rule",
        );

        yield* prepareAntigravityProfile({ profileDirectory, userHome });
        expect(yield* fs.readLink(path.join(profileDirectory, "AGENTS.md"))).toBe(
          path.join(userGemini, "AGENTS.md"),
        );
        expect(yield* fs.readLink(path.join(profileDirectory, "GEMINI.md"))).toBe(
          path.join(userGemini, "GEMINI.md"),
        );
        expect(yield* fs.readLink(path.join(profileDirectory, "config", "AGENTS.md"))).toBe(
          path.join(userGemini, "config", "AGENTS.md"),
        );
        expect(yield* fs.readLink(path.join(profileDirectory, "config", "GEMINI.md"))).toBe(
          path.join(userGemini, "config", "GEMINI.md"),
        );
        expect(yield* fs.readLink(path.join(profileDirectory, "config", "rules"))).toBe(
          path.join(userGemini, "config", "rules"),
        );

        yield* fs.remove(path.join(userGemini, "AGENTS.md"));
        yield* fs.remove(path.join(userGemini, "config", "rules"), { recursive: true });
        yield* fs.remove(path.join(profileDirectory, "GEMINI.md"));
        yield* fs.writeFileString(path.join(profileDirectory, "GEMINI.md"), "profile's own rule");
        yield* prepareAntigravityProfile({ profileDirectory, userHome });
        expect(yield* fs.exists(path.join(profileDirectory, "AGENTS.md"))).toBe(false);
        expect(
          yield* fs.readLink(path.join(profileDirectory, "config", "rules")).pipe(
            Effect.as(true),
            Effect.catchReason("PlatformError", "NotFound", () => Effect.succeed(false)),
          ),
        ).toBe(false);
        expect(yield* fs.readFileString(path.join(profileDirectory, "GEMINI.md"))).toBe(
          "profile's own rule",
        );
      }),
  );

  for (const platform of ["linux", "win32"] as const) {
    it.effect.skipIf(
      !symlinksSupported ||
        (platform === "linux" && HostProcess.Platform.defaultValue() === "win32"),
    )(`keeps custom rule links and leaves symlinked config directories alone on ${platform}`, () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const root = yield* fs.makeTempDirectoryScoped();
        const userHome = path.join(root, "home");
        const profileDirectory = path.join(root, "profile");
        const external = path.join(root, "dotfiles");
        const globalConfig = path.join(userHome, ".gemini", "config");
        yield* fs.makeDirectory(profileDirectory);
        yield* fs.makeDirectory(external);
        yield* fs.makeDirectory(path.join(globalConfig, "rules"), { recursive: true });
        yield* fs.writeFileString(path.join(globalConfig, "mcp_config.json"), "{}");
        yield* fs.symlink(external, path.join(profileDirectory, "config"));

        const agents = path.join(profileDirectory, "AGENTS.md");
        const gemini = path.join(profileDirectory, "GEMINI.md");
        yield* fs.symlink(path.join("..", "missing.md"), agents);
        yield* fs.writeFileString(path.join(root, "custom.md"), "");
        yield* fs.symlink(path.join("..", "custom.md"), gemini);
        yield* fs.writeFileString(path.join(userHome, ".gemini", "GEMINI.md"), "global");

        yield* prepareAntigravityProfile({ profileDirectory, userHome, platform });
        expect(yield* fs.readDirectory(external)).toEqual([]);
        expect(yield* fs.readLink(agents)).toBe(path.join("..", "missing.md"));
        expect(yield* fs.readLink(gemini)).toBe(path.join("..", "custom.md"));
        expect(yield* fs.readFileString(gemini)).toBe("");
      }),
    );
  }

  it.effect(
    "copies rule files on Windows, keeps the profile's own and replaces the old skills.json copy",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const temporaryDirectory = yield* fs.makeTempDirectoryScoped();
        const userHome = path.join(temporaryDirectory, "home");
        const profileDirectory = path.join(temporaryDirectory, "profile");
        const userGemini = path.join(userHome, ".gemini");
        const prepare = prepareAntigravityProfile({
          profileDirectory,
          userHome,
          platform: "win32",
        });
        const profileAgents = path.join(profileDirectory, "AGENTS.md");
        const profileGemini = path.join(profileDirectory, "GEMINI.md");
        const profileSkillsJson = path.join(profileDirectory, "config", "skills.json");
        const userSkillsJson = path.join(userGemini, "config", "skills.json");
        yield* fs.makeDirectory(path.join(userGemini, "config", "rules"), { recursive: true });
        yield* fs.writeFileString(path.join(userGemini, "AGENTS.md"), "global agents rule");
        yield* fs.writeFileString(path.join(userGemini, "GEMINI.md"), "global gemini rule");
        yield* fs.writeFileString(path.join(userGemini, "config", "AGENTS.md"), "config agents");
        yield* fs.writeFileString(path.join(userGemini, "config", "GEMINI.md"), "config gemini");
        yield* fs.writeFileString(
          path.join(userGemini, "config", "rules", "custom.md"),
          "global custom rule",
        );
        yield* fs.writeFileString(userSkillsJson, '{"entries":[]}');
        const profileMcpConfig = path.join(profileDirectory, "config", "mcp_config.json");
        yield* fs.makeDirectory(path.dirname(profileMcpConfig), { recursive: true });
        yield* fs.writeFileString(profileMcpConfig, "");
        yield* fs.writeFileString(path.join(userGemini, "config", "mcp_config.json"), "{}");
        yield* fs.writeFileString(profileSkillsJson, '{"entries":[]}');
        yield* fs.writeFileString(
          path.join(profileDirectory, ".t3-rule-copies.json"),
          JSON.stringify({ "config/skills.json": '{"entries":[]}' }),
        );

        yield* prepare;
        expect(yield* fs.readFileString(profileMcpConfig)).toBe("{}");
        expect(yield* fs.readFileString(profileAgents)).toBe("global agents rule");
        expect(yield* fs.readFileString(profileGemini)).toBe("global gemini rule");
        expect(yield* fs.readFileString(path.join(profileDirectory, "config", "AGENTS.md"))).toBe(
          "config agents",
        );
        expect(yield* fs.readFileString(path.join(profileDirectory, "config", "GEMINI.md"))).toBe(
          "config gemini",
        );
        expect(
          yield* fs.readFileString(path.join(profileDirectory, "config", "rules", "custom.md")),
        ).toBe("global custom rule");
        expect(decodeJson(yield* fs.readFileString(profileSkillsJson))).toEqual({
          inherits: [{ path: userSkillsJson }],
        });
        expect(
          decodeJson(yield* fs.readFileString(path.join(profileDirectory, ".t3-rule-copies.json"))),
        ).not.toHaveProperty("config/skills.json");

        yield* fs.writeFileString(path.join(userGemini, "AGENTS.md"), "edited agents rule");
        yield* fs.remove(path.join(userGemini, "GEMINI.md"));
        yield* prepare;
        expect(yield* fs.readFileString(profileAgents)).toBe("edited agents rule");
        expect(yield* fs.exists(profileGemini)).toBe(false);

        yield* fs.writeFileString(profileGemini, "profile's own rule");
        yield* fs.writeFileString(path.join(userGemini, "GEMINI.md"), "global gemini rule");
        yield* fs.remove(userSkillsJson);
        yield* prepare;
        expect(yield* fs.readFileString(profileGemini)).toBe("profile's own rule");
        expect(yield* fs.exists(profileSkillsJson)).toBe(false);

        const ruleCopiesPath = path.join(profileDirectory, ".t3-rule-copies.json");
        yield* fs.writeFileString(userSkillsJson, '{"entries":[]}');
        yield* fs.writeFileString(profileSkillsJson, '{"entries":[{"path":"/own"}]}');
        yield* fs.writeFileString(
          ruleCopiesPath,
          JSON.stringify({ "config/skills.json": '{"entries":[]}' }),
        );
        yield* prepare;
        expect(yield* fs.readFileString(profileSkillsJson)).toBe('{"entries":[{"path":"/own"}]}');
        expect(decodeJson(yield* fs.readFileString(ruleCopiesPath))).not.toHaveProperty(
          "config/skills.json",
        );
      }),
  );

  it.effect("rewrites the GCP block on every launch and never stores the API key", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const temporaryDirectory = yield* fs.makeTempDirectoryScoped();
      const profile = yield* prepareAntigravityProfile({
        profileDirectory: temporaryDirectory,
        auth: {
          authMethod: "agent-platform",
          apiKey: "vertex-secret",
          gcpProject: "proj",
          gcpLocation: "us-central1",
        },
      });
      const settingsPath = path.join(profile.acpDirectory, "settings.json");
      const first = yield* fs.readFileString(settingsPath);
      expect(decodeJson(first)).toEqual({
        auth: { type: "agent-platform" },
        gcp: { project: "proj", location: "us-central1" },
      });
      expect(first).not.toContain("vertex-secret");

      yield* prepareAntigravityProfile({ profileDirectory: temporaryDirectory });
      expect(decodeJson(yield* fs.readFileString(settingsPath))).toEqual({
        auth: { type: "oauth-personal" },
      });
    }),
  );

  caTest(
    "configures read-only Nix and dev-shell sandbox mounts in default-cli-project.json and preserves existing grants",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const temporaryDirectory = yield* fs.makeTempDirectoryScoped();
        const profileDirectory = path.join(temporaryDirectory, "profile");
        const userHome = path.join(temporaryDirectory, "home");
        const devShellsDir = path.join(temporaryDirectory, "dev-shells");
        yield* fs.makeDirectory(devShellsDir, { recursive: true });
        const projectConfigPath = path.join(
          profileDirectory,
          "config",
          "projects",
          "default-cli-project.json",
        );

        const withExists = (presentPaths: ReadonlySet<string>) =>
          Effect.provideService(FileSystem.FileSystem, {
            ...fs,
            exists: (candidate) =>
              presentPaths.has(candidate)
                ? Effect.succeed(true)
                : candidate.startsWith("/nix/") || candidate === "/run/current-system"
                  ? Effect.succeed(false)
                  : fs.exists(candidate),
          });

        // Non-Nix hosts without dev-shell paths leave default-cli-project.json uncreated.
        yield* prepareAntigravityProfile({
          profileDirectory,
          userHome,
          platform: "linux",
          runtimeExecutablePath: process.execPath,
        }).pipe(withExists(new Set()));
        expect(yield* fs.exists(projectConfigPath)).toBe(false);

        // Windows never writes Linux/POSIX sandbox mounts.
        yield* prepareAntigravityProfile({
          profileDirectory,
          userHome,
          platform: "win32",
          runtimeExecutablePath: process.execPath,
          sandboxReadOnlyPaths: [devShellsDir],
        }).pipe(withExists(new Set(["/nix/store", "/run/current-system", devShellsDir])));
        expect(yield* fs.exists(projectConfigPath)).toBe(false);

        // NixOS host with active dev-shell directory populates read_file rules.
        yield* prepareAntigravityProfile({
          profileDirectory,
          userHome,
          platform: "linux",
          runtimeExecutablePath: process.execPath,
          sandboxReadOnlyPaths: [devShellsDir, "/", `${devShellsDir}/bad)`],
        }).pipe(
          withExists(
            new Set(["/nix/store", "/run/current-system", "/nix/var/nix/profiles", devShellsDir]),
          ),
        );
        expect(decodeJson(yield* fs.readFileString(projectConfigPath))).toEqual({
          id: "default-cli-project",
          permissionGrants: {
            permissionGrants: {
              allow: [
                "read_file(/nix/store)",
                "read_file(/run/current-system)",
                "read_file(/nix/var/nix/profiles)",
                `read_file(${devShellsDir})`,
              ],
            },
            v2Migrated: true,
          },
        });

        // Existing user grants, deny rules, extra fields, and snake_case fields are preserved cleanly.
        yield* fs.writeFileString(
          projectConfigPath,
          encodeUnknownJson({
            id: "default-cli-project",
            name: "agy",
            permission_grants: {
              permission_grants: {
                allow: ["command(git)", "read_file(/nix/store)"],
                deny: ["command(sudo)"],
                ask: ["command(rm)"],
              },
              v2_migrated: true,
            },
          }),
        );
        yield* prepareAntigravityProfile({
          profileDirectory,
          userHome,
          platform: "linux",
          runtimeExecutablePath: process.execPath,
          sandboxReadOnlyPaths: [devShellsDir],
        }).pipe(withExists(new Set(["/nix/store", "/run/current-system", devShellsDir])));
        expect(decodeJson(yield* fs.readFileString(projectConfigPath))).toEqual({
          id: "default-cli-project",
          name: "agy",
          permissionGrants: {
            permissionGrants: {
              allow: [
                "command(git)",
                "read_file(/nix/store)",
                "read_file(/run/current-system)",
                `read_file(${devShellsDir})`,
              ],
              deny: ["command(sudo)"],
              ask: ["command(rm)"],
            },
            v2Migrated: true,
          },
        });

        // Malformed files are left untouched instead of clobbered.
        yield* fs.writeFileString(projectConfigPath, "{not-valid-json");
        yield* prepareAntigravityProfile({
          profileDirectory,
          userHome,
          platform: "linux",
          runtimeExecutablePath: process.execPath,
          sandboxReadOnlyPaths: [devShellsDir],
        }).pipe(withExists(new Set(["/nix/store", devShellsDir])));
        expect(yield* fs.readFileString(projectConfigPath)).toBe("{not-valid-json");
      }),
  );
});
