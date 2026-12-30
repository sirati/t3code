// oxlint-disable-next-line effecttsgo/node-builtin-import -- Test computes expected SHA-256 of fixture bytes.
import * as NodeCrypto from "node:crypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import {
  ANDROID_UPDATE_PROFILE_MAX_BODY_BYTES,
  ANDROID_UPDATE_PROFILE_RETENTION_LIMIT,
  ANDROID_UPDATE_PROFILE_SCHEMA_VERSION,
  type AndroidUpdateCorrelatedProfile,
  type AndroidUpdateCorrelatedSummary,
  type AndroidUpdateSideProfile,
  T3_QUIC_PROXY_HEADER,
  T3_QUIC_SERVER_PROFILE_HEADER,
  T3_QUIC_SERVER_PROFILE_TOKEN_HEADER,
  T3_UPDATE_TRANSFER_ID_HEADER,
} from "@t3tools/contracts/androidUpdateProfile";
import { AuthOrchestrationReadScope } from "@t3tools/contracts/auth";
import { T3_QUIC_BULK_ACTIVE_HEADER } from "@t3tools/contracts/quicTransport";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as HttpRouter from "effect/http/HttpRouter";
import { describe, expect, it } from "@effect/vitest";

import * as EnvironmentAuth from "../auth/EnvironmentAuth.ts";
import * as ServerConfig from "../config.ts";
import * as QuicBridgeServer from "../quic/QuicBridgeServer.ts";
import * as AndroidApkUpdateRoute from "./AndroidApkUpdateRoute.ts";

const TEST_SERVER_PROFILE_TOKEN = "a1b2c3d4".repeat(8);

function makeSampleSideProfile(
  overrides: Partial<AndroidUpdateSideProfile> & {
    readonly transferId: string;
    readonly role: "client" | "server_quic" | "server_http";
  },
): AndroidUpdateSideProfile {
  return {
    schemaVersion: ANDROID_UPDATE_PROFILE_SCHEMA_VERSION,
    startedAtMs: 1_700_000_000_000,
    finishedAtMs: 1_700_000_005_000,
    durationMs: 5_000,
    status: "completed",
    error: null,
    transport: "quic-bulk",
    path: "/api/mobile/android/apk",
    expectedBytes: 1_000_000,
    transferredBytes: 1_000_000,
    avgGoodputMbps: 1.6,
    peakSampleMbps: 4.0,
    timeToFirstByteMs: 80,
    stallCount250ms: 1,
    stallCount1000ms: 0,
    maxStallMs: 420,
    totalStalledMs: 420,
    sampleIntervalMs: 250,
    sampleStride: 1,
    samples: [
      {
        tMs: 0,
        bytes: 0,
        deltaBytes: 0,
        rateMbps: 0,
        phase: "handshake",
      },
      {
        tMs: 5_000,
        bytes: 1_000_000,
        deltaBytes: 1_000_000,
        rateMbps: 1.6,
        phase: "finishing",
      },
    ],
    stalls: [
      {
        startMs: 1_000,
        endMs: 1_420,
        durationMs: 420,
        bytesAtStart: 200_000,
        bytesAtEnd: 200_000,
        where: "quic_read",
        note: "synthetic stall",
      },
    ],
    events: [],
    ...overrides,
  };
}

describe("AndroidApkUpdateRoute", () => {
  it.effect("returns 404 when no APK is published", () =>
    Effect.gen(function* () {
      const { handler, dispose } = HttpRouter.toWebHandler(
        AndroidApkUpdateRoute.layer.pipe(
          Layer.provideMerge(
            Layer.mergeAll(
              NodeServices.layer,
              Layer.succeed(HostProcess.Environment, {}),
              ServerConfig.layerTest(process.cwd(), { prefix: "t3-apk-none-" }).pipe(
                Layer.provide(NodeServices.layer),
              ),
            ),
          ),
        ),
      );
      try {
        const res = yield* Effect.promise(() =>
          handler(new Request("http://localhost/api/mobile/android/update")),
        );
        expect(res.status).toBe(404);
        const apkRes = yield* Effect.promise(() =>
          handler(new Request("http://localhost/api/mobile/android/apk")),
        );
        expect(apkRes.status).toBe(404);
      } finally {
        yield* Effect.promise(dispose);
      }
    }),
  );

  it.effect("serves manifest, full APK, shortcut path, and byte ranges when APK exists", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-apk-serve-" });
      const apkDir = path.join(tempDir, "userdata", "android");
      yield* fs.makeDirectory(apkDir, { recursive: true });
      const apkBytes = new Uint8Array([0x50, 0x4b, 0x03, 0x04, 1, 2, 3, 4, 5, 6, 7, 8]);
      const expectedSha = NodeCrypto.createHash("sha256").update(apkBytes).digest("hex");
      yield* fs.writeFile(path.join(apkDir, "latest.apk"), apkBytes);
      yield* fs.writeFileString(
        path.join(apkDir, "latest.json"),
        JSON.stringify({
          packageName: "com.t3tools.t3code",
          versionCode: 29956200,
          versionName: "2.5.0.29956200",
          sha256: expectedSha,
          sizeBytes: apkBytes.byteLength,
          builtAt: "2026-12-15T23:00:00.000Z",
          fileName: "T3-Code-2.5.0.29956200-arm64.apk",
        }),
      );

      const { handler, dispose } = HttpRouter.toWebHandler(
        AndroidApkUpdateRoute.layer.pipe(
          Layer.provideMerge(
            Layer.mergeAll(
              NodeServices.layer,
              Layer.succeed(HostProcess.Environment, {}),
              ServerConfig.layerTest(process.cwd(), tempDir).pipe(
                Layer.provide(NodeServices.layer),
              ),
            ),
          ),
        ),
      );
      try {
        const manifestRes = yield* Effect.promise(() =>
          handler(new Request("http://localhost/api/mobile/android/update")),
        );
        expect(manifestRes.status).toBe(200);
        const manifest = yield* Effect.promise(() => manifestRes.json());
        expect(manifest).toMatchObject({
          available: true,
          packageName: "com.t3tools.t3code",
          versionCode: 29956200,
          versionName: "2.5.0.29956200",
          sha256: expectedSha,
          sizeBytes: apkBytes.byteLength,
          fileName: "T3-Code-2.5.0.29956200-arm64.apk",
          downloadPath: "/api/mobile/android/apk",
          quinnBulk: true,
        });

        const apkRes = yield* Effect.promise(() =>
          handler(new Request("http://localhost/android.apk")),
        );
        expect(apkRes.status).toBe(200);
        expect(apkRes.headers.get("content-type")).toBe("application/vnd.android.package-archive");
        expect(apkRes.headers.get("x-content-sha256")).toBe(expectedSha);
        const downloaded = new Uint8Array(yield* Effect.promise(() => apkRes.arrayBuffer()));
        expect(downloaded).toEqual(apkBytes);

        const rangeRes = yield* Effect.promise(() =>
          handler(
            new Request("http://localhost/api/mobile/android/apk", {
              headers: { range: "bytes=0-3" },
            }),
          ),
        );
        expect(rangeRes.status).toBe(206);
        expect(rangeRes.headers.get("content-range")).toBe(`bytes 0-3/${apkBytes.byteLength}`);
        const slice = new Uint8Array(yield* Effect.promise(() => rangeRes.arrayBuffer()));
        expect(slice).toEqual(apkBytes.slice(0, 4));
      } finally {
        yield* Effect.promise(dispose);
      }
    }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "records serverHttp profiles for completed and aborted APK streams and correlates client + serverQuic uploads",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-apk-prof-" });
        const apkDir = path.join(tempDir, "userdata", "android");
        yield* fs.makeDirectory(apkDir, { recursive: true });
        // >128 KiB so stream takes at least 2 chunks and we can abort after chunk 1.
        const apkBytes = new Uint8Array(256 * 1024);
        for (let i = 0; i < apkBytes.length; i += 1) {
          apkBytes[i] = (i * 19 + 7) & 0xff;
        }
        const expectedSha = NodeCrypto.createHash("sha256").update(apkBytes).digest("hex");
        yield* fs.writeFile(path.join(apkDir, "latest.apk"), apkBytes);
        yield* fs.writeFileString(
          path.join(apkDir, "latest.json"),
          JSON.stringify({
            packageName: "com.t3tools.t3code",
            versionCode: 29956201,
            versionName: "2.5.1.29956201",
            sha256: expectedSha,
            sizeBytes: apkBytes.byteLength,
          }),
        );

        const { handler, dispose } = HttpRouter.toWebHandler(
          AndroidApkUpdateRoute.layer.pipe(
            Layer.provideMerge(
              Layer.mergeAll(
                NodeServices.layer,
                Layer.succeed(HostProcess.Environment, {
                  [QuicBridgeServer.QUIC_SERVER_PROFILE_TOKEN_ENV]: TEST_SERVER_PROFILE_TOKEN,
                }),
                ServerConfig.layerTest(process.cwd(), tempDir).pipe(
                  Layer.provide(NodeServices.layer),
                ),
              ),
            ),
          ),
        );
        try {
          const transferId = "android-corr-test-0001";

          // 1. Stream full APK with correlation header -> records serverHttp.
          const apkRes = yield* Effect.promise(() =>
            handler(
              new Request("http://localhost/api/mobile/android/apk", {
                headers: { [T3_UPDATE_TRANSFER_ID_HEADER]: transferId },
              }),
            ),
          );
          expect(apkRes.status).toBe(200);
          expect(apkRes.headers.get(T3_UPDATE_TRANSFER_ID_HEADER)).toBe(transferId);
          const downloaded = new Uint8Array(yield* Effect.promise(() => apkRes.arrayBuffer()));
          expect(downloaded.byteLength).toBe(apkBytes.byteLength);

          // 2. Upload serverQuic profile from loopback bridge.
          const serverQuicPayload = makeSampleSideProfile({
            transferId,
            role: "server_quic",
            maxStallMs: 650,
            totalStalledMs: 650,
            stallCount250ms: 1,
            stallCount1000ms: 0,
            durationMs: 3_200,
            avgGoodputMbps: 2.5,
          });
          const serverPost = yield* Effect.promise(() =>
            handler(
              new Request("http://127.0.0.1/api/mobile/android/update-profile/server", {
                method: "POST",
                headers: {
                  "Content-Type": "application/json",
                  [T3_QUIC_SERVER_PROFILE_HEADER]: "1",
                  [T3_QUIC_SERVER_PROFILE_TOKEN_HEADER]: TEST_SERVER_PROFILE_TOKEN,
                },
                body: JSON.stringify(serverQuicPayload),
              }),
            ),
          );
          expect(serverPost.status).toBe(200);
          expect(yield* Effect.promise(() => serverPost.json())).toEqual({
            ok: true,
            transferId,
          });

          // 3. Upload client profile.
          const clientPayload = makeSampleSideProfile({
            transferId,
            role: "client",
            maxStallMs: 1_250,
            totalStalledMs: 1_250,
            stallCount250ms: 1,
            stallCount1000ms: 1,
            durationMs: 3_500,
            avgGoodputMbps: 2.3,
            device: {
              fromVersionCode: 29956200,
              toVersionCode: 29956201,
              toVersionName: "2.5.1.29956201",
              targetSha256: expectedSha,
              androidSdk: 35,
              deviceModel: "Google Pixel 9",
              activeNetworkType: "wifi+vpn",
            },
          });
          const clientPost = yield* Effect.promise(() =>
            handler(
              new Request("http://localhost/api/mobile/android/update-profile", {
                method: "POST",
                headers: { "Content-Type": "application/json" },
                body: JSON.stringify(clientPayload),
              }),
            ),
          );
          expect(clientPost.status).toBe(200);
          expect(yield* Effect.promise(() => clientPost.json())).toEqual({
            ok: true,
            transferId,
          });

          // 4. Aborted APK stream records aborted serverHttp profile.
          const abortedTransferId = "android-abort-test-0002";
          const abortRes = yield* Effect.promise(() =>
            handler(
              new Request("http://localhost/api/mobile/android/apk", {
                headers: { [T3_UPDATE_TRANSFER_ID_HEADER]: abortedTransferId },
              }),
            ),
          );
          expect(abortRes.status).toBe(200);
          const reader = abortRes.body!.getReader();
          const firstChunk = yield* Effect.promise(() => reader.read());
          expect(firstChunk.done).toBe(false);
          yield* Effect.promise(() => reader.cancel("client aborted"));

          // Fetch detail for correlated 3-side profile.
          const detailRes = yield* Effect.promise(() =>
            handler(
              new Request(`http://127.0.0.1/api/mobile/android/update-profiles/${transferId}`),
            ),
          );
          expect(detailRes.status).toBe(200);
          const detail = (yield* Effect.promise(() =>
            detailRes.json(),
          )) as AndroidUpdateCorrelatedProfile;
          expect(detail.transferId).toBe(transferId);
          expect(detail.serverHttp?.status).toBe("completed");
          expect(detail.serverHttp?.transferredBytes).toBe(apkBytes.byteLength);
          expect(detail.serverQuic?.maxStallMs).toBe(650);
          expect(detail.client?.maxStallMs).toBe(1_250);
          expect(detail.summary).toMatchObject({
            transferId,
            status: "completed",
            sidesPresent: ["client", "server_quic", "server_http"],
            clientMaxStallMs: 1_250,
            serverQuicMaxStallMs: 650,
            maxStallMs: 1_250,
            stallCount1000ms: 1,
            apkVersionCode: 29956201,
            apkVersionName: "2.5.1.29956201",
            apkSha256: expectedSha,
          });

          yield* Effect.promise(() =>
            expect
              .poll(async () => {
                const res = await handler(
                  new Request(
                    `http://127.0.0.1/api/mobile/android/update-profiles/${abortedTransferId}`,
                  ),
                );
                if (res.status !== 200) return null;
                const abortedDetail = (await res.json()) as AndroidUpdateCorrelatedProfile;
                return {
                  status: abortedDetail.serverHttp?.status ?? null,
                  hasAbortedMs: typeof abortedDetail.serverHttp?.milestones?.abortedMs === "number",
                };
              })
              .toEqual({ status: "aborted", hasAbortedMs: true }),
          );

          // List summaries returns newest first.
          const listRes = yield* Effect.promise(() =>
            handler(new Request("http://127.0.0.1/api/mobile/android/update-profiles")),
          );
          expect(listRes.status).toBe(200);
          const listBody = (yield* Effect.promise(() => listRes.json())) as {
            readonly profiles: ReadonlyArray<AndroidUpdateCorrelatedSummary>;
          };
          expect(listBody.profiles.map((p) => p.transferId)).toContain(transferId);
          expect(listBody.profiles.map((p) => p.transferId)).toContain(abortedTransferId);
        } finally {
          yield* Effect.promise(dispose);
        }
      }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "enforces validation, size bounds, internal-header protection, and 50-file retention",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-apk-bounds-" });

        const { handler, dispose } = HttpRouter.toWebHandler(
          AndroidApkUpdateRoute.layer.pipe(
            Layer.provideMerge(
              Layer.mergeAll(
                NodeServices.layer,
                Layer.succeed(HostProcess.Environment, {
                  [QuicBridgeServer.QUIC_SERVER_PROFILE_TOKEN_ENV]: TEST_SERVER_PROFILE_TOKEN,
                }),
                ServerConfig.layerTest(process.cwd(), tempDir).pipe(
                  Layer.provide(NodeServices.layer),
                ),
              ),
            ),
          ),
        );
        try {
          // Reject invalid transferId (path traversal).
          const badIdRes = yield* Effect.promise(() =>
            handler(
              new Request("http://127.0.0.1/api/mobile/android/update-profile", {
                method: "POST",
                headers: { "Content-Type": "application/json" },
                body: JSON.stringify(
                  makeSampleSideProfile({
                    transferId: "../escape-attempt",
                    role: "client",
                  }),
                ),
              }),
            ),
          );
          expect(badIdRes.status).toBe(400);

          // Reject client endpoint trying to spoof server_quic role.
          const wrongRoleRes = yield* Effect.promise(() =>
            handler(
              new Request("http://127.0.0.1/api/mobile/android/update-profile", {
                method: "POST",
                headers: { "Content-Type": "application/json" },
                body: JSON.stringify(
                  makeSampleSideProfile({
                    transferId: "valid-transfer-id-01",
                    role: "server_quic",
                  }),
                ),
              }),
            ),
          );
          expect(wrongRoleRes.status).toBe(400);

          // Reject server endpoint without internal header, without token, with wrong token, or when forwarded.
          const missingHeaderRes = yield* Effect.promise(() =>
            handler(
              new Request("http://127.0.0.1/api/mobile/android/update-profile/server", {
                method: "POST",
                headers: { "Content-Type": "application/json" },
                body: JSON.stringify(
                  makeSampleSideProfile({
                    transferId: "valid-transfer-id-02",
                    role: "server_quic",
                  }),
                ),
              }),
            ),
          );
          expect(missingHeaderRes.status).toBe(403);

          const missingTokenRes = yield* Effect.promise(() =>
            handler(
              new Request("http://127.0.0.1/api/mobile/android/update-profile/server", {
                method: "POST",
                headers: {
                  "Content-Type": "application/json",
                  [T3_QUIC_SERVER_PROFILE_HEADER]: "1",
                },
                body: JSON.stringify(
                  makeSampleSideProfile({
                    transferId: "valid-transfer-id-02b",
                    role: "server_quic",
                  }),
                ),
              }),
            ),
          );
          expect(missingTokenRes.status).toBe(403);

          const wrongTokenRes = yield* Effect.promise(() =>
            handler(
              new Request("http://127.0.0.1/api/mobile/android/update-profile/server", {
                method: "POST",
                headers: {
                  "Content-Type": "application/json",
                  [T3_QUIC_SERVER_PROFILE_HEADER]: "1",
                  [T3_QUIC_SERVER_PROFILE_TOKEN_HEADER]: "0".repeat(64),
                },
                body: JSON.stringify(
                  makeSampleSideProfile({
                    transferId: "valid-transfer-id-02c",
                    role: "server_quic",
                  }),
                ),
              }),
            ),
          );
          expect(wrongTokenRes.status).toBe(403);

          const proxyHeadersToReject: ReadonlyArray<readonly [string, string]> = [
            ["x-forwarded-for", "100.64.0.5"],
            [T3_QUIC_PROXY_HEADER, "1"],
            ["x-t3-rpc-lane", "1"],
            ["x-t3-channel-id", "chan-1"],
            [T3_QUIC_BULK_ACTIVE_HEADER, "1"],
            ["cf-connecting-ip", "203.0.113.9"],
            ["x-real-ip", "100.64.0.5"],
          ];
          for (const [headerName, headerValue] of proxyHeadersToReject) {
            const forwardedRes = yield* Effect.promise(() =>
              handler(
                new Request("http://127.0.0.1/api/mobile/android/update-profile/server", {
                  method: "POST",
                  headers: {
                    "Content-Type": "application/json",
                    [T3_QUIC_SERVER_PROFILE_HEADER]: "1",
                    [T3_QUIC_SERVER_PROFILE_TOKEN_HEADER]: TEST_SERVER_PROFILE_TOKEN,
                    [headerName]: headerValue,
                  },
                  body: JSON.stringify(
                    makeSampleSideProfile({
                      transferId: "valid-transfer-id-03",
                      role: "server_quic",
                    }),
                  ),
                }),
              ),
            );
            expect(forwardedRes.status).toBe(403);
          }

          // Reject oversized payload (> 2 MiB).
          const oversizedBody = "x".repeat(ANDROID_UPDATE_PROFILE_MAX_BODY_BYTES + 128);
          const oversizedRes = yield* Effect.promise(() =>
            handler(
              new Request("http://127.0.0.1/api/mobile/android/update-profile", {
                method: "POST",
                headers: { "Content-Type": "application/json" },
                body: oversizedBody,
              }),
            ),
          );
          expect(oversizedRes.status).toBe(413);

          // Reject unauthenticated remote GET to profiles list.
          const remoteGetRes = yield* Effect.promise(() =>
            handler(
              new Request("https://remote.example.ts.net/api/mobile/android/update-profiles"),
            ),
          );
          expect(remoteGetRes.status).toBe(401);

          // Verify 50-file rolling retention pruning.
          const totalToWrite = ANDROID_UPDATE_PROFILE_RETENTION_LIMIT + 5;
          for (let i = 0; i < totalToWrite; i += 1) {
            const tid = `retention-profile-${String(i).padStart(4, "0")}`;
            const res = yield* Effect.promise(() =>
              handler(
                new Request("http://127.0.0.1/api/mobile/android/update-profile/server", {
                  method: "POST",
                  headers: {
                    "Content-Type": "application/json",
                    [T3_QUIC_SERVER_PROFILE_HEADER]: "1",
                    [T3_QUIC_SERVER_PROFILE_TOKEN_HEADER]: TEST_SERVER_PROFILE_TOKEN,
                  },
                  body: JSON.stringify(
                    makeSampleSideProfile({
                      transferId: tid,
                      role: "server_quic",
                      startedAtMs: 1_700_000_000_000 + i * 1_000,
                      finishedAtMs: 1_700_000_000_500 + i * 1_000,
                    }),
                  ),
                }),
              ),
            );
            expect(res.status).toBe(200);
          }

          const profilesDir = path.join(tempDir, "userdata", "android", "profiles");
          const diskEntries = yield* fs.readDirectory(profilesDir);
          const jsonEntries = diskEntries.filter((name) => name.endsWith(".json"));
          expect(jsonEntries.length).toBe(ANDROID_UPDATE_PROFILE_RETENTION_LIMIT);

          const listRes = yield* Effect.promise(() =>
            handler(new Request("http://127.0.0.1/api/mobile/android/update-profiles")),
          );
          expect(listRes.status).toBe(200);
          const listBody = (yield* Effect.promise(() => listRes.json())) as {
            readonly profiles: ReadonlyArray<AndroidUpdateCorrelatedSummary>;
          };
          expect(listBody.profiles.length).toBe(ANDROID_UPDATE_PROFILE_RETENTION_LIMIT);
          expect(listBody.profiles[0]?.transferId).toBe(
            `retention-profile-${String(totalToWrite - 1).padStart(4, "0")}`,
          );
        } finally {
          yield* Effect.promise(dispose);
        }
      }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect("fails closed on server profile upload when no expected token is configured", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-apk-notok-" });
      const { handler, dispose } = HttpRouter.toWebHandler(
        AndroidApkUpdateRoute.layer.pipe(
          Layer.provideMerge(
            Layer.mergeAll(
              NodeServices.layer,
              Layer.succeed(HostProcess.Environment, {}),
              ServerConfig.layerTest(process.cwd(), tempDir).pipe(
                Layer.provide(NodeServices.layer),
              ),
            ),
          ),
        ),
      );
      try {
        const res = yield* Effect.promise(() =>
          handler(
            new Request("http://127.0.0.1/api/mobile/android/update-profile/server", {
              method: "POST",
              headers: {
                "Content-Type": "application/json",
                [T3_QUIC_SERVER_PROFILE_HEADER]: "1",
                [T3_QUIC_SERVER_PROFILE_TOKEN_HEADER]: TEST_SERVER_PROFILE_TOKEN,
              },
              body: JSON.stringify(
                makeSampleSideProfile({
                  transferId: "fail-closed-no-token-01",
                  role: "server_quic",
                }),
              ),
            }),
          ),
        );
        expect(res.status).toBe(403);
      } finally {
        yield* Effect.promise(dispose);
      }
    }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "requires EnvironmentAuth and AuthOrchestrationReadScope on loopback profile reads when auth is provided",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const tempDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-apk-auth-" });
        const transferId = "auth-loopback-read-01";

        const fakeAuth = Layer.succeed(EnvironmentAuth.EnvironmentAuth, {
          authenticateHttpRequest: (request: {
            readonly headers: Record<string, string | undefined>;
          }) => {
            const authHeader = request.headers.authorization;
            if (authHeader === "Bearer read-token") {
              return Effect.succeed({ scopes: [AuthOrchestrationReadScope] });
            }
            if (authHeader === "Bearer limited-token") {
              return Effect.succeed({ scopes: [] });
            }
            return Effect.fail({ _tag: "Unauthorized" } as const);
          },
        } as unknown as EnvironmentAuth.EnvironmentAuth["Service"]);

        const { handler, dispose } = HttpRouter.toWebHandler(
          AndroidApkUpdateRoute.layer.pipe(
            Layer.provideMerge(
              Layer.mergeAll(
                NodeServices.layer,
                fakeAuth,
                Layer.succeed(HostProcess.Environment, {
                  [QuicBridgeServer.QUIC_SERVER_PROFILE_TOKEN_ENV]: TEST_SERVER_PROFILE_TOKEN,
                }),
                ServerConfig.layerTest(process.cwd(), tempDir).pipe(
                  Layer.provide(NodeServices.layer),
                ),
              ),
            ),
          ),
        );
        try {
          const uploadRes = yield* Effect.promise(() =>
            handler(
              new Request("http://127.0.0.1/api/mobile/android/update-profile/server", {
                method: "POST",
                headers: {
                  "Content-Type": "application/json",
                  [T3_QUIC_SERVER_PROFILE_HEADER]: "1",
                  [T3_QUIC_SERVER_PROFILE_TOKEN_HEADER]: TEST_SERVER_PROFILE_TOKEN,
                },
                body: JSON.stringify(
                  makeSampleSideProfile({
                    transferId,
                    role: "server_quic",
                  }),
                ),
              }),
            ),
          );
          expect(uploadRes.status).toBe(200);

          // Unauthenticated loopback reads must be rejected with 401 (closes raw TCP / t3-quic/1 bypass).
          const unauthList = yield* Effect.promise(() =>
            handler(new Request("http://127.0.0.1/api/mobile/android/update-profiles")),
          );
          expect(unauthList.status).toBe(401);

          const unauthDetail = yield* Effect.promise(() =>
            handler(
              new Request(`http://127.0.0.1/api/mobile/android/update-profiles/${transferId}`),
            ),
          );
          expect(unauthDetail.status).toBe(401);

          // Authenticated session without AuthOrchestrationReadScope gets 403.
          const forbiddenList = yield* Effect.promise(() =>
            handler(
              new Request("http://127.0.0.1/api/mobile/android/update-profiles", {
                headers: { authorization: "Bearer limited-token" },
              }),
            ),
          );
          expect(forbiddenList.status).toBe(403);

          const forbiddenDetail = yield* Effect.promise(() =>
            handler(
              new Request(`http://127.0.0.1/api/mobile/android/update-profiles/${transferId}`, {
                headers: { authorization: "Bearer limited-token" },
              }),
            ),
          );
          expect(forbiddenDetail.status).toBe(403);

          // Authenticated session with AuthOrchestrationReadScope gets 200.
          const okList = yield* Effect.promise(() =>
            handler(
              new Request("http://127.0.0.1/api/mobile/android/update-profiles", {
                headers: { authorization: "Bearer read-token" },
              }),
            ),
          );
          expect(okList.status).toBe(200);

          const okDetail = yield* Effect.promise(() =>
            handler(
              new Request(`http://127.0.0.1/api/mobile/android/update-profiles/${transferId}`, {
                headers: { authorization: "Bearer read-token" },
              }),
            ),
          );
          expect(okDetail.status).toBe(200);
        } finally {
          yield* Effect.promise(dispose);
        }
      }).pipe(Effect.provide(NodeServices.layer)),
  );
});
