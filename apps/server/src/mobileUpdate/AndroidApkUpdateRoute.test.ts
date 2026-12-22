// oxlint-disable-next-line effecttsgo/node-builtin-import -- Test computes expected SHA-256 of fixture bytes.
import * as NodeCrypto from "node:crypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as HttpRouter from "effect/http/HttpRouter";
import { describe, expect, it } from "@effect/vitest";

import * as ServerConfig from "../config.ts";
import * as AndroidApkUpdateRoute from "./AndroidApkUpdateRoute.ts";

describe("AndroidApkUpdateRoute", () => {
  it.effect("returns 404 when no APK is published", () =>
    Effect.gen(function* () {
      const { handler, dispose } = HttpRouter.toWebHandler(
        Layer.mergeAll(
          AndroidApkUpdateRoute.layer,
          NodeServices.layer,
          Layer.succeed(HostProcess.Environment, {}),
          ServerConfig.layerTest(process.cwd(), { prefix: "t3-apk-none-" }).pipe(
            Layer.provide(NodeServices.layer),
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
        Layer.mergeAll(
          AndroidApkUpdateRoute.layer,
          NodeServices.layer,
          Layer.succeed(HostProcess.Environment, {}),
          ServerConfig.layerTest(process.cwd(), tempDir).pipe(Layer.provide(NodeServices.layer)),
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
});
