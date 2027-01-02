import * as Context from "effect/Context";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import * as SqlSchema from "effect/sql/SqlSchema";

import { AuthClientMetadata } from "@t3tools/contracts/auth";
import { T3WorkspaceProfileId } from "@t3tools/contracts/workspaceProfileId";

import { type AuthPairingLinkRepositoryError, PersistenceSqlError } from "./Errors.ts";

export const AuthConnectDeviceRecord = Schema.Struct({
  proofKeyThumbprint: Schema.String,
  client: Schema.NullOr(Schema.fromJsonString(AuthClientMetadata)),
  approvedAt: Schema.DateTimeUtcFromString,
  workspaceProfileId: Schema.NullOr(T3WorkspaceProfileId),
});
export type AuthConnectDeviceRecord = typeof AuthConnectDeviceRecord.Type;

const TrustInput = Schema.Struct({
  proofKeyThumbprint: Schema.String,
  client: Schema.NullOr(Schema.fromJsonString(AuthClientMetadata)),
  approvedAt: Schema.DateTimeUtcFromString,
});

const TrustFromActiveConnectRequestInput = Schema.Struct({
  pairingLinkId: Schema.String,
  approvedAt: Schema.DateTimeUtcFromString,
});

const ThumbprintInput = Schema.Struct({ proofKeyThumbprint: Schema.String });

const RemoveAllExceptInput = Schema.Struct({
  keepProofKeyThumbprint: Schema.NullOr(Schema.String),
});

const SetConnectDeviceWorkspaceInput = Schema.Struct({
  proofKeyThumbprint: Schema.String,
  workspaceProfileId: Schema.NullOr(T3WorkspaceProfileId),
});

const ClearConnectDeviceWorkspaceInput = Schema.Struct({
  workspaceProfileId: T3WorkspaceProfileId,
});

/** T3 Connect device keys this environment lets in without asking. A key leaves when revoked. */
export class AuthConnectDeviceRepository extends Context.Service<
  AuthConnectDeviceRepository,
  {
    /** Adds the key, or refreshes how an already trusted key describes itself. */
    readonly trust: (
      input: typeof TrustInput.Type,
    ) => Effect.Effect<void, AuthPairingLinkRepositoryError>;
    /** Atomically trusts the device key only if its approval-waiting pairing link is still active. */
    readonly trustFromActiveConnectRequest: (
      input: typeof TrustFromActiveConnectRequestInput.Type,
    ) => Effect.Effect<boolean, AuthPairingLinkRepositoryError>;
    readonly isTrusted: (
      proofKeyThumbprint: string,
    ) => Effect.Effect<boolean, AuthPairingLinkRepositoryError>;
    readonly list: () => Effect.Effect<
      ReadonlyArray<AuthConnectDeviceRecord>,
      AuthPairingLinkRepositoryError
    >;
    readonly remove: (
      proofKeyThumbprint: string,
    ) => Effect.Effect<boolean, AuthPairingLinkRepositoryError>;
    readonly removeAllExcept: (
      keepProofKeyThumbprint: string | null,
    ) => Effect.Effect<number, AuthPairingLinkRepositoryError>;
    readonly getWorkspaceProfileId: (
      proofKeyThumbprint: string,
    ) => Effect.Effect<T3WorkspaceProfileId | null, AuthPairingLinkRepositoryError>;
    readonly setWorkspaceProfileId: (
      input: typeof SetConnectDeviceWorkspaceInput.Type,
    ) => Effect.Effect<boolean, AuthPairingLinkRepositoryError>;
    readonly clearWorkspaceProfileId: (
      workspaceProfileId: T3WorkspaceProfileId,
    ) => Effect.Effect<number, AuthPairingLinkRepositoryError>;
  }
>()("t3/persistence/AuthConnectDevices/AuthConnectDeviceRepository") {}

const sqlError = (operation: string) => (cause: unknown) =>
  new PersistenceSqlError({ operation, cause });

/** @public */
export const make = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;

  const trustRow = SqlSchema.void({
    Request: TrustInput,
    execute: ({ proofKeyThumbprint, client, approvedAt }) =>
      sql`
        INSERT INTO auth_connect_devices (proof_key_thumbprint, client_json, approved_at)
        VALUES (${proofKeyThumbprint}, ${client}, ${approvedAt})
        ON CONFLICT (proof_key_thumbprint) DO UPDATE
          SET client_json = COALESCE(excluded.client_json, auth_connect_devices.client_json)
      `,
  });

  const trustFromActiveConnectRequestRows = SqlSchema.findAll({
    Request: TrustFromActiveConnectRequestInput,
    Result: Schema.Struct({ proofKeyThumbprint: Schema.String }),
    execute: ({ pairingLinkId, approvedAt }) =>
      sql`
        INSERT INTO auth_connect_devices (proof_key_thumbprint, client_json, approved_at)
        SELECT proof_key_thumbprint, requested_client_json, ${approvedAt}
        FROM auth_pairing_links
        WHERE id = ${pairingLinkId}
          AND requires_connect_approval = 1
          AND proof_key_thumbprint IS NOT NULL
          AND revoked_at IS NULL
          AND consumed_at IS NULL
          AND expires_at > ${approvedAt}
        ON CONFLICT (proof_key_thumbprint) DO UPDATE
          SET client_json = COALESCE(excluded.client_json, auth_connect_devices.client_json)
        RETURNING proof_key_thumbprint AS "proofKeyThumbprint"
      `,
  });

  const isTrustedRow = SqlSchema.findAll({
    Request: ThumbprintInput,
    Result: Schema.Struct({ proofKeyThumbprint: Schema.String }),
    execute: ({ proofKeyThumbprint }) =>
      sql`
        SELECT proof_key_thumbprint AS "proofKeyThumbprint"
        FROM auth_connect_devices
        WHERE proof_key_thumbprint = ${proofKeyThumbprint}
      `,
  });

  const listRows = SqlSchema.findAll({
    Request: Schema.Void,
    Result: AuthConnectDeviceRecord,
    execute: () =>
      sql`
        SELECT
          proof_key_thumbprint AS "proofKeyThumbprint",
          client_json AS "client",
          approved_at AS "approvedAt",
          workspace_profile_id AS "workspaceProfileId"
        FROM auth_connect_devices
        ORDER BY approved_at DESC, proof_key_thumbprint
      `,
  });

  const getWorkspaceProfileIdRows = SqlSchema.findAll({
    Request: ThumbprintInput,
    Result: Schema.Struct({ workspaceProfileId: Schema.NullOr(T3WorkspaceProfileId) }),
    execute: ({ proofKeyThumbprint }) =>
      sql`
        SELECT workspace_profile_id AS "workspaceProfileId"
        FROM auth_connect_devices
        WHERE proof_key_thumbprint = ${proofKeyThumbprint}
        LIMIT 1
      `,
  });

  const setWorkspaceProfileIdRows = SqlSchema.findAll({
    Request: SetConnectDeviceWorkspaceInput,
    Result: Schema.Struct({ proofKeyThumbprint: Schema.String }),
    execute: ({ proofKeyThumbprint, workspaceProfileId }) =>
      sql`
        UPDATE auth_connect_devices
        SET workspace_profile_id = ${workspaceProfileId}
        WHERE proof_key_thumbprint = ${proofKeyThumbprint}
        RETURNING proof_key_thumbprint AS "proofKeyThumbprint"
      `,
  });

  const clearWorkspaceProfileIdRows = SqlSchema.findAll({
    Request: ClearConnectDeviceWorkspaceInput,
    Result: Schema.Struct({ proofKeyThumbprint: Schema.String }),
    execute: ({ workspaceProfileId }) =>
      sql`
        UPDATE auth_connect_devices
        SET workspace_profile_id = NULL
        WHERE workspace_profile_id = ${workspaceProfileId}
        RETURNING proof_key_thumbprint AS "proofKeyThumbprint"
      `,
  });

  const removeRows = SqlSchema.findAll({
    Request: ThumbprintInput,
    Result: Schema.Struct({ proofKeyThumbprint: Schema.String }),
    execute: ({ proofKeyThumbprint }) =>
      sql`
        DELETE FROM auth_connect_devices
        WHERE proof_key_thumbprint = ${proofKeyThumbprint}
        RETURNING proof_key_thumbprint AS "proofKeyThumbprint"
      `,
  });

  const removeAllExceptRows = SqlSchema.findAll({
    Request: RemoveAllExceptInput,
    Result: Schema.Struct({ proofKeyThumbprint: Schema.String }),
    execute: ({ keepProofKeyThumbprint }) =>
      sql`
        DELETE FROM auth_connect_devices
        WHERE proof_key_thumbprint IS NOT ${keepProofKeyThumbprint}
        RETURNING proof_key_thumbprint AS "proofKeyThumbprint"
      `,
  });

  const trust: AuthConnectDeviceRepository["Service"]["trust"] = (input) =>
    trustRow(input).pipe(Effect.mapError(sqlError("AuthConnectDeviceRepository.trust")));

  const trustFromActiveConnectRequest: AuthConnectDeviceRepository["Service"]["trustFromActiveConnectRequest"] =
    (input) =>
      trustFromActiveConnectRequestRows(input).pipe(
        Effect.map((rows) => rows.length > 0),
        Effect.mapError(sqlError("AuthConnectDeviceRepository.trustFromActiveConnectRequest")),
      );

  const isTrusted: AuthConnectDeviceRepository["Service"]["isTrusted"] = (proofKeyThumbprint) =>
    isTrustedRow({ proofKeyThumbprint }).pipe(
      NodeSqliteClient.readOnly,
      Effect.map((rows) => rows.length > 0),
      Effect.mapError(sqlError("AuthConnectDeviceRepository.isTrusted")),
    );

  const list: AuthConnectDeviceRepository["Service"]["list"] = () =>
    listRows(undefined).pipe(
      NodeSqliteClient.readOnly,
      Effect.mapError(sqlError("AuthConnectDeviceRepository.list")),
    );

  const remove: AuthConnectDeviceRepository["Service"]["remove"] = (proofKeyThumbprint) =>
    removeRows({ proofKeyThumbprint }).pipe(
      Effect.map((rows) => rows.length > 0),
      Effect.mapError(sqlError("AuthConnectDeviceRepository.remove")),
    );

  const removeAllExcept: AuthConnectDeviceRepository["Service"]["removeAllExcept"] = (
    keepProofKeyThumbprint,
  ) =>
    removeAllExceptRows({ keepProofKeyThumbprint }).pipe(
      Effect.map((rows) => rows.length),
      Effect.mapError(sqlError("AuthConnectDeviceRepository.removeAllExcept")),
    );

  const getWorkspaceProfileId: AuthConnectDeviceRepository["Service"]["getWorkspaceProfileId"] = (
    proofKeyThumbprint,
  ) =>
    getWorkspaceProfileIdRows({ proofKeyThumbprint }).pipe(
      NodeSqliteClient.readOnly,
      Effect.map((rows) => rows[0]?.workspaceProfileId ?? null),
      Effect.mapError(sqlError("AuthConnectDeviceRepository.getWorkspaceProfileId")),
    );

  const setWorkspaceProfileId: AuthConnectDeviceRepository["Service"]["setWorkspaceProfileId"] = (
    input,
  ) =>
    setWorkspaceProfileIdRows(input).pipe(
      Effect.map((rows) => rows.length > 0),
      Effect.mapError(sqlError("AuthConnectDeviceRepository.setWorkspaceProfileId")),
    );

  const clearWorkspaceProfileId: AuthConnectDeviceRepository["Service"]["clearWorkspaceProfileId"] =
    (workspaceProfileId) =>
      clearWorkspaceProfileIdRows({ workspaceProfileId }).pipe(
        Effect.map((rows) => rows.length),
        Effect.mapError(sqlError("AuthConnectDeviceRepository.clearWorkspaceProfileId")),
      );

  return {
    trust,
    trustFromActiveConnectRequest,
    isTrusted,
    list,
    remove,
    removeAllExcept,
    getWorkspaceProfileId,
    setWorkspaceProfileId,
    clearWorkspaceProfileId,
  } satisfies AuthConnectDeviceRepository["Service"];
});

export const layer = Layer.effect(AuthConnectDeviceRepository, make);
