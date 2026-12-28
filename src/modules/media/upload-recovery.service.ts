import type { Client } from "pg";
import { ProvisioningError, validateId } from "../auth/provisioning.service.js";

const DEFAULT_LIMIT = 50;
const MAX_LIMIT = 200;
const UTC_MICROSECONDS = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}Z$/;

interface Cursor {
  asOf: string;
  deadline: string;
  assetId: string;
}

export interface ExpiredUploadSelection {
  projectId: string;
  limit: number;
  cursor?: Cursor;
}

function isTimestamp(value: unknown): value is string {
  if (typeof value !== "string" || !UTC_MICROSECONDS.test(value) || value.startsWith("0000"))
    return false;
  // Date validates the calendar only. Keep the original microsecond string for SQL.
  const milliseconds = value.slice(0, 23) + "Z";
  const date = new Date(milliseconds);
  return Number.isFinite(date.getTime()) && date.toISOString() === milliseconds;
}

function parseCursor(encoded: string, projectId: string): Cursor {
  try {
    if (encoded.length > 256 || !/^[A-Za-z0-9_-]+$/.test(encoded)) throw new Error();
    const decoded = Buffer.from(encoded, "base64url");
    if (decoded.toString("base64url") !== encoded) throw new Error();
    const fields: unknown = JSON.parse(decoded.toString("utf8"));
    if (!Array.isArray(fields) || fields.length !== 5) throw new Error();
    const [version, project, asOf, deadline, assetId] = fields;
    if (version !== 1 || project !== projectId || !isTimestamp(asOf) ||
        !isTimestamp(deadline) || deadline > asOf) throw new Error();
    return { asOf, deadline, assetId: validateId(assetId) };
  } catch {
    throw new ProvisioningError("INVALID_UPLOAD_REPORT_CURSOR");
  }
}

export function parseExpiredUploadSelection(
  rawProjectId: string,
  rawLimit?: string,
  rawCursor?: string,
): ExpiredUploadSelection {
  const projectId = validateId(rawProjectId);
  const limit = rawLimit === undefined ? DEFAULT_LIMIT : Number(rawLimit);
  if ((rawLimit !== undefined && !/^\d{1,3}$/.test(rawLimit)) || limit < 1 || limit > MAX_LIMIT)
    throw new ProvisioningError("INVALID_UPLOAD_REPORT_LIMIT");
  return {
    projectId,
    limit,
    ...(rawCursor !== undefined ? { cursor: parseCursor(rawCursor, projectId) } : {}),
  };
}

interface ClaimRow {
  asset_id: string;
  claim_id: string;
  deadline_at: string;
}

export class UploadRecoveryService {
  constructor(private readonly db: Pick<Client, "query">) {}

  async listExpired({ projectId, limit, cursor }: ExpiredUploadSelection) {
    const { rows } = await this.db.query<{ as_of: string } & (
      ClaimRow | { asset_id: null; claim_id: null; deadline_at: null }
    )>(
      `WITH cutoff AS MATERIALIZED (
         SELECT LEAST(clock_timestamp(), COALESCE($2::timestamptz, 'infinity'::timestamptz)) AS as_of
       )
       SELECT to_char(cutoff.as_of AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS as_of,
              candidate.id AS asset_id, candidate.upload_claim_id AS claim_id,
              to_char(candidate.upload_claim_deadline_at AT TIME ZONE 'UTC',
                      'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS deadline_at
       FROM cutoff
       LEFT JOIN LATERAL (
         SELECT id, upload_claim_id, upload_claim_deadline_at
         FROM media_assets
         WHERE project_id = $1 AND status = 'uploading'
           AND upload_claim_id IS NOT NULL AND upload_claim_deadline_at IS NOT NULL
           AND upload_claim_deadline_at <= cutoff.as_of
           AND ($3::timestamptz IS NULL OR (upload_claim_deadline_at, id) > ($3::timestamptz, $4::uuid))
         ORDER BY upload_claim_deadline_at, id
         LIMIT $5
       ) AS candidate ON true
       ORDER BY candidate.upload_claim_deadline_at, candidate.id`,
      [projectId, cursor?.asOf ?? null, cursor?.deadline ?? null, cursor?.assetId ?? null, limit + 1],
    );
    const asOf = rows[0]!.as_of;
    const claims = rows.slice(0, limit).flatMap(({ asset_id, claim_id, deadline_at }) =>
      asset_id === null ? [] : [{ asset_id, claim_id, deadline_at }],
    );
    const last = claims.at(-1);
    return {
      as_of: asOf,
      claims,
      ...(last && rows.length > limit ? {
        next_cursor: Buffer.from(JSON.stringify([
          1, projectId, asOf, last.deadline_at, last.asset_id,
        ])).toString("base64url"),
      } : {}),
    };
  }
}
