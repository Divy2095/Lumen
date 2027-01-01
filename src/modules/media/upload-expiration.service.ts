import { randomUUID } from "node:crypto";
import type { Client } from "pg";
import { ProvisioningError, validateId } from "../auth/provisioning.service.js";

export interface UploadClaimSelection {
  asset_id: string;
  claim_id: string;
}

export interface UploadExpirationSelection {
  projectId: string;
  claims: UploadClaimSelection[];
}

export function parseUploadExpirationSelection(
  rawProjectId: string,
  pairs: string[],
): UploadExpirationSelection {
  const projectId = validateId(rawProjectId);
  if (pairs.length < 1 || pairs.length > 20) {
    throw new ProvisioningError("INVALID_UPLOAD_EXPIRATION_BATCH");
  }
  const assetIds = new Set<string>();
  const claims = pairs.map((pair) => {
    const [asset, claim, ...extra] = pair.split(":");
    if (!asset || !claim || extra.length) {
      throw new ProvisioningError("INVALID_UPLOAD_CLAIM_PAIR");
    }
    const asset_id = validateId(asset);
    const claim_id = validateId(claim);
    if (assetIds.has(asset_id)) {
      throw new ProvisioningError("DUPLICATE_UPLOAD_ASSET");
    }
    assetIds.add(asset_id);
    return { asset_id, claim_id };
  });
  return { projectId, claims };
}

export interface UploadExpirationSession {
  db: Pick<Client, "query">;
  verifyTarget(): Promise<void>;
  close(): Promise<void>;
}

type Eligibility = "eligible" | "not_found" | "unclaimed" | "stale_claim"
  | "not_expired" | "already_terminal" | "metadata_unusable";

export interface UploadExpirationResult extends UploadClaimSelection {
  outcome: Eligibility | "expired" | "busy_or_changed" | "not_committed"
    | "outcome_unknown" | "not_attempted";
  operation_id?: string;
}

const usableMetadata = "(metadata IS NULL OR jsonb_typeof(metadata) = 'object')";

const eligibilitySql = `
  SELECT CASE
    WHEN status <> 'uploading' THEN 'already_terminal'
    WHEN upload_claim_id IS NULL OR upload_claim_deadline_at IS NULL THEN 'unclaimed'
    WHEN upload_claim_id <> $3::uuid THEN 'stale_claim'
    WHEN upload_claim_deadline_at > clock_timestamp() THEN 'not_expired'
    WHEN NOT ${usableMetadata} THEN 'metadata_unusable'
    ELSE 'eligible'
  END AS outcome
  FROM media_assets WHERE project_id = $1 AND id = $2`;

const expirationSql = `
  WITH cutoff AS MATERIALIZED (SELECT clock_timestamp() AS expiration_time),
  updated AS (
    UPDATE media_assets AS asset
    SET status = 'failed', updated_at = cutoff.expiration_time,
        metadata = jsonb_set(
          COALESCE(asset.metadata, '{}'::jsonb), '{lumen_upload_expiration}',
          jsonb_build_object(
            'operation_id', $4::uuid, 'claim_id', $3::uuid,
            'expired_at', to_char(cutoff.expiration_time AT TIME ZONE 'UTC',
                                 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'),
            'reason', 'upload_claim_expired'
          )
        )
    FROM cutoff
    WHERE asset.project_id = $1 AND asset.id = $2 AND asset.status = 'uploading'
      AND asset.upload_claim_id IS NOT NULL AND asset.upload_claim_id = $3::uuid
      AND asset.upload_claim_deadline_at IS NOT NULL
      AND asset.upload_claim_deadline_at <= cutoff.expiration_time
      AND ${usableMetadata}
    RETURNING asset.id, asset.project_id,
              asset.metadata #>> '{lumen_upload_expiration,expired_at}' AS expired_at
  ),
  released AS (
    UPDATE processing_capacity_reservations r
    SET released_at = GREATEST(r.acquired_at, cutoff.expiration_time),
        release_reason = 'upload_expired',
        updated_at = cutoff.expiration_time
    FROM updated u, cutoff
    WHERE r.media_asset_id = u.id
      AND r.project_id = u.project_id
      AND r.released_at IS NULL
    RETURNING r.media_asset_id
  )
  SELECT expired_at FROM updated`;

async function eligibility(
  db: UploadExpirationSession["db"],
  values: string[],
): Promise<Eligibility> {
  const { rows } = await db.query<{ outcome: Eligibility }>(eligibilitySql, values);
  return rows[0]?.outcome ?? "not_found";
}

export class UploadExpirationService {
  constructor(private readonly connect: () => Promise<UploadExpirationSession>) {}

  async preview({ projectId, claims }: UploadExpirationSelection): Promise<UploadExpirationResult[]> {
    const session = await this.connect();
    try {
      await session.verifyTarget();
      const results: UploadExpirationResult[] = [];
      for (const claim of claims) {
        results.push({ ...claim, outcome: await eligibility(session.db, [projectId, claim.asset_id, claim.claim_id]) });
      }
      return results;
    } finally {
      await session.close();
    }
  }

  async expire({ projectId, claims }: UploadExpirationSelection): Promise<UploadExpirationResult[]> {
    const results: UploadExpirationResult[] = [];
    let halted = false;
    for (const claim of claims) {
      if (halted) {
        results.push({ ...claim, outcome: "not_attempted" });
        continue;
      }
      const operationId = randomUUID();
      const values = [projectId, claim.asset_id, claim.claim_id];
      const attempt = await this.expireOne(values, operationId);
      halted = attempt.halt;
      results.push({
        ...claim,
        outcome: attempt.outcome,
        ...(attempt.outcome === "outcome_unknown" ? { operation_id: operationId } : {}),
      });
    }
    return results;
  }

  private async expireOne(values: string[], operationId: string): Promise<{
    outcome: UploadExpirationResult["outcome"];
    halt: boolean;
  }> {
    let session: UploadExpirationSession | undefined;
    let outcome: UploadExpirationResult["outcome"] = "not_committed";
    let pendingReceiptTime: string | undefined;
    let halt = false;
    try {
      session = await this.connect();
      await session.verifyTarget();
      const { db } = session;
      await db.query("BEGIN ISOLATION LEVEL READ COMMITTED");
      await db.query("SET LOCAL statement_timeout = '5s'");
      await db.query("SET LOCAL lock_timeout = '1s'");
      const locked = await db.query(
        "SELECT id FROM media_assets WHERE project_id = $1 AND id = $2 FOR UPDATE SKIP LOCKED",
        values.slice(0, 2),
      );
      // Separate statement so PostgreSQL evaluates the deadline after lock acquisition.
      const current = await eligibility(db, values);
      if (!locked.rows.length || current !== "eligible") {
        await db.query("ROLLBACK");
        outcome = current === "eligible" ? "busy_or_changed" : current;
      } else {
        const updated = await db.query<{ expired_at: string }>(
          expirationSql, [...values, operationId],
        );
        const expiredAt = updated.rows[0]?.expired_at;
        if (!expiredAt) throw new Error("Expiration update did not return a receipt");
        pendingReceiptTime = expiredAt;
        const { command } = await db.query("COMMIT");
        if (command === "COMMIT") outcome = "expired";
        else if (command === "ROLLBACK") halt = true;
        else throw new Error("Unrecognized transaction acknowledgement");
        pendingReceiptTime = undefined;
      }
    } catch {
      halt = true;
    } finally {
      // Dropping the session also rolls back any open pre-COMMIT transaction.
      if (session) {
        try {
          await session.close();
        } catch {
          halt = true;
        }
      }
    }
    if (pendingReceiptTime) {
      outcome = await this.verifyReceipt(values, operationId, pendingReceiptTime)
        ? "expired"
        : "outcome_unknown";
    }
    return { outcome, halt };
  }

  private async verifyReceipt(values: string[], operationId: string, expiredAt: string): Promise<boolean> {
    let session: UploadExpirationSession | undefined;
    try {
      session = await this.connect();
      await session.verifyTarget();
      const { db } = session;
      await db.query("BEGIN ISOLATION LEVEL READ COMMITTED");
      await db.query("SET LOCAL statement_timeout = '5s'");
      await db.query("SET LOCAL lock_timeout = '1s'");
      const { rows } = await db.query<{ matches: boolean }>(
        `SELECT COALESCE(status = 'failed' AND upload_claim_id = $3::uuid
           AND metadata->'lumen_upload_expiration' = jsonb_build_object(
             'operation_id', $4::uuid, 'claim_id', $3::uuid, 'expired_at', $5::text,
             'reason', 'upload_claim_expired'
           ), false) AS matches
         FROM media_assets WHERE project_id = $1 AND id = $2 FOR UPDATE NOWAIT`,
        [...values, operationId, expiredAt],
      );
      return rows[0]?.matches === true;
    } catch {
      return false;
    } finally {
      // This transaction performs a locking read only. Closing releases the lock.
      await session?.close().catch(() => {});
    }
  }
}
