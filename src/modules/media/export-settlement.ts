import type { Pool, PoolClient } from "pg";

export type ProcessingMode = "hosted" | "export";
export type ExportState = "pending" | "available" | "expired";

export interface ExportLifecyclePublic {
  state: ExportState;
  settled_at: string | null;
  expires_at: string | null;
  expired_at: string | null;
  original_deleted_at: string | null;
  outputs_deleted_at: string | null;
}

export interface BrowserExportLifecyclePublic {
  state: ExportState;
  settled_at: string | null;
  expires_at: string | null;
  expired_at: string | null;
}

export function normalizeProcessingMode(value: unknown): ProcessingMode {
  return value === "export" ? "export" : "hosted";
}

/**
 * Generates a LATERAL join computing authoritative export settlement and expiration
 * directly from committed PostgreSQL rows and clock_timestamp(), ensuring reads gate
 * expired downloads even if settlement reconciliation or the cleanup sweeper is offline.
 */
export function exportClockLateralJoin(assetAlias: string, joinAlias = "export_clock"): string {
  return `LEFT JOIN LATERAL (
    SELECT
      settled.effective_settled_at,
      settled.effective_settled_at + INTERVAL '24 hours' AS effective_expires_at,
      (${assetAlias}.processing_mode = 'export' AND (
        ${assetAlias}.export_expired_at IS NOT NULL
        OR (
          settled.effective_settled_at IS NOT NULL
          AND settled.effective_settled_at + INTERVAL '24 hours' <= clock_timestamp()
        )
      )) AS export_is_expired
    FROM (
      SELECT COALESCE(
        ${assetAlias}.export_settled_at,
        CASE
          WHEN ${assetAlias}.processing_mode = 'export'
            AND ${assetAlias}.status = 'ready'
            AND EXISTS (
              SELECT 1 FROM processing_jobs jm
              WHERE jm.media_asset_id = ${assetAlias}.id
                AND jm.project_id = ${assetAlias}.project_id
                AND jm.operation = 'extract_metadata'
            )
            AND EXISTS (
              SELECT 1 FROM processing_jobs jt
              WHERE jt.media_asset_id = ${assetAlias}.id
                AND jt.project_id = ${assetAlias}.project_id
                AND jt.operation = 'generate_thumbnail'
            )
            AND NOT EXISTS (
              SELECT 1 FROM processing_jobs jo
              WHERE jo.media_asset_id = ${assetAlias}.id
                AND jo.project_id = ${assetAlias}.project_id
                AND jo.status IN ('queued', 'processing')
            )
          THEN (
            SELECT MAX(COALESCE(j.completed_at, j.started_at, j.created_at))
            FROM processing_jobs j
            WHERE j.media_asset_id = ${assetAlias}.id
              AND j.project_id = ${assetAlias}.project_id
          )
          ELSE NULL
        END
      ) AS effective_settled_at
    ) AS settled
  ) AS ${joinAlias} ON true`;
}

export function buildExportLifecyclePublic(row: {
  processing_mode?: string | null | undefined;
  effective_settled_at?: Date | string | null | undefined;
  effective_expires_at?: Date | string | null | undefined;
  export_expired_at?: Date | string | null | undefined;
  export_original_deleted_at?: Date | string | null | undefined;
  export_outputs_deleted_at?: Date | string | null | undefined;
  export_is_expired?: boolean | null | undefined;
}): ExportLifecyclePublic | undefined {
  if (row.processing_mode !== "export") return undefined;
  const toIso = (value: Date | string | null | undefined): string | null => {
    if (!value) return null;
    return value instanceof Date ? value.toISOString() : new Date(value).toISOString();
  };
  const settledAt = toIso(row.effective_settled_at);
  const expiresAt = toIso(row.effective_expires_at);
  const expiredAt = toIso(row.export_expired_at);
  const isExpired = row.export_is_expired === true;
  const state: ExportState = isExpired
    ? "expired"
    : settledAt !== null
      ? "available"
      : "pending";
  return {
    state,
    settled_at: settledAt,
    expires_at: expiresAt,
    expired_at: expiredAt,
    original_deleted_at: toIso(row.export_original_deleted_at),
    outputs_deleted_at: toIso(row.export_outputs_deleted_at),
  };
}

/**
 * Settles an export-mode asset once upload is ready, initial jobs exist,
 * and no queued or processing jobs remain. Caller must already hold the
 * media_assets FOR UPDATE lock for (assetId, projectId).
 */
export async function settleExportAssetIfTerminal(
  client: Pick<PoolClient, "query">,
  assetId: string,
  projectId: string,
): Promise<boolean> {
  const result = await client.query(
    `UPDATE media_assets AS a
     SET export_settled_at = terminal.settled_at,
         export_expires_at = terminal.settled_at + INTERVAL '24 hours',
         updated_at = clock_timestamp()
     FROM (
       SELECT
         a_inner.id,
         (
           SELECT MAX(COALESCE(j.completed_at, j.started_at, j.created_at))
           FROM processing_jobs j
           WHERE j.media_asset_id = a_inner.id
             AND j.project_id = a_inner.project_id
         ) AS settled_at
       FROM media_assets a_inner
       WHERE a_inner.id = $1
         AND a_inner.project_id = $2
         AND a_inner.processing_mode = 'export'
         AND a_inner.status = 'ready'
         AND a_inner.export_settled_at IS NULL
         AND EXISTS (
           SELECT 1 FROM processing_jobs jm
           WHERE jm.media_asset_id = a_inner.id
             AND jm.project_id = a_inner.project_id
             AND jm.operation = 'extract_metadata'
         )
         AND EXISTS (
           SELECT 1 FROM processing_jobs jt
           WHERE jt.media_asset_id = a_inner.id
             AND jt.project_id = a_inner.project_id
             AND jt.operation = 'generate_thumbnail'
         )
         AND NOT EXISTS (
           SELECT 1 FROM processing_jobs jo
           WHERE jo.media_asset_id = a_inner.id
             AND jo.project_id = a_inner.project_id
             AND jo.status IN ('queued', 'processing')
         )
     ) AS terminal
     WHERE a.id = terminal.id
       AND terminal.settled_at IS NOT NULL;`,
    [assetId, projectId],
  );
  return (result.rowCount ?? 0) > 0;
}

/**
 * Acquires the asset row lock in a short transaction and settles the export deadline
 * if all jobs have reached a terminal state. Used after standalone job failure or reaping.
 */
export async function settleExportAssetIfTerminalWithPool(
  db: Pick<Pool, "query" | "connect">,
  assetId: string,
  projectId: string,
): Promise<boolean> {
  if (typeof db.connect !== "function") return false;
  const check = await db.query<{ processing_mode?: string | null }>(
    `SELECT processing_mode FROM media_assets WHERE id = $1 AND project_id = $2;`,
    [assetId, projectId],
  );
  if (check.rows[0]?.processing_mode !== "export") {
    return false;
  }

  let client: PoolClient | undefined;
  let txOpen = false;
  try {
    client = await db.connect();
    await client.query("BEGIN");
    txOpen = true;
    await client.query("SET LOCAL statement_timeout = '5s'");
    await client.query(
      `SELECT id FROM media_assets WHERE id = $1 AND project_id = $2 FOR UPDATE;`,
      [assetId, projectId],
    );
    const settled = await settleExportAssetIfTerminal(client, assetId, projectId);
    await client.query("COMMIT");
    txOpen = false;
    return settled;
  } catch {
    if (client && txOpen) {
      await client.query("ROLLBACK").catch(() => {});
      txOpen = false;
    }
    return false;
  } finally {
    client?.release(txOpen);
  }
}
