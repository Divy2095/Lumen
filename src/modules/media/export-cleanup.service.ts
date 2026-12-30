import type { Pool, PoolClient } from "pg";
import type { ExportObjectDeleter } from "../../shared/storage/export-deletion.js";
import { isValidStorageDestinationId } from "../../shared/storage/original-upload.js";
import type { StorageRuntime } from "../../shared/storage/storage-runtime.js";
import { settleExportAssetIfTerminal } from "./export-settlement.js";

const DEFAULT_BATCH_SIZE = 50;
const MAX_BATCH_SIZE = 500;
const BASE_BACKOFF_MS = 60_000;
const MAX_BACKOFF_MS = 3_600_000;

export interface ExportCleanupPassResult {
  reconciled: number;
  originalsDeleted: number;
  originalsFailed: number;
  expiredMarked: number;
  outputsDeleted: number;
  outputsFailed: number;
  assetsCompleted: number;
}

export interface ExportCleanupOptions {
  batchSize?: number | undefined;
  signal?: AbortSignal | undefined;
}

interface OriginalCandidateRow {
  id: string;
  project_id: string;
  storage_key: string;
  storage_destination_id: string | null;
  upload_claim_id: string | null;
  export_cleanup_attempts: number;
}

interface OutputAssetCandidateRow {
  id: string;
  project_id: string;
  export_cleanup_attempts: number;
}

interface OutputRow {
  id: string;
  output_type: "thumbnail" | "rendition";
  logical_key: string;
  storage_key: string;
  storage_destination_id: string | null;
}

function clampBatchSize(value: number | undefined): number {
  if (value === undefined) return DEFAULT_BATCH_SIZE;
  if (!Number.isSafeInteger(value) || value < 1 || value > MAX_BATCH_SIZE) {
    throw new Error(
      `Export cleanup batchSize must be an integer between 1 and ${MAX_BATCH_SIZE}`,
    );
  }
  return value;
}

function computeBackoffMs(attempts: number): number {
  const exponent = Math.min(Math.max(0, attempts), 6);
  return Math.min(BASE_BACKOFF_MS * 2 ** exponent, MAX_BACKOFF_MS);
}

function sanitizeErrorLabel(reason: string, code?: string): string {
  const safeReason = reason.replace(/[^A-Za-z0-9_.-]/g, "_").slice(0, 64);
  if (!code) return safeReason;
  const safeCode = code.replace(/[^A-Za-z0-9_.-]/g, "_").slice(0, 64);
  return `${safeReason}:${safeCode}`;
}

export class ExportCleanupService {
  constructor(
    private readonly db: Pick<Pool, "query" | "connect">,
    private readonly storageRuntime: Pick<StorageRuntime, "resolveDestination">,
  ) {}

  private resolveDeleter(
    destinationId: string | null,
  ):
    | { ok: true; deleter: ExportObjectDeleter }
    | { ok: false; errorLabel: string } {
    // Refuse unresolved legacy rows (NULL destination) or invalid destination IDs.
    if (
      destinationId === null ||
      !isValidStorageDestinationId(destinationId)
    ) {
      return { ok: false, errorLabel: "unresolved_destination" };
    }
    try {
      const dest = this.storageRuntime.resolveDestination(destinationId);
      return { ok: true, deleter: dest.exportObjectDeleter };
    } catch {
      return { ok: false, errorLabel: "unconfigured_destination" };
    }
  }

  private async recordCleanupFailure(
    assetId: string,
    projectId: string,
    currentAttempts: number,
    errorLabel: string,
  ): Promise<void> {
    const backoffMs = computeBackoffMs(currentAttempts);
    await this.db.query(
      `UPDATE media_assets
       SET export_cleanup_attempts = export_cleanup_attempts + 1,
           export_cleanup_next_attempt_at = clock_timestamp() + ($3 * interval '1 millisecond'),
           export_cleanup_last_error = $4,
           updated_at = NOW()
       WHERE id = $1
         AND project_id = $2
         AND processing_mode = 'export';`,
      [assetId, projectId, backoffMs, errorLabel],
    );
  }

  /**
   * Reconciles export assets whose jobs all reached terminal state without
   * recording export_settled_at (e.g. worker crash after job failure/reap).
   */
  async reconcileSettledAssets(batchSize?: number): Promise<number> {
    const limit = clampBatchSize(batchSize);
    const candidates = await this.db.query<{ id: string; project_id: string }>(
      `SELECT a.id, a.project_id
       FROM media_assets a
       WHERE a.processing_mode = 'export'
         AND a.status = 'ready'
         AND a.export_settled_at IS NULL
         AND EXISTS (
           SELECT 1 FROM processing_jobs jm
           WHERE jm.media_asset_id = a.id AND jm.project_id = a.project_id
             AND jm.operation = 'extract_metadata'
         )
         AND EXISTS (
           SELECT 1 FROM processing_jobs jt
           WHERE jt.media_asset_id = a.id AND jt.project_id = a.project_id
             AND jt.operation = 'generate_thumbnail'
         )
         AND NOT EXISTS (
           SELECT 1 FROM processing_jobs jo
           WHERE jo.media_asset_id = a.id AND jo.project_id = a.project_id
             AND jo.status IN ('queued', 'processing')
         )
       ORDER BY a.created_at ASC, a.id ASC
       LIMIT $1;`,
      [limit],
    );

    let reconciled = 0;
    for (const row of candidates.rows) {
      let client: PoolClient | undefined;
      let txOpen = false;
      try {
        client = await this.db.connect();
        await client.query("BEGIN");
        txOpen = true;
        await client.query("SET LOCAL statement_timeout = '5s'");
        const locked = await client.query(
          `SELECT id FROM media_assets
           WHERE id = $1 AND project_id = $2 AND processing_mode = 'export'
           FOR UPDATE SKIP LOCKED;`,
          [row.id, row.project_id],
        );
        if ((locked.rowCount ?? 0) === 1) {
          if (await settleExportAssetIfTerminal(client, row.id, row.project_id)) {
            reconciled++;
          }
        }
        await client.query("COMMIT");
        txOpen = false;
      } catch {
        if (client && txOpen) {
          await client.query("ROLLBACK").catch(() => {});
          txOpen = false;
        }
      } finally {
        client?.release(txOpen);
      }
    }
    return reconciled;
  }

  /**
   * Deletes temporary export original files after all processing and retries finish.
   * Never holds DB locks during storage I/O and never touches hosted or unresolved legacy rows.
   */
  async cleanupExportOriginals(
    options: ExportCleanupOptions = {},
  ): Promise<{ deleted: number; failed: number }> {
    const limit = clampBatchSize(options.batchSize);
    const candidates = await this.db.query<OriginalCandidateRow>(
      `SELECT a.id, a.project_id, a.storage_key, a.storage_destination_id,
              a.upload_claim_id, a.export_cleanup_attempts
       FROM media_assets a
       WHERE a.processing_mode = 'export'
         AND a.status = 'ready'
         AND a.export_settled_at IS NOT NULL
         AND a.export_original_deleted_at IS NULL
         AND a.storage_destination_id IS NOT NULL
         AND a.upload_claim_id IS NOT NULL
         AND (
           a.export_cleanup_next_attempt_at IS NULL
           OR a.export_cleanup_next_attempt_at <= clock_timestamp()
         )
         AND NOT EXISTS (
           SELECT 1 FROM processing_jobs j
           WHERE j.media_asset_id = a.id AND j.project_id = a.project_id
             AND j.status IN ('queued', 'processing')
         )
       ORDER BY a.export_settled_at ASC, a.id ASC
       LIMIT $1;`,
      [limit],
    );

    let deleted = 0;
    let failed = 0;

    for (const row of candidates.rows) {
      if (options.signal?.aborted) break;

      if (!row.upload_claim_id) {
        await this.recordCleanupFailure(
          row.id,
          row.project_id,
          row.export_cleanup_attempts,
          "unresolved_claim",
        );
        failed++;
        continue;
      }

      const resolved = this.resolveDeleter(row.storage_destination_id);
      if (!resolved.ok) {
        await this.recordCleanupFailure(
          row.id,
          row.project_id,
          row.export_cleanup_attempts,
          resolved.errorLabel,
        );
        failed++;
        continue;
      }

      const result = await resolved.deleter.deleteObject(
        {
          kind: "original",
          projectId: row.project_id,
          assetId: row.id,
          claimId: row.upload_claim_id,
          storageKey: row.storage_key,
        },
        { signal: options.signal },
      );

      if (result.status === "deleted") {
        const mark = await this.db.query(
          `UPDATE media_assets a
           SET export_original_deleted_at = COALESCE(a.export_original_deleted_at, clock_timestamp()),
               export_cleanup_last_error = NULL,
               export_cleanup_next_attempt_at = NULL,
               updated_at = NOW()
           WHERE a.id = $1
             AND a.project_id = $2
             AND a.processing_mode = 'export'
             AND a.status = 'ready'
             AND a.export_settled_at IS NOT NULL
             AND a.export_original_deleted_at IS NULL
             AND NOT EXISTS (
               SELECT 1 FROM processing_jobs j
               WHERE j.media_asset_id = a.id AND j.project_id = a.project_id
                 AND j.status IN ('queued', 'processing')
             );`,
          [row.id, row.project_id],
        );
        if ((mark.rowCount ?? 0) > 0) deleted++;
      } else {
        await this.recordCleanupFailure(
          row.id,
          row.project_id,
          row.export_cleanup_attempts,
          sanitizeErrorLabel(result.reason, result.code),
        );
        failed++;
      }
    }

    return { deleted, failed };
  }

  /**
   * Marks expired export assets in DB (independent of physical deletion) and sweeps
   * both current and superseded media_outputs after the 24-hour retention deadline.
   */
  async cleanupExpiredOutputs(
    options: ExportCleanupOptions = {},
  ): Promise<{
    expiredMarked: number;
    outputsDeleted: number;
    outputsFailed: number;
    assetsCompleted: number;
  }> {
    const limit = clampBatchSize(options.batchSize);

    const markExpired = await this.db.query(
      `WITH due AS (
         SELECT id
         FROM media_assets
         WHERE processing_mode = 'export'
           AND status = 'ready'
           AND export_expires_at IS NOT NULL
           AND export_expires_at <= clock_timestamp()
           AND export_expired_at IS NULL
         ORDER BY export_expires_at ASC, id ASC
         LIMIT $1
       )
       UPDATE media_assets a
       SET export_expired_at = COALESCE(a.export_expired_at, clock_timestamp()),
           updated_at = NOW()
       FROM due
       WHERE a.id = due.id AND a.export_expired_at IS NULL;`,
      [limit],
    );
    const expiredMarked = markExpired.rowCount ?? 0;

    const candidates = await this.db.query<OutputAssetCandidateRow>(
      `SELECT a.id, a.project_id, a.export_cleanup_attempts
       FROM media_assets a
       WHERE a.processing_mode = 'export'
         AND a.status = 'ready'
         AND a.export_expires_at IS NOT NULL
         AND a.export_expires_at <= clock_timestamp()
         AND a.export_outputs_deleted_at IS NULL
         AND (
           a.export_cleanup_next_attempt_at IS NULL
           OR a.export_cleanup_next_attempt_at <= clock_timestamp()
         )
       ORDER BY a.export_expires_at ASC, a.id ASC
       LIMIT $1;`,
      [limit],
    );

    let outputsDeleted = 0;
    let outputsFailed = 0;
    let assetsCompleted = 0;

    for (const asset of candidates.rows) {
      if (options.signal?.aborted) break;

      const outputsRes = await this.db.query<OutputRow>(
        `SELECT id, output_type, logical_key, storage_key, storage_destination_id
         FROM media_outputs
         WHERE media_asset_id = $1 AND export_deleted_at IS NULL
         ORDER BY created_at ASC, id ASC;`,
        [asset.id],
      );

      let firstError: string | undefined;

      for (const output of outputsRes.rows) {
        if (options.signal?.aborted) break;

        const resolved = this.resolveDeleter(output.storage_destination_id);
        if (!resolved.ok) {
          outputsFailed++;
          firstError ??= resolved.errorLabel;
          continue;
        }

        const result = await resolved.deleter.deleteObject(
          {
            kind: "output",
            projectId: asset.project_id,
            assetId: asset.id,
            outputId: output.id,
            outputType: output.output_type,
            logicalKey: output.logical_key,
            storageKey: output.storage_key,
          },
          { signal: options.signal },
        );

        if (result.status === "deleted") {
          await this.db.query(
            `UPDATE media_outputs
             SET export_deleted_at = COALESCE(export_deleted_at, clock_timestamp())
             WHERE id = $1 AND media_asset_id = $2 AND export_deleted_at IS NULL;`,
            [output.id, asset.id],
          );
          outputsDeleted++;
        } else {
          outputsFailed++;
          firstError ??= sanitizeErrorLabel(result.reason, result.code);
        }
      }

      if (firstError !== undefined) {
        await this.recordCleanupFailure(
          asset.id,
          asset.project_id,
          asset.export_cleanup_attempts,
          firstError,
        );
        continue;
      }

      if (options.signal?.aborted) break;

      const finish = await this.db.query(
        `UPDATE media_assets a
         SET export_outputs_deleted_at = COALESCE(a.export_outputs_deleted_at, clock_timestamp()),
             export_expired_at = COALESCE(a.export_expired_at, clock_timestamp()),
             export_cleanup_last_error = NULL,
             export_cleanup_next_attempt_at = NULL,
             updated_at = NOW()
         WHERE a.id = $1
           AND a.project_id = $2
           AND a.processing_mode = 'export'
           AND a.export_expires_at IS NOT NULL
           AND a.export_expires_at <= clock_timestamp()
           AND a.export_outputs_deleted_at IS NULL
           AND NOT EXISTS (
             SELECT 1 FROM media_outputs mo
             WHERE mo.media_asset_id = a.id AND mo.export_deleted_at IS NULL
           );`,
        [asset.id, asset.project_id],
      );
      if ((finish.rowCount ?? 0) > 0) assetsCompleted++;
    }

    return {
      expiredMarked,
      outputsDeleted,
      outputsFailed,
      assetsCompleted,
    };
  }

  /**
   * Executes one bounded reconciliation + cleanup pass for Process-and-Export assets.
   */
  async runPass(
    options: ExportCleanupOptions = {},
  ): Promise<ExportCleanupPassResult> {
    const reconciled = await this.reconcileSettledAssets(options.batchSize);
    const originals = await this.cleanupExportOriginals(options);
    const outputs = await this.cleanupExpiredOutputs(options);
    return {
      reconciled,
      originalsDeleted: originals.deleted,
      originalsFailed: originals.failed,
      expiredMarked: outputs.expiredMarked,
      outputsDeleted: outputs.outputsDeleted,
      outputsFailed: outputs.outputsFailed,
      assetsCompleted: outputs.assetsCompleted,
    };
  }
}
