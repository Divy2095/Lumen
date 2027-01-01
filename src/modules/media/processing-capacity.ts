import type { Pool, PoolClient } from "pg";
import {
  DEFAULT_CAPACITY_RECONCILE_BATCH_SIZE,
  DEFAULT_CAPACITY_RECONCILE_INTERVAL_MS,
  MAX_CAPACITY_RECONCILE_BATCH_SIZE,
} from "../../config/processing-capacity.js";
import { integerInRange, MAX_TIMER_MS } from "../../config/media-processing.js";

export type CapacityReleaseReason =
  | "upload_failed"
  | "upload_expired"
  | "processing_terminal"
  | "asset_terminal";

export const CAPACITY_RELEASE_REASONS: readonly CapacityReleaseReason[] = [
  "upload_failed",
  "upload_expired",
  "processing_terminal",
  "asset_terminal",
] as const;

export interface CapacityReleaseResult {
  released: boolean;
  reason?: CapacityReleaseReason | undefined;
}

export interface CapacityMetricsLogger {
  info(obj: Record<string, unknown>, msg?: string): void;
  warn(obj: Record<string, unknown>, msg?: string): void;
  error(obj: Record<string, unknown>, msg?: string): void;
}

export interface ProcessingCapacityMetricsSnapshot {
  rejectionsTotal: number;
  directReleasesTotal: number;
  reconciliationReleasesTotal: number;
  releasesByReason: Record<CapacityReleaseReason, number>;
  reconciliationPassesTotal: number;
  reconciliationScannedTotal: number;
  reconciliationErrorsTotal: number;
  lastReconcileAt: string | null;
  lastReconcileDurationMs: number | null;
}

/**
 * Low-cardinality in-process operational counters for per-project processing capacity.
 * Never stores project, asset, job, or token identifiers as metric labels.
 */
export class ProcessingCapacityMetrics {
  private rejectionsTotal = 0;
  private directReleasesTotal = 0;
  private reconciliationReleasesTotal = 0;
  private readonly releasesByReason: Record<CapacityReleaseReason, number> = {
    upload_failed: 0,
    upload_expired: 0,
    processing_terminal: 0,
    asset_terminal: 0,
  };
  private reconciliationPassesTotal = 0;
  private reconciliationScannedTotal = 0;
  private reconciliationErrorsTotal = 0;
  private lastReconcileAt: string | null = null;
  private lastReconcileDurationMs: number | null = null;

  recordRejection(): void {
    this.rejectionsTotal += 1;
  }

  recordRelease(
    reason: CapacityReleaseReason,
    source: "direct" | "reconciliation",
  ): void {
    if (source === "direct") {
      this.directReleasesTotal += 1;
    } else {
      this.reconciliationReleasesTotal += 1;
    }
    this.releasesByReason[reason] += 1;
  }

  recordReconcilePass(input: {
    scanned: number;
    errors: number;
    durationMs: number;
  }): void {
    this.reconciliationPassesTotal += 1;
    this.reconciliationScannedTotal += input.scanned;
    this.reconciliationErrorsTotal += input.errors;
    this.lastReconcileAt = new Date().toISOString();
    this.lastReconcileDurationMs = Math.max(0, Math.round(input.durationMs));
  }

  snapshot(): ProcessingCapacityMetricsSnapshot {
    return {
      rejectionsTotal: this.rejectionsTotal,
      directReleasesTotal: this.directReleasesTotal,
      reconciliationReleasesTotal: this.reconciliationReleasesTotal,
      releasesByReason: { ...this.releasesByReason },
      reconciliationPassesTotal: this.reconciliationPassesTotal,
      reconciliationScannedTotal: this.reconciliationScannedTotal,
      reconciliationErrorsTotal: this.reconciliationErrorsTotal,
      lastReconcileAt: this.lastReconcileAt,
      lastReconcileDurationMs: this.lastReconcileDurationMs,
    };
  }
}

export const defaultProcessingCapacityMetrics = new ProcessingCapacityMetrics();

export interface ProcessingCapacityOperationalSnapshot {
  activeReservations: number;
  oldestActiveReservationAgeMs: number | null;
  queuedJobs: number;
  oldestQueuedJobAgeMs: number | null;
  acceptedToFirstOutput: {
    sampleCount: number;
    avgMs: number | null;
    p50Ms: number | null;
    p95Ms: number | null;
    maxMs: number | null;
  };
}

export interface CapacityReconciliationResult {
  scanned: number;
  released: number;
  skippedLockedOrChanged: number;
  errors: number;
  releasedByReason: Record<CapacityReleaseReason, number>;
  durationMs: number;
}

export interface CapacityReconciliationOptions {
  batchSize?: number | undefined;
  signal?: AbortSignal | undefined;
  metrics?: ProcessingCapacityMetrics | undefined;
  logger?: CapacityMetricsLogger | undefined;
}

function emptyReleaseCounts(): Record<CapacityReleaseReason, number> {
  return {
    upload_failed: 0,
    upload_expired: 0,
    processing_terminal: 0,
    asset_terminal: 0,
  };
}

function clampBatchSize(value: number | undefined): number {
  if (value === undefined) return DEFAULT_CAPACITY_RECONCILE_BATCH_SIZE;
  return integerInRange(
    "PROCESSING_CAPACITY_RECONCILE_BATCH_SIZE",
    value,
    1,
    MAX_CAPACITY_RECONCILE_BATCH_SIZE,
  );
}

function toNullableNonNegativeMs(value: unknown): number | null {
  if (value === null || value === undefined) return null;
  const num = typeof value === "number" ? value : Number(value);
  if (!Number.isFinite(num)) return null;
  return Math.max(0, Math.round(num));
}

function isCapacityReleaseReason(value: unknown): value is CapacityReleaseReason {
  return (
    value === "upload_failed" ||
    value === "upload_expired" ||
    value === "processing_terminal" ||
    value === "asset_terminal"
  );
}

/**
 * Shared terminal predicate matching migration 010 and export settlement:
 * - Failed / deleting / deleted assets are terminal.
 * - Ready assets are terminal only when both initial jobs exist and zero queued/processing jobs remain.
 * - Uploading assets (even with expired upload_claim_deadline_at) are NEVER terminal by expiry alone.
 */
const TERMINAL_ASSET_PREDICATE_SQL = `(
  a.status IN ('failed', 'deleting', 'deleted')
  OR (
    a.status = 'ready'
    AND EXISTS (
      SELECT 1 FROM processing_jobs jm
      WHERE jm.media_asset_id = a.id
        AND jm.project_id = a.project_id
        AND jm.operation = 'extract_metadata'
    )
    AND EXISTS (
      SELECT 1 FROM processing_jobs jt
      WHERE jt.media_asset_id = a.id
        AND jt.project_id = a.project_id
        AND jt.operation = 'generate_thumbnail'
    )
    AND NOT EXISTS (
      SELECT 1 FROM processing_jobs jo
      WHERE jo.media_asset_id = a.id
        AND jo.project_id = a.project_id
        AND jo.status IN ('queued', 'processing')
    )
  )
)`;

/**
 * Idempotently releases an asset's durable processing capacity reservation when
 * committed database state proves processing or upload is terminal.
 *
 * Caller MUST already hold the media_assets FOR UPDATE lock for (assetId, projectId).
 * Respects global lock order (projects -> media_assets -> processing_jobs -> child tables)
 * by never acquiring a projects lock here.
 */
export async function releaseProcessingCapacityIfTerminal(
  client: Pick<PoolClient, "query">,
  assetId: string,
  projectId: string,
  options: {
    metrics?: ProcessingCapacityMetrics | undefined;
    source?: "direct" | "reconciliation" | undefined;
  } = {},
): Promise<CapacityReleaseResult> {
  const result = await client.query<{ release_reason: string }>(
    `WITH terminal AS (
       SELECT
         a.id,
         a.project_id,
         CASE
           WHEN a.status = 'failed'
             AND a.metadata->'lumen_upload_expiration'->>'reason' = 'upload_claim_expired'
             THEN 'upload_expired'
           WHEN a.status = 'failed'
             THEN 'upload_failed'
           WHEN a.status IN ('deleting', 'deleted')
             THEN 'asset_terminal'
           ELSE 'processing_terminal'
         END AS reason
       FROM media_assets a
       WHERE a.id = $1
         AND a.project_id = $2
         AND ${TERMINAL_ASSET_PREDICATE_SQL}
     )
     UPDATE processing_capacity_reservations r
     SET released_at = GREATEST(r.acquired_at, clock_timestamp()),
         release_reason = terminal.reason,
         updated_at = clock_timestamp()
     FROM terminal
     WHERE r.media_asset_id = terminal.id
       AND r.project_id = terminal.project_id
       AND r.released_at IS NULL
     RETURNING r.release_reason;`,
    [assetId, projectId],
  );

  const row = result.rows[0];
  if (!row || !isCapacityReleaseReason(row.release_reason)) {
    return { released: false };
  }

  options.metrics?.recordRelease(row.release_reason, options.source ?? "direct");
  return { released: true, reason: row.release_reason };
}

/**
 * Acquires the media_assets row lock in a short transaction and idempotently
 * settles the processing capacity reservation if the asset is terminal.
 * Returns `{ released: false }` on errors so periodic reconciliation can finish later.
 */
export async function releaseProcessingCapacityIfTerminalWithPool(
  db: Pick<Pool, "query" | "connect">,
  assetId: string,
  projectId: string,
  options: {
    metrics?: ProcessingCapacityMetrics | undefined;
    logger?: CapacityMetricsLogger | undefined;
  } = {},
): Promise<CapacityReleaseResult> {
  if (typeof db.connect !== "function") {
    return { released: false };
  }

  try {
    const active = await db.query<{ media_asset_id: string }>(
      `SELECT media_asset_id
       FROM processing_capacity_reservations
       WHERE media_asset_id = $1 AND project_id = $2 AND released_at IS NULL;`,
      [assetId, projectId],
    );
    if (!active.rows[0]) {
      return { released: false };
    }
  } catch {
    return { released: false };
  }

  let client: PoolClient | undefined;
  let txOpen = false;
  try {
    client = await db.connect();
    await client.query("BEGIN");
    txOpen = true;
    await client.query("SET LOCAL statement_timeout = '5s'");
    await client.query("SET LOCAL lock_timeout = '1s'");
    await client.query(
      `SELECT id FROM media_assets WHERE id = $1 AND project_id = $2 FOR UPDATE;`,
      [assetId, projectId],
    );
    const settled = await releaseProcessingCapacityIfTerminal(
      client,
      assetId,
      projectId,
      { metrics: options.metrics ?? defaultProcessingCapacityMetrics, source: "direct" },
    );
    await client.query("COMMIT");
    txOpen = false;
    if (settled.released) {
      options.logger?.info(
        {
          event: "processing_capacity.released",
          source: "direct",
          projectId,
          assetId,
          releaseReason: settled.reason,
        },
        "Processing capacity reservation released",
      );
    }
    return settled;
  } catch {
    if (client && txOpen) {
      await client.query("ROLLBACK").catch(() => {});
      txOpen = false;
    }
    return { released: false };
  } finally {
    client?.release(txOpen);
  }
}

/**
 * Reconciles a bounded batch of unreleased processing capacity reservations using
 * durable terminal database evidence only. Coordinates with upload recovery,
 * upload expiration, and worker leases via `FOR UPDATE SKIP LOCKED` on media_assets.
 */
export async function reconcileProcessingCapacityReservations(
  db: Pick<Pool, "query" | "connect">,
  options: CapacityReconciliationOptions = {},
): Promise<CapacityReconciliationResult> {
  const startedAt = performance.now();
  const limit = clampBatchSize(options.batchSize);
  const metrics = options.metrics ?? defaultProcessingCapacityMetrics;
  const releasedByReason = emptyReleaseCounts();

  const candidates = await db.query<{ media_asset_id: string; project_id: string }>(
    `SELECT r.media_asset_id, r.project_id
     FROM processing_capacity_reservations r
     JOIN media_assets a
       ON a.id = r.media_asset_id AND a.project_id = r.project_id
     WHERE r.released_at IS NULL
       AND ${TERMINAL_ASSET_PREDICATE_SQL}
     ORDER BY r.acquired_at ASC, r.media_asset_id ASC
     LIMIT $1;`,
    [limit],
  );

  let released = 0;
  let skippedLockedOrChanged = 0;
  let errors = 0;

  for (const row of candidates.rows) {
    if (options.signal?.aborted) break;

    let client: PoolClient | undefined;
    let txOpen = false;
    try {
      client = await db.connect();
      await client.query("BEGIN");
      txOpen = true;
      await client.query("SET LOCAL statement_timeout = '5s'");
      await client.query("SET LOCAL lock_timeout = '1s'");
      const locked = await client.query<{ id: string }>(
        `SELECT id FROM media_assets
         WHERE id = $1 AND project_id = $2
         FOR UPDATE SKIP LOCKED;`,
        [row.media_asset_id, row.project_id],
      );
      let outcome: CapacityReleaseResult = { released: false };
      if ((locked.rowCount ?? 0) === 1) {
        outcome = await releaseProcessingCapacityIfTerminal(
          client,
          row.media_asset_id,
          row.project_id,
          { metrics, source: "reconciliation" },
        );
      }
      await client.query("COMMIT");
      txOpen = false;
      if (outcome.released && outcome.reason) {
        released += 1;
        releasedByReason[outcome.reason] += 1;
        options.logger?.info(
          {
            event: "processing_capacity.released",
            source: "reconciliation",
            projectId: row.project_id,
            assetId: row.media_asset_id,
            releaseReason: outcome.reason,
          },
          "Reconciled terminal processing capacity reservation",
        );
      } else {
        skippedLockedOrChanged += 1;
      }
    } catch {
      errors += 1;
      if (client && txOpen) {
        await client.query("ROLLBACK").catch(() => {});
        txOpen = false;
      }
    } finally {
      client?.release(txOpen);
    }
  }

  const durationMs = Math.max(0, Math.round(performance.now() - startedAt));
  metrics.recordReconcilePass({
    scanned: candidates.rows.length,
    errors,
    durationMs,
  });

  return {
    scanned: candidates.rows.length,
    released,
    skippedLockedOrChanged,
    errors,
    releasedByReason,
    durationMs,
  };
}

/**
 * Queries bounded, low-cardinality operational aggregates directly from PostgreSQL:
 * active reservation count, oldest active/queued ages, and accepted-to-first-durable-output
 * latency over the last 24 hours.
 */
export async function queryProcessingCapacityOperationalSnapshot(
  db: Pick<Pool, "query">,
): Promise<ProcessingCapacityOperationalSnapshot> {
  const result = await db.query<{
    active_reservations: number | string;
    oldest_active_reservation_age_ms: number | string | null;
    queued_jobs: number | string;
    oldest_queued_job_age_ms: number | string | null;
    output_sample_count: number | string;
    output_avg_ms: number | string | null;
    output_p50_ms: number | string | null;
    output_p95_ms: number | string | null;
    output_max_ms: number | string | null;
  }>(
    `WITH reservations AS (
       SELECT
         COUNT(*)::int AS active_reservations,
         GREATEST(0, EXTRACT(EPOCH FROM (clock_timestamp() - MIN(acquired_at))) * 1000) AS oldest_active_reservation_age_ms
       FROM processing_capacity_reservations
       WHERE released_at IS NULL
     ),
     queued AS (
       SELECT
         COUNT(*)::int AS queued_jobs,
         GREATEST(0, EXTRACT(EPOCH FROM (clock_timestamp() - MIN(created_at))) * 1000) AS oldest_queued_job_age_ms
       FROM processing_jobs
       WHERE status = 'queued'
     ),
     output_latencies AS (
       SELECT
         GREATEST(0, EXTRACT(EPOCH FROM (MIN(mo.created_at) - r.acquired_at)) * 1000) AS latency_ms
       FROM processing_capacity_reservations r
       JOIN media_outputs mo
         ON mo.media_asset_id = r.media_asset_id
       WHERE mo.created_at >= clock_timestamp() - INTERVAL '24 hours'
       GROUP BY r.media_asset_id, r.acquired_at
     ),
     latency_stats AS (
       SELECT
         COUNT(*)::int AS output_sample_count,
         AVG(latency_ms) AS output_avg_ms,
         PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY latency_ms) AS output_p50_ms,
         PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY latency_ms) AS output_p95_ms,
         MAX(latency_ms) AS output_max_ms
       FROM output_latencies
     )
     SELECT
       reservations.active_reservations,
       reservations.oldest_active_reservation_age_ms,
       queued.queued_jobs,
       queued.oldest_queued_job_age_ms,
       latency_stats.output_sample_count,
       latency_stats.output_avg_ms,
       latency_stats.output_p50_ms,
       latency_stats.output_p95_ms,
       latency_stats.output_max_ms
     FROM reservations, queued, latency_stats;`,
  );

  const row = result.rows[0];
  return {
    activeReservations: Number(row?.active_reservations ?? 0),
    oldestActiveReservationAgeMs: toNullableNonNegativeMs(
      row?.oldest_active_reservation_age_ms,
    ),
    queuedJobs: Number(row?.queued_jobs ?? 0),
    oldestQueuedJobAgeMs: toNullableNonNegativeMs(row?.oldest_queued_job_age_ms),
    acceptedToFirstOutput: {
      sampleCount: Number(row?.output_sample_count ?? 0),
      avgMs: toNullableNonNegativeMs(row?.output_avg_ms),
      p50Ms: toNullableNonNegativeMs(row?.output_p50_ms),
      p95Ms: toNullableNonNegativeMs(row?.output_p95_ms),
      maxMs: toNullableNonNegativeMs(row?.output_max_ms),
    },
  };
}

export interface ProcessingCapacityReconcilerOptions {
  pollIntervalMs?: number | undefined;
  batchSize?: number | undefined;
  logger?: CapacityMetricsLogger | undefined;
  metrics?: ProcessingCapacityMetrics | undefined;
}

/**
 * Periodic non-overlapping bounded reconciliation runner attached to an existing
 * runtime lifecycle (such as the media processing worker).
 */
export class ProcessingCapacityReconciler {
  readonly pollIntervalMs: number;
  readonly batchSize: number;
  readonly logger: CapacityMetricsLogger;
  readonly metrics: ProcessingCapacityMetrics;

  private isRunning = false;
  private pollTimer: NodeJS.Timeout | null = null;
  private inFlightPromise: Promise<void> | null = null;
  private abortController: AbortController | null = null;

  constructor(
    private readonly db: Pick<Pool, "query" | "connect">,
    options: ProcessingCapacityReconcilerOptions = {},
  ) {
    this.pollIntervalMs =
      options.pollIntervalMs === undefined
        ? DEFAULT_CAPACITY_RECONCILE_INTERVAL_MS
        : integerInRange(
            "PROCESSING_CAPACITY_RECONCILE_INTERVAL_MS",
            options.pollIntervalMs,
            1_000,
            MAX_TIMER_MS,
          );
    this.batchSize = clampBatchSize(options.batchSize);
    if (!options.logger) {
      throw new Error("ProcessingCapacityReconciler requires a logger");
    }
    this.logger = options.logger;
    this.metrics = options.metrics ?? defaultProcessingCapacityMetrics;
  }

  start(): void {
    if (this.isRunning) return;
    this.isRunning = true;
    this.abortController = new AbortController();
    this.logger.info(
      {
        component: "processing-capacity-reconciler",
        pollIntervalMs: this.pollIntervalMs,
        batchSize: this.batchSize,
      },
      "Processing capacity reconciler started",
    );
    this.scheduleNext(0);
  }

  async stop(): Promise<void> {
    if (!this.isRunning && !this.inFlightPromise) return;
    this.isRunning = false;
    this.abortController?.abort();
    if (this.pollTimer) {
      clearTimeout(this.pollTimer);
      this.pollTimer = null;
    }
    if (this.inFlightPromise) {
      await this.inFlightPromise.catch(() => {});
    }
    this.logger.info(
      { component: "processing-capacity-reconciler" },
      "Processing capacity reconciler stopped",
    );
  }

  async runOnce(): Promise<CapacityReconciliationResult> {
    const result = await reconcileProcessingCapacityReservations(this.db, {
      batchSize: this.batchSize,
      signal: this.abortController?.signal,
      metrics: this.metrics,
      logger: this.logger,
    });

    let snapshot: ProcessingCapacityOperationalSnapshot | undefined;
    try {
      snapshot = await queryProcessingCapacityOperationalSnapshot(this.db);
    } catch (err) {
      this.logger.warn(
        {
          component: "processing-capacity-reconciler",
          errorName: err instanceof Error ? err.name : "UnknownError",
        },
        "Unable to collect processing capacity operational snapshot",
      );
    }

    if (
      result.released > 0 ||
      result.errors > 0 ||
      (snapshot && (snapshot.activeReservations > 0 || snapshot.queuedJobs > 0))
    ) {
      const counters = this.metrics.snapshot();
      this.logger.info(
        {
          component: "processing-capacity-reconciler",
          event: "processing_capacity.metrics",
          reconciliation: {
            scanned: result.scanned,
            released: result.released,
            skippedLockedOrChanged: result.skippedLockedOrChanged,
            errors: result.errors,
            releasedByReason: result.releasedByReason,
            durationMs: result.durationMs,
          },
          counters: {
            rejectionsTotal: counters.rejectionsTotal,
            directReleasesTotal: counters.directReleasesTotal,
            reconciliationReleasesTotal: counters.reconciliationReleasesTotal,
            reconciliationPassesTotal: counters.reconciliationPassesTotal,
            reconciliationErrorsTotal: counters.reconciliationErrorsTotal,
          },
          ...(snapshot ? { gauges: snapshot } : {}),
        },
        "Processing capacity reconciliation and operational snapshot",
      );
    }

    return result;
  }

  private scheduleNext(delayMs: number): void {
    if (!this.isRunning) return;
    this.pollTimer = setTimeout(() => {
      this.pollTimer = null;
      if (!this.isRunning) return;
      const run = this.runOnce()
        .then(() => undefined)
        .catch((err) => {
          if (!this.isRunning) return;
          this.logger.warn(
            {
              component: "processing-capacity-reconciler",
              errorName: err instanceof Error ? err.name : "UnknownError",
            },
            "Processing capacity reconciliation pass failed; will retry on next interval",
          );
        })
        .finally(() => {
          if (this.inFlightPromise === run) {
            this.inFlightPromise = null;
          }
          if (this.isRunning) {
            this.scheduleNext(this.pollIntervalMs);
          }
        });
      this.inFlightPromise = run;
    }, delayMs);
    this.pollTimer.unref?.();
  }
}
