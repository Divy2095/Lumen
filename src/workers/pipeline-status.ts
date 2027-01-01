import type { Pool, PoolClient, QueryConfig } from "pg";
import {
  DEFAULT_OUTBOX_UNPUBLISHED_DELAY_MS,
  DEFAULT_PIPELINE_HEARTBEAT_INTERVAL_MS,
  DEFAULT_PIPELINE_HEARTBEAT_STALE_MS,
  DEFAULT_QUEUED_JOB_DELAY_MS,
} from "../config/pipeline-reliability.js";
import { integerInRange, MAX_TIMER_MS } from "../config/media-processing.js";
import {
  queryProcessingCapacityOperationalSnapshot,
  type ProcessingCapacityOperationalSnapshot,
} from "../modules/media/processing-capacity.js";
import type { WorkerLogger } from "./worker.js";

export type PipelineHealthState = "idle" | "active" | "delayed" | "unknown";

export type PipelineWarningCode =
  | "diagnostics_unavailable"
  | "outbox_unpublished_delayed"
  | "queued_jobs_delayed"
  | "expired_job_leases"
  | "outbox_publisher_stale_instance"
  | "media_worker_stale_instance"
  | "outbox_publisher_unavailable"
  | "media_worker_unavailable";

export type PipelineDiagnosticsErrorCode =
  | "schema_unavailable"
  | "timeout"
  | "diagnostics_query_failed";

export interface PipelineComponentHeartbeatSummary {
  freshInstances: number;
  staleInstances: number;
  stoppedInstances: number;
  healthy: boolean;
  lastHeartbeatAt: string | null;
  latestSeenHeartbeatAt: string | null;
  newestActiveHeartbeatAgeMs: number | null;
}

export interface PipelineBacklogSummary {
  unpublishedEvents: number;
  deferredUnpublishedEvents: number;
  oldestUnpublishedAgeMs: number | null;
  queuedJobs: number;
  oldestQueuedJobAgeMs: number | null;
  processingJobs: number;
  validLeaseJobs: number;
  oldestValidLeaseJobAgeMs: number | null;
  expiredLeaseJobs: number;
  oldestExpiredLeaseAgeMs: number | null;
}

export interface PipelineProgressSummary {
  lastOutboxPublishedAt: string | null;
  lastJobCompletedAt: string | null;
  lastOutputCreatedAt: string | null;
}

export interface PipelineStatusThresholds {
  heartbeatStaleMs: number;
  outboxUnpublishedDelayMs: number;
  queuedJobDelayMs: number;
}

export type PipelineStatusSnapshot =
  | {
      state: "idle" | "active" | "delayed";
      observedAt: string;
      thresholds: PipelineStatusThresholds;
      warnings: PipelineWarningCode[];
      heartbeats: {
        outbox_publisher: PipelineComponentHeartbeatSummary;
        media_worker: PipelineComponentHeartbeatSummary;
      };
      backlog: PipelineBacklogSummary;
      progress: PipelineProgressSummary;
      capacity: Pick<
        ProcessingCapacityOperationalSnapshot,
        | "activeReservations"
        | "oldestActiveReservationAgeMs"
        | "acceptedToFirstOutput"
      >;
    }
  | {
      state: "unknown";
      observedAt: string;
      thresholds: PipelineStatusThresholds;
      warnings: ["diagnostics_unavailable"];
      heartbeats: null;
      backlog: null;
      progress: null;
      capacity: null;
      error: {
        code: PipelineDiagnosticsErrorCode;
      };
    };

interface BoundedQueryConfig extends QueryConfig {
  query_timeout?: number;
}

const DEFAULT_DIAGNOSTICS_QUERY_TIMEOUT_MS = 5_000;

function toNonNegativeInt(value: unknown): number {
  const num = typeof value === "number" ? value : Number(value);
  if (!Number.isFinite(num) || num < 0) return 0;
  return Math.trunc(num);
}

function toNullableNonNegativeMs(value: unknown): number | null {
  if (value === null || value === undefined) return null;
  const num = typeof value === "number" ? value : Number(value);
  if (!Number.isFinite(num)) return null;
  return Math.max(0, Math.round(num));
}

function toNullableIso(value: unknown): string | null {
  if (value === null || value === undefined) return null;
  if (value instanceof Date) {
    return Number.isNaN(value.getTime()) ? null : value.toISOString();
  }
  if (typeof value === "string") {
    const parsed = Date.parse(value);
    return Number.isNaN(parsed) ? null : new Date(parsed).toISOString();
  }
  return null;
}

function classifyDiagnosticsError(error: unknown): PipelineDiagnosticsErrorCode {
  if (!(error instanceof Error)) {
    return "diagnostics_query_failed";
  }
  const code = (error as NodeJS.ErrnoException).code;
  if (code === "42P01" || code === "42703") {
    return "schema_unavailable";
  }
  if (
    code === "57014" ||
    code === "ETIMEDOUT" ||
    /timeout/i.test(error.message)
  ) {
    return "timeout";
  }
  return "diagnostics_query_failed";
}

function emptyHeartbeatSummary(): PipelineComponentHeartbeatSummary {
  return {
    freshInstances: 0,
    staleInstances: 0,
    stoppedInstances: 0,
    healthy: false,
    lastHeartbeatAt: null,
    latestSeenHeartbeatAt: null,
    newestActiveHeartbeatAgeMs: null,
  };
}

export type PipelineStatusConfigInput = {
  heartbeatStaleMs?: number | undefined;
  outboxUnpublishedDelayMs?: number | undefined;
  queuedJobDelayMs?: number | undefined;
};

function resolveThresholds(
  config?: PipelineStatusConfigInput,
): PipelineStatusThresholds {
  return {
    heartbeatStaleMs:
      config?.heartbeatStaleMs ?? DEFAULT_PIPELINE_HEARTBEAT_STALE_MS,
    outboxUnpublishedDelayMs:
      config?.outboxUnpublishedDelayMs ?? DEFAULT_OUTBOX_UNPUBLISHED_DELAY_MS,
    queuedJobDelayMs: config?.queuedJobDelayMs ?? DEFAULT_QUEUED_JOB_DELAY_MS,
  };
}

/**
 * Evaluates durable pipeline liveness, backlog age, lease health, and committed
 * progress strictly from PostgreSQL state. Never throws: unreadable diagnostics
 * return state `"unknown"` with a sanitized error category.
 */
export async function queryPipelineStatusSnapshot(
  db: Pick<Pool, "query">,
  config?: PipelineStatusConfigInput,
  queryTimeoutMs = DEFAULT_DIAGNOSTICS_QUERY_TIMEOUT_MS,
): Promise<PipelineStatusSnapshot> {
  const thresholds = resolveThresholds(config);
  const observedAt = new Date().toISOString();

  try {
    const heartbeatsQuery: BoundedQueryConfig = {
      text: `SELECT
               component,
               COUNT(*) FILTER (
                 WHERE status = 'active'
                   AND last_heartbeat_at >= clock_timestamp() - ($1 * interval '1 millisecond')
               )::int AS fresh_instances,
               COUNT(*) FILTER (
                 WHERE status = 'active'
                   AND last_heartbeat_at < clock_timestamp() - ($1 * interval '1 millisecond')
               )::int AS stale_instances,
               COUNT(*) FILTER (WHERE status = 'stopped')::int AS stopped_instances,
               MAX(last_heartbeat_at) FILTER (WHERE status = 'active') AS last_heartbeat_at,
               MAX(last_heartbeat_at) AS latest_seen_heartbeat_at,
               GREATEST(
                 0,
                 EXTRACT(
                   EPOCH FROM (
                     clock_timestamp() - MAX(last_heartbeat_at) FILTER (WHERE status = 'active')
                   )
                 ) * 1000
               ) AS newest_active_heartbeat_age_ms
             FROM pipeline_component_heartbeats
             GROUP BY component;`,
      values: [thresholds.heartbeatStaleMs],
      query_timeout: queryTimeoutMs,
    };

    const diagnosticsQuery: BoundedQueryConfig = {
      text: `WITH outbox_backlog AS (
               SELECT
                 COUNT(*)::int AS unpublished_events,
                 COUNT(*) FILTER (WHERE available_at > clock_timestamp())::int AS deferred_unpublished_events,
                 GREATEST(0, EXTRACT(EPOCH FROM (clock_timestamp() - MIN(created_at))) * 1000) AS oldest_unpublished_age_ms
               FROM outbox_events
               WHERE published_at IS NULL
                 AND aggregate_type = 'processing_job'
                 AND event_type = 'processing_job.created'
             ),
             outbox_progress AS (
               SELECT MAX(published_at) AS last_outbox_published_at
               FROM outbox_events
               WHERE published_at IS NOT NULL
             ),
             job_leases AS (
               SELECT
                 COUNT(*)::int AS processing_jobs,
                 COUNT(*) FILTER (
                   WHERE lease_expires_at IS NOT NULL
                     AND lease_expires_at >= clock_timestamp()
                 )::int AS valid_lease_jobs,
                 GREATEST(
                   0,
                   EXTRACT(
                     EPOCH FROM (
                       clock_timestamp() - MIN(started_at) FILTER (
                         WHERE lease_expires_at IS NOT NULL
                           AND lease_expires_at >= clock_timestamp()
                       )
                     )
                   ) * 1000
                 ) AS oldest_valid_lease_job_age_ms,
                 COUNT(*) FILTER (
                   WHERE lease_expires_at IS NULL
                      OR lease_expires_at < clock_timestamp()
                 )::int AS expired_lease_jobs,
                 GREATEST(
                   0,
                   EXTRACT(
                     EPOCH FROM (
                       clock_timestamp() - MIN(lease_expires_at) FILTER (
                         WHERE lease_expires_at IS NOT NULL
                           AND lease_expires_at < clock_timestamp()
                       )
                     )
                   ) * 1000
                 ) AS oldest_expired_lease_age_ms
               FROM processing_jobs
               WHERE status = 'processing'
             ),
             job_progress AS (
               SELECT MAX(completed_at) AS last_job_completed_at
               FROM processing_jobs
               WHERE status = 'completed'
                 AND completed_at IS NOT NULL
             ),
             output_progress AS (
               SELECT MAX(created_at) AS last_output_created_at
               FROM media_outputs
             )
             SELECT
               ob.unpublished_events,
               ob.deferred_unpublished_events,
               ob.oldest_unpublished_age_ms,
               op.last_outbox_published_at,
               jl.processing_jobs,
               jl.valid_lease_jobs,
               jl.oldest_valid_lease_job_age_ms,
               jl.expired_lease_jobs,
               jl.oldest_expired_lease_age_ms,
               jp.last_job_completed_at,
               outp.last_output_created_at
             FROM outbox_backlog ob,
                  outbox_progress op,
                  job_leases jl,
                  job_progress jp,
                  output_progress outp;`,
      query_timeout: queryTimeoutMs,
    };

    // Execute sequentially so callers passing a single PoolClient (e.g. inside
    // BEGIN READ ONLY) avoid pipelining queries on one connection.
    const heartbeatsResult = await db.query(heartbeatsQuery);
    const diagnosticsResult = await db.query(diagnosticsQuery);
    const capacitySnapshot = await queryProcessingCapacityOperationalSnapshot(db);

    const heartbeats: {
      outbox_publisher: PipelineComponentHeartbeatSummary;
      media_worker: PipelineComponentHeartbeatSummary;
    } = {
      outbox_publisher: emptyHeartbeatSummary(),
      media_worker: emptyHeartbeatSummary(),
    };

    for (const row of heartbeatsResult.rows as Record<string, unknown>[]) {
      const component = row.component;
      if (component !== "outbox_publisher" && component !== "media_worker") {
        continue;
      }
      const freshInstances = toNonNegativeInt(row.fresh_instances);
      const staleInstances = toNonNegativeInt(row.stale_instances);
      const stoppedInstances = toNonNegativeInt(row.stopped_instances);
      heartbeats[component] = {
        freshInstances,
        staleInstances,
        stoppedInstances,
        healthy: freshInstances > 0,
        lastHeartbeatAt: toNullableIso(row.last_heartbeat_at),
        latestSeenHeartbeatAt: toNullableIso(row.latest_seen_heartbeat_at),
        newestActiveHeartbeatAgeMs: toNullableNonNegativeMs(
          row.newest_active_heartbeat_age_ms,
        ),
      };
    }

    const row = diagnosticsResult.rows[0] as Record<string, unknown> | undefined;
    const backlog: PipelineBacklogSummary = {
      unpublishedEvents: toNonNegativeInt(row?.unpublished_events),
      deferredUnpublishedEvents: toNonNegativeInt(
        row?.deferred_unpublished_events,
      ),
      oldestUnpublishedAgeMs: toNullableNonNegativeMs(
        row?.oldest_unpublished_age_ms,
      ),
      queuedJobs: capacitySnapshot.queuedJobs,
      oldestQueuedJobAgeMs: capacitySnapshot.oldestQueuedJobAgeMs,
      processingJobs: toNonNegativeInt(row?.processing_jobs),
      validLeaseJobs: toNonNegativeInt(row?.valid_lease_jobs),
      oldestValidLeaseJobAgeMs: toNullableNonNegativeMs(
        row?.oldest_valid_lease_job_age_ms,
      ),
      expiredLeaseJobs: toNonNegativeInt(row?.expired_lease_jobs),
      oldestExpiredLeaseAgeMs: toNullableNonNegativeMs(
        row?.oldest_expired_lease_age_ms,
      ),
    };

    const progress: PipelineProgressSummary = {
      lastOutboxPublishedAt: toNullableIso(row?.last_outbox_published_at),
      lastJobCompletedAt: toNullableIso(row?.last_job_completed_at),
      lastOutputCreatedAt: toNullableIso(row?.last_output_created_at),
    };

    const warnings: PipelineWarningCode[] = [];
    if (
      backlog.unpublishedEvents > 0 &&
      backlog.oldestUnpublishedAgeMs !== null &&
      backlog.oldestUnpublishedAgeMs >= thresholds.outboxUnpublishedDelayMs
    ) {
      warnings.push("outbox_unpublished_delayed");
    }
    if (
      backlog.queuedJobs > 0 &&
      backlog.oldestQueuedJobAgeMs !== null &&
      backlog.oldestQueuedJobAgeMs >= thresholds.queuedJobDelayMs
    ) {
      warnings.push("queued_jobs_delayed");
    }
    if (backlog.expiredLeaseJobs > 0) {
      warnings.push("expired_job_leases");
    }
    if (heartbeats.outbox_publisher.staleInstances > 0) {
      warnings.push("outbox_publisher_stale_instance");
    }
    if (heartbeats.media_worker.staleInstances > 0) {
      warnings.push("media_worker_stale_instance");
    }
    if (
      backlog.unpublishedEvents > 0 &&
      heartbeats.outbox_publisher.freshInstances === 0
    ) {
      warnings.push("outbox_publisher_unavailable");
    }
    if (
      (backlog.queuedJobs > 0 || backlog.processingJobs > 0) &&
      heartbeats.media_worker.freshInstances === 0
    ) {
      warnings.push("media_worker_unavailable");
    }

    const hasPendingWork =
      backlog.unpublishedEvents > 0 ||
      backlog.queuedJobs > 0 ||
      backlog.processingJobs > 0;
    const state: "idle" | "active" | "delayed" =
      warnings.length > 0 ? "delayed" : hasPendingWork ? "active" : "idle";

    return {
      state,
      observedAt,
      thresholds,
      warnings,
      heartbeats,
      backlog,
      progress,
      capacity: {
        activeReservations: capacitySnapshot.activeReservations,
        oldestActiveReservationAgeMs:
          capacitySnapshot.oldestActiveReservationAgeMs,
        acceptedToFirstOutput: capacitySnapshot.acceptedToFirstOutput,
      },
    };
  } catch (error) {
    return {
      state: "unknown",
      observedAt,
      thresholds,
      warnings: ["diagnostics_unavailable"],
      heartbeats: null,
      backlog: null,
      progress: null,
      capacity: null,
      error: {
        code: classifyDiagnosticsError(error),
      },
    };
  }
}

/**
 * Executes the pipeline status query inside a PostgreSQL READ ONLY transaction
 * with bounded statement timeout when `connect()` is available.
 */
export async function readPipelineStatusReadOnly(
  db: Pick<Pool, "query"> & Partial<Pick<Pool, "connect">>,
  config?: PipelineStatusConfigInput,
  queryTimeoutMs = DEFAULT_DIAGNOSTICS_QUERY_TIMEOUT_MS,
): Promise<PipelineStatusSnapshot> {
  if (typeof db.connect !== "function") {
    return queryPipelineStatusSnapshot(db, config, queryTimeoutMs);
  }

  let client: PoolClient | undefined;
  let txOpen = false;
  try {
    client = await db.connect();
    await client.query("BEGIN READ ONLY");
    txOpen = true;
    await client.query("SET LOCAL statement_timeout = '5s'");
    const snapshot = await queryPipelineStatusSnapshot(
      client,
      config,
      queryTimeoutMs,
    );
    await client.query("ROLLBACK").catch(() => {
      // Destroy connection if rollback fails.
      throw new Error("read-only rollback failed");
    });
    txOpen = false;
    return snapshot;
  } catch (error) {
    if (client && txOpen) {
      try {
        await client.query("ROLLBACK");
        txOpen = false;
      } catch {
        // Destroy connection whose transaction state is unknown.
      }
    }
    return {
      state: "unknown",
      observedAt: new Date().toISOString(),
      thresholds: resolveThresholds(config),
      warnings: ["diagnostics_unavailable"],
      heartbeats: null,
      backlog: null,
      progress: null,
      capacity: null,
      error: {
        code: classifyDiagnosticsError(error),
      },
    };
  } finally {
    client?.release(txOpen);
  }
}

export interface PipelineStatusMonitorOptions {
  intervalMs?: number | undefined;
  heartbeatStaleMs?: number | undefined;
  outboxUnpublishedDelayMs?: number | undefined;
  queuedJobDelayMs?: number | undefined;
  queryTimeoutMs?: number | undefined;
  logger: WorkerLogger;
}

function summarizeSnapshotForLog(
  snapshot: PipelineStatusSnapshot,
): Record<string, unknown> {
  if (snapshot.state === "unknown") {
    return { errorCode: snapshot.error.code };
  }
  return {
    unpublishedEvents: snapshot.backlog.unpublishedEvents,
    oldestUnpublishedAgeMs: snapshot.backlog.oldestUnpublishedAgeMs,
    queuedJobs: snapshot.backlog.queuedJobs,
    oldestQueuedJobAgeMs: snapshot.backlog.oldestQueuedJobAgeMs,
    validLeaseJobs: snapshot.backlog.validLeaseJobs,
    expiredLeaseJobs: snapshot.backlog.expiredLeaseJobs,
    publisherFresh: snapshot.heartbeats.outbox_publisher.freshInstances,
    publisherStale: snapshot.heartbeats.outbox_publisher.staleInstances,
    workerFresh: snapshot.heartbeats.media_worker.freshInstances,
    workerStale: snapshot.heartbeats.media_worker.staleInstances,
  };
}

/**
 * Periodically reads durable pipeline status and emits structured logs ONLY on
 * state/warning transitions (delay, recovery, diagnostics unknown/recovered).
 */
export class PipelineStatusMonitor {
  readonly intervalMs: number;
  readonly queryTimeoutMs: number;
  readonly thresholds: PipelineStatusThresholds;
  readonly logger: WorkerLogger;

  private isRunning = false;
  private pollTimer: NodeJS.Timeout | null = null;
  private inFlightPromise: Promise<PipelineStatusSnapshot> | null = null;
  private previousState: PipelineHealthState | null = null;
  private previousWarnings = new Set<PipelineWarningCode>();

  constructor(
    private readonly db: Pick<Pool, "query"> & Partial<Pick<Pool, "connect">>,
    options: PipelineStatusMonitorOptions,
  ) {
    this.intervalMs = integerInRange(
      "pipelineStatusMonitorIntervalMs",
      options.intervalMs ?? DEFAULT_PIPELINE_HEARTBEAT_INTERVAL_MS,
      100,
      MAX_TIMER_MS,
    );
    this.queryTimeoutMs = integerInRange(
      "pipelineStatusQueryTimeoutMs",
      options.queryTimeoutMs ??
        Math.min(DEFAULT_DIAGNOSTICS_QUERY_TIMEOUT_MS, this.intervalMs),
      100,
      10_000,
    );
    this.thresholds = resolveThresholds(options);
    this.logger = options.logger;
  }

  start(): void {
    if (this.isRunning) {
      return;
    }
    this.isRunning = true;
    this.scheduleNext(this.intervalMs);
  }

  async stop(): Promise<void> {
    if (!this.isRunning && !this.inFlightPromise) {
      return;
    }
    this.isRunning = false;
    if (this.pollTimer) {
      clearTimeout(this.pollTimer);
      this.pollTimer = null;
    }
    if (this.inFlightPromise) {
      await this.inFlightPromise.catch(() => undefined);
    }
  }

  evaluateOnce(): Promise<PipelineStatusSnapshot> {
    if (this.inFlightPromise) {
      return this.inFlightPromise;
    }
    const run = this.executeEvaluation().finally(() => {
      if (this.inFlightPromise === run) {
        this.inFlightPromise = null;
      }
    });
    this.inFlightPromise = run;
    return run;
  }

  private async executeEvaluation(): Promise<PipelineStatusSnapshot> {
    const snapshot = await readPipelineStatusReadOnly(
      this.db,
      this.thresholds,
      this.queryTimeoutMs,
    );
    this.logTransitionIfChanged(snapshot);
    return snapshot;
  }

  private logTransitionIfChanged(snapshot: PipelineStatusSnapshot): void {
    const nextWarnings = new Set<PipelineWarningCode>(snapshot.warnings);
    const addedWarnings = snapshot.warnings.filter(
      (warning) => !this.previousWarnings.has(warning),
    );
    const clearedWarnings = [...this.previousWarnings].filter(
      (warning) => !nextWarnings.has(warning),
    );
    const stateChanged = this.previousState !== snapshot.state;

    if (
      this.previousState === null &&
      snapshot.state !== "delayed" &&
      snapshot.state !== "unknown"
    ) {
      this.previousState = snapshot.state;
      this.previousWarnings = nextWarnings;
      return;
    }

    if (!stateChanged && addedWarnings.length === 0 && clearedWarnings.length === 0) {
      return;
    }

    const base = {
      component: "pipeline-status-monitor",
      previousState: this.previousState,
      state: snapshot.state,
      warnings: snapshot.warnings,
      addedWarnings,
      clearedWarnings,
      ...summarizeSnapshotForLog(snapshot),
    };

    if (snapshot.state === "unknown") {
      this.logger.warn(
        { ...base, event: "pipeline.status_unknown" },
        "Pipeline diagnostics unavailable",
      );
    } else if (snapshot.state === "delayed") {
      this.logger.warn(
        { ...base, event: "pipeline.status_delayed" },
        "Pipeline delay or stale component detected",
      );
    } else if (
      this.previousState === "delayed" ||
      this.previousState === "unknown"
    ) {
      this.logger.info(
        { ...base, event: "pipeline.status_recovered" },
        "Pipeline recovered from delayed or unknown state",
      );
    }

    this.previousState = snapshot.state;
    this.previousWarnings = nextWarnings;
  }

  private scheduleNext(delayMs: number): void {
    if (!this.isRunning) {
      return;
    }
    this.pollTimer = setTimeout(() => {
      this.pollTimer = null;
      if (!this.isRunning) {
        return;
      }
      void this.evaluateOnce().finally(() => {
        if (this.isRunning) {
          this.scheduleNext(this.intervalMs);
        }
      });
    }, delayMs);
    this.pollTimer.unref?.();
  }
}
