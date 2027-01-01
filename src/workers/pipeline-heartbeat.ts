import type { Pool, QueryConfig } from "pg";
import {
  DEFAULT_PIPELINE_HEARTBEAT_INTERVAL_MS,
  DEFAULT_PIPELINE_HEARTBEAT_PRUNE_BATCH_SIZE,
  DEFAULT_PIPELINE_HEARTBEAT_RETENTION_MS,
  MAX_PIPELINE_HEARTBEAT_PRUNE_BATCH_SIZE,
} from "../config/pipeline-reliability.js";
import { integerInRange, MAX_TIMER_MS } from "../config/media-processing.js";
import type { WorkerLogger } from "./worker.js";

export type PipelineComponent = "outbox_publisher" | "media_worker";

interface BoundedQueryConfig extends QueryConfig {
  query_timeout?: number;
}

export interface PipelineHeartbeatOptions {
  intervalMs?: number | undefined;
  retentionMs?: number | undefined;
  pruneBatchSize?: number | undefined;
  queryTimeoutMs?: number | undefined;
  logger?: WorkerLogger | undefined;
}

const DEFAULT_QUERY_TIMEOUT_MS = 3_000;
const STOP_QUERY_TIMEOUT_MS = 2_000;

function sanitizeErrorMetadata(error: unknown): Record<string, unknown> {
  const code =
    error instanceof Error ? (error as NodeJS.ErrnoException).code : undefined;
  return {
    errorName: error instanceof Error ? error.name : "UnknownError",
    ...(typeof code === "string" ? { code } : {}),
  };
}

/**
 * Records a monotonic PostgreSQL heartbeat for one pipeline component instance.
 * Progress (published outbox events / completed jobs / outputs) is tracked
 * separately from liveness via committed domain tables.
 */
export async function upsertPipelineHeartbeat(
  db: Pick<Pool, "query">,
  component: PipelineComponent,
  instanceId: string,
  queryTimeoutMs = DEFAULT_QUERY_TIMEOUT_MS,
): Promise<void> {
  const query: BoundedQueryConfig = {
    text: `INSERT INTO pipeline_component_heartbeats (
             component, instance_id, status, started_at, last_heartbeat_at, stopped_at
           ) VALUES (
             $1, $2, 'active', clock_timestamp(), clock_timestamp(), NULL
           )
           ON CONFLICT (component, instance_id) DO UPDATE
           SET status = 'active',
               stopped_at = NULL,
               last_heartbeat_at = GREATEST(
                 pipeline_component_heartbeats.last_heartbeat_at,
                 clock_timestamp()
               );`,
    values: [component, instanceId],
    query_timeout: queryTimeoutMs,
  };
  await db.query(query);
}

/**
 * Deletes at most `batchSize` old heartbeat rows whose last_heartbeat_at is
 * older than `retentionMs` using SKIP LOCKED to avoid blocking active writers.
 */
export async function prunePipelineHeartbeats(
  db: Pick<Pool, "query">,
  retentionMs: number,
  batchSize: number,
  queryTimeoutMs = DEFAULT_QUERY_TIMEOUT_MS,
): Promise<number> {
  const boundedBatch = integerInRange(
    "PIPELINE_HEARTBEAT_PRUNE_BATCH_SIZE",
    batchSize,
    1,
    MAX_PIPELINE_HEARTBEAT_PRUNE_BATCH_SIZE,
  );
  const query: BoundedQueryConfig = {
    text: `WITH doomed AS (
             SELECT component, instance_id
             FROM pipeline_component_heartbeats
             WHERE last_heartbeat_at < clock_timestamp() - ($1 * interval '1 millisecond')
             ORDER BY last_heartbeat_at ASC, component ASC, instance_id ASC
             LIMIT $2
             FOR UPDATE SKIP LOCKED
           )
           DELETE FROM pipeline_component_heartbeats h
           USING doomed
           WHERE h.component = doomed.component
             AND h.instance_id = doomed.instance_id;`,
    values: [retentionMs, boundedBatch],
    query_timeout: queryTimeoutMs,
  };
  const result = await db.query(query);
  return result.rowCount ?? 0;
}

/**
 * Marks a component instance cleanly stopped so rolling deploys and graceful
 * scale-downs are not reported as crashed stale replicas.
 */
export async function markPipelineHeartbeatStopped(
  db: Pick<Pool, "query">,
  component: PipelineComponent,
  instanceId: string,
  queryTimeoutMs = STOP_QUERY_TIMEOUT_MS,
): Promise<void> {
  const query: BoundedQueryConfig = {
    text: `UPDATE pipeline_component_heartbeats
           SET status = 'stopped',
               last_heartbeat_at = GREATEST(last_heartbeat_at, clock_timestamp()),
               stopped_at = GREATEST(started_at, clock_timestamp())
           WHERE component = $1
             AND instance_id = $2;`,
    values: [component, instanceId],
    query_timeout: queryTimeoutMs,
  };
  await db.query(query);
}

/**
 * Non-overlapping per-instance heartbeat runner tied to an existing publisher
 * or worker runtime lifecycle. Uses unref'd setTimeout chains so shutdown is
 * never delayed by idle timers and ticks can never overlap.
 */
export class PipelineHeartbeatRunner {
  readonly component: PipelineComponent;
  readonly instanceId: string;
  readonly intervalMs: number;
  readonly retentionMs: number;
  readonly pruneBatchSize: number;
  readonly queryTimeoutMs: number;
  readonly logger: WorkerLogger;

  private isRunning = false;
  private isStopping = false;
  private pollTimer: NodeJS.Timeout | null = null;
  private inFlightPromise: Promise<boolean> | null = null;
  private hasRecordedBeat = false;

  constructor(
    private readonly db: Pick<Pool, "query">,
    component: PipelineComponent,
    instanceId: string,
    options: PipelineHeartbeatOptions = {},
  ) {
    const trimmedId = instanceId.trim();
    if (!trimmedId || trimmedId !== instanceId || trimmedId.length > 128) {
      throw new Error(
        "Pipeline heartbeat instanceId must be a non-empty trimmed string of at most 128 characters",
      );
    }
    this.component = component;
    this.instanceId = trimmedId;
    this.intervalMs = integerInRange(
      "PIPELINE_HEARTBEAT_INTERVAL_MS",
      options.intervalMs ?? DEFAULT_PIPELINE_HEARTBEAT_INTERVAL_MS,
      100,
      MAX_TIMER_MS,
    );
    this.retentionMs = integerInRange(
      "PIPELINE_HEARTBEAT_RETENTION_MS",
      options.retentionMs ?? DEFAULT_PIPELINE_HEARTBEAT_RETENTION_MS,
      1_000,
      MAX_TIMER_MS,
    );
    this.pruneBatchSize = integerInRange(
      "PIPELINE_HEARTBEAT_PRUNE_BATCH_SIZE",
      options.pruneBatchSize ?? DEFAULT_PIPELINE_HEARTBEAT_PRUNE_BATCH_SIZE,
      1,
      MAX_PIPELINE_HEARTBEAT_PRUNE_BATCH_SIZE,
    );
    this.queryTimeoutMs = integerInRange(
      "heartbeatQueryTimeoutMs",
      options.queryTimeoutMs ??
        Math.min(DEFAULT_QUERY_TIMEOUT_MS, this.intervalMs),
      100,
      10_000,
    );
    if (!options.logger) {
      throw new Error("PipelineHeartbeatRunner requires a logger");
    }
    this.logger = options.logger;
  }

  start(): void {
    if (this.isRunning) {
      return;
    }
    this.isRunning = true;
    this.isStopping = false;
    this.scheduleNext(0);
  }

  async stop(): Promise<void> {
    if (!this.isRunning && !this.inFlightPromise && !this.hasRecordedBeat) {
      return;
    }
    this.isRunning = false;
    this.isStopping = true;

    if (this.pollTimer) {
      clearTimeout(this.pollTimer);
      this.pollTimer = null;
    }

    if (this.inFlightPromise) {
      await this.inFlightPromise.catch(() => false);
    }

    if (this.hasRecordedBeat) {
      try {
        await markPipelineHeartbeatStopped(
          this.db,
          this.component,
          this.instanceId,
          Math.min(STOP_QUERY_TIMEOUT_MS, this.queryTimeoutMs),
        );
      } catch (err) {
        this.logger.warn(
          {
            event: "pipeline.heartbeat_stop_failed",
            component: this.component,
            instanceId: this.instanceId,
            ...sanitizeErrorMetadata(err),
          },
          "Unable to mark pipeline component heartbeat stopped during shutdown",
        );
      }
      this.hasRecordedBeat = false;
    }
  }

  /**
   * Executes one non-overlapping heartbeat upsert followed by bounded pruning.
   * Returns true if the heartbeat row was written, false if skipped/failed.
   */
  beatOnce(): Promise<boolean> {
    if (this.inFlightPromise) {
      return this.inFlightPromise;
    }

    const run = this.executeTick().finally(() => {
      if (this.inFlightPromise === run) {
        this.inFlightPromise = null;
      }
    });
    this.inFlightPromise = run;
    return run;
  }

  private async executeTick(): Promise<boolean> {
    let recorded = false;
    try {
      await upsertPipelineHeartbeat(
        this.db,
        this.component,
        this.instanceId,
        this.queryTimeoutMs,
      );
      this.hasRecordedBeat = true;
      recorded = true;
    } catch (err) {
      this.logger.warn(
        {
          event: "pipeline.heartbeat_failed",
          component: this.component,
          instanceId: this.instanceId,
          ...sanitizeErrorMetadata(err),
        },
        "Pipeline component heartbeat write failed",
      );
      return false;
    }

    if (this.isStopping) {
      return recorded;
    }

    try {
      await prunePipelineHeartbeats(
        this.db,
        this.retentionMs,
        this.pruneBatchSize,
        this.queryTimeoutMs,
      );
    } catch (err) {
      this.logger.warn(
        {
          event: "pipeline.heartbeat_prune_failed",
          component: this.component,
          instanceId: this.instanceId,
          ...sanitizeErrorMetadata(err),
        },
        "Pipeline heartbeat pruning failed",
      );
    }

    return recorded;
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
      void this.beatOnce().finally(() => {
        if (this.isRunning) {
          this.scheduleNext(this.intervalMs);
        }
      });
    }, delayMs);
    this.pollTimer.unref?.();
  }
}
