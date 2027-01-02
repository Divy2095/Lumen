import type { Queue } from "bullmq";
import type { Pool } from "pg";
import { uuidv7 } from "uuidv7";
import {
  createMediaQueue,
  EXTRACT_METADATA_JOB,
  GENERATE_THUMBNAIL_JOB,
  TRANSCODE_JOB,
  MEDIA_PROCESSING_QUEUE,
  type LumenJobPayload,
  type LumenJobResult,
  type ProcessingJobPayload,
} from "./queue.js";
import { createDatabasePool } from "../database/pool.js";
import { createRedisConnection, getRedisConfig } from "../config/redis.js";
import { integerSetting, MAX_TIMER_MS } from "../config/media-processing.js";
import { getPipelineReliabilityConfig } from "../config/pipeline-reliability.js";
import { defaultWorkerLogger, type WorkerLogger } from "./worker.js";
import { PipelineHeartbeatRunner } from "./pipeline-heartbeat.js";

export interface OutboxPublisherOptions {
  batchSize?: number;
  pollIntervalMs?: number;
  leaseDurationMs?: number;
  publisherId?: string;
  logger?: WorkerLogger;
}

export interface OutboxEventRow {
  id: string;
  aggregate_type: string;
  aggregate_id: string;
  event_type: string;
  payload: unknown;
  attempts_count: number;
}

function isTransientDatabaseError(error: unknown): error is Error {
  if (!(error instanceof Error)) return false;
  const { code } = error as NodeJS.ErrnoException;
  return (typeof code === "string" && (
    ["08000", "08001", "08003", "08006", "08007", "57P01", "57P02", "57P03", "53300",
      "ECONNRESET", "ECONNREFUSED", "ETIMEDOUT",
      "EPIPE", "EHOSTUNREACH", "ENETUNREACH", "EAI_AGAIN"].includes(code)
  )) || [
    "Connection terminated unexpectedly",
    "Connection terminated due to connection timeout",
    "timeout exceeded when trying to connect",
    "Query read timeout",
    "canceling statement due to statement timeout",
  ].includes(error.message);
}

const PRODUCER_TIMEOUT_MS = 3_000;
const MALFORMED_RETRY_MS = 5 * 60_000;
const UUID = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i;

class RedisUnavailableError extends Error {}

function isFatalRedisError(error: unknown): boolean {
  if (!(error instanceof Error)) return false;
  if (error instanceof TypeError || error instanceof ReferenceError || error instanceof RangeError)
    return true;
  if (/^(?:NOAUTH|WRONGPASS|NOPERM)\b/.test(error.message)) return true;
  if (error.message.startsWith("Redis version needs to be greater or equal")) return true;
  return error.name === "ReplyError" &&
    !/^(?:LOADING|TRYAGAIN|CLUSTERDOWN|MASTERDOWN|READONLY|BUSY)\b/.test(error.message);
}

export function processingPayload(event: OutboxEventRow): ProcessingJobPayload | null {
  let value = event.payload;
  if (typeof value === "string") {
    try {
      value = JSON.parse(value);
    } catch {
      return null;
    }
  }
  if (typeof value !== "object" || !value || Array.isArray(value)) return null;
  const { jobId, projectId, mediaAssetId, operation, parameters } = value as Record<string, unknown>;
  if (
    typeof jobId !== "string" || !UUID.test(jobId) ||
    jobId.toLowerCase() !== event.aggregate_id.toLowerCase() ||
    typeof projectId !== "string" || !UUID.test(projectId) ||
    typeof mediaAssetId !== "string" || !UUID.test(mediaAssetId) ||
    (operation !== EXTRACT_METADATA_JOB && operation !== GENERATE_THUMBNAIL_JOB &&
      operation !== TRANSCODE_JOB) ||
    (parameters !== undefined &&
      (typeof parameters !== "object" || !parameters || Array.isArray(parameters)))
  ) return null;
  return {
    jobId, projectId, mediaAssetId, operation,
    ...(parameters !== undefined ? { parameters: parameters as Record<string, unknown> } : {}),
    outboxEventId: event.id,
  };
}

/** The outbox owns retries. A failed connection must never replay buffered commands. */
export function createOutboxProducer(
  logger: WorkerLogger,
  queueName = MEDIA_PROCESSING_QUEUE,
) {
  getRedisConfig();

  function connect() {
    const client = createRedisConnection({
      connectTimeout: PRODUCER_TIMEOUT_MS,
      commandTimeout: PRODUCER_TIMEOUT_MS,
      maxRetriesPerRequest: 0,
      enableOfflineQueue: false,
      autoResendUnfulfilledCommands: false,
      retryStrategy: () => null,
    });
    const queue = createMediaQueue(queueName, { connection: client });
    const connection = {
      client, queue, fatalError: undefined as unknown,
      interruptEnqueue: undefined as ((error: unknown) => void) | undefined,
    };
    queue.on("error", (error) => {
      if (isFatalRedisError(error)) {
        connection.fatalError = error;
        connection.interruptEnqueue?.(error);
      }
      logger.warn({ code: (error as NodeJS.ErrnoException).code }, "Outbox Redis queue error");
    });
    return connection;
  }

  let connection: ReturnType<typeof connect> | undefined;
  async function close(): Promise<void> {
    const current = connection;
    connection = undefined;
    if (!current) return;
    current.client.disconnect();
    await current.queue.close();
  }

  const add: Queue<LumenJobPayload, LumenJobResult>["add"] = async (name, data, options) => {
    const current = connection ??= connect();
    let timer: NodeJS.Timeout | undefined;
    let enqueue: ReturnType<typeof current.queue.add> | undefined;
    try {
      if (current.fatalError) throw current.fatalError;
      const interruption = Promise.withResolvers<never>();
      current.interruptEnqueue = interruption.reject;
      timer = setTimeout(
        () => interruption.reject(new Error("Redis enqueue deadline exceeded")),
        PRODUCER_TIMEOUT_MS,
      );
      enqueue = current.queue.add(name, data, options);
      return await Promise.race([enqueue, interruption.promise]);
    } catch (error) {
      // Disconnect and drain the original BullMQ call before the publisher can retry.
      // Redis may already have accepted the command, so retries still reuse its job ID.
      await close().catch(() => logger.warn({}, "Outbox Redis queue close failed"));
      await enqueue?.catch(() => {});
      throw current.fatalError ?? error;
    } finally {
      clearTimeout(timer);
      current.interruptEnqueue = undefined;
    }
  };
  return { add, close };
}

export class OutboxPublisher {
  readonly batchSize: number;
  readonly pollIntervalMs: number;
  readonly leaseDurationMs: number;
  readonly publisherId: string;
  readonly logger: WorkerLogger;

  private isRunning: boolean = false;
  private pollTimer: NodeJS.Timeout | null = null;
  private isPollingActive: boolean = false;
  private inFlightPollPromise: Promise<number> | null = null;

  constructor(
    private db: Pick<Pool, "query">,
    private queue: Pick<Queue<LumenJobPayload, LumenJobResult>, "add">,
    options: OutboxPublisherOptions = {},
  ) {
    this.batchSize = integerSetting("OUTBOX_BATCH_SIZE", options.batchSize, 20, Number.MAX_SAFE_INTEGER);
    this.pollIntervalMs = integerSetting("OUTBOX_POLL_INTERVAL_MS", options.pollIntervalMs, 1000, MAX_TIMER_MS);
    this.leaseDurationMs = integerSetting("OUTBOX_LEASE_DURATION_MS", options.leaseDurationMs, 30000, MAX_TIMER_MS);
    this.publisherId =
      options.publisherId ?? `publisher-${process.pid}-${uuidv7().slice(0, 8)}`;
    this.logger = options.logger ?? defaultWorkerLogger;
  }

  /**
   * Starts periodic polling for unpublished outbox events.
   */
  start(onFatalError: (error: unknown) => void = (error) => {
    throw error;
  }): void {
    if (this.isRunning) {
      return;
    }
    this.isRunning = true;
    this.logger.info(
      {
        publisherId: this.publisherId,
        pollIntervalMs: this.pollIntervalMs,
        batchSize: this.batchSize,
        leaseDurationMs: this.leaseDurationMs,
      },
      "Outbox publisher started",
    );

    this.scheduleNextPoll(0, this.pollIntervalMs, onFatalError);
  }

  /**
   * Stops the publisher gracefully, ensuring any active batch finishes processing.
   */
  async stop(): Promise<void> {
    if (!this.isRunning && !this.inFlightPollPromise) {
      return;
    }
    this.isRunning = false;

    if (this.pollTimer) {
      clearTimeout(this.pollTimer);
      this.pollTimer = null;
    }

    if (this.inFlightPollPromise) {
      await this.inFlightPollPromise.catch(() => {});
    }

    this.logger.info(
      { publisherId: this.publisherId },
      "Outbox publisher stopped",
    );
  }

  private scheduleNextPoll(
    delayMs: number,
    retryDelayMs: number,
    onFatalError: (error: unknown) => void,
  ): void {
    if (!this.isRunning) {
      return;
    }

    this.pollTimer = setTimeout(async () => {
      this.pollTimer = null;
      if (!this.isRunning) return;

      try {
        const publishedCount = await this.pollOnce();
        // If we found a full batch, poll immediately again; otherwise wait pollIntervalMs
        const nextDelay =
          publishedCount >= this.batchSize ? 50 : this.pollIntervalMs;
        this.scheduleNextPoll(nextDelay, this.pollIntervalMs, onFatalError);
      } catch (error) {
        if (!this.isRunning) return;
        const redisUnavailable = error instanceof RedisUnavailableError;
        if (!redisUnavailable && !isTransientDatabaseError(error)) {
          this.isRunning = false;
          onFatalError(error);
          return;
        }
        this.logger.warn(
          { publisherId: this.publisherId, retryDelayMs },
          redisUnavailable
            ? "Outbox Redis connection unavailable; retrying"
            : "Outbox database connection unavailable; retrying",
        );
        this.scheduleNextPoll(
          retryDelayMs,
          Math.min(retryDelayMs * 2, Math.max(30_000, this.pollIntervalMs)),
          onFatalError,
        );
      }
    }, delayMs);
  }

  /**
   * Performs a single polling cycle:
   * 1. Claims and leases up to batchSize events inside a short DB transaction (FOR UPDATE SKIP LOCKED).
   * 2. Publishes claimed events to BullMQ with deterministic job IDs.
   * 3. Marks successfully dispatched events as published in PostgreSQL only if current lease ownership is verified.
   * 4. Releases locks and logs errors on failures conditionally for safe retry without clobbering newer leases.
   */
  async pollOnce(): Promise<number> {
    if (this.isPollingActive) {
      return 0;
    }

    this.isPollingActive = true;
    const pollPromise = this.executePollCycle(this.isRunning);
    this.inFlightPollPromise = pollPromise;

    try {
      return await pollPromise;
    } finally {
      this.isPollingActive = false;
      this.inFlightPollPromise = null;
    }
  }

  private async deferEvent(event: OutboxEventRow, message: string, delayMs: number): Promise<void> {
    await this.db.query(
      `WITH owned AS (SELECT id FROM outbox_events WHERE id = $1 FOR UPDATE SKIP LOCKED)
       UPDATE outbox_events
       SET locked_by = NULL, locked_until = NULL, last_error = $2,
           available_at = clock_timestamp() + ($5 * interval '1 millisecond')
       FROM owned
       WHERE outbox_events.id = owned.id AND published_at IS NULL
         AND locked_by = $3 AND attempts_count = $4 AND locked_until >= clock_timestamp();`,
      [event.id, message, this.publisherId, event.attempts_count, delayMs],
    );
  }

  private async executePollCycle(scheduled: boolean): Promise<number> {
    // One statement claims and commits atomically; pool.query owns the client on disconnect.
    const claimQuery = `
        WITH claimable AS (
          SELECT id
          FROM outbox_events
          WHERE published_at IS NULL
            AND aggregate_type = 'processing_job'
            AND event_type = 'processing_job.created'
            AND available_at <= NOW()
            AND (locked_until IS NULL OR locked_until < clock_timestamp())
          ORDER BY available_at, created_at, id
          LIMIT $1
          FOR UPDATE SKIP LOCKED
        )
        UPDATE outbox_events
        SET locked_by = $2,
            locked_until = clock_timestamp() + ($3 * interval '1 millisecond'),
            attempts_count = attempts_count + 1
        FROM claimable
        WHERE outbox_events.id = claimable.id
        RETURNING outbox_events.id,
                  outbox_events.aggregate_type,
                  outbox_events.aggregate_id,
                  outbox_events.event_type,
                  outbox_events.payload,
                  outbox_events.attempts_count;
      `;

    const claimStarted = performance.now();
    const { rows: claimedEvents } = await this.db.query<OutboxEventRow>(claimQuery, [
      this.batchSize,
      this.publisherId,
      this.leaseDurationMs,
    ]);

    if (claimedEvents.length === 0) {
      return 0;
    }

    this.logger.info(
      { publisherId: this.publisherId, count: claimedEvents.length },
      `Claimed ${claimedEvents.length} outbox event(s) for dispatch`,
    );

    // 2. Dispatch events to BullMQ and record completion
    let successCount = 0;

    for (const event of claimedEvents) {
      // The lease was set after the request began, so this local bound is conservative.
      if ((scheduled && !this.isRunning) || performance.now() - claimStarted >= this.leaseDurationMs)
        break;
      const customJobId = `outbox-${event.id}`;
      const payload = processingPayload(event);
      if (!payload) {
        const message = "Invalid outbox event payload";
        this.logger.error({ eventId: event.id, attempts: event.attempts_count }, message);
        await this.deferEvent(event, message, MALFORMED_RETRY_MS);
        continue;
      }
      try {
        await this.queue.add(payload.operation, payload, { jobId: customJobId });
      } catch (error) {
        if (isFatalRedisError(error)) throw error;
        const message = "Redis enqueue failed; delivery outcome may be uncertain";
        this.logger.warn({ eventId: event.id, attempts: event.attempts_count }, message);
        await this.deferEvent(event, message, Math.min(30_000, Math.max(1_000, this.pollIntervalMs)));
        // Leave the untouched batch suffix leased. The next owner will use the same IDs.
        throw new RedisUnavailableError(message, { cause: error });
      }

      // If acknowledgement is uncertain, leave the lease in place for safe redelivery.
      const markRes = await this.db.query(
        `WITH owned AS (SELECT id FROM outbox_events WHERE id = $1 FOR UPDATE SKIP LOCKED)
         UPDATE outbox_events
         SET published_at = NOW(),
             locked_by = NULL,
             locked_until = NULL,
             last_error = NULL
         FROM owned
         WHERE outbox_events.id = owned.id AND published_at IS NULL
           AND locked_by = $2 AND attempts_count = $3 AND locked_until >= clock_timestamp();`,
        [event.id, this.publisherId, event.attempts_count],
      );

      if (markRes.rowCount && markRes.rowCount > 0) {
        this.logger.info(
          {
            eventId: event.id,
            jobId: payload.jobId,
            queueJobId: customJobId,
            operation: payload.operation,
          },
          `Outbox event ${event.id} successfully published to BullMQ`,
        );
        successCount++;
      } else {
        this.logger.warn(
          { eventId: event.id, publisherId: this.publisherId },
          `Lease expired or ownership lost for outbox event ${event.id}; did not mark published`,
        );
      }
    }

    return successCount;
  }
}

export async function closeOutboxResources(
  publisher: Pick<OutboxPublisher, "stop">,
  producer: Pick<ReturnType<typeof createOutboxProducer>, "close">,
  db: Pick<Pool, "end">,
  heartbeat?: Pick<PipelineHeartbeatRunner, "stop">,
): Promise<void> {
  const errors: unknown[] = [];
  // Stop polling and heartbeat before disconnecting producer/pool. Close every resource even on failure.
  const cleanups: Array<() => Promise<void>> = [
    () => publisher.stop(),
    ...(heartbeat ? [() => heartbeat.stop()] : []),
    () => producer.close(),
    () => db.end(),
  ];
  for (const cleanup of cleanups) {
    try {
      await cleanup();
    } catch (error) {
      errors.push(error);
    }
  }
  if (errors.length) throw new AggregateError(errors, "Outbox cleanup failed");
}

/**
 * Standalone process runner when outbox-publisher.ts is executed directly.
 */
async function runStandalone(): Promise<void> {
  const SHUTDOWN_TIMEOUT_MS = 10000;
  const reliabilityConfig = getPipelineReliabilityConfig();
  const db = createDatabasePool({
    connectionTimeoutMillis: 2_000, statement_timeout: 4_000, query_timeout: 4_500,
  });
  const producer = createOutboxProducer(defaultWorkerLogger);
  const publisher = new OutboxPublisher(db, producer);
  const heartbeat = new PipelineHeartbeatRunner(
    db,
    "outbox_publisher",
    publisher.publisherId,
    {
      intervalMs: reliabilityConfig.heartbeatIntervalMs,
      retentionMs: reliabilityConfig.heartbeatRetentionMs,
      pruneBatchSize: reliabilityConfig.heartbeatPruneBatchSize,
      logger: publisher.logger,
    },
  );

  let isShuttingDown = false;

  const shutdown = async (signal?: NodeJS.Signals): Promise<void> => {
    if (isShuttingDown) return;
    isShuttingDown = true;

    publisher.logger.info(
      { signal },
      "Starting graceful outbox publisher shutdown",
    );

    const forceTimer = setTimeout(() => {
      publisher.logger.error({}, "Graceful shutdown timed out; forcing exit");
      // close() disconnects the owned socket before its first await.
      void producer.close().catch(() => {});
      process.exit(1);
    }, SHUTDOWN_TIMEOUT_MS);
    forceTimer.unref();

    try {
      await closeOutboxResources(publisher, producer, db, heartbeat);
      clearTimeout(forceTimer);
      publisher.logger.info({}, "Outbox publisher shutdown completed cleanly");
      process.exit(signal ? 0 : 1);
    } catch (err) {
      clearTimeout(forceTimer);
      publisher.logger.error({ err }, "Error during outbox publisher shutdown");
      process.exit(1);
    }
  };

  process.on("SIGINT", () => void shutdown("SIGINT"));
  process.on("SIGTERM", () => void shutdown("SIGTERM"));

  heartbeat.start();
  publisher.start((error) => {
    publisher.logger.error(
      { errorType: error instanceof Error ? error.name : "Unknown error",
        code: (error as NodeJS.ErrnoException | null)?.code },
      "Fatal outbox polling error",
    );
    void shutdown();
  });
}

if (import.meta.main) {
  void runStandalone();
}
