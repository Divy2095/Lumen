import { integerSetting, MAX_TIMER_MS } from "./media-processing.js";

export const DEFAULT_READINESS_CHECK_TIMEOUT_MS = 2_000;
export const DEFAULT_PIPELINE_HEARTBEAT_INTERVAL_MS = 10_000;
export const DEFAULT_PIPELINE_HEARTBEAT_STALE_MS = 30_000;
export const DEFAULT_PIPELINE_HEARTBEAT_RETENTION_MS = 86_400_000;
export const DEFAULT_PIPELINE_HEARTBEAT_PRUNE_BATCH_SIZE = 100;
export const DEFAULT_OUTBOX_UNPUBLISHED_DELAY_MS = 60_000;
export const DEFAULT_QUEUED_JOB_DELAY_MS = 120_000;

export const MAX_READINESS_CHECK_TIMEOUT_MS = 30_000;
export const MAX_PIPELINE_HEARTBEAT_PRUNE_BATCH_SIZE = 1_000;

export interface PipelineReliabilityConfig {
  readinessCheckTimeoutMs: number;
  heartbeatIntervalMs: number;
  heartbeatStaleMs: number;
  heartbeatRetentionMs: number;
  heartbeatPruneBatchSize: number;
  outboxUnpublishedDelayMs: number;
  queuedJobDelayMs: number;
}

export interface PipelineReliabilityConfigOverrides {
  readinessCheckTimeoutMs?: number | undefined;
  heartbeatIntervalMs?: number | undefined;
  heartbeatStaleMs?: number | undefined;
  heartbeatRetentionMs?: number | undefined;
  heartbeatPruneBatchSize?: number | undefined;
  outboxUnpublishedDelayMs?: number | undefined;
  queuedJobDelayMs?: number | undefined;
}

/**
 * Resolves validated configuration for readiness timeouts, durable component
 * heartbeats, bounded row pruning, and read-only backlog delay thresholds.
 *
 * Defaults apply only when environment variables are absent; empty or
 * malformed values fail closed.
 */
export function getPipelineReliabilityConfig(
  overrides: PipelineReliabilityConfigOverrides = {},
): PipelineReliabilityConfig {
  const readinessCheckTimeoutMs = integerSetting(
    "READINESS_CHECK_TIMEOUT_MS",
    overrides.readinessCheckTimeoutMs,
    DEFAULT_READINESS_CHECK_TIMEOUT_MS,
    MAX_READINESS_CHECK_TIMEOUT_MS,
    100,
  );
  const heartbeatIntervalMs = integerSetting(
    "PIPELINE_HEARTBEAT_INTERVAL_MS",
    overrides.heartbeatIntervalMs,
    DEFAULT_PIPELINE_HEARTBEAT_INTERVAL_MS,
    MAX_TIMER_MS,
    1_000,
  );
  const heartbeatStaleMs = integerSetting(
    "PIPELINE_HEARTBEAT_STALE_MS",
    overrides.heartbeatStaleMs,
    DEFAULT_PIPELINE_HEARTBEAT_STALE_MS,
    MAX_TIMER_MS,
    1_000,
  );
  if (heartbeatStaleMs <= heartbeatIntervalMs) {
    throw new Error(
      "PIPELINE_HEARTBEAT_STALE_MS must be greater than PIPELINE_HEARTBEAT_INTERVAL_MS",
    );
  }
  const heartbeatRetentionMs = integerSetting(
    "PIPELINE_HEARTBEAT_RETENTION_MS",
    overrides.heartbeatRetentionMs,
    DEFAULT_PIPELINE_HEARTBEAT_RETENTION_MS,
    MAX_TIMER_MS,
    1_000,
  );
  if (heartbeatRetentionMs < heartbeatStaleMs) {
    throw new Error(
      "PIPELINE_HEARTBEAT_RETENTION_MS must be greater than or equal to PIPELINE_HEARTBEAT_STALE_MS",
    );
  }
  const heartbeatPruneBatchSize = integerSetting(
    "PIPELINE_HEARTBEAT_PRUNE_BATCH_SIZE",
    overrides.heartbeatPruneBatchSize,
    DEFAULT_PIPELINE_HEARTBEAT_PRUNE_BATCH_SIZE,
    MAX_PIPELINE_HEARTBEAT_PRUNE_BATCH_SIZE,
    1,
  );
  const outboxUnpublishedDelayMs = integerSetting(
    "PIPELINE_OUTBOX_UNPUBLISHED_DELAY_MS",
    overrides.outboxUnpublishedDelayMs,
    DEFAULT_OUTBOX_UNPUBLISHED_DELAY_MS,
    MAX_TIMER_MS,
    1_000,
  );
  const queuedJobDelayMs = integerSetting(
    "PIPELINE_QUEUED_JOB_DELAY_MS",
    overrides.queuedJobDelayMs,
    DEFAULT_QUEUED_JOB_DELAY_MS,
    MAX_TIMER_MS,
    1_000,
  );

  return {
    readinessCheckTimeoutMs,
    heartbeatIntervalMs,
    heartbeatStaleMs,
    heartbeatRetentionMs,
    heartbeatPruneBatchSize,
    outboxUnpublishedDelayMs,
    queuedJobDelayMs,
  };
}
