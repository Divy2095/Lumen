import { it } from "node:test";
import assert from "node:assert/strict";
import { getPipelineReliabilityConfig } from "./pipeline-reliability.js";

const ENV_KEYS = [
  "READINESS_CHECK_TIMEOUT_MS",
  "PIPELINE_HEARTBEAT_INTERVAL_MS",
  "PIPELINE_HEARTBEAT_STALE_MS",
  "PIPELINE_HEARTBEAT_RETENTION_MS",
  "PIPELINE_HEARTBEAT_PRUNE_BATCH_SIZE",
  "PIPELINE_OUTBOX_UNPUBLISHED_DELAY_MS",
  "PIPELINE_QUEUED_JOB_DELAY_MS",
] as const;

it("returns documented defaults when env vars are absent and accepts valid overrides", () => {
  const saved = Object.fromEntries(ENV_KEYS.map((key) => [key, process.env[key]]));
  try {
    for (const key of ENV_KEYS) delete process.env[key];
    assert.deepEqual(getPipelineReliabilityConfig(), {
      readinessCheckTimeoutMs: 2_000,
      heartbeatIntervalMs: 10_000,
      heartbeatStaleMs: 30_000,
      heartbeatRetentionMs: 86_400_000,
      heartbeatPruneBatchSize: 100,
      outboxUnpublishedDelayMs: 60_000,
      queuedJobDelayMs: 120_000,
    });

    process.env.READINESS_CHECK_TIMEOUT_MS = "1500";
    process.env.PIPELINE_HEARTBEAT_INTERVAL_MS = "5000";
    process.env.PIPELINE_HEARTBEAT_STALE_MS = "15000";
    process.env.PIPELINE_HEARTBEAT_RETENTION_MS = "60000";
    process.env.PIPELINE_HEARTBEAT_PRUNE_BATCH_SIZE = "25";
    process.env.PIPELINE_OUTBOX_UNPUBLISHED_DELAY_MS = "45000";
    process.env.PIPELINE_QUEUED_JOB_DELAY_MS = "90000";

    assert.deepEqual(getPipelineReliabilityConfig(), {
      readinessCheckTimeoutMs: 1_500,
      heartbeatIntervalMs: 5_000,
      heartbeatStaleMs: 15_000,
      heartbeatRetentionMs: 60_000,
      heartbeatPruneBatchSize: 25,
      outboxUnpublishedDelayMs: 45_000,
      queuedJobDelayMs: 90_000,
    });
  } finally {
    for (const key of ENV_KEYS) {
      if (saved[key] === undefined) delete process.env[key];
      else process.env[key] = saved[key];
    }
  }
});

it("fails closed on empty, malformed, out-of-range, or inconsistent thresholds", () => {
  const saved = Object.fromEntries(ENV_KEYS.map((key) => [key, process.env[key]]));
  try {
    for (const key of ENV_KEYS) delete process.env[key];
    assert.throws(() =>
      getPipelineReliabilityConfig({
        heartbeatIntervalMs: 10_000,
        heartbeatStaleMs: 10_000,
      }),
      /PIPELINE_HEARTBEAT_STALE_MS must be greater than PIPELINE_HEARTBEAT_INTERVAL_MS/,
    );
    assert.throws(() =>
      getPipelineReliabilityConfig({
        heartbeatIntervalMs: 5_000,
        heartbeatStaleMs: 20_000,
        heartbeatRetentionMs: 15_000,
      }),
      /PIPELINE_HEARTBEAT_RETENTION_MS must be greater than or equal to PIPELINE_HEARTBEAT_STALE_MS/,
    );
    assert.throws(() =>
      getPipelineReliabilityConfig({ readinessCheckTimeoutMs: 50 }),
    );
    assert.throws(() =>
      getPipelineReliabilityConfig({ heartbeatPruneBatchSize: 1_001 }),
    );

    process.env.PIPELINE_HEARTBEAT_INTERVAL_MS = "";
    assert.throws(() => getPipelineReliabilityConfig());
    process.env.PIPELINE_HEARTBEAT_INTERVAL_MS = "10000";
    process.env.PIPELINE_OUTBOX_UNPUBLISHED_DELAY_MS = "abc";
    assert.throws(() => getPipelineReliabilityConfig());
  } finally {
    for (const key of ENV_KEYS) {
      if (saved[key] === undefined) delete process.env[key];
      else process.env[key] = saved[key];
    }
  }
});
