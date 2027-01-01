import { it } from "node:test";
import assert from "node:assert/strict";
import type { Pool, PoolClient, QueryConfig, QueryResult } from "pg";
import {
  PipelineStatusMonitor,
  queryPipelineStatusSnapshot,
  readPipelineStatusReadOnly,
} from "./pipeline-status.js";

function asResult(rows: Record<string, unknown>[]): QueryResult {
  return { rows, rowCount: rows.length, command: "SELECT", oid: 0, fields: [] };
}

interface MockFixture {
  heartbeats?: Record<string, unknown>[];
  diagnostics?: Record<string, unknown>;
  capacity?: Record<string, unknown>;
  fail?: Error;
}

function makeDb(getFixture: () => MockFixture) {
  const calls: string[] = [];
  let releasedWithError: boolean | undefined;

  const query = async (input: string | QueryConfig) => {
    const sql = typeof input === "string" ? input : input.text;
    calls.push(sql.replace(/\s+/g, " ").trim());
    const fixture = getFixture();
    if (sql === "BEGIN READ ONLY" || sql.startsWith("SET LOCAL ") || sql === "ROLLBACK") {
      return asResult([]);
    }
    if (fixture.fail) {
      throw fixture.fail;
    }
    if (sql.includes("FROM pipeline_component_heartbeats")) {
      return asResult(fixture.heartbeats ?? []);
    }
    if (sql.includes("WITH outbox_backlog AS")) {
      return asResult([
        fixture.diagnostics ?? {
          unpublished_events: 0,
          deferred_unpublished_events: 0,
          oldest_unpublished_age_ms: null,
          last_outbox_published_at: null,
          processing_jobs: 0,
          valid_lease_jobs: 0,
          oldest_valid_lease_job_age_ms: null,
          expired_lease_jobs: 0,
          oldest_expired_lease_age_ms: null,
          last_job_completed_at: null,
          last_output_created_at: null,
        },
      ]);
    }
    if (sql.includes("PERCENTILE_CONT(0.5)")) {
      return asResult([
        fixture.capacity ?? {
          active_reservations: 0,
          oldest_active_reservation_age_ms: null,
          queued_jobs: 0,
          oldest_queued_job_age_ms: null,
          output_sample_count: 0,
          output_avg_ms: null,
          output_p50_ms: null,
          output_p95_ms: null,
          output_max_ms: null,
        },
      ]);
    }
    throw new Error(`Unexpected SQL: ${sql}`);
  };

  const db = {
    query,
    connect: async () =>
      ({
        query,
        release(err?: boolean) {
          releasedWithError = err;
        },
      }) as unknown as PoolClient,
  } as unknown as Pool;

  return { db, calls, getReleasedWithError: () => releasedWithError };
}

it("reports idle cleanly when heartbeats are fresh and no backlog exists", async () => {
  const now = new Date("2027-01-01T00:00:00.000Z");
  const { db, calls, getReleasedWithError } = makeDb(() => ({
    heartbeats: [
      {
        component: "outbox_publisher",
        fresh_instances: 1,
        stale_instances: 0,
        stopped_instances: 0,
        last_heartbeat_at: now,
        latest_seen_heartbeat_at: now,
        newest_active_heartbeat_age_ms: 1200.4,
      },
      {
        component: "media_worker",
        fresh_instances: 2,
        stale_instances: 0,
        stopped_instances: 1,
        last_heartbeat_at: now,
        latest_seen_heartbeat_at: now,
        newest_active_heartbeat_age_ms: 800.1,
      },
    ],
    diagnostics: {
      unpublished_events: 0,
      deferred_unpublished_events: 0,
      oldest_unpublished_age_ms: null,
      last_outbox_published_at: new Date("2026-12-31T23:55:00.000Z"),
      processing_jobs: 0,
      valid_lease_jobs: 0,
      oldest_valid_lease_job_age_ms: null,
      expired_lease_jobs: 0,
      oldest_expired_lease_age_ms: null,
      last_job_completed_at: new Date("2026-12-31T23:56:00.000Z"),
      last_output_created_at: new Date("2026-12-31T23:56:01.000Z"),
    },
  }));

  const snapshot = await readPipelineStatusReadOnly(db);
  assert.equal(snapshot.state, "idle");
  assert.deepEqual(snapshot.warnings, []);
  assert.equal(calls[0], "BEGIN READ ONLY");
  assert.equal(calls.at(-1), "ROLLBACK");
  assert.equal(getReleasedWithError(), false);
  assert.deepEqual(snapshot.thresholds, {
    heartbeatStaleMs: 30_000,
    outboxUnpublishedDelayMs: 60_000,
    queuedJobDelayMs: 120_000,
  });
  assert.deepEqual(snapshot.progress, {
    lastOutboxPublishedAt: "2026-12-31T23:55:00.000Z",
    lastJobCompletedAt: "2026-12-31T23:56:00.000Z",
    lastOutputCreatedAt: "2026-12-31T23:56:01.000Z",
  });
});

it("treats slow lease-valid jobs as active while flagging expired leases independently", async () => {
  const now = new Date("2027-01-01T00:00:00.000Z");
  let fixture: MockFixture = {
    heartbeats: [
      {
        component: "outbox_publisher",
        fresh_instances: 1,
        stale_instances: 0,
        stopped_instances: 0,
        last_heartbeat_at: now,
        latest_seen_heartbeat_at: now,
        newest_active_heartbeat_age_ms: 500,
      },
      {
        component: "media_worker",
        fresh_instances: 1,
        stale_instances: 0,
        stopped_instances: 0,
        last_heartbeat_at: now,
        latest_seen_heartbeat_age_ms: 500,
      },
    ],
    diagnostics: {
      unpublished_events: 0,
      deferred_unpublished_events: 0,
      oldest_unpublished_age_ms: null,
      last_outbox_published_at: now,
      processing_jobs: 1,
      valid_lease_jobs: 1,
      oldest_valid_lease_job_age_ms: 600_000,
      expired_lease_jobs: 0,
      oldest_expired_lease_age_ms: null,
      last_job_completed_at: null,
      last_output_created_at: null,
    },
  };
  const { db } = makeDb(() => fixture);

  const slowValid = await queryPipelineStatusSnapshot(db);
  assert.equal(slowValid.state, "active");
  assert.deepEqual(slowValid.warnings, []);
  assert.equal(slowValid.backlog?.validLeaseJobs, 1);
  assert.equal(slowValid.backlog?.expiredLeaseJobs, 0);

  fixture = {
    ...fixture,
    diagnostics: {
      ...fixture.diagnostics,
      processing_jobs: 2,
      valid_lease_jobs: 1,
      expired_lease_jobs: 1,
      oldest_expired_lease_age_ms: 15_000,
    },
  };
  const withExpired = await queryPipelineStatusSnapshot(db);
  assert.equal(withExpired.state, "delayed");
  assert.deepEqual(withExpired.warnings, ["expired_job_leases"]);
  assert.equal(withExpired.backlog?.validLeaseJobs, 1);
  assert.equal(withExpired.backlog?.expiredLeaseJobs, 1);
});

it("distinguishes delayed backlog, multi-replica stale instances, and unreadable diagnostics", async () => {
  const now = new Date("2027-01-01T00:00:00.000Z");
  let fixture: MockFixture = {
    heartbeats: [
      {
        component: "outbox_publisher",
        fresh_instances: 1,
        stale_instances: 1,
        stopped_instances: 0,
        last_heartbeat_at: now,
        latest_seen_heartbeat_at: now,
        newest_active_heartbeat_age_ms: 2_000,
      },
      {
        component: "media_worker",
        fresh_instances: 0,
        stale_instances: 0,
        stopped_instances: 0,
        last_heartbeat_at: null,
        latest_seen_heartbeat_at: null,
        newest_active_heartbeat_age_ms: null,
      },
    ],
    diagnostics: {
      unpublished_events: 2,
      deferred_unpublished_events: 1,
      oldest_unpublished_age_ms: 60_000,
      last_outbox_published_at: null,
      processing_jobs: 0,
      valid_lease_jobs: 0,
      oldest_valid_lease_job_age_ms: null,
      expired_lease_jobs: 0,
      oldest_expired_lease_age_ms: null,
      last_job_completed_at: null,
      last_output_created_at: null,
    },
    capacity: {
      active_reservations: 2,
      oldest_active_reservation_age_ms: 130_000,
      queued_jobs: 1,
      oldest_queued_job_age_ms: 120_000,
      output_sample_count: 1,
      output_avg_ms: 5_000,
      output_p50_ms: 5_000,
      output_p95_ms: 5_000,
      output_max_ms: 5_000,
    },
  };
  const { db } = makeDb(() => fixture);

  const delayed = await queryPipelineStatusSnapshot(db);
  assert.equal(delayed.state, "delayed");
  assert.deepEqual(delayed.warnings, [
    "outbox_unpublished_delayed",
    "queued_jobs_delayed",
    "outbox_publisher_stale_instance",
    "media_worker_unavailable",
  ]);
  assert.equal(delayed.heartbeats?.outbox_publisher.healthy, true);
  assert.equal(delayed.heartbeats?.outbox_publisher.staleInstances, 1);
  assert.equal(delayed.backlog?.deferredUnpublishedEvents, 1);
  assert.equal(delayed.capacity?.activeReservations, 2);
  assert.equal(delayed.capacity?.acceptedToFirstOutput.p95Ms, 5_000);

  fixture = { fail: Object.assign(new Error("password=topsecret"), { code: "42P01" }) };
  const unknown = await queryPipelineStatusSnapshot(db);
  assert.equal(unknown.state, "unknown");
  assert.deepEqual(unknown.warnings, ["diagnostics_unavailable"]);
  assert.equal(unknown.error.code, "schema_unavailable");
  assert.equal(JSON.stringify(unknown).includes("topsecret"), false);
});

it("emits structured transition logs only on delay, recovery, or unknown transitions", async () => {
  const now = new Date("2027-01-01T00:00:00.000Z");
  let fixture: MockFixture = {
    heartbeats: [
      {
        component: "outbox_publisher",
        fresh_instances: 1,
        stale_instances: 0,
        stopped_instances: 0,
        last_heartbeat_at: now,
        latest_seen_heartbeat_at: now,
        newest_active_heartbeat_age_ms: 500,
      },
      {
        component: "media_worker",
        fresh_instances: 1,
        stale_instances: 0,
        stopped_instances: 0,
        last_heartbeat_at: now,
        latest_seen_heartbeat_age_ms: 500,
      },
    ],
  };
  const logs: Array<{ level: string; fields: Record<string, unknown> }> = [];
  const { db } = makeDb(() => fixture);
  const monitor = new PipelineStatusMonitor(db, {
    intervalMs: 60_000,
    logger: {
      info: (fields) => logs.push({ level: "info", fields }),
      warn: (fields) => logs.push({ level: "warn", fields }),
      error: (fields) => logs.push({ level: "error", fields }),
    },
  });

  // Initial idle observation produces no noise.
  await monitor.evaluateOnce();
  await monitor.evaluateOnce();
  assert.equal(logs.length, 0);

  // Transition to delayed logs once.
  fixture = {
    ...fixture,
    diagnostics: {
      unpublished_events: 1,
      deferred_unpublished_events: 0,
      oldest_unpublished_age_ms: 70_000,
      last_outbox_published_at: null,
      processing_jobs: 0,
      valid_lease_jobs: 0,
      oldest_valid_lease_job_age_ms: null,
      expired_lease_jobs: 0,
      oldest_expired_lease_age_ms: null,
      last_job_completed_at: null,
      last_output_created_at: null,
    },
  };
  await monitor.evaluateOnce();
  await monitor.evaluateOnce();
  assert.equal(logs.length, 1);
  assert.equal(logs[0]?.level, "warn");
  assert.equal(logs[0]?.fields.event, "pipeline.status_delayed");
  assert.equal(logs[0]?.fields.previousState, "idle");

  // Transition to unknown logs once.
  fixture = { fail: new Error("statement timeout") };
  await monitor.evaluateOnce();
  assert.equal(logs.length, 2);
  assert.equal(logs[1]?.fields.event, "pipeline.status_unknown");
  assert.equal(logs[1]?.fields.errorCode, "timeout");

  // Recovery back to idle logs once.
  fixture = {
    heartbeats: [
      {
        component: "outbox_publisher",
        fresh_instances: 1,
        stale_instances: 0,
        stopped_instances: 0,
        last_heartbeat_at: now,
        latest_seen_heartbeat_at: now,
        newest_active_heartbeat_age_ms: 500,
      },
      {
        component: "media_worker",
        fresh_instances: 1,
        stale_instances: 0,
        stopped_instances: 0,
        last_heartbeat_at: now,
        latest_seen_heartbeat_age_ms: 500,
      },
    ],
  };
  await monitor.evaluateOnce();
  await monitor.evaluateOnce();
  assert.equal(logs.length, 3);
  assert.equal(logs[2]?.level, "info");
  assert.equal(logs[2]?.fields.event, "pipeline.status_recovered");
  assert.equal(logs[2]?.fields.previousState, "unknown");
  assert.equal(logs[2]?.fields.state, "idle");
});
