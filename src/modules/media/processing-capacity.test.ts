import { it } from "node:test";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import type { Pool, PoolClient, QueryResult } from "pg";
import Fastify from "fastify";
import fp from "fastify-plugin";
import { getProcessingCapacityConfig } from "../../config/processing-capacity.js";
import { hashSha256 } from "../../shared/crypto.js";
import { mediaRoutes } from "./media.route.js";
import { MediaService } from "./media.service.js";
import { UploadClaimOutcomeUnknownError } from "./media.types.js";
import {
  ProcessingCapacityMetrics,
  ProcessingCapacityReconciler,
  queryProcessingCapacityOperationalSnapshot,
  reconcileProcessingCapacityReservations,
  releaseProcessingCapacityIfTerminal,
} from "./processing-capacity.js";

function asResult<T extends Record<string, unknown>>(
  rows: T[],
  command = "SELECT",
  rowCount = rows.length,
): QueryResult<T> {
  return { rows, rowCount, command, oid: 0, fields: [] };
}

it("resolves alpha default of 2 and rejects malformed capacity settings", () => {
  const saved = {
    max: process.env.MAX_ACTIVE_VIDEOS_PER_PROJECT,
    interval: process.env.PROCESSING_CAPACITY_RECONCILE_INTERVAL_MS,
    batch: process.env.PROCESSING_CAPACITY_RECONCILE_BATCH_SIZE,
  };
  try {
    delete process.env.MAX_ACTIVE_VIDEOS_PER_PROJECT;
    delete process.env.PROCESSING_CAPACITY_RECONCILE_INTERVAL_MS;
    delete process.env.PROCESSING_CAPACITY_RECONCILE_BATCH_SIZE;
    assert.deepEqual(getProcessingCapacityConfig(), {
      maxActiveVideosPerProject: 2,
      reconcileIntervalMs: 60_000,
      reconcileBatchSize: 50,
    });

    process.env.MAX_ACTIVE_VIDEOS_PER_PROJECT = "5";
    process.env.PROCESSING_CAPACITY_RECONCILE_INTERVAL_MS = "15000";
    process.env.PROCESSING_CAPACITY_RECONCILE_BATCH_SIZE = "25";
    assert.deepEqual(getProcessingCapacityConfig(), {
      maxActiveVideosPerProject: 5,
      reconcileIntervalMs: 15_000,
      reconcileBatchSize: 25,
    });

    for (const bad of ["", "0", "-1", "abc", "2.5", "1001"]) {
      process.env.MAX_ACTIVE_VIDEOS_PER_PROJECT = bad;
      assert.throws(() => getProcessingCapacityConfig());
    }
    process.env.MAX_ACTIVE_VIDEOS_PER_PROJECT = "2";
    process.env.PROCESSING_CAPACITY_RECONCILE_INTERVAL_MS = "999";
    assert.throws(() => getProcessingCapacityConfig());
    process.env.PROCESSING_CAPACITY_RECONCILE_INTERVAL_MS = "60000";
    process.env.PROCESSING_CAPACITY_RECONCILE_BATCH_SIZE = "501";
    assert.throws(() => getProcessingCapacityConfig());
  } finally {
    if (saved.max === undefined) delete process.env.MAX_ACTIVE_VIDEOS_PER_PROJECT;
    else process.env.MAX_ACTIVE_VIDEOS_PER_PROJECT = saved.max;
    if (saved.interval === undefined)
      delete process.env.PROCESSING_CAPACITY_RECONCILE_INTERVAL_MS;
    else process.env.PROCESSING_CAPACITY_RECONCILE_INTERVAL_MS = saved.interval;
    if (saved.batch === undefined)
      delete process.env.PROCESSING_CAPACITY_RECONCILE_BATCH_SIZE;
    else process.env.PROCESSING_CAPACITY_RECONCILE_BATCH_SIZE = saved.batch;
  }
});

it("claimUploadToken locks project -> asset, checks capacity, and preserves token on rejection", async () => {
  const projectId = randomUUID();
  const assetId = randomUUID();
  const rawToken = "secret-upload-token-value";
  const tokenHash = hashSha256(rawToken);
  const steps: string[] = [];
  let activeCount = 2;
  let tokenIntact = true;
  let reservationInserted = false;
  let rolledBack = false;
  let committed = false;
  let releasedWithError: boolean | undefined;

  const clientQuery = async (sql: string) => {
    const normalized = sql.replace(/\s+/g, " ").trim();
    steps.push(normalized);
    if (normalized === "BEGIN" || normalized.startsWith("SET LOCAL ")) {
      return asResult([], normalized.split(" ")[0]);
    }
    if (normalized === "ROLLBACK") {
      rolledBack = true;
      return asResult([], "ROLLBACK");
    }
    if (normalized === "COMMIT") {
      committed = true;
      return asResult([], "COMMIT");
    }
    if (normalized.includes("FROM projects WHERE id = $1 FOR UPDATE")) {
      return asResult([{ id: projectId }], "SELECT");
    }
    if (normalized.includes("FROM media_assets WHERE id = $1 FOR UPDATE")) {
      return asResult(
        [
          {
            id: assetId,
            project_id: projectId,
            storage_destination_id: null,
            status: "uploading",
            upload_token_hash: tokenIntact ? tokenHash : null,
            token_expired: false,
            upload_claim_id: null,
            consumed_token_hash: tokenIntact ? null : tokenHash,
          },
        ],
        "SELECT",
      );
    }
    if (
      normalized.includes(
        "FROM processing_capacity_reservations WHERE project_id = $1 AND released_at IS NULL",
      )
    ) {
      return asResult([{ active_count: activeCount }], "SELECT");
    }
    if (normalized.startsWith("UPDATE media_assets SET upload_token_hash = NULL")) {
      tokenIntact = false;
      return asResult(
        [
          {
            id: assetId,
            project_id: projectId,
            file_size_bytes: "16",
            storage_key: `media/${projectId}/${assetId}/uploads/claim/original.mp4`,
            storage_destination_id: null,
            upload_claim_id: null,
          },
        ],
        "UPDATE",
      );
    }
    if (normalized.startsWith("INSERT INTO processing_capacity_reservations")) {
      reservationInserted = true;
      return asResult([], "INSERT", 1);
    }
    throw new Error(`Unexpected SQL: ${normalized}`);
  };

  const metrics = new ProcessingCapacityMetrics();
  const db = {
    query: clientQuery,
    connect: async () =>
      ({
        query: clientQuery,
        release(err?: boolean) {
          releasedWithError = err;
        },
      }) as unknown as PoolClient,
  } as unknown as Pool;

  const service = new MediaService(db, undefined, {
    maxActiveVideosPerProject: 2,
    metrics,
  });

  // 1. At capacity: rejects, rolls back, preserves token, inserts no reservation.
  const rejected = await service.claimUploadToken(
    assetId,
    rawToken,
    60_000,
    0,
    undefined,
    undefined,
    projectId,
  );
  assert.deepEqual(rejected, {
    claimed: false,
    reason: "processing_capacity_exceeded",
    activeCount: 2,
    limit: 2,
  });
  assert.equal(tokenIntact, true);
  assert.equal(reservationInserted, false);
  assert.equal(rolledBack, true);
  assert.equal(committed, false);
  assert.equal(releasedWithError, false);
  assert.equal(metrics.snapshot().rejectionsTotal, 1);

  const projectLockIdx = steps.findIndex((s) =>
    s.includes("FROM projects WHERE id = $1 FOR UPDATE"),
  );
  const assetLockIdx = steps.findIndex((s) =>
    s.includes("FROM media_assets WHERE id = $1 FOR UPDATE"),
  );
  const countIdx = steps.findIndex((s) =>
    s.includes("FROM processing_capacity_reservations WHERE project_id = $1"),
  );
  assert.ok(projectLockIdx >= 0 && assetLockIdx > projectLockIdx && countIdx > assetLockIdx);

  // 2. When token is invalid, returns invalid_token BEFORE checking capacity.
  steps.length = 0;
  const invalid = await service.claimUploadToken(
    assetId,
    "wrong-token",
    60_000,
    0,
    undefined,
    undefined,
    projectId,
  );
  assert.deepEqual(invalid, { claimed: false, reason: "invalid_token" });
  assert.equal(
    steps.some((s) => s.includes("FROM processing_capacity_reservations")),
    false,
  );
});

it("claimUploadToken fences uncertain COMMIT outcome without retrying blindly", async () => {
  const projectId = randomUUID();
  const assetId = randomUUID();
  const rawToken = "secret-upload-token";
  const tokenHash = hashSha256(rawToken);
  let destroyed = false;
  let commitCalls = 0;

  const clientQuery = async (sql: string, values?: unknown[]) => {
    const normalized = sql.replace(/\s+/g, " ").trim();
    if (normalized === "BEGIN" || normalized.startsWith("SET LOCAL ")) {
      return asResult([], "OK");
    }
    if (normalized.includes("FROM projects WHERE id = $1 FOR UPDATE")) {
      return asResult([{ id: projectId }], "SELECT");
    }
    if (normalized.includes("FROM media_assets WHERE id = $1 FOR UPDATE")) {
      return asResult(
        [
          {
            id: assetId,
            project_id: projectId,
            storage_destination_id: null,
            status: "uploading",
            upload_token_hash: tokenHash,
            token_expired: false,
            upload_claim_id: null,
            consumed_token_hash: null,
          },
        ],
        "SELECT",
      );
    }
    if (normalized.includes("FROM processing_capacity_reservations")) {
      return asResult([{ active_count: 1 }], "SELECT");
    }
    if (normalized.startsWith("UPDATE media_assets SET upload_token_hash = NULL")) {
      return asResult(
        [
          {
            id: assetId,
            project_id: projectId,
            file_size_bytes: "16",
            storage_key: `media/${projectId}/${assetId}/uploads/${String(values?.[2])}/original.mp4`,
            storage_destination_id: null,
            upload_claim_id: String(values?.[2]),
          },
        ],
        "UPDATE",
      );
    }
    if (normalized.startsWith("INSERT INTO processing_capacity_reservations")) {
      return asResult([], "INSERT", 1);
    }
    if (normalized === "COMMIT") {
      commitCalls++;
      throw new Error("connection lost during COMMIT");
    }
    if (normalized === "ROLLBACK") {
      assert.fail("must not send ROLLBACK after COMMIT was attempted");
    }
    throw new Error(`Unexpected SQL: ${normalized}`);
  };

  const db = {
    query: clientQuery,
    connect: async () =>
      ({
        query: clientQuery,
        release(err?: boolean) {
          destroyed = err === true;
        },
      }) as unknown as PoolClient,
  } as unknown as Pool;

  const service = new MediaService(db, undefined, { maxActiveVideosPerProject: 2 });
  await assert.rejects(
    service.claimUploadToken(assetId, rawToken, 60_000, 0, undefined, undefined, projectId),
    UploadClaimOutcomeUnknownError,
  );
  assert.equal(commitCalls, 1);
  assert.equal(destroyed, true);
});

it("upload route returns 429 processing_capacity_exceeded without Retry-After and logs no secret", async () => {
  const projectId = randomUUID();
  const assetId = randomUUID();
  const rawToken = "do-not-log-this-upload-token";
  const tokenHash = hashSha256(rawToken);
  const logs: Record<string, unknown>[] = [];
  const metrics = new ProcessingCapacityMetrics();

  const query = async (sql: string) => {
    const normalized = sql.replace(/\s+/g, " ").trim();
    if (normalized === "BEGIN" || normalized.startsWith("SET LOCAL ") || normalized === "ROLLBACK") {
      return asResult([], "OK");
    }
    if (normalized.includes("FROM media_assets WHERE id = $1;") && normalized.includes("consumed_token_hash")) {
      return asResult(
        [
          {
            id: assetId,
            project_id: projectId,
            file_size_bytes: "16",
            storage_key: `media/${projectId}/${assetId}/original.mp4`,
            storage_destination_id: null,
            status: "uploading",
            upload_token_hash: tokenHash,
            token_expired: false,
            consumed_token_hash: null,
          },
        ],
        "SELECT",
      );
    }
    if (normalized.includes("FROM projects WHERE id = $1 FOR UPDATE")) {
      return asResult([{ id: projectId }], "SELECT");
    }
    if (normalized.includes("FROM media_assets WHERE id = $1 FOR UPDATE")) {
      return asResult(
        [
          {
            id: assetId,
            project_id: projectId,
            storage_destination_id: null,
            status: "uploading",
            upload_token_hash: tokenHash,
            token_expired: false,
            upload_claim_id: null,
            consumed_token_hash: null,
          },
        ],
        "SELECT",
      );
    }
    if (normalized.includes("FROM processing_capacity_reservations")) {
      return asResult([{ active_count: 2 }], "SELECT");
    }
    throw new Error(`Unexpected SQL: ${normalized}`);
  };

  const db = {
    query,
    connect: async () => ({ query, release() {} }),
  } as unknown as Pool;

  const app = Fastify({ logger: false });
  app.log.info = ((obj: unknown) => {
    if (obj && typeof obj === "object") logs.push(obj as Record<string, unknown>);
  }) as typeof app.log.info;
  app.addContentTypeParser(/^video\/mp4/i, (_req, _payload, done) => done(null));
  app.register(
    fp(async (instance) => {
      instance.decorate("db", db);
      instance.decorate("authenticateApiKey", async () => {});
    }),
  );
  app.register(mediaRoutes, {
    maxActiveVideosPerProject: 2,
    capacityMetrics: metrics,
  });
  await app.ready();
  try {
    const res = await app.inject({
      method: "PUT",
      url: `/v1/media/${assetId}/upload`,
      headers: {
        authorization: `Bearer ${rawToken}`,
        "content-type": "video/mp4",
        "content-length": "16",
      },
      payload: Buffer.alloc(16, 1),
    });
    assert.equal(res.statusCode, 429);
    assert.equal(res.headers["retry-after"], undefined);
    assert.deepEqual(res.json(), {
      error: "processing_capacity_exceeded",
      message: "Project has reached its active video processing capacity limit",
    });
    assert.equal(metrics.snapshot().rejectionsTotal, 1);
    const rejectedLog = logs.find((entry) => entry.event === "processing_capacity.rejected");
    assert.ok(rejectedLog);
    assert.equal(rejectedLog.projectId, projectId);
    assert.equal(rejectedLog.assetId, assetId);
    assert.equal(rejectedLog.reason, "processing_capacity_exceeded");
    assert.equal(JSON.stringify(rejectedLog).includes(rawToken), false);
    assert.equal(JSON.stringify(rejectedLog).includes(tokenHash), false);
  } finally {
    await app.close();
  }
});

it("release, reconciliation, operational snapshot, and reconciler stay low-cardinality and idempotent", async () => {
  const assetA = randomUUID();
  const assetB = randomUUID();
  const projectA = randomUUID();
  const metrics = new ProcessingCapacityMetrics();
  const logs: Record<string, unknown>[] = [];
  const logger = {
    info(obj: Record<string, unknown>) {
      logs.push(obj);
    },
    warn(obj: Record<string, unknown>) {
      logs.push(obj);
    },
    error(obj: Record<string, unknown>) {
      logs.push(obj);
    },
  };

  // Terminal release SQL excludes uploading expiry and export confirm columns.
  let seenReleaseSql = "";
  const direct = await releaseProcessingCapacityIfTerminal(
    {
      query: async (sql: string) => {
        seenReleaseSql = sql;
        return asResult([{ release_reason: "processing_terminal" }], "UPDATE", 1);
      },
    } as unknown as Pick<PoolClient, "query">,
    assetA,
    projectA,
    { metrics, source: "direct" },
  );
  assert.deepEqual(direct, { released: true, reason: "processing_terminal" });
  assert.doesNotMatch(seenReleaseSql, /upload_claim_deadline_at|export_confirmed_at|export_outputs_deleted_at/);

  // Reconciler uses SKIP LOCKED and reports exactly-once release counts.
  const releasedSet = new Set<string>();
  const query = async (sql: string, values?: unknown[]) => {
    const normalized = sql.replace(/\s+/g, " ").trim();
    if (normalized === "BEGIN" || normalized.startsWith("SET LOCAL ") || normalized === "COMMIT" || normalized === "ROLLBACK") {
      return asResult([], "OK");
    }
    if (normalized.includes("FROM processing_capacity_reservations r JOIN media_assets a")) {
      const pending = [
        { media_asset_id: assetA, project_id: projectA },
        { media_asset_id: assetB, project_id: projectA },
      ].filter((row) => !releasedSet.has(row.media_asset_id));
      return asResult(pending, "SELECT");
    }
    if (normalized.includes("FOR UPDATE SKIP LOCKED")) {
      // Simulate assetB held by another upload recovery / worker lease lock.
      return asResult(values?.[0] === assetA ? [{ id: assetA }] : [], "SELECT");
    }
    if (normalized.includes("UPDATE processing_capacity_reservations r")) {
      const id = String(values?.[0]);
      if (releasedSet.has(id)) return asResult([], "UPDATE", 0);
      releasedSet.add(id);
      return asResult([{ release_reason: "processing_terminal" }], "UPDATE", 1);
    }
    if (normalized.includes("PERCENTILE_CONT(0.5)")) {
      return asResult(
        [
          {
            active_reservations: 1,
            oldest_active_reservation_age_ms: 4200.4,
            queued_jobs: 2,
            oldest_queued_job_age_ms: 1850.2,
            output_sample_count: 3,
            output_avg_ms: 2100.1,
            output_p50_ms: 1900.0,
            output_p95_ms: 3400.9,
            output_max_ms: 3500.0,
          },
        ],
        "SELECT",
      );
    }
    throw new Error(`Unexpected SQL: ${normalized}`);
  };
  const db = {
    query,
    connect: async () => ({ query, release() {} }),
  } as unknown as Pool;

  const pass1 = await reconcileProcessingCapacityReservations(db, {
    batchSize: 10,
    metrics,
    logger,
  });
  assert.equal(pass1.scanned, 2);
  assert.equal(pass1.released, 1);
  assert.equal(pass1.skippedLockedOrChanged, 1);
  assert.equal(pass1.errors, 0);
  assert.equal(pass1.releasedByReason.processing_terminal, 1);

  const snapshot = await queryProcessingCapacityOperationalSnapshot(db);
  assert.deepEqual(snapshot, {
    activeReservations: 1,
    oldestActiveReservationAgeMs: 4200,
    queuedJobs: 2,
    oldestQueuedJobAgeMs: 1850,
    acceptedToFirstOutput: {
      sampleCount: 3,
      avgMs: 2100,
      p50Ms: 1900,
      p95Ms: 3401,
      maxMs: 3500,
    },
  });

  // Low-cardinality counters never expose project/asset IDs.
  const countersJson = JSON.stringify(metrics.snapshot());
  assert.equal(countersJson.includes(projectA), false);
  assert.equal(countersJson.includes(assetA), false);
  assert.equal(countersJson.includes(assetB), false);

  const reconciler = new ProcessingCapacityReconciler(db, {
    pollIntervalMs: 60_000,
    batchSize: 10,
    metrics,
    logger,
  });
  const once = await reconciler.runOnce();
  assert.equal(once.released, 0);
  assert.ok(logs.some((entry) => entry.event === "processing_capacity.metrics"));
  reconciler.start();
  await reconciler.stop();
});
