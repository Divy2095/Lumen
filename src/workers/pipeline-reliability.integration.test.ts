import "../test/integration-preload.js";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { connect, createServer, type Socket } from "node:net";
import { after, before, it } from "node:test";
import fp from "fastify-plugin";
import { Redis } from "ioredis";
import { buildApp } from "../app.js";
import { getRateLimitConfig } from "../config/rate-limit.js";
import { getRedisConfig } from "../config/redis.js";
import { createRedisReadinessChecker } from "../modules/health/redis-readiness.js";
import authenticatePlugin from "../plugins/authenticate.js";
import { createRateLimiter, RedisRateLimitStore } from "../plugins/rate-limit.js";
import { mediaRoutes } from "../modules/media/media.route.js";
import { hashSha256 } from "../shared/crypto.js";
import { assertTestDatabase, TestPool } from "../test/db-guard.js";
import { PipelineHeartbeatRunner } from "./pipeline-heartbeat.js";
import {
  queryPipelineStatusSnapshot,
  readPipelineStatusReadOnly,
} from "./pipeline-status.js";

const quiet = { info: () => {}, warn: () => {}, error: () => {} };

let pool: TestPool;

before(async () => {
  pool = new TestPool();
  await assertTestDatabase(pool);
  await pool.query(
    `TRUNCATE TABLE pipeline_component_heartbeats, processing_capacity_reservations, media_outputs, job_attempts, processing_jobs, outbox_events, media_assets, api_keys, projects, account_identities, accounts CASCADE;`,
  );
});

after(async () => {
  await pool.end();
});

async function createRedisProxy(targetHost: string, targetPort: number) {
  let forwarding = true;
  const sockets = new Set<Socket>();
  const server = createServer((clientSocket) => {
    if (!forwarding) {
      clientSocket.destroy();
      return;
    }
    const upstream = connect(targetPort, targetHost);
    sockets.add(clientSocket);
    sockets.add(upstream);
    clientSocket.on("close", () => {
      sockets.delete(clientSocket);
      upstream.destroy();
    });
    upstream.on("close", () => {
      sockets.delete(upstream);
      clientSocket.destroy();
    });
    clientSocket.on("error", () => upstream.destroy());
    upstream.on("error", () => clientSocket.destroy());
    clientSocket.pipe(upstream);
    upstream.pipe(clientSocket);
  });
  await new Promise<void>((resolve, reject) => {
    server.once("listening", resolve);
    server.once("error", reject);
    server.listen(0, "127.0.0.1");
  });
  const address = server.address();
  assert.ok(address && typeof address !== "string");
  return {
    port: address.port,
    drop() {
      forwarding = false;
      for (const socket of sockets) socket.destroy();
    },
    restore() {
      forwarding = true;
    },
    async close() {
      forwarding = false;
      for (const socket of sockets) socket.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}

async function seedProjectAndKey() {
  const accountId = randomUUID();
  const projectId = randomUUID();
  const key = `lm_it_${randomUUID().replaceAll("-", "")}`;
  await pool.query("INSERT INTO accounts (id, email) VALUES ($1, $2)", [
    accountId,
    `${accountId}@test.invalid`,
  ]);
  await pool.query(
    "INSERT INTO projects (id, account_id, name) VALUES ($1, $2, $3)",
    [projectId, accountId, "Reliability Test"],
  );
  await pool.query(
    "INSERT INTO api_keys (id, project_id, name, key_prefix, key_hash) VALUES ($1, $2, $3, $4, $5)",
    [randomUUID(), projectId, "Key", key.slice(0, 12), hashSha256(key)],
  );
  return { accountId, projectId, key };
}

it("enforces migration 011 heartbeat table constraints", async () => {
  await assert.rejects(
    pool.query(
      `INSERT INTO pipeline_component_heartbeats (component, instance_id) VALUES ('api', 'api-1')`,
    ),
  );
  await assert.rejects(
    pool.query(
      `INSERT INTO pipeline_component_heartbeats (component, instance_id) VALUES ('media_worker', '  ')`,
    ),
  );
  await assert.rejects(
    pool.query(
      `INSERT INTO pipeline_component_heartbeats (component, instance_id, status, stopped_at) VALUES ('media_worker', 'bad-stop', 'stopped', NULL)`,
    ),
  );
});

it("handles Redis loss and recovery on /ready while preserving /health and route outage semantics", async () => {
  const realRedis = getRedisConfig();
  const proxy = await createRedisProxy(realRedis.host, realRedis.port);
  const { key } = await seedProjectAndKey();
  const proxyClient = () => {
    const client = new Redis({
      ...realRedis,
      host: "127.0.0.1",
      port: proxy.port,
      lazyConnect: true,
      enableOfflineQueue: false,
      maxRetriesPerRequest: 0,
      connectTimeout: 300,
      commandTimeout: 300,
      retryStrategy: () => null,
    });
    client.on("error", () => {});
    return client;
  };
  const readinessRedis = createRedisReadinessChecker({
    timeoutMs: 300,
    clientFactory: proxyClient,
  });
  const limiterClient = proxyClient();
  const rateLimitConfig = getRateLimitConfig({
    RATE_LIMIT_KEY_PREFIX: `lumen:it:rel:${randomUUID()}`,
    RATE_LIMIT_REDIS_CONNECT_TIMEOUT_MS: "300",
    RATE_LIMIT_REDIS_COMMAND_TIMEOUT_MS: "300",
  });
  const rateLimiter = createRateLimiter(
    rateLimitConfig,
    new RedisRateLimitStore(rateLimitConfig, limiterClient),
  );
  const app = buildApp({
    skipDatabase: true,
    readinessRedis,
    rateLimiter,
  });
  app.register(
    fp(
      async (instance) => {
        instance.decorate("db", pool);
      },
      { name: "database" },
    ),
  );
  app.register(authenticatePlugin);
  app.register(mediaRoutes);
  await app.ready();

  try {
    // Healthy baseline.
    const okHealth = await app.inject({ method: "GET", url: "/health" });
    assert.equal(okHealth.statusCode, 200);
    const okReady = await app.inject({ method: "GET", url: "/ready" });
    assert.equal(okReady.statusCode, 200, okReady.body);
    assert.deepEqual(okReady.json().checks, { database: "ok", redis: "ok" });

    // Redis outage: /health stays 200, /ready returns 503, writes fail closed, reads fail open.
    proxy.drop();
    const downHealth = await app.inject({ method: "GET", url: "/health" });
    assert.equal(downHealth.statusCode, 200);
    const downReady = await app.inject({ method: "GET", url: "/ready" });
    assert.equal(downReady.statusCode, 503);
    assert.equal(downReady.json().status, "not_ready");
    assert.deepEqual(downReady.json().checks, { database: "ok", redis: "error" });

    const blockedWrite = await app.inject({
      method: "POST",
      url: "/v1/media",
      headers: { authorization: `Bearer ${key}` },
      payload: {
        original_filename: "clip.mp4",
        mime_type: "video/mp4",
        file_size_bytes: 16,
      },
    });
    assert.equal(blockedWrite.statusCode, 503);
    assert.equal(blockedWrite.json().error, "rate_limit_unavailable");

    const openRead = await app.inject({
      method: "GET",
      url: "/v1/project",
      headers: { authorization: `Bearer ${key}` },
    });
    assert.equal(openRead.statusCode, 200);

    // Recovery: /ready returns 200 again with zero restarts.
    proxy.restore();
    const recoveredReady = await app.inject({ method: "GET", url: "/ready" });
    assert.equal(recoveredReady.statusCode, 200);
    assert.deepEqual(recoveredReady.json().checks, { database: "ok", redis: "ok" });
  } finally {
    await app.close();
    limiterClient.disconnect();
    await readinessRedis.close?.();
    await proxy.close();
  }
});

it("tracks idle, multi-replica stale/recovery, clean stop, bounded pruning, backlog delays, expired leases, and committed progress", async () => {
  await pool.query(
    `TRUNCATE TABLE pipeline_component_heartbeats, processing_capacity_reservations, media_outputs, job_attempts, processing_jobs, outbox_events, media_assets, api_keys, projects, account_identities, accounts CASCADE;`,
  );

  const pubA = new PipelineHeartbeatRunner(pool, "outbox_publisher", "pub-a", {
    retentionMs: 86_400_000,
    pruneBatchSize: 2,
    logger: quiet,
  });
  const workerA = new PipelineHeartbeatRunner(pool, "media_worker", "worker-a", {
    retentionMs: 86_400_000,
    pruneBatchSize: 2,
    logger: quiet,
  });
  const workerB = new PipelineHeartbeatRunner(pool, "media_worker", "worker-b", {
    retentionMs: 86_400_000,
    pruneBatchSize: 2,
    logger: quiet,
  });

  // Idle with fresh multi-replica heartbeats.
  assert.equal(await pubA.beatOnce(), true);
  assert.equal(await workerA.beatOnce(), true);
  assert.equal(await workerB.beatOnce(), true);

  const idle = await readPipelineStatusReadOnly(pool);
  assert.equal(idle.state, "idle");
  assert.deepEqual(idle.warnings, []);
  assert.equal(idle.heartbeats?.outbox_publisher.freshInstances, 1);
  assert.equal(idle.heartbeats?.media_worker.freshInstances, 2);

  // Clean stop of one worker replica leaves the remaining replica healthy and idle.
  await workerB.stop();
  const afterCleanStop = await queryPipelineStatusSnapshot(pool);
  assert.equal(afterCleanStop.state, "idle");
  assert.equal(afterCleanStop.heartbeats?.media_worker.freshInstances, 1);
  assert.equal(afterCleanStop.heartbeats?.media_worker.stoppedInstances, 1);
  assert.equal(afterCleanStop.heartbeats?.media_worker.staleInstances, 0);

  // Publisher goes stale -> delayed warning, then recovers on next beatOnce().
  await pool.query(
    `UPDATE pipeline_component_heartbeats
     SET started_at = clock_timestamp() - INTERVAL '2 minutes',
         last_heartbeat_at = clock_timestamp() - INTERVAL '45 seconds'
     WHERE component = 'outbox_publisher' AND instance_id = 'pub-a'`,
  );
  const pubStale = await queryPipelineStatusSnapshot(pool);
  assert.equal(pubStale.state, "delayed");
  assert.ok(pubStale.warnings.includes("outbox_publisher_stale_instance"));

  // Warnings must NOT gate /ready.
  const app = buildApp({
    skipDatabase: true,
    readinessRedis: { check: async () => true },
  });
  app.decorate("db", pool);
  await app.ready();
  try {
    const readyDuringDelay = await app.inject({ method: "GET", url: "/ready" });
    assert.equal(readyDuringDelay.statusCode, 200);
  } finally {
    await app.close();
  }

  assert.equal(await pubA.beatOnce(), true);
  const pubRecovered = await queryPipelineStatusSnapshot(pool);
  assert.equal(pubRecovered.state, "idle");
  assert.deepEqual(pubRecovered.warnings, []);

  // Worker goes stale -> delayed warning, then recovers on next beatOnce().
  await pool.query(
    `UPDATE pipeline_component_heartbeats
     SET started_at = clock_timestamp() - INTERVAL '2 minutes',
         last_heartbeat_at = clock_timestamp() - INTERVAL '45 seconds'
     WHERE component = 'media_worker' AND instance_id = 'worker-a'`,
  );
  const workerStale = await queryPipelineStatusSnapshot(pool);
  assert.equal(workerStale.state, "delayed");
  assert.ok(workerStale.warnings.includes("media_worker_stale_instance"));
  assert.equal(await workerA.beatOnce(), true);
  assert.equal((await queryPipelineStatusSnapshot(pool)).state, "idle");

  // Bounded pruning deletes at most pruneBatchSize=2 old rows per tick.
  for (const id of ["old-1", "old-2", "old-3"]) {
    await pool.query(
      `INSERT INTO pipeline_component_heartbeats (component, instance_id, status, started_at, last_heartbeat_at, stopped_at)
       VALUES ('media_worker', $1, 'stopped',
               clock_timestamp() - INTERVAL '3 days',
               clock_timestamp() - INTERVAL '2 days',
               clock_timestamp() - INTERVAL '2 days')`,
      [id],
    );
  }
  assert.equal(await workerA.beatOnce(), true);
  const remainingOld1 = await pool.query<{ count: string }>(
    `SELECT COUNT(*)::text AS count FROM pipeline_component_heartbeats WHERE instance_id LIKE 'old-%'`,
  );
  assert.equal(remainingOld1.rows[0]?.count, "1");
  assert.equal(await workerA.beatOnce(), true);
  const remainingOld2 = await pool.query<{ count: string }>(
    `SELECT COUNT(*)::text AS count FROM pipeline_component_heartbeats WHERE instance_id LIKE 'old-%'`,
  );
  assert.equal(remainingOld2.rows[0]?.count, "0");

  // Committed progress + slow lease-valid job vs expired lease + delayed backlog.
  const { projectId } = await seedProjectAndKey();
  const assetId = randomUUID();
  await pool.query(
    `INSERT INTO media_assets (id, project_id, original_filename, mime_type, file_size_bytes, storage_key, status)
     VALUES ($1, $2, 'video.mp4', 'video/mp4', 1024, $3, 'ready')`,
    [assetId, projectId, `media/${projectId}/${assetId}/original.mp4`],
  );
  const completedJobId = randomUUID();
  const slowValidJobId = randomUUID();
  const expiredJobId = randomUUID();
  const queuedJobId = randomUUID();

  await pool.query(
    `INSERT INTO processing_jobs (id, project_id, media_asset_id, operation, status, completed_at)
     VALUES ($1, $2, $3, 'extract_metadata', 'completed', clock_timestamp() - INTERVAL '10 seconds')`,
    [completedJobId, projectId, assetId],
  );
  await pool.query(
    `INSERT INTO media_outputs (id, media_asset_id, processing_job_id, output_type, logical_key, version, is_current, storage_key, mime_type, file_size_bytes)
     VALUES ($1, $2, $3, 'thumbnail', 'thumb-default', 1, true, $4, 'image/jpeg', 512)`,
    [randomUUID(), assetId, completedJobId, `media/${projectId}/${assetId}/thumb.jpg`],
  );
  await pool.query(
    `INSERT INTO outbox_events (id, aggregate_type, aggregate_id, event_type, payload, created_at, published_at)
     VALUES ($1, 'processing_job', $2, 'processing_job.created', '{}'::jsonb, clock_timestamp() - INTERVAL '30 seconds', clock_timestamp() - INTERVAL '25 seconds')`,
    [randomUUID(), completedJobId],
  );

  // Slow but lease-valid processing job (started 10m ago, valid future lease).
  await pool.query(
    `INSERT INTO processing_jobs (id, project_id, media_asset_id, operation, status, started_at, lease_token, lease_expires_at)
     VALUES ($1, $2, $3, 'transcode', 'processing', clock_timestamp() - INTERVAL '10 minutes', $4, clock_timestamp() + INTERVAL '1 minute')`,
    [slowValidJobId, projectId, assetId, randomUUID()],
  );
  const activeOnly = await queryPipelineStatusSnapshot(pool);
  assert.equal(activeOnly.state, "active");
  assert.deepEqual(activeOnly.warnings, []);
  assert.equal(activeOnly.backlog?.validLeaseJobs, 1);
  assert.equal(activeOnly.backlog?.expiredLeaseJobs, 0);
  assert.ok(activeOnly.progress?.lastOutboxPublishedAt);
  assert.ok(activeOnly.progress?.lastJobCompletedAt);
  assert.ok(activeOnly.progress?.lastOutputCreatedAt);

  // Add expired lease, old unpublished outbox event (>60s), and old queued job (>120s).
  await pool.query(
    `INSERT INTO processing_jobs (id, project_id, media_asset_id, operation, status, started_at, lease_token, lease_expires_at)
     VALUES ($1, $2, $3, 'generate_thumbnail', 'processing', clock_timestamp() - INTERVAL '5 minutes', $4, clock_timestamp() - INTERVAL '30 seconds')`,
    [expiredJobId, projectId, assetId, randomUUID()],
  );
  await pool.query(
    `INSERT INTO processing_jobs (id, project_id, media_asset_id, operation, status, created_at)
     VALUES ($1, $2, $3, 'extract_metadata', 'queued', clock_timestamp() - INTERVAL '3 minutes')`,
    [queuedJobId, projectId, assetId],
  );
  await pool.query(
    `INSERT INTO outbox_events (id, aggregate_type, aggregate_id, event_type, payload, created_at)
     VALUES ($1, 'processing_job', $2, 'processing_job.created', '{}'::jsonb, clock_timestamp() - INTERVAL '90 seconds')`,
    [randomUUID(), queuedJobId],
  );

  const delayed = await readPipelineStatusReadOnly(pool);
  assert.equal(delayed.state, "delayed");
  assert.equal(delayed.backlog?.validLeaseJobs, 1);
  assert.equal(delayed.backlog?.expiredLeaseJobs, 1);
  assert.ok(delayed.warnings.includes("expired_job_leases"));
  assert.ok(delayed.warnings.includes("outbox_unpublished_delayed"));
  assert.ok(delayed.warnings.includes("queued_jobs_delayed"));
});
