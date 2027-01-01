import "../test/integration-preload.js";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { connect, createServer, type Socket } from "node:net";
import { readFile, writeFile } from "node:fs/promises";
import { resolve } from "node:path";
import { it, type TestContext } from "node:test";
import { Redis } from "ioredis";
import { uuidv7 } from "uuidv7";
import { getRedisConfig, getRedisConnectionOptions } from "../config/redis.js";
import { ProvisioningService } from "../modules/auth/provisioning.service.js";
import { TestPool } from "../test/db-guard.js";
import {
  removeTestStorage,
  TEST_DATABASE,
  TEST_ROLE,
  testStorageDirectory,
} from "../test/test-environment.js";
import { OutboxPublisher } from "./outbox-publisher.js";
import { Worker } from "bullmq";
import { createMediaQueue } from "./queue.js";
import {
  createBullMqDeliveryInspector,
  deterministicOutboxJobId,
  StuckWorkRecoveryService,
  type RecoveryDbSession,
} from "./stuck-work-recovery.js";
import { createMediaWorker } from "./worker.js";
import { LocalStorageService } from "../shared/storage/local-storage.service.js";

const quiet = { info: () => {}, warn: () => {}, error: () => {} };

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
  await new Promise<void>((resolveListen, rejectListen) => {
    server.once("listening", resolveListen);
    server.once("error", rejectListen);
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
      await new Promise<void>((resolveClose) => server.close(() => resolveClose()));
    },
  };
}

async function setupFixture(t: TestContext) {
  const pool = new TestPool({ statement_timeout: 6_000, connectionTimeoutMillis: 5_000 });
  const storageDir = testStorageDirectory(`stuck-recovery-${randomUUID()}`);
  const storage = new LocalStorageService(storageDir);
  await storage.init();
  const queueName = `stuck-recovery-${uuidv7()}`;
  const queue = createMediaQueue(queueName);
  const accountId = randomUUID();
  const projectId = randomUUID();
  const assetIds: string[] = [];

  t.after(async () => {
    try {
      await queue.obliterate({ force: true }).catch(() => {});
      await queue.close().catch(() => {});
      await pool.query(
        "DELETE FROM outbox_events WHERE payload->>'mediaAssetId' = ANY($1::text[])",
        [assetIds],
      );
      await pool.query("DELETE FROM media_outputs WHERE media_asset_id = ANY($1::uuid[])", [assetIds]);
      await pool.query("DELETE FROM processing_jobs WHERE media_asset_id = ANY($1::uuid[])", [assetIds]);
      await pool.query("DELETE FROM processing_capacity_reservations WHERE media_asset_id = ANY($1::uuid[])", [assetIds]);
      await pool.query("DELETE FROM media_assets WHERE id = ANY($1::uuid[])", [assetIds]);
      await pool.query("DELETE FROM projects WHERE id = $1", [projectId]);
      await pool.query("DELETE FROM accounts WHERE id = $1", [accountId]);
    } finally {
      await pool.end().finally(() => removeTestStorage(storageDir));
    }
  });

  await pool.query("INSERT INTO accounts (id, email) VALUES ($1, $2)", [
    accountId,
    `${accountId}@test.invalid`,
  ]);
  await pool.query("INSERT INTO projects (id, account_id, name) VALUES ($1, $2, 'Recovery')", [
    projectId,
    accountId,
  ]);

  const seedAssetWithInitialJobs = async (opts: {
    processingMode?: "hosted" | "export";
    published?: boolean;
  } = {}) => {
    const assetId = uuidv7();
    assetIds.push(assetId);
    const sourceKey = `media/${projectId}/${assetId}/original.mp4`;
    const sample = await readFile(resolve("src/test/fixtures/valid_sample.mp4"));
    const temp = storage.createTempFilePath("seed");
    await writeFile(temp, sample);
    await storage.commitFile(temp, sourceKey);

    await pool.query(
      `INSERT INTO media_assets (
         id, project_id, original_filename, mime_type, file_size_bytes,
         storage_key, status, processing_mode, transcoding_config
       ) VALUES ($1, $2, 'sample.mp4', 'video/mp4', $3, $4, 'ready', $5, '{"enabled":false}'::jsonb)`,
      [assetId, projectId, sample.length, sourceKey, opts.processingMode ?? "hosted"],
    );
    await pool.query(
      `INSERT INTO processing_capacity_reservations (media_asset_id, project_id, acquired_at)
       VALUES ($1, $2, clock_timestamp())`,
      [assetId, projectId],
    );

    const metadataJobId = uuidv7();
    const metadataEventId = uuidv7();
    const thumbJobId = uuidv7();
    const thumbEventId = uuidv7();
    const publishedAt = opts.published === false ? null : new Date();

    for (const row of [
      { id: metadataJobId, eventId: metadataEventId, op: "extract_metadata", params: {} },
      { id: thumbJobId, eventId: thumbEventId, op: "generate_thumbnail", params: { offset_seconds: 0.5 } },
    ]) {
      await pool.query(
        `INSERT INTO processing_jobs (id, project_id, media_asset_id, operation, parameters, status, current_attempt_number)
         VALUES ($1, $2, $3, $4, $5::jsonb, 'queued', 0)`,
        [row.id, projectId, assetId, row.op, JSON.stringify(row.params)],
      );
      await pool.query(
        `INSERT INTO outbox_events (id, aggregate_type, aggregate_id, event_type, payload, published_at, attempts_count)
         VALUES ($1, 'processing_job', $2, 'processing_job.created', $3::jsonb, $4, $5)`,
        [
          row.eventId,
          row.id,
          JSON.stringify({
            jobId: row.id,
            projectId,
            mediaAssetId: assetId,
            operation: row.op,
            parameters: row.params,
          }),
          publishedAt,
          publishedAt ? 1 : 0,
        ],
      );
    }
    return { assetId, metadataJobId, metadataEventId, thumbJobId, thumbEventId };
  };

  const makeConnectDb = (
    wrapQuery?: (
      rawQuery: RecoveryDbSession["db"]["query"],
    ) => RecoveryDbSession["db"]["query"],
  ) => async (): Promise<RecoveryDbSession> => {
    const client = await pool.connect();
    const target = new ProvisioningService(client, {
      database: TEST_DATABASE,
      role: TEST_ROLE,
    });
    const rawQuery = client.query.bind(client) as RecoveryDbSession["db"]["query"];
    return {
      db: { query: wrapQuery ? wrapQuery(rawQuery) : rawQuery } as RecoveryDbSession["db"],
      verifyTarget: () => target.verifyTarget(),
      close: async () => {
        client.release(true);
      },
    };
  };

  return { pool, storage, queueName, queue, projectId, seedAssetWithInitialJobs, makeConnectDb };
}

it("recovers lost BullMQ delivery through redispatch, OutboxPublisher, worker, and releases capacity exactly once", { timeout: 30_000 }, async (t) => {
  const f = await setupFixture(t);
  const seeded = await f.seedAssetWithInitialJobs({ processingMode: "export", published: true });
  const inspector = createBullMqDeliveryInspector({ queueName: f.queueName, timeoutMs: 1_500 });
  const recovery = new StuckWorkRecoveryService(f.makeConnectDb(), inspector);
  const publisher = new OutboxPublisher(f.pool, f.queue, { pollIntervalMs: 50, logger: quiet });
  const worker = createMediaWorker({
    queueName: f.queueName,
    db: f.pool,
    storageService: f.storage,
    logger: quiet,
  });

  try {
    const report = await recovery.report({ projectId: f.projectId, limit: 20 });
    assert.equal(report.redis.status, "ok");
    assert.equal(report.summary.eligible, 2);
    assert.equal(report.jobs.every((job) => job.classification === "confirmed_missing_delivery"), true);

    const results = await recovery.redispatch({
      projectId: f.projectId,
      jobIds: [seeded.metadataJobId, seeded.thumbJobId],
    });
    assert.deepEqual(results.map((r) => r.outcome), ["redispatched", "redispatched"]);

    // Duplicate operator call sees pending_publisher and does not mutate anything further.
    const dup = await recovery.redispatch({
      projectId: f.projectId,
      jobIds: [seeded.metadataJobId],
    });
    assert.equal(dup[0]?.outcome, "pending_publisher");

    assert.equal(await publisher.pollOnce(), 2);

    const deadline = Date.now() + 20_000;
    let completedJobs = 0;
    while (Date.now() < deadline) {
      const done = await f.pool.query<{ count: string }>(
        "SELECT COUNT(*)::text AS count FROM processing_jobs WHERE media_asset_id = $1 AND status = 'completed'",
        [seeded.assetId],
      );
      completedJobs = Number(done.rows[0]?.count ?? 0);
      if (completedJobs === 2) break;
      await new Promise((r) => setTimeout(r, 100));
    }
    assert.equal(completedJobs, 2, "both redispatched jobs must complete");

    const reservation = await f.pool.query<{ released_at: Date | null; release_reason: string | null }>(
      "SELECT released_at, release_reason FROM processing_capacity_reservations WHERE media_asset_id = $1",
      [seeded.assetId],
    );
    assert.ok(reservation.rows[0]?.released_at);
    assert.equal(reservation.rows[0]?.release_reason, "processing_terminal");

    const outputs = await f.pool.query<{ count: string }>(
      "SELECT COUNT(*)::text AS count FROM media_outputs WHERE media_asset_id = $1",
      [seeded.assetId],
    );
    assert.equal(outputs.rows[0]?.count, "1");

    const exportAsset = await f.pool.query<{ export_settled_at: Date | null }>(
      "SELECT export_settled_at FROM media_assets WHERE id = $1",
      [seeded.assetId],
    );
    assert.ok(exportAsset.rows[0]?.export_settled_at);
  } finally {
    await worker.close();
    await publisher.stop();
    await inspector.close();
  }
});

it("serializes concurrent operator redispatch calls and preserves job/event identity", { timeout: 20_000 }, async (t) => {
  const f = await setupFixture(t);
  const seeded = await f.seedAssetWithInitialJobs({ published: true });
  const inspector = createBullMqDeliveryInspector({ queueName: f.queueName, timeoutMs: 1_500 });
  const recoveryA = new StuckWorkRecoveryService(f.makeConnectDb(), inspector);
  const recoveryB = new StuckWorkRecoveryService(f.makeConnectDb(), inspector);

  try {
    const [resA, resB] = await Promise.all([
      recoveryA.redispatch({ projectId: f.projectId, jobIds: [seeded.thumbJobId] }),
      recoveryB.redispatch({ projectId: f.projectId, jobIds: [seeded.thumbJobId] }),
    ]);
    const outcomes = [resA[0]!.outcome, resB[0]!.outcome].sort();
    assert.equal(outcomes.filter((o) => o === "redispatched").length, 1);
    assert.ok(
      outcomes.some((o) => o === "busy_or_changed" || o === "pending_publisher"),
      `Unexpected concurrent outcomes: ${outcomes.join(",")}`,
    );

    const events = await f.pool.query<{ id: string; published_at: Date | null }>(
      "SELECT id, published_at FROM outbox_events WHERE aggregate_id = $1",
      [seeded.thumbJobId],
    );
    assert.equal(events.rows.length, 1);
    assert.equal(events.rows[0]?.id, seeded.thumbEventId);
    assert.equal(events.rows[0]?.published_at, null);
  } finally {
    await inspector.close();
  }
});

it("reclaims an expired worker lease after redispatch while preserving attempt history and fencing", { timeout: 30_000 }, async (t) => {
  const f = await setupFixture(t);
  const seeded = await f.seedAssetWithInitialJobs({ published: true });
  const oldToken = uuidv7();
  await f.pool.query(
    `UPDATE processing_jobs
     SET status = 'processing', locked_by = 'dead-worker', lease_token = $2,
         lease_expires_at = clock_timestamp() - INTERVAL '2 minutes',
         current_attempt_number = 1, started_at = clock_timestamp() - INTERVAL '3 minutes'
     WHERE id = $1`,
    [seeded.metadataJobId, oldToken],
  );
  await f.pool.query(
    `INSERT INTO job_attempts (id, job_id, attempt_number, status, fencing_token, started_at)
     VALUES ($1, $2, 1, 'processing', $3, clock_timestamp() - INTERVAL '3 minutes')`,
    [uuidv7(), seeded.metadataJobId, oldToken],
  );

  const inspector = createBullMqDeliveryInspector({ queueName: f.queueName, timeoutMs: 1_500 });
  const recovery = new StuckWorkRecoveryService(f.makeConnectDb(), inspector);
  const publisher = new OutboxPublisher(f.pool, f.queue, { pollIntervalMs: 50, logger: quiet });
  const worker = createMediaWorker({
    queueName: f.queueName,
    db: f.pool,
    storageService: f.storage,
    logger: quiet,
  });

  try {
    const report = await recovery.report({ projectId: f.projectId, jobIds: [seeded.metadataJobId] });
    assert.equal(report.jobs[0]?.classification, "confirmed_missing_delivery");
    assert.equal(report.jobs[0]?.context.leaseExpired, true);
    assert.equal(report.jobs[0]?.context.currentAttemptNumber, 1);

    const applied = await recovery.redispatch({ projectId: f.projectId, jobIds: [seeded.metadataJobId] });
    assert.equal(applied[0]?.outcome, "redispatched");

    // Attempt count and stale lease must NOT have been reset or stolen by redispatch.
    const preWorker = await f.pool.query<{ status: string; current_attempt_number: number; lease_token: string }>(
      "SELECT status, current_attempt_number, lease_token FROM processing_jobs WHERE id = $1",
      [seeded.metadataJobId],
    );
    assert.equal(preWorker.rows[0]?.status, "processing");
    assert.equal(preWorker.rows[0]?.current_attempt_number, 1);
    assert.equal(preWorker.rows[0]?.lease_token, oldToken);

    assert.equal(await publisher.pollOnce(), 1);
    const deadline = Date.now() + 20_000;
    while (Date.now() < deadline) {
      const state = await f.pool.query<{ status: string; current_attempt_number: number }>(
        "SELECT status, current_attempt_number FROM processing_jobs WHERE id = $1",
        [seeded.metadataJobId],
      );
      if (state.rows[0]?.status === "completed") break;
      await new Promise((r) => setTimeout(r, 100));
    }

    const attempts = await f.pool.query<{ attempt_number: number; status: string; fencing_token: string }>(
      "SELECT attempt_number, status, fencing_token FROM job_attempts WHERE job_id = $1 ORDER BY attempt_number",
      [seeded.metadataJobId],
    );
    assert.equal(attempts.rows.length, 2);
    assert.equal(attempts.rows[0]?.fencing_token, oldToken);
    assert.equal(attempts.rows[0]?.status, "processing");
    assert.equal(attempts.rows[1]?.status, "completed");
    assert.notEqual(attempts.rows[1]?.fencing_token, oldToken);
  } finally {
    await worker.close();
    await publisher.stop();
    await inspector.close();
  }
});

it("reports Redis loss as unknown, handles retained terminal entries and publisher crash retry safely", { timeout: 20_000 }, async (t) => {
  const f = await setupFixture(t);
  const seeded = await f.seedAssetWithInitialJobs({ published: true });
  const realRedis = getRedisConfig();
  const proxy = await createRedisProxy(realRedis.host, realRedis.port);
  const makeProxyInspector = () =>
    createBullMqDeliveryInspector({
      queueName: f.queueName,
      timeoutMs: 300,
      clientFactory: () => {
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
      },
    });

  const inspectorDown = makeProxyInspector();
  const inspectorUp = createBullMqDeliveryInspector({ queueName: f.queueName, timeoutMs: 1_500 });
  try {
    proxy.drop();
    const downRecovery = new StuckWorkRecoveryService(f.makeConnectDb(), inspectorDown);
    const downReport = await downRecovery.report({ projectId: f.projectId, jobIds: [seeded.metadataJobId] });
    assert.equal(downReport.redis.status, "unavailable");
    assert.equal(downReport.jobs[0]?.classification, "redis_unavailable");
    const downApply = await downRecovery.redispatch({ projectId: f.projectId, jobIds: [seeded.metadataJobId] });
    assert.equal(downApply[0]?.outcome, "redis_unavailable");
    const unchanged = await f.pool.query<{ published_at: Date | null }>(
      "SELECT published_at FROM outbox_events WHERE id = $1",
      [seeded.metadataEventId],
    );
    assert.ok(unchanged.rows[0]?.published_at);

    // Enqueue a retained failed BullMQ entry -> must surface as ambiguous and refuse redispatch.
    const queueJobId = deterministicOutboxJobId(seeded.metadataEventId);
    const failingWorker = new Worker(
      f.queueName,
      async () => {
        throw new Error("simulated retained failure");
      },
      { connection: getRedisConnectionOptions(), concurrency: 1 },
    );
    const failedEvent = Promise.withResolvers<void>();
    failingWorker.once("failed", () => failedEvent.resolve());
    try {
      await f.queue.add(
        "extract_metadata",
        {
          jobId: seeded.metadataJobId,
          projectId: f.projectId,
          mediaAssetId: seeded.assetId,
          operation: "extract_metadata",
          outboxEventId: seeded.metadataEventId,
        },
        { jobId: queueJobId, attempts: 1, removeOnFail: { age: 3600 } },
      );
      await failedEvent.promise;
    } finally {
      await failingWorker.close();
    }

    const upRecovery = new StuckWorkRecoveryService(f.makeConnectDb(), inspectorUp);
    const ambiguous = await upRecovery.report({ projectId: f.projectId, jobIds: [seeded.metadataJobId] });
    assert.equal(ambiguous.jobs[0]?.classification, "ambiguous");
    assert.ok(ambiguous.jobs[0]?.reasons.includes("bullmq_terminal_entry_retained"));
    const refused = await upRecovery.redispatch({ projectId: f.projectId, jobIds: [seeded.metadataJobId] });
    assert.equal(refused[0]?.outcome, "ambiguous");

    // Publisher crash before marking published_at: report shows pending_publisher, retry reuses deterministic ID.
    const crashSeed = await f.seedAssetWithInitialJobs({ published: false });
    const crashQueueId = deterministicOutboxJobId(crashSeed.metadataEventId);
    const publisher = new OutboxPublisher(
      {
        query: (async (sql: string, params?: unknown[]) => {
          if (sql.includes("SET published_at")) {
            throw new Error("Connection terminated unexpectedly");
          }
          return f.pool.query(sql, params);
        }) as unknown as ConstructorParameters<typeof OutboxPublisher>[0]["query"],
      },
      f.queue,
      { pollIntervalMs: 50, logger: quiet },
    );
    await assert.rejects(publisher.pollOnce(), /Connection terminated unexpectedly/);
    const crashReport = await upRecovery.report({ projectId: f.projectId, jobIds: [crashSeed.metadataJobId] });
    assert.equal(crashReport.jobs[0]?.classification, "pending_publisher");
    assert.ok(await f.queue.getJob(crashQueueId));
  } finally {
    await inspectorDown.close();
    await inspectorUp.close();
    await proxy.close();
  }
});

it("confirms or halts on uncertain COMMIT without losing output preservation invariants", { timeout: 20_000 }, async (t) => {
  const f = await setupFixture(t);
  const seeded = await f.seedAssetWithInitialJobs({ published: true });
  const inspector = createBullMqDeliveryInspector({ queueName: f.queueName, timeoutMs: 1_500 });

  // Existing output on nonterminal job must be refused as ambiguous.
  await f.pool.query(
    `INSERT INTO media_outputs (
       id, media_asset_id, processing_job_id, output_type, logical_key,
       version, is_current, storage_key, mime_type, file_size_bytes
     ) VALUES ($1, $2, $3, 'thumbnail', 'thumbnail_default', 1, true, $4, 'image/jpeg', 64)`,
    [uuidv7(), seeded.assetId, seeded.thumbJobId, `media/${f.projectId}/${seeded.assetId}/thumb.jpg`],
  );
  const normalRecovery = new StuckWorkRecoveryService(f.makeConnectDb(), inspector);
  const outputCheck = await normalRecovery.redispatch({ projectId: f.projectId, jobIds: [seeded.thumbJobId] });
  assert.equal(outputCheck[0]?.outcome, "ambiguous");
  assert.ok(outputCheck[0]?.reasons.includes("output_already_recorded"));

  // Dropped COMMIT ack after actual COMMIT must be confirmed via receipt instead of blind retry.
  let droppedOnce = false;
  const dropAckRecovery = new StuckWorkRecoveryService(
    f.makeConnectDb((rawQuery) => {
      return (async (sql: unknown, values?: unknown) => {
        const res = await (rawQuery as (a: unknown, b?: unknown) => Promise<{ command: string }>)(sql, values);
        if (sql === "COMMIT" && !droppedOnce) {
          droppedOnce = true;
          throw new Error("Connection terminated unexpectedly");
        }
        return res;
      }) as RecoveryDbSession["db"]["query"];
    }),
    inspector,
  );
  try {
    const confirmed = await dropAckRecovery.redispatch({ projectId: f.projectId, jobIds: [seeded.metadataJobId] });
    assert.equal(confirmed[0]?.outcome, "redispatched");
    assert.ok(confirmed[0]?.operation_id);
  } finally {
    await inspector.close();
  }
});
