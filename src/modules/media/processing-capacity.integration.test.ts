import "../../test/integration-preload.js";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { mkdir, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { after, before, it } from "node:test";
import type { Job } from "bullmq";
import fp from "fastify-plugin";
import { buildApp } from "../../app.js";
import { hashSha256 } from "../../shared/crypto.js";
import {
  createStorageRuntime,
  mediaRouteStorageOptions,
} from "../../shared/storage/storage-runtime.js";
import { assertTestDatabase, TestPool } from "../../test/db-guard.js";
import { readTestMigrationPlan } from "../../test/migration-plan.js";
import {
  removeTestStorage,
  testStorageDirectory,
} from "../../test/test-environment.js";
import { processJob } from "../../workers/processor.js";
import type { LumenJobPayload, LumenJobResult } from "../../workers/queue.js";
import type { FFmpegService } from "./ffmpeg.service.js";
import type { FFprobeService } from "./ffprobe.service.js";
import { mediaRoutes } from "./media.route.js";
import { MediaService } from "./media.service.js";
import {
  ProcessingCapacityMetrics,
  queryProcessingCapacityOperationalSnapshot,
  reconcileProcessingCapacityReservations,
} from "./processing-capacity.js";
import type { TranscodingService } from "./transcoding.service.js";
import { UploadExpirationService } from "./upload-expiration.service.js";

const TEST_STORAGE_DIR = testStorageDirectory("processing-capacity");
const mp4Bytes = Buffer.from("00000018667479706d703432000000006d70343269736f6d", "hex");

let pool: TestPool;

before(async () => {
  pool = new TestPool();
  await assertTestDatabase(pool);
  await pool.query(
    `TRUNCATE TABLE processing_capacity_reservations, media_outputs, job_attempts, processing_jobs, outbox_events, media_assets, api_keys, projects, account_identities, accounts CASCADE;`,
  );
});

after(async () => {
  await pool.end();
  await removeTestStorage(TEST_STORAGE_DIR);
});

async function createProject(
  client: Pick<TestPool, "query">,
  name: string,
  processingMode: "hosted" | "export" = "hosted",
) {
  const accountId = randomUUID();
  const projectId = randomUUID();
  await client.query("INSERT INTO accounts (id, email) VALUES ($1, $2)", [
    accountId,
    `${accountId}@test.invalid`,
  ]);
  await client.query(
    "INSERT INTO projects (id, account_id, name, processing_mode) VALUES ($1, $2, $3, $4)",
    [projectId, accountId, name, processingMode],
  );
  return { accountId, projectId };
}

async function createUploadApp(
  db: TestPool,
  storageDir: string,
  maxActiveVideosPerProject = 2,
) {
  const previousDir = process.env.STORAGE_BASE_DIR;
  const previousBackend = process.env.STORAGE_BACKEND;
  process.env.STORAGE_BASE_DIR = storageDir;
  process.env.STORAGE_BACKEND = "local";
  const runtime = createStorageRuntime();
  const metrics = new ProcessingCapacityMetrics();
  const app = buildApp({ skipDatabase: true });
  app.register(
    fp(async (instance) => {
      instance.decorate("db", db);
      instance.decorate("authenticateApiKey", async () => {});
    }),
  );
  app.register(mediaRoutes, {
    ...mediaRouteStorageOptions(runtime),
    maxActiveVideosPerProject,
    capacityMetrics: metrics,
  });
  await app.ready();
  return {
    app,
    runtime,
    metrics,
    async close() {
      await app.close();
      runtime.close();
      if (previousDir === undefined) delete process.env.STORAGE_BASE_DIR;
      else process.env.STORAGE_BASE_DIR = previousDir;
      if (previousBackend === undefined) delete process.env.STORAGE_BACKEND;
      else process.env.STORAGE_BACKEND = previousBackend;
    },
  };
}

function makeFakeProcessors(storageDir: string) {
  const ffprobeService: FFprobeService = {
    async probe() {
      return {
        durationSeconds: 5,
        bitrate: 500_000,
        video: {
          codec: "h264",
          width: 1280,
          height: 720,
          frameRate: 30,
          rotation: 0,
        },
        audio: { codec: "aac" },
        rawMetadata: {},
      };
    },
  } as unknown as FFprobeService;

  const ffmpegService: FFmpegService = {
    async extractThumbnail(_inputPath: string, outputPath: string) {
      await mkdir(join(storageDir, ".tmp"), { recursive: true });
      await writeFile(outputPath, Buffer.from([0xff, 0xd8, 0xff, 0xd9]));
      return {
        mimeType: "image/jpeg",
        fileSizeBytes: 4,
        width: 320,
        height: 180,
        timestamp: 1,
      };
    },
  } as unknown as FFmpegService;

  const transcodingService: TranscodingService = {
    async transcodeVideo({ outputFilePath }: { outputFilePath: string }) {
      await writeFile(outputFilePath, mp4Bytes);
      return {
        mimeType: "video/mp4",
        fileSizeBytes: mp4Bytes.length,
        width: 640,
        height: 360,
        videoCodec: "h264",
        audioCodec: "aac",
        durationSeconds: 5,
      };
    },
  } as unknown as TranscodingService;

  return { ffprobeService, ffmpegService, transcodingService };
}

it("migration 010 backfills claimed uploads and active/fan-out/recovery assets while excluding unclaimed and terminal assets", async () => {
  const client = await pool.connect();
  try {
    assert.deepEqual(
      (await client.query("SELECT name FROM pgmigrations ORDER BY id")).rows.map(
        (r) => r.name,
      ),
      (await readTestMigrationPlan()).map((e) => e.name.slice(0, -4)),
    );

    await client.query("BEGIN");
    const schema = "lumen_test_webhook_upgrade";
    const verified = await client.query(
      `SELECT pg_get_userbyid(nspowner)=current_user AS owned,
       NOT EXISTS(SELECT 1 FROM pg_class WHERE relnamespace=n.oid)
       AND NOT EXISTS(SELECT 1 FROM pg_proc WHERE pronamespace=n.oid) AS empty
       FROM pg_namespace n WHERE nspname=$1`,
      [schema],
    );
    assert.deepEqual(verified.rows, [{ owned: true, empty: true }]);
    await client.query(`SET LOCAL search_path TO "${schema}", pg_catalog`);

    const plan = await readTestMigrationPlan();
    for (const entry of plan.slice(0, 9)) {
      await client.query(entry.up);
    }

    const { projectId } = await createProject(client, "Migration 010 Backfill");
    const ids = {
      unclaimed: randomUUID(),
      claimedActive: randomUUID(),
      claimedExpired: randomUUID(),
      readyQueued: randomUUID(),
      readyMissingJobs: randomUUID(),
      readyTerminal: randomUUID(),
      failed: randomUUID(),
      deleted: randomUUID(),
    };
    const claimActive = randomUUID();
    const claimExpired = randomUUID();

    await client.query(
      `INSERT INTO media_assets(id,project_id,original_filename,mime_type,file_size_bytes,storage_key,status,upload_claim_id,upload_claim_deadline_at)
       VALUES
         ($1,$9,'unclaimed.mp4','video/mp4',24,'k1','uploading',NULL,NULL),
         ($2,$9,'claimed-active.mp4','video/mp4',24,'k2','uploading',$10,clock_timestamp()+interval '10 minutes'),
         ($3,$9,'claimed-expired.mp4','video/mp4',24,'k3','uploading',$11,clock_timestamp()-interval '10 minutes'),
         ($4,$9,'ready-queued.mp4','video/mp4',24,'k4','ready',NULL,NULL),
         ($5,$9,'ready-missing.mp4','video/mp4',24,'k5','ready',NULL,NULL),
         ($6,$9,'ready-terminal.mp4','video/mp4',24,'k6','ready',NULL,NULL),
         ($7,$9,'failed.mp4','video/mp4',24,'k7','failed',NULL,NULL),
         ($8,$9,'deleted.mp4','video/mp4',24,'k8','deleted',NULL,NULL)`,
      [
        ids.unclaimed,
        ids.claimedActive,
        ids.claimedExpired,
        ids.readyQueued,
        ids.readyMissingJobs,
        ids.readyTerminal,
        ids.failed,
        ids.deleted,
        projectId,
        claimActive,
        claimExpired,
      ],
    );

    await client.query(
      `INSERT INTO processing_jobs(project_id,media_asset_id,operation,status)
       VALUES
         ($1,$2,'extract_metadata','queued'),
         ($1,$2,'generate_thumbnail','queued'),
         ($1,$3,'extract_metadata','completed'),
         ($1,$4,'extract_metadata','completed'),
         ($1,$4,'generate_thumbnail','completed')`,
      [projectId, ids.readyQueued, ids.readyMissingJobs, ids.readyTerminal],
    );

    await client.query(plan[9]!.up);

    const reserved = (
      await client.query<{ media_asset_id: string; owner_claim_id: string | null }>(
        "SELECT media_asset_id, owner_claim_id FROM processing_capacity_reservations ORDER BY media_asset_id",
      )
    ).rows;
    const reservedIds = new Set(reserved.map((r) => r.media_asset_id));

    assert.deepEqual(
      reservedIds,
      new Set([
        ids.claimedActive,
        ids.claimedExpired,
        ids.readyQueued,
        ids.readyMissingJobs,
      ]),
    );
    assert.equal(
      reserved.find((r) => r.media_asset_id === ids.claimedActive)?.owner_claim_id,
      claimActive,
    );
    assert.equal(
      reserved.find((r) => r.media_asset_id === ids.claimedExpired)?.owner_claim_id,
      claimExpired,
    );

    // Above-limit existing work (4 active > limit 2) drains without dropping reservations,
    // and immutability trigger guards reservation identity.
    await assert.rejects(
      client.query(
        "UPDATE processing_capacity_reservations SET owner_claim_id = gen_random_uuid() WHERE media_asset_id = $1",
        [ids.claimedActive],
      ),
      { code: "23514" },
    );
  } finally {
    await client.query("ROLLBACK").finally(() => client.release());
  }
});

it("enforces concurrent last slot, preserves rejected token, and lets a second project obtain output", async () => {
  const dir = join(TEST_STORAGE_DIR, `race-${randomUUID()}`);
  const { projectId: projectA } = await createProject(pool, "Project A");
  const { projectId: projectB } = await createProject(pool, "Project B");
  const server = await createUploadApp(pool, dir, 2);
  const media = new MediaService(pool, server.runtime, { maxActiveVideosPerProject: 2 });

  try {
    const a1 = await media.registerMedia(projectA, {
      original_filename: "a1.mp4",
      mime_type: "video/mp4",
      file_size_bytes: mp4Bytes.length,
    });
    const a2 = await media.registerMedia(projectA, {
      original_filename: "a2.mp4",
      mime_type: "video/mp4",
      file_size_bytes: mp4Bytes.length,
    });
    const a3 = await media.registerMedia(projectA, {
      original_filename: "a3.mp4",
      mime_type: "video/mp4",
      file_size_bytes: mp4Bytes.length,
    });
    const b1 = await media.registerMedia(projectB, {
      original_filename: "b1.mp4",
      mime_type: "video/mp4",
      file_size_bytes: mp4Bytes.length,
    });

    const put = (asset: { upload_url: string; upload_token: string }) =>
      server.app.inject({
        method: "PUT",
        url: asset.upload_url,
        headers: {
          authorization: `Bearer ${asset.upload_token}`,
          "content-type": "video/mp4",
          "content-length": String(mp4Bytes.length),
        },
        payload: mp4Bytes,
      });

    // Occupy slot 1 of 2 in Project A.
    const first = await put(a1);
    assert.equal(first.statusCode, 200);

    // Race for the last slot (slot 2 of 2) in Project A.
    const [r2, r3] = await Promise.all([put(a2), put(a3)]);
    const outcomes = [
      { asset: a2, res: r2 },
      { asset: a3, res: r3 },
    ];
    const winners = outcomes.filter((o) => o.res.statusCode === 200);
    const losers = outcomes.filter((o) => o.res.statusCode === 429);
    assert.equal(winners.length, 1);
    assert.equal(losers.length, 1);

    const loser = losers[0]!;
    assert.equal(loser.res.headers["retry-after"], undefined);
    assert.equal(loser.res.json().error, "processing_capacity_exceeded");

    // Rejected asset keeps its original upload token intact with no reservation row.
    const loserRow = (
      await pool.query(
        "SELECT status, upload_token_hash, upload_claim_id FROM media_assets WHERE id = $1",
        [loser.asset.id],
      )
    ).rows[0];
    assert.equal(loserRow.status, "uploading");
    assert.equal(loserRow.upload_token_hash, hashSha256(loser.asset.upload_token));
    assert.equal(loserRow.upload_claim_id, null);

    // Second project independently uploads and obtains durable output while Project A is full.
    const bRes = await put(b1);
    assert.equal(bRes.statusCode, 200);
    const bJobs = (
      await pool.query<{ id: string; operation: string; parameters: Record<string, unknown> }>(
        "SELECT id, operation, parameters FROM processing_jobs WHERE media_asset_id = $1 ORDER BY operation",
        [b1.id],
      )
    ).rows;
    const fakes = makeFakeProcessors(dir);
    for (const j of bJobs) {
      await processJob(
        {
          id: j.id,
          name: j.operation,
          data: {
            jobId: j.id,
            projectId: projectB,
            mediaAssetId: b1.id,
            operation: j.operation,
            parameters: j.parameters,
          },
        } as unknown as Job<LumenJobPayload, LumenJobResult>,
        pool,
        { storageRuntime: server.runtime, ...fakes },
      );
    }
    const bOutputs = await pool.query(
      "SELECT output_type FROM media_outputs WHERE media_asset_id = $1",
      [b1.id],
    );
    assert.ok((bOutputs.rowCount ?? 0) >= 1);

    // Operational snapshot reflects active reservations and output latency.
    const snapshot = await queryProcessingCapacityOperationalSnapshot(pool);
    assert.ok(snapshot.activeReservations >= 2);
    assert.ok(snapshot.acceptedToFirstOutput.sampleCount >= 1);

    // Completing Project A's a1 frees one slot so the kept token can now succeed!
    const a1Jobs = (
      await pool.query<{ id: string; operation: string; parameters: Record<string, unknown> }>(
        "SELECT id, operation, parameters FROM processing_jobs WHERE media_asset_id = $1 ORDER BY operation",
        [a1.id],
      )
    ).rows;
    for (const j of a1Jobs) {
      await processJob(
        {
          id: j.id,
          name: j.operation,
          data: {
            jobId: j.id,
            projectId: projectA,
            mediaAssetId: a1.id,
            operation: j.operation,
            parameters: j.parameters,
          },
        } as unknown as Job<LumenJobPayload, LumenJobResult>,
        pool,
        { storageRuntime: server.runtime, ...fakes },
      );
    }
    // Fail any fanned-out transcode jobs to reach terminal processing cleanly.
    await pool.query(
      "UPDATE processing_jobs SET status = 'completed', completed_at = clock_timestamp() WHERE media_asset_id = $1 AND status IN ('queued', 'processing')",
      [a1.id],
    );
    await reconcileProcessingCapacityReservations(pool, { batchSize: 10 });

    const retryLoser = await put(loser.asset);
    assert.equal(retryLoser.statusCode, 200);
  } finally {
    await server.close();
  }
});

it("retains slot across retries and fan-out, ignores expiry alone, releases export independently, and reconciles exactly once", async () => {
  const { projectId } = await createProject(pool, "Lifecycle Check", "export");
  const media = new MediaService(pool, undefined, { maxActiveVideosPerProject: 3 });

  // 1. Expired uploading claim MUST NOT be released by reconciliation alone.
  const expiring = await media.registerMedia(projectId, {
    original_filename: "exp.mp4",
    mime_type: "video/mp4",
    file_size_bytes: mp4Bytes.length,
  });
  const claimed = await media.claimUploadToken(
    expiring.id,
    expiring.upload_token,
    1_000,
    0,
    undefined,
    undefined,
    projectId,
  );
  assert.ok(claimed.claimed);
  await pool.query(
    "UPDATE media_assets SET upload_claim_deadline_at = clock_timestamp() - interval '1 minute' WHERE id = $1",
    [expiring.id],
  );
  const skipExpired = await reconcileProcessingCapacityReservations(pool, { batchSize: 10 });
  assert.equal(skipExpired.released, 0);

  // Expiration service transitions to failed and atomically releases with upload_expired.
  const expirationService = new UploadExpirationService(async () => {
    const client = await pool.connect();
    return {
      db: client,
      async verifyTarget() {},
      async close() {
        client.release();
      },
    };
  });
  const expired = await expirationService.expire({
    projectId,
    claims: [{ asset_id: expiring.id, claim_id: claimed.asset.claimId }],
  });
  assert.equal(expired[0]?.outcome, "expired");
  const expRes = (
    await pool.query(
      "SELECT released_at, release_reason FROM processing_capacity_reservations WHERE media_asset_id = $1",
      [expiring.id],
    )
  ).rows[0];
  assert.ok(expRes.released_at instanceof Date);
  assert.equal(expRes.release_reason, "upload_expired");

  // 2. Retry + fan-out retention and export-confirmation independence.
  const asset = await media.registerMedia(projectId, {
    original_filename: "export.mp4",
    mime_type: "video/mp4",
    file_size_bytes: mp4Bytes.length,
  });
  const assetClaim = await media.claimUploadToken(
    asset.id,
    asset.upload_token,
    60_000,
    0,
    undefined,
    undefined,
    projectId,
  );
  assert.ok(assetClaim.claimed);
  await pool.query(
    `UPDATE media_assets SET status = 'ready', uploaded_bytes = $2 WHERE id = $1`,
    [asset.id, mp4Bytes.length],
  );
  const metaJob = randomUUID();
  const thumbJob = randomUUID();
  const transcodeJob = randomUUID();
  await pool.query(
    `INSERT INTO processing_jobs(id, project_id, media_asset_id, operation, status, current_attempt_number)
     VALUES
       ($1,$4,$5,'extract_metadata','completed',1),
       ($2,$4,$5,'generate_thumbnail','queued',1),
       ($3,$4,$5,'transcode','completed',1)`,
    [metaJob, thumbJob, transcodeJob, projectId, asset.id],
  );
  // Still queued for retry -> reconciliation MUST retain slot.
  assert.equal(
    (await reconcileProcessingCapacityReservations(pool, { batchSize: 10 })).released,
    0,
  );

  // Move final retry job to terminal completed without direct release; export unconfirmed.
  await pool.query(
    `UPDATE processing_jobs SET status = 'completed', completed_at = clock_timestamp() WHERE id = $1`,
    [thumbJob],
  );

  // Concurrent reconcilers must release exactly once.
  const [p1, p2] = await Promise.all([
    reconcileProcessingCapacityReservations(pool, { batchSize: 10 }),
    reconcileProcessingCapacityReservations(pool, { batchSize: 10 }),
  ]);
  assert.equal(p1.released + p2.released, 1);
  assert.equal(
    (await reconcileProcessingCapacityReservations(pool, { batchSize: 10 })).released,
    0,
  );
  const finalRes = (
    await pool.query(
      "SELECT released_at, release_reason FROM processing_capacity_reservations WHERE media_asset_id = $1",
      [asset.id],
    )
  ).rows[0];
  assert.ok(finalRes.released_at instanceof Date);
  assert.equal(finalRes.release_reason, "processing_terminal");
});
