import "../../test/integration-preload.js";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { mkdir, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { after, before, it } from "node:test";
import type { Job } from "bullmq";
import { buildApp } from "../../app.js";
import { generateApiKey } from "../../shared/crypto.js";
import { createStorageRuntime } from "../../shared/storage/storage-runtime.js";
import { assertTestDatabase, TestPool } from "../../test/db-guard.js";
import { readTestMigrationPlan } from "../../test/migration-plan.js";
import {
  removeTestStorage,
  testStorageDirectory,
} from "../../test/test-environment.js";
import { processJob } from "../../workers/processor.js";
import type { LumenJobPayload, LumenJobResult } from "../../workers/queue.js";
import {
  browserToken,
  testClerkService,
} from "../browser/browser-test-fixtures.js";
import { ExportCleanupService } from "./export-cleanup.service.js";
import type { FFmpegService } from "./ffmpeg.service.js";
import type { FFprobeService } from "./ffprobe.service.js";
import type { TranscodingService } from "./transcoding.service.js";

const TEST_STORAGE_DIR = testStorageDirectory("process-and-export");
const jpeg = Buffer.from([0xff, 0xd8, 0xff, 0xe0, 0x00, 0x02, 0xff, 0xd9]);
const mp4 = Buffer.from("00000018667479706d703432000000006d70343269736f6d", "hex");

let pool: TestPool;

before(async () => {
  pool = new TestPool();
  await assertTestDatabase(pool);
  await pool.query(
    `TRUNCATE TABLE media_outputs, job_attempts, processing_jobs, outbox_events, media_assets, api_keys, projects, account_identities, accounts CASCADE;`,
  );
});

after(async () => {
  await pool.end();
  await removeTestStorage(TEST_STORAGE_DIR);
});

it("migration 009 enforces immutable modes, 24h retention check, and export-only output metadata", async () => {
  const client = await pool.connect();
  try {
    assert.deepEqual(
      (await client.query("SELECT name FROM pgmigrations ORDER BY id")).rows.map(
        (r) => r.name,
      ),
      (await readTestMigrationPlan()).map((e) => e.name.slice(0, -4)),
    );

    await client.query("BEGIN");
    const accountId = randomUUID();
    const projectId = randomUUID();
    await client.query("INSERT INTO accounts (id, email) VALUES ($1, $2)", [
      accountId,
      `${accountId}@test.invalid`,
    ]);
    await client.query(
      "INSERT INTO projects (id, account_id, name) VALUES ($1, $2, 'M009 Check')",
      [projectId, accountId],
    );

    const hostedAssetId = randomUUID();
    await client.query(
      `INSERT INTO media_assets (id, project_id, original_filename, mime_type, file_size_bytes, storage_key, processing_mode)
       VALUES ($1, $2, 'h.mp4', 'video/mp4', 24, 'h.mp4', 'hosted')`,
      [hostedAssetId, projectId],
    );

    const exportAssetId = randomUUID();
    await client.query(
      `INSERT INTO media_assets (id, project_id, original_filename, mime_type, file_size_bytes, storage_key, processing_mode)
       VALUES ($1, $2, 'e.mp4', 'video/mp4', 24, 'e.mp4', 'export')`,
      [exportAssetId, projectId],
    );

    const jobId = randomUUID();
    await client.query(
      `INSERT INTO processing_jobs (id, project_id, media_asset_id, operation, status)
       VALUES ($1, $2, $3, 'generate_thumbnail', 'completed')`,
      [jobId, projectId, hostedAssetId],
    );
    const hostedOutId = randomUUID();
    await client.query(
      `INSERT INTO media_outputs (id, media_asset_id, processing_job_id, output_type, logical_key, version, is_current, storage_key, mime_type, file_size_bytes)
       VALUES ($1, $2, $3, 'thumbnail', 'thumbnail_default', 1, true, 't.jpg', 'image/jpeg', 8)`,
      [hostedOutId, hostedAssetId, jobId],
    );

    // Trigger guards reject mode mutation, non-24h deadlines, and confirmations on hosted outputs
    const guarded = await client.query(`DO $$ BEGIN
      BEGIN
        UPDATE media_assets SET processing_mode = 'export' WHERE id = '${hostedAssetId}'::uuid;
        RAISE EXCEPTION 'expected mode immutability failure';
      EXCEPTION WHEN check_violation THEN NULL;
      END;
      BEGIN
        UPDATE media_assets SET export_settled_at = clock_timestamp(), export_expires_at = clock_timestamp() + INTERVAL '1 hour'
        WHERE id = '${exportAssetId}'::uuid;
        RAISE EXCEPTION 'expected 24h interval check failure';
      EXCEPTION WHEN check_violation THEN NULL;
      END;
      BEGIN
        UPDATE media_outputs SET export_confirmed_at = clock_timestamp() WHERE id = '${hostedOutId}'::uuid;
        RAISE EXCEPTION 'expected hosted confirmation rejection';
      EXCEPTION WHEN check_violation THEN NULL;
      END;
    END $$;`);
    assert.equal(guarded.command, "DO");
  } finally {
    await client.query("ROLLBACK").finally(() => client.release());
  }
});

it("runs end-to-end Process and Export lifecycle with concurrent jobs, DB-authoritative 410, and bounded cleanup", async () => {
  const prevBackend = process.env.STORAGE_BACKEND;
  const prevBase = process.env.STORAGE_BASE_DIR;
  process.env.STORAGE_BACKEND = "local";
  process.env.STORAGE_BASE_DIR = TEST_STORAGE_DIR;

  const storageRuntime = createStorageRuntime();
  const app = buildApp({
    logger: false,
    storageRuntime,
    clerkService: testClerkService(),
  });
  await app.ready();

  try {
    const accountId = randomUUID();
    const projectId = randomUUID();
    const clerkSubject = `user_${randomUUID().replaceAll("-", "")}`;
    await pool.query("INSERT INTO accounts (id, email) VALUES ($1, $2)", [
      accountId,
      `${accountId}@test.invalid`,
    ]);
    await pool.query(
      "INSERT INTO account_identities (account_id, provider, provider_subject) VALUES ($1, 'clerk', $2)",
      [accountId, clerkSubject],
    );
    await pool.query(
      "INSERT INTO projects (id, account_id, name) VALUES ($1, $2, 'Export E2E')",
      [projectId, accountId],
    );
    const key = generateApiKey("lumen_live");
    await pool.query(
      "INSERT INTO api_keys (project_id, name, key_prefix, key_hash) VALUES ($1, 'E2E', $2, $3)",
      [projectId, key.keyPrefix, key.hash],
    );
    const apiHeaders = { authorization: `Bearer ${key.apiKey}` };
    const clerkHeaders = {
      authorization: `Bearer ${await browserToken(clerkSubject)}`,
    };

    // Media API keys cannot mutate project processing_mode
    assert.equal(
      (
        await app.inject({
          method: "PATCH",
          url: "/v1/project",
          headers: apiHeaders,
          payload: { processing_mode: "export" },
        })
      ).statusCode,
      404,
    );
    assert.equal(
      (
        await app.inject({
          method: "PATCH",
          url: `/v1/browser/dashboard/projects/${projectId}/processing-mode`,
          headers: apiHeaders,
          payload: { processing_mode: "export" },
        })
      ).statusCode,
      401,
    );

    // Opt project into export mode via Clerk-authenticated dashboard owner
    const opt = await app.inject({
      method: "PATCH",
      url: `/v1/browser/dashboard/projects/${projectId}/processing-mode`,
      headers: clerkHeaders,
      payload: { processing_mode: "export" },
    });
    assert.equal(opt.statusCode, 200);
    assert.equal(opt.json().processing_mode, "export");

    // Read-only API-key project inspection reflects opted-in mode
    const projectInspection = await app.inject({
      url: "/v1/project",
      headers: apiHeaders,
    });
    assert.equal(projectInspection.statusCode, 200);
    assert.equal(projectInspection.json().processing_mode, "export");

    // Register & upload export asset
    const reg = await app.inject({
      method: "POST",
      url: "/v1/media",
      headers: apiHeaders,
      payload: {
        original_filename: "export.mp4",
        mime_type: "video/mp4",
        file_size_bytes: mp4.length,
        transcoding: { profiles: ["360p"] },
      },
    });
    assert.equal(reg.statusCode, 201);
    const assetId = reg.json().id as string;
    const upload = await app.inject({
      method: "PUT",
      url: reg.json().upload_url,
      headers: {
        authorization: `Bearer ${reg.json().upload_token}`,
        "content-type": "video/mp4",
        "content-length": String(mp4.length),
      },
      payload: mp4,
    });
    assert.equal(upload.statusCode, 200);

    const ffprobeService = {
      async probe() {
        return {
          containerFormat: "mov,mp4",
          durationSeconds: 3,
          bitrate: 800_000,
          video: { width: 1280, height: 720, codec: "h264", frameRate: 30 },
          audio: { codec: "aac" },
        };
      },
    } as unknown as FFprobeService;
    const ffmpegService = {
      async extractThumbnail(_in: string, out: string) {
        await mkdir(join(out, ".."), { recursive: true });
        await writeFile(out, jpeg);
        return {
          outputFilePath: out,
          width: 640,
          height: 360,
          fileSizeBytes: jpeg.length,
          mimeType: "image/jpeg" as const,
          timestamp: 1,
        };
      },
    } as unknown as FFmpegService;
    const transcodingService = {
      async transcodeVideo(opts: { outputFilePath: string }) {
        await mkdir(join(opts.outputFilePath, ".."), { recursive: true });
        await writeFile(opts.outputFilePath, mp4);
        return {
          outputFilePath: opts.outputFilePath,
          width: 640,
          height: 360,
          fileSizeBytes: mp4.length,
          mimeType: "video/mp4" as const,
          durationSeconds: 3,
          bitrate: 800_000,
          videoCodec: "h264",
          audioCodec: "aac",
        };
      },
    } as unknown as TranscodingService;

    const initialJobs = await pool.query<{
      id: string;
      operation: "extract_metadata" | "generate_thumbnail";
    }>(
      `SELECT id, operation FROM processing_jobs WHERE media_asset_id = $1 ORDER BY operation`,
      [assetId],
    );
    const metaJob = initialJobs.rows.find((j) => j.operation === "extract_metadata")!;
    const thumbJob = initialJobs.rows.find((j) => j.operation === "generate_thumbnail")!;

    await processJob(
      {
        name: "extract_metadata",
        data: {
          jobId: metaJob.id,
          projectId,
          mediaAssetId: assetId,
          operation: "extract_metadata",
        },
      } as Job<LumenJobPayload, LumenJobResult>,
      pool,
      { storageRuntime, ffprobeService },
    );

    const transcodeJob = (
      await pool.query<{ id: string; parameters: Record<string, unknown> }>(
        `SELECT id, parameters FROM processing_jobs WHERE media_asset_id = $1 AND operation = 'transcode'`,
        [assetId],
      )
    ).rows[0]!;

    // Process thumbnail & transcode concurrently
    await Promise.all([
      processJob(
        {
          name: "generate_thumbnail",
          data: {
            jobId: thumbJob.id,
            projectId,
            mediaAssetId: assetId,
            operation: "generate_thumbnail",
          },
        } as Job<LumenJobPayload, LumenJobResult>,
        pool,
        { storageRuntime, ffprobeService, ffmpegService },
      ),
      processJob(
        {
          name: "transcode",
          data: {
            jobId: transcodeJob.id,
            projectId,
            mediaAssetId: assetId,
            operation: "transcode",
            parameters: transcodeJob.parameters,
          },
        } as Job<LumenJobPayload, LumenJobResult>,
        pool,
        { storageRuntime, transcodingService },
      ),
    ]);

    // Settled with 24h deadline
    const statusRes = await app.inject({
      url: `/v1/media/${assetId}`,
      headers: apiHeaders,
    });
    assert.equal(statusRes.statusCode, 200);
    const statusJson = statusRes.json();
    assert.equal(statusJson.export.state, "available");
    const thumbOutputId = statusJson.thumbnail.output_id as string;
    const confirmRes = await app.inject({
      method: "POST",
      url: `/v1/media/${assetId}/export/confirm`,
      headers: apiHeaders,
      payload: { output_id: thumbOutputId, version: 1 },
    });
    assert.equal(confirmRes.statusCode, 200);

    // Confirmations never hide outputs early
    const thumbDownload = await app.inject({
      url: `/v1/media/${assetId}/thumbnail`,
      headers: apiHeaders,
    });
    assert.equal(thumbDownload.statusCode, 200);
    assert.equal(thumbDownload.headers["cache-control"], "private, no-store");

    // Cleanup deletes original immediately after settlement, preserves outputs before deadline
    const cleanup = new ExportCleanupService(pool, storageRuntime);
    const pass1 = await cleanup.runPass();
    assert.equal(pass1.originalsDeleted, 1);
    assert.equal(pass1.outputsDeleted, 0);

    // Also verify superseded output cleanup + 410 gating after 24h deadline
    const dest = storageRuntime.resolveDestination(
      (await pool.query<{ storage_destination_id: string }>(`SELECT storage_destination_id FROM media_assets WHERE id = $1`, [assetId])).rows[0]!.storage_destination_id,
    );
    const supersededId = randomUUID();
    const supersededKey = `media/${projectId}/${assetId}/renditions/rendition_360p_${supersededId}.mp4`;
    if (dest.backend === "local") {
      await mkdir(join(dest.localStorage.resolvePath(supersededKey), ".."), { recursive: true });
      await writeFile(dest.localStorage.resolvePath(supersededKey), mp4);
    }
    await pool.query(
      `INSERT INTO media_outputs (id, media_asset_id, processing_job_id, output_type, logical_key, version, is_current, storage_key, storage_destination_id, mime_type, file_size_bytes)
       VALUES ($1, $2, $3, 'rendition', 'rendition_360p', 99, false, $4, $5, 'video/mp4', $6)`,
      [supersededId, assetId, transcodeJob.id, supersededKey, dest.id, mp4.length],
    );

    // Simulate 25h elapsed in DB by inserting an expired copy row or adjusting timestamps on a fresh asset?
    // Because export_settled_at is guarded immutable once set, test derived expiration via a second settled export asset whose jobs completed 25h ago.
    const expiredAssetId = randomUUID();
    const expiredMetaId = randomUUID();
    const expiredThumbJobId = randomUUID();
    const expiredThumbOutId = randomUUID();
    const expiredThumbKey = `media/${projectId}/${expiredAssetId}/thumbnails/thumbnail_default_${expiredThumbOutId}.jpg`;
    if (dest.backend === "local") {
      await mkdir(join(dest.localStorage.resolvePath(expiredThumbKey), ".."), { recursive: true });
      await writeFile(dest.localStorage.resolvePath(expiredThumbKey), jpeg);
    }
    await pool.query(
      `INSERT INTO media_assets (id, project_id, original_filename, mime_type, file_size_bytes, uploaded_bytes, storage_key, storage_destination_id, processing_mode, status)
       VALUES ($1, $2, 'old.mp4', 'video/mp4', 24, 24, $3, $4, 'export', 'ready')`,
      [expiredAssetId, projectId, `media/${projectId}/${expiredAssetId}/uploads/${randomUUID()}/original.mp4`, dest.id],
    );
    await pool.query(
      `INSERT INTO processing_jobs (id, project_id, media_asset_id, operation, status, completed_at)
       VALUES ($1, $2, $3, 'extract_metadata', 'completed', NOW() - INTERVAL '25 hours'),
              ($4, $2, $3, 'generate_thumbnail', 'completed', NOW() - INTERVAL '25 hours')`,
      [expiredMetaId, projectId, expiredAssetId, expiredThumbJobId],
    );
    await pool.query(
      `INSERT INTO media_outputs (id, media_asset_id, processing_job_id, output_type, logical_key, version, is_current, storage_key, storage_destination_id, mime_type, file_size_bytes)
       VALUES ($1, $2, $3, 'thumbnail', 'thumbnail_default', 1, true, $4, $5, 'image/jpeg', $6)`,
      [expiredThumbOutId, expiredAssetId, expiredThumbJobId, expiredThumbKey, dest.id, jpeg.length],
    );

    // Even before reconciliation/sweeper runs, API and Browser return 410 Gone
    assert.equal(
      (await app.inject({ url: `/v1/media/${expiredAssetId}/thumbnail`, headers: apiHeaders })).statusCode,
      410,
    );
    assert.equal(
      (await app.inject({ url: `/v1/browser/media/${expiredAssetId}/thumbnail`, headers: clerkHeaders })).statusCode,
      410,
    );

    // Sweeper reconciles and deletes the expired output
    const pass2 = await cleanup.runPass();
    assert.equal(pass2.reconciled, 1);
    assert.equal(pass2.outputsDeleted, 1);
  } finally {
    await app.close();
    storageRuntime.close();
    if (prevBackend === undefined) delete process.env.STORAGE_BACKEND;
    else process.env.STORAGE_BACKEND = prevBackend;
    if (prevBase === undefined) delete process.env.STORAGE_BASE_DIR;
    else process.env.STORAGE_BASE_DIR = prevBase;
  }
});
