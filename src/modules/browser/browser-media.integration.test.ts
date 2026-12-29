import "../../test/integration-preload.js";
import { it } from "node:test";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { execFile } from "node:child_process";
import { readFile } from "node:fs/promises";
import { join, resolve } from "node:path";
import { promisify } from "node:util";
import { buildApp } from "../../app.js";
import { TestPool } from "../../test/db-guard.js";
import {
  testStorageDirectory,
  removeTestStorage,
} from "../../test/test-environment.js";
import { createMediaQueue } from "../../workers/queue.js";
import { createMediaWorker } from "../../workers/worker.js";
import { OutboxPublisher } from "../../workers/outbox-publisher.js";
import { browserToken, testClerkService } from "./browser-test-fixtures.js";
import { hashSha256 } from "../../shared/crypto.js";

for (const withRenditions of [false, true]) it(
  withRenditions
    ? "Clerk browser upload resolves selected profiles and delivers current tenant-scoped renditions"
    : "Clerk browser upload processes through the existing outbox/worker and delivers tenant-scoped metadata/JPEG",
  {
    timeout: 60000,
  },
  async () => {
    const directory = testStorageDirectory(withRenditions ? "browser-rendition" : "browser-media");
    const previousStorage = process.env.STORAGE_BASE_DIR;
    const previousBackend = process.env.STORAGE_BACKEND;
    process.env.STORAGE_BASE_DIR = directory;
    process.env.STORAGE_BACKEND = "local";
    const db = new TestPool();
    const queueName = `browser-${randomUUID()}`;
    const queue = createMediaQueue(queueName);
    const logger = { info() {}, warn() {}, error() {} };
    const worker = createMediaWorker({ queueName, db, logger });
    const publisher = new OutboxPublisher(db, queue, {
      pollIntervalMs: 50,
      logger,
    });
    const app = buildApp({ logger: false, clerkService: testClerkService() });
    const subject = `user_${randomUUID().replace(/-/g, "")}`;
    const otherSubject = `user_${randomUUID().replace(/-/g, "")}`;
    try {
      const projectIds: string[] = [];
      for (const sub of [subject, otherSubject]) {
        const account = randomUUID(),
          project = randomUUID();
        await db.query("INSERT INTO accounts (id, email) VALUES ($1, $2)", [
          account,
          `${account}@test.invalid`,
        ]);
        await db.query(
          "INSERT INTO account_identities (account_id, provider, provider_subject) VALUES ($1, 'clerk', $2)",
          [account, sub],
        );
        await db.query(
          "INSERT INTO projects (id, account_id, name) VALUES ($1, $2, $3)",
          [project, account, "Browser"],
        );
        projectIds.push(project);
      }
      const origin = await app.listen({ host: "127.0.0.1", port: 0 });
      const headers = {
        authorization: `Bearer ${await browserToken(subject)}`,
      };
      const otherHeaders = {
        authorization: `Bearer ${await browserToken(otherSubject)}`,
      };
      const sample = resolve("src/test/fixtures/valid_sample.mp4");
      const profiles = ["720p", "360p", "480p"];
      const source = withRenditions ? join(directory, "source.mp4") : sample;
      if (withRenditions) {
        await promisify(execFile)(process.env.FFMPEG_PATH ?? "ffmpeg", [
          "-v", "error", "-i", sample, "-vf", "scale=1280:720",
          "-c:v", "mpeg4", "-threads", "1", "-c:a", "copy", source,
        ], { timeout: 10000 });
      }
      const bytes = await readFile(source);
      const registration = await fetch(`${origin}/v1/browser/media`, {
        method: "POST",
        headers: { ...headers, "content-type": "application/json" },
        body: JSON.stringify({
          original_filename: "browser.mp4",
          mime_type: "video/mp4",
          file_size_bytes: bytes.length,
          transcoding: withRenditions ? { enabled: true, profiles } : { enabled: false },
        }),
      });
      assert.equal(registration.status, 201);
      const asset = (await registration.json()) as {
        id: string;
        upload_token: string;
        upload_url: string;
        project_id?: string;
      };
      assert.equal(asset.project_id, undefined);
      const stored = await db.query(
        "SELECT project_id FROM media_assets WHERE id=$1",
        [asset.id],
      );
      assert.equal(stored.rows[0].project_id, projectIds[0]);
      const statusUrl = `${origin}/v1/browser/media/${asset.id}`;
      const beforeUpload = await fetch(statusUrl, { headers });
      assert.equal(beforeUpload.status, 200);
      const pending = await beforeUpload.json();
      assert.deepEqual(pending.processing, []);
      assert.deepEqual(pending.thumbnail, { status: "not_found" });
      assert.equal(pending.technical.duration_seconds, null);
      assert.equal(pending.transcoding.resolution, withRenditions ? "awaiting_upload" : "not_requested");
      assert.equal(
        (
          await fetch(`${origin}${asset.upload_url}`, {
            method: "PUT",
            headers: { ...headers, "content-type": "video/mp4" },
            body: bytes,
          })
        ).status,
        401,
      );
      const uploadHeaders = {
        authorization: `Bearer ${asset.upload_token}`,
        "content-type": "video/mp4",
      };
      const uploaded = await fetch(origin + asset.upload_url, {
        method: "PUT",
        headers: uploadHeaders,
        body: bytes,
      });
      assert.equal(uploaded.status, 200, await uploaded.text());
      assert.equal(
        (
          await fetch(origin + asset.upload_url, {
            method: "PUT",
            headers: uploadHeaders,
            body: bytes,
          })
        ).status,
        409,
      );
      publisher.start();
      let completed = false;
      for (let attempt = 0; attempt < 400; attempt++) {
        const jobs = await db.query(
          "SELECT operation, status FROM processing_jobs WHERE media_asset_id=$1",
          [asset.id],
        );
        if (
          jobs.rows.length === (withRenditions ? 4 : 2) &&
          jobs.rows.every((row) => row.status === "completed")
        ) {
          completed = true;
          break;
        }
        if (jobs.rows.some((row) => row.status === "failed"))
          assert.fail("Browser fixture processing failed");
        await new Promise((resolve) => setTimeout(resolve, 100));
      }
      assert.equal(completed, true);
      const status = await fetch(statusUrl, { headers });
      assert.equal(status.status, 200);
      const text = await status.text();
      const dto = JSON.parse(text);
      assert.equal(dto.status, "ready");
      assert.ok(dto.technical.duration_seconds > 0);
      assert.ok(dto.technical.width > 0);
      assert.ok(
        dto.processing.every(
          (job: { status: string }) => job.status === "completed",
        ),
      );
      assert.doesNotMatch(
        text,
        /storage_key|consumed_token_hash|rawMetadata|project_id|account_id|parameters/,
      );
      const thumbnail = await fetch(origin + dto.thumbnail.url, { headers });
      assert.equal(thumbnail.status, 200);
      assert.equal(thumbnail.headers.get("content-type"), "image/jpeg");
      const jpeg = Buffer.from(await thumbnail.arrayBuffer());
      assert.equal(jpeg.readUInt16BE(0), 0xffd8);
      for (const suffix of ["", "/thumbnail"]) {
        const path = `${origin}/v1/browser/media/${asset.id}${suffix}`;
        assert.equal(
          (await fetch(path, { headers: otherHeaders })).status,
          404,
        );
        assert.equal((await fetch(path)).status, 401);
      }
      if (withRenditions) {
        assert.equal(dto.transcoding.mode, "client_selected");
        assert.equal(dto.transcoding.resolution, "resolved");
        assert.deepEqual(dto.transcoding.requested_profiles, profiles);
        const [skipped, low, medium] = dto.transcoding.profiles;
        assert.deepEqual(skipped, {
          profile: "720p",
          outcome: "skipped",
          job_status: null,
          skip_reason: "SOURCE_ALREADY_WITHIN_PROFILE",
          current_output: null,
        });
        for (const [entry, profile, width, height] of [
          [low, "360p", 640, 360],
          [medium, "480p", 852, 480],
        ] as const) {
          assert.equal(entry.profile, profile);
          assert.equal(entry.outcome, "ready");
          assert.equal(entry.job_status, "completed");
          assert.equal(entry.current_output.width, width);
          assert.equal(entry.current_output.height, height);
          assert.equal(entry.current_output.video_codec, "h264");
          assert.equal(entry.current_output.version, 1);
          assert.ok(entry.current_output.duration_seconds > 0);
          assert.ok(Number.isSafeInteger(entry.current_output.file_size_bytes));
          assert.equal(entry.current_output.mime_type, "video/mp4");
        }
        const url = origin + low.current_output.url;
        const partial = await fetch(url, { headers: { ...headers, range: "bytes=0-1" } });
        assert.equal(partial.status, 206);
        assert.equal(partial.headers.get("content-type"), "video/mp4");
        assert.equal(partial.headers.get("cache-control"), "no-store");
        assert.equal(partial.headers.get("accept-ranges"), "bytes");
        assert.equal(partial.headers.get("content-range"), `bytes 0-1/${low.current_output.file_size_bytes}`);
        assert.equal(Number(partial.headers.get("content-length")), 2);
        const partialBytes = Buffer.from(await partial.arrayBuffer());
        const delivered = await fetch(url, { headers });
        assert.equal(delivered.status, 200);
        assert.equal(delivered.headers.get("content-type"), "video/mp4");
        assert.equal(delivered.headers.get("cache-control"), "no-store");
        assert.equal(delivered.headers.get("accept-ranges"), "bytes");
        assert.equal(delivered.headers.get("content-range"), null);
        const mp4 = Buffer.from(await delivered.arrayBuffer());
        assert.deepEqual(partialBytes, mp4.subarray(0, 2));
        assert.equal(mp4.length, low.current_output.file_size_bytes);
        assert.equal(Number(delivered.headers.get("content-length")), mp4.length);
        assert.equal(mp4.toString("ascii", 4, 8), "ftyp");
        const foreign = await fetch(url, { headers: otherHeaders });
        const missing = await fetch(url.replace(asset.id, randomUUID()), { headers: otherHeaders });
        assert.equal(foreign.status, 404);
        assert.equal(missing.status, 404);
        assert.deepEqual(await foreign.json(), await missing.json());
        assert.equal((await fetch(url)).status, 401);

        // Model a later job without scheduling more FFmpeg work; tie the timestamps to exercise UUID ordering.
        const laterId = "ffffffff-ffff-4fff-bfff-ffffffffffff";
        const later = await db.query(
          `INSERT INTO processing_jobs
             (id, project_id, media_asset_id, operation, parameters, status, created_at)
           SELECT $2, project_id, media_asset_id, operation, parameters, 'queued', created_at
           FROM processing_jobs
           WHERE media_asset_id = $1 AND operation = 'transcode' AND parameters->>'profile' = '360p'`,
          [asset.id, laterId],
        );
        assert.equal(later.rowCount, 1);
        // JSON null in a partial summary must not mask the legacy skip array.
        await db.query(
          `UPDATE media_assets SET metadata = jsonb_set(metadata, '{transcoding,skipped}', 'null'::jsonb)
           WHERE id = $1 AND project_id = $2`,
          [asset.id, projectIds[0]],
        );
        for (const jobStatus of ["queued", "processing", "failed"]) {
          const updated = await db.query(
            "UPDATE processing_jobs SET status = $1 WHERE id = $2 AND project_id = $3",
            [jobStatus, laterId, projectIds[0]],
          );
          assert.equal(updated.rowCount, 1);
          const refreshed = await fetch(statusUrl, { headers });
          assert.equal(refreshed.status, 200);
          const latest = (await refreshed.json()).transcoding;
          assert.equal(latest.resolution, "resolved");
          assert.deepEqual(latest.profiles[0], skipped);
          assert.deepEqual(latest.profiles[1], { ...low, job_status: jobStatus });
          const current = await fetch(url, { headers });
          assert.equal(current.status, 200);
          assert.deepEqual(Buffer.from(await current.arrayBuffer()), mp4);
        }

        const apiKey = randomUUID();
        await db.query(
          "INSERT INTO api_keys (project_id, name, key_prefix, key_hash) VALUES ($1, $2, $3, $4)",
          [projectIds[0], "Rendition regression", apiKey.slice(0, 8), hashSha256(apiKey)],
        );
        const apiHeaders = { authorization: `Bearer ${apiKey}` };
        assert.equal((await fetch(url, { headers: apiHeaders })).status, 401);
        const apiUrl = url.replace("/v1/browser/media/", "/v1/media/");
        assert.equal((await fetch(apiUrl, { headers })).status, 401);
        const apiRendition = await fetch(apiUrl, { headers: apiHeaders });
        assert.equal(apiRendition.status, 200);
        assert.deepEqual(Buffer.from(await apiRendition.arrayBuffer()), mp4);
      } else {
        assert.deepEqual(dto.transcoding, {
          mode: "disabled", requested_profiles: [], resolution: "not_requested", profiles: [],
        });
      }
      // A second active project must revoke implicit selection on all browser reads.
      const account = await db.query(
        "SELECT account_id FROM projects WHERE id=$1",
        [projectIds[0]],
      );
      await db.query(
        "INSERT INTO projects (account_id, name) VALUES ($1, 'Ambiguous')",
        [account.rows[0].account_id],
      );
      assert.equal(
        (await fetch(`${origin}/v1/browser/media/${asset.id}`, { headers }))
          .status,
        409,
      );
    } finally {
      await publisher.stop();
      await worker.close();
      await queue.obliterate({ force: true });
      await queue.close();
      await app.close();
      await db.end();
      await removeTestStorage(directory);
      if (previousStorage === undefined) delete process.env.STORAGE_BASE_DIR;
      else process.env.STORAGE_BASE_DIR = previousStorage;
      if (previousBackend === undefined) delete process.env.STORAGE_BACKEND;
      else process.env.STORAGE_BACKEND = previousBackend;
    }
  },
);
