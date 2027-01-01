import assert from "node:assert/strict";
import { createHash, randomUUID } from "node:crypto";
import {
  mkdir,
  mkdtemp,
  readdir,
  readFile,
  rm,
  writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { Readable } from "node:stream";
import { it } from "node:test";
import {
  ChecksumType,
  GetObjectCommand,
  HeadObjectCommand,
  PutObjectCommand,
  type GetObjectCommandOutput,
  type HeadObjectCommandOutput,
  type PutObjectCommandOutput,
} from "@aws-sdk/client-s3";
import type { Job } from "bullmq";
import fp from "fastify-plugin";
import type { Pool } from "pg";
import { buildApp } from "../../app.js";
import {
  getStorageConfig,
  UPLOAD_FINALIZATION_ALLOWANCE_MS,
} from "../../config/storage.js";
import { browserMediaRoutes } from "../../modules/browser/browser-media.route.js";
import {
  browserOrigin,
  browserToken,
  testClerkService,
} from "../../modules/browser/browser-test-fixtures.js";
import type { FFmpegService } from "../../modules/media/ffmpeg.service.js";
import type { FFprobeService } from "../../modules/media/ffprobe.service.js";
import { mediaRoutes } from "../../modules/media/media.route.js";
import { MediaService } from "../../modules/media/media.service.js";
import type { TranscodingService } from "../../modules/media/transcoding.service.js";
import { recoverClaimedUpload } from "../../modules/media/upload-publication.js";
import authenticatePlugin from "../../plugins/authenticate.js";
import { processJob } from "../../workers/processor.js";
import type { LumenJobPayload, LumenJobResult } from "../../workers/queue.js";
import { hashSha256 } from "../crypto.js";
import { sha256HexToBase64 } from "./s3-original-storage.js";
import {
  browserMediaRouteStorageOptions,
  createStorageRuntime,
  mediaRouteStorageOptions,
  STORAGE_DEFAULT_DESTINATION_ID_ENV,
  STORAGE_DESTINATIONS_ENV,
  STORAGE_LEGACY_DESTINATION_ID_ENV,
  UnconfiguredStorageDestinationError,
  workerStorageOptions,
  type SharedS3Client,
} from "./storage-runtime.js";

const validMp4 = Buffer.concat([
  Buffer.from("000000106674797069736f6d00000000", "hex"),
  Buffer.from("destination-mp4"),
]);
const thumbJpeg = Buffer.from([0xff, 0xd8, 0xff, 0xe0, 0x00, 0x02, 0xff, 0xd9]);
const renditionMp4 = Buffer.concat([
  Buffer.from("000000106674797069736f6d00000000", "hex"),
  Buffer.from("rendition-mp4"),
]);

function createMemoryS3Client(bucketName: string) {
  const objects = new Map<
    string,
    { body: Buffer; contentType: string; sha256Base64: string; etag: string }
  >();
  const ops: Array<{ method: string; key: string; bucket: string }> = [];

  const client: SharedS3Client = {
    async send(
      command: PutObjectCommand | HeadObjectCommand | GetObjectCommand,
    ): Promise<any> {
      const key = command.input.Key!;
      const bucket = command.input.Bucket!;
      ops.push({ method: command.constructor.name, key, bucket });

      if (command instanceof PutObjectCommand) {
        assert.equal(bucket, bucketName);
        if (command.input.IfNoneMatch === "*" && objects.has(key)) {
          const err = new Error("PreconditionFailed") as Error & {
            $metadata?: { httpStatusCode?: number };
          };
          err.name = "PreconditionFailed";
          err.$metadata = { httpStatusCode: 412 };
          throw err;
        }
        const chunks: Buffer[] = [];
        for await (const chunk of command.input.Body as AsyncIterable<Buffer>) {
          chunks.push(Buffer.from(chunk));
        }
        const body = Buffer.concat(chunks);
        const sha256Base64 = sha256HexToBase64(
          createHash("sha256").update(body).digest("hex"),
        );
        const etag = `"${bucketName}-${objects.size + 1}"`;
        objects.set(key, {
          body,
          contentType: command.input.ContentType ?? "application/octet-stream",
          sha256Base64,
          etag,
        });
        return {
          $metadata: { httpStatusCode: 200 },
          ChecksumType: ChecksumType.FULL_OBJECT,
          ChecksumSHA256: sha256Base64,
          ETag: etag,
        } satisfies PutObjectCommandOutput;
      }

      const entry = objects.get(key);
      if (!entry) {
        const err = new Error("NotFound") as Error & {
          $metadata?: { httpStatusCode?: number };
        };
        err.name = "NotFound";
        err.$metadata = { httpStatusCode: 404 };
        throw err;
      }

      if (command instanceof HeadObjectCommand) {
        return {
          $metadata: { httpStatusCode: 200 },
          ContentLength: entry.body.length,
          ContentType: entry.contentType,
          ETag: entry.etag,
          ChecksumType: ChecksumType.FULL_OBJECT,
          ChecksumSHA256: entry.sha256Base64,
        } satisfies HeadObjectCommandOutput;
      }

      const range = command.input.Range;
      if (range) {
        const m = /^bytes=(\d+)-(\d+)$/.exec(range);
        assert.ok(m);
        const start = Number(m[1]);
        const end = Number(m[2]);
        const slice = entry.body.subarray(start, end + 1);
        return {
          $metadata: { httpStatusCode: 206 },
          ContentLength: slice.length,
          ContentRange: `bytes ${start}-${end}/${entry.body.length}`,
          ContentType: entry.contentType,
          ETag: entry.etag,
          Body: Readable.from([slice]),
        } as unknown as GetObjectCommandOutput;
      }

      return {
        $metadata: { httpStatusCode: 200 },
        ContentLength: entry.body.length,
        ContentType: entry.contentType,
        ETag: entry.etag,
        Body: Readable.from([entry.body]),
      } as unknown as GetObjectCommandOutput;
    },
    destroy() {},
  };

  return { client, objects, ops };
}

interface StoredAsset {
  id: string;
  project_id: string;
  original_filename: string;
  mime_type: string;
  file_size_bytes: string;
  uploaded_bytes: string;
  upload_token_hash: string | null;
  upload_token_expires_at: Date | null;
  upload_claim_id: string | null;
  upload_claim_deadline_at: Date | null;
  upload_expected_sha256: string | null;
  storage_key: string;
  storage_destination_id: string | null;
  status: string;
  duration_seconds: string | null;
  audio_codec: string | null;
  transcoding_config: unknown;
  metadata: Record<string, unknown>;
  created_at: Date;
  updated_at: Date;
}

interface StoredOutput {
  id: string;
  media_asset_id: string;
  processing_job_id: string;
  output_type: string;
  logical_key: string;
  version: number;
  is_current: boolean;
  storage_key: string;
  storage_destination_id: string | null;
  mime_type: string;
  file_size_bytes: string;
  width: number | null;
  height: number | null;
  metadata: unknown;
  created_at: Date;
}

function createInMemoryDatabase(options: {
  projects: Map<
    string,
    {
      id: string;
      account_id: string;
      name: string;
      status: string;
      default_storage_destination_id: string | null;
      apiKey: string;
    }
  >;
}) {
  const assets = new Map<string, StoredAsset>();
  const outputs: StoredOutput[] = [];
  const jobs = new Map<
    string,
    {
      id: string;
      project_id: string;
      media_asset_id: string;
      operation: string;
      parameters: Record<string, unknown>;
      status: string;
      lease_token: string | null;
      current_attempt_number: number;
    }
  >();

  const query = async (
    sqlOrConfig: string | { text: string; values: unknown[] },
    values: unknown[] = [],
  ): Promise<any> => {
    if (typeof sqlOrConfig !== "string") {
      return { rowCount: 1, rows: [{ id: sqlOrConfig.values[0] }] };
    }
    const sql = sqlOrConfig;
    if (sql === "BEGIN" || sql === "COMMIT" || sql === "ROLLBACK" || sql.startsWith("SET LOCAL")) {
      return { rowCount: 0, rows: [] };
    }
    if (sql.includes("account_identities")) {
      return { rows: [{ account_id: "account-1" }] };
    }
    if (sql.includes("SELECT default_storage_destination_id FROM projects")) {
      const p = options.projects.get(String(values[0]));
      return {
        rows: p ? [{ default_storage_destination_id: p.default_storage_destination_id }] : [],
      };
    }
    if (sql.includes("FROM projects") && sql.includes("account_id = $1")) {
      const projectId = values[1] ? String(values[1]) : undefined;
      const matched = [...options.projects.values()].filter(
        (p) => p.account_id === values[0] && (!projectId || p.id === projectId),
      );
      return { rows: matched.map((p) => ({ id: p.id, name: p.name })) };
    }
    if (sql.includes("FROM api_keys")) {
      const project = [...options.projects.values()].find(
        (p) => hashSha256(p.apiKey) === values[0],
      );
      return {
        rows: project
          ? [
              {
                project_id: project.id,
                account_id: project.account_id,
                project_name: project.name,
                project_status: project.status,
                api_key_id: "key-1",
              },
            ]
          : [],
      };
    }
    if (sql.includes("UPDATE api_keys")) return { rowCount: 1, rows: [] };

    if (sql.includes("INSERT INTO media_assets")) {
      const now = new Date();
      const row: StoredAsset = {
        id: String(values[0]),
        project_id: String(values[1]),
        original_filename: String(values[2]),
        mime_type: String(values[3]),
        file_size_bytes: String(values[4]),
        uploaded_bytes: "0",
        upload_token_hash: String(values[5]),
        upload_token_expires_at: new Date(Date.now() + Number(values[6]) * 1000),
        upload_claim_id: null,
        upload_claim_deadline_at: null,
        upload_expected_sha256: null,
        storage_key: String(values[7]),
        storage_destination_id: (values[9] as string | null) ?? null,
        status: "uploading",
        duration_seconds: null,
        audio_codec: null,
        transcoding_config: values[8] ? JSON.parse(String(values[8])) : null,
        metadata: {},
        created_at: now,
        updated_at: now,
      };
      assets.set(row.id, row);
      return { rowCount: 1, rows: [row] };
    }

    if (sql.includes("upload_token_expires_at <= clock_timestamp()")) {
      const row = assets.get(String(values[0]));
      return {
        rowCount: row ? 1 : 0,
        rows: row
          ? [
              {
                ...row,
                token_expired: false,
                consumed_token_hash: row.metadata.consumed_token_hash ?? null,
              },
            ]
          : [],
      };
    }

    if (sql === "BEGIN" || sql.startsWith("SET LOCAL ") || sql === "COMMIT" || sql === "ROLLBACK") {
      return { rowCount: 0, rows: [], command: sql.split(" ")[0] };
    }

    if (sql.includes("FROM projects WHERE id = $1 FOR UPDATE")) {
      return { rowCount: 1, rows: [{ id: values[0] }] };
    }

    if (sql.includes("FROM processing_capacity_reservations")) {
      return { rowCount: 1, rows: [{ active_count: 0 }] };
    }

    if (sql.includes("INSERT INTO processing_capacity_reservations")) {
      return { rowCount: 1, rows: [] };
    }

    if (sql.includes("UPDATE processing_capacity_reservations")) {
      return { rowCount: 0, rows: [] };
    }

    if (sql.includes("SELECT project_id FROM media_assets WHERE id = $1")) {
      const row = assets.get(String(values[0]));
      return { rowCount: row ? 1 : 0, rows: row ? [{ project_id: row.project_id }] : [] };
    }

    if (sql.includes("jsonb_set") && sql.includes("upload_claim_id = $3")) {
      const row = assets.get(String(values[0]));
      if (
        !row ||
        row.status !== "uploading" ||
        row.upload_token_hash !== values[1] ||
        row.upload_claim_id !== null
      ) {
        return { rowCount: 0, rows: [] };
      }
      if (values.length >= 7 && row.storage_destination_id !== (values[6] ?? null)) {
        return { rowCount: 0, rows: [] };
      }
      row.upload_token_hash = null;
      row.upload_token_expires_at = null;
      row.upload_claim_id = String(values[2]);
      row.upload_claim_deadline_at = new Date(Date.now() + Number(values[3]));
      row.storage_key = `media/${row.project_id}/${row.id}/uploads/${row.upload_claim_id}/original.mp4`;
      row.storage_destination_id =
        row.storage_destination_id ?? ((values[4] as string | null) ?? null);
      row.metadata.consumed_token_hash = String(values[1]);
      return { rowCount: 1, rows: [row] };
    }

    if (sql.includes("SET upload_expected_sha256")) {
      const row = assets.get(String(values[0]));
      if (
        !row ||
        row.project_id !== values[1] ||
        row.status !== "uploading" ||
        row.upload_claim_id !== values[2] ||
        row.storage_key !== values[3] ||
        Number(row.file_size_bytes) !== Number(values[4]) ||
        row.storage_destination_id !== (values[6] ?? null) ||
        row.upload_expected_sha256 !== null
      ) {
        return { rowCount: 0, rows: [] };
      }
      row.upload_expected_sha256 = String(values[5]);
      return { rowCount: 1, rows: [row] };
    }

    if (sql.includes("upload_expected_sha256") && sql.includes("claim_active")) {
      const row = assets.get(String(values[0]));
      if (!row || row.project_id !== values[1]) return { rows: [] };
      return {
        rows: [
          {
            ...row,
            claim_active:
              row.upload_claim_deadline_at !== null &&
              row.upload_claim_deadline_at.getTime() > Date.now(),
          },
        ],
      };
    }

    if (sql.includes("SET status = 'ready'")) {
      const row = assets.get(String(values[0]));
      if (
        !row ||
        row.project_id !== values[1] ||
        row.status !== "uploading" ||
        row.upload_claim_id !== values[2] ||
        row.storage_key !== values[3] ||
        Number(row.file_size_bytes) !== Number(values[4]) ||
        row.upload_expected_sha256 !== values[5] ||
        row.storage_destination_id !== (values[6] ?? null)
      ) {
        return { rowCount: 0, rows: [] };
      }
      row.status = "ready";
      row.uploaded_bytes = String(values[4]);
      return { rowCount: 1, rows: [row] };
    }

    if (sql.includes("SELECT 1 FROM media_assets")) {
      const row = assets.get(String(values[0]));
      return {
        rowCount:
          row &&
          row.status === "ready" &&
          row.storage_destination_id === (values[6] ?? null)
            ? 1
            : 0,
        rows: [],
      };
    }

    if (sql.includes("SET status = 'failed'") && sql.includes("media_assets")) {
      const row = assets.get(String(values[0]));
      if (!row || row.status !== "uploading") return { rowCount: 0, rows: [] };
      row.status = "failed";
      return { rowCount: 1, rows: [] };
    }

    if (sql.includes("INSERT INTO processing_jobs")) {
      const job = {
        id: String(values[0]),
        project_id: String(values[1]),
        media_asset_id: String(values[2]),
        operation: sql.includes("'transcode'") ? "transcode" : String(values[3]),
        parameters: JSON.parse(String(sql.includes("'transcode'") ? values[3] : values[4])),
        status: "queued",
        lease_token: null,
        current_attempt_number: 0,
      };
      jobs.set(job.id, job);
      return { rowCount: 1, rows: [] };
    }

    if (sql.includes("INSERT INTO outbox_events")) return { rowCount: 1, rows: [] };

    if (sql.includes("UPDATE processing_jobs") && sql.includes("RETURNING id, project_id")) {
      const job = jobs.get(String(values[0]));
      if (!job || job.project_id !== values[4] || job.status !== "queued") {
        return { rowCount: 0, rows: [] };
      }
      job.status = "processing";
      job.lease_token = String(values[2]);
      job.current_attempt_number += 1;
      return { rowCount: 1, rows: [job] };
    }

    if (sql.includes("INSERT INTO job_attempts")) return { rowCount: 1, rows: [] };

    if (sql.includes("SELECT id FROM media_assets WHERE id = $1 FOR UPDATE")) {
      return { rowCount: 1, rows: [{ id: values[0] }] };
    }

    if (sql.includes("SELECT id FROM processing_jobs") && sql.includes("lease_token = $2")) {
      const job = jobs.get(String(values[0]));
      return {
        rowCount: job && job.lease_token === values[1] ? 1 : 0,
        rows: job ? [{ id: job.id }] : [],
      };
    }

    if (sql.includes("SELECT parameters->>'profile'")) {
      return { rows: [] };
    }

    if (sql.includes("UPDATE media_assets") && sql.includes("duration_seconds = $2")) {
      const row = assets.get(String(values[0]));
      if (row) {
        row.duration_seconds = String(values[1]);
        row.audio_codec = (values[5] as string | null) ?? null;
        row.metadata = { ...row.metadata, ...JSON.parse(String(values[8])) };
      }
      return { rowCount: 1, rows: [] };
    }

    if (sql.includes("MAX(version)")) return { rows: [{ next_version: "1" }] };

    if (sql.includes("UPDATE media_outputs") && sql.includes("is_current = false")) {
      return { rowCount: 0, rows: [] };
    }

    if (sql.includes("INSERT INTO media_outputs")) {
      const isThumb = sql.includes("'thumbnail'");
      outputs.push({
        id: String(values[0]),
        media_asset_id: String(values[1]),
        processing_job_id: String(values[2]),
        output_type: isThumb ? "thumbnail" : "rendition",
        logical_key: String(values[3]),
        version: Number(values[4]),
        is_current: true,
        storage_key: String(values[5]),
        mime_type: isThumb ? String(values[6]) : "video/mp4",
        file_size_bytes: String(isThumb ? values[7] : values[6]),
        width: Number(isThumb ? values[8] : values[7]),
        height: Number(isThumb ? values[9] : values[8]),
        metadata: JSON.parse(String(isThumb ? values[10] : values[9])),
        storage_destination_id: (isThumb ? values[11] : values[10]) as string | null,
        created_at: new Date(),
      });
      return { rowCount: 1, rows: [] };
    }

    if (sql.includes("UPDATE media_assets") && sql.includes("thumbnail_output_id")) {
      return { rowCount: 1, rows: [] };
    }

    if (sql.includes("UPDATE processing_jobs") && sql.includes("SET status = 'completed'")) {
      const job = jobs.get(String(values[0]));
      if (job && job.lease_token === values[1]) {
        job.status = "completed";
        job.lease_token = null;
        return { rowCount: 1, rows: [{ id: job.id }] };
      }
      return { rowCount: 0, rows: [] };
    }

    if (sql.includes("UPDATE processing_jobs") && sql.includes("SET status = 'queued'")) {
      const job = jobs.get(String(values[0]));
      if (job && job.lease_token === values[1]) {
        job.status = "queued";
        job.lease_token = null;
        return { rowCount: 1, rows: [] };
      }
      return { rowCount: 0, rows: [] };
    }

    if (sql.includes("UPDATE job_attempts")) return { rowCount: 1, rows: [] };

    if (sql.includes("JOIN media_assets ma ON ma.id = mo.media_asset_id")) {
      const row = assets.get(String(values[0]));
      const out = outputs.find(
        (o) =>
          o.media_asset_id === values[0] &&
          row?.project_id === values[1] &&
          o.output_type === "thumbnail" &&
          o.is_current,
      );
      return { rows: out ? [out] : [] };
    }

    if (sql.includes("SELECT id FROM media_assets WHERE id = $1 AND project_id = $2")) {
      const row = assets.get(String(values[0]));
      return { rows: row && row.project_id === values[1] ? [{ id: row.id }] : [] };
    }

    if (sql.includes("LEFT JOIN media_outputs mo")) {
      const job = [...jobs.values()].find(
        (j) =>
          j.media_asset_id === values[0] &&
          j.project_id === values[3] &&
          j.operation === "transcode" &&
          j.parameters.profile === values[2],
      );
      const out = outputs.find(
        (o) =>
          o.media_asset_id === values[0] &&
          o.logical_key === values[1] &&
          o.output_type === "rendition" &&
          o.is_current,
      );
      return {
        rows: job
          ? [
              {
                job_status: job.status,
                storage_key: out?.storage_key ?? null,
                storage_destination_id: out?.storage_destination_id ?? null,
                mime_type: out?.mime_type ?? null,
                file_size_bytes: out?.file_size_bytes ?? null,
                width: out?.width ?? null,
                height: out?.height ?? null,
                version: out?.version ?? null,
              },
            ]
          : [],
      };
    }

    if (sql.includes("FROM media_assets") && sql.includes("storage_key")) {
      const row = assets.get(String(values[0]));
      return { rows: row && row.project_id === values[1] ? [row] : [] };
    }

    if (sql.includes("AS output_jobs")) {
      const row = assets.get(String(values[0]));
      return {
        rows:
          row && row.project_id === values[1]
            ? [{ ...row, output_jobs: [], current_output_keys: [] }]
            : [],
      };
    }

    if (sql.includes("FROM media_outputs") || sql.includes("FROM processing_jobs")) {
      return { rows: [] };
    }

    throw new Error(`Unexpected SQL in storage-destination test: ${sql}`);
  };

  const db = {
    query,
    connect: async () => ({ query, release() {} }),
  } as unknown as Pool;

  return { db, assets, outputs, jobs };
}

it("routes uploads, all worker operations, and API/browser delivery by pinned destination even after project default changes", async (t) => {
  const scratchDir = await mkdtemp(join(tmpdir(), "lumen-dest-scratch-"));
  const localDestDir = await mkdtemp(join(tmpdir(), "lumen-dest-local-"));
  const prevStorage = process.env.STORAGE_BASE_DIR;
  const prevCors = process.env.CORS_ALLOWED_ORIGINS;
  process.env.STORAGE_BASE_DIR = scratchDir;
  process.env.CORS_ALLOWED_ORIGINS = browserOrigin;

  const s3Primary = createMemoryS3Client("lumen-managed-primary");
  const s3Secondary = createMemoryS3Client("lumen-customer-secondary");
  const runtime = createStorageRuntime({
    env: {
      [STORAGE_DEFAULT_DESTINATION_ID_ENV]: "s3-managed",
      [STORAGE_DESTINATIONS_ENV]: JSON.stringify({
        "s3-managed": {
          backend: "s3",
          bucket: "lumen-managed-primary",
          region: "us-east-1",
          expectedBucketOwner: "123456789012",
          requestTimeoutMs: 10_000,
          uploadTimeoutMs: 45_000,
        },
        "s3-secondary": {
          backend: "s3",
          bucket: "lumen-customer-secondary",
          region: "us-west-2",
          expectedBucketOwner: "123456789012",
          requestTimeoutMs: 15_000,
          uploadTimeoutMs: 90_000,
        },
        "local-archive": {
          backend: "local",
          baseDir: localDestDir,
        },
      }),
    },
    createClient: (cfg) =>
      cfg.bucket === "lumen-managed-primary"
        ? s3Primary.client
        : s3Secondary.client,
  });

  const projectDefaultId = randomUUID();
  const projectOverrideId = randomUUID();
  const projects = new Map([
    [
      projectDefaultId,
      {
        id: projectDefaultId,
        account_id: "account-1",
        name: "Managed Default Project",
        status: "active",
        default_storage_destination_id: null as string | null,
        apiKey: "key-managed",
      },
    ],
    [
      projectOverrideId,
      {
        id: projectOverrideId,
        account_id: "account-1",
        name: "Secondary Override Project",
        status: "active",
        default_storage_destination_id: "s3-secondary" as string | null,
        apiKey: "key-secondary",
      },
    ],
  ]);

  const { db, assets, outputs, jobs } = createInMemoryDatabase({ projects });
  const app = buildApp({
    skipDatabase: true,
    clerkService: testClerkService(),
    logger: false,
  });
  app.register(
    fp(
      async (instance) => {
        instance.decorate("db", db);
      },
      { name: "database" },
    ),
  );
  app.register(authenticatePlugin);
  app.register(mediaRoutes, mediaRouteStorageOptions(runtime));
  app.register(browserMediaRoutes, browserMediaRouteStorageOptions(runtime));
  await app.ready();

  t.after(async () => {
    await app.close();
    runtime.close();
    if (prevStorage === undefined) delete process.env.STORAGE_BASE_DIR;
    else process.env.STORAGE_BASE_DIR = prevStorage;
    if (prevCors === undefined) delete process.env.CORS_ALLOWED_ORIGINS;
    else process.env.CORS_ALLOWED_ORIGINS = prevCors;
    await rm(scratchDir, { recursive: true, force: true });
    await rm(localDestDir, { recursive: true, force: true });
  });

  // 1. Project with NULL override gets deployment default ("s3-managed") via API & browser routes.
  const regApi = await app.inject({
    method: "POST",
    url: "/v1/media",
    headers: { authorization: "Bearer key-managed" },
    payload: {
      original_filename: "managed.mp4",
      mime_type: "video/mp4",
      file_size_bytes: validMp4.length,
    },
  });
  assert.equal(regApi.statusCode, 201);
  const managedAssetId = regApi.json().id as string;
  assert.equal(assets.get(managedAssetId)?.storage_destination_id, "s3-managed");

  // 2. Project with override ("s3-secondary") gets "s3-secondary" via browser route.
  const regBrowser = await app.inject({
    method: "POST",
    url: `/v1/browser/media?project=${projectOverrideId}`,
    headers: { authorization: `Bearer ${await browserToken()}` },
    payload: {
      original_filename: "override.mp4",
      mime_type: "video/mp4",
      file_size_bytes: validMp4.length,
    },
  });
  assert.equal(regBrowser.statusCode, 201);
  const secondaryAssetId = regBrowser.json().id as string;
  assert.equal(
    assets.get(secondaryAssetId)?.storage_destination_id,
    "s3-secondary",
  );

  // 3. Upload secondary asset -> verify destination PUT+HEAD deadline budget (90s + 15s + 30s) & routing to secondary bucket only.
  const uploadSecondary = await app.inject({
    method: "PUT",
    url: regBrowser.json().upload_url,
    headers: {
      authorization: `Bearer ${regBrowser.json().upload_token}`,
      "content-type": "video/mp4",
      "content-length": String(validMp4.length),
    },
    payload: validMp4,
  });
  assert.equal(uploadSecondary.statusCode, 200);
  const secondaryRow = assets.get(secondaryAssetId)!;
  assert.equal(secondaryRow.storage_destination_id, "s3-secondary");
  const expectedSecondaryBudgetMs =
    getStorageConfig().maxUploadDurationMs +
    90_000 +
    15_000 +
    UPLOAD_FINALIZATION_ALLOWANCE_MS;
  const deadlineDeltaMs =
    secondaryRow.upload_claim_deadline_at!.getTime() - Date.now();
  assert.ok(
    deadlineDeltaMs > expectedSecondaryBudgetMs - 10_000 &&
      deadlineDeltaMs <= expectedSecondaryBudgetMs + 5_000,
  );
  assert.equal(s3Secondary.objects.has(secondaryRow.storage_key), true);
  assert.equal(s3Primary.objects.has(secondaryRow.storage_key), false);
  // Local scratch .tmp is clean after S3 upload.
  assert.deepEqual(await readdir(join(scratchDir, ".tmp")), []);

  // 4. Upload managed asset -> change project default AFTER upload; existing asset stays pinned to "s3-managed".
  const uploadManaged = await app.inject({
    method: "PUT",
    url: regApi.json().upload_url,
    headers: {
      authorization: `Bearer ${regApi.json().upload_token}`,
      "content-type": "video/mp4",
      "content-length": String(validMp4.length),
    },
    payload: validMp4,
  });
  assert.equal(uploadManaged.statusCode, 200);
  const managedRow = assets.get(managedAssetId)!;
  assert.equal(s3Primary.objects.has(managedRow.storage_key), true);

  // Switch project defaults AFTER assets are stored.
  projects.get(projectDefaultId)!.default_storage_destination_id = "local-archive";
  projects.get(projectOverrideId)!.default_storage_destination_id = "s3-managed";

  // 5. Run all 3 worker operations for secondaryAssetId (pinned to s3-secondary) using workerStorageOptions.
  const workerOpts = workerStorageOptions(runtime);
  assert.deepEqual(workerOpts, { storageRuntime: runtime, concurrency: 1 });
  const secondaryDest = runtime.resolveDestination("s3-secondary");
  assert.equal(secondaryDest.backend, "s3");
  if (secondaryDest.backend === "s3") {
    assert.equal(secondaryDest.remoteIoTimeoutMs, 15_000);
    assert.equal(secondaryDest.publicationTimeoutMs, 105_000);
  }

  const ffprobe = {
    async probe(filePath: string) {
      assert.deepEqual(await readFile(filePath), validMp4);
      return {
        containerFormat: "mov,mp4",
        durationSeconds: 4,
        bitrate: 500_000,
        video: { width: 1280, height: 720, codec: "h264", frameRate: 30 },
        audio: { codec: "aac" },
      };
    },
  } as unknown as FFprobeService;

  const ffmpeg = {
    async extractThumbnail(input: string, output: string) {
      assert.deepEqual(await readFile(input), validMp4);
      await writeFile(output, thumbJpeg);
      return {
        outputFilePath: output,
        width: 320,
        height: 180,
        fileSizeBytes: thumbJpeg.length,
        mimeType: "image/jpeg",
        timestamp: 0.4,
      };
    },
  } as unknown as FFmpegService;

  const transcoding = {
    async transcodeVideo({
      inputFilePath,
      outputFilePath,
    }: {
      inputFilePath: string;
      outputFilePath: string;
    }) {
      assert.deepEqual(await readFile(inputFilePath), validMp4);
      await writeFile(outputFilePath, renditionMp4);
      return {
        outputFilePath,
        width: 640,
        height: 360,
        fileSizeBytes: renditionMp4.length,
        mimeType: "video/mp4",
        durationSeconds: 4,
        bitrate: 800_000,
        videoCodec: "h264",
        audioCodec: "aac",
      };
    },
  } as unknown as TranscodingService;

  const secondaryJobs = [...jobs.values()].filter(
    (j) => j.media_asset_id === secondaryAssetId,
  );
  assert.equal(secondaryJobs.length, 2);

  for (const j of secondaryJobs) {
    const res = await processJob(
      {
        id: j.id,
        name: j.operation,
        data: {
          jobId: j.id,
          projectId: j.project_id,
          mediaAssetId: j.media_asset_id,
          operation: j.operation,
          parameters: j.parameters,
        },
      } as unknown as Job<LumenJobPayload, LumenJobResult>,
      db,
      { ...workerOpts, ffprobeService: ffprobe, ffmpegService: ffmpeg },
    );
    assert.equal("status" in res && res.status, "completed");
  }

  const transcodeJob = [...jobs.values()].find(
    (j) =>
      j.media_asset_id === secondaryAssetId &&
      j.operation === "transcode" &&
      j.parameters.profile === "360p",
  );
  assert.ok(transcodeJob);

  const transcodeRes = await processJob(
    {
      id: transcodeJob.id,
      name: "transcode",
      data: {
        jobId: transcodeJob.id,
        projectId: transcodeJob.project_id,
        mediaAssetId: transcodeJob.media_asset_id,
        operation: "transcode",
        parameters: transcodeJob.parameters,
      },
    } as unknown as Job<LumenJobPayload, LumenJobResult>,
    db,
    {
      ...workerOpts,
      ffprobeService: ffprobe,
      transcodingService: transcoding,
    },
  );
  assert.equal("status" in transcodeRes && transcodeRes.status, "completed");
  assert.deepEqual(await readdir(join(scratchDir, ".tmp")), []);

  // Verify outputs were written ONLY to s3-secondary and recorded storage_destination_id = "s3-secondary".
  const secondaryOutputs = outputs.filter(
    (o) => o.media_asset_id === secondaryAssetId,
  );
  assert.equal(secondaryOutputs.length, 2);
  for (const out of secondaryOutputs) {
    assert.equal(out.storage_destination_id, "s3-secondary");
    assert.equal(s3Secondary.objects.has(out.storage_key), true);
    assert.equal(s3Primary.objects.has(out.storage_key), false);
  }

  // 6. Verify both API and browser HTTP readers deliver from pinned "s3-secondary" (full, HEAD, Range/206).
  const bToken = await browserToken();
  for (const [url, headers] of [
    [`/v1/media/${secondaryAssetId}/thumbnail`, { authorization: "Bearer key-secondary" }],
    [
      `/v1/browser/media/${secondaryAssetId}/thumbnail?project=${projectOverrideId}`,
      { authorization: `Bearer ${bToken}` },
    ],
  ] as const) {
    const res = await app.inject({ url, headers });
    assert.equal(res.statusCode, 200);
    assert.deepEqual(res.rawPayload, thumbJpeg);
  }

  for (const [url, headers] of [
    [
      `/v1/media/${secondaryAssetId}/renditions/360p`,
      { authorization: "Bearer key-secondary", range: "bytes=0-7" },
    ],
    [
      `/v1/browser/media/${secondaryAssetId}/renditions/360p?project=${projectOverrideId}`,
      { authorization: `Bearer ${bToken}`, range: "bytes=0-7" },
    ],
  ] as const) {
    const res = await app.inject({ url, headers });
    assert.equal(res.statusCode, 206);
    assert.deepEqual(res.rawPayload, renditionMp4.subarray(0, 8));
  }

  // No primary-bucket probes occurred when reading secondary asset/outputs.
  assert.equal(
    s3Primary.ops.some((op) => op.key.includes(secondaryAssetId)),
    false,
  );

  // 7. New registration on projectDefaultId now uses its updated override ("local-archive") and writes to localDestDir.
  const regLocal = await app.inject({
    method: "POST",
    url: "/v1/media",
    headers: { authorization: "Bearer key-managed" },
    payload: {
      original_filename: "local.mp4",
      mime_type: "video/mp4",
      file_size_bytes: validMp4.length,
    },
  });
  assert.equal(regLocal.statusCode, 201);
  const localAssetId = regLocal.json().id as string;
  assert.equal(assets.get(localAssetId)?.storage_destination_id, "local-archive");

  const uploadLocal = await app.inject({
    method: "PUT",
    url: regLocal.json().upload_url,
    headers: {
      authorization: `Bearer ${regLocal.json().upload_token}`,
      "content-type": "video/mp4",
      "content-length": String(validMp4.length),
    },
    payload: validMp4,
  });
  assert.equal(uploadLocal.statusCode, 200);
  const localRow = assets.get(localAssetId)!;
  assert.deepEqual(
    await readFile(join(localDestDir, localRow.storage_key)),
    validMp4,
  );
  // Local asset did not touch scratchDir durable root or either S3 bucket.
  assert.equal(s3Primary.objects.has(localRow.storage_key), false);
  assert.equal(s3Secondary.objects.has(localRow.storage_key), false);
});

it("fails closed before consuming upload token for unconfigured destination or unresolved legacy row", async (t) => {
  const scratchDir = await mkdtemp(join(tmpdir(), "lumen-dest-failclosed-"));
  const prevStorage = process.env.STORAGE_BASE_DIR;
  process.env.STORAGE_BASE_DIR = scratchDir;

  const s3Client = createMemoryS3Client("lumen-managed-primary");
  const runtime = createStorageRuntime({
    env: {
      [STORAGE_DEFAULT_DESTINATION_ID_ENV]: "s3-managed",
      [STORAGE_DESTINATIONS_ENV]: JSON.stringify({
        "s3-managed": {
          backend: "s3",
          bucket: "lumen-managed-primary",
          region: "us-east-1",
          expectedBucketOwner: "123456789012",
        },
      }),
    },
    createClient: () => s3Client.client,
  });

  const projectId = randomUUID();
  const projects = new Map([
    [
      projectId,
      {
        id: projectId,
        account_id: "account-1",
        name: "Project",
        status: "active",
        default_storage_destination_id: "missing-dest" as string | null,
        apiKey: "key-1",
      },
    ],
  ]);
  const { db, assets, outputs, jobs } = createInMemoryDatabase({ projects });

  const app = buildApp({
    skipDatabase: true,
    clerkService: testClerkService(),
    logger: false,
  });
  app.register(fp(async (instance) => { instance.decorate("db", db); }, { name: "database" }));
  app.register(authenticatePlugin);
  app.register(mediaRoutes, mediaRouteStorageOptions(runtime));
  app.register(browserMediaRoutes, browserMediaRouteStorageOptions(runtime));
  await app.ready();

  t.after(async () => {
    await app.close();
    runtime.close();
    if (prevStorage === undefined) delete process.env.STORAGE_BASE_DIR;
    else process.env.STORAGE_BASE_DIR = prevStorage;
    await rm(scratchDir, { recursive: true, force: true });
  });

  // 1. Registration fails closed if project override points to unconfigured destination.
  const badReg = await app.inject({
    method: "POST",
    url: "/v1/media",
    headers: { authorization: "Bearer key-1" },
    payload: {
      original_filename: "a.mp4",
      mime_type: "video/mp4",
      file_size_bytes: validMp4.length,
    },
  });
  assert.equal(badReg.statusCode, 500);
  assert.equal(assets.size, 0);

  // 2. Unresolved legacy NULL asset fails closed on upload WITHOUT consuming upload token.
  const legacyAssetId = randomUUID();
  const legacyToken = "legacy-upload-token";
  const legacyKey = `media/${projectId}/${legacyAssetId}/original.mp4`;
  assets.set(legacyAssetId, {
    id: legacyAssetId,
    project_id: projectId,
    original_filename: "legacy.mp4",
    mime_type: "video/mp4",
    file_size_bytes: String(validMp4.length),
    uploaded_bytes: "0",
    upload_token_hash: hashSha256(legacyToken),
    upload_token_expires_at: new Date(Date.now() + 60_000),
    upload_claim_id: null,
    upload_claim_deadline_at: null,
    upload_expected_sha256: null,
    storage_key: legacyKey,
    storage_destination_id: null,
    status: "uploading",
    duration_seconds: null,
    audio_codec: null,
    transcoding_config: null,
    metadata: {},
    created_at: new Date(),
    updated_at: new Date(),
  });

  const legacyUpload = await app.inject({
    method: "PUT",
    url: `/v1/media/${legacyAssetId}/upload`,
    headers: {
      authorization: `Bearer ${legacyToken}`,
      "content-type": "video/mp4",
      "content-length": String(validMp4.length),
    },
    payload: validMp4,
  });
  assert.equal(legacyUpload.statusCode, 500);
  // Token MUST remain unconsumed and no temp file opened.
  assert.equal(assets.get(legacyAssetId)?.upload_token_hash, hashSha256(legacyToken));
  assert.equal(assets.get(legacyAssetId)?.upload_claim_id, null);
  assert.deepEqual(await readdir(join(scratchDir, ".tmp")), []);

  // 3. Unresolved legacy NULL asset fails closed on all 3 worker operations even if file exists on local disk.
  await mkdir(dirname(join(scratchDir, legacyKey)), { recursive: true });
  await writeFile(join(scratchDir, legacyKey), validMp4);
  for (const op of ["extract_metadata", "generate_thumbnail", "transcode"] as const) {
    const jid = randomUUID();
    jobs.set(jid, {
      id: jid,
      project_id: projectId,
      media_asset_id: legacyAssetId,
      operation: op,
      parameters:
        op === "transcode"
          ? { profile: "360p", targetWidth: 640, targetHeight: 360, bitrateKbps: 800 }
          : {},
      status: "queued",
      lease_token: null,
      current_attempt_number: 0,
    });
    await assert.rejects(
      processJob(
        {
          id: jid,
          name: op,
          data: {
            jobId: jid,
            projectId,
            mediaAssetId: legacyAssetId,
            operation: op,
            parameters: jobs.get(jid)!.parameters,
          },
        } as unknown as Job<LumenJobPayload, LumenJobResult>,
        db,
        workerStorageOptions(runtime),
      ),
      UnconfiguredStorageDestinationError,
    );
  }

  // 4. Unresolved legacy NULL output fails closed on API & browser HTTP delivery (even if present on disk or S3).
  const thumbKey = `media/${projectId}/${legacyAssetId}/thumbnails/thumbnail_default_${randomUUID()}.jpg`;
  const rendKey = `media/${projectId}/${legacyAssetId}/renditions/rendition_360p_${randomUUID()}.mp4`;
  await mkdir(dirname(join(scratchDir, thumbKey)), { recursive: true });
  await writeFile(join(scratchDir, thumbKey), thumbJpeg);
  await mkdir(dirname(join(scratchDir, rendKey)), { recursive: true });
  await writeFile(join(scratchDir, rendKey), renditionMp4);

  const tj = randomUUID();
  jobs.set(tj, {
    id: tj,
    project_id: projectId,
    media_asset_id: legacyAssetId,
    operation: "transcode",
    parameters: { profile: "360p" },
    status: "completed",
    lease_token: null,
    current_attempt_number: 1,
  });
  outputs.push(
    {
      id: randomUUID(),
      media_asset_id: legacyAssetId,
      processing_job_id: tj,
      output_type: "thumbnail",
      logical_key: "thumbnail_default",
      version: 1,
      is_current: true,
      storage_key: thumbKey,
      storage_destination_id: null,
      mime_type: "image/jpeg",
      file_size_bytes: String(thumbJpeg.length),
      width: 320,
      height: 180,
      metadata: {},
      created_at: new Date(),
    },
    {
      id: randomUUID(),
      media_asset_id: legacyAssetId,
      processing_job_id: tj,
      output_type: "rendition",
      logical_key: "rendition_360p",
      version: 1,
      is_current: true,
      storage_key: rendKey,
      storage_destination_id: null,
      mime_type: "video/mp4",
      file_size_bytes: String(renditionMp4.length),
      width: 640,
      height: 360,
      metadata: {},
      created_at: new Date(),
    },
  );

  for (const url of [
    `/v1/media/${legacyAssetId}/thumbnail`,
    `/v1/media/${legacyAssetId}/renditions/360p`,
    `/v1/browser/media/${legacyAssetId}/thumbnail`,
    `/v1/browser/media/${legacyAssetId}/renditions/360p`,
  ]) {
    const res = await app.inject({
      url,
      headers: {
        authorization: url.includes("/browser/")
          ? `Bearer ${await browserToken()}`
          : "Bearer key-1",
      },
    });
    assert.equal(res.statusCode, 500, url);
  }
  // Zero S3 requests were issued for unresolved legacy outputs.
  assert.equal(s3Client.ops.length, 0);
});

it("supports explicit STORAGE_LEGACY_DESTINATION_ID across upload, recovery, worker outputs, and delivery", async (t) => {
  const scratchDir = await mkdtemp(join(tmpdir(), "lumen-legacy-scratch-"));
  const legacyDir = await mkdtemp(join(tmpdir(), "lumen-legacy-local-"));
  const prevStorage = process.env.STORAGE_BASE_DIR;
  process.env.STORAGE_BASE_DIR = scratchDir;

  const s3Client = createMemoryS3Client("lumen-managed-primary");
  const runtime = createStorageRuntime({
    env: {
      [STORAGE_DEFAULT_DESTINATION_ID_ENV]: "s3-managed",
      [STORAGE_LEGACY_DESTINATION_ID_ENV]: "legacy-local",
      [STORAGE_DESTINATIONS_ENV]: JSON.stringify({
        "s3-managed": {
          backend: "s3",
          bucket: "lumen-managed-primary",
          region: "us-east-1",
          expectedBucketOwner: "123456789012",
        },
        "legacy-local": {
          backend: "local",
          baseDir: legacyDir,
        },
      }),
    },
    createClient: () => s3Client.client,
  });

  const projectId = randomUUID();
  const projects = new Map([
    [
      projectId,
      {
        id: projectId,
        account_id: "account-1",
        name: "Legacy Project",
        status: "active",
        default_storage_destination_id: null,
        apiKey: "key-legacy",
      },
    ],
  ]);
  const { db, assets, outputs, jobs } = createInMemoryDatabase({ projects });

  const app = buildApp({
    skipDatabase: true,
    clerkService: testClerkService(),
    logger: false,
  });
  app.register(fp(async (instance) => { instance.decorate("db", db); }, { name: "database" }));
  app.register(authenticatePlugin);
  app.register(mediaRoutes, mediaRouteStorageOptions(runtime));
  app.register(browserMediaRoutes, browserMediaRouteStorageOptions(runtime));
  await app.ready();

  t.after(async () => {
    await app.close();
    runtime.close();
    if (prevStorage === undefined) delete process.env.STORAGE_BASE_DIR;
    else process.env.STORAGE_BASE_DIR = prevStorage;
    await rm(scratchDir, { recursive: true, force: true });
    await rm(legacyDir, { recursive: true, force: true });
  });

  // In-flight legacy upload (storage_destination_id: null) uses legacy-local.
  const legacyAssetId = randomUUID();
  const legacyToken = "legacy-inflight-token";
  assets.set(legacyAssetId, {
    id: legacyAssetId,
    project_id: projectId,
    original_filename: "legacy.mp4",
    mime_type: "video/mp4",
    file_size_bytes: String(validMp4.length),
    uploaded_bytes: "0",
    upload_token_hash: hashSha256(legacyToken),
    upload_token_expires_at: new Date(Date.now() + 60_000),
    upload_claim_id: null,
    upload_claim_deadline_at: null,
    upload_expected_sha256: null,
    storage_key: `media/${projectId}/${legacyAssetId}/original.mp4`,
    storage_destination_id: null,
    status: "uploading",
    duration_seconds: null,
    audio_codec: null,
    transcoding_config: null,
    metadata: {},
    created_at: new Date(),
    updated_at: new Date(),
  });

  const uploaded = await app.inject({
    method: "PUT",
    url: `/v1/media/${legacyAssetId}/upload`,
    headers: {
      authorization: `Bearer ${legacyToken}`,
      "content-type": "video/mp4",
      "content-length": String(validMp4.length),
    },
    payload: validMp4,
  });
  assert.equal(uploaded.statusCode, 200);
  const legacyRow = assets.get(legacyAssetId)!;
  // Unclaimed pre-migration uploads pin the resolved destination at claim time so later config changes cannot retarget the new write.
  assert.equal(legacyRow.storage_destination_id, "legacy-local");
  assert.deepEqual(await readFile(join(legacyDir, legacyRow.storage_key)), validMp4);
  assert.equal(s3Client.ops.length, 0);

  // Worker thumbnail job for legacy asset reads from legacy-local and records storage_destination_id = "legacy-local" on new output.
  const thumbJob = [...jobs.values()].find(
    (j) =>
      j.media_asset_id === legacyAssetId &&
      j.operation === "generate_thumbnail",
  )!;
  const thumbRes = await processJob(
    {
      id: thumbJob.id,
      name: "generate_thumbnail",
      data: {
        jobId: thumbJob.id,
        projectId,
        mediaAssetId: legacyAssetId,
        operation: "generate_thumbnail",
        parameters: thumbJob.parameters,
      },
    } as unknown as Job<LumenJobPayload, LumenJobResult>,
    db,
    {
      ...workerStorageOptions(runtime),
      ffmpegService: {
        async extractThumbnail(input: string, output: string) {
          assert.deepEqual(await readFile(input), validMp4);
          await writeFile(output, thumbJpeg);
          return {
            outputFilePath: output,
            width: 320,
            height: 180,
            fileSizeBytes: thumbJpeg.length,
            mimeType: "image/jpeg",
            timestamp: 0.4,
          };
        },
      } as unknown as FFmpegService,
      ffprobeService: {
        async probe() {
          return { durationSeconds: 4 };
        },
      } as unknown as FFprobeService,
    },
  );
  assert.equal("status" in thumbRes && thumbRes.status, "completed");
  assert.equal(outputs.length, 1);
  assert.equal(outputs[0]!.storage_destination_id, "legacy-local");

  const deliveredThumb = await app.inject({
    url: `/v1/media/${legacyAssetId}/thumbnail`,
    headers: { authorization: "Bearer key-legacy" },
  });
  assert.equal(deliveredThumb.statusCode, 200);
  assert.deepEqual(deliveredThumb.rawPayload, thumbJpeg);

  // Recovery port with StorageRuntime resolves legacy NULL claim via legacy-local.
  const recoverAssetId = randomUUID();
  const recoverClaimId = randomUUID();
  const recoverKey = `media/${projectId}/${recoverAssetId}/uploads/${recoverClaimId}/original.mp4`;
  const recoverSha = createHash("sha256").update(validMp4).digest("hex");
  await mkdir(dirname(join(legacyDir, recoverKey)), { recursive: true });
  await writeFile(join(legacyDir, recoverKey), validMp4);
  assets.set(recoverAssetId, {
    id: recoverAssetId,
    project_id: projectId,
    original_filename: "recover.mp4",
    mime_type: "video/mp4",
    file_size_bytes: String(validMp4.length),
    uploaded_bytes: "0",
    upload_token_hash: null,
    upload_token_expires_at: null,
    upload_claim_id: recoverClaimId,
    upload_claim_deadline_at: new Date(Date.now() + 60_000),
    upload_expected_sha256: recoverSha,
    storage_key: recoverKey,
    storage_destination_id: null,
    status: "uploading",
    duration_seconds: null,
    audio_codec: null,
    transcoding_config: null,
    metadata: {},
    created_at: new Date(),
    updated_at: new Date(),
  });
  const recovered = await recoverClaimedUpload(
    new MediaService(db, runtime),
    runtime,
    { projectId, assetId: recoverAssetId, claimId: recoverClaimId },
  );
  assert.equal(recovered.outcome, "recovered");
});

it("rejects destination tampering across claim, checksum intent, readback, and finalization", async () => {
  const claimId = randomUUID();
  const assetId = randomUUID();
  const projectId = randomUUID();
  const sha = createHash("sha256").update(validMp4).digest("hex");
  const key = `media/${projectId}/${assetId}/uploads/${claimId}/original.mp4`;

  // 1. recordUploadExpectedSha256 and finalizeClaimedUpload reject destination mismatch.
  const query = async (sql: string, values: unknown[] = []) => {
    if (sql.includes("SET upload_expected_sha256")) {
      assert.equal(values[6], "s3-managed");
      return { rowCount: 0, rows: [] };
    }
    if (sql.includes("SET status = 'ready'")) {
      assert.equal(values[6], "s3-managed");
      return { rowCount: 0, rows: [] };
    }
    if (sql.includes("upload_expected_sha256") && sql.includes("claim_active")) {
      return {
        rows: [
          {
            status: "uploading",
            upload_claim_id: claimId,
            storage_key: key,
            storage_destination_id: "s3-other",
            file_size_bytes: String(validMp4.length),
            upload_expected_sha256: sha,
            claim_active: true,
          },
        ],
      };
    }
    return { rowCount: 1, rows: [] };
  };
  const db = {
    query,
    connect: async () => ({ query, release() {} }),
  } as unknown as Pool;
  const service = new MediaService(db);

  assert.deepEqual(
    await service.recordUploadExpectedSha256({
      assetId,
      projectId,
      claimId,
      storageKey: key,
      storageDestinationId: "s3-managed",
      fileSizeBytes: validMp4.length,
      expectedSha256: sha,
    }),
    { recorded: false, reason: "claim_invalid_or_expired" },
  );

  await assert.rejects(
    service.finalizeClaimedUpload({
      assetId,
      projectId,
      claimId,
      storageKey: key,
      storageDestinationId: "s3-managed",
      fileSizeBytes: validMp4.length,
      expectedSha256: sha,
    }),
    /no longer valid/,
  );

  // 2. Readback detects if persisted destination differs from expected destination.
  const readback = await service.getClaimedUploadIntent(projectId, assetId, claimId);
  assert.equal(readback.kind, "uploading");
  if (readback.kind === "uploading") {
    assert.equal(readback.intent.storageDestinationId, "s3-other");
    assert.notEqual(readback.intent.storageDestinationId, "s3-managed");
  }
});
