import assert from "node:assert/strict";
import { createHash, randomUUID } from "node:crypto";
import {
  mkdtemp,
  readdir,
  readFile,
  rm,
  stat,
  writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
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
import type { Pool } from "pg";
import type { FFmpegService } from "../modules/media/ffmpeg.service.js";
import type { FFprobeService } from "../modules/media/ffprobe.service.js";
import type { TranscodingService } from "../modules/media/transcoding.service.js";
import { LocalStorageService } from "../shared/storage/local-storage.service.js";
import type { ObjectStorageReader } from "../shared/storage/object-reader.js";
import {
  S3ObjectReader,
  type S3ObjectReadCommandClient,
} from "../shared/storage/s3-object-reader.js";
import { sha256HexToBase64 } from "../shared/storage/s3-original-storage.js";
import {
  S3OutputStorageAdapter,
  type S3OutputCommandClient,
} from "../shared/storage/s3-output-storage.js";
import { RetryProcessingError } from "./job-lease.js";
import { processJob } from "./processor.js";
import type { LumenJobPayload, LumenJobResult } from "./queue.js";
import {
  computeRemoteIoTimeoutMs,
  materializeSourceObject,
  parseExpectedSha256,
  parseExpectedSizeBytes,
  runBoundedRemoteIo,
} from "./remote-io.js";

const projectId = randomUUID();
const assetId = randomUUID();
const jobId = randomUUID();
const claimId = randomUUID();
const sourceKey = `media/${projectId}/${assetId}/uploads/${claimId}/original.mp4`;
const sourceBytes = Buffer.from("000000106674797069736f6d00000000source-bytes");
const sourceSha256 = createHash("sha256").update(sourceBytes).digest("hex");
const wrongSha256 = createHash("sha256").update("wrong-source").digest("hex");
const thumbBytes = Buffer.from([0xff, 0xd8, 0xff, 0xe0, 0x00, 0x02, 0xff, 0xd9]);
const thumbSha256 = createHash("sha256").update(thumbBytes).digest("hex");
const renditionBytes = Buffer.from("validated-mp4-rendition-bytes");
const renditionSha256 = createHash("sha256")
  .update(renditionBytes)
  .digest("hex");

const s3Config = {
  bucket: "lumen-worker-private",
  region: "us-east-1",
  expectedBucketOwner: "123456789012",
  requestTimeoutMs: 500,
  uploadTimeoutMs: 500,
};

async function createScratchStorage(t: { after(fn: () => Promise<void>): void }) {
  const dir = await mkdtemp(join(tmpdir(), "lumen-worker-s3-"));
  const storage = new LocalStorageService(dir);
  await storage.init();
  t.after(async () => {
    await rm(dir, { recursive: true, force: true });
  });
  return { dir, storage };
}

function createFakeReadClient(
  bytes: Buffer,
  options: {
    contentType?: string;
    contentLength?: number;
    hangOnGet?: boolean;
    missing?: boolean;
    delayMs?: number;
    onCommand?: (command: HeadObjectCommand | GetObjectCommand) => void;
  } = {},
) {
  const calls: Array<HeadObjectCommand | GetObjectCommand> = [];
  const client: S3ObjectReadCommandClient = {
    send: (async (command: HeadObjectCommand | GetObjectCommand) => {
      calls.push(command);
      options.onCommand?.(command);
      if (options.missing) {
        const err = new Error("not found") as Error & Record<string, unknown>;
        err.name = "NotFound";
        err.$metadata = { httpStatusCode: 404 };
        throw err;
      }
      if (command instanceof HeadObjectCommand) {
        return {
          $metadata: { httpStatusCode: 200 },
          ContentLength: options.contentLength ?? bytes.length,
          ContentType: options.contentType ?? "video/mp4",
          ETag: '"source-etag-v1"',
        } satisfies HeadObjectCommandOutput;
      }
      if (options.hangOnGet) {
        return await new Promise<GetObjectCommandOutput>(() => {});
      }
      if (options.delayMs) {
        await new Promise((resolve) => setTimeout(resolve, options.delayMs));
      }
      return {
        $metadata: { httpStatusCode: 200 },
        ContentLength: options.contentLength ?? bytes.length,
        ContentType: options.contentType ?? "video/mp4",
        ETag: '"source-etag-v1"',
        Body: Readable.from([bytes]),
      } as unknown as GetObjectCommandOutput;
    }) as S3ObjectReadCommandClient["send"],
  };
  return { client, calls };
}

function createFakeWriteClient(
  handler?: (
    command: PutObjectCommand,
    options?: { abortSignal?: AbortSignal },
  ) => Promise<PutObjectCommandOutput>,
) {
  const puts: Array<{
    key: string;
    contentType: string | undefined;
    contentLength: number | undefined;
    ifNoneMatch: string | undefined;
    expectedBucketOwner: string | undefined;
    checksumSha256: string | undefined;
    body: Buffer;
  }> = [];
  const client: S3OutputCommandClient = {
    async send(command, options) {
      const chunks: Buffer[] = [];
      for await (const chunk of command.input.Body as AsyncIterable<Buffer>) {
        chunks.push(Buffer.from(chunk));
      }
      const body = Buffer.concat(chunks);
      puts.push({
        key: command.input.Key!,
        contentType: command.input.ContentType,
        contentLength: command.input.ContentLength,
        ifNoneMatch: command.input.IfNoneMatch,
        expectedBucketOwner: command.input.ExpectedBucketOwner,
        checksumSha256: command.input.ChecksumSHA256,
        body,
      });
      if (handler) {
        return await handler(command, options);
      }
      return {
        $metadata: { httpStatusCode: 200 },
        ChecksumType: ChecksumType.FULL_OBJECT,
        ChecksumSHA256: sha256HexToBase64(
          createHash("sha256").update(body).digest("hex"),
        ),
      };
    },
  };
  return { client, puts };
}

function createDbHarness(options: {
  expectedSha256?: string | null;
  fileSizeBytes?: number | string;
  mimeType?: string;
  durationSeconds?: string | null;
  failAt?: "insert" | "lock" | "commit-ack" | "commit-reject";
}) {
  const state = {
    status: "queued",
    token: "",
    expires: 0,
    revoked: false,
    inTransaction: false,
    txCount: 0,
    insertedOutputs: [] as Array<{ key: string; size: number; mime: string }>,
    completedJobs: 0,
    failedAttempts: [] as Array<string | undefined>,
    releases: [] as boolean[],
    currentKey: null as string | null,
    remoteCallsInTx: 0,
  };

  const query = async (
    sql: string | { text: string; values: unknown[] },
    values?: unknown[],
  ) => {
    if (typeof sql !== "string") {
      if (state.revoked || performance.now() >= state.expires) {
        return { rowCount: 0, rows: [] };
      }
      state.expires = performance.now() + Number(sql.values[2]);
      return { rowCount: 1, rows: [{ id: jobId }] };
    }
    if (sql.includes("RETURNING id, project_id")) {
      if (state.status !== "queued") return { rowCount: 0, rows: [] };
      state.status = "processing";
      state.token = String(values?.[2]);
      state.expires = performance.now() + Number(values?.[3]);
      return {
        rowCount: 1,
        rows: [
          {
            id: jobId,
            project_id: projectId,
            media_asset_id: assetId,
            current_attempt_number: 1,
            lease_token: state.token,
          },
        ],
      };
    }
    if (sql.includes("SELECT id, status")) {
      return {
        rows: [
          {
            id: jobId,
            status: state.status,
            current_attempt_number: 1,
            lease_expires_at: new Date(Date.now() + 60_000),
          },
        ],
      };
    }
    if (sql.includes("FROM media_assets") && sql.includes("storage_key")) {
      assert.match(sql, /mime_type/);
      assert.match(sql, /file_size_bytes/);
      assert.match(sql, /upload_expected_sha256/);
      return {
        rows: [
          {
            id: assetId,
            project_id: projectId,
            storage_key: sourceKey,
            status: "ready",
            duration_seconds: options.durationSeconds ?? "4.0",
            transcoding_config: null,
            audio_codec: "aac",
            metadata: {},
            mime_type: options.mimeType ?? "video/mp4",
            file_size_bytes: options.fileSizeBytes ?? String(sourceBytes.length),
            upload_expected_sha256:
              options.expectedSha256 === undefined
                ? sourceSha256
                : options.expectedSha256,
          },
        ],
      };
    }
    if (sql.includes("SET status = 'queued'")) {
      state.status = "queued";
      return { rowCount: 1, rows: [] };
    }
    if (sql.includes("SET status = 'failed'") && sql.includes("job_attempts")) {
      state.failedAttempts.push(
        values?.[4] === undefined ? undefined : String(values[4]),
      );
      return { rowCount: 1, rows: [] };
    }
    return { rowCount: 1, rows: [] };
  };

  const client = {
    query: async (sql: string, values?: unknown[]) => {
      if (sql === "BEGIN") {
        state.inTransaction = true;
        state.txCount++;
        return { rowCount: 0, rows: [] };
      }
      if (sql === "ROLLBACK") {
        if (options.failAt === "commit-ack") {
          throw new Error("injected connection lost during rollback");
        }
        state.inTransaction = false;
        return { rowCount: 0, rows: [] };
      }
      if (
        sql.includes("SELECT id FROM processing_jobs") &&
        options.failAt === "lock"
      ) {
        return { rowCount: 0, rows: [] };
      }
      if (sql.includes("MAX(version)")) {
        return { rows: [{ next_version: "1" }] };
      }
      if (sql.includes("SELECT parameters->>'profile'")) {
        return { rows: [] };
      }
      if (sql.includes("INSERT INTO media_outputs")) {
        if (options.failAt === "insert") {
          throw new Error("injected insert failure");
        }
        const key = String(values?.[5]);
        const isThumb = sql.includes("'thumbnail'");
        state.insertedOutputs.push({
          key,
          size: Number(values?.[isThumb ? 7 : 6]),
          mime: isThumb ? String(values?.[6]) : "video/mp4",
        });
        state.currentKey = key;
        return { rowCount: 1, rows: [] };
      }
      if (sql.includes("SET status = 'completed'") && sql.includes("processing_jobs")) {
        if (state.revoked || performance.now() >= state.expires) {
          return { rowCount: 0, rows: [] };
        }
        return { rowCount: 1, rows: [{ id: jobId }] };
      }
      if (sql === "COMMIT") {
        if (options.failAt === "commit-reject") {
          throw new Error("injected commit reject");
        }
        state.status = "completed";
        state.completedJobs++;
        state.inTransaction = false;
        if (options.failAt === "commit-ack") {
          throw new Error("injected commit ack lost");
        }
        return { rowCount: 0, rows: [] };
      }
      return { rowCount: 1, rows: [{ id: jobId }] };
    },
    release(destroy = false) {
      state.releases.push(destroy);
    },
  };

  const db = {
    query,
    connect: async () => client,
  } as unknown as Pool;

  return { db, state };
}

function makeJob(
  operation: "extract_metadata" | "generate_thumbnail" | "transcode",
): Job<LumenJobPayload, LumenJobResult> {
  return {
    name: operation,
    data: {
      jobId,
      projectId,
      mediaAssetId: assetId,
      operation,
      parameters:
        operation === "transcode"
          ? {
              profile: "360p",
              targetWidth: 640,
              targetHeight: 360,
              bitrateKbps: 800,
            }
          : {},
    },
  } as unknown as Job<LumenJobPayload, LumenJobResult>;
}

it("parses expected source metadata and bounds remote I/O strictly below lease limits", () => {
  assert.equal(parseExpectedSizeBytes(42), 42);
  assert.equal(parseExpectedSizeBytes("42"), 42);
  assert.throws(() => parseExpectedSizeBytes(0));
  assert.throws(() => parseExpectedSizeBytes("-1"));
  assert.throws(() => parseExpectedSizeBytes("42.5"));
  assert.throws(() => parseExpectedSizeBytes("9999999999999999999999"));

  assert.equal(parseExpectedSha256(null), null);
  assert.equal(parseExpectedSha256(undefined), null);
  assert.equal(parseExpectedSha256(sourceSha256), sourceSha256);
  assert.throws(() => parseExpectedSha256("not-a-hash"));

  assert.equal(
    computeRemoteIoTimeoutMs({
      leaseDurationMs: 60_000,
      remainingLeaseMs: 59_500,
      configuredTimeoutMs: 120_000,
    }),
    30_000,
  );
  assert.equal(
    computeRemoteIoTimeoutMs({
      leaseDurationMs: 60_000,
      remainingLeaseMs: 15_000,
      configuredTimeoutMs: 30_000,
    }),
    5_000,
  );
  assert.throws(
    () =>
      computeRemoteIoTimeoutMs({
        leaseDurationMs: 60_000,
        remainingLeaseMs: 10_000,
      }),
    RetryProcessingError,
  );
});

it("runBoundedRemoteIo distinguishes lease-budget timeouts from cancellations", async () => {
  await assert.rejects(
    runBoundedRemoteIo({
      timeoutMs: 30,
      operationName: "Test op",
      run: () => new Promise(() => {}),
    }),
    (err: Error) => {
      assert.equal(err instanceof RetryProcessingError, false);
      assert.match(err.message, /timed out within lease budget/);
      return true;
    },
  );

  const controller = new AbortController();
  const pending = runBoundedRemoteIo({
    timeoutMs: 5_000,
    operationName: "Test op",
    signals: [controller.signal],
    run: () => new Promise(() => {}),
  });
  setTimeout(() => controller.abort(), 20);
  await assert.rejects(pending, RetryProcessingError);
});

it("materializeSourceObject enforces scratch bounds, SHA-256, and cleanup on all failures", async (t) => {
  const { storage } = await createScratchStorage(t);
  const okClient = createFakeReadClient(sourceBytes);
  const reader = new S3ObjectReader(s3Config, { client: okClient.client });

  const ok = await materializeSourceObject({
    objectReader: reader,
    storage,
    storageKey: sourceKey,
    expectedMimeType: "video/mp4",
    expectedSizeBytes: sourceBytes.length,
    expectedSha256: sourceSha256,
    maxSourceBytes: sourceBytes.length,
    timeoutMs: 2_000,
    tempPrefix: "src",
  });
  assert.deepEqual(await readFile(ok.filePath), sourceBytes);
  assert.equal(ok.sha256, sourceSha256);
  const fileInfo = await stat(ok.filePath);
  assert.equal(fileInfo.isFile(), true);
  assert.equal(await storage.unlinkFile(ok.filePath), true);

  // Oversized source rejected before openObject.
  let openCalled = false;
  const neverReader: ObjectStorageReader = {
    async openObject() {
      openCalled = true;
      return { status: "missing" };
    },
  };
  await assert.rejects(
    materializeSourceObject({
      objectReader: neverReader,
      storage,
      storageKey: sourceKey,
      expectedMimeType: "video/mp4",
      expectedSizeBytes: sourceBytes.length,
      maxSourceBytes: sourceBytes.length - 1,
      timeoutMs: 2_000,
      tempPrefix: "src",
    }),
    /maximum allowed scratch size/,
  );
  assert.equal(openCalled, false);

  // SHA-256 mismatch cleans up scratch.
  await assert.rejects(
    materializeSourceObject({
      objectReader: reader,
      storage,
      storageKey: sourceKey,
      expectedMimeType: "video/mp4",
      expectedSizeBytes: sourceBytes.length,
      expectedSha256: wrongSha256,
      maxSourceBytes: sourceBytes.length,
      timeoutMs: 2_000,
      tempPrefix: "src",
    }),
    /checksum mismatch/,
  );
  assert.deepEqual(await readdir(storage.getTempDir()), []);

  // Stream longer than DB-recorded size aborts and cleans scratch.
  let oversizedStreamDestroyed = false;
  let closed = false;
  const lyingReader: ObjectStorageReader = {
    async openObject() {
      return {
        status: "ok",
        object: {
          sizeBytes: 4,
          mimeType: "video/mp4",
          async openStream() {
            const stream = Readable.from([
              Buffer.from("1234"),
              Buffer.from("5678"),
            ]);
            const origDestroy = stream.destroy.bind(stream);
            stream.destroy = (err?: Error) => {
              oversizedStreamDestroyed = true;
              return origDestroy(err);
            };
            return { status: "ok", stream };
          },
          close() {
            closed = true;
          },
        },
      };
    },
  };
  await assert.rejects(
    materializeSourceObject({
      objectReader: lyingReader,
      storage,
      storageKey: sourceKey,
      expectedMimeType: "video/mp4",
      expectedSizeBytes: 4,
      maxSourceBytes: 100,
      timeoutMs: 2_000,
      tempPrefix: "src",
    }),
    /exceeded expected byte limit/,
  );
  assert.equal(oversizedStreamDestroyed, true);
  assert.equal(closed, true);
  assert.deepEqual(await readdir(storage.getTempDir()), []);

  // Stream shorter than DB-recorded size fails and cleans scratch.
  const shortReader: ObjectStorageReader = {
    async openObject() {
      return {
        status: "ok",
        object: {
          sizeBytes: 10,
          mimeType: "video/mp4",
          async openStream() {
            return { status: "ok", stream: Readable.from([Buffer.from("1234")]) };
          },
          close() {},
        },
      };
    },
  };
  await assert.rejects(
    materializeSourceObject({
      objectReader: shortReader,
      storage,
      storageKey: sourceKey,
      expectedMimeType: "video/mp4",
      expectedSizeBytes: 10,
      maxSourceBytes: 100,
      timeoutMs: 2_000,
      tempPrefix: "src",
    }),
    /size mismatch/,
  );
  assert.deepEqual(await readdir(storage.getTempDir()), []);

  // Remote hang times out and cleans up.
  const hangClient = createFakeReadClient(sourceBytes, { hangOnGet: true });
  const hangReader = new S3ObjectReader(
    { ...s3Config, requestTimeoutMs: 2_000 },
    { client: hangClient.client },
  );
  await assert.rejects(
    materializeSourceObject({
      objectReader: hangReader,
      storage,
      storageKey: sourceKey,
      expectedMimeType: "video/mp4",
      expectedSizeBytes: sourceBytes.length,
      maxSourceBytes: 100,
      timeoutMs: 40,
      tempPrefix: "src",
    }),
    /timed out within lease budget/,
  );
  assert.deepEqual(await readdir(storage.getTempDir()), []);
});

it("extract_metadata materializes S3 source, verifies optional SHA-256, and cleans scratch before commit", async (t) => {
  const { storage } = await createScratchStorage(t);
  const { db, state } = createDbHarness({ expectedSha256: sourceSha256 });
  const readFake = createFakeReadClient(sourceBytes, {
    onCommand() {
      if (state.inTransaction) state.remoteCallsInTx++;
    },
  });
  const objectReader = new S3ObjectReader(s3Config, { client: readFake.client });

  let probedBytes: Buffer | undefined;
  const ffprobe = {
    async probe(filePath: string) {
      probedBytes = await readFile(filePath);
      return {
        containerFormat: "mov,mp4",
        durationSeconds: 4,
        bitrate: 1000,
        video: { width: 1280, height: 720, codec: "h264", frameRate: 30 },
        audio: { codec: "aac" },
      };
    },
  } as unknown as FFprobeService;

  const result = await processJob(makeJob("extract_metadata"), db, {
    storageService: storage,
    objectReader,
    ffprobeService: ffprobe,
  });
  assert.equal("status" in result && result.status, "completed");
  assert.deepEqual(probedBytes, sourceBytes);
  assert.equal(state.remoteCallsInTx, 0);
  assert.deepEqual(await readdir(storage.getTempDir()), []);

  // Legacy row with NULL upload_expected_sha256 still succeeds after exact byte check.
  const legacy = createDbHarness({ expectedSha256: null });
  const legacyResult = await processJob(makeJob("extract_metadata"), legacy.db, {
    storageService: storage,
    objectReader,
    ffprobeService: ffprobe,
  });
  assert.equal("status" in legacyResult && legacyResult.status, "completed");
  assert.deepEqual(await readdir(storage.getTempDir()), []);
});

it("generate_thumbnail publishes create-only JPEG to S3, avoids remote I/O in DB locks, and preserves remote outputs on failures", async (t) => {
  const { storage } = await createScratchStorage(t);
  const { db, state } = createDbHarness({ expectedSha256: sourceSha256 });
  const readFake = createFakeReadClient(sourceBytes, {
    onCommand() {
      if (state.inTransaction) state.remoteCallsInTx++;
    },
  });
  const writeFake = createFakeWriteClient(async () => {
    if (state.inTransaction) state.remoteCallsInTx++;
    return {
      $metadata: { httpStatusCode: 200 },
      ChecksumType: ChecksumType.FULL_OBJECT,
      ChecksumSHA256: sha256HexToBase64(thumbSha256),
    };
  });
  const ffmpeg = {
    async extractThumbnail(input: string, output: string) {
      assert.deepEqual(await readFile(input), sourceBytes);
      await writeFile(output, thumbBytes);
      return {
        outputFilePath: output,
        width: 640,
        height: 360,
        fileSizeBytes: thumbBytes.length,
        mimeType: "image/jpeg",
        timestamp: 0.4,
      };
    },
  } as unknown as FFmpegService;

  const result = await processJob(makeJob("generate_thumbnail"), db, {
    storageService: storage,
    objectReader: new S3ObjectReader(s3Config, { client: readFake.client }),
    outputPublisher: new S3OutputStorageAdapter(s3Config, {
      client: writeFake.client,
    }),
    ffmpegService: ffmpeg,
  });
  assert.equal("status" in result && result.status, "completed");
  assert.equal(state.remoteCallsInTx, 0);
  assert.equal(writeFake.puts.length, 1);
  assert.equal(writeFake.puts[0]!.key, state.insertedOutputs[0]!.key);
  assert.equal(writeFake.puts[0]!.contentType, "image/jpeg");
  assert.equal(writeFake.puts[0]!.contentLength, thumbBytes.length);
  assert.equal(writeFake.puts[0]!.ifNoneMatch, "*");
  assert.equal(
    writeFake.puts[0]!.expectedBucketOwner,
    s3Config.expectedBucketOwner,
  );
  assert.equal(
    writeFake.puts[0]!.checksumSha256,
    sha256HexToBase64(thumbSha256),
  );
  assert.deepEqual(await readdir(storage.getTempDir()), []);

  // Pre-COMMIT DB failure never deletes remote output and cleans scratch.
  const preCommit = createDbHarness({ failAt: "insert" });
  const origUnlink = storage.unlinkFile.bind(storage);
  const unlinked: string[] = [];
  storage.unlinkFile = async (keyOrPath: string) => {
    unlinked.push(keyOrPath);
    return origUnlink(keyOrPath);
  };
  await assert.rejects(
    processJob(makeJob("generate_thumbnail"), preCommit.db, {
      storageService: storage,
      objectReader: new S3ObjectReader(s3Config, { client: readFake.client }),
      outputPublisher: new S3OutputStorageAdapter(s3Config, {
        client: writeFake.client,
      }),
      ffmpegService: ffmpeg,
    }),
    /injected insert failure/,
  );
  assert.equal(
    unlinked.some((p) => p.includes("thumbnails/")),
    false,
  );
  assert.deepEqual(await readdir(storage.getTempDir()), []);

  // Lost COMMIT ack on thumbnail preserves remote object and throws RetryProcessingError.
  const thumbCommitAck = createDbHarness({ failAt: "commit-ack" });
  unlinked.length = 0;
  await assert.rejects(
    processJob(makeJob("generate_thumbnail"), thumbCommitAck.db, {
      storageService: storage,
      objectReader: new S3ObjectReader(s3Config, { client: readFake.client }),
      outputPublisher: new S3OutputStorageAdapter(s3Config, {
        client: writeFake.client,
      }),
      ffmpegService: ffmpeg,
    }),
    RetryProcessingError,
  );
  assert.equal(
    unlinked.some((p) => p.includes("thumbnails/")),
    false,
  );
  assert.deepEqual(thumbCommitAck.state.releases, [true]);
  assert.deepEqual(await readdir(storage.getTempDir()), []);
});

it("transcode enforces lease-bounded S3 I/O, unique attempt keys, fencing, and ambiguous PUT/COMMIT preservation", async (t) => {
  const { storage } = await createScratchStorage(t);
  const readFake = createFakeReadClient(sourceBytes);
  const transcoding = {
    async transcodeVideo({
      inputFilePath,
      outputFilePath,
    }: {
      inputFilePath: string;
      outputFilePath: string;
    }) {
      assert.deepEqual(await readFile(inputFilePath), sourceBytes);
      await writeFile(outputFilePath, renditionBytes);
      return {
        outputFilePath,
        width: 640,
        height: 360,
        fileSizeBytes: renditionBytes.length,
        mimeType: "video/mp4",
        durationSeconds: 4,
        bitrate: 800_000,
        videoCodec: "h264",
        audioCodec: "aac",
      };
    },
  } as unknown as TranscodingService;

  // 1. Happy path verifies no remote I/O in DB transaction and exact create-only headers.
  const happy = createDbHarness({});
  const happyWrite = createFakeWriteClient(async () => {
    if (happy.state.inTransaction) happy.state.remoteCallsInTx++;
    return {
      $metadata: { httpStatusCode: 200 },
      ChecksumType: ChecksumType.FULL_OBJECT,
      ChecksumSHA256: sha256HexToBase64(renditionSha256),
    };
  });
  const okRes = await processJob(makeJob("transcode"), happy.db, {
    storageService: storage,
    objectReader: new S3ObjectReader(s3Config, { client: readFake.client }),
    outputPublisher: new S3OutputStorageAdapter(s3Config, {
      client: happyWrite.client,
    }),
    transcodingService: transcoding,
  });
  assert.equal("status" in okRes && okRes.status, "completed");
  assert.equal(happy.state.remoteCallsInTx, 0);
  assert.equal(happyWrite.puts.length, 1);
  assert.equal(happyWrite.puts[0]!.key, happy.state.insertedOutputs[0]!.key);
  assert.equal(happyWrite.puts[0]!.ifNoneMatch, "*");
  assert.equal(happyWrite.puts[0]!.contentType, "video/mp4");
  assert.equal(
    happyWrite.puts[0]!.checksumSha256,
    sha256HexToBase64(renditionSha256),
  );
  assert.deepEqual(await readdir(storage.getTempDir()), []);

  // 2. Ambiguous PUT failure skips DB commit, preserves remote key, and retry uses fresh key.
  const retryDb = createDbHarness({});
  let failPut = true;
  const retryWrite = createFakeWriteClient(async () => {
    if (failPut) {
      failPut = false;
      const err = new Error("network reset") as Error & Record<string, unknown>;
      err.name = "ServiceUnavailable";
      err.$metadata = { httpStatusCode: 503 };
      throw err;
    }
    return {
      $metadata: { httpStatusCode: 200 },
      ChecksumType: ChecksumType.FULL_OBJECT,
      ChecksumSHA256: sha256HexToBase64(renditionSha256),
    };
  });
  await assert.rejects(
    processJob(makeJob("transcode"), retryDb.db, {
      storageService: storage,
      objectReader: new S3ObjectReader(s3Config, { client: readFake.client }),
      outputPublisher: new S3OutputStorageAdapter(s3Config, {
        client: retryWrite.client,
      }),
      transcodingService: transcoding,
    }),
    /S3 PutObject failed \(HTTP 503/,
  );
  assert.equal(retryDb.state.txCount, 0);
  assert.equal(retryDb.state.status, "queued");
  const firstKey = retryWrite.puts[0]!.key;
  const retried = await processJob(makeJob("transcode"), retryDb.db, {
    storageService: storage,
    objectReader: new S3ObjectReader(s3Config, { client: readFake.client }),
    outputPublisher: new S3OutputStorageAdapter(s3Config, {
      client: retryWrite.client,
    }),
    transcodingService: transcoding,
  });
  assert.equal("status" in retried && retried.status, "completed");
  assert.notEqual(retryWrite.puts[1]!.key, firstKey);
  assert.equal(retryDb.state.currentKey, retryWrite.puts[1]!.key);
  assert.deepEqual(await readdir(storage.getTempDir()), []);

  // 3. Lost COMMIT acknowledgement preserves remote object and throws RetryProcessingError.
  const commitAck = createDbHarness({ failAt: "commit-ack" });
  const commitAckWrite = createFakeWriteClient();
  await assert.rejects(
    processJob(makeJob("transcode"), commitAck.db, {
      storageService: storage,
      objectReader: new S3ObjectReader(s3Config, { client: readFake.client }),
      outputPublisher: new S3OutputStorageAdapter(s3Config, {
        client: commitAckWrite.client,
      }),
      transcodingService: transcoding,
    }),
    RetryProcessingError,
  );
  assert.equal(commitAck.state.status, "completed");
  assert.deepEqual(commitAck.state.releases, [true]);
  assert.deepEqual(await readdir(storage.getTempDir()), []);

  // 3b. Rejected COMMIT with unknown outcome preserves remote object and throws RetryProcessingError.
  const commitReject = createDbHarness({ failAt: "commit-reject" });
  const commitRejectWrite = createFakeWriteClient();
  await assert.rejects(
    processJob(makeJob("transcode"), commitReject.db, {
      storageService: storage,
      objectReader: new S3ObjectReader(s3Config, { client: readFake.client }),
      outputPublisher: new S3OutputStorageAdapter(s3Config, {
        client: commitRejectWrite.client,
      }),
      transcodingService: transcoding,
    }),
    RetryProcessingError,
  );
  assert.equal(commitReject.state.completedJobs, 0);
  assert.deepEqual(await readdir(storage.getTempDir()), []);

  // 3c. Cancellation during source materialization throws RetryProcessingError, leaves job unfailed, cleans scratch.
  const cancelDb = createDbHarness({});
  const cancelController = new AbortController();
  const slowReadFake = createFakeReadClient(sourceBytes, { delayMs: 200 });
  const cancelTimer = setTimeout(() => cancelController.abort(), 30);
  try {
    await assert.rejects(
      processJob(makeJob("transcode"), cancelDb.db, {
        signal: cancelController.signal,
        storageService: storage,
        objectReader: new S3ObjectReader(s3Config, {
          client: slowReadFake.client,
        }),
        outputPublisher: new S3OutputStorageAdapter(s3Config, {
          client: happyWrite.client,
        }),
        transcodingService: transcoding,
      }),
      RetryProcessingError,
    );
  } finally {
    clearTimeout(cancelTimer);
  }
  assert.equal(cancelDb.state.status, "processing");
  assert.equal(cancelDb.state.txCount, 0);
  assert.deepEqual(await readdir(storage.getTempDir()), []);

  // 4. Hung PUT is capped strictly below lease duration even with larger adapter timeout.
  const slowDb = createDbHarness({});
  const hungWrite = createFakeWriteClient(
    () => new Promise<PutObjectCommandOutput>(() => {}),
  );
  const start = performance.now();
  await assert.rejects(
    processJob(makeJob("transcode"), slowDb.db, {
      leaseDurationMs: 400,
      storageService: storage,
      objectReader: new S3ObjectReader(s3Config, { client: readFake.client }),
      outputPublisher: new S3OutputStorageAdapter(
        { ...s3Config, uploadTimeoutMs: 120_000 },
        { client: hungWrite.client },
      ),
      transcodingService: transcoding,
    }),
    /timed out within lease budget/,
  );
  const elapsed = performance.now() - start;
  assert.ok(elapsed < 380, `expected timeout below lease, got ${elapsed}ms`);
  assert.equal(slowDb.state.txCount, 0);
  assert.deepEqual(await readdir(storage.getTempDir()), []);
});
