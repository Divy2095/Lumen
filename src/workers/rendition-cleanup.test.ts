import { it } from "node:test";
import assert from "node:assert/strict";
import {
  mkdtemp,
  mkdir,
  writeFile,
  readFile,
  readdir,
  rm,
} from "node:fs/promises";
import { join, dirname } from "node:path";
import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import type { Pool } from "pg";
import type { Job } from "bullmq";
import { LocalStorageService } from "../shared/storage/local-storage.service.js";
import { TranscodingService } from "../modules/media/transcoding.service.js";
import type { FFprobeService } from "../modules/media/ffprobe.service.js";
import type { FFmpegService } from "../modules/media/ffmpeg.service.js";
import { processJob } from "./processor.js";
import { RetryProcessingError } from "./job-lease.js";
import type { LumenJobPayload, LumenJobResult } from "./queue.js";
import { writeOutputFFmpeg } from "../test/fake-ffmpeg.js";

type Boundary =
  | "encoding"
  | "probing"
  | "promotion"
  | "connection"
  | "begin"
  | "lock"
  | "version"
  | "demotion"
  | "insert"
  | "completion"
  | "attempt"
  | "commit-ack"
  | "commit-reject"
  | "cancellation"
  | "revocation"
  | "release"
  | "collision";

async function fixture(boundary?: Boundary, rollbackFails = false, operation: "transcode" | "generate_thumbnail" = "transcode") {
  const directory = await mkdtemp(join(tmpdir(), "lumen-rendition-"));
  const storage = new LocalStorageService(directory);
  await storage.init();
  const oldKey = "media/project/asset/renditions/previous.mp4";
  await mkdir(dirname(storage.resolvePath(oldKey)), { recursive: true });
  await writeFile(storage.resolvePath(oldKey), "previous committed output");
  await writeFile(storage.resolvePath("source.mp4"), "input");
  const cancellation = new AbortController();
  const state = {
    boundary,
    status: "queued",
    currentKey: oldKey,
    stagedKey: "",
    publications: [] as string[],
    releases: [] as boolean[],
    revoked: false,
    calls: 0,
    cleanupFails: false,
    expired: false,
  };
  const fail = (at: Boundary) => {
    if (state.boundary === at) throw new Error(`injected ${at}`);
  };
  const poolQuery = async (sql: string | { text: string }) => {
    if (typeof sql !== "string")
      return { rowCount: state.revoked ? 0 : 1, rows: [] };
    if (sql.includes("RETURNING id, project_id")) {
      if (state.status !== "queued" && !(state.status === "processing" && state.expired))
        return { rowCount: 0, rows: [] };
      state.status = "processing";
      state.expired = false;
      return { rowCount: 1, rows: [{ id: "job", current_attempt_number: 1 }] };
    }
    if (sql.includes("SELECT id, status"))
      return { rows: [{ status: state.status, current_attempt_number: 1 }] };
    if (sql.includes("SELECT id, project_id, storage_key"))
      return {
        rows: [{ storage_key: "source.mp4", audio_codec: null, metadata: {}, duration_seconds: "1" }],
      };
    if (sql.includes("SET status = 'queued'") && state.status === "processing")
      state.status = "queued";
    return { rowCount: 1, rows: [] };
  };
  const client = {
    query: async (sql: string, values?: unknown[]) => {
      if (sql === "BEGIN") fail("begin");
      if (
        sql.includes("SELECT id FROM processing_jobs") &&
        state.boundary === "lock"
      )
        return { rowCount: 0, rows: [] };
      if (sql.includes("MAX(version)")) {
        fail("version");
        return { rows: [{ next_version: "2" }] };
      }
      if (sql.includes("UPDATE media_outputs")) fail("demotion");
      if (sql.includes("INSERT INTO media_outputs")) {
        fail("insert");
        state.stagedKey = String(values?.[5]);
      }
      if (sql.includes("SET status = 'completed'")) {
        if (
          sql.includes("UPDATE processing_jobs") &&
          state.boundary === "completion"
        )
          return { rowCount: 0, rows: [] };
        if (sql.includes("UPDATE job_attempts")) fail("attempt");
      }
      if (sql === "COMMIT") {
        fail("commit-reject");
        state.currentKey = state.stagedKey;
        state.status = "completed";
        fail("commit-ack");
      }
      if (sql === "ROLLBACK") {
        if (rollbackFails) throw new Error("injected rollback");
        state.stagedKey = "";
      }
      return { rowCount: 1, rows: [{ id: "job" }] };
    },
    release: (destroy: boolean) => {
      state.releases.push(destroy);
      fail("release");
    },
  };
  const db = {
    query: poolQuery,
    connect: async () => {
      fail("connection");
      return client;
    },
  } as unknown as Pool;
  const publish = storage.commitFile.bind(storage);
  storage.commitFile = async (source, key) => {
    fail("promotion");
    if (state.boundary === "collision") {
      await writeFile(storage.resolvePath(key), "already committed current");
      state.currentKey = key;
    }
    await publish(source, key);
    state.publications.push(key);
    if (state.boundary === "cancellation") cancellation.abort();
  };
  const transcoding = {
    transcodeVideo: async ({ outputFilePath }: { outputFilePath: string }) => {
      state.calls++;
      await writeFile(outputFilePath, "new rendition");
      fail("encoding");
      fail("probing");
      if (state.boundary === "revocation") state.revoked = true;
      return {
        width: 640,
        height: 360,
        fileSizeBytes: 13,
        mimeType: "video/mp4",
        videoCodec: "h264",
        durationSeconds: 1,
      };
    },
  } as unknown as TranscodingService;
  const ffmpeg = {
    extractThumbnail: async (_input: string, output: string) => {
      state.calls++;
      await writeFile(output, "new thumbnail");
      return { width: 640, height: 360, fileSizeBytes: 13, mimeType: "image/jpeg", timestamp: 0 };
    },
  } as unknown as FFmpegService;
  const unlink = storage.unlinkFile.bind(storage);
  storage.unlinkFile = async (key) => {
    if (state.cleanupFails && state.publications.includes(key)) throw new Error("injected cleanup");
    return unlink(key);
  };
  const job = {
    name: operation,
    data: {
      jobId: "job",
      projectId: "project",
      mediaAssetId: "asset",
      operation,
      parameters: {
        profile: "360p",
        targetWidth: 640,
        targetHeight: 360,
        bitrateKbps: 800,
      },
    },
  } as unknown as Job<LumenJobPayload, LumenJobResult>;
  return {
    directory,
    storage,
    state,
    oldKey,
    run: async () =>
      await processJob(job, db, {
        storageService: storage,
        transcodingService: transcoding,
        ffmpegService: ffmpeg,
        signal: cancellation.signal,
      }),
    close: async () => await rm(directory, { recursive: true, force: true }),
  };
}

for (const boundary of [undefined, "connection", "insert", "commit-ack", "commit-reject"] as const) {
  it(`thumbnail publication handles ${boundary ?? "successful commit"} safely`, async () => {
    const f = await fixture(boundary, false, "generate_thumbnail");
    try {
      if (!boundary) await f.run();
      else if (boundary.startsWith("commit-")) await assert.rejects(f.run(), RetryProcessingError);
      else await assert.rejects(f.run(), new RegExp(`injected ${boundary}`));

      const key = f.state.publications[0]!;
      assert.ok(key);
      assert.equal(await f.storage.fileExists(key), !boundary || boundary.startsWith("commit-"));
      assert.equal(await f.storage.fileExists(f.oldKey), true);
      assert.deepEqual(await readdir(f.storage.getTempDir()), []);

      if (boundary === "commit-ack") {
        assert.equal(f.state.currentKey, key);
        const result = await f.run();
        assert.ok("status" in result);
        assert.equal(result.status, "already_completed");
        assert.equal(f.state.calls, 1);
      }
      if (boundary === "commit-reject") {
        f.state.expired = true;
        f.state.boundary = undefined;
        const result = await f.run();
        assert.ok("status" in result);
        assert.equal(result.status, "completed");
        assert.notEqual(f.state.currentKey, key);
        assert.equal(await f.storage.fileExists(key), true);
      }
    } finally {
      await f.close();
    }
  });
}

it("thumbnail cleanup failure preserves the original error and a retry uses its own output", async () => {
  const f = await fixture("insert", false, "generate_thumbnail");
  try {
    f.state.cleanupFails = true;
    await assert.rejects(f.run(), /injected insert/);
    const first = f.state.publications[0]!;
    assert.equal(await f.storage.fileExists(first), true);
    assert.deepEqual(await readdir(f.storage.getTempDir()), []);
    f.state.boundary = undefined;
    const result = await f.run();
    assert.ok("status" in result);
    assert.equal(result.status, "completed");
    assert.notEqual(f.state.currentKey, first);
    assert.equal(await f.storage.fileExists(f.state.currentKey), true);
    assert.equal(await f.storage.fileExists(first), true);
  } finally {
    await f.close();
  }
});

for (const boundary of [
  "encoding",
  "probing",
  "promotion",
  "connection",
  "begin",
  "lock",
  "version",
  "demotion",
  "insert",
  "completion",
  "attempt",
  "cancellation",
  "revocation",
] as const) {
  it(`cleans only this rendition attempt on ${boundary} failure`, async () => {
    const f = await fixture(boundary);
    try {
      await assert.rejects(f.run());
      assert.equal(f.state.currentKey, f.oldKey);
      assert.equal(
        await readFile(f.storage.resolvePath(f.oldKey), "utf8"),
        "previous committed output",
      );
      assert.deepEqual(await readdir(f.storage.getTempDir()), []);
      assert.deepEqual(
        await readdir(dirname(f.storage.resolvePath(f.oldKey))),
        ["previous.mp4"],
      );
    } finally {
      await f.close();
    }
  });
}

it("destroys a connection after failed rollback and cleans its never-committed file", async () => {
  const f = await fixture("insert", true);
  try {
    await assert.rejects(f.run(), /injected insert/);
    assert.deepEqual(f.state.releases, [true]);
    assert.equal(await f.storage.fileExists(f.state.publications[0]!), false);
    assert.equal(await f.storage.fileExists(f.oldKey), true);
  } finally {
    await f.close();
  }
});

it("preserves a committed current output when the COMMIT acknowledgement is lost", async () => {
  const f = await fixture("commit-ack");
  try {
    await assert.rejects(f.run(), RetryProcessingError);
    const key = f.state.currentKey;
    assert.notEqual(key, f.oldKey);
    assert.equal(
      await readFile(f.storage.resolvePath(key), "utf8"),
      "new rendition",
    );
    const result = await f.run();
    assert.equal("status" in result && result.status, "already_completed");
    assert.equal(f.state.calls, 1);
    assert.equal(await f.storage.fileExists(key), true);
    assert.deepEqual(await readdir(f.storage.getTempDir()), []);
  } finally {
    await f.close();
  }
});

it("retains an unreferenced output if a COMMIT attempt fails without a confirmed outcome", async () => {
  const f = await fixture("commit-reject");
  try {
    await assert.rejects(f.run(), RetryProcessingError);
    assert.equal(f.state.currentKey, f.oldKey);
    assert.equal(await f.storage.fileExists(f.state.publications[0]!), true);
    assert.deepEqual(await readdir(f.storage.getTempDir()), []);
  } finally {
    await f.close();
  }
});

it("successful completion and a post-commit release failure never delete committed files", async () => {
  for (const boundary of [undefined, "release"] as const) {
    const f = await fixture(boundary);
    try {
      if (boundary) await assert.rejects(f.run(), /injected release/);
      else {
        const result = await f.run();
        assert.equal("status" in result && result.status, "completed");
      }
      assert.equal(f.state.status, "completed");
      assert.equal(await f.storage.fileExists(f.state.currentKey), true);
      assert.equal(await f.storage.fileExists(f.oldKey), true);
      assert.deepEqual(await readdir(f.storage.getTempDir()), []);
    } finally {
      await f.close();
    }
  }
});

it("a retry after connection failure uses a fresh output and leaves no partial attempt", async () => {
  const f = await fixture("connection");
  try {
    await assert.rejects(f.run(), /injected connection/);
    const abandoned = f.state.publications[0]!;
    f.state.boundary = undefined;
    await f.run();
    assert.equal(await f.storage.fileExists(abandoned), false);
    assert.notEqual(f.state.currentKey, abandoned);
    assert.equal(await f.storage.fileExists(f.state.currentKey), true);
    assert.equal(f.state.calls, 2);
  } finally {
    await f.close();
  }
});

it("real transcoding service removes output when output probing fails", async () => {
  const directory = await mkdtemp(join(tmpdir(), "lumen-probe-cleanup-"));
  try {
    const output = join(directory, "output.tmp");
    const service = new TranscodingService({
      ...(await writeOutputFFmpeg(directory)).options,
      videoEncoder: "libx264",
      ffprobeService: {
        probe: async (path: string) => {
          if (path === "input") return { video: { width: 1280, height: 720 } };
          throw new Error("injected output probe failure");
        },
      } as unknown as FFprobeService,
    });
    await assert.rejects(
      service.transcodeVideo({
        inputFilePath: "input",
        outputFilePath: output,
        targetWidth: 640,
        targetHeight: 360,
        bitrateKbps: 800,
        hasAudio: false,
      }),
      /injected output probe failure/,
    );
    assert.deepEqual(await readdir(directory), ["ffmpeg.ts"]);
    assert.equal(service.semaphore.activeCount, 0);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

it("a promotion collision never overwrites or deletes an existing current file", async () => {
  const f = await fixture("collision");
  try {
    await assert.rejects(f.run(), { code: "EEXIST" });
    assert.equal(
      await readFile(f.storage.resolvePath(f.state.currentKey), "utf8"),
      "already committed current",
    );
    assert.deepEqual(await readdir(f.storage.getTempDir()), []);
    assert.equal(await f.storage.fileExists(f.oldKey), true);
  } finally {
    await f.close();
  }
});

it(
  "cancellation during output probing prevents publication and cleans the completed temp output",
  { timeout: 5000 },
  async () => {
    const directory = await mkdtemp(join(tmpdir(), "lumen-probe-cancel-"));
    try {
      const output = join(directory, "output.tmp");
      let started!: () => void;
      const probing = new Promise<void>((resolve) => {
        started = resolve;
      });
      let finish!: () => void;
      const proceed = new Promise<void>((resolve) => {
        finish = resolve;
      });
      const service = new TranscodingService({
        ...(await writeOutputFFmpeg(directory)).options,
        timeoutMs: 2000,
        videoEncoder: "libx264",
        ffprobeService: {
          probe: async (path: string) => {
            if (path === "input")
              return { video: { width: 1280, height: 720 } };
            started();
            await proceed;
            return {
              containerFormat: "mov,mp4",
              video: { width: 640, height: 360, codec: "h264" },
              durationSeconds: 1,
            };
          },
        } as unknown as FFprobeService,
      });
      const controller = new AbortController();
      const work = service.transcodeVideo({
        inputFilePath: "input",
        outputFilePath: output,
        targetWidth: 640,
        targetHeight: 360,
        bitrateKbps: 800,
        hasAudio: false,
        signal: controller.signal,
      });
      const rejected = assert.rejects(work, /cancelled during probe/);
      try {
        await Promise.race([probing, rejected]);
        controller.abort(new Error("cancelled during probe"));
        finish();
        await rejected;
        assert.deepEqual(await readdir(directory), ["ffmpeg.ts"]);
        assert.equal(service.semaphore.activeCount, 0);
      } finally {
        controller.abort(new Error("test finished"));
        finish();
        await work.catch(() => {});
      }
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  },
);

for (const outputCase of [
  { operation: "generate_thumbnail" as const, processingMode: "hosted" as const },
  { operation: "generate_thumbnail" as const, processingMode: "export" as const },
  { operation: "transcode" as const, processingMode: "hosted" as const },
  { operation: "transcode" as const, processingMode: "export" as const },
]) {
  it(`preserves completion SQL order, args, and export settlement for ${outputCase.operation} (${outputCase.processingMode})`, async () => {
    const directory = await mkdtemp(join(tmpdir(), "lumen-completion-sql-"));
    const storage = new LocalStorageService(directory);
    await storage.init();
    await writeFile(storage.resolvePath("source.mp4"), "input");
    const txCalls: Array<{ sql: string; values: unknown[] }> = [];
    let leaseToken = "";
    const db = {
      query: async (sql: string | { text: string; values: unknown[] }, values?: unknown[]) => {
        if (typeof sql !== "string") return { rowCount: 1, rows: [{ id: "job" }] };
        if (sql.includes("RETURNING id, project_id")) {
          leaseToken = String(values?.[2]);
          return { rowCount: 1, rows: [{ id: "job", current_attempt_number: 2 }] };
        }
        if (sql.includes("SELECT id, project_id, storage_key")) {
          return {
            rows: [
              {
                id: "asset",
                project_id: "project",
                storage_key: "source.mp4",
                storage_destination_id: null,
                status: "ready",
                processing_mode: outputCase.processingMode,
                duration_seconds: "1",
                audio_codec: "aac",
                metadata: {},
              },
            ],
          };
        }
        return { rowCount: 1, rows: [] };
      },
      connect: async () => ({
        query: async (sql: string, values: unknown[] = []) => {
          txCalls.push({ sql, values });
          if (sql.includes("MAX(version)")) return { rows: [{ next_version: "3" }] };
          return { rowCount: 1, rows: [{ id: "job" }] };
        },
        release: () => {},
      }),
    } as unknown as Pool;
    const job = {
      name: outputCase.operation,
      data: {
        jobId: "job",
        projectId: "project",
        mediaAssetId: "asset",
        operation: outputCase.operation,
        parameters:
          outputCase.operation === "transcode"
            ? { profile: "360p", targetWidth: 640, targetHeight: 360, bitrateKbps: 800 }
            : {},
      },
    } as unknown as Job<LumenJobPayload, LumenJobResult>;
    try {
      const result = await processJob(job, db, {
        storageService: storage,
        ffmpegService: {
          extractThumbnail: async (_input: string, output: string) => {
            await writeFile(output, "thumb");
            return { width: 320, height: 180, fileSizeBytes: 5, mimeType: "image/jpeg", timestamp: 0.25 };
          },
        } as unknown as FFmpegService,
        transcodingService: {
          transcodeVideo: async ({ outputFilePath }: { outputFilePath: string }) => {
            await writeFile(outputFilePath, "video");
            return {
              width: 640,
              height: 360,
              fileSizeBytes: 5,
              mimeType: "video/mp4",
              videoCodec: "h264",
              audioCodec: "aac",
              durationSeconds: 1.5,
            };
          },
        } as unknown as TranscodingService,
      });
      assert.equal("status" in result && result.status, "completed");

      const labels = txCalls.map(({ sql }) => {
        if (sql === "BEGIN") return "begin";
        if (sql.includes("FROM media_assets WHERE id = $1 FOR UPDATE")) return "lock_asset";
        if (sql.includes("FROM processing_jobs") && sql.includes("FOR UPDATE")) return "lock_job";
        if (sql.includes("MAX(version)")) return "next_version";
        if (sql.includes("UPDATE media_outputs")) return "demote_current";
        if (sql.includes("INSERT INTO media_outputs")) return "insert_output";
        if (sql.includes("thumbnail_output_id")) return "update_thumb_meta";
        if (sql.includes("UPDATE processing_jobs") && sql.includes("SET status = 'completed'")) return "complete_job";
        if (sql.includes("UPDATE job_attempts")) return "complete_attempt";
        if (sql.includes("SET export_settled_at")) return "settle_export";
        if (sql.includes("UPDATE processing_capacity_reservations")) return "release_capacity";
        if (sql === "COMMIT") return "commit";
        return sql;
      });
      const expected = [
        "begin",
        "lock_asset",
        "lock_job",
        "next_version",
        "demote_current",
        "insert_output",
        ...(outputCase.operation === "generate_thumbnail" ? ["update_thumb_meta"] : []),
        "complete_job",
        "complete_attempt",
        ...(outputCase.processingMode === "export" ? ["settle_export"] : []),
        "release_capacity",
        "commit",
      ];
      assert.deepEqual(labels, expected);

      for (const label of ["lock_job", "complete_job"]) {
        const { sql, values } = txCalls[labels.indexOf(label)]!;
        assert.match(sql, /WHERE id = \$1 AND lease_token = \$2 AND status = 'processing' AND lease_expires_at >= clock_timestamp\(\)/);
        assert.deepEqual(values, ["job", leaseToken]);
      }

      const insertCall = txCalls.find((c) => c.sql.includes("INSERT INTO media_outputs"))!;
      if (outputCase.operation === "generate_thumbnail") {
        assert.equal(insertCall.values.length, 12);
        assert.equal(insertCall.values[4], 3);
        assert.equal(insertCall.values[6], "image/jpeg");
        assert.deepEqual(JSON.parse(String(insertCall.values[10])), {
          offset_seconds: 0.25,
          format: "jpeg",
        });
        assert.equal(insertCall.values[11], null);
        const thumbMetaCall = txCalls.find((c) => c.sql.includes("thumbnail_output_id"))!;
        assert.deepEqual(thumbMetaCall.values, ["asset", insertCall.values[0], "project"]);
      } else {
        assert.equal(insertCall.values.length, 11);
        assert.match(insertCall.sql, /'video\/mp4'/);
        assert.equal(insertCall.values[4], 3);
        assert.equal(insertCall.values[6], 5);
        assert.deepEqual(JSON.parse(String(insertCall.values[9])), {
          profile: "360p",
          video_codec: "h264",
          audio_codec: "aac",
          duration_seconds: 1.5,
          bitrate_kbps: 800,
        });
        assert.equal(insertCall.values[10], null);
      }

      const completeAttempt = txCalls.find((c) => c.sql.includes("UPDATE job_attempts"))!;
      assert.deepEqual(completeAttempt.values, ["job", 2, leaseToken]);
      const settleExport = txCalls.find((c) => c.sql.includes("SET export_settled_at"));
      if (outputCase.processingMode === "export") {
        assert.deepEqual(settleExport?.values, ["asset", "project"]);
      } else {
        assert.equal(settleExport, undefined);
      }
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  });
}

it("thumbnail cancellation during remote publication skips the completion transaction and cleans scratch", async () => {
  const directory = await mkdtemp(join(tmpdir(), "lumen-thumb-cancel-"));
  const storage = new LocalStorageService(directory);
  await storage.init();
  const projectId = randomUUID();
  const mediaAssetId = randomUUID();
  const jobId = randomUUID();
  await writeFile(storage.resolvePath("source.mp4"), "input");
  const cancellation = new AbortController();
  let dbConnected = false;
  let publisherCalled = false;
  const db = {
    query: async (sql: string) => {
      if (sql.includes("RETURNING id, project_id")) {
        return { rowCount: 1, rows: [{ id: jobId, current_attempt_number: 1 }] };
      }
      if (sql.includes("SELECT id, project_id, storage_key")) {
        return {
          rows: [{ id: mediaAssetId, project_id: projectId, storage_key: "source.mp4", duration_seconds: "1" }],
        };
      }
      return { rowCount: 1, rows: [] };
    },
    connect: async () => {
      dbConnected = true;
      throw new Error("should not connect");
    },
  } as unknown as Pool;
  const job = {
    name: "generate_thumbnail",
    data: { jobId, projectId, mediaAssetId, operation: "generate_thumbnail" },
  } as unknown as Job<LumenJobPayload, LumenJobResult>;
  try {
    await assert.rejects(
      processJob(job, db, {
        storageService: storage,
        signal: cancellation.signal,
        outputPublisher: {
          publishOutput: async () => {
            publisherCalled = true;
            cancellation.abort();
            return { tempFileConsumed: false };
          },
        },
        ffmpegService: {
          extractThumbnail: async (_input: string, output: string) => {
            await writeFile(output, "thumb");
            return { width: 320, height: 180, fileSizeBytes: 5, mimeType: "image/jpeg", timestamp: 0.25 };
          },
        } as unknown as FFmpegService,
      }),
      (err: unknown) => {
        assert.ok(err instanceof RetryProcessingError);
        assert.equal(err.message, "Thumbnail publication cancelled");
        return true;
      },
    );
    assert.equal(publisherCalled, true);
    assert.equal(dbConnected, false);
    assert.deepEqual(await readdir(storage.getTempDir()), []);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});
