import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { writeFileSync } from "node:fs";
import fs, { lstat, mkdir, mkdtemp, readFile, readdir, readlink, rm, symlink, utimes, writeFile } from "node:fs/promises";
import { syncBuiltinESMExports } from "node:module";
import { dirname, join } from "node:path";
import { tmpdir } from "node:os";
import { it } from "node:test";
import fp from "fastify-plugin";
import type { Pool } from "pg";
import { buildApp } from "../../app.js";
import { hashSha256 } from "../../shared/crypto.js";
import { defaultStorageService, LocalStorageService } from "../../shared/storage/local-storage.service.js";
import { mediaRoutes } from "./media.route.js";
import { MediaService } from "./media.service.js";
import { InvalidStateTransitionError } from "./media.types.js";
import { getStorageConfig, UPLOAD_FINALIZATION_ALLOWANCE_MS } from "../../config/storage.js";
import {
  createLocalOriginalUploadPublisher,
  createLocalOriginalUploadVerifier,
  expectedClaimStorageKey,
  recoverClaimedUpload,
  verifyOriginalWithIntent,
  type ClaimedUploadIntent,
  type ObjectVerificationResult,
  type OriginalUploadPublisher,
} from "./upload-publication.js";

const assetId = "01900000-0000-7000-8000-000000000001";
const projectId = "01900000-0000-7000-8000-000000000002";
const storageKey = `media/${projectId}/${assetId}/original.mp4`;
const token = "fixture-upload-token";
const bytes = Buffer.from("000000106674797069736f6d00000000", "hex");
const bytesSha256 = createHash("sha256").update(bytes).digest("hex");
const wrongBytes = Buffer.from("00000010667479706d70343200000000", "hex");
const otherSha256 = createHash("sha256").update(wrongBytes).digest("hex");

for (const invalidTempDir of [false, true]) {
  it(invalidTempDir ? "storage initialization rejects an invalid temp path without cleanup"
    : "API startup preserves old temporary files without scanning or querying ownership", async (t) => {
    const directory = await mkdtemp(join(tmpdir(), "lumen-upload-startup-"));
    const previous = process.env.STORAGE_BASE_DIR;
    process.env.STORAGE_BASE_DIR = join(directory, "storage");
    const temp = join(process.env.STORAGE_BASE_DIR, ".tmp");
    const app = buildApp({ skipDatabase: true });
    t.after(async () => {
      try {
        await app.close();
      } finally {
        if (previous === undefined) delete process.env.STORAGE_BASE_DIR;
        else process.env.STORAGE_BASE_DIR = previous;
        await rm(directory, { recursive: true, force: true });
      }
    });
    const files = [
      `${assetId}.${projectId}.upload.tmp`, `${assetId}.upload.tmp`,
      `thumb-${assetId}.tmp`, `transcode_360p-${assetId}.tmp`, "unknown.tmp",
    ];
    const outside = join(directory, "outside.tmp");
    const link = join(temp, "linked.tmp");
    if (invalidTempDir) {
      await mkdir(process.env.STORAGE_BASE_DIR);
      await writeFile(temp, "invalid temporary directory");
    } else {
      await mkdir(temp, { recursive: true });
      for (const name of files) {
        await writeFile(join(temp, name), name);
        await utimes(join(temp, name), new Date(0), new Date(0));
      }
      await writeFile(outside, "outside storage");
      await symlink(outside, link, "file");
    }
    const query = t.mock.fn(async () => { throw new Error("database unavailable"); });
    const unlink = t.mock.method(defaultStorageService, "unlinkFile");
    app.register(fp(async (server) => {
      server.decorate("db", { query } as unknown as Pool);
      server.decorate("authenticateApiKey", async () => {});
    }));
    app.register(mediaRoutes);
    const scan = t.mock.method(fs, "readdir", async () => { throw new Error("directory read unavailable"); });
    syncBuiltinESMExports();
    try {
      assert.equal(readdir, fs.readdir);
      if (invalidTempDir) {
        await assert.rejects(async () => app.ready(), { message: "Unable to initialize local media storage" });
      } else {
        await app.ready();
      }
      assert.equal(scan.mock.callCount(), 0);
      assert.equal(query.mock.callCount(), 0);
      assert.equal(unlink.mock.callCount(), 0);
    } finally {
      scan.mock.restore();
      syncBuiltinESMExports();
    }
    if (invalidTempDir) {
      assert.equal(await readFile(temp, "utf8"), "invalid temporary directory");
    } else {
      for (const name of files) {
        assert.equal(await readFile(join(temp, name), "utf8"), name);
        assert.equal((await lstat(join(temp, name))).mtimeMs, 0);
      }
      assert.equal(await readlink(link), outside);
      assert.equal(await readFile(outside, "utf8"), "outside storage");
    }
  });
}

const cases = [
  "success", "rollback", "connection", "cleanup", "lost-ack", "stale-read", "offline",
  "claim-ack", "expired-token", "expired-claim", "expired-before-commit", "stale-finalize", "stale-fail",
] as const;
for (const caseName of cases) {
  it(`original upload publication handles ${caseName} with a simulated PostgreSQL client`, async (t) => {
    const directory = await mkdtemp(join(tmpdir(), "lumen-upload-publication-"));
    const previous = process.env.STORAGE_BASE_DIR;
    process.env.STORAGE_BASE_DIR = directory;
    const app = buildApp({ skipDatabase: true });
    t.after(async () => {
      await app.close();
      if (previous === undefined) delete process.env.STORAGE_BASE_DIR;
      else process.env.STORAGE_BASE_DIR = previous;
      await rm(directory, { recursive: true, force: true });
    });
    const timerStarts = t.mock.method(globalThis, "setTimeout");
    const timerStops = t.mock.method(globalThis, "clearTimeout");
    const tempWrites = t.mock.method(defaultStorageService, "createTempWriteStream");
    const config = getStorageConfig();
    const date = new Date();
    const asset = {
      id: assetId, project_id: projectId, storage_key: storageKey,
      file_size_bytes: String(bytes.length), uploaded_bytes: String(bytes.length),
      original_filename: "test.mp4", mime_type: "video/mp4", created_at: date, updated_at: date,
      status: "uploading", upload_token_hash: hashSha256(token), consumed_token_hash: null as string | null,
      upload_claim_id: null as string | null, upload_expected_sha256: null as string | null,
      token_expired: caseName === "expired-token",
    };
    const statements: string[] = [];
    const order: string[] = [];
    const releases: boolean[] = [];
    let commits = 0;
    let failureUpdates = 0;
    const originalCommit = defaultStorageService.commitFile.bind(defaultStorageService);
    t.mock.method(defaultStorageService, "commitFile", async (source: string, key: string) => {
      order.push("publish");
      return originalCommit(source, key);
    });
    const client = {
      query: async (sql: string, parameters: unknown[] = []) => {
        statements.push(sql);
        if (sql.includes("SET status = 'ready'")) {
          assert.match(sql, /project_id = \$2/);
          assert.match(sql, /upload_claim_id = \$3::uuid/);
          assert.match(sql, /storage_key = \$4/);
          assert.match(sql, /file_size_bytes = \$5/);
          assert.match(sql, /upload_expected_sha256 = \$6/);
          assert.match(sql, /storage_destination_id IS NOT DISTINCT FROM \$7::varchar/);
          assert.match(sql, /upload_claim_deadline_at > clock_timestamp\(\)/);
          assert.match(sql, /FOR UPDATE/);
          assert.deepEqual(parameters, [
            assetId, projectId, asset.upload_claim_id, asset.storage_key, bytes.length, bytesSha256, null,
          ]);
          if (caseName === "stale-finalize") asset.upload_claim_id = projectId;
          if (caseName === "expired-claim" || parameters[2] !== asset.upload_claim_id)
            return { rowCount: 0, rows: [] };
          return { rowCount: 1, rows: [{ ...asset, status: "ready" }] };
        }
        if (sql.includes("INSERT INTO processing_jobs") && ["cleanup", "rollback", "stale-fail"].includes(caseName))
          throw new Error("injected job insert failure");
        if (sql.includes("SELECT 1 FROM media_assets") && sql.includes("upload_claim_deadline_at")) {
          assert.deepEqual(parameters, [
            assetId, projectId, asset.upload_claim_id, asset.storage_key, bytes.length, bytesSha256, null,
          ]);
          return { rowCount: caseName === "expired-before-commit" ? 0 : 1, rows: [] };
        }
        if (sql === "COMMIT") {
          commits++;
          if (caseName !== "offline") asset.status = "ready";
          if (["lost-ack", "stale-read", "offline"].includes(caseName)) throw new Error("lost COMMIT reply");
        }
        return { rowCount: 1, rows: [] };
      },
      release: (destroy: boolean) => { releases.push(destroy); },
    };
    let claimDone = false;
    const claimClient = {
      query: async (sql: string, parameters: unknown[] = []) => {
        if (sql === "BEGIN" || sql.startsWith("SET LOCAL ") || sql === "ROLLBACK")
          return { rowCount: 0, rows: [], command: sql.split(" ")[0] };
        if (sql === "COMMIT") {
          if (caseName === "claim-ack") throw new Error("lost claim acknowledgement");
          return { rowCount: 0, rows: [], command: "COMMIT" };
        }
        if (sql.includes("FROM projects WHERE id = $1 FOR UPDATE"))
          return { rowCount: 1, rows: [{ id: parameters[0] }] };
        if (sql.includes("FROM processing_capacity_reservations"))
          return { rowCount: 1, rows: [{ active_count: 0 }] };
        if (sql.includes("INSERT INTO processing_capacity_reservations"))
          return { rowCount: 1, rows: [] };
        if (sql.includes("FROM media_assets") && sql.includes("FOR UPDATE") && !sql.includes("jsonb_set"))
          return {
            rowCount: 1,
            rows: [{
              ...asset,
              upload_claim_id: asset.upload_claim_id || null,
              token_expired: caseName === "expired-token",
            }],
          };
        if (sql.includes("jsonb_set")) {
          assert.match(sql, /upload_token_expires_at > clock_timestamp\(\)/);
          assert.match(sql, /storage_key = format\('media\/%s\/%s\/uploads\/%s\/original\.mp4'/);
          assert.equal(parameters[3], config.maxUploadDurationMs + UPLOAD_FINALIZATION_ALLOWANCE_MS);
          assert.match(String(parameters[2]), /^[0-9a-f-]{36}$/);
          asset.consumed_token_hash = asset.upload_token_hash;
          asset.upload_token_hash = "";
          asset.upload_claim_id = String(parameters[2]);
          asset.storage_key = `media/${projectId}/${assetId}/uploads/${asset.upload_claim_id}/original.mp4`;
          claimDone = true;
          return { rowCount: 1, rows: [asset] };
        }
        throw new Error(`Unexpected claim query: ${sql}`);
      },
      release: () => {},
    };
    const db = {
      connect: async () => {
        if (!claimDone) {
          return claimClient;
        }
        order.push("tx-connect");
        for (const delay of [config.maxUploadDurationMs, config.uploadInactivityTimeoutMs]) {
          const started = timerStarts.mock.calls.filter((call) => call.arguments[1] === delay);
          assert.ok(started.length);
          for (const timer of started)
            assert.ok(timerStops.mock.calls.some((call) => call.arguments[0] === timer.result));
        }
        if (caseName === "connection") throw new Error("pool unavailable");
        return client;
      },
      query: async (sql: string, parameters: unknown[] = []) => {
        if (sql.includes("jsonb_set")) {
          assert.match(sql, /FOR UPDATE/);
          assert.match(sql, /upload_token_expires_at > clock_timestamp\(\)/);
          assert.match(sql, /storage_key = format\('media\/%s\/%s\/uploads\/%s\/original\.mp4'/);
          assert.equal(parameters[3], config.maxUploadDurationMs + UPLOAD_FINALIZATION_ALLOWANCE_MS);
          assert.match(String(parameters[2]), /^[0-9a-f-]{36}$/);
          asset.consumed_token_hash = asset.upload_token_hash;
          asset.upload_token_hash = "";
          asset.upload_claim_id = String(parameters[2]);
          asset.storage_key = `media/${projectId}/${assetId}/uploads/${asset.upload_claim_id}/original.mp4`;
          if (caseName === "claim-ack") throw new Error("lost claim acknowledgement");
          return { rowCount: 1, rows: [asset] };
        }
        if (sql.includes("SET upload_expected_sha256")) {
          order.push("intent");
          assert.match(sql, /FOR UPDATE/);
          assert.match(sql, /upload_claim_deadline_at > clock_timestamp\(\)/);
          assert.match(sql, /upload_expected_sha256 IS NULL/);
          assert.match(sql, /storage_destination_id IS NOT DISTINCT FROM \$7::varchar/);
          assert.deepEqual(parameters, [
            assetId, projectId, asset.upload_claim_id, asset.storage_key, bytes.length, bytesSha256, null,
          ]);
          asset.upload_expected_sha256 = String(parameters[5]);
          return {
            rowCount: 1,
            rows: [{
              id: asset.id,
              project_id: asset.project_id,
              upload_claim_id: asset.upload_claim_id,
              storage_key: asset.storage_key,
              file_size_bytes: asset.file_size_bytes,
              upload_expected_sha256: asset.upload_expected_sha256,
            }],
          };
        }
        if (sql.includes("SET status = 'failed'")) {
          assert.match(sql, /upload_claim_id IS NOT DISTINCT FROM \$2::uuid/);
          assert.match(sql, /upload_claim_deadline_at > clock_timestamp\(\)/);
          failureUpdates++;
          if (caseName === "stale-fail") asset.upload_claim_id = projectId;
          if (parameters[1] !== asset.upload_claim_id) return { rowCount: 0, rows: [] };
          asset.status = "failed";
          return { rowCount: 1, rows: [] };
        }
        if (sql.includes("SELECT status") && sql.includes("FROM media_assets")) {
          if (caseName === "offline") throw new Error("readback unavailable");
          return { rows: [{ status: caseName === "stale-read" ? "uploading" : asset.status }] };
        }
        if (sql.includes("FROM media_assets")) return { rows: [{ ...asset, output_jobs: [], current_output_keys: [] }] };
        if (sql.includes("FROM media_outputs") || sql.includes("FROM processing_jobs")) return { rows: [] };
        throw new Error("Unexpected query");
      },
    };
    app.register(fp(async (server) => {
      server.decorate("db", db as never);
      server.decorate("authenticateApiKey", async () => {});
    }));
    app.register(mediaRoutes);
    await app.ready();

    if (caseName === "cleanup") {
      const unlink = defaultStorageService.unlinkFile.bind(defaultStorageService);
      t.mock.method(defaultStorageService, "unlinkFile", async (path: string) =>
        path === defaultStorageService.resolvePath(asset.storage_key) ? false : unlink(path));
    }
    const upload = () => app.inject({
      method: "PUT", url: `/v1/media/${assetId}/upload`,
      headers: {
        authorization: `Bearer ${token}`, "content-type": "video/mp4", "content-length": String(bytes.length),
      },
      payload: bytes,
    });
    const response = await upload();
    const committed = ["success", "lost-ack", "stale-read"].includes(caseName);
    const safeFailure = ["rollback", "connection", "cleanup"].includes(caseName);
    assert.equal(response.statusCode, ["success", "lost-ack"].includes(caseName) ? 200 : caseName === "expired-token" ? 403 : 500);
    assert.equal(asset.status, committed ? "ready" : safeFailure ? "failed" : "uploading");
    assert.equal(failureUpdates, safeFailure || caseName === "stale-fail" ? 1 : 0);
    const noWriter = caseName === "claim-ack" || caseName === "expired-token";
    assert.equal(tempWrites.mock.callCount(), noWriter ? 0 : 1);
    if (!noWriter) {
      const claimName = asset.storage_key.split("/").at(-2);
      assert.equal(tempWrites.mock.calls[0]?.arguments[0], `${assetId}.${claimName}.upload.tmp`);
      assert.notEqual(asset.storage_key, storageKey);
      assert.equal(asset.upload_expected_sha256, bytesSha256);
      assert.deepEqual(order, ["intent", "publish", "tx-connect"]);
    }
    assert.deepEqual(releases, noWriter || caseName === "connection" ? [] : [false]);
    if (caseName === "rollback" || caseName === "cleanup") assert.ok(statements.includes("ROLLBACK"));
    const finalPath = join(directory, asset.storage_key);
    if ((safeFailure && caseName !== "cleanup") || noWriter)
      await assert.rejects(readFile(finalPath), { code: "ENOENT" });
    else assert.deepEqual(await readFile(finalPath), bytes);
    assert.deepEqual(await readdir(join(directory, ".tmp")), []);

    if (["lost-ack", "stale-read", "offline"].includes(caseName)) {
      const retry = await upload();
      assert.equal(retry.statusCode, 409);
      assert.equal(retry.json().error, committed ? "asset_already_uploaded" : "upload_in_progress_or_consumed");
      assert.equal(commits, 1);
      assert.deepEqual(await readFile(finalPath), bytes);
    }
    if (caseName === "claim-ack") {
      assert.equal((await upload()).statusCode, 409);
      assert.equal(tempWrites.mock.callCount(), 0);
    }
    if (["expired-claim", "expired-before-commit", "stale-finalize", "stale-fail"].includes(caseName))
      assert.equal(commits, 0);
  });
}

it("claimless internal calls can finalize or fail legacy rows only", async () => {
  let storedClaim: string | null = projectId;
  const query = async (sql: string, values: unknown[] = []) => {
    if (sql.includes("SET status = 'ready'")) {
      assert.match(sql, /upload_claim_id IS NOT DISTINCT FROM \$3::uuid/);
      assert.equal(values[2], null);
      const now = new Date();
      return { rowCount: storedClaim === null ? 1 : 0, rows: [{
        id: assetId, project_id: projectId, status: "ready",
        created_at: now, updated_at: now,
      }] };
    }
    if (sql.includes("SET status = 'failed'")) {
      assert.match(sql, /upload_claim_id IS NOT DISTINCT FROM \$2::uuid/);
      assert.equal(values[1], null);
      return { rowCount: storedClaim === null ? 1 : 0, rows: [] };
    }
    return { rowCount: 1, rows: [] };
  };
  const service = new MediaService({
    query, connect: async () => ({ query, release() {} }),
  } as unknown as Pool);
  await assert.rejects(service.finalizeUpload(assetId, bytes.length), InvalidStateTransitionError);
  assert.equal(await service.markUploadFailed(assetId), false);
  storedClaim = null;
  assert.equal(await service.markUploadFailed(projectId), true);
  assert.equal((await service.finalizeUpload(assetId, bytes.length)).status, "ready");
});

const intentCases = [
  "rejected", "ambiguous-matched", "ambiguous-null", "ambiguous-mismatch",
  "ambiguous-expired", "ambiguous-read-error",
] as const;
for (const intentCase of intentCases) {
  it(`upload route handles ${intentCase} expected checksum intent before publication`, async (t) => {
    const directory = await mkdtemp(join(tmpdir(), "lumen-upload-intent-"));
    const previous = process.env.STORAGE_BASE_DIR;
    process.env.STORAGE_BASE_DIR = directory;
    const app = buildApp({ skipDatabase: true });
    t.after(async () => {
      await app.close();
      if (previous === undefined) delete process.env.STORAGE_BASE_DIR;
      else process.env.STORAGE_BASE_DIR = previous;
      await rm(directory, { recursive: true, force: true });
    });
    const date = new Date();
    const asset = {
      id: assetId, project_id: projectId, storage_key: storageKey,
      file_size_bytes: String(bytes.length), uploaded_bytes: String(bytes.length),
      original_filename: "test.mp4", mime_type: "video/mp4", created_at: date, updated_at: date,
      status: "uploading", upload_token_hash: hashSha256(token), consumed_token_hash: null as string | null,
      upload_claim_id: null as string | null, upload_expected_sha256: null as string | null,
      token_expired: false,
    };
    let intentWrites = 0;
    let commits = 0;
    let failureUpdates = 0;
    const commitCalls = t.mock.method(defaultStorageService, "commitFile");
    const client = {
      query: async (sql: string) => {
        if (sql.includes("SET status = 'ready'")) return { rowCount: 1, rows: [{ ...asset, status: "ready" }] };
        if (sql.includes("SELECT 1 FROM media_assets")) return { rowCount: 1, rows: [] };
        if (sql === "COMMIT") {
          commits++;
          asset.status = "ready";
        }
        return { rowCount: 1, rows: [] };
      },
      release: () => {},
    };
    let claimCommitted2 = false;
    const db = {
      connect: async () => {
        if (!claimCommitted2) {
          return {
            query: async (sql: string, parameters: unknown[] = []) => {
              if (sql === "BEGIN" || sql.startsWith("SET LOCAL ") || sql === "ROLLBACK" || sql === "COMMIT") {
                if (sql === "COMMIT") claimCommitted2 = true;
                return { rowCount: 0, rows: [], command: sql.split(" ")[0] };
              }
              if (sql.includes("FROM projects WHERE id = $1 FOR UPDATE"))
                return { rowCount: 1, rows: [{ id: parameters[0] }] };
              if (sql.includes("FROM processing_capacity_reservations"))
                return { rowCount: 1, rows: [{ active_count: 0 }] };
              if (sql.includes("INSERT INTO processing_capacity_reservations"))
                return { rowCount: 1, rows: [] };
              if (sql.includes("FROM media_assets") && sql.includes("FOR UPDATE") && !sql.includes("jsonb_set"))
                return { rowCount: 1, rows: [{ ...asset, upload_claim_id: null, token_expired: false }] };
              return db.query(sql, parameters);
            },
            release: () => {},
          };
        }
        return client;
      },
      query: async (sql: string, parameters: unknown[] = []) => {
        if (sql.includes("jsonb_set")) {
          asset.consumed_token_hash = asset.upload_token_hash;
          asset.upload_token_hash = "";
          asset.upload_claim_id = String(parameters[2]);
          asset.storage_key = expectedClaimStorageKey(projectId, assetId, asset.upload_claim_id);
          return { rowCount: 1, rows: [asset] };
        }
        if (sql.includes("SET upload_expected_sha256")) {
          intentWrites++;
          if (intentCase === "rejected") return { rowCount: 0, rows: [] };
          if (intentCase === "ambiguous-matched") asset.upload_expected_sha256 = String(parameters[5]);
          if (intentCase === "ambiguous-mismatch") asset.upload_expected_sha256 = otherSha256;
          if (intentCase === "ambiguous-expired") asset.upload_expected_sha256 = String(parameters[5]);
          throw new Error("lost intent acknowledgement");
        }
        if (sql.includes("upload_expected_sha256") && sql.includes("claim_active")) {
          if (intentCase === "ambiguous-read-error") throw new Error("readback unavailable");
          return {
            rows: [{
              status: asset.status,
              upload_claim_id: asset.upload_claim_id,
              storage_key: asset.storage_key,
              file_size_bytes: asset.file_size_bytes,
              upload_expected_sha256: asset.upload_expected_sha256,
              claim_active: intentCase !== "ambiguous-expired",
            }],
          };
        }
        if (sql.includes("SET status = 'failed'")) {
          failureUpdates++;
          asset.status = "failed";
          return { rowCount: 1, rows: [] };
        }
        if (sql.includes("FROM media_assets")) {
          return { rows: [{ ...asset, output_jobs: [], current_output_keys: [] }] };
        }
        throw new Error(`Unexpected query: ${sql}`);
      },
    };
    app.register(fp(async (server) => {
      server.decorate("db", db as never);
      server.decorate("authenticateApiKey", async () => {});
    }));
    app.register(mediaRoutes);
    await app.ready();

    const upload = () => app.inject({
      method: "PUT", url: `/v1/media/${assetId}/upload`,
      headers: {
        authorization: `Bearer ${token}`, "content-type": "video/mp4", "content-length": String(bytes.length),
      },
      payload: bytes,
    });
    const response = await upload();
    const matched = intentCase === "ambiguous-matched";
    assert.equal(intentWrites, 1);
    assert.equal(failureUpdates, 0);
    assert.equal(response.statusCode, matched ? 200 : 500);
    assert.equal(commitCalls.mock.callCount(), matched ? 1 : 0);
    assert.equal(commits, matched ? 1 : 0);
    assert.equal(asset.status, matched ? "ready" : "uploading");
    const finalPath = join(directory, asset.storage_key);
    if (matched) assert.deepEqual(await readFile(finalPath), bytes);
    else await assert.rejects(readFile(finalPath), { code: "ENOENT" });
    assert.deepEqual(await readdir(join(directory, ".tmp")), []);

    if (!matched) {
      const retry = await upload();
      assert.equal(retry.statusCode, 409);
      assert.equal(intentWrites, 1);
      assert.equal(commitCalls.mock.callCount(), 0);
    }
  });
}

const ambiguousPublishCases = [
  "adopt-match", "adopt-precommit-fail", "missing", "unavailable-symlink", "size-mismatch", "checksum-mismatch",
] as const;
for (const publishCase of ambiguousPublishCases) {
  it(`ambiguous publication write handles ${publishCase} without overwriting or deleting unowned objects`, async (t) => {
    const directory = await mkdtemp(join(tmpdir(), "lumen-upload-ambiguous-"));
    const previous = process.env.STORAGE_BASE_DIR;
    process.env.STORAGE_BASE_DIR = directory;
    const outside = await mkdtemp(join(tmpdir(), "lumen-upload-outside-"));
    const app = buildApp({ skipDatabase: true });
    t.after(async () => {
      await app.close();
      if (previous === undefined) delete process.env.STORAGE_BASE_DIR;
      else process.env.STORAGE_BASE_DIR = previous;
      await rm(directory, { recursive: true, force: true });
      await rm(outside, { recursive: true, force: true });
    });
    const date = new Date();
    const asset = {
      id: assetId, project_id: projectId, storage_key: storageKey,
      file_size_bytes: String(bytes.length), uploaded_bytes: String(bytes.length),
      original_filename: "test.mp4", mime_type: "video/mp4", created_at: date, updated_at: date,
      status: "uploading", upload_token_hash: hashSha256(token), consumed_token_hash: null as string | null,
      upload_claim_id: null as string | null, upload_expected_sha256: null as string | null,
      token_expired: false,
    };
    const jobs: string[] = [];
    const outbox: string[] = [];
    let commits = 0;
    const client = {
      query: async (sql: string, parameters: unknown[] = []) => {
        if (sql.includes("SET status = 'ready'")) return { rowCount: 1, rows: [{ ...asset, status: "ready" }] };
        if (sql.includes("INSERT INTO processing_jobs")) {
          if (publishCase === "adopt-precommit-fail") throw new Error("pre-commit DB failure");
          jobs.push(String(parameters[3]));
        }
        if (sql.includes("INSERT INTO outbox_events")) outbox.push(String(parameters[1]));
        if (sql.includes("SELECT 1 FROM media_assets")) return { rowCount: 1, rows: [] };
        if (sql === "COMMIT") {
          commits++;
          asset.status = "ready";
        }
        return { rowCount: 1, rows: [] };
      },
      release: () => {},
    };
    let claimCommitted3 = false;
    const db = {
      connect: async () => {
        if (!claimCommitted3) {
          return {
            query: async (sql: string, parameters: unknown[] = []) => {
              if (sql === "BEGIN" || sql.startsWith("SET LOCAL ") || sql === "ROLLBACK" || sql === "COMMIT") {
                if (sql === "COMMIT") claimCommitted3 = true;
                return { rowCount: 0, rows: [], command: sql.split(" ")[0] };
              }
              if (sql.includes("FROM projects WHERE id = $1 FOR UPDATE"))
                return { rowCount: 1, rows: [{ id: parameters[0] }] };
              if (sql.includes("FROM processing_capacity_reservations"))
                return { rowCount: 1, rows: [{ active_count: 0 }] };
              if (sql.includes("INSERT INTO processing_capacity_reservations"))
                return { rowCount: 1, rows: [] };
              if (sql.includes("FROM media_assets") && sql.includes("FOR UPDATE") && !sql.includes("jsonb_set"))
                return { rowCount: 1, rows: [{ ...asset, upload_claim_id: null, token_expired: false }] };
              return db.query(sql, parameters);
            },
            release: () => {},
          };
        }
        return client;
      },
      query: async (sql: string, parameters: unknown[] = []) => {
        if (sql.includes("jsonb_set")) {
          asset.consumed_token_hash = asset.upload_token_hash;
          asset.upload_token_hash = "";
          asset.upload_claim_id = String(parameters[2]);
          asset.storage_key = expectedClaimStorageKey(projectId, assetId, asset.upload_claim_id);
          return { rowCount: 1, rows: [asset] };
        }
        if (sql.includes("SET upload_expected_sha256")) {
          asset.upload_expected_sha256 = String(parameters[5]);
          return {
            rowCount: 1,
            rows: [{
              id: asset.id,
              project_id: asset.project_id,
              upload_claim_id: asset.upload_claim_id,
              storage_key: asset.storage_key,
              file_size_bytes: asset.file_size_bytes,
              upload_expected_sha256: asset.upload_expected_sha256,
            }],
          };
        }
        if (sql.includes("SET status = 'failed'")) {
          asset.status = "failed";
          return { rowCount: 1, rows: [] };
        }
        if (sql.includes("SELECT status") && sql.includes("FROM media_assets")) {
          return { rows: [{ status: asset.status }] };
        }
        if (sql.includes("FROM media_assets")) {
          return { rows: [{ ...asset, output_jobs: [], current_output_keys: [] }] };
        }
        throw new Error(`Unexpected query: ${sql}`);
      },
    };
    const outsideTarget = join(outside, "target.mp4");
    t.mock.method(defaultStorageService, "commitFile", async (_source: string, key: string) => {
      const target = join(directory, key);
      await mkdir(dirname(target), { recursive: true });
      if (publishCase === "adopt-match" || publishCase === "adopt-precommit-fail") {
        await writeFile(target, bytes);
        throw Object.assign(new Error("file exists"), { code: "EEXIST" });
      }
      if (publishCase === "size-mismatch") {
        await writeFile(target, bytes.subarray(0, 8));
        throw Object.assign(new Error("file exists"), { code: "EEXIST" });
      }
      if (publishCase === "checksum-mismatch") {
        await writeFile(target, wrongBytes);
        throw Object.assign(new Error("file exists"), { code: "EEXIST" });
      }
      if (publishCase === "unavailable-symlink") {
        await writeFile(outsideTarget, bytes);
        await symlink(outsideTarget, target);
        throw new Error("ambiguous storage error");
      }
      throw new Error("ambiguous missing write");
    });

    app.register(fp(async (server) => {
      server.decorate("db", db as never);
      server.decorate("authenticateApiKey", async () => {});
    }));
    app.register(mediaRoutes);
    await app.ready();

    const upload = () => app.inject({
      method: "PUT", url: `/v1/media/${assetId}/upload`,
      headers: {
        authorization: `Bearer ${token}`, "content-type": "video/mp4", "content-length": String(bytes.length),
      },
      payload: bytes,
    });
    const response = await upload();
    const targetPath = join(directory, asset.storage_key);
    if (publishCase === "adopt-match") {
      assert.equal(response.statusCode, 200);
      assert.equal(asset.status, "ready");
      assert.equal(commits, 1);
      assert.deepEqual(jobs, ["extract_metadata", "generate_thumbnail"]);
      assert.equal(outbox.length, 2);
      assert.deepEqual(await readFile(targetPath), bytes);
    } else if (publishCase === "adopt-precommit-fail") {
      assert.equal(response.statusCode, 500);
      assert.equal(asset.status, "failed");
      assert.equal(commits, 0);
      assert.equal(jobs.length, 0);
      // Adopted object was not created by this attempt, so it must be retained.
      assert.deepEqual(await readFile(targetPath), bytes);
    } else {
      assert.equal(response.statusCode, 500);
      assert.equal(asset.status, "uploading");
      assert.equal(commits, 0);
      assert.equal(jobs.length, 0);
      if (publishCase === "size-mismatch") assert.deepEqual(await readFile(targetPath), bytes.subarray(0, 8));
      if (publishCase === "checksum-mismatch") assert.deepEqual(await readFile(targetPath), wrongBytes);
      if (publishCase === "unavailable-symlink") assert.deepEqual(await readFile(outsideTarget), bytes);
      if (publishCase === "missing") await assert.rejects(readFile(targetPath), { code: "ENOENT" });
      const retry = await upload();
      assert.equal(retry.statusCode, 409);
      assert.equal(retry.json().error, "upload_in_progress_or_consumed");
      assert.equal(commits, 0);
    }
    assert.deepEqual(await readdir(join(directory, ".tmp")), []);
  });
}

it("recoverClaimedUpload reconciles persisted intent across simulated restart without deleting or duplicating", async (t) => {
  const directory = await mkdtemp(join(tmpdir(), "lumen-upload-recovery-"));
  const outside = await mkdtemp(join(tmpdir(), "lumen-upload-recovery-outside-"));
  t.after(async () => {
    await rm(directory, { recursive: true, force: true });
    await rm(outside, { recursive: true, force: true });
  });
  const storage = new LocalStorageService(directory);
  await storage.init();
  const verifier = createLocalOriginalUploadVerifier(storage);

  const claimId = "01900000-0000-7000-8000-000000000003";
  const key = expectedClaimStorageKey(projectId, assetId, claimId);
  const fullPath = join(directory, key);
  const date = new Date();
  const makeDb = (row: {
    status: string;
    upload_claim_id: string | null;
    storage_key: string;
    file_size_bytes: string;
    upload_expected_sha256: string | null;
    claim_active: boolean;
  } | null, options?: {
    concurrentReady?: boolean;
    lostCommitAck?: boolean;
    readbackError?: boolean;
    preCommitError?: boolean;
  }) => {
    const jobs: string[] = [];
    const outbox: string[] = [];
    let commits = 0;
    const current = row ? { ...row } : null;
    const client = {
      query: async (sql: string, parameters: unknown[] = []) => {
        if (sql.includes("SET status = 'ready'")) {
          assert.deepEqual(parameters, [
            assetId, projectId, claimId, key, bytes.length, bytesSha256, null,
          ]);
          if (options?.concurrentReady && current) {
            current.status = "ready";
            return { rowCount: 0, rows: [] };
          }
          if (!current || current.status !== "uploading" || !current.claim_active ||
              current.upload_claim_id !== claimId || current.storage_key !== key ||
              current.upload_expected_sha256 !== bytesSha256) {
            return { rowCount: 0, rows: [] };
          }
          current.status = "ready";
          return {
            rowCount: 1,
            rows: [{
              id: assetId, project_id: projectId, status: "ready",
              original_filename: "test.mp4", mime_type: "video/mp4",
              file_size_bytes: String(bytes.length), uploaded_bytes: String(bytes.length),
              transcoding_config: null, created_at: date, updated_at: date,
            }],
          };
        }
        if (sql.includes("INSERT INTO processing_jobs")) {
          if (options?.preCommitError) throw new Error("pre-commit error");
          jobs.push(String(parameters[3]));
        }
        if (sql.includes("INSERT INTO outbox_events")) outbox.push(String(parameters[1]));
        if (sql.includes("SELECT 1 FROM media_assets")) return { rowCount: 1, rows: [] };
        if (sql === "COMMIT") {
          commits++;
          if (options?.lostCommitAck) throw new Error("lost COMMIT ack");
        }
        return { rowCount: 1, rows: [] };
      },
      release: () => {},
    };
    const pool = {
      connect: async () => client,
      query: async (sql: string) => {
        if (sql.includes("upload_expected_sha256") && sql.includes("claim_active")) {
          return { rows: current ? [current] : [] };
        }
        if (sql.includes("SELECT status") && sql.includes("FROM media_assets")) {
          if (options?.readbackError) throw new Error("readback unavailable");
          return { rows: current ? [{ status: current.status }] : [] };
        }
        if (sql.includes("FROM media_assets")) {
          return {
            rows: current ? [{
              id: assetId, project_id: projectId, status: current.status,
              original_filename: "test.mp4", mime_type: "video/mp4",
              file_size_bytes: String(bytes.length), uploaded_bytes: String(bytes.length),
              transcoding_config: null, metadata: null, created_at: date, updated_at: date,
              output_jobs: [], current_output_keys: [],
            }] : [],
          };
        }
        if (sql.includes("FROM media_outputs") || sql.includes("FROM processing_jobs")) return { rows: [] };
        throw new Error(`Unexpected query: ${sql}`);
      },
    } as unknown as Pool;
    return { service: new MediaService(pool), current, jobs, outbox, getCommits: () => commits };
  };

  const baseRow = {
    status: "uploading",
    upload_claim_id: claimId,
    storage_key: key,
    file_size_bytes: String(bytes.length),
    upload_expected_sha256: bytesSha256,
    claim_active: true,
  };
  const target = { projectId, assetId, claimId };

  // 1. Active claim + verified object recovers cleanly and repeats idempotently with a fresh service.
  await mkdir(dirname(fullPath), { recursive: true });
  await writeFile(fullPath, bytes);
  const firstRun = makeDb(baseRow);
  const recovered = await recoverClaimedUpload(firstRun.service, verifier, target);
  assert.equal(recovered.outcome, "recovered");
  assert.equal(firstRun.getCommits(), 1);
  assert.deepEqual(firstRun.jobs, ["extract_metadata", "generate_thumbnail"]);
  assert.equal(firstRun.outbox.length, 2);

  // Simulated restart: brand new MediaService reading committed DB state.
  const secondRun = makeDb(firstRun.current);
  const repeated = await recoverClaimedUpload(secondRun.service, verifier, target);
  assert.equal(repeated.outcome, "already_ready");
  assert.equal(secondRun.getCommits(), 0);
  assert.equal(secondRun.jobs.length, 0);

  // 2. Concurrent finalization race resolves to already_ready without duplicate jobs.
  const raceRun = makeDb(baseRow, { concurrentReady: true });
  assert.equal((await recoverClaimedUpload(raceRun.service, verifier, target)).outcome, "already_ready");
  assert.equal(raceRun.getCommits(), 0);
  assert.equal(raceRun.jobs.length, 0);

  // 3. Lost COMMIT ack confirmed ready vs unreadable readback.
  const lostAckReady = makeDb(baseRow, { lostCommitAck: true });
  assert.equal((await recoverClaimedUpload(lostAckReady.service, verifier, target)).outcome, "already_ready");
  assert.equal(lostAckReady.getCommits(), 1);
  const lostAckUnknown = makeDb(baseRow, { lostCommitAck: true, readbackError: true });
  assert.equal((await recoverClaimedUpload(lostAckUnknown.service, verifier, target)).outcome, "commit_outcome_unknown");
  assert.deepEqual(await readFile(fullPath), bytes);

  // 4. Pre-COMMIT failure retains object.
  const preCommit = makeDb(baseRow, { preCommitError: true });
  assert.equal((await recoverClaimedUpload(preCommit.service, verifier, target)).outcome, "not_committed");
  assert.deepEqual(await readFile(fullPath), bytes);

  // 5. Expired claim + verified object stays uploading and retains object.
  const expired = makeDb({ ...baseRow, claim_active: false });
  assert.equal((await recoverClaimedUpload(expired.service, verifier, target)).outcome, "expired_object_retained");
  assert.equal(expired.current?.status, "uploading");
  assert.equal(expired.getCommits(), 0);
  assert.deepEqual(await readFile(fullPath), bytes);

  // 6. Legacy claim without checksum, failed, stale, unclaimed, not found, invalid key.
  assert.equal((await recoverClaimedUpload(makeDb({ ...baseRow, upload_expected_sha256: null }).service, verifier, target)).outcome, "missing_expected_checksum");
  assert.equal((await recoverClaimedUpload(makeDb({ ...baseRow, status: "failed" }).service, verifier, target)).outcome, "already_failed");
  assert.equal((await recoverClaimedUpload(makeDb({ ...baseRow, upload_claim_id: projectId }).service, verifier, target)).outcome, "stale_claim");
  assert.equal((await recoverClaimedUpload(makeDb({ ...baseRow, upload_claim_id: null }).service, verifier, target)).outcome, "unclaimed");
  assert.equal((await recoverClaimedUpload(makeDb(null).service, verifier, target)).outcome, "not_found");
  assert.equal((await recoverClaimedUpload(makeDb({ ...baseRow, storage_key: storageKey }).service, verifier, target)).outcome, "invalid_intent");
  assert.equal((await recoverClaimedUpload(firstRun.service, verifier, { ...target, claimId: "invalid" })).outcome, "invalid_intent");

  // 7. Mismatch, missing, and symlink cases never delete objects for active or expired claims.
  await writeFile(fullPath, wrongBytes);
  assert.equal((await recoverClaimedUpload(makeDb(baseRow).service, verifier, target)).outcome, "object_mismatch");
  assert.equal((await recoverClaimedUpload(makeDb({ ...baseRow, claim_active: false }).service, verifier, target)).outcome, "expired_object_mismatch");
  assert.deepEqual(await readFile(fullPath), wrongBytes);

  await rm(fullPath);
  assert.equal((await recoverClaimedUpload(makeDb(baseRow).service, verifier, target)).outcome, "object_missing");
  assert.equal((await recoverClaimedUpload(makeDb({ ...baseRow, claim_active: false }).service, verifier, target)).outcome, "expired_object_missing");

  const outsideFile = join(outside, "target.mp4");
  await writeFile(outsideFile, bytes);
  await symlink(outsideFile, fullPath);
  assert.equal((await recoverClaimedUpload(makeDb(baseRow).service, verifier, target)).outcome, "object_unavailable");
  assert.equal((await recoverClaimedUpload(makeDb({ ...baseRow, claim_active: false }).service, verifier, target)).outcome, "expired_object_unavailable");
  assert.deepEqual(await readFile(outsideFile), bytes);
});

it("finalizeClaimedUpload rejects invalid intent before connecting", async () => {
  let connects = 0;
  const service = new MediaService({
    connect: async () => {
      connects++;
      throw new Error("should not connect");
    },
  } as unknown as Pool);
  const badIntent: ClaimedUploadIntent = {
    assetId,
    projectId,
    claimId: projectId,
    storageKey,
    fileSizeBytes: bytes.length,
    expectedSha256: bytesSha256,
  };
  await assert.rejects(service.finalizeClaimedUpload(badIntent), InvalidStateTransitionError);
  assert.equal(connects, 0);
});

it("aborts before recording intent or publishing if the staged temp file fails verification", async (t) => {
  const directory = await mkdtemp(join(tmpdir(), "lumen-upload-temp-verify-"));
  const previous = process.env.STORAGE_BASE_DIR;
  process.env.STORAGE_BASE_DIR = directory;
  const app = buildApp({ skipDatabase: true });
  t.after(async () => {
    await app.close();
    if (previous === undefined) delete process.env.STORAGE_BASE_DIR;
    else process.env.STORAGE_BASE_DIR = previous;
    await rm(directory, { recursive: true, force: true });
  });
  const date = new Date();
  const asset = {
    id: assetId, project_id: projectId, storage_key: storageKey,
    file_size_bytes: String(bytes.length), uploaded_bytes: String(bytes.length),
    original_filename: "test.mp4", mime_type: "video/mp4", created_at: date, updated_at: date,
    status: "uploading", upload_token_hash: hashSha256(token), consumed_token_hash: null as string | null,
    upload_claim_id: null as string | null, upload_expected_sha256: null as string | null,
    token_expired: false,
  };
  let intentWrites = 0;
  let failureUpdates = 0;
  const commitCalls = t.mock.method(defaultStorageService, "commitFile");
  const originalCreateTemp = defaultStorageService.createTempWriteStream.bind(defaultStorageService);
  t.mock.method(defaultStorageService, "createTempWriteStream", (name: string) => {
    const created = originalCreateTemp(name);
    created.writeStream.once("close", () => {
      // Deterministically corrupt the staged temp file before verification runs.
      writeFileSync(created.tempFilePath, wrongBytes);
    });
    return created;
  });
  let claimCommitted4 = false;
  const db = {
    connect: async () => {
      if (!claimCommitted4) {
        return {
          query: async (sql: string, parameters: unknown[] = []) => {
            if (sql === "BEGIN" || sql.startsWith("SET LOCAL ") || sql === "ROLLBACK" || sql === "COMMIT") {
              if (sql === "COMMIT") claimCommitted4 = true;
              return { rowCount: 0, rows: [], command: sql.split(" ")[0] };
            }
            if (sql.includes("FROM projects WHERE id = $1 FOR UPDATE"))
              return { rowCount: 1, rows: [{ id: parameters[0] }] };
            if (sql.includes("FROM processing_capacity_reservations"))
              return { rowCount: 1, rows: [{ active_count: 0 }] };
            if (sql.includes("INSERT INTO processing_capacity_reservations"))
              return { rowCount: 1, rows: [] };
            if (sql.includes("FROM media_assets") && sql.includes("FOR UPDATE") && !sql.includes("jsonb_set"))
              return { rowCount: 1, rows: [{ ...asset, upload_claim_id: null, token_expired: false }] };
            return db.query(sql, parameters);
          },
          release: () => {},
        };
      }
      throw new Error("should not start finalization tx");
    },
    query: async (sql: string, parameters: unknown[] = []) => {
      if (sql.includes("jsonb_set")) {
        asset.consumed_token_hash = asset.upload_token_hash;
        asset.upload_token_hash = "";
        asset.upload_claim_id = String(parameters[2]);
        asset.storage_key = expectedClaimStorageKey(projectId, assetId, asset.upload_claim_id);
        return { rowCount: 1, rows: [asset] };
      }
      if (sql.includes("SET upload_expected_sha256")) {
        intentWrites++;
        return { rowCount: 1, rows: [] };
      }
      if (sql.includes("SET status = 'failed'")) {
        failureUpdates++;
        asset.status = "failed";
        return { rowCount: 1, rows: [] };
      }
      if (sql.includes("FROM media_assets")) return { rows: [{ ...asset, output_jobs: [], current_output_keys: [] }] };
      throw new Error(`Unexpected query: ${sql}`);
    },
  };
  app.register(fp(async (server) => {
    server.decorate("db", db as never);
    server.decorate("authenticateApiKey", async () => {});
  }));
  app.register(mediaRoutes);
  await app.ready();

  const response = await app.inject({
    method: "PUT", url: `/v1/media/${assetId}/upload`,
    headers: {
      authorization: `Bearer ${token}`, "content-type": "video/mp4", "content-length": String(bytes.length),
    },
    payload: bytes,
  });
  assert.equal(response.statusCode, 500);
  assert.equal(intentWrites, 0);
  assert.equal(commitCalls.mock.callCount(), 0);
  assert.equal(failureUpdates, 1);
  assert.equal(asset.status, "failed");
  await assert.rejects(readFile(join(directory, asset.storage_key)), { code: "ENOENT" });
  assert.deepEqual(await readdir(join(directory, ".tmp")), []);
});

const adapterCases = [
  "remote-success",
  "remote-precommit-retain",
  "remote-adopt-match",
  "remote-adopt-precommit-retain",
  "remote-checksum-unavailable",
  "remote-verify-throw",
  "remote-forged-match-checksum",
  "remote-forged-match-size",
] as const;

for (const adapterCase of adapterCases) {
  it(`upload route supports injected OriginalUploadPublisher for ${adapterCase}`, async (t) => {
    const directory = await mkdtemp(join(tmpdir(), "lumen-upload-adapter-"));
    const previous = process.env.STORAGE_BASE_DIR;
    process.env.STORAGE_BASE_DIR = directory;
    const app = buildApp({ skipDatabase: true });
    t.after(async () => {
      await app.close();
      if (previous === undefined) delete process.env.STORAGE_BASE_DIR;
      else process.env.STORAGE_BASE_DIR = previous;
      await rm(directory, { recursive: true, force: true });
    });

    const date = new Date();
    const asset = {
      id: assetId, project_id: projectId, storage_key: storageKey,
      file_size_bytes: String(bytes.length), uploaded_bytes: String(bytes.length),
      original_filename: "test.mp4", mime_type: "video/mp4", created_at: date, updated_at: date,
      status: "uploading", upload_token_hash: hashSha256(token), consumed_token_hash: null as string | null,
      upload_claim_id: null as string | null, upload_expected_sha256: null as string | null,
      token_expired: false,
    };
    const order: string[] = [];
    let publishedBytes: Buffer | undefined;
    const publicationTimeoutMs = 80_000;
    let commits = 0;
    let failureUpdates = 0;
    let verifyCalls = 0;
    const localCommit = t.mock.method(defaultStorageService, "commitFile");

    const client = {
      query: async (sql: string) => {
        if (sql.includes("SET status = 'ready'")) return { rowCount: 1, rows: [{ ...asset, status: "ready" }] };
        if (sql.includes("INSERT INTO processing_jobs")) {
          if (adapterCase === "remote-precommit-retain" || adapterCase === "remote-adopt-precommit-retain") {
            throw new Error("pre-commit failure");
          }
        }
        if (sql.includes("SELECT 1 FROM media_assets")) return { rowCount: 1, rows: [] };
        if (sql === "COMMIT") {
          commits++;
          asset.status = "ready";
        }
        return { rowCount: 1, rows: [] };
      },
      release: () => {},
    };
    let claimCommitted5 = false;
    const db = {
      connect: async () => {
        if (!claimCommitted5) {
          return {
            query: async (sql: string, parameters: unknown[] = []) => {
              if (sql === "BEGIN" || sql.startsWith("SET LOCAL ") || sql === "ROLLBACK" || sql === "COMMIT") {
                if (sql === "COMMIT") claimCommitted5 = true;
                return { rowCount: 0, rows: [], command: sql.split(" ")[0] };
              }
              if (sql.includes("FROM projects WHERE id = $1 FOR UPDATE"))
                return { rowCount: 1, rows: [{ id: parameters[0] }] };
              if (sql.includes("FROM processing_capacity_reservations"))
                return { rowCount: 1, rows: [{ active_count: 0 }] };
              if (sql.includes("INSERT INTO processing_capacity_reservations"))
                return { rowCount: 1, rows: [] };
              if (sql.includes("FROM media_assets") && sql.includes("FOR UPDATE") && !sql.includes("jsonb_set"))
                return { rowCount: 1, rows: [{ ...asset, upload_claim_id: null, token_expired: false }] };
              return db.query(sql, parameters);
            },
            release: () => {},
          };
        }
        order.push("tx-connect");
        return client;
      },
      query: async (sql: string, parameters: unknown[] = []) => {
        if (sql.includes("jsonb_set")) {
          assert.equal(
            parameters[3],
            getStorageConfig().maxUploadDurationMs + UPLOAD_FINALIZATION_ALLOWANCE_MS + publicationTimeoutMs,
          );
          asset.consumed_token_hash = asset.upload_token_hash;
          asset.upload_token_hash = "";
          asset.upload_claim_id = String(parameters[2]);
          asset.storage_key = expectedClaimStorageKey(projectId, assetId, asset.upload_claim_id);
          return { rowCount: 1, rows: [asset] };
        }
        if (sql.includes("SET upload_expected_sha256")) {
          order.push("intent");
          asset.upload_expected_sha256 = String(parameters[5]);
          return {
            rowCount: 1,
            rows: [{
              id: asset.id,
              project_id: asset.project_id,
              upload_claim_id: asset.upload_claim_id,
              storage_key: asset.storage_key,
              file_size_bytes: asset.file_size_bytes,
              upload_expected_sha256: asset.upload_expected_sha256,
            }],
          };
        }
        if (sql.includes("SET status = 'failed'")) {
          failureUpdates++;
          asset.status = "failed";
          return { rowCount: 1, rows: [] };
        }
        if (sql.includes("FROM media_assets")) {
          return { rows: [{ ...asset, output_jobs: [], current_output_keys: [] }] };
        }
        throw new Error(`Unexpected query: ${sql}`);
      },
    };

    const publisher: OriginalUploadPublisher = {
      async publishOriginal(tempFilePath, intent) {
        order.push("publish");
        assert.equal(intent.storageKey, asset.storage_key);
        assert.equal(intent.fileSizeBytes, bytes.length);
        assert.equal(intent.expectedSha256, bytesSha256);
        publishedBytes = await readFile(tempFilePath);
        if (adapterCase === "remote-success" || adapterCase === "remote-precommit-retain") {
          // Simulate S3 PutObject: reads local scratch file without removing it.
          return { tempFileConsumed: false };
        }
        throw new Error("simulated PreconditionFailed or ambiguous transport error");
      },
      async verifyOriginal(intent): Promise<ObjectVerificationResult> {
        verifyCalls++;
        assert.equal(intent.storageKey, asset.storage_key);
        if (adapterCase === "remote-verify-throw") throw new Error("HeadObject network error");
        if (adapterCase === "remote-checksum-unavailable") {
          return { status: "unavailable", reason: "checksum_unavailable" };
        }
        if (adapterCase === "remote-forged-match-checksum") {
          return { status: "matched", sizeBytes: bytes.length, sha256: bytesSha256.toUpperCase() };
        }
        if (adapterCase === "remote-forged-match-size") {
          return { status: "matched", sizeBytes: bytes.length - 1, sha256: bytesSha256 };
        }
        return { status: "matched", sizeBytes: bytes.length, sha256: bytesSha256 };
      },
      // Omit removeUncommittedOriginal to model immutable durable storage.
    };

    app.register(fp(async (server) => {
      server.decorate("db", db as never);
      server.decorate("authenticateApiKey", async () => {});
    }));
    app.register(mediaRoutes, { originalPublisher: publisher, publicationTimeoutMs });
    await app.ready();

    const response = await app.inject({
      method: "PUT", url: `/v1/media/${assetId}/upload`,
      headers: {
        authorization: `Bearer ${token}`, "content-type": "video/mp4", "content-length": String(bytes.length),
      },
      payload: bytes,
    });

    assert.equal(localCommit.mock.callCount(), 0);
    assert.deepEqual(publishedBytes, bytes);
    // Temp file must be removed in finally even when tempFileConsumed is false.
    assert.deepEqual(await readdir(join(directory, ".tmp")), []);
    // Local durable destination was never created.
    await assert.rejects(readFile(join(directory, asset.storage_key)), { code: "ENOENT" });

    if (adapterCase === "remote-success") {
      assert.equal(response.statusCode, 200);
      assert.equal(asset.status, "ready");
      assert.equal(commits, 1);
      assert.equal(verifyCalls, 0);
      assert.equal(failureUpdates, 0);
      assert.deepEqual(order, ["intent", "publish", "tx-connect"]);
    } else if (adapterCase === "remote-adopt-match") {
      assert.equal(response.statusCode, 200);
      assert.equal(asset.status, "ready");
      assert.equal(commits, 1);
      assert.equal(verifyCalls, 1);
      assert.equal(failureUpdates, 0);
    } else if (adapterCase === "remote-precommit-retain" || adapterCase === "remote-adopt-precommit-retain") {
      assert.equal(response.statusCode, 500);
      assert.equal(asset.status, "failed");
      assert.equal(commits, 0);
      assert.equal(failureUpdates, 1);
    } else {
      assert.equal(response.statusCode, 500);
      assert.equal(asset.status, "uploading");
      assert.equal(commits, 0);
      assert.equal(verifyCalls, 1);
      assert.equal(failureUpdates, 0);
    }
  });
}

it("verifyOriginalWithIntent and local adapter fail closed on invalid intents and ambiguous readbacks", async () => {
  const claimId = "01900000-0000-7000-8000-000000000003";
  const intent: ClaimedUploadIntent = {
    assetId,
    projectId,
    claimId,
    storageKey: expectedClaimStorageKey(projectId, assetId, claimId),
    fileSizeBytes: bytes.length,
    expectedSha256: bytesSha256,
  };
  const badIntent: ClaimedUploadIntent = { ...intent, storageKey };
  let storageCalls = 0;
  const localPublisher = createLocalOriginalUploadPublisher({
    commitFile: async () => { storageCalls++; },
    resolvePath: () => { storageCalls++; throw new Error("unexpected"); },
    unlinkFile: async () => { storageCalls++; return true; },
  });
  await assert.rejects(localPublisher.publishOriginal("tmp", badIntent), /Invalid claimed upload intent/);
  assert.deepEqual(await localPublisher.verifyOriginal(badIntent), {
    status: "unavailable",
    reason: "security_violation",
  });
  assert.equal(await localPublisher.removeUncommittedOriginal?.(badIntent), false);
  assert.equal(storageCalls, 0);

  assert.deepEqual(
    await verifyOriginalWithIntent(
      { async verifyOriginal() { throw new Error("boom"); } },
      intent,
    ),
    { status: "unavailable", reason: "io_error" },
  );
  assert.deepEqual(
    await verifyOriginalWithIntent(
      { async verifyOriginal() { return { status: "matched", sizeBytes: bytes.length, sha256: "not-hex" }; } },
      intent,
    ),
    { status: "mismatch", reason: "checksum_mismatch" },
  );
  assert.deepEqual(
    await verifyOriginalWithIntent(
      { async verifyOriginal() { return { status: "matched", sizeBytes: bytes.length, sha256: otherSha256 }; } },
      intent,
    ),
    { status: "mismatch", reason: "checksum_mismatch" },
  );
  assert.deepEqual(
    await verifyOriginalWithIntent(
      { async verifyOriginal() { return { status: "matched", sizeBytes: bytes.length + 1, sha256: bytesSha256 }; } },
      intent,
    ),
    { status: "mismatch", reason: "size_mismatch" },
  );
  assert.deepEqual(
    await verifyOriginalWithIntent(
      { async verifyOriginal() { return { status: "unavailable", reason: "checksum_unavailable" }; } },
      intent,
    ),
    { status: "unavailable", reason: "checksum_unavailable" },
  );
});
