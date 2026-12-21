import assert from "node:assert/strict";
import { mkdtemp, readFile, readdir, rm } from "node:fs/promises";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { it } from "node:test";
import fp from "fastify-plugin";
import type { Pool } from "pg";
import { buildApp } from "../../app.js";
import { hashSha256 } from "../../shared/crypto.js";
import { defaultStorageService } from "../../shared/storage/local-storage.service.js";
import { mediaRoutes } from "./media.route.js";
import { MediaService } from "./media.service.js";
import { InvalidStateTransitionError } from "./media.types.js";
import { getStorageConfig, UPLOAD_FINALIZATION_ALLOWANCE_MS } from "../../config/storage.js";

const assetId = "01900000-0000-7000-8000-000000000001";
const projectId = "01900000-0000-7000-8000-000000000002";
const storageKey = `media/${projectId}/${assetId}/original.mp4`;
const token = "fixture-upload-token";
const bytes = Buffer.from("000000106674797069736f6d00000000", "hex");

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
      upload_claim_id: null as string | null, token_expired: caseName === "expired-token",
    };
    const statements: string[] = [];
    const releases: boolean[] = [];
    let commits = 0;
    let failureUpdates = 0;
    const client = {
      query: async (sql: string, parameters: unknown[] = []) => {
        statements.push(sql);
        if (sql.includes("SET status = 'ready'")) {
          assert.match(sql, /upload_claim_id IS NOT DISTINCT FROM \$3::uuid/);
          assert.match(sql, /upload_claim_deadline_at > clock_timestamp\(\)/);
          assert.match(sql, /FOR UPDATE/);
          assert.deepEqual(parameters, [assetId, bytes.length, asset.upload_claim_id]);
          if (caseName === "stale-finalize") asset.upload_claim_id = projectId;
          if (caseName === "expired-claim" || parameters[2] !== asset.upload_claim_id)
            return { rowCount: 0, rows: [] };
          return { rowCount: 1, rows: [{ ...asset, status: "ready" }] };
        }
        if (sql.includes("INSERT INTO processing_jobs") && ["cleanup", "rollback", "stale-fail"].includes(caseName))
          throw new Error("injected job insert failure");
        if (sql.includes("SELECT 1 FROM media_assets") && sql.includes("upload_claim_deadline_at")) {
          assert.deepEqual(parameters, [assetId, asset.upload_claim_id]);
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
    const db = {
      connect: async () => {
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
        if (sql.includes("FROM media_assets")) return { rows: [asset] };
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
    }
    assert.deepEqual(releases, noWriter || caseName === "connection" ? [] : [false]);
    if (caseName === "rollback" || caseName === "cleanup") assert.ok(statements.includes("ROLLBACK"));
    const finalPath = join(directory, asset.storage_key);
    if ((safeFailure && caseName !== "cleanup") || noWriter || ["expired-claim", "stale-finalize"].includes(caseName))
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
