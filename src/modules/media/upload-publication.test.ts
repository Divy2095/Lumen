import assert from "node:assert/strict";
import { mkdtemp, readFile, readdir, rm } from "node:fs/promises";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { it } from "node:test";
import fp from "fastify-plugin";
import { buildApp } from "../../app.js";
import { hashSha256 } from "../../shared/crypto.js";
import { defaultStorageService } from "../../shared/storage/local-storage.service.js";
import { mediaRoutes } from "./media.route.js";

const assetId = "01900000-0000-7000-8000-000000000001";
const projectId = "01900000-0000-7000-8000-000000000002";
const storageKey = `media/${projectId}/${assetId}/original.mp4`;
const token = "fixture-upload-token";
const bytes = Buffer.from("000000106674797069736f6d00000000", "hex");

type Boundary = "success" | "rollback" | "connection" | "cleanup" | "lost-ack" | "stale-read" | "offline";

for (const boundary of ["success", "rollback", "connection", "cleanup", "lost-ack", "stale-read", "offline"] as const) {
  it(`original upload publication handles ${boundary} with a simulated PostgreSQL client`, async (t) => {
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
    const caseName: Boundary = boundary;
    const date = new Date();
    const asset = {
      id: assetId, project_id: projectId, storage_key: storageKey,
      file_size_bytes: String(bytes.length), uploaded_bytes: String(bytes.length),
      original_filename: "test.mp4", mime_type: "video/mp4", created_at: date, updated_at: date,
      status: "uploading", upload_token_hash: hashSha256(token), consumed_token_hash: null as string | null,
    };
    const statements: string[] = [];
    const releases: boolean[] = [];
    let commits = 0;
    let failureUpdates = 0;
    const client = {
      query: async (sql: string) => {
        statements.push(sql);
        if (sql.includes("SET status = 'ready'")) return { rowCount: 1, rows: [{ ...asset, status: "ready" }] };
        if (sql.includes("INSERT INTO processing_jobs") && ["cleanup", "rollback"].includes(caseName))
          throw new Error("injected job insert failure");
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
        if (caseName === "connection") throw new Error("pool unavailable");
        return client;
      },
      query: async (sql: string) => {
        if (sql.includes("jsonb_set")) {
          asset.consumed_token_hash = asset.upload_token_hash;
          asset.upload_token_hash = "";
          return { rowCount: 1, rows: [asset] };
        }
        if (sql.includes("SET status = 'failed'")) {
          failureUpdates++;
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
        path === defaultStorageService.resolvePath(storageKey) ? false : unlink(path));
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
    assert.equal(response.statusCode, ["success", "lost-ack"].includes(caseName) ? 200 : 500);
    assert.equal(asset.status, committed ? "ready" : safeFailure ? "failed" : "uploading");
    assert.equal(failureUpdates, safeFailure ? 1 : 0);
    assert.deepEqual(releases, caseName === "connection" ? [] : [false]);
    if (caseName === "rollback" || caseName === "cleanup") assert.ok(statements.includes("ROLLBACK"));
    const finalPath = join(directory, storageKey);
    if (safeFailure && caseName !== "cleanup") await assert.rejects(readFile(finalPath), { code: "ENOENT" });
    else assert.deepEqual(await readFile(finalPath), bytes);
    assert.deepEqual(await readdir(join(directory, ".tmp")), []);

    if (["lost-ack", "stale-read", "offline"].includes(caseName)) {
      const retry = await upload();
      assert.equal(retry.statusCode, 409);
      assert.equal(retry.json().error, committed ? "asset_already_uploaded" : "upload_in_progress_or_consumed");
      assert.equal(commits, 1);
      assert.deepEqual(await readFile(finalPath), bytes);
    }
  });
}
