import { it } from "node:test";
import assert from "node:assert/strict";
import { mkdir, mkdtemp, open, readFile, writeFile, rm, symlink } from "node:fs/promises";
import { once, type EventEmitter } from "node:events";
import { get } from "node:http";
import type { FileHandle } from "node:fs/promises";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { randomUUID } from "node:crypto";
import fp from "fastify-plugin";
import type { Pool } from "pg";
import { buildApp } from "../../app.js";
import authenticatePlugin from "../../plugins/authenticate.js";
import { mediaRoutes } from "../media/media.route.js";
import { LocalStorageService } from "../../shared/storage/local-storage.service.js";
import { hashSha256 } from "../../shared/crypto.js";
import { browserMediaRoutes } from "./browser-media.route.js";
import {
  browserToken,
  testClerkService,
  browserOrigin,
} from "./browser-test-fixtures.js";
import type { ClerkService } from "../auth/clerk.service.js";

const projectId = randomUUID();
const otherProject = randomUUID();
const assetId: string = randomUUID();
const statusUrl = `/v1/browser/media/${assetId}`;
const renditionUrl = `${statusUrl}/renditions/360p`;
const jpeg = Buffer.from([0xff, 0xd8, 0xff, 0xe0, 0x00, 0x02, 0xff, 0xd9]);
const body = {
  original_filename: "video.mp4",
  mime_type: "video/mp4",
  file_size_bytes: 32,
};

async function fixture(
  options: {
    projects?: number;
    thumbnail?: boolean;
    missingFile?: boolean;
    symlink?: boolean;
    clerkService?: ClerkService | null;
    dbError?: boolean;
  } = {},
) {
  const directory = await mkdtemp(join(tmpdir(), "lumen-browser-"));
  const storage = new LocalStorageService(directory);
  await storage.init();
  const thumbnailPath = join(directory, "thumb.jpg");
  if (!options.missingFile) await writeFile(thumbnailPath, jpeg);
  if (options.symlink)
    await symlink(thumbnailPath, join(directory, "link.jpg"));
  const now = new Date("2026-01-01T00:00:00Z");
  const asset = {
    id: assetId,
    project_id: projectId,
    status: "ready",
    original_filename: "video.mp4",
    mime_type: "video/mp4",
    file_size_bytes: "32",
    uploaded_bytes: "32",
    created_at: now,
    updated_at: now,
    transcoding_config: null as unknown,
    duration_seconds: "1.250",
    width: 640,
    height: 360,
    video_codec: "h264",
    audio_codec: "aac",
    bitrate: "1000000",
    frame_rate: "29.97",
    storage_key: "private/original.mp4",
    storage_destination_id: null as string | null,
    metadata: {
      raw_ffprobe: "private-probe",
      consumed_token_hash: "private-hash",
    } as Record<string, unknown>,
    upload_token_hash: null as string | null,
    upload_token_expires_at: now,
  };
  const assets = new Map<string, typeof asset>([[assetId, asset]]);
  const jobs: { id: string; operation: string; status: string; parameters: Record<string, unknown> }[] = [
    {
      id: "1",
      operation: "extract_metadata",
      status: "completed",
      parameters: { private: "payload" },
    },
    {
      id: "2",
      operation: "generate_thumbnail",
      status: "queued",
      parameters: { private: "payload" },
    },
  ];
  const outputs: {
    logical_key: string;
    storage_key: string;
    file_size_bytes: string;
    version: number;
    width: number | null;
    height: number | null;
    duration_seconds?: number;
    video_codec?: string;
    audio_codec?: string;
  }[] = [];
  const calls: Array<{ sql: string; values: unknown[] }> = [];
  const db = {
    connect: async () => ({ query: (sql: string, values?: unknown[]) => db.query(sql, values), release() {} }),
    query: async (sql: string, values: unknown[] = []) => {
      calls.push({ sql, values });
      if (options.dbError)
        throw new Error("private SQL password and database path");
      if (sql === "BEGIN" || sql.startsWith("SET LOCAL ") || sql === "COMMIT" || sql === "ROLLBACK")
        return { rows: [], rowCount: 0, command: sql.split(" ")[0] };
      if (sql.includes("FROM projects WHERE id = $1 FOR UPDATE"))
        return { rows: [{ id: values[0] }], rowCount: 1 };
      if (sql.includes("FROM processing_capacity_reservations"))
        return { rows: [{ active_count: 0 }], rowCount: 1 };
      if (sql.includes("INSERT INTO processing_capacity_reservations"))
        return { rows: [], rowCount: 1 };
      if (sql.includes("account_identities"))
        return {
          rows:
            values[0] === "user_unlinked"
              ? []
              : [
                  {
                    account_id:
                      values[0] === "user_other"
                        ? "other-account"
                        : "linked-account",
                  },
                ],
        };
      if (sql.includes("default_storage_destination_id")) {
        return { rows: [{ default_storage_destination_id: null }] };
      }
      if (sql.includes("FROM projects")) {
        assert.match(sql, /account_id = \$1 AND status = 'active'/);
        const id = values[0] === "other-account" ? otherProject : projectId;
        return {
          rows: Array.from({ length: options.projects ?? 1 }, (_, i) => ({
            id: i ? randomUUID() : id,
            name: "Playground",
          })),
        };
      }
      if (sql.includes("FROM api_keys"))
        return {
          rows:
            values[0] === hashSha256("legacy-key")
              ? [
                  {
                    project_id: projectId,
                    account_id: "linked-account",
                    project_name: "Playground",
                    project_status: "active",
                    api_key_id: "key",
                  },
                ]
              : [],
        };
      if (sql.includes("UPDATE api_keys")) return { rows: [] };
      if (sql.includes("INSERT INTO media_assets")) {
        assert.equal(values[1], projectId);
        const row = {
          ...asset,
          id: String(values[0]),
          status: "uploading",
          original_filename: String(values[2]),
          file_size_bytes: String(values[4]),
          uploaded_bytes: "0",
          storage_key: String(values[7]),
          storage_destination_id: String(values[9]),
          upload_token_hash: String(values[5]),
          upload_token_expires_at: new Date(Date.now() + Number(values[6]) * 1000),
        };
        assets.set(row.id, row);
        return { rows: [row] };
      }
      if (sql.includes("AS rendition_outputs")) {
        assert.match(sql, /WHERE id = \$1 AND project_id = \$2/);
        assert.match(sql, /ORDER BY j\.created_at, j\.id/);
        assert.match(sql, /j\.media_asset_id = a\.id AND j\.project_id = a\.project_id/);
        const row = assets.get(String(values[0]));
        const summary = row?.metadata.transcoding as { eligible?: unknown; skipped?: unknown } | undefined;
        return {
          rows: row && row.project_id === values[1] ? [{
            ...row,
            eligible_profiles: summary?.eligible,
            skipped_profiles: summary?.skipped ?? row.metadata.skipped_profiles,
            jobs: jobs.toSorted((a, b) => a.id.localeCompare(b.id)).map((job) => ({
              operation: job.operation,
              status: job.status,
              profile: job.parameters.profile ?? null,
            })),
            has_thumbnail: Boolean(options.thumbnail),
            rendition_outputs: outputs,
          }] : [],
        };
      }
      if (sql.includes("AS output_jobs")) {
        const row = assets.get(String(values[0]));
        return { rows: row?.project_id === values[1] ? [{
          ...row,
          output_jobs: jobs.map(job => ({ operation: job.operation, profile: job.parameters.profile ?? null, status: job.status })),
          current_output_keys: [...outputs.map(output => output.logical_key), ...(options.thumbnail ? ["thumbnail"] : [])],
        }] : [] };
      }
      if (sql.includes("FROM processing_jobs pj")) {
        assert.match(sql, /ORDER BY pj\.created_at DESC, pj\.id DESC/);
        assert.match(sql, /pj\.project_id = \$4/);
        assert.match(sql, /mo\.output_type = 'rendition'/);
        assert.equal(values[3], projectId);
        const latest = jobs.filter((job) => job.operation === "transcode" && job.parameters.profile === values[2])
          .toSorted((a, b) => b.id.localeCompare(a.id))[0];
        const output = outputs.find((entry) => entry.logical_key === values[1]);
        return { rows: latest ? [{ mime_type: "video/mp4", ...output, job_status: latest.status }] : [] };
      }
      if (sql.includes("JOIN media_assets ma")) {
        assert.match(sql, /ma.project_id = \$2/);
        const row = assets.get(String(values[0]));
        return {
          rows:
            options.thumbnail && row?.project_id === values[1]
              ? [
                  {
                    storage_key: options.symlink ? "link.jpg" : "thumb.jpg",
                    mime_type: "image/jpeg",
                    file_size_bytes: String(jpeg.length),
                  },
                ]
              : [],
        };
      }
      if (sql.includes("FROM processing_jobs")) {
        if (!sql.includes("project_id = $2")) return { rows: [] };
        assert.match(sql, /project_id = \$2/);
        return { rows: jobs };
      }
      if (sql.includes("FROM media_outputs")) return { rows: [] };
      if (sql.includes("jsonb_set")) {
        const row = assets.get(String(values[0]));
        if (!row || row.upload_token_hash !== values[1]) return { rows: [], rowCount: 0 };
        row.upload_token_hash = null;
        row.metadata.consumed_token_hash = String(values[1]);
        return { rows: [{ ...row, upload_claim_id: values[2] }], rowCount: 1 };
      }
      if (sql.includes("FROM media_assets")) {
        const row = assets.get(String(values[0]));
        if (sql.includes("project_id = $2"))
          return { rows: row?.project_id === values[1] ? [row] : [], rowCount: row?.project_id === values[1] ? 1 : 0 };
        return {
          rows: row
            ? [
                {
                  ...row,
                  upload_claim_id: row.upload_token_hash ? null : "claimed",
                  token_expired: row.upload_token_expires_at ? row.upload_token_expires_at.getTime() <= Date.now() : null,
                  consumed_token_hash: row.metadata.consumed_token_hash,
                },
              ]
            : [],
          rowCount: row ? 1 : 0,
        };
      }
      throw new Error(`Unexpected test SQL: ${sql}`);
    },
  } as unknown as Pool;
  const previous = {
    storage: process.env.STORAGE_BASE_DIR,
    backend: process.env.STORAGE_BACKEND,
    cors: process.env.CORS_ALLOWED_ORIGINS,
  };
  process.env.STORAGE_BASE_DIR = directory;
  process.env.STORAGE_BACKEND = "local";
  process.env.CORS_ALLOWED_ORIGINS = browserOrigin;
  const app = buildApp({
    skipDatabase: true,
    clerkService:
      options.clerkService === undefined
        ? testClerkService()
        : options.clerkService,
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
  app.register(mediaRoutes);
  app.register(browserMediaRoutes, { storage });
  await app.ready();
  return {
    app,
    db,
    asset,
    jobs,
    outputs,
    directory,
    calls,
    assets,
    async close() {
      await app.close();
      if (previous.storage === undefined) delete process.env.STORAGE_BASE_DIR;
      else process.env.STORAGE_BASE_DIR = previous.storage;
      if (previous.backend === undefined) delete process.env.STORAGE_BACKEND;
      else process.env.STORAGE_BACKEND = previous.backend;
      if (previous.cors === undefined) delete process.env.CORS_ALLOWED_ORIGINS;
      else process.env.CORS_ALLOWED_ORIGINS = previous.cors;
      await rm(directory, { recursive: true, force: true });
    },
  };
}

it("requires a valid, unexpired Clerk JWT on every browser media endpoint", async () => {
  const f = await fixture();
  try {
    for (const authorization of [
      undefined,
      "Bearer invalid",
      "Bearer legacy-key",
      `Bearer ${await browserToken("user_linked", true)}`,
    ]) {
      for (const [method, url] of [
        ["POST", "/v1/browser/media"],
        ["GET", `/v1/browser/media/${assetId}`],
        ["GET", `/v1/browser/media/${assetId}/thumbnail`],
        ["GET", renditionUrl],
      ] as const) {
        const response = await f.app.inject({
          method,
          url,
          ...(method === "POST" ? { payload: body } : {}),
          headers: authorization ? { authorization } : {},
        });
        assert.equal(response.statusCode, 401);
      }
    }
    assert.equal(f.calls.length, 0);
  } finally {
    await f.close();
  }
});

it("fails closed with sanitized 503 for unavailable Clerk configuration/provider on all media routes", async () => {
  for (const service of [null, testClerkService(true)]) {
    const f = await fixture({ clerkService: service });
    try {
      for (const [method, url] of [
        ["POST", "/v1/browser/media"],
        ["GET", `/v1/browser/media/${assetId}`],
        ["GET", `/v1/browser/media/${assetId}/thumbnail`],
        ["GET", renditionUrl],
      ] as const) {
        const response = await f.app.inject({
          method,
          url,
          ...(method === "POST" ? { payload: body } : {}),
          headers: { authorization: `Bearer ${await browserToken()}` },
        });
        assert.equal(response.statusCode, 503);
        assert.equal(response.json().error, "authentication_unavailable");
        assert.doesNotMatch(
          response.payload,
          /private|provider failure|clerk\.example/,
        );
      }
      assert.equal(f.calls.length, 0);
    } finally {
      await f.close();
    }
  }
});

it("does not expose database errors from media routes", async () => {
  const f = await fixture({ dbError: true });
  try {
    for (const [method, url] of [
      ["POST", "/v1/browser/media"],
      ["GET", `/v1/browser/media/${assetId}`],
      ["GET", `/v1/browser/media/${assetId}/thumbnail`],
      ["GET", renditionUrl],
    ] as const) {
      const response = await f.app.inject({
        method,
        url,
        ...(method === "POST" ? { payload: body } : {}),
        headers: { authorization: `Bearer ${await browserToken()}` },
      });
      assert.equal(response.statusCode, 500);
      assert.deepEqual(response.json(), {
        error: "internal_error",
        message: "An internal error occurred",
      });
    }
  } finally {
    await f.close();
  }
});

for (const [subject, projects, status, error] of [
  ["user_unlinked", 1, 403, "account_not_linked"],
  ["user_linked", 0, 403, "no_active_project"],
  ["user_linked", 2, 409, "project_selection_ambiguous"],
] as const) {
  it(`fails closed with ${error} on all media endpoints`, async () => {
    const f = await fixture({ projects });
    try {
      for (const [method, url] of [
        ["POST", "/v1/browser/media"],
        ["GET", `/v1/browser/media/${assetId}`],
        ["GET", `/v1/browser/media/${assetId}/thumbnail`],
        ["GET", renditionUrl],
      ] as const) {
        const response = await f.app.inject({
          method,
          url,
          ...(method === "POST" ? { payload: body } : {}),
          headers: { authorization: `Bearer ${await browserToken(subject)}` },
        });
        assert.equal(response.statusCode, status);
        assert.equal(response.json().error, error);
      }
      assert.ok(
        f.calls.every(
          (call) =>
            !/media_assets|media_outputs|processing_jobs/.test(call.sql),
        ),
      );
    } finally {
      await f.close();
    }
  });
}

it("registers using the resolved project and existing hashed single-use upload credentials", async () => {
  const f = await fixture();
  try {
    const response = await f.app.inject({
      method: "POST",
      url: "/v1/browser/media",
      headers: { authorization: `Bearer ${await browserToken()}` },
      payload: { ...body, original_filename: "private/path/video.mp4" },
    });
    assert.equal(response.statusCode, 201, response.payload);
    const registered = response.json();
    assert.equal(registered.original_filename, "video.mp4");
    assert.equal(registered.status, "uploading");
    assert.equal(registered.upload_url, `/v1/media/${registered.id}/upload`);
    assert.ok(Date.parse(registered.upload_expires_at) > Date.now());
    assert.equal(
      f.assets.get(registered.id)?.upload_token_hash,
      hashSha256(registered.upload_token),
    );
    assert.equal(registered.project_id, undefined);
    assert.equal(registered.storage_key, undefined);
    const { MediaService } = await import("../media/media.service.js");
    // The unchanged upload-token service consumes the exact credential issued above.
    const claim = new MediaService(f.db);
    assert.equal(
      (await claim.claimUploadToken(registered.id, registered.upload_token))
        .claimed,
      true,
    );
    assert.equal(f.assets.get(registered.id)?.upload_token_hash, null);
    assert.deepEqual(
      await claim.claimUploadToken(registered.id, registered.upload_token),
      { claimed: false, reason: "in_progress_or_consumed" },
    );
    assert.deepEqual(
      await claim.findAssetForUploadPreflight(registered.id, "not-the-token"),
      { claimed: false, reason: "invalid_token" },
    );
  } finally {
    await f.close();
  }
});

it("rejects client authority IDs and preserves registration MIME, size and transcoding validation", async () => {
  const f = await fixture();
  try {
    const headers = { authorization: `Bearer ${await browserToken()}` };
    for (const payload of [
      { ...body, account_id: "attacker" },
      { ...body, project_id: otherProject },
      { ...body, mime_type: "text/plain" },
      { ...body, file_size_bytes: 0 },
      { ...body, file_size_bytes: 100 * 1024 * 1024 + 1 },
      { ...body, transcoding: { profiles: ["bogus"] } },
    ]) {
      assert.equal(
        (
          await f.app.inject({
            method: "POST",
            url: "/v1/browser/media",
            headers,
            payload,
          })
        ).statusCode,
        400,
      );
    }
    assert.equal(
      (
        await f.app.inject({
          method: "POST",
          url: `/v1/browser/media?project_id=${otherProject}`,
          headers,
          payload: body,
        })
      ).statusCode,
      400,
    );
    assert.ok(
      f.calls.every((c) => !c.sql.includes("INSERT INTO media_assets")),
    );
  } finally {
    await f.close();
  }
});

it("returns a strict technical/job whitelist, not raw metadata, paths, accounts, or worker parameters", async () => {
  const f = await fixture({ thumbnail: true });
  try {
    const response = await f.app.inject({
      url: `/v1/browser/media/${assetId}`,
      headers: { authorization: `Bearer ${await browserToken()}` },
    });
    assert.equal(response.statusCode, 200, response.payload);
    const status = response.json();
    assert.deepEqual(status.technical, {
      duration_seconds: 1.25,
      width: 640,
      height: 360,
      video_codec: "h264",
      audio_codec: "aac",
      bitrate: 1000000,
      frame_rate: 29.97,
    });
    assert.equal(status.status, "ready");
    assert.deepEqual(status.processing, [
      { operation: "extract_metadata", status: "completed" },
      { operation: "generate_thumbnail", status: "queued" },
    ]);
    assert.deepEqual(status.thumbnail, {
      status: "ready",
      url: `/v1/browser/media/${assetId}/thumbnail`,
    });
    assert.doesNotMatch(
      response.payload,
      /private|metadata":|storage_key|project_id|account_id|parameters|upload_token|job_id/,
    );
    assert.equal(response.headers["cache-control"], "no-store");
    const dataQueries = f.calls.filter((c) => /media_assets|media_outputs|processing_jobs/.test(c.sql));
    assert.equal(dataQueries.length, 1);
    const query = dataQueries[0]!;
    assert.match(query.sql, /WHERE id = \$1 AND project_id = \$2/);
    assert.doesNotMatch(query.sql, /SELECT\s+(?:a\.)?metadata\b|storage_key/);
    assert.deepEqual(query.values, [assetId, projectId]);
  } finally {
    await f.close();
  }
});

it("represents absent technical metadata and unfinished/failed/cancelled jobs without fake progress", async () => {
  const f = await fixture();
  try {
    Object.assign(f.asset, {
      duration_seconds: null,
      width: null,
      height: null,
      video_codec: null,
      audio_codec: null,
      bitrate: null,
      frame_rate: null,
    });
    for (const jobState of [
      "queued",
      "processing",
      "failed",
      "cancelled",
      "completed",
    ]) {
      f.jobs[1]!.status = jobState;
      const response = await f.app.inject({
        url: `/v1/browser/media/${assetId}`,
        headers: { authorization: `Bearer ${await browserToken()}` },
      });
      assert.equal(response.statusCode, 200);
      assert.equal(
        response.json().thumbnail.status,
        jobState === "completed" ? "not_found" : jobState,
      );
      assert.ok(
        Object.values(response.json().technical).every(
          (value) => value === null,
        ),
      );
      assert.equal(response.json().progress, undefined);
    }
  } finally {
    await f.close();
  }
});

it("hides cross-project assets and thumbnails, even with injected query project IDs", async () => {
  const f = await fixture({ thumbnail: true });
  try {
    for (const suffix of ["", "/thumbnail"]) {
      const response = await f.app.inject({
        url: `/v1/browser/media/${assetId}${suffix}?project_id=${projectId}`,
        headers: {
          authorization: `Bearer ${await browserToken("user_other")}`,
        },
      });
      assert.equal(response.statusCode, 404);
      assert.doesNotMatch(response.payload, /private|storage|linked-account/);
    }
    assert.equal(
      (
        await f.app.inject({
          url: "/v1/browser/media/not-a-uuid",
          headers: { authorization: `Bearer ${await browserToken()}` },
        })
      ).statusCode,
      400,
    );
  } finally {
    await f.close();
  }
});

it("streams actual JPEG bytes only after Clerk and project authorization", async () => {
  const f = await fixture({ thumbnail: true });
  try {
    const response = await f.app.inject({
      url: `/v1/browser/media/${assetId}/thumbnail`,
      headers: { authorization: `Bearer ${await browserToken()}` },
    });
    assert.equal(response.statusCode, 200, response.payload);
    assert.equal(response.headers["content-type"], "image/jpeg");
    assert.equal(Number(response.headers["content-length"]), jpeg.length);
    assert.deepEqual(response.rawPayload, jpeg);
    assert.equal(response.headers["cache-control"], "no-store");
  } finally {
    await f.close();
  }
});

for (const options of [
  {},
  { thumbnail: true, missingFile: true },
  { thumbnail: true, symlink: true },
]) {
  it(`does not deliver missing/unfinished/unsafe thumbnail: ${JSON.stringify(options)}`, async () => {
    const f = await fixture(options);
    try {
      const response = await f.app.inject({
        url: `/v1/browser/media/${assetId}/thumbnail`,
        headers: { authorization: `Bearer ${await browserToken()}` },
      });
      assert.equal(response.statusCode, options.symlink ? 500 : 404);
      assert.doesNotMatch(
        response.payload,
        /lumen-browser|private|symlink|thumb\.jpg/,
      );
    } finally {
      await f.close();
    }
  });
}

it("preserves actual API-key registration/read routes and upload-token-only authentication", async () => {
  const f = await fixture();
  try {
    const headers = { authorization: "Bearer legacy-key" };
    const legacy = await f.app.inject({
      method: "POST",
      url: "/v1/media",
      headers,
      payload: body,
    });
    assert.equal(legacy.statusCode, 201);
    assert.equal(legacy.json().project_id, projectId);
    assert.ok(legacy.json().upload_token);
    assert.equal(
      (await f.app.inject({ url: `/v1/media/${assetId}`, headers })).statusCode,
      200,
    );
    assert.equal(
      (
        await f.app.inject({
          url: `/v1/media/${assetId}`,
          headers: { authorization: `Bearer ${await browserToken()}` },
        })
      ).statusCode,
      401,
    );
    assert.equal(
      (await f.app.inject({ url: `/v1/browser/media/${assetId}`, headers }))
        .statusCode,
      401,
    );
    for (const authorization of [
      "Bearer legacy-key",
      `Bearer ${await browserToken()}`,
      "Bearer wrong-upload-token",
    ]) {
      const upload = await f.app.inject({
        method: "PUT",
        url: `/v1/media/${legacy.json().id}/upload`,
        headers: { authorization, "content-type": "video/mp4" },
        payload: Buffer.alloc(32),
      });
      assert.equal(upload.statusCode, 401);
      assert.equal(f.assets.get(legacy.json().id)?.status, "uploading");
    }
    const mismatched = await f.app.inject({
      method: "PUT",
      url: legacy.json().upload_url,
      headers: {
        authorization: `Bearer ${legacy.json().upload_token}`,
        "content-type": "video/mp4",
      },
      payload: Buffer.alloc(16),
    });
    assert.equal(mismatched.statusCode, 400);
    assert.equal(mismatched.json().error, "content_length_mismatch");
    assert.equal(
      f.assets.get(legacy.json().id)?.upload_token_hash,
      hashSha256(legacy.json().upload_token),
    );
  } finally {
    await f.close();
  }
});

it("preserves restricted browser media CORS preflight before authentication", async () => {
  const f = await fixture();
  try {
    for (const origin of [browserOrigin, `${browserOrigin}0`]) {
      const response = await f.app.inject({
        method: "OPTIONS",
        url: "/v1/browser/media",
        headers: {
          origin,
          "access-control-request-method": "POST",
          "access-control-request-headers": "authorization,content-type",
        },
      });
      assert.equal(response.statusCode, 204);
      assert.equal(
        response.headers["access-control-allow-origin"],
        origin === browserOrigin ? origin : undefined,
      );
      assert.equal(
        response.headers["access-control-allow-credentials"],
        undefined,
      );
    }
    const rangePreflight = await f.app.inject({
      method: "OPTIONS",
      url: renditionUrl,
      headers: {
        origin: browserOrigin,
        "access-control-request-method": "GET",
        "access-control-request-headers": "authorization,range",
      },
    });
    assert.equal(rangePreflight.statusCode, 204);
    assert.equal(rangePreflight.headers["access-control-allow-origin"], browserOrigin);
    assert.match(String(rangePreflight.headers["access-control-allow-headers"]).toLowerCase(), /\brange\b/);
    assert.doesNotMatch(String(rangePreflight.headers["access-control-allow-headers"]).toLowerCase(), /x-api-key/);
    assert.equal(rangePreflight.headers["access-control-allow-credentials"], undefined);
    assert.equal(f.calls.length, 0);
  } finally {
    await f.close();
  }
});

for (const [name, config, assetState, metadataState, mode, resolution, requested, outcome] of [
  ["disabled", { enabled: false }, "ready", "completed", "disabled", "not_requested", [], undefined],
  ["empty selection", { profiles: [] }, "ready", "queued", "client_selected", "not_requested", [], undefined],
  ["awaiting upload", { profiles: ["480p", "360p"] }, "uploading", "queued", "client_selected", "awaiting_upload", ["480p", "360p"], "pending"],
  ["automatic", null, "ready", "processing", "automatic", "awaiting_metadata", ["360p", "480p", "720p", "1080p"], "pending"],
  ["metadata failure", { profiles: ["720p"] }, "ready", "failed", "client_selected", "blocked", ["720p"], "blocked"],
  ["invalid legacy configuration", { profiles: ["unknown"] }, "ready", "completed", null, "unavailable", [], undefined],
] as const) {
  it(`reports transcoding status for ${name}`, async () => {
    const f = await fixture();
    try {
      f.asset.transcoding_config = config;
      f.asset.status = assetState;
      f.jobs[0]!.status = metadataState;
      const response = await f.app.inject({
        url: statusUrl,
        headers: { authorization: `Bearer ${await browserToken()}` },
      });
      assert.equal(response.statusCode, 200, response.payload);
      assert.deepEqual(response.json().transcoding, {
        mode,
        resolution,
        requested_profiles: requested,
        profiles: requested.map((profile) => ({
          profile, outcome, job_status: null, skip_reason: null, current_output: null,
        })),
      });
    } finally {
      await f.close();
    }
  });
}

it("reports all recorded skips without returning raw messages or inventing missing skip reasons", async () => {
  const f = await fixture();
  try {
    f.asset.transcoding_config = { profiles: ["360p", "720p"] };
    const skipped = [
      { profile: "360p", reason: "SOURCE_RESOLUTION_TOO_LOW", message: "private" },
      { profile: "720p", reason: "SOURCE_ALREADY_WITHIN_PROFILE", message: "private" },
    ];
    const headers = { authorization: `Bearer ${await browserToken()}` };
    f.asset.metadata.transcoding = { eligible: [], skipped };
    const resolved = await f.app.inject({ url: statusUrl, headers });
    assert.equal(resolved.statusCode, 200, resolved.payload);
    assert.deepEqual(resolved.json().transcoding, {
      mode: "client_selected", requested_profiles: ["360p", "720p"], resolution: "resolved",
      profiles: skipped.map(({ profile, reason }) => ({
        profile, outcome: "skipped", job_status: null, skip_reason: reason, current_output: null,
      })),
    });
    f.asset.metadata.transcoding = undefined;
    f.asset.metadata.skipped_profiles = [skipped[0], { profile: "720p", reason: "private" }];
    const legacy = await f.app.inject({ url: statusUrl, headers });
    assert.equal(legacy.statusCode, 200, legacy.payload);
    assert.equal(legacy.json().transcoding.resolution, "unavailable");
    assert.deepEqual(legacy.json().transcoding.profiles, [
      resolved.json().transcoding.profiles[0],
      { profile: "720p", outcome: "unavailable", job_status: null, skip_reason: null, current_output: null },
    ]);
  } finally {
    await f.close();
  }
});

function addRendition(f: Awaited<ReturnType<typeof fixture>>, size: number, key = "rendition.mp4") {
  f.jobs.push({ id: "3", operation: "transcode", status: "completed", parameters: { profile: "360p" } });
  f.outputs.push({
    logical_key: "rendition_360p", storage_key: key, file_size_bytes: String(size),
    version: 2, width: 640, height: 360, duration_seconds: 1.25, video_codec: "h264",
  });
}

it("keeps current output separate from the latest job, including timestamp ties", async () => {
  const f = await fixture();
  try {
    f.asset.transcoding_config = { profiles: ["360p", "480p", "720p", "1080p"] };
    f.asset.metadata.transcoding = {
      eligible: ["360p", "480p", "720p", "1080p"].map((profile) => ({ profile })),
      skipped: [],
    };
    // The fixture supplies equal timestamps; the ID tie-break picks job 7, even out of input order.
    f.jobs.push({ id: "7", operation: "transcode", status: "failed", parameters: { profile: "360p" } });
    addRendition(f, 512, "private-rendition.mp4");
    f.jobs.push(
      { id: "4", operation: "transcode", status: "failed", parameters: { profile: "480p" } },
      { id: "5", operation: "transcode", status: "completed", parameters: { profile: "720p" } },
    );
    const headers = { authorization: `Bearer ${await browserToken()}` };
    const response = await f.app.inject({ url: statusUrl, headers });
    assert.equal(response.statusCode, 200, response.payload);
    assert.equal(response.json().transcoding.resolution, "resolved");
    assert.deepEqual(response.json().transcoding.profiles, [
      {
        profile: "360p", outcome: "ready", job_status: "failed", skip_reason: null,
        current_output: {
          url: renditionUrl, mime_type: "video/mp4", width: 640, height: 360,
          file_size_bytes: 512, version: 2, duration_seconds: 1.25, video_codec: "h264", audio_codec: null,
        },
      },
      { profile: "480p", outcome: "failed", job_status: "failed", skip_reason: null, current_output: null },
      { profile: "720p", outcome: "unavailable", job_status: "completed", skip_reason: null, current_output: null },
      { profile: "1080p", outcome: "unavailable", job_status: null, skip_reason: null, current_output: null },
    ]);
    assert.doesNotMatch(response.payload, /private|storage_key|job_id|project_id/);
    delete f.asset.metadata.transcoding;
    const legacy = await f.app.inject({ url: statusUrl, headers });
    assert.equal(legacy.statusCode, 200, legacy.payload);
    assert.equal(legacy.json().transcoding.resolution, "unavailable");
    assert.deepEqual(legacy.json().transcoding.profiles, response.json().transcoding.profiles);
  } finally {
    await f.close();
  }
});

it("validates browser rendition parameters and hides foreign assets like nonexistent assets", async () => {
  const f = await fixture();
  try {
    const headers = { authorization: `Bearer ${await browserToken("user_other")}` };
    for (const url of ["/v1/browser/media/not-a-uuid/renditions/360p", `${statusUrl}/renditions/not-supported`]) {
      const invalid = await f.app.inject({ url, headers });
      assert.equal(invalid.statusCode, 400);
      assert.equal(invalid.json().error, "validation_error");
      assert.equal(invalid.headers["cache-control"], "no-store");
    }
    assert.equal(f.calls.length, 0);
    addRendition(f, 32);
    const foreign = await f.app.inject({ url: `${renditionUrl}?project_id=${projectId}`, headers });
    const absent = await f.app.inject({ url: renditionUrl.replace(assetId, randomUUID()), headers });
    assert.equal(foreign.statusCode, 404);
    assert.equal(absent.statusCode, 404);
    assert.deepEqual(foreign.json(), absent.json());
    assert.equal(foreign.json().error, "asset_not_found");
    assert.ok(f.calls.every(({ sql }) => !sql.includes("media_outputs")));
  } finally {
    await f.close();
  }
});

it("distinguishes unfinished and failed renditions without a current output", async () => {
  const f = await fixture();
  try {
    const headers = { authorization: `Bearer ${await browserToken()}` };
    for (const [status, code, error] of [
      ["queued", 409, "rendition_processing"],
      ["processing", 409, "rendition_processing"],
      ["failed", 409, "rendition_failed"],
      ["cancelled", 404, "rendition_not_found"],
      ["completed", 404, "rendition_not_found"],
    ] as const) {
      f.jobs[2] = { id: "3", operation: "transcode", status, parameters: { profile: "360p" } };
      const response = await f.app.inject({ url: renditionUrl, headers });
      assert.equal(response.statusCode, code, response.payload);
      assert.equal(response.json().error, error);
      assert.equal(response.headers["cache-control"], "no-store");
    }
  } finally {
    await f.close();
  }
});

it("streams full and single byte-range MP4 responses, even after a newer job queues or fails", async () => {
  const f = await fixture();
  try {
    const bytes = await readFile("src/test/fixtures/valid_sample.mp4");
    await writeFile(join(f.directory, "rendition.mp4"), bytes);
    addRendition(f, bytes.length);
    const headers = { authorization: `Bearer ${await browserToken()}` };
    for (const status of ["queued", "processing", "failed"]) {
      f.jobs[3] = { id: "4", operation: "transcode", status, parameters: { profile: "360p" } };
      const full = await f.app.inject({ url: renditionUrl, headers });
      assert.equal(full.statusCode, 200, full.payload);
      assert.equal(full.headers["content-type"], "video/mp4");
      assert.equal(full.headers["content-length"], String(bytes.length));
      assert.equal(full.headers["cache-control"], "no-store");
      assert.equal(full.headers["accept-ranges"], "bytes");
      assert.equal(full.headers["content-range"], undefined);
      assert.deepEqual(full.rawPayload, bytes);

      const partial = await f.app.inject({
        url: renditionUrl,
        headers: { ...headers, origin: browserOrigin, range: "bytes=0-15" },
      });
      assert.equal(partial.statusCode, 206, partial.payload);
      assert.equal(partial.headers["content-type"], "video/mp4");
      assert.equal(partial.headers["content-length"], "16");
      assert.equal(partial.headers["cache-control"], "no-store");
      assert.equal(partial.headers["accept-ranges"], "bytes");
      assert.equal(partial.headers["content-range"], `bytes 0-15/${bytes.length}`);
      assert.equal(partial.headers["access-control-allow-origin"], browserOrigin);
      assert.match(String(partial.headers["access-control-expose-headers"]).toLowerCase(), /\baccept-ranges\b/);
      assert.match(String(partial.headers["access-control-expose-headers"]).toLowerCase(), /\bcontent-range\b/);
      assert.deepEqual(partial.rawPayload, bytes.subarray(0, 16));
    }

    // Open, suffix, unsatisfiable, ignored, If-Range, and HEAD checks
    const suffix = await f.app.inject({
      url: renditionUrl,
      headers: { ...headers, range: "bytes=-32" },
    });
    assert.equal(suffix.statusCode, 206);
    assert.equal(suffix.headers["content-range"], `bytes ${bytes.length - 32}-${bytes.length - 1}/${bytes.length}`);
    assert.deepEqual(suffix.rawPayload, bytes.subarray(bytes.length - 32));

    const openRange = await f.app.inject({
      url: renditionUrl,
      headers: { ...headers, range: `bytes=${bytes.length - 10}-` },
    });
    assert.equal(openRange.statusCode, 206);
    assert.equal(openRange.headers["content-range"], `bytes ${bytes.length - 10}-${bytes.length - 1}/${bytes.length}`);
    assert.deepEqual(openRange.rawPayload, bytes.subarray(bytes.length - 10));

    for (const range of [`bytes=${bytes.length}-`, "bytes=-0"]) {
      const unsatisfiable = await f.app.inject({
        url: renditionUrl,
        headers: { ...headers, range },
      });
      assert.equal(unsatisfiable.statusCode, 416, range);
      assert.equal(unsatisfiable.headers["accept-ranges"], "bytes");
      assert.equal(unsatisfiable.headers["content-range"], `bytes */${bytes.length}`);
      assert.equal(unsatisfiable.json().error, "range_not_satisfiable");
    }

    for (const extra of [
      { range: "bytes=0-1, 2-3" },
      { range: "items=0-3" },
      { range: "bytes=10-5" },
      { range: "bytes=0-15", "if-range": '"etag"' },
    ]) {
      const ignored = await f.app.inject({ url: renditionUrl, headers: { ...headers, ...extra } });
      assert.equal(ignored.statusCode, 200);
      assert.equal(ignored.headers["accept-ranges"], "bytes");
      assert.equal(ignored.headers["content-range"], undefined);
      assert.equal(ignored.headers["content-length"], String(bytes.length));
      assert.deepEqual(ignored.rawPayload, bytes);
    }

    const head = await f.app.inject({
      method: "HEAD",
      url: renditionUrl,
      headers: { ...headers, range: "bytes=0-1" },
    });
    assert.equal(head.statusCode, 200);
    assert.equal(head.headers["accept-ranges"], "bytes");
    assert.equal(head.headers["content-range"], undefined);
    assert.equal(head.headers["content-length"], String(bytes.length));
    assert.equal(head.rawPayload.length, 0);
  } finally {
    await f.close();
  }
});

for (const [name, key, code] of [
  ["missing file", "absent.mp4", 404],
  ["directory", "directory.mp4", 404],
  ["empty file", "empty.mp4", 404],
  ["size mismatch", "thumb.jpg", 404],
  ["symlink", "link.jpg", 500],
  ["escaping storage key", "../private.mp4", 500],
] as const) {
  it(`does not stream a rendition with ${name}`, async () => {
    const f = await fixture({ symlink: name === "symlink" });
    try {
      if (name === "directory") await mkdir(join(f.directory, key));
      if (name === "empty file") await writeFile(join(f.directory, key), "");
      addRendition(f, 32, key);
      const response = await f.app.inject({
        url: renditionUrl,
        headers: { authorization: `Bearer ${await browserToken()}`, range: "bytes=0-3" },
      });
      assert.equal(response.statusCode, code, response.payload);
      assert.equal(response.json().error, code === 404 ? "rendition_not_found" : "internal_error");
      assert.doesNotMatch(response.payload, /private|lumen-browser|symlink|\.mp4/);
      assert.equal(response.headers["cache-control"], "no-store");
      assert.equal(response.headers["accept-ranges"], undefined);
      assert.equal(response.headers["content-range"], undefined);
    } finally {
      await f.close();
    }
  });
}

it("closes rendition file handles after rejection, transfer, and client disconnect", { timeout: 10000 }, async (t) => {
  const f = await fixture();
  try {
    const path = join(f.directory, "rendition.mp4");
    const bytes = await readFile("src/test/fixtures/valid_sample.mp4");
    await writeFile(path, bytes);
    const sample = await open(path);
    const prototype = Object.getPrototypeOf(sample) as FileHandle;
    await sample.close();
    const original = prototype.stat;
    const handles: FileHandle[] = [];
    let failStat = false;
    t.mock.method(prototype, "stat", function (this: FileHandle) {
      handles.push(this);
      if (failStat) throw new Error("Private filesystem details");
      return original.call(this);
    });
    const headers = { authorization: `Bearer ${await browserToken()}` };
    addRendition(f, bytes.length + 1);
    assert.equal((await f.app.inject({ url: renditionUrl, headers })).statusCode, 404);
    assert.equal(handles[0]!.fd, -1);

    failStat = true;
    const failure = await f.app.inject({ url: renditionUrl, headers });
    assert.equal(failure.statusCode, 500);
    assert.equal(failure.json().error, "internal_error");
    assert.doesNotMatch(failure.payload, /filesystem details/);
    assert.equal(handles[1]!.fd, -1);
    failStat = false;

    f.outputs[0]!.file_size_bytes = String(bytes.length);
    const sent = await f.app.inject({ url: renditionUrl, headers });
    assert.equal(sent.statusCode, 200);
    if (handles[2]!.fd !== -1) await once(handles[2]! as FileHandle & EventEmitter, "close");
    assert.equal(handles[2]!.fd, -1);

    const createReadStream = prototype.createReadStream;
    let closed: Promise<unknown[]> | undefined;
    t.mock.method(prototype, "createReadStream", function (this: FileHandle, options?: Parameters<FileHandle["createReadStream"]>[0]) {
      const stream = createReadStream.call(this, { ...options, highWaterMark: 16 });
      const read = stream._read;
      // Send one chunk, then leave the stream open until the client disconnects.
      stream._read = function (size) {
        stream._read = () => {};
        return read.call(this, size);
      };
      closed = once(stream, "close");
      return stream;
    });
    const origin = await f.app.listen({ host: "127.0.0.1", port: 0 });
    await new Promise<void>((resolve, reject) => {
      const request = get(`${origin}${renditionUrl}`, { headers }, (response) => {
        response.once("error", reject);
        response.once("data", () => {
          response.destroy();
          resolve();
        });
      });
      request.once("error", reject);
      t.signal.addEventListener("abort", () => request.destroy(), { once: true });
    });
    assert.ok(closed);
    await closed;
    assert.equal(handles[3]!.fd, -1);
  } finally {
    await f.close();
  }
});
