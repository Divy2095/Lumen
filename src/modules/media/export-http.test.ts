import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { mkdir, mkdtemp, open, rm, writeFile, type FileHandle } from "node:fs/promises";
import { get } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { it } from "node:test";
import fp from "fastify-plugin";
import type { Pool } from "pg";
import { buildApp } from "../../app.js";
import authenticatePlugin from "../../plugins/authenticate.js";
import { hashSha256 } from "../../shared/crypto.js";
import { LocalStorageService } from "../../shared/storage/local-storage.service.js";
import { browserMediaRoutes } from "../browser/browser-media.route.js";
import {
  browserToken,
  testClerkService,
} from "../browser/browser-test-fixtures.js";
import { dashboardRoutes } from "../browser/dashboard.route.js";
import { mediaRoutes } from "./media.route.js";

const jpeg = Buffer.from([0xff, 0xd8, 0xff, 0xe0, 0x00, 0x02, 0xff, 0xd9]);
const mp4 = Buffer.from("00000018667479706d703432000000006d70343269736f6d", "hex");

interface AssetRecord {
  id: string;
  project_id: string;
  status: string;
  processing_mode: "hosted" | "export";
  original_filename: string;
  mime_type: string;
  file_size_bytes: string;
  uploaded_bytes: string;
  storage_key: string;
  storage_destination_id: string;
  transcoding_config: unknown;
  metadata: Record<string, unknown>;
  duration_seconds: string | null;
  width: number | null;
  height: number | null;
  video_codec: string | null;
  audio_codec: string | null;
  bitrate: string | null;
  frame_rate: string | null;
  created_at: Date;
  updated_at: Date;
  export_settled_at: Date | null;
  export_expires_at: Date | null;
  export_expired_at: Date | null;
  export_original_deleted_at: Date | null;
  export_outputs_deleted_at: Date | null;
}

interface OutputRecord {
  id: string;
  media_asset_id: string;
  output_type: "thumbnail" | "rendition";
  logical_key: string;
  version: number;
  is_current: boolean;
  storage_key: string;
  storage_destination_id: string;
  mime_type: string;
  file_size_bytes: string;
  width: number | null;
  height: number | null;
  metadata: Record<string, unknown>;
  export_confirmed_at: Date | null;
  created_at: Date;
}

interface JobRecord {
  id: string;
  media_asset_id: string;
  project_id: string;
  operation: "extract_metadata" | "generate_thumbnail" | "transcode";
  status: string;
  parameters: Record<string, unknown>;
  completed_at: Date | null;
}

async function createExportHttpFixture() {
  const dir = await mkdtemp(join(tmpdir(), "lumen-export-http-"));
  const previousStorage = process.env.STORAGE_BASE_DIR;
  const previousBackend = process.env.STORAGE_BACKEND;
  process.env.STORAGE_BASE_DIR = dir;
  process.env.STORAGE_BACKEND = "local";

  const storage = new LocalStorageService(dir);
  await storage.init();

  const accountId = randomUUID();
  const projectId = randomUUID();
  const otherProjectId = randomUUID();
  const projectState = {
    id: projectId,
    account_id: accountId,
    name: "Export Pilot",
    status: "active",
    processing_mode: "hosted" as "hosted" | "export",
  };
  const otherProjectState = {
    id: otherProjectId,
    account_id: randomUUID(),
    name: "Other Project",
    status: "active",
    processing_mode: "hosted" as "hosted" | "export",
  };

  const assets = new Map<string, AssetRecord>();
  const outputs: OutputRecord[] = [];
  const jobs: JobRecord[] = [];

  const computeEffectiveClock = (asset: AssetRecord) => {
    const assetJobs = jobs.filter((j) => j.media_asset_id === asset.id);
    const hasMeta = assetJobs.some((j) => j.operation === "extract_metadata");
    const hasThumb = assetJobs.some((j) => j.operation === "generate_thumbnail");
    const hasOutstanding = assetJobs.some(
      (j) => j.status === "queued" || j.status === "processing",
    );
    let effectiveSettled = asset.export_settled_at;
    if (
      !effectiveSettled &&
      asset.processing_mode === "export" &&
      asset.status === "ready" &&
      hasMeta &&
      hasThumb &&
      !hasOutstanding
    ) {
      const timestamps = assetJobs.map((j) => (j.completed_at ?? asset.created_at).getTime());
      effectiveSettled = new Date(Math.max(...timestamps));
    }
    const effectiveExpires = effectiveSettled
      ? new Date(effectiveSettled.getTime() + 24 * 3600_000)
      : null;
    const isExpired =
      asset.processing_mode === "export" &&
      (asset.export_expired_at !== null ||
        (effectiveExpires !== null && effectiveExpires.getTime() <= Date.now()));
    return {
      effective_settled_at: effectiveSettled,
      effective_expires_at: effectiveExpires,
      export_is_expired: isExpired,
    };
  };

  const db = {
    query: async (sql: string, values: unknown[] = []) => {
      if (sql.includes("FROM api_keys")) {
        const hash = String(values[0]);
        if (hash === hashSha256("owner-key")) {
          return {
            rows: [
              {
                project_id: projectState.id,
                account_id: projectState.account_id,
                project_name: projectState.name,
                project_status: projectState.status,
                api_key_id: "key-owner",
              },
            ],
          };
        }
        if (hash === hashSha256("other-key")) {
          return {
            rows: [
              {
                project_id: otherProjectState.id,
                account_id: otherProjectState.account_id,
                project_name: otherProjectState.name,
                project_status: otherProjectState.status,
                api_key_id: "key-other",
              },
            ],
          };
        }
        return { rows: [] };
      }
      if (sql.includes("UPDATE api_keys")) return { rowCount: 1, rows: [] };
      if (sql.includes("account_identities")) {
        return {
          rows:
            values[0] === "user_linked"
              ? [{ account_id: accountId }]
              : values[0] === "user_other"
                ? [{ account_id: otherProjectState.account_id }]
                : [],
        };
      }
      if (sql.includes("SELECT id, name, status, processing_mode FROM projects")) {
        const p =
          values[0] === projectId
            ? projectState
            : values[0] === otherProjectId
              ? otherProjectState
              : null;
        return { rows: p ? [p] : [] };
      }
      if (sql.includes("UPDATE projects") && sql.includes("SET processing_mode")) {
        const target =
          values[0] === projectId
            ? projectState
            : values[0] === otherProjectId
              ? otherProjectState
              : null;
        if (!target || target.status !== "active") return { rows: [] };
        if (values.length === 3 && target.account_id !== values[1]) return { rows: [] };
        target.processing_mode = values[values.length - 1] as "hosted" | "export";
        return { rows: [{ ...target }] };
      }
      if (sql.includes("FROM projects") && sql.includes("account_id = $1")) {
        const list = [projectState, otherProjectState].filter(
          (p) => p.account_id === values[0] && p.status === "active",
        );
        return { rows: list };
      }
      if (sql.includes("SELECT default_storage_destination_id FROM projects")) {
        const p = values[0] === projectId ? projectState : otherProjectState;
        return {
          rows: [{ default_storage_destination_id: null }],
        };
      }
      if (sql.includes("INSERT INTO media_assets")) {
        const p = values[1] === projectId ? projectState : otherProjectState;
        const now = new Date();
        const row: AssetRecord = {
          id: String(values[0]),
          project_id: String(values[1]),
          original_filename: String(values[2]),
          mime_type: String(values[3]),
          file_size_bytes: String(values[4]),
          uploaded_bytes: "0",
          storage_key: String(values[7]),
          transcoding_config: values[8] ? JSON.parse(String(values[8])) : null,
          storage_destination_id: String(values[9]),
          processing_mode: p.processing_mode,
          status: "uploading",
          metadata: {},
          duration_seconds: null,
          width: null,
          height: null,
          video_codec: null,
          audio_codec: null,
          bitrate: null,
          frame_rate: null,
          created_at: now,
          updated_at: now,
          export_settled_at: null,
          export_expires_at: null,
          export_expired_at: null,
          export_original_deleted_at: null,
          export_outputs_deleted_at: null,
        };
        assets.set(row.id, row);
        return { rows: [{ ...row, upload_token_expires_at: new Date(Date.now() + 3600_000) }] };
      }

      if (sql.includes("AS rendition_outputs")) {
        const asset = assets.get(String(values[0]));
        if (!asset || asset.project_id !== values[1]) return { rows: [] };
        const clock = computeEffectiveClock(asset);
        const assetJobs = jobs.filter((j) => j.media_asset_id === asset.id);
        const thumb = outputs.find(
          (o) => o.media_asset_id === asset.id && o.output_type === "thumbnail" && o.is_current,
        );
        const renditions = outputs.filter(
          (o) => o.media_asset_id === asset.id && o.output_type === "rendition" && o.is_current,
        );
        const summary = asset.metadata.transcoding as
          | { eligible?: unknown; skipped?: unknown }
          | undefined;
        return {
          rows: [
            {
              ...asset,
              ...clock,
              eligible_profiles: summary?.eligible,
              skipped_profiles: summary?.skipped ?? asset.metadata.skipped_profiles,
              jobs: assetJobs.map((j) => ({
                operation: j.operation,
                status: j.status,
                profile: (j.parameters.profile as string | undefined) ?? null,
              })),
              has_thumbnail: Boolean(thumb),
              thumbnail_output: thumb
                ? {
                    output_id: thumb.id,
                    version: thumb.version,
                    confirmed_at: thumb.export_confirmed_at,
                  }
                : null,
              rendition_outputs: renditions.map((r) => ({
                output_id: r.id,
                logical_key: r.logical_key,
                width: r.width,
                height: r.height,
                file_size_bytes: r.file_size_bytes,
                version: r.version,
                confirmed_at: r.export_confirmed_at,
                duration_seconds: r.metadata.duration_seconds,
                video_codec: r.metadata.video_codec,
                audio_codec: r.metadata.audio_codec,
              })),
            },
          ],
        };
      }

      if (sql.includes("AS output_jobs")) {
        const asset = assets.get(String(values[0]));
        if (!asset || asset.project_id !== values[1]) return { rows: [] };
        const clock = computeEffectiveClock(asset);
        const assetJobs = jobs.filter((j) => j.media_asset_id === asset.id);
        const currentOutputs = outputs.filter(
          (o) => o.media_asset_id === asset.id && o.is_current,
        );
        return {
          rows: [
            {
              ...asset,
              ...clock,
              output_jobs: assetJobs.map((j) => ({
                operation: j.operation,
                profile: (j.parameters.profile as string | undefined) ?? null,
                status: j.status,
              })),
              current_output_keys: currentOutputs.map((o) =>
                o.output_type === "thumbnail" ? "thumbnail" : o.logical_key,
              ),
            },
          ],
        };
      }

      if (sql.includes("FROM processing_jobs pj")) {
        const asset = assets.get(String(values[0]));
        if (!asset || asset.project_id !== values[3]) return { rows: [] };
        const job = jobs.findLast(
          (j) =>
            j.media_asset_id === values[0] &&
            j.project_id === values[3] &&
            j.operation === "transcode" &&
            j.parameters.profile === values[2],
        );
        if (!job) return { rows: [] };
        const out = outputs.find(
          (o) =>
            o.media_asset_id === values[0] &&
            o.logical_key === values[1] &&
            o.output_type === "rendition" &&
            o.is_current,
        );
        return {
          rows: [
            {
              storage_key: out?.storage_key ?? null,
              storage_destination_id: null,
              mime_type: out?.mime_type ?? null,
              file_size_bytes: out?.file_size_bytes ?? null,
              width: out?.width ?? null,
              height: out?.height ?? null,
              version: out?.version ?? null,
              job_status: job.status,
              processing_mode: asset.processing_mode,
              ...computeEffectiveClock(asset),
            },
          ],
        };
      }

      if (sql.includes("output_type = 'thumbnail' AND is_current = true")) {
        const thumb = outputs.find(
          (o) =>
            o.media_asset_id === values[0] &&
            o.output_type === "thumbnail" &&
            o.is_current,
        );
        return { rows: thumb ? [thumb] : [] };
      }

      if (sql.includes("operation = 'generate_thumbnail'") && sql.includes("LIMIT 1")) {
        const j = jobs.findLast(
          (row) => row.media_asset_id === values[0] && row.operation === "generate_thumbnail",
        );
        return { rows: j ? [j] : [] };
      }

      if (sql.includes("operation = 'transcode'") && sql.includes("ORDER BY created_at ASC")) {
        return {
          rows: jobs.filter(
            (row) => row.media_asset_id === values[0] && row.operation === "transcode",
          ),
        };
      }

      if (sql.includes("output_type = 'rendition' AND is_current = true")) {
        return {
          rows: outputs.filter(
            (o) =>
              o.media_asset_id === values[0] &&
              o.output_type === "rendition" &&
              o.is_current,
          ),
        };
      }

      if (sql.includes("JOIN media_assets ma") && sql.includes("mo.output_type = 'thumbnail'")) {
        const asset = assets.get(String(values[0]));
        if (!asset || asset.project_id !== values[1]) return { rows: [] };
        const thumb = outputs.find(
          (o) => o.media_asset_id === asset.id && o.output_type === "thumbnail" && o.is_current,
        );
        if (!thumb) return { rows: [] };
        return {
          rows: [
            {
              storage_key: thumb.storage_key,
              storage_destination_id: null,
              mime_type: thumb.mime_type,
              file_size_bytes: thumb.file_size_bytes,
              processing_mode: asset.processing_mode,
              ...computeEffectiveClock(asset),
            },
          ],
        };
      }

      if (sql.includes("SELECT id FROM media_assets")) {
        const asset = assets.get(String(values[0]));
        return { rows: asset && asset.project_id === values[1] ? [{ id: asset.id }] : [] };
      }

      if (sql.includes("FROM media_outputs") && sql.includes("version = $3")) {
        const out = outputs.find(
          (o) =>
            o.id === values[0] &&
            o.media_asset_id === values[1] &&
            o.version === values[2],
        );
        return { rows: out ? [out] : [] };
      }

      if (sql.includes("UPDATE media_outputs mo") && sql.includes("SET export_confirmed_at")) {
        const asset = assets.get(String(values[0]));
        if (!asset || asset.project_id !== values[1] || asset.processing_mode !== "export") {
          return { rows: [] };
        }
        const clock = computeEffectiveClock(asset);
        const out = outputs.find(
          (o) =>
            o.id === values[2] &&
            o.media_asset_id === asset.id &&
            o.version === values[3],
        );
        if (!out) return { rows: [] };
        if (!out.export_confirmed_at && clock.export_is_expired) return { rows: [] };
        out.export_confirmed_at ??= new Date();
        return {
          rows: [
            {
              id: out.id,
              output_type: out.output_type,
              logical_key: out.logical_key,
              version: out.version,
              export_confirmed_at: out.export_confirmed_at,
              effective_expires_at: clock.effective_expires_at,
            },
          ],
        };
      }

      if (sql.includes("FROM media_assets ma") && sql.includes("ma.id = $1 AND ma.project_id = $2")) {
        const asset = assets.get(String(values[0]));
        if (!asset || asset.project_id !== values[1]) return { rows: [] };
        return {
          rows: [
            {
              processing_mode: asset.processing_mode,
              ...computeEffectiveClock(asset),
            },
          ],
        };
      }

      if (sql.includes("FROM media_assets a") && sql.includes("WHERE a.id = $1 AND a.project_id = $2")) {
        const asset = assets.get(String(values[0]));
        if (!asset || asset.project_id !== values[1]) return { rows: [] };
        return {
          rows: [
            {
              id: asset.id,
              processing_mode: asset.processing_mode,
              ...computeEffectiveClock(asset),
            },
          ],
        };
      }

      throw new Error(`Unhandled SQL in export HTTP fixture: ${sql}`);
    },
  };

  const app = buildApp({
    skipDatabase: true,
    logger: false,
    clerkService: testClerkService(),
  });
  app.register(
    fp(
      async (server) => {
        server.decorate("db", db as unknown as Pool);
      },
      { name: "database" },
    ),
  );
  app.register(authenticatePlugin);
  app.register(mediaRoutes);
  app.register(browserMediaRoutes);
  app.register(dashboardRoutes, { target: { database: "lumen", role: "lumen" } });
  await app.ready();

  return {
    app,
    dir,
    storage,
    projectId,
    projectState,
    assets,
    outputs,
    jobs,
    async writeOutputFile(storageKey: string, bytes: Buffer) {
      const fullPath = storage.resolvePath(storageKey);
      await mkdir(join(fullPath, ".."), { recursive: true });
      await writeFile(fullPath, bytes);
    },
    async close() {
      await app.close();
      if (previousStorage === undefined) delete process.env.STORAGE_BASE_DIR;
      else process.env.STORAGE_BASE_DIR = previousStorage;
      if (previousBackend === undefined) delete process.env.STORAGE_BACKEND;
      else process.env.STORAGE_BACKEND = previousBackend;
      await rm(dir, { recursive: true, force: true });
    },
  };
}

it("opts project into export mode, pins immutable asset mode, supports immediate downloads + idempotent confirmation, and enforces DB-authoritative 410 expiration", async () => {
  const f = await createExportHttpFixture();
  try {
    const ownerHeaders = { authorization: "Bearer owner-key" };
    const otherHeaders = { authorization: "Bearer other-key" };

    // 1. Project defaults to hosted
    const initialProject = await f.app.inject({ url: "/v1/project", headers: ownerHeaders });
    assert.equal(initialProject.statusCode, 200);
    assert.equal(initialProject.json().processing_mode, "hosted");
    assert.equal(initialProject.headers["cache-control"], "no-store");

    // Register a hosted asset before opting in
    const hostedReg = await f.app.inject({
      method: "POST",
      url: "/v1/media",
      headers: ownerHeaders,
      payload: {
        original_filename: "hosted.mp4",
        mime_type: "video/mp4",
        file_size_bytes: mp4.length,
      },
    });
    assert.equal(hostedReg.statusCode, 201);
    const hostedId = hostedReg.json().id as string;
    assert.equal(hostedReg.json().processing_mode, "hosted");

    // Media API keys cannot mutate project processing_mode via /v1/project or dashboard routes
    assert.equal(
      (
        await f.app.inject({
          method: "PATCH",
          url: "/v1/project",
          headers: ownerHeaders,
          payload: { processing_mode: "export" },
        })
      ).statusCode,
      404,
    );
    assert.equal(f.projectState.processing_mode, "hosted");
    assert.equal(
      (
        await f.app.inject({
          method: "PATCH",
          url: `/v1/browser/dashboard/projects/${f.projectId}/processing-mode`,
          headers: ownerHeaders,
          payload: { processing_mode: "export" },
        })
      ).statusCode,
      401,
    );
    assert.equal(f.projectState.processing_mode, "hosted");

    // Clerk dashboard opt-in enforces account ownership and input validation
    const clerkHeaders = { authorization: `Bearer ${await browserToken("user_linked")}` };
    const otherClerkHeaders = { authorization: `Bearer ${await browserToken("user_other")}` };
    assert.equal(
      (
        await f.app.inject({
          method: "PATCH",
          url: `/v1/browser/dashboard/projects/${f.projectId}/processing-mode`,
          headers: otherClerkHeaders,
          payload: { processing_mode: "export" },
        })
      ).statusCode,
      404,
    );
    assert.equal(
      (
        await f.app.inject({
          method: "PATCH",
          url: `/v1/browser/dashboard/projects/${f.projectId}/processing-mode`,
          headers: clerkHeaders,
          payload: { processing_mode: "invalid" },
        })
      ).statusCode,
      400,
    );
    assert.equal(
      (
        await f.app.inject({
          method: "PATCH",
          url: `/v1/browser/dashboard/projects/${f.projectId}/processing-mode`,
          payload: { processing_mode: "export" },
        })
      ).statusCode,
      401,
    );
    f.projectState.status = "deletion_pending";
    assert.equal(
      (
        await f.app.inject({
          method: "PATCH",
          url: `/v1/browser/dashboard/projects/${f.projectId}/processing-mode`,
          headers: clerkHeaders,
          payload: { processing_mode: "export" },
        })
      ).statusCode,
      404,
    );
    f.projectState.status = "active";
    const optedIn = await f.app.inject({
      method: "PATCH",
      url: `/v1/browser/dashboard/projects/${f.projectId}/processing-mode`,
      headers: clerkHeaders,
      payload: { processing_mode: "export" },
    });
    assert.equal(optedIn.statusCode, 200);
    assert.equal(optedIn.headers["cache-control"], "no-store");
    assert.equal(optedIn.json().processing_mode, "export");

    // Read-only API-key GET /v1/project reflects updated processing_mode
    const inspectedAfterOptIn = await f.app.inject({ url: "/v1/project", headers: ownerHeaders });
    assert.equal(inspectedAfterOptIn.statusCode, 200);
    assert.equal(inspectedAfterOptIn.json().processing_mode, "export");

    // Register an export asset (pinned to export)
    const exportReg = await f.app.inject({
      method: "POST",
      url: "/v1/media",
      headers: ownerHeaders,
      payload: {
        original_filename: "lesson.mp4",
        mime_type: "video/mp4",
        file_size_bytes: mp4.length,
        transcoding: { profiles: ["360p", "720p"] },
      },
    });
    assert.equal(exportReg.statusCode, 201);
    const exportId = exportReg.json().id as string;
    assert.equal(exportReg.json().processing_mode, "export");

    // Toggling project back to hosted via Clerk dashboard does NOT mutate already-registered export asset
    const reverted = await f.app.inject({
      method: "PATCH",
      url: `/v1/browser/dashboard/projects/${f.projectId}/processing-mode`,
      headers: clerkHeaders,
      payload: { processing_mode: "hosted" },
    });
    assert.equal(reverted.statusCode, 200);
    assert.equal(reverted.json().processing_mode, "hosted");
    assert.equal(f.assets.get(exportId)!.processing_mode, "export");
    assert.equal(f.assets.get(hostedId)!.processing_mode, "hosted");

    // Simulate upload finalized + thumbnail & 360p ready while 720p is still processing
    const exportAsset = f.assets.get(exportId)!;
    exportAsset.status = "ready";
    exportAsset.uploaded_bytes = String(mp4.length);
    exportAsset.width = 1280;
    exportAsset.height = 720;
    exportAsset.duration_seconds = "4.000";
    exportAsset.video_codec = "h264";
    exportAsset.audio_codec = "aac";
    exportAsset.metadata = {
      transcoding: {
        mode: "client_selected",
        eligible: [{ profile: "360p" }],
        skipped: [
          {
            profile: "720p",
            reason: "SOURCE_ALREADY_WITHIN_PROFILE",
            message: "fits",
          },
        ],
      },
    };

    const thumbOutId = randomUUID();
    const rendOutId = randomUUID();
    const thumbKey = `media/${f.projectId}/${exportId}/thumbnails/thumbnail_default_${thumbOutId}.jpg`;
    const rendKey = `media/${f.projectId}/${exportId}/renditions/rendition_360p_${rendOutId}.mp4`;
    await f.writeOutputFile(thumbKey, jpeg);
    await f.writeOutputFile(rendKey, mp4);

    f.jobs.push(
      {
        id: randomUUID(),
        media_asset_id: exportId,
        project_id: f.projectId,
        operation: "extract_metadata",
        status: "completed",
        parameters: {},
        completed_at: new Date(),
      },
      {
        id: randomUUID(),
        media_asset_id: exportId,
        project_id: f.projectId,
        operation: "generate_thumbnail",
        status: "completed",
        parameters: {},
        completed_at: new Date(),
      },
      {
        id: randomUUID(),
        media_asset_id: exportId,
        project_id: f.projectId,
        operation: "transcode",
        status: "processing",
        parameters: { profile: "360p", targetWidth: 640, targetHeight: 360 },
        completed_at: null,
      },
    );
    f.outputs.push({
      id: thumbOutId,
      media_asset_id: exportId,
      output_type: "thumbnail",
      logical_key: "thumbnail_default",
      version: 1,
      is_current: true,
      storage_key: thumbKey,
      storage_destination_id: "local-main",
      mime_type: "image/jpeg",
      file_size_bytes: String(jpeg.length),
      width: 640,
      height: 360,
      metadata: {},
      export_confirmed_at: null,
      created_at: new Date(),
    });

    // Ready thumbnail is downloadable immediately before 360p finishes, with private, no-store cache header
    const earlyThumb = await f.app.inject({
      url: `/v1/media/${exportId}/thumbnail`,
      headers: ownerHeaders,
    });
    assert.equal(earlyThumb.statusCode, 200);
    assert.equal(earlyThumb.headers["cache-control"], "private, no-store");
    assert.deepEqual(earlyThumb.rawPayload, jpeg);

    // Status shows export.state === "pending" while 360p is processing
    const pendingStatus = await f.app.inject({
      url: `/v1/media/${exportId}`,
      headers: ownerHeaders,
    });
    assert.equal(pendingStatus.statusCode, 200);
    assert.equal(pendingStatus.json().export.state, "pending");
    assert.equal(pendingStatus.json().output_status.thumbnail.output_id, thumbOutId);
    assert.equal(pendingStatus.json().output_status.thumbnail.version, 1);

    // Confirm thumbnail before settlement (idempotent, never starts/shortens window)
    const confirm1 = await f.app.inject({
      method: "POST",
      url: `/v1/media/${exportId}/export/confirm`,
      headers: ownerHeaders,
      payload: { output_id: thumbOutId, version: 1 },
    });
    assert.equal(confirm1.statusCode, 200);
    const confirmedAt1 = confirm1.json().confirmed_at;
    assert.equal(confirm1.json().expires_at, null);

    // Replay returns exact same confirmed_at
    const confirm2 = await f.app.inject({
      method: "POST",
      url: `/v1/media/${exportId}/export/confirm`,
      headers: ownerHeaders,
      payload: { output_id: thumbOutId, version: 1 },
    });
    assert.equal(confirm2.statusCode, 200);
    assert.equal(confirm2.json().confirmed_at, confirmedAt1);

    // Wrong version / cross-project / hosted asset confirmation rejected
    assert.equal(
      (
        await f.app.inject({
          method: "POST",
          url: `/v1/media/${exportId}/export/confirm`,
          headers: ownerHeaders,
          payload: { output_id: thumbOutId, version: 2 },
        })
      ).statusCode,
      404,
    );
    assert.equal(
      (
        await f.app.inject({
          method: "POST",
          url: `/v1/media/${exportId}/export/confirm`,
          headers: otherHeaders,
          payload: { output_id: thumbOutId, version: 1 },
        })
      ).statusCode,
      404,
    );
    assert.equal(
      (
        await f.app.inject({
          method: "POST",
          url: `/v1/media/${hostedId}/export/confirm`,
          headers: ownerHeaders,
          payload: { output_id: thumbOutId, version: 1 },
        })
      ).statusCode,
      409,
    );

    // Confirmed thumbnail is NOT hidden early
    assert.equal(
      (
        await f.app.inject({
          url: `/v1/media/${exportId}/thumbnail`,
          headers: ownerHeaders,
        })
      ).statusCode,
      200,
    );

    // Now finish 360p (leaving export_settled_at NULL to verify DB-derived clock when sweeper/hook missed)
    const transcodeJob = f.jobs.find((j) => j.operation === "transcode")!;
    transcodeJob.status = "completed";
    transcodeJob.completed_at = new Date();
    f.outputs.push({
      id: rendOutId,
      media_asset_id: exportId,
      output_type: "rendition",
      logical_key: "rendition_360p",
      version: 1,
      is_current: true,
      storage_key: rendKey,
      storage_destination_id: "local-main",
      mime_type: "video/mp4",
      file_size_bytes: String(mp4.length),
      width: 640,
      height: 360,
      metadata: { duration_seconds: 4, video_codec: "h264", audio_codec: "aac" },
      export_confirmed_at: null,
      created_at: new Date(),
    });

    const activeRendition = await f.app.inject({
      url: `/v1/media/${exportId}/renditions/360p`,
      headers: ownerHeaders,
    });
    assert.equal(activeRendition.statusCode, 200, activeRendition.payload);
    assert.equal(activeRendition.headers["cache-control"], "private, no-store");
    assert.deepEqual(activeRendition.rawPayload, mp4);

    // Simulate >24h elapsed with sweeper offline (export_expired_at still NULL!)
    const expiredSettled = new Date(Date.now() - 25 * 3600_000);
    for (const j of f.jobs) j.completed_at = expiredSettled;

    // Both API and Browser downloads return 410 Gone immediately
    for (const [url, headers] of [
      [`/v1/media/${exportId}/thumbnail`, ownerHeaders],
      [`/v1/media/${exportId}/renditions/360p`, ownerHeaders],
      [`/v1/browser/media/${exportId}/thumbnail`, clerkHeaders],
      [`/v1/browser/media/${exportId}/renditions/360p`, clerkHeaders],
    ] as const) {
      const res = await f.app.inject({ url, headers });
      assert.equal(res.statusCode, 410, url);
      assert.equal(res.json().error, "export_expired");
    }

    // Unconfirmed rendition confirmation after deadline returns 410 Gone
    const expiredConfirm = await f.app.inject({
      method: "POST",
      url: `/v1/media/${exportId}/export/confirm`,
      headers: ownerHeaders,
      payload: { output_id: rendOutId, version: 1 },
    });
    assert.equal(expiredConfirm.statusCode, 410);
    assert.equal(expiredConfirm.json().error, "export_expired");

    // Status preserves technical metadata, skipped outcomes, and output metadata while omitting download URLs
    const apiExpired = await f.app.inject({
      url: `/v1/media/${exportId}`,
      headers: ownerHeaders,
    });
    assert.equal(apiExpired.statusCode, 200);
    const apiBody = apiExpired.json();
    assert.equal(apiBody.export.state, "expired");
    assert.equal(apiBody.width, undefined); // API MediaAssetPublic doesn't expose top-level width; metadata is on outputs
    assert.equal(apiBody.thumbnail.status, "expired");
    assert.equal(apiBody.thumbnail.url, undefined);
    assert.equal(apiBody.thumbnail.output_id, thumbOutId);
    assert.equal(apiBody.thumbnail.confirmed_at, confirmedAt1);
    assert.equal(apiBody.output_status.thumbnail.state, "expired");
    assert.equal(apiBody.output_status.renditions[0].state, "expired");
    assert.equal(apiBody.output_status.renditions[0].url, undefined);
    assert.equal(apiBody.output_status.renditions[1].state, "skipped");

    const browserExpired = await f.app.inject({
      url: `/v1/browser/media/${exportId}`,
      headers: clerkHeaders,
    });
    assert.equal(browserExpired.statusCode, 200);
    const browserBody = browserExpired.json();
    assert.equal(browserBody.processing_mode, "export");
    assert.equal(browserBody.export.state, "expired");
    assert.equal(browserBody.technical.width, 1280);
    assert.equal(browserBody.thumbnail.status, "expired");
    assert.equal(browserBody.thumbnail.url, undefined);
    assert.equal(browserBody.transcoding.profiles[0].outcome, "expired");
    assert.equal(browserBody.transcoding.profiles[0].current_output.url, null);
    assert.equal(browserBody.transcoding.profiles[0].current_output.file_size_bytes, mp4.length);
    assert.equal(browserBody.transcoding.profiles[1].outcome, "skipped");
  } finally {
    await f.close();
  }
});

it("allows an in-flight export stream opened before the deadline to finish outside DB locks while gating new reads", { timeout: 10000 }, async (t) => {
  const f = await createExportHttpFixture();
  try {
    const assetId = randomUUID();
    const outId = randomUUID();
    const key = `media/${f.projectId}/${assetId}/renditions/rendition_360p_${outId}.mp4`;
    await f.writeOutputFile(key, mp4);

    const settledSoon = new Date(Date.now() - 23 * 3600_000);
    f.assets.set(assetId, {
      id: assetId,
      project_id: f.projectId,
      status: "ready",
      processing_mode: "export",
      original_filename: "stream.mp4",
      mime_type: "video/mp4",
      file_size_bytes: String(mp4.length),
      uploaded_bytes: String(mp4.length),
      storage_key: `media/${f.projectId}/${assetId}/uploads/${randomUUID()}/original.mp4`,
      storage_destination_id: "local-main",
      transcoding_config: { profiles: ["360p"] },
      metadata: {},
      duration_seconds: "2.000",
      width: 640,
      height: 360,
      video_codec: "h264",
      audio_codec: "aac",
      bitrate: "800000",
      frame_rate: "30.00",
      created_at: settledSoon,
      updated_at: settledSoon,
      export_settled_at: settledSoon,
      export_expires_at: new Date(settledSoon.getTime() + 24 * 3600_000),
      export_expired_at: null,
      export_original_deleted_at: settledSoon,
      export_outputs_deleted_at: null,
    });
    f.jobs.push({
      id: randomUUID(),
      media_asset_id: assetId,
      project_id: f.projectId,
      operation: "transcode",
      status: "completed",
      parameters: { profile: "360p" },
      completed_at: settledSoon,
    });
    f.outputs.push({
      id: outId,
      media_asset_id: assetId,
      output_type: "rendition",
      logical_key: "rendition_360p",
      version: 1,
      is_current: true,
      storage_key: key,
      storage_destination_id: "local-main",
      mime_type: "video/mp4",
      file_size_bytes: String(mp4.length),
      width: 640,
      height: 360,
      metadata: {},
      export_confirmed_at: null,
      created_at: settledSoon,
    });

    const sample = await open(f.storage.resolvePath(key));
    const proto = Object.getPrototypeOf(sample) as FileHandle;
    await sample.close();
    const origCreateReadStream = proto.createReadStream;
    let releaseSecondChunk!: () => void;
    const paused = new Promise<void>((resolve) => {
      releaseSecondChunk = resolve;
    });

    t.mock.method(
      proto,
      "createReadStream",
      function (this: FileHandle, opts?: Parameters<FileHandle["createReadStream"]>[0]) {
        const stream = origCreateReadStream.call(this, { ...opts, highWaterMark: 4 });
        const origRead = stream._read.bind(stream);
        let reads = 0;
        stream._read = function (size: number) {
          reads++;
          if (reads === 2) {
            void paused.then(() => origRead(size));
            return;
          }
          return origRead(size);
        };
        return stream;
      },
    );

    const origin = await f.app.listen({ host: "127.0.0.1", port: 0 });
    const chunks: Buffer[] = [];
    let firstChunkSeen!: () => void;
    const firstChunkPromise = new Promise<void>((resolve) => {
      firstChunkSeen = resolve;
    });

    const streamDone = new Promise<number>((resolve, reject) => {
      const req = get(
        `${origin}/v1/media/${assetId}/renditions/360p`,
        { headers: { authorization: "Bearer owner-key" } },
        (res) => {
          res.on("data", (chunk: Buffer) => {
            chunks.push(chunk);
            firstChunkSeen();
          });
          res.on("end", () => resolve(res.statusCode ?? 0));
          res.on("error", reject);
        },
      );
      req.on("error", reject);
    });

    await firstChunkPromise;

    // Cross the 24h deadline while the stream is still open
    const asset = f.assets.get(assetId)!;
    asset.export_expires_at = new Date(Date.now() - 1000);
    asset.export_expired_at = new Date();

    // New reads immediately get 410 Gone
    const newRead = await f.app.inject({
      url: `/v1/media/${assetId}/renditions/360p`,
      headers: { authorization: "Bearer owner-key" },
    });
    assert.equal(newRead.statusCode, 410);

    // Already-open stream finishes cleanly with all bytes
    releaseSecondChunk();
    const status = await streamDone;
    assert.equal(status, 200, Buffer.concat(chunks).toString("utf8"));
    assert.deepEqual(Buffer.concat(chunks), mp4);
  } finally {
    await f.close();
  }
});
