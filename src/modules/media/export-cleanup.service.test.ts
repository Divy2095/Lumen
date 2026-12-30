import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { it } from "node:test";
import type { Pool, PoolClient } from "pg";
import type {
  DeleteObjectResult,
  ExportObjectDeleter,
  ScopedExportObjectTarget,
} from "../../shared/storage/export-deletion.js";
import type { StorageRuntime } from "../../shared/storage/storage-runtime.js";
import { ExportCleanupRunner } from "../../workers/export-cleanup.js";
import { ExportCleanupService } from "./export-cleanup.service.js";

const projectId = randomUUID();

interface FakeAsset {
  id: string;
  project_id: string;
  processing_mode: "hosted" | "export" | null;
  status: string;
  storage_key: string;
  storage_destination_id: string | null;
  upload_claim_id: string | null;
  export_settled_at: Date | null;
  export_expires_at: Date | null;
  export_expired_at: Date | null;
  export_original_deleted_at: Date | null;
  export_outputs_deleted_at: Date | null;
  export_cleanup_attempts: number;
  export_cleanup_next_attempt_at: Date | null;
  export_cleanup_last_error: string | null;
  outstandingJobs: number;
  hasExpectedJobs: boolean;
}

interface FakeOutput {
  id: string;
  media_asset_id: string;
  output_type: "thumbnail" | "rendition";
  logical_key: string;
  is_current: boolean;
  storage_key: string;
  storage_destination_id: string | null;
  export_deleted_at: Date | null;
}

function createHarness(
  assets: FakeAsset[],
  outputs: FakeOutput[],
  deleteHandler: (target: ScopedExportObjectTarget) => Promise<DeleteObjectResult>,
) {
  let inTx = false;
  let storageCallsInTx = 0;
  const deletedTargets: ScopedExportObjectTarget[] = [];

  const query = async (sql: string, values: unknown[] = []) => {
    if (sql === "BEGIN") {
      inTx = true;
      return { rowCount: 0, rows: [] };
    }
    if (sql === "COMMIT" || sql === "ROLLBACK") {
      inTx = false;
      return { rowCount: 0, rows: [] };
    }
    if (sql.startsWith("SET LOCAL")) return { rowCount: 0, rows: [] };

    if (sql.includes("SET export_settled_at = terminal.settled_at")) {
      const asset = assets.find(
        (a) =>
          a.id === values[0] &&
          a.project_id === values[1] &&
          a.processing_mode === "export" &&
          a.status === "ready" &&
          a.export_settled_at === null &&
          a.hasExpectedJobs &&
          a.outstandingJobs === 0,
      );
      if (!asset) return { rowCount: 0, rows: [] };
      const settled = new Date(Date.now() - 1000);
      asset.export_settled_at = settled;
      asset.export_expires_at = new Date(settled.getTime() + 86_400_000);
      return { rowCount: 1, rows: [] };
    }

    if (sql.includes("FROM media_assets a") && sql.includes("export_settled_at IS NULL")) {
      const limit = Number(values[0]);
      return {
        rows: assets
          .filter(
            (a) =>
              a.processing_mode === "export" &&
              a.status === "ready" &&
              a.export_settled_at === null &&
              a.hasExpectedJobs &&
              a.outstandingJobs === 0,
          )
          .slice(0, limit)
          .map((a) => ({ id: a.id, project_id: a.project_id })),
      };
    }

    if (sql.includes("FOR UPDATE SKIP LOCKED")) {
      const asset = assets.find((a) => a.id === values[0] && a.project_id === values[1]);
      return { rowCount: asset ? 1 : 0, rows: asset ? [{ id: asset.id }] : [] };
    }

    if (sql.includes("SELECT a.id, a.project_id, a.storage_key")) {
      const now = Date.now();
      return {
        rows: assets
          .filter(
            (a) =>
              a.processing_mode === "export" &&
              a.status === "ready" &&
              a.export_settled_at !== null &&
              a.export_original_deleted_at === null &&
              a.storage_destination_id !== null &&
              a.upload_claim_id !== null &&
              a.outstandingJobs === 0 &&
              (a.export_cleanup_next_attempt_at === null ||
                a.export_cleanup_next_attempt_at.getTime() <= now),
          )
          .slice(0, Number(values[0])),
      };
    }

    if (sql.includes("SET export_original_deleted_at")) {
      const asset = assets.find(
        (a) =>
          a.id === values[0] &&
          a.project_id === values[1] &&
          a.processing_mode === "export" &&
          a.status === "ready" &&
          a.export_settled_at !== null &&
          a.export_original_deleted_at === null &&
          a.outstandingJobs === 0,
      );
      if (!asset) return { rowCount: 0, rows: [] };
      asset.export_original_deleted_at = new Date();
      asset.export_cleanup_last_error = null;
      asset.export_cleanup_next_attempt_at = null;
      return { rowCount: 1, rows: [] };
    }

    if (sql.includes("SET export_cleanup_attempts = export_cleanup_attempts + 1")) {
      const asset = assets.find(
        (a) => a.id === values[0] && a.project_id === values[1] && a.processing_mode === "export",
      );
      if (!asset) return { rowCount: 0, rows: [] };
      asset.export_cleanup_attempts += 1;
      asset.export_cleanup_next_attempt_at = new Date(Date.now() + Number(values[2]));
      asset.export_cleanup_last_error = String(values[3]);
      return { rowCount: 1, rows: [] };
    }

    if (sql.includes("WITH due AS")) {
      const now = Date.now();
      let count = 0;
      for (const a of assets) {
        if (
          a.processing_mode === "export" &&
          a.status === "ready" &&
          a.export_expires_at !== null &&
          a.export_expires_at.getTime() <= now &&
          a.export_expired_at === null
        ) {
          a.export_expired_at = new Date();
          count++;
        }
      }
      return { rowCount: count, rows: [] };
    }

    if (sql.includes("SELECT a.id, a.project_id, a.export_cleanup_attempts")) {
      const now = Date.now();
      return {
        rows: assets
          .filter(
            (a) =>
              a.processing_mode === "export" &&
              a.status === "ready" &&
              a.export_expires_at !== null &&
              a.export_expires_at.getTime() <= now &&
              a.export_outputs_deleted_at === null &&
              (a.export_cleanup_next_attempt_at === null ||
                a.export_cleanup_next_attempt_at.getTime() <= now),
          )
          .slice(0, Number(values[0])),
      };
    }

    if (sql.includes("SET export_outputs_deleted_at")) {
      const asset = assets.find((a) => a.id === values[0] && a.project_id === values[1]);
      if (!asset) return { rowCount: 0, rows: [] };
      const remaining = outputs.some(
        (o) => o.media_asset_id === asset.id && o.export_deleted_at === null,
      );
      if (remaining) return { rowCount: 0, rows: [] };
      asset.export_outputs_deleted_at = new Date();
      asset.export_cleanup_last_error = null;
      asset.export_cleanup_next_attempt_at = null;
      return { rowCount: 1, rows: [] };
    }

    if (sql.includes("FROM media_outputs") && sql.includes("export_deleted_at IS NULL")) {
      return {
        rows: outputs.filter(
          (o) => o.media_asset_id === values[0] && o.export_deleted_at === null,
        ),
      };
    }

    if (sql.includes("UPDATE media_outputs") && sql.includes("SET export_deleted_at")) {
      const out = outputs.find(
        (o) => o.id === values[0] && o.media_asset_id === values[1] && o.export_deleted_at === null,
      );
      if (out) out.export_deleted_at = new Date();
      return { rowCount: out ? 1 : 0, rows: [] };
    }

    throw new Error(`Unexpected SQL in cleanup test: ${sql}`);
  };

  const db = {
    query,
    connect: async () =>
      ({
        query,
        release() {},
      }) as unknown as PoolClient,
  } as unknown as Pick<Pool, "query" | "connect">;

  const deleter: ExportObjectDeleter = {
    async deleteObject(target) {
      if (inTx) storageCallsInTx++;
      deletedTargets.push(target);
      return deleteHandler(target);
    },
  };

  const storageRuntime = {
    resolveDestination(destId: string | null | undefined) {
      if (!destId || destId === "unknown-dest") {
        throw new Error("unconfigured destination");
      }
      return { exportObjectDeleter: deleter };
    },
  } as unknown as Pick<StorageRuntime, "resolveDestination">;

  return {
    db,
    storageRuntime,
    deletedTargets,
    getStorageCallsInTx: () => storageCallsInTx,
  };
}

it("reconciles settled exports, cleans originals and current+superseded outputs, and never touches hosted or legacy rows", async () => {
  const past = new Date(Date.now() - 25 * 3600_000);
  const settledPast = new Date(past.getTime() - 24 * 3600_000);
  const exportAssetId = randomUUID();
  const exportClaimId = randomUUID();
  const activeExportId = randomUUID();
  const activeClaimId = randomUUID();
  const hostedId = randomUUID();
  const legacyId = randomUUID();
  const thumbOutId = randomUUID();
  const superseded360Id = randomUUID();
  const current360Id = randomUUID();
  const hostedOutId = randomUUID();

  const assets: FakeAsset[] = [
    // Export asset needing reconciliation (will settle in this pass, expires in 2026-01-02 so outputs not yet due)
    {
      id: randomUUID(),
      project_id: projectId,
      processing_mode: "export",
      status: "ready",
      storage_key: "",
      storage_destination_id: "local-main",
      upload_claim_id: randomUUID(),
      export_settled_at: null,
      export_expires_at: null,
      export_expired_at: null,
      export_original_deleted_at: null,
      export_outputs_deleted_at: null,
      export_cleanup_attempts: 0,
      export_cleanup_next_attempt_at: null,
      export_cleanup_last_error: null,
      outstandingJobs: 0,
      hasExpectedJobs: true,
    },
    // Expired export asset ready for original + current + superseded output deletion
    {
      id: exportAssetId,
      project_id: projectId,
      processing_mode: "export",
      status: "ready",
      storage_key: `media/${projectId}/${exportAssetId}/uploads/${exportClaimId}/original.mp4`,
      storage_destination_id: "local-main",
      upload_claim_id: exportClaimId,
      export_settled_at: settledPast,
      export_expires_at: past,
      export_expired_at: null,
      export_original_deleted_at: null,
      export_outputs_deleted_at: null,
      export_cleanup_attempts: 0,
      export_cleanup_next_attempt_at: null,
      export_cleanup_last_error: null,
      outstandingJobs: 0,
      hasExpectedJobs: true,
    },
    // Export asset still processing -> original MUST NOT be deleted
    {
      id: activeExportId,
      project_id: projectId,
      processing_mode: "export",
      status: "ready",
      storage_key: `media/${projectId}/${activeExportId}/uploads/${activeClaimId}/original.mp4`,
      storage_destination_id: "local-main",
      upload_claim_id: activeClaimId,
      export_settled_at: null,
      export_expires_at: null,
      export_expired_at: null,
      export_original_deleted_at: null,
      export_outputs_deleted_at: null,
      export_cleanup_attempts: 0,
      export_cleanup_next_attempt_at: null,
      export_cleanup_last_error: null,
      outstandingJobs: 1,
      hasExpectedJobs: true,
    },
    // Hosted asset -> MUST NEVER be touched
    {
      id: hostedId,
      project_id: projectId,
      processing_mode: "hosted",
      status: "ready",
      storage_key: `media/${projectId}/${hostedId}/uploads/${randomUUID()}/original.mp4`,
      storage_destination_id: "local-main",
      upload_claim_id: randomUUID(),
      export_settled_at: settledPast,
      export_expires_at: past,
      export_expired_at: null,
      export_original_deleted_at: null,
      export_outputs_deleted_at: null,
      export_cleanup_attempts: 0,
      export_cleanup_next_attempt_at: null,
      export_cleanup_last_error: null,
      outstandingJobs: 0,
      hasExpectedJobs: true,
    },
    // Unresolved legacy export row (NULL storage_destination_id) -> MUST NOT be deleted
    {
      id: legacyId,
      project_id: projectId,
      processing_mode: "export",
      status: "ready",
      storage_key: "legacy/original.mp4",
      storage_destination_id: null,
      upload_claim_id: null,
      export_settled_at: settledPast,
      export_expires_at: past,
      export_expired_at: null,
      export_original_deleted_at: null,
      export_outputs_deleted_at: null,
      export_cleanup_attempts: 0,
      export_cleanup_next_attempt_at: null,
      export_cleanup_last_error: null,
      outstandingJobs: 0,
      hasExpectedJobs: true,
    },
  ];
  assets[0]!.storage_key = `media/${projectId}/${assets[0]!.id}/uploads/${assets[0]!.upload_claim_id}/original.mp4`;

  const outputs: FakeOutput[] = [
    {
      id: thumbOutId,
      media_asset_id: exportAssetId,
      output_type: "thumbnail",
      logical_key: "thumbnail_default",
      is_current: true,
      storage_key: `media/${projectId}/${exportAssetId}/thumbnails/thumbnail_default_${thumbOutId}.jpg`,
      storage_destination_id: "local-main",
      export_deleted_at: null,
    },
    {
      id: superseded360Id,
      media_asset_id: exportAssetId,
      output_type: "rendition",
      logical_key: "rendition_360p",
      is_current: false,
      storage_key: `media/${projectId}/${exportAssetId}/renditions/rendition_360p_${superseded360Id}.mp4`,
      storage_destination_id: "local-main",
      export_deleted_at: null,
    },
    {
      id: current360Id,
      media_asset_id: exportAssetId,
      output_type: "rendition",
      logical_key: "rendition_360p",
      is_current: true,
      storage_key: `media/${projectId}/${exportAssetId}/renditions/rendition_360p_${current360Id}.mp4`,
      storage_destination_id: "local-main",
      export_deleted_at: null,
    },
    {
      id: hostedOutId,
      media_asset_id: hostedId,
      output_type: "thumbnail",
      logical_key: "thumbnail_default",
      is_current: true,
      storage_key: `media/${projectId}/${hostedId}/thumbnails/thumbnail_default_${hostedOutId}.jpg`,
      storage_destination_id: "local-main",
      export_deleted_at: null,
    },
    {
      id: randomUUID(),
      media_asset_id: legacyId,
      output_type: "thumbnail",
      logical_key: "thumbnail_default",
      is_current: true,
      storage_key: "legacy/thumb.jpg",
      storage_destination_id: null,
      export_deleted_at: null,
    },
  ];

  const harness = createHarness(assets, outputs, async () => ({
    status: "deleted",
    alreadyAbsent: false,
  }));
  const service = new ExportCleanupService(harness.db, harness.storageRuntime);
  const res = await service.runPass({ batchSize: 10 });

  assert.equal(harness.getStorageCallsInTx(), 0);
  assert.equal(res.reconciled, 1);
  assert.equal(res.originalsDeleted, 2); // assets[0] + exportAssetId
  assert.equal(res.outputsDeleted, 3); // thumb + superseded 360p + current 360p
  assert.equal(res.outputsFailed, 1); // unresolved legacy output refused
  assert.equal(res.assetsCompleted, 1);
  assert.ok(assets[1]!.export_original_deleted_at);
  assert.ok(assets[1]!.export_expired_at);
  assert.ok(assets[1]!.export_outputs_deleted_at);
  assert.equal(assets[2]!.export_original_deleted_at, null);
  assert.equal(assets[3]!.export_original_deleted_at, null);
  assert.equal(outputs[3]!.export_deleted_at, null);
  assert.ok(
    harness.deletedTargets.every(
      (t) => t.assetId !== hostedId && t.assetId !== legacyId && t.assetId !== activeExportId,
    ),
  );
});

it("handles partial export output deletion failures idempotently and records public expiration first", async () => {
  const past = new Date(Date.now() - 3600_000);
  const assetId = randomUUID();
  const claimId = randomUUID();
  const out1 = randomUUID();
  const out2 = randomUUID();

  const assets: FakeAsset[] = [
    {
      id: assetId,
      project_id: projectId,
      processing_mode: "export",
      status: "ready",
      storage_key: `media/${projectId}/${assetId}/uploads/${claimId}/original.mp4`,
      storage_destination_id: "s3-main",
      upload_claim_id: claimId,
      export_settled_at: new Date(past.getTime() - 86_400_000),
      export_expires_at: past,
      export_expired_at: null,
      export_original_deleted_at: past,
      export_outputs_deleted_at: null,
      export_cleanup_attempts: 0,
      export_cleanup_next_attempt_at: null,
      export_cleanup_last_error: null,
      outstandingJobs: 0,
      hasExpectedJobs: true,
    },
  ];
  const outputs: FakeOutput[] = [
    {
      id: out1,
      media_asset_id: assetId,
      output_type: "thumbnail",
      logical_key: "thumbnail_default",
      is_current: true,
      storage_key: `media/${projectId}/${assetId}/thumbnails/thumbnail_default_${out1}.jpg`,
      storage_destination_id: "s3-main",
      export_deleted_at: null,
    },
    {
      id: out2,
      media_asset_id: assetId,
      output_type: "rendition",
      logical_key: "rendition_360p",
      is_current: true,
      storage_key: `media/${projectId}/${assetId}/renditions/rendition_360p_${out2}.mp4`,
      storage_destination_id: "s3-main",
      export_deleted_at: null,
    },
  ];

  let failOut2 = true;
  const harness = createHarness(assets, outputs, async (target) => {
    if (target.kind === "output" && target.outputId === out2 && failOut2) {
      return { status: "failed", retryable: true, reason: "io_error", code: "HTTP_503" };
    }
    return { status: "deleted", alreadyAbsent: false };
  });

  const service = new ExportCleanupService(harness.db, harness.storageRuntime);
  const first = await service.runPass();
  assert.equal(first.expiredMarked, 1);
  assert.equal(first.outputsDeleted, 1);
  assert.equal(first.outputsFailed, 1);
  assert.equal(first.assetsCompleted, 0);
  // Public expiration recorded independently of physical delete failure
  assert.ok(assets[0]!.export_expired_at);
  assert.equal(assets[0]!.export_outputs_deleted_at, null);
  assert.equal(assets[0]!.export_cleanup_attempts, 1);
  assert.equal(assets[0]!.export_cleanup_last_error, "io_error:HTTP_503");
  assert.ok(outputs[0]!.export_deleted_at);
  assert.equal(outputs[1]!.export_deleted_at, null);

  // Backoff elapsed and S3 recovers -> only out2 is retried
  failOut2 = false;
  assets[0]!.export_cleanup_next_attempt_at = new Date(Date.now() - 1000);
  harness.deletedTargets.length = 0;

  const second = await service.runPass();
  assert.equal(second.outputsDeleted, 1);
  assert.equal(second.outputsFailed, 0);
  assert.equal(second.assetsCompleted, 1);
  assert.equal(harness.deletedTargets.length, 1);
  assert.equal(
    harness.deletedTargets[0]!.kind === "output" && harness.deletedTargets[0]!.outputId,
    out2,
  );
  assert.ok(assets[0]!.export_outputs_deleted_at);
  assert.equal(assets[0]!.export_cleanup_last_error, null);
});

it("ExportCleanupRunner executes bounded passes and stops cleanly", async () => {
  let passes = 0;
  const runner = new ExportCleanupRunner(
    {
      async runPass() {
        passes++;
        return {
          reconciled: 0,
          originalsDeleted: 0,
          originalsFailed: 0,
          expiredMarked: 0,
          outputsDeleted: 0,
          outputsFailed: 0,
          assetsCompleted: 0,
        };
      },
    },
    {
      pollIntervalMs: 50,
      batchSize: 10,
      logger: { info() {}, warn() {}, error() {} },
    },
  );
  await runner.runOnce();
  assert.equal(passes, 1);
  runner.start();
  await new Promise((resolve) => setTimeout(resolve, 25));
  await runner.stop();
  assert.ok(passes >= 2);
});
