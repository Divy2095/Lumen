import type { Pool, PoolClient } from "pg";
import { RetryProcessingError } from "./job-lease.js";
import type { StorageService } from "../shared/storage/local-storage.service.js";
import {
  computeFileSha256AndVerifySize,
  isValidOutputArtifactIntent,
  type OutputArtifactIntent,
  type OutputArtifactPublisher,
} from "../shared/storage/output-artifact.js";
import { computeRemoteIoTimeoutMs, runBoundedRemoteIo } from "./remote-io.js";
import { settleExportAssetIfTerminal } from "../modules/media/export-settlement.js";
import {
  defaultProcessingCapacityMetrics,
  releaseProcessingCapacityIfTerminal,
  type ProcessingCapacityMetrics,
} from "../modules/media/processing-capacity.js";

export interface OutputStorageTarget {
  destinationId: string | null;
  localStorage: StorageService;
  outputPublisher?: OutputArtifactPublisher | undefined;
  remoteIoTimeoutMs?: number | undefined;
}

export interface CompletePublishedOutputInput {
  db: Pool;
  outputType: "thumbnail" | "rendition";
  target: OutputStorageTarget;
  projectId: string;
  mediaAssetId: string;
  jobId: string;
  attemptNumber: number;
  leaseToken: string;
  processingMode: string | null | undefined;
  outputId: string;
  logicalKey: string;
  storageKey: string;
  tempFilePath: string;
  mimeType: string;
  fileSizeBytes: number;
  width: number;
  height: number;
  metadata: Record<string, unknown>;
  leaseDurationMs: number;
  getRemainingLeaseMs: () => number;
  signals: readonly (AbortSignal | undefined)[];
  prepareCompletion?: (() => Promise<void>) | undefined;
  assertOwnership?: (() => void) | undefined;
  onAfterRemotePublish?: (() => void) | undefined;
  onBeforeCompletionCommit?:
    | ((client: PoolClient) => Promise<void>)
    | undefined;
  capacityMetrics?: ProcessingCapacityMetrics | undefined;
}

const OUTPUT_COMPLETION_SPEC = {
  thumbnail: {
    expectedContentType: "image/jpeg",
    mimeError: "Thumbnail output mime type must be image/jpeg",
    intentError: "Invalid thumbnail output artifact intent",
    publishOperationName: "Thumbnail publication",
    unknownCommitMessage: "Thumbnail commit outcome unknown; retry delivery",
  },
  rendition: {
    expectedContentType: "video/mp4",
    mimeError: "Rendition output mime type must be video/mp4",
    intentError: "Invalid rendition output artifact intent",
    publishOperationName: "Rendition publication",
    unknownCommitMessage: "Rendition commit outcome unknown; retry delivery",
  },
} as const;

/**
 * Publishes an already-encoded thumbnail or rendition artifact and completes its
 * job inside a single fenced PostgreSQL transaction.
 *
 * Lock order: media_assets FOR UPDATE -> processing_jobs FOR UPDATE -> child tables.
 * Local outputs are unlinked only when publication succeeded and COMMIT was never attempted.
 * Remote outputs and uncertain COMMIT outcomes are preserved for reconciliation/redelivery.
 */
export async function completePublishedOutput(
  input: CompletePublishedOutputInput,
): Promise<void> {
  const spec = OUTPUT_COMPLETION_SPEC[input.outputType];
  const outputPublisher = input.target.outputPublisher;

  let outputIntent: OutputArtifactIntent | undefined;
  if (outputPublisher) {
    if (input.mimeType !== spec.expectedContentType) {
      throw new Error(spec.mimeError);
    }
    const outputSha256 = await computeFileSha256AndVerifySize(
      input.tempFilePath,
      input.fileSizeBytes,
    );
    outputIntent = {
      projectId: input.projectId,
      mediaAssetId: input.mediaAssetId,
      outputId: input.outputId,
      outputType: input.outputType,
      storageKey: input.storageKey,
      contentType: spec.expectedContentType,
      fileSizeBytes: input.fileSizeBytes,
      sha256: outputSha256,
    };
    if (!isValidOutputArtifactIntent(outputIntent)) {
      throw new Error(spec.intentError);
    }
  }

  await input.prepareCompletion?.();

  let client: PoolClient | undefined;
  let published = false;
  let remotePublished = false;
  let commitAttempted = false;
  let commitConfirmed = false;
  let transactionOpen = false;
  try {
    input.assertOwnership?.();
    if (outputPublisher && outputIntent) {
      const publishTimeoutMs = computeRemoteIoTimeoutMs({
        leaseDurationMs: input.leaseDurationMs,
        remainingLeaseMs: input.getRemainingLeaseMs(),
        configuredTimeoutMs: input.target.remoteIoTimeoutMs,
      });
      const verifiedOutputIntent = outputIntent;
      await runBoundedRemoteIo({
        timeoutMs: publishTimeoutMs,
        operationName: spec.publishOperationName,
        signals: input.signals,
        run: async (ioSignal) => {
          await outputPublisher.publishOutput(
            input.tempFilePath,
            verifiedOutputIntent,
            { signal: ioSignal },
          );
        },
      });
      published = true;
      remotePublished = true;
      input.onAfterRemotePublish?.();
    } else {
      await input.target.localStorage.commitFile(
        input.tempFilePath,
        input.storageKey,
      );
      published = true;
    }
    input.assertOwnership?.();

    client = await input.db.connect();
    input.assertOwnership?.();
    transactionOpen = true;
    await client.query("BEGIN");

    // 1. Serialize version allocation and prevent concurrent conflicting inserts for this media asset
    await client.query(
      `SELECT id FROM media_assets WHERE id = $1 FOR UPDATE;`,
      [input.mediaAssetId],
    );

    // 2. Validate lease ownership and lock the processing job row at transaction start
    const lockJobRes = await client.query<{ id: string }>(
      `SELECT id FROM processing_jobs
       WHERE id = $1 AND lease_token = $2 AND status = 'processing' AND lease_expires_at >= clock_timestamp()
       FOR UPDATE;`,
      [input.jobId, input.leaseToken],
    );

    if (!lockJobRes.rowCount || lockJobRes.rowCount === 0) {
      throw new RetryProcessingError(
        `Worker lease expired or was revoked for job "${input.jobId}" before completion transaction could begin`,
      );
    }

    // 3. Determine monotonic version for (media_asset_id, logical_key)
    const versionRes = await client.query<{ next_version: string }>(
      `SELECT COALESCE(MAX(version), 0) + 1 AS next_version
       FROM media_outputs
       WHERE media_asset_id = $1 AND logical_key = $2;`,
      [input.mediaAssetId, input.logicalKey],
    );
    const nextVersion = parseInt(
      versionRes.rows[0]?.next_version ?? "1",
      10,
    );

    // 4. Demote existing current outputs for this logical key
    await client.query(
      `UPDATE media_outputs
       SET is_current = false
       WHERE media_asset_id = $1 AND logical_key = $2 AND is_current = true;`,
      [input.mediaAssetId, input.logicalKey],
    );

    // 5. Insert new current output (preserving per-type SQL text and parameter layout)
    if (input.outputType === "thumbnail") {
      await client.query(
        `INSERT INTO media_outputs (
           id, media_asset_id, processing_job_id, output_type, logical_key,
           version, is_current, storage_key, mime_type, file_size_bytes,
           width, height, metadata, storage_destination_id, created_at
         ) VALUES (
           $1, $2, $3, 'thumbnail', $4,
           $5, true, $6, $7, $8,
           $9, $10, $11, $12, NOW()
         );`,
        [
          input.outputId,
          input.mediaAssetId,
          input.jobId,
          input.logicalKey,
          nextVersion,
          input.storageKey,
          input.mimeType,
          input.fileSizeBytes,
          input.width,
          input.height,
          JSON.stringify(input.metadata),
          input.target.destinationId,
        ],
      );

      // 6. Update media_assets metadata with thumbnail pointer
      await client.query(
        `UPDATE media_assets
         SET metadata = COALESCE(metadata, '{}'::jsonb) || jsonb_build_object('thumbnail_output_id', $2::text),
             updated_at = NOW()
         WHERE id = $1 AND project_id = $3;`,
        [input.mediaAssetId, input.outputId, input.projectId],
      );
    } else {
      await client.query(
        `INSERT INTO media_outputs (
           id, media_asset_id, processing_job_id, output_type, logical_key,
           version, is_current, storage_key, mime_type, file_size_bytes,
           width, height, metadata, storage_destination_id, created_at
         ) VALUES (
           $1, $2, $3, 'rendition', $4,
           $5, true, $6, 'video/mp4', $7,
           $8, $9, $10, $11, NOW()
         );`,
        [
          input.outputId,
          input.mediaAssetId,
          input.jobId,
          input.logicalKey,
          nextVersion,
          input.storageKey,
          input.fileSizeBytes,
          input.width,
          input.height,
          JSON.stringify(input.metadata),
          input.target.destinationId,
        ],
      );
    }

    // Optional test hook before final state transition
    if (input.onBeforeCompletionCommit) {
      await input.onBeforeCompletionCommit(client);
    }

    input.assertOwnership?.();
    // 7. FINAL STATE TRANSITION: Guarded completion update on processing_jobs
    const completeJobResult = await client.query(
      `UPDATE processing_jobs
       SET status = 'completed',
           lease_token = NULL,
           lease_expires_at = NULL,
           locked_by = NULL,
           completed_at = clock_timestamp()
       WHERE id = $1 AND lease_token = $2 AND status = 'processing' AND lease_expires_at >= clock_timestamp()
       RETURNING id;`,
      [input.jobId, input.leaseToken],
    );

    if (!completeJobResult.rowCount || completeJobResult.rowCount === 0) {
      throw new RetryProcessingError(
        `Worker lease expired or was revoked for job "${input.jobId}" before completion could be committed`,
      );
    }

    // 8. Complete attempt record
    await client.query(
      `UPDATE job_attempts
       SET status = 'completed',
           completed_at = clock_timestamp()
       WHERE job_id = $1 AND attempt_number = $2 AND fencing_token = $3;`,
      [input.jobId, input.attemptNumber, input.leaseToken],
    );

    if (input.processingMode === "export") {
      await settleExportAssetIfTerminal(
        client,
        input.mediaAssetId,
        input.projectId,
      );
    }

    const capacityRelease = await releaseProcessingCapacityIfTerminal(
      client,
      input.mediaAssetId,
      input.projectId,
      { source: "direct" },
    );

    input.assertOwnership?.();
    // A lost COMMIT acknowledgement is not proof of rollback.
    commitAttempted = true;
    await client.query("COMMIT");
    commitConfirmed = true;
    transactionOpen = false;
    if (capacityRelease.released && capacityRelease.reason) {
      (input.capacityMetrics ?? defaultProcessingCapacityMetrics).recordRelease(
        capacityRelease.reason,
        "direct",
      );
    }
  } catch (txErr) {
    if (client && transactionOpen) {
      try {
        await client.query("ROLLBACK");
        transactionOpen = false;
      } catch {
        // Destroy a connection whose transaction state is unknown.
      }
    }
    // Our unique output cannot be referenced by a commit we never attempted.
    if (published && !remotePublished && !commitAttempted) {
      await input.target.localStorage
        .unlinkFile(input.storageKey)
        .catch(() => {});
    }
    if (commitAttempted && !commitConfirmed) {
      const uncertain = new RetryProcessingError(spec.unknownCommitMessage);
      uncertain.cause = txErr;
      throw uncertain;
    }
    throw txErr;
  } finally {
    client?.release(transactionOpen);
  }
}
