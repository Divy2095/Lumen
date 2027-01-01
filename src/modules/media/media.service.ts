import type { Pool, PoolClient } from "pg";
import { uuidv7 } from "uuidv7";
import { generateUploadToken, hashSha256 } from "../../shared/crypto.js";
import { getStorageConfig, UPLOAD_FINALIZATION_ALLOWANCE_MS } from "../../config/storage.js";
import { getProcessingCapacityConfig } from "../../config/processing-capacity.js";
import {
  defaultProcessingCapacityMetrics,
  type ProcessingCapacityMetrics,
} from "./processing-capacity.js";
import { describeAssetOutputs, type OutputIdentityMeta, type OutputJob } from "./output-status.js";
import {
  buildExportLifecyclePublic,
  exportClockLateralJoin,
  normalizeProcessingMode,
} from "./export-settlement.js";
import {
  type ConfirmExportOutputOutcome,
  type ProjectSettingsPublic,
  type RegisterMediaInput,
  type RegisterMediaResponse,
  type MediaAssetPublic,
  type ClaimUploadResult,
  type UploadAsset,
  type ThumbnailDeliveryResult,
  type ThumbnailInfo,
  type TranscodingStatusInfo,
  type TranscodingRenditionInfo,
  type RenditionDeliveryResult,
  InvalidStateTransitionError,
  UploadClaimOutcomeUnknownError,
  UploadNotCommittedError,
} from "./media.types.js";
import {
  validateTranscodingConfig,
  InvalidTranscodingConfigError,
  type TranscodingConfig,
  type SkippedProfile,
  type TranscodingProfileName,
} from "./transcoding-profiles.js";
import {
  expectedClaimStorageKey,
  isValidClaimedUploadIntent,
  isValidStorageDestinationId,
  SHA256_HEX_PATTERN,
  type ClaimedUploadIntent,
  type ClaimedUploadState,
  type RecordUploadIntentResult,
} from "./upload-publication.js";
import {
  resolveStorageRuntimeConfig,
  UnconfiguredStorageDestinationError,
  type StorageRuntime,
} from "../../shared/storage/storage-runtime.js";

export interface MediaServiceProcessingCapacityOptions {
  maxActiveVideosPerProject?: number | undefined;
  metrics?: ProcessingCapacityMetrics | undefined;
}

export class MediaService {
  constructor(
    private db: Pool,
    private storageRuntime?: Pick<StorageRuntime, "resolveDestinationId">,
    private processingCapacity?: MediaServiceProcessingCapacityOptions,
  ) {}

  private getMaxActiveVideosPerProject(): number {
    return this.processingCapacity?.maxActiveVideosPerProject ??
      getProcessingCapacityConfig().maxActiveVideosPerProject;
  }

  private getCapacityMetrics(): ProcessingCapacityMetrics {
    return this.processingCapacity?.metrics ?? defaultProcessingCapacityMetrics;
  }

  private resolveInitialDestinationId(
    projectDefaultDestinationId: string | null,
  ): string {
    if (this.storageRuntime) {
      return this.storageRuntime.resolveDestinationId(
        projectDefaultDestinationId,
      );
    }
    const runtimeConfig = resolveStorageRuntimeConfig(process.env);
    const candidate =
      projectDefaultDestinationId ?? runtimeConfig.defaultDestinationId;
    if (!Object.hasOwn(runtimeConfig.destinations, candidate)) {
      throw new UnconfiguredStorageDestinationError(candidate);
    }
    return candidate;
  }

  async getProjectSettings(
    projectId: string,
  ): Promise<ProjectSettingsPublic | null> {
    const res = await this.db.query<{
      id: string;
      name: string;
      status: string;
      processing_mode?: string | null;
    }>(
      `SELECT id, name, status, processing_mode FROM projects WHERE id = $1;`,
      [projectId],
    );
    const row = res.rows[0];
    if (!row) return null;
    return {
      id: row.id,
      name: row.name,
      status: row.status,
      processing_mode: normalizeProcessingMode(row.processing_mode),
    };
  }

  /**
   * Registers a new media asset upload intent and generates a single-use upload token.
   */
  async registerMedia(
    projectId: string,
    input: RegisterMediaInput,
  ): Promise<RegisterMediaResponse> {
    const assetId = uuidv7();
    const config = getStorageConfig();

    const { token: uploadToken, hash: uploadTokenHash } = generateUploadToken();
    const storageKey = `media/${projectId}/${assetId}/original.mp4`;

    // Validate transcoding configuration if supplied
    let transcodingConfig: TranscodingConfig | null = null;
    if (input.transcoding !== undefined) {
      const validation = validateTranscodingConfig(input.transcoding);
      if (!validation.valid) {
        throw new InvalidTranscodingConfigError(validation.error!);
      }
      transcodingConfig = validation.config ?? null;
    }

    const projectResult = await this.db.query<{
      default_storage_destination_id: string | null;
    }>(
      `SELECT default_storage_destination_id FROM projects WHERE id = $1;`,
      [projectId],
    );
    const projectRow = projectResult.rows[0];
    if (!projectRow) {
      throw new Error(`Project "${projectId}" not found`);
    }
    const storageDestinationId = this.resolveInitialDestinationId(
      projectRow.default_storage_destination_id ?? null,
    );

    const query = `
      INSERT INTO media_assets (
        id,
        project_id,
        original_filename,
        mime_type,
        file_size_bytes,
        uploaded_bytes,
        upload_token_hash,
        upload_token_expires_at,
        storage_key,
        transcoding_config,
        storage_destination_id,
        status,
        created_at,
        updated_at
      )
      VALUES ($1, $2, $3, $4, $5, 0, $6, clock_timestamp() + ($7 * interval '1 second'),
              $8, $9, $10, 'uploading', NOW(), NOW())
      RETURNING id, project_id, status, processing_mode, original_filename, mime_type, file_size_bytes, uploaded_bytes,
                transcoding_config, created_at, upload_token_expires_at;
    `;

    const result = await this.db.query<{
      id: string;
      project_id: string;
      status: string;
      processing_mode?: string | null;
      original_filename: string;
      mime_type: string;
      file_size_bytes: string;
      uploaded_bytes: string;
      transcoding_config: TranscodingConfig | null;
      created_at: Date;
      upload_token_expires_at: Date;
    }>(query, [
      assetId,
      projectId,
      input.original_filename,
      input.mime_type,
      input.file_size_bytes,
      uploadTokenHash,
      config.uploadTokenTtlSeconds,
      storageKey,
      transcodingConfig ? JSON.stringify(transcodingConfig) : null,
      storageDestinationId,
    ]);

    const row = result.rows[0]!;

    return {
      id: row.id,
      project_id: row.project_id,
      status: row.status,
      processing_mode: normalizeProcessingMode(row.processing_mode),
      original_filename: row.original_filename,
      mime_type: row.mime_type,
      file_size_bytes: Number(row.file_size_bytes),
      uploaded_bytes: Number(row.uploaded_bytes),
      upload_token: uploadToken,
      upload_url: `/v1/media/${row.id}/upload`,
      upload_expires_at: row.upload_token_expires_at.toISOString(),
      created_at: row.created_at.toISOString(),
      transcoding_config: row.transcoding_config ?? undefined,
    };
  }

  /**
   * Preflight validation before consuming the token.
   * Ensures invalid tokens receive 401 without leaking asset existence or state.
   * Differentiates consumed tokens from invalid tokens.
   */
  async findAssetForUploadPreflight(
    assetId: string,
    rawUploadToken: string,
  ): Promise<ClaimUploadResult> {
    const tokenHash = hashSha256(rawUploadToken);

    const query = `
      SELECT
        id,
        project_id,
        file_size_bytes,
        storage_key,
        storage_destination_id,
        status,
        upload_token_hash,
        upload_token_expires_at <= clock_timestamp() AS token_expired,
        metadata->>'consumed_token_hash' AS consumed_token_hash
      FROM media_assets
      WHERE id = $1;
    `;

    const result = await this.db.query<{
      id: string;
      project_id: string;
      file_size_bytes: string;
      storage_key: string;
      storage_destination_id?: string | null;
      status: string;
      upload_token_hash: string | null;
      token_expired: boolean | null;
      consumed_token_hash: string | null;
    }>(query, [assetId]);

    const row = result.rows[0];
    if (!row) {
      // Do not leak whether asset exists to callers with invalid tokens
      return { claimed: false, reason: "invalid_token" };
    }

    // Check active token match
    if (row.upload_token_hash === tokenHash) {
      if (row.token_expired) {
        return { claimed: false, reason: "expired" };
      }
      if (row.status !== "uploading") {
        return {
          claimed: false,
          reason:
            row.status === "ready"
              ? "already_uploaded"
              : "in_progress_or_consumed",
        };
      }
      const storageDestinationId = row.storage_destination_id ?? null;
      if (
        storageDestinationId !== null &&
        !isValidStorageDestinationId(storageDestinationId)
      ) {
        throw new UnconfiguredStorageDestinationError(storageDestinationId);
      }
      return {
        claimed: true,
        asset: {
          id: row.id,
          projectId: row.project_id,
          fileSizeBytes: Number(row.file_size_bytes),
          storageKey: row.storage_key,
          storageDestinationId,
        },
      };
    }

    // Check if token was already consumed
    if (row.consumed_token_hash === tokenHash) {
      return {
        claimed: false,
        reason:
          row.status === "ready"
            ? "already_uploaded"
            : "in_progress_or_consumed",
      };
    }

    // Neither matches: invalid token
    return { claimed: false, reason: "invalid_token" };
  }

  /**
   * Atomically locks the project row, verifies active processing capacity, claims
   * an upload token, and inserts one durable reservation in a single short transaction.
   *
   * Lock order: projects FOR UPDATE -> media_assets FOR UPDATE -> processing_capacity_reservations.
   * On capacity rejection the transaction rolls back and preserves the upload token untouched.
   * Never holds locks around storage I/O or FFmpeg.
   */
  async claimUploadToken(
    assetId: string,
    rawUploadToken: string,
    transferDurationMs = getStorageConfig().maxUploadDurationMs,
    publicationTimeoutMs = 0,
    expectedStorageDestinationId?: string | null,
    pinStorageDestinationId?: string,
    expectedProjectId?: string,
  ): Promise<ClaimUploadResult<UploadAsset & { claimId: string }>> {
    const tokenHash = hashSha256(rawUploadToken);
    const claimId = uuidv7();
    const maxActiveVideosPerProject = this.getMaxActiveVideosPerProject();
    const checkDestination = expectedStorageDestinationId !== undefined;
    const targetPinDestinationId =
      pinStorageDestinationId ??
      (typeof expectedStorageDestinationId === "string"
        ? expectedStorageDestinationId
        : null);
    if (
      targetPinDestinationId !== null &&
      !isValidStorageDestinationId(targetPinDestinationId)
    ) {
      throw new UnconfiguredStorageDestinationError(targetPinDestinationId);
    }

    let projectId = expectedProjectId;
    if (!projectId) {
      const lookup = await this.db.query<{ project_id: string }>(
        `SELECT project_id FROM media_assets WHERE id = $1;`,
        [assetId],
      );
      projectId = lookup.rows[0]?.project_id;
      if (!projectId) {
        return { claimed: false, reason: "invalid_token" };
      }
    }

    const totalClaimDurationMs =
      transferDurationMs + publicationTimeoutMs + UPLOAD_FINALIZATION_ALLOWANCE_MS;

    let client: PoolClient | undefined;
    let transactionOpen = false;
    let commitAttempted = false;
    let committed = false;
    try {
      client = await this.db.connect();
      transactionOpen = true;
      await client.query("BEGIN");
      await client.query("SET LOCAL statement_timeout = '5s'");
      await client.query("SET LOCAL idle_in_transaction_session_timeout = '10s'");
      await client.query("SET LOCAL lock_timeout = '2s'");

      // 1. Lock the project row first to serialize concurrent claims for this project.
      const projectLock = await client.query<{ id: string }>(
        `SELECT id FROM projects WHERE id = $1 FOR UPDATE;`,
        [projectId],
      );
      if (projectLock.rowCount !== 1) {
        await client.query("ROLLBACK");
        transactionOpen = false;
        return { claimed: false, reason: "invalid_token" };
      }

      // 2. Lock the media asset row second (global lock order: projects -> media_assets).
      const assetLock = await client.query<{
        id: string;
        project_id: string;
        storage_destination_id?: string | null;
        status: string;
        upload_token_hash: string | null;
        token_expired: boolean | null;
        upload_claim_id: string | null;
        consumed_token_hash: string | null;
      }>(
        `SELECT
           id,
           project_id,
           storage_destination_id,
           status,
           upload_token_hash,
           upload_token_expires_at <= clock_timestamp() AS token_expired,
           upload_claim_id,
           metadata->>'consumed_token_hash' AS consumed_token_hash
         FROM media_assets
         WHERE id = $1
         FOR UPDATE;`,
        [assetId],
      );

      const lockedAsset = assetLock.rows[0];
      if (!lockedAsset || lockedAsset.project_id !== projectId) {
        await client.query("ROLLBACK");
        transactionOpen = false;
        return { claimed: false, reason: "invalid_token" };
      }

      // Validate token state before checking project capacity so callers with invalid,
      // expired, or consumed tokens never observe project capacity fullness.
      if (lockedAsset.consumed_token_hash === tokenHash) {
        await client.query("ROLLBACK");
        transactionOpen = false;
        return {
          claimed: false,
          reason:
            lockedAsset.status === "ready"
              ? "already_uploaded"
              : "in_progress_or_consumed",
        };
      }
      if (lockedAsset.upload_token_hash !== tokenHash) {
        await client.query("ROLLBACK");
        transactionOpen = false;
        return { claimed: false, reason: "invalid_token" };
      }
      if (lockedAsset.token_expired) {
        await client.query("ROLLBACK");
        transactionOpen = false;
        return { claimed: false, reason: "expired" };
      }
      if (
        lockedAsset.status !== "uploading" ||
        lockedAsset.upload_claim_id !== null
      ) {
        await client.query("ROLLBACK");
        transactionOpen = false;
        return { claimed: false, reason: "in_progress_or_consumed" };
      }
      if (
        checkDestination &&
        (lockedAsset.storage_destination_id ?? null) !==
          expectedStorageDestinationId
      ) {
        await client.query("ROLLBACK");
        transactionOpen = false;
        return { claimed: false, reason: "in_progress_or_consumed" };
      }

      // 3. Check outstanding durable reservations for the locked project.
      // Existing above-limit reservations remain untouched and drain naturally.
      const capacityRes = await client.query<{ active_count: number | string }>(
        `SELECT COUNT(*)::int AS active_count
         FROM processing_capacity_reservations
         WHERE project_id = $1 AND released_at IS NULL;`,
        [projectId],
      );
      const activeCount = Number(capacityRes.rows[0]?.active_count ?? 0);
      if (activeCount >= maxActiveVideosPerProject) {
        await client.query("ROLLBACK");
        transactionOpen = false;
        this.getCapacityMetrics().recordRejection();
        return {
          claimed: false,
          reason: "processing_capacity_exceeded",
          activeCount,
          limit: maxActiveVideosPerProject,
        };
      }

      // 4. Atomically consume token and record claim, re-checking DB clock after lock wait.
      const claimParams: unknown[] = [
        assetId,
        tokenHash,
        claimId,
        totalClaimDurationMs,
        targetPinDestinationId,
        projectId,
      ];
      if (checkDestination) {
        claimParams.push(expectedStorageDestinationId);
      }

      const claimQuery = `
        UPDATE media_assets
        SET
          upload_token_hash = NULL,
          upload_token_expires_at = NULL,
          upload_claim_id = $3,
          upload_claim_deadline_at = clock_timestamp() + ($4 * interval '1 millisecond'),
          storage_key = format('media/%s/%s/uploads/%s/original.mp4', project_id, id, $3::uuid),
          storage_destination_id = COALESCE(storage_destination_id, $5::varchar),
          metadata = jsonb_set(
            COALESCE(metadata, '{}'::jsonb),
            '{consumed_token_hash}',
            to_jsonb($2::text)
          ),
          updated_at = NOW()
        WHERE id = $1
          AND project_id = $6
          AND status = 'uploading'
          AND upload_token_hash = $2
          AND upload_claim_id IS NULL${
            checkDestination
              ? "\n          AND storage_destination_id IS NOT DISTINCT FROM $7::varchar"
              : ""
          }
          AND (upload_token_expires_at IS NULL OR upload_token_expires_at > clock_timestamp())
        RETURNING id, project_id, file_size_bytes, storage_key, storage_destination_id, upload_claim_id;
      `;

      const result = await client.query<{
        id: string;
        project_id: string;
        file_size_bytes: string;
        storage_key: string;
        storage_destination_id?: string | null;
        upload_claim_id: string;
      }>(claimQuery, claimParams);

      const row = result.rows[0];
      if (!row) {
        await client.query("ROLLBACK");
        transactionOpen = false;
        return this.inspectClaimFailure(assetId, tokenHash);
      }

      if (row.upload_claim_id !== claimId) {
        throw new Error("Upload claim acknowledgement mismatch");
      }
      const storageDestinationId = row.storage_destination_id ?? null;
      if (
        (targetPinDestinationId !== null &&
          storageDestinationId !== targetPinDestinationId) ||
        (checkDestination &&
          expectedStorageDestinationId !== null &&
          storageDestinationId !== expectedStorageDestinationId)
      ) {
        throw new Error("Upload destination acknowledgement mismatch");
      }

      // 5. Acquire one durable processing capacity reservation in the same transaction.
      await client.query(
        `INSERT INTO processing_capacity_reservations (
           media_asset_id,
           project_id,
           owner_claim_id,
           acquired_at,
           updated_at
         )
         VALUES ($1, $2, $3::uuid, clock_timestamp(), clock_timestamp());`,
        [row.id, row.project_id, claimId],
      );

      commitAttempted = true;
      const commitResult = await client.query("COMMIT");
      if (commitResult.command && commitResult.command !== "COMMIT") {
        throw new Error("Upload claim transaction did not confirm COMMIT");
      }
      committed = true;
      transactionOpen = false;

      return {
        claimed: true,
        asset: {
          id: row.id,
          projectId: row.project_id,
          fileSizeBytes: Number(row.file_size_bytes),
          storageKey: row.storage_key,
          storageDestinationId,
          claimId,
        },
      };
    } catch (err) {
      if (client && transactionOpen && !commitAttempted) {
        try {
          await client.query("ROLLBACK");
          transactionOpen = false;
        } catch {
          // Discard clients whose transaction state could not be settled.
        }
      }
      if (commitAttempted && !committed) {
        throw new UploadClaimOutcomeUnknownError(
          "Upload claim COMMIT outcome is unknown; do not retry blindly",
          { cause: err },
        );
      }
      throw err;
    } finally {
      client?.release(transactionOpen);
    }
  }

  private async inspectClaimFailure(
    assetId: string,
    tokenHash: string,
  ): Promise<Extract<ClaimUploadResult, { claimed: false }>> {
    const inspectQuery = `
      SELECT
        id,
        status,
        upload_token_hash,
        upload_token_expires_at <= clock_timestamp() AS token_expired,
        metadata->>'consumed_token_hash' AS consumed_token_hash
      FROM media_assets
      WHERE id = $1;
    `;

    const result = await this.db.query<{
      id: string;
      status: string;
      upload_token_hash: string | null;
      token_expired: boolean | null;
      consumed_token_hash: string | null;
    }>(inspectQuery, [assetId]);

    const row = result.rows[0];
    if (!row) {
      return { claimed: false, reason: "invalid_token" };
    }

    if (row.consumed_token_hash === tokenHash) {
      if (row.status === "ready") {
        return { claimed: false, reason: "already_uploaded" };
      }
      return { claimed: false, reason: "in_progress_or_consumed" };
    }

    if (row.upload_token_hash !== tokenHash)
      return { claimed: false, reason: "invalid_token" };

    if (row.token_expired) {
      return { claimed: false, reason: "expired" };
    }

    return { claimed: false, reason: "in_progress_or_consumed" };
  }

  /**
   * Persists the write-once expected SHA-256 intent bound to an active upload claim
   * before storage publication begins. Runs outside any publication transaction/lock.
   */
  async recordUploadExpectedSha256(
    intent: ClaimedUploadIntent,
  ): Promise<RecordUploadIntentResult> {
    if (!isValidClaimedUploadIntent(intent)) {
      return { recorded: false, reason: "claim_invalid_or_expired" };
    }

    const expectedDestinationId = intent.storageDestinationId ?? null;
    const query = `
      WITH locked AS MATERIALIZED (
        SELECT id AS locked_id FROM media_assets
        WHERE id = $1
          AND project_id = $2
          AND status = 'uploading'
          AND upload_claim_id = $3::uuid
          AND storage_key = $4
          AND file_size_bytes = $5
          AND storage_destination_id IS NOT DISTINCT FROM $7::varchar
        FOR UPDATE
      )
      UPDATE media_assets
      SET upload_expected_sha256 = $6,
          updated_at = NOW()
      FROM locked
      WHERE id = locked_id
        AND upload_claim_deadline_at > clock_timestamp()
        AND upload_expected_sha256 IS NULL
      RETURNING id, project_id, upload_claim_id, storage_key, file_size_bytes, upload_expected_sha256, storage_destination_id;
    `;

    const result = await this.db.query<{
      id: string;
      project_id: string;
      upload_claim_id: string;
      storage_key: string;
      file_size_bytes: string;
      upload_expected_sha256: string;
      storage_destination_id?: string | null;
    }>(query, [
      intent.assetId,
      intent.projectId,
      intent.claimId,
      intent.storageKey,
      intent.fileSizeBytes,
      intent.expectedSha256,
      expectedDestinationId,
    ]);

    const row = result.rows[0];
    if (!row) {
      return { recorded: false, reason: "claim_invalid_or_expired" };
    }

    if (
      row.id !== intent.assetId ||
      row.project_id !== intent.projectId ||
      row.upload_claim_id !== intent.claimId ||
      row.storage_key !== intent.storageKey ||
      (row.storage_destination_id ?? null) !== expectedDestinationId ||
      Number(row.file_size_bytes) !== intent.fileSizeBytes ||
      row.upload_expected_sha256 !== intent.expectedSha256
    ) {
      throw new Error("Upload checksum intent acknowledgement mismatch");
    }

    return { recorded: true };
  }

  /**
   * Reads persisted upload claim state and expected checksum intent directly from PostgreSQL.
   */
  async getClaimedUploadIntent(
    projectId: string,
    assetId: string,
    claimId: string,
  ): Promise<ClaimedUploadState> {
    const query = `
      SELECT
        status,
        upload_claim_id,
        storage_key,
        storage_destination_id,
        file_size_bytes,
        upload_expected_sha256,
        upload_claim_deadline_at > clock_timestamp() AS claim_active
      FROM media_assets
      WHERE id = $1 AND project_id = $2;
    `;

    const result = await this.db.query<{
      status: string;
      upload_claim_id: string | null;
      storage_key: string;
      storage_destination_id?: string | null;
      file_size_bytes: string;
      upload_expected_sha256: string | null;
      claim_active: boolean | null;
    }>(query, [assetId, projectId]);

    const row = result.rows[0];
    if (!row) return { kind: "not_found" };
    if (row.upload_claim_id === null) return { kind: "unclaimed" };
    if (row.upload_claim_id !== claimId) return { kind: "stale_claim" };
    if (row.status === "ready") return { kind: "ready" };
    if (row.status === "failed") return { kind: "failed" };
    if (row.status !== "uploading") return { kind: "not_uploading" };
    if (row.upload_expected_sha256 === null) {
      return { kind: "missing_expected_checksum" };
    }

    const storageDestinationId = row.storage_destination_id ?? null;
    const fileSizeBytes = Number(row.file_size_bytes);
    if (
      !Number.isSafeInteger(fileSizeBytes) ||
      fileSizeBytes <= 0 ||
      !SHA256_HEX_PATTERN.test(row.upload_expected_sha256) ||
      row.storage_key !== expectedClaimStorageKey(projectId, assetId, claimId) ||
      (storageDestinationId !== null &&
        !isValidStorageDestinationId(storageDestinationId))
    ) {
      return { kind: "invalid_intent" };
    }

    return {
      kind: "uploading",
      claimActive: row.claim_active === true,
      intent: {
        assetId,
        projectId,
        claimId,
        storageKey: row.storage_key,
        storageDestinationId,
        fileSizeBytes,
        expectedSha256: row.upload_expected_sha256,
      },
    };
  }

  private async insertInitialJobsAndOutbox(
    client: PoolClient,
    assetRow: { id: string; project_id: string },
  ): Promise<void> {
    const initialJobs = [
      {
        id: uuidv7(),
        operation: "extract_metadata",
        parameters: {},
      },
      {
        id: uuidv7(),
        operation: "generate_thumbnail",
        parameters: { offset_seconds: 1.0 },
      },
    ];

    const insertJobQuery = `
      INSERT INTO processing_jobs (
        id,
        project_id,
        media_asset_id,
        operation,
        parameters,
        status,
        current_attempt_number,
        created_at
      )
      VALUES ($1, $2, $3, $4, $5, 'queued', 0, NOW());
    `;

    const insertOutboxQuery = `
      INSERT INTO outbox_events (
        id,
        aggregate_type,
        aggregate_id,
        event_type,
        payload,
        created_at
      )
      VALUES ($1, 'processing_job', $2, 'processing_job.created', $3, NOW());
    `;

    for (const job of initialJobs) {
      await client.query(insertJobQuery, [
        job.id,
        assetRow.project_id,
        assetRow.id,
        job.operation,
        JSON.stringify(job.parameters),
      ]);

      const outboxEventId = uuidv7();
      const payload = {
        jobId: job.id,
        projectId: assetRow.project_id,
        mediaAssetId: assetRow.id,
        operation: job.operation,
        parameters: job.parameters,
      };
      await client.query(insertOutboxQuery, [
        outboxEventId,
        job.id,
        JSON.stringify(payload),
      ]);
    }
  }

  /**
   * Finalizes a claimed upload AFTER verified immutable storage publication has already completed.
   * Holds a short fenced PostgreSQL transaction with no storage I/O inside.
   *
   * An error after sending COMMIT requires a status read to confirm the outcome.
   */
  async finalizeClaimedUpload(
    intent: ClaimedUploadIntent,
  ): Promise<MediaAssetPublic> {
    if (!isValidClaimedUploadIntent(intent)) {
      throw new InvalidStateTransitionError(
        `Cannot finalize asset "${intent.assetId}": upload intent is invalid`,
      );
    }

    let client: PoolClient | undefined;
    let transactionOpen = false;
    let commitAttempted = false;
    try {
      client = await this.db.connect();
      transactionOpen = true;
      await client.query("BEGIN");
      await client.query("SET LOCAL statement_timeout = '5s'");
      await client.query("SET LOCAL idle_in_transaction_session_timeout = '10s'");

      const expectedDestinationId = intent.storageDestinationId ?? null;
      const updateAssetQuery = `
        WITH locked AS MATERIALIZED (
          SELECT id AS locked_id FROM media_assets
          WHERE id = $1
            AND project_id = $2
            AND status = 'uploading'
            AND upload_claim_id = $3::uuid
            AND storage_key = $4
            AND file_size_bytes = $5
            AND upload_expected_sha256 = $6
            AND storage_destination_id IS NOT DISTINCT FROM $7::varchar
          FOR UPDATE
        )
        UPDATE media_assets
        SET status = 'ready',
            uploaded_bytes = $5,
            upload_token_hash = NULL,
            upload_token_expires_at = NULL,
            updated_at = NOW()
        FROM locked
        WHERE id = locked_id AND upload_claim_deadline_at > clock_timestamp()
        RETURNING id, project_id, status, processing_mode, original_filename, mime_type, file_size_bytes, uploaded_bytes, transcoding_config, created_at, updated_at;
      `;

      const assetResult = await client.query<{
        id: string;
        project_id: string;
        status: string;
        processing_mode?: string | null;
        original_filename: string;
        mime_type: string;
        file_size_bytes: string;
        uploaded_bytes: string;
        transcoding_config: TranscodingConfig | null;
        created_at: Date;
        updated_at: Date;
      }>(updateAssetQuery, [
        intent.assetId,
        intent.projectId,
        intent.claimId,
        intent.storageKey,
        intent.fileSizeBytes,
        intent.expectedSha256,
        expectedDestinationId,
      ]);

      if (assetResult.rowCount === 0) {
        throw new InvalidStateTransitionError(
          `Cannot finalize asset "${intent.assetId}": upload state, claim, or expected checksum is no longer valid`,
        );
      }

      const assetRow = assetResult.rows[0]!;
      await this.insertInitialJobsAndOutbox(client, assetRow);

      const publicAsset: MediaAssetPublic = {
        id: assetRow.id,
        project_id: assetRow.project_id,
        status: assetRow.status,
        processing_mode: normalizeProcessingMode(assetRow.processing_mode),
        original_filename: assetRow.original_filename,
        mime_type: assetRow.mime_type,
        file_size_bytes: Number(assetRow.file_size_bytes),
        uploaded_bytes: Number(assetRow.uploaded_bytes),
        created_at: assetRow.created_at.toISOString(),
        updated_at: assetRow.updated_at.toISOString(),
      };

      if (
        assetRow.transcoding_config !== null &&
        assetRow.transcoding_config !== undefined
      ) {
        publicAsset.transcoding_config = assetRow.transcoding_config;
      }

      const active = await client.query(
        `SELECT 1 FROM media_assets
         WHERE id = $1
           AND project_id = $2
           AND status = 'ready'
           AND upload_claim_id = $3::uuid
           AND storage_key = $4
           AND file_size_bytes = $5
           AND upload_expected_sha256 = $6
           AND storage_destination_id IS NOT DISTINCT FROM $7::varchar
           AND upload_claim_deadline_at > clock_timestamp()`,
        [
          intent.assetId,
          intent.projectId,
          intent.claimId,
          intent.storageKey,
          intent.fileSizeBytes,
          intent.expectedSha256,
          expectedDestinationId,
        ],
      );
      if (active.rowCount !== 1) {
        throw new InvalidStateTransitionError(
          "Upload claim expired before finalization",
        );
      }

      commitAttempted = true;
      await client.query("COMMIT");
      transactionOpen = false;
      return publicAsset;
    } catch (err) {
      if (client && transactionOpen) {
        try {
          await client.query("ROLLBACK");
          transactionOpen = false;
        } catch {
          // Discard clients whose transaction state could not be settled.
        }
      }
      if (!commitAttempted && !(err instanceof InvalidStateTransitionError)) {
        throw new UploadNotCommittedError(
          "Upload finalization failed before COMMIT",
          { cause: err },
        );
      }
      throw err;
    } finally {
      client?.release(transactionOpen);
    }
  }

  /**
   * Finalizes successful upload of media asset atomically in a single PostgreSQL transaction.
   *
   * 1. Strictly enforces state transition: uploading -> ready.
   * 2. Creates the required background processing job records (extract_metadata, generate_thumbnail).
   * 3. Inserts corresponding transactional outbox event records for reliable queue dispatch.
   *
   * Claimless internal callers can finalize only legacy rows.
   * An error after sending COMMIT requires a status read to confirm the outcome.
   */
  async finalizeUpload(
    assetId: string,
    uploadedBytes: number,
    claim?: { id: string; publish: () => Promise<void> },
  ): Promise<MediaAssetPublic> {
    let client: PoolClient | undefined;
    let transactionOpen = false;
    let commitAttempted = false;
    try {
      client = await this.db.connect();
      transactionOpen = true;
      await client.query("BEGIN");
      if (claim) {
        await client.query("SET LOCAL statement_timeout = '5s'");
        await client.query("SET LOCAL idle_in_transaction_session_timeout = '10s'");
      }

      // 1. Transition media asset from 'uploading' to 'ready'
      const updateAssetQuery = `
        WITH locked AS MATERIALIZED (
          SELECT id AS locked_id FROM media_assets
          WHERE id = $1 AND status = 'uploading'
            AND upload_claim_id IS NOT DISTINCT FROM $3::uuid
          FOR UPDATE
        )
        UPDATE media_assets
        SET status = 'ready',\
            uploaded_bytes = $2,\
            upload_token_hash = NULL,\
            upload_token_expires_at = NULL,\
            updated_at = NOW()\
        FROM locked
        WHERE id = locked_id AND ($3::uuid IS NULL OR upload_claim_deadline_at > clock_timestamp())
        RETURNING id, project_id, status, processing_mode, original_filename, mime_type, file_size_bytes, uploaded_bytes, transcoding_config, created_at, updated_at;
      `;

      const assetResult = await client.query<{
        id: string;
        project_id: string;
        status: string;
        processing_mode?: string | null;
        original_filename: string;
        mime_type: string;
        file_size_bytes: string;
        uploaded_bytes: string;
        transcoding_config: TranscodingConfig | null;
        created_at: Date;
        updated_at: Date;
      }>(updateAssetQuery, [assetId, uploadedBytes, claim?.id ?? null]);

      if (assetResult.rowCount === 0) {
        throw new InvalidStateTransitionError(
          `Cannot finalize asset "${assetId}": upload state or claim is no longer valid`,
        );
      }

      const assetRow = assetResult.rows[0]!;

      // The transition is still uncommitted and holds the asset row lock.
      await claim?.publish();

      // 2. Insert processing job records and corresponding transactional outbox events
      await this.insertInitialJobsAndOutbox(client, assetRow);

      const publicAsset: MediaAssetPublic = {
        id: assetRow.id,
        project_id: assetRow.project_id,
        status: assetRow.status,
        processing_mode: normalizeProcessingMode(assetRow.processing_mode),
        original_filename: assetRow.original_filename,
        mime_type: assetRow.mime_type,
        file_size_bytes: Number(assetRow.file_size_bytes),
        uploaded_bytes: Number(assetRow.uploaded_bytes),
        created_at: assetRow.created_at.toISOString(),
        updated_at: assetRow.updated_at.toISOString(),
      };

      if (
        assetRow.transcoding_config !== null &&
        assetRow.transcoding_config !== undefined
      ) {
        publicAsset.transcoding_config = assetRow.transcoding_config;
      }

      if (claim) {
        const active = await client.query(
          `SELECT 1 FROM media_assets
           WHERE id = $1 AND upload_claim_id = $2 AND upload_claim_deadline_at > clock_timestamp()`,
          [assetId, claim.id],
        );
        if (active.rowCount !== 1)
          throw new InvalidStateTransitionError("Upload claim expired before finalization");
      }
      commitAttempted = true;
      await client.query("COMMIT");
      transactionOpen = false;
      return publicAsset;
    } catch (err) {
      if (client && transactionOpen) {
        try {
          await client.query("ROLLBACK");
          transactionOpen = false;
        } catch {
          // Discard clients whose transaction state could not be settled.
        }
      }
      if (!commitAttempted && !(err instanceof InvalidStateTransitionError))
        throw new UploadNotCommittedError("Upload finalization failed before COMMIT", { cause: err });
      throw err;
    } finally {
      client?.release(transactionOpen);
    }
  }

  /**
   * Checks current asset status.
   */
  async checkAssetStatus(assetId: string, claimId: string | null = null): Promise<string | null> {
    const query = `
      SELECT status
      FROM media_assets
      WHERE id = $1 AND upload_claim_id IS NOT DISTINCT FROM $2::uuid;
    `;
    const result = await this.db.query<{ status: string }>(query, [assetId, claimId]);
    return result.rows[0]?.status ?? null;
  }

  /**
   * Transitions an asset from 'uploading' to 'failed' on unrecoverable stream error
   * and atomically releases its processing capacity reservation in the same statement.
   */
  async markUploadFailed(assetId: string, claimId: string | null = null): Promise<boolean> {
    const query = `
      WITH locked AS MATERIALIZED (
        SELECT id AS locked_id FROM media_assets
        WHERE id = $1 AND status = 'uploading'
          AND upload_claim_id IS NOT DISTINCT FROM $2::uuid
        FOR UPDATE
      ),
      updated AS (
        UPDATE media_assets
        SET status = 'failed',
            upload_token_hash = NULL,
            upload_token_expires_at = NULL,
            updated_at = NOW()
        FROM locked
        WHERE id = locked_id AND ($2::uuid IS NULL OR upload_claim_deadline_at > clock_timestamp())
        RETURNING media_assets.id, media_assets.project_id
      ),
      released AS (
        UPDATE processing_capacity_reservations r
        SET released_at = GREATEST(r.acquired_at, clock_timestamp()),
            release_reason = 'upload_failed',
            updated_at = clock_timestamp()
        FROM updated u
        WHERE r.media_asset_id = u.id
          AND r.project_id = u.project_id
          AND r.released_at IS NULL
        RETURNING r.media_asset_id
      )
      SELECT u.id, (SELECT COUNT(*)::int FROM released) AS released_count
      FROM updated u;
    `;
    const result = await this.db.query<{ id: string; released_count?: number }>(
      query,
      [assetId, claimId],
    );
    if (result.rowCount === 1 && Number(result.rows[0]?.released_count ?? 0) > 0) {
      this.getCapacityMetrics().recordRelease("upload_failed", "direct");
    }
    return result.rowCount === 1;
  }

  /**
   * Retrieves public media asset metadata for a project.
   */
  async getMediaAsset(
    projectId: string,
    assetId: string,
  ): Promise<MediaAssetPublic | null> {
    const query = `
      SELECT
        a.id,
        a.project_id,
        a.status,
        a.processing_mode,
        a.original_filename,
        a.mime_type,
        a.file_size_bytes,
        a.uploaded_bytes,
        a.transcoding_config,
        a.metadata,
        a.created_at,
        a.updated_at,
        a.export_expired_at,
        a.export_original_deleted_at,
        a.export_outputs_deleted_at,
        export_clock.effective_settled_at,
        export_clock.effective_expires_at,
        export_clock.export_is_expired,
        COALESCE((
          SELECT jsonb_agg(jsonb_build_object('operation', j.operation, 'profile', j.parameters->>'profile', 'status', j.status)
                           ORDER BY j.created_at, j.id)
          FROM processing_jobs j WHERE j.media_asset_id = a.id
        ), '[]'::jsonb) AS output_jobs,
        ARRAY(SELECT CASE WHEN o.output_type = 'thumbnail' THEN 'thumbnail' ELSE o.logical_key END
          FROM media_outputs o WHERE o.media_asset_id = a.id AND o.is_current
            AND o.output_type IN ('thumbnail', 'rendition')) AS current_output_keys
      FROM media_assets a
      ${exportClockLateralJoin("a")}
      WHERE a.id = $1 AND a.project_id = $2;
    `;

    const result = await this.db.query<{
      id: string;
      project_id: string;
      status: string;
      processing_mode?: string | null;
      original_filename: string;
      mime_type: string;
      file_size_bytes: string;
      uploaded_bytes: string;
      transcoding_config: TranscodingConfig | null;
      metadata: Record<string, any> | null;
      created_at: Date;
      updated_at: Date;
      export_expired_at?: Date | null;
      export_original_deleted_at?: Date | null;
      export_outputs_deleted_at?: Date | null;
      effective_settled_at?: Date | null;
      effective_expires_at?: Date | null;
      export_is_expired?: boolean | null;
      output_jobs: OutputJob[];
      current_output_keys: string[];
    }>(query, [assetId, projectId]);

    const row = result.rows[0];
    if (!row) {
      return null;
    }

    const processingMode = normalizeProcessingMode(row.processing_mode);
    const isExport = processingMode === "export";
    const isExportExpired = isExport && row.export_is_expired === true;
    const outputMetaMap = new Map<string, OutputIdentityMeta>();

    // Query media_outputs for current thumbnail
    const thumbQuery = `
      SELECT id, version, mime_type, file_size_bytes, width, height, export_confirmed_at, created_at
      FROM media_outputs
      WHERE media_asset_id = $1 AND output_type = 'thumbnail' AND is_current = true;
    `;
    const thumbResult = await this.db.query<{
      id: string;
      version?: number;
      mime_type: string;
      file_size_bytes: string;
      width: number | null;
      height: number | null;
      export_confirmed_at?: Date | null;
      created_at: Date;
    }>(thumbQuery, [assetId]);

    let thumbnail: ThumbnailInfo | undefined = undefined;

    if (thumbResult.rows.length > 0) {
      const tRow = thumbResult.rows[0]!;
      const confirmedAt = tRow.export_confirmed_at
        ? tRow.export_confirmed_at.toISOString()
        : null;
      if (isExport && tRow.id && tRow.version !== undefined) {
        outputMetaMap.set("thumbnail", {
          outputId: tRow.id,
          version: tRow.version,
          confirmedAt,
        });
      }
      thumbnail = {
        status: isExportExpired ? "expired" : "ready",
        ...(isExportExpired ? {} : { url: `/v1/media/${assetId}/thumbnail` }),
        ...(isExport && tRow.id ? { output_id: tRow.id } : {}),
        ...(isExport && tRow.version !== undefined ? { version: tRow.version } : {}),
        ...(isExport ? { confirmed_at: confirmedAt } : {}),
        mime_type: tRow.mime_type,
        width: tRow.width,
        height: tRow.height,
        file_size_bytes: Number(tRow.file_size_bytes),
        created_at: tRow.created_at.toISOString(),
      };
    } else {
      // Check if a thumbnail job is queued/processing or failed
      const jobQuery = `
        SELECT status
        FROM processing_jobs
        WHERE media_asset_id = $1 AND operation = 'generate_thumbnail'
        ORDER BY created_at DESC
        LIMIT 1;
      `;
      const jobResult = await this.db.query<{ status: string }>(jobQuery, [
        assetId,
      ]);
      if (jobResult.rows.length > 0) {
        const jStatus = jobResult.rows[0]!.status;
        if (jStatus === "queued" || jStatus === "processing") {
          thumbnail = { status: "processing" };
        } else if (jStatus === "failed") {
          thumbnail = { status: "failed" };
        }
      }
    }

    // Query processing_jobs for transcode operations
    const transcodeJobsQuery = `
      SELECT id, status, parameters, completed_at
      FROM processing_jobs
      WHERE media_asset_id = $1 AND operation = 'transcode'
      ORDER BY created_at ASC;
    `;
    const transcodeJobsResult = await this.db.query<{
      id: string;
      status: string;
      parameters: any;
      completed_at: Date | null;
    }>(transcodeJobsQuery, [assetId]);

    // Query current rendition outputs from media_outputs
    const currentOutputsRes = await this.db.query<{
      id?: string;
      logical_key: string;
      version: number;
      storage_key: string;
      mime_type: string;
      file_size_bytes: string;
      width: number | null;
      height: number | null;
      export_confirmed_at?: Date | null;
      created_at: Date;
    }>(
      `SELECT id, logical_key, version, storage_key, mime_type, file_size_bytes, width, height, export_confirmed_at, created_at
       FROM media_outputs
       WHERE media_asset_id = $1 AND output_type = 'rendition' AND is_current = true;`,
      [assetId],
    );

    const currentOutputsMap = new Map(
      currentOutputsRes.rows.map((r) => [r.logical_key, r]),
    );
    if (isExport) {
      for (const r of currentOutputsRes.rows) {
        if (r.id && r.version !== undefined) {
          outputMetaMap.set(r.logical_key, {
            outputId: r.id,
            version: r.version,
            confirmedAt: r.export_confirmed_at
              ? r.export_confirmed_at.toISOString()
              : null,
          });
        }
      }
    }

    const meta = row.metadata;
    const transcodeMeta = meta?.transcoding;
    const skippedProfiles = (transcodeMeta?.skipped ??
      meta?.skipped_profiles) as SkippedProfile[] | undefined;

    let transcoding: TranscodingStatusInfo | undefined = undefined;

    if (
      transcodeJobsResult.rows.length > 0 ||
      (skippedProfiles && skippedProfiles.length > 0) ||
      transcodeMeta
    ) {
      const renditions: TranscodingRenditionInfo[] =
        transcodeJobsResult.rows.map((r) => {
          const params =
            typeof r.parameters === "string"
              ? JSON.parse(r.parameters)
              : r.parameters;
          const profile = params?.profile as TranscodingProfileName;
          const matchingOutput = currentOutputsMap.get(`rendition_${profile}`);

          const rendition: TranscodingRenditionInfo = {
            profile,
            status:
              matchingOutput && r.status === "completed" && isExportExpired
                ? "expired"
                : r.status,
            target_width: params?.targetWidth,
            target_height: params?.targetHeight,
            job_id: r.id,
          };

          if (matchingOutput && r.status === "completed") {
            rendition.width = matchingOutput.width ?? undefined;
            rendition.height = matchingOutput.height ?? undefined;
            rendition.file_size_bytes = Number(matchingOutput.file_size_bytes);
            rendition.mime_type = matchingOutput.mime_type;
            rendition.version = matchingOutput.version;
            rendition.completed_at = r.completed_at
              ? r.completed_at.toISOString()
              : matchingOutput.created_at.toISOString();
            if (isExport) {
              if (matchingOutput.id) rendition.output_id = matchingOutput.id;
              rendition.confirmed_at = matchingOutput.export_confirmed_at
                ? matchingOutput.export_confirmed_at.toISOString()
                : null;
            }
            if (!isExportExpired) {
              rendition.url = `/v1/media/${assetId}/renditions/${profile}`;
            }
          }

          return rendition;
        });

      transcoding = {
        mode: transcodeMeta?.mode,
        skipped: skippedProfiles ?? [],
        renditions,
      };
    }

    const exportPublic = buildExportLifecyclePublic(row);
    const publicAsset: MediaAssetPublic = {
      id: row.id,
      project_id: row.project_id,
      status: row.status,
      processing_mode: processingMode,
      original_filename: row.original_filename,
      mime_type: row.mime_type,
      file_size_bytes: Number(row.file_size_bytes),
      uploaded_bytes: Number(row.uploaded_bytes),
      created_at: row.created_at.toISOString(),
      updated_at: row.updated_at.toISOString(),
      ...(exportPublic ? { export: exportPublic } : {}),
      output_status: describeAssetOutputs({
        id: row.id,
        status: row.status,
        transcodingConfig: row.transcoding_config,
        jobs: row.output_jobs,
        currentOutputs: row.current_output_keys,
        skipped: skippedProfiles,
        processingMode,
        exportExpired: isExportExpired,
        outputMetadata: outputMetaMap,
      }),
    };

    if (
      row.transcoding_config !== null &&
      row.transcoding_config !== undefined
    ) {
      publicAsset.transcoding_config = row.transcoding_config;
    }

    if (thumbnail !== undefined) {
      publicAsset.thumbnail = thumbnail;
    }

    if (transcoding !== undefined) {
      publicAsset.transcoding = transcoding;
    }

    if (skippedProfiles && skippedProfiles.length > 0) {
      publicAsset.skipped_profiles = skippedProfiles;
    }

    return publicAsset;
  }

  /**
   * Retrieves current thumbnail storage key and metadata for an authorized media asset.
   */
  async getThumbnail(
    projectId: string,
    assetId: string,
  ): Promise<ThumbnailDeliveryResult | null> {
    const query = `
      SELECT
        mo.storage_key,
        mo.storage_destination_id,
        mo.mime_type,
        mo.file_size_bytes,
        ma.processing_mode,
        export_clock.export_is_expired
      FROM media_outputs mo
      JOIN media_assets ma ON ma.id = mo.media_asset_id
      ${exportClockLateralJoin("ma")}
      WHERE mo.media_asset_id = $1
        AND ma.project_id = $2
        AND mo.output_type = 'thumbnail'
        AND mo.is_current = true;
    `;
    const result = await this.db.query<{
      storage_key: string;
      storage_destination_id?: string | null;
      mime_type: string;
      file_size_bytes: string;
      processing_mode?: string | null;
      export_is_expired?: boolean | null;
    }>(query, [assetId, projectId]);

    const row = result.rows[0];
    if (!row) {
      const assetCheck = await this.db.query<{
        processing_mode?: string | null;
        export_is_expired?: boolean | null;
      }>(
        `SELECT ma.processing_mode, export_clock.export_is_expired
         FROM media_assets ma
         ${exportClockLateralJoin("ma")}
         WHERE ma.id = $1 AND ma.project_id = $2;`,
        [assetId, projectId],
      );
      if (
        assetCheck.rows[0]?.processing_mode === "export" &&
        assetCheck.rows[0]?.export_is_expired === true
      ) {
        return { status: "expired" };
      }
      return null;
    }

    const processingMode = normalizeProcessingMode(row.processing_mode);
    if (processingMode === "export" && row.export_is_expired === true) {
      return { status: "expired" };
    }

    return {
      status: "ready",
      storageKey: row.storage_key,
      storageDestinationId: row.storage_destination_id ?? null,
      mimeType: row.mime_type,
      fileSizeBytes: Number(row.file_size_bytes),
      processingMode,
    };
  }

  /**
   * Retrieves current rendition delivery info and metadata for an authorized media asset.
   */
  async getRendition(
    projectId: string,
    assetId: string,
    profile: string,
  ): Promise<RenditionDeliveryResult> {
    const validProfiles = ["360p", "480p", "720p", "1080p"];
    if (!validProfiles.includes(profile)) {
      return { status: "invalid_profile" };
    }

    // Verify media asset exists and belongs to project
    const assetRes = await this.db.query<{
      id: string;
      processing_mode?: string | null;
    }>(
      `SELECT id FROM media_assets WHERE id = $1 AND project_id = $2;`,
      [assetId, projectId],
    );
    if (!assetRes.rows[0]) {
      return { status: "asset_not_found" };
    }

    const logicalKey = `rendition_${profile}`;

    // Query current output, transcode job status, and export expiration state
    const outputQuery = `
      SELECT
        mo.storage_key,
        mo.storage_destination_id,
        mo.mime_type,
        mo.file_size_bytes,
        mo.width,
        mo.height,
        mo.version,
        pj.status AS job_status,
        ma.processing_mode,
        export_clock.export_is_expired
      FROM processing_jobs pj
      JOIN media_assets ma ON ma.id = pj.media_asset_id AND ma.project_id = pj.project_id
      ${exportClockLateralJoin("ma")}
      LEFT JOIN media_outputs mo ON mo.media_asset_id = pj.media_asset_id
                                 AND mo.logical_key = $2
                                 AND mo.output_type = 'rendition'
                                 AND mo.is_current = true
      WHERE pj.media_asset_id = $1
        AND pj.project_id = $4
        AND pj.operation = 'transcode'
        AND pj.parameters->>'profile' = $3
      ORDER BY pj.created_at DESC, pj.id DESC
      LIMIT 1;
    `;

    const result = await this.db.query<{
      storage_key: string | null;
      storage_destination_id?: string | null;
      mime_type: string | null;
      file_size_bytes: string | null;
      width: number | null;
      height: number | null;
      version: number | null;
      job_status: string;
      processing_mode?: string | null;
      export_is_expired?: boolean | null;
    }>(outputQuery, [assetId, logicalKey, profile, projectId]);

    const row = result.rows[0];
    if (!row) {
      const exportCheck = await this.db.query<{
        processing_mode?: string | null;
        export_is_expired?: boolean | null;
      }>(
        `SELECT ma.processing_mode, export_clock.export_is_expired
         FROM media_assets ma
         ${exportClockLateralJoin("ma")}
         WHERE ma.id = $1 AND ma.project_id = $2;`,
        [assetId, projectId],
      );
      const exportRow = exportCheck.rows[0];
      const mode = normalizeProcessingMode(exportRow?.processing_mode);
      if (mode === "export" && exportRow?.export_is_expired === true) {
        return { status: "expired", processingMode: mode };
      }
      return { status: "not_found", processingMode: mode };
    }

    const processingMode = normalizeProcessingMode(row.processing_mode);
    if (processingMode === "export" && row.export_is_expired === true) {
      return { status: "expired", processingMode };
    }

    if (row.storage_key && row.file_size_bytes) {
      return {
        status: "ready",
        processingMode,
        storageKey: row.storage_key,
        storageDestinationId: row.storage_destination_id ?? null,
        mimeType: row.mime_type ?? "video/mp4",
        fileSizeBytes: Number(row.file_size_bytes),
        width: row.width ?? undefined,
        height: row.height ?? undefined,
        version: row.version ?? undefined,
      };
    }

    if (row.job_status === "queued" || row.job_status === "processing") {
      return { status: "processing", processingMode };
    }

    if (row.job_status === "failed") {
      return { status: "failed", processingMode };
    }

    return { status: "not_found", processingMode };
  }

  /**
   * Idempotently confirms customer copy of a specific export output ID and version.
   * Does not shorten retention or hide downloads.
   */
  async confirmExportOutput(
    projectId: string,
    assetId: string,
    outputId: string,
    version: number,
  ): Promise<ConfirmExportOutputOutcome> {
    const assetRes = await this.db.query<{
      id: string;
      processing_mode?: string | null;
      effective_expires_at?: Date | null;
      export_is_expired?: boolean | null;
    }>(
      `SELECT a.id, a.processing_mode, export_clock.effective_expires_at, export_clock.export_is_expired
       FROM media_assets a
       ${exportClockLateralJoin("a")}
       WHERE a.id = $1 AND a.project_id = $2;`,
      [assetId, projectId],
    );
    const assetRow = assetRes.rows[0];
    if (!assetRow) {
      return { status: "asset_not_found" };
    }
    if (assetRow.processing_mode !== "export") {
      return { status: "invalid_processing_mode" };
    }

    const existingRes = await this.db.query<{
      id: string;
      output_type: "thumbnail" | "rendition";
      logical_key: string;
      version: number;
      export_confirmed_at: Date | null;
    }>(
      `SELECT id, output_type, logical_key, version, export_confirmed_at
       FROM media_outputs
       WHERE id = $1 AND media_asset_id = $2 AND version = $3;`,
      [outputId, assetId, version],
    );
    const existing = existingRes.rows[0];
    if (!existing) {
      return { status: "output_not_found" };
    }
    if (existing.export_confirmed_at) {
      return {
        status: "confirmed",
        result: {
          asset_id: assetId,
          output_id: existing.id,
          version: existing.version,
          output_type: existing.output_type,
          logical_key: existing.logical_key,
          confirmed_at: existing.export_confirmed_at.toISOString(),
          expires_at: assetRow.effective_expires_at
            ? assetRow.effective_expires_at.toISOString()
            : null,
        },
      };
    }
    if (assetRow.export_is_expired === true) {
      return { status: "export_expired" };
    }

    const updatedRes = await this.db.query<{
      id: string;
      output_type: "thumbnail" | "rendition";
      logical_key: string;
      version: number;
      export_confirmed_at: Date;
      effective_expires_at: Date | null;
    }>(
      `WITH asset_state AS (
         SELECT a.id, a.processing_mode,
                export_clock.effective_expires_at,
                export_clock.export_is_expired
         FROM media_assets a
         ${exportClockLateralJoin("a")}
         WHERE a.id = $1 AND a.project_id = $2
       )
       UPDATE media_outputs mo
       SET export_confirmed_at = COALESCE(mo.export_confirmed_at, clock_timestamp())
       FROM asset_state s
       WHERE mo.id = $3
         AND mo.media_asset_id = s.id
         AND mo.version = $4
         AND s.processing_mode = 'export'
         AND (mo.export_confirmed_at IS NOT NULL OR NOT s.export_is_expired)
       RETURNING mo.id, mo.output_type, mo.logical_key, mo.version, mo.export_confirmed_at,
                 s.effective_expires_at;`,
      [assetId, projectId, outputId, version],
    );
    const confirmed = updatedRes.rows[0];
    if (!confirmed) {
      const recheck = await this.db.query<{
        export_is_expired?: boolean | null;
      }>(
        `SELECT export_clock.export_is_expired
         FROM media_assets a
         ${exportClockLateralJoin("a")}
         WHERE a.id = $1 AND a.project_id = $2;`,
        [assetId, projectId],
      );
      if (recheck.rows[0]?.export_is_expired === true) {
        return { status: "export_expired" };
      }
      return { status: "output_not_found" };
    }

    return {
      status: "confirmed",
      result: {
        asset_id: assetId,
        output_id: confirmed.id,
        version: confirmed.version,
        output_type: confirmed.output_type,
        logical_key: confirmed.logical_key,
        confirmed_at: confirmed.export_confirmed_at.toISOString(),
        expires_at: confirmed.effective_expires_at
          ? confirmed.effective_expires_at.toISOString()
          : null,
      },
    };
  }
}
