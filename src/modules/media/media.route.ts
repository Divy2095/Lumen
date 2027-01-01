import type { FastifyPluginAsync } from "fastify";
import { pipeline } from "node:stream/promises";
import { MediaService } from "./media.service.js";
import {
  UploadClaimOutcomeUnknownError,
  UploadNotCommittedError,
} from "./media.types.js";
import {
  defaultProcessingCapacityMetrics,
  type ProcessingCapacityMetrics,
} from "./processing-capacity.js";
import { getProcessingCapacityConfig } from "../../config/processing-capacity.js";
import { Mp4StreamInspector } from "./mp4-validator.js";
import {
  createLocalOriginalUploadPublisher,
  createSha256Transform,
  verifyLocalTempUploadFile,
  verifyOriginalWithIntent,
  type ClaimedUploadIntent,
  type OriginalUploadPublisher,
} from "./upload-publication.js";
import {
  defaultStorageService,
  type StorageService,
} from "../../shared/storage/local-storage.service.js";
import type { ObjectStorageReader } from "../../shared/storage/object-reader.js";
import {
  UnconfiguredStorageDestinationError,
  type StorageRuntime,
} from "../../shared/storage/storage-runtime.js";
import { getStorageConfig } from "../../config/storage.js";
import { InvalidTranscodingConfigError } from "./transcoding-profiles.js";
import {
  assetIdParamsSchema,
  confirmExportOutputBodySchema,
  registrationBodySchema,
} from "./media.schema.js";
import {
  deliverRenditionFile,
  deliverThumbnailFile,
  resolveDeliveryBackend,
} from "./rendition-delivery.js";
import {
  enforceRateLimit,
  normalizeClientIp,
  preAuthRateLimit,
  projectRateLimit,
} from "../../plugins/rate-limit.js";

export interface MediaRoutesOptions {
  storageRuntime?: StorageRuntime;
  originalPublisher?: OriginalUploadPublisher;
  objectReader?: ObjectStorageReader;
  publicationTimeoutMs?: number;
  maxActiveVideosPerProject?: number | undefined;
  capacityMetrics?: ProcessingCapacityMetrics | undefined;
}

function resolveUploadBackend(
  storageRuntime: StorageRuntime | undefined,
  storageDestinationId: string | null | undefined,
  fallbackPublisher: OriginalUploadPublisher,
  fallbackTimeoutMs: number | undefined,
): {
  resolvedDestinationId: string | undefined;
  originalPublisher: OriginalUploadPublisher;
  scratchStorage: StorageService;
  publicationTimeoutMs: number;
} {
  if (storageRuntime) {
    const dest = storageRuntime.resolveDestination(
      storageDestinationId ?? null,
    );
    return {
      resolvedDestinationId: dest.id,
      originalPublisher: dest.originalPublisher,
      scratchStorage: dest.scratchStorage,
      publicationTimeoutMs: dest.publicationTimeoutMs,
    };
  }
  if (typeof storageDestinationId === "string") {
    throw new UnconfiguredStorageDestinationError(storageDestinationId);
  }
  return {
    resolvedDestinationId: undefined,
    originalPublisher: fallbackPublisher,
    scratchStorage: defaultStorageService,
    publicationTimeoutMs: fallbackTimeoutMs ?? 0,
  };
}

export const mediaRoutes: FastifyPluginAsync<MediaRoutesOptions> = async (
  fastify,
  options,
) => {
  const capacityConfig = getProcessingCapacityConfig({
    maxActiveVideosPerProject: options.maxActiveVideosPerProject,
  });
  const capacityMetrics =
    options.capacityMetrics ?? defaultProcessingCapacityMetrics;
  const mediaService = new MediaService(fastify.db, options.storageRuntime, {
    maxActiveVideosPerProject: capacityConfig.maxActiveVideosPerProject,
    metrics: capacityMetrics,
  });
  const fallbackOriginalPublisher =
    options.originalPublisher ??
    createLocalOriginalUploadPublisher(defaultStorageService);

  try {
    await defaultStorageService.init();
    if (options.storageRuntime) {
      for (const dest of options.storageRuntime.destinations.values()) {
        if (
          dest.backend === "local" &&
          dest.localStorage !== defaultStorageService
        ) {
          await dest.localStorage.init();
        }
      }
    }
  } catch {
    throw new Error("Unable to initialize local media storage");
  }

  // GET /v1/project (Read-only inspection of authenticated project settings)
  fastify.get(
    "/v1/project",
    {
      onRequest: [
        async (_request, reply) => {
          reply.header("Cache-Control", "no-store");
        },
        preAuthRateLimit(fastify, false),
      ],
      preHandler: [
        (fastify as any).authenticateApiKey,
        projectRateLimit(fastify, "projectRead", false, (req) => req.project?.id),
      ],
    },
    async (request, reply) => {
      const project = request.project!;
      const settings = await mediaService.getProjectSettings(project.id);
      if (!settings) {
        return reply.status(404).send({
          error: "project_not_found",
          message: "Project not found",
        });
      }
      return reply.status(200).send(settings);
    },
  );

  // POST /v1/media (Register media asset upload intent)
  fastify.post(
    "/v1/media",
    {
      onRequest: [preAuthRateLimit(fastify, true)],
      preHandler: [
        (fastify as any).authenticateApiKey,
        projectRateLimit(fastify, "mediaRegister", true, (req) => req.project?.id),
      ],
      schema: {
        body: registrationBodySchema(),
      },
    },
    async (request, reply) => {
      const project = request.project!;
      const body = request.body as {
        original_filename: string;
        mime_type: string;
        file_size_bytes: number;
        transcoding?: any;
      };

      // Strip directory path characters to prevent traversal
      const sanitizedFilename = body.original_filename.replace(/^.*[\\/]/, "");

      try {
        const asset = await mediaService.registerMedia(project.id, {
          original_filename: sanitizedFilename,
          mime_type: body.mime_type,
          file_size_bytes: body.file_size_bytes,
          transcoding: body.transcoding,
        });

        return reply.status(201).send(asset);
      } catch (err: any) {
        if (err instanceof InvalidTranscodingConfigError) {
          return reply.status(400).send({
            error: "bad_request",
            message: err.message,
          });
        }
        throw err;
      }
    },
  );

  // PUT /v1/media/:id/upload (Direct streaming MP4 upload)
  fastify.put("/v1/media/:id/upload", async (request, reply) => {
    // 0. Pre-auth IP admission before parsing headers, querying DB, or reading bytes.
    if (
      !(await enforceRateLimit(fastify, reply, {
        bucket: "uploadIp",
        subject: `ip:${normalizeClientIp(request.ip)}`,
        failClosed: true,
        closeOnReject: true,
      }))
    ) {
      return;
    }

    const { id: assetId } = request.params as { id: string };
    const storageConfig = getStorageConfig();

    // 1. Verify Authorization Bearer token header
    const authHeader = request.headers.authorization;
    if (!authHeader || !authHeader.startsWith("Bearer ")) {
      return reply.status(401).send({
        error: "unauthorized",
        message: "Missing or invalid upload token in Authorization header",
      });
    }
    const rawUploadToken = authHeader.slice(7).trim();

    // 2. Validate Content-Type (must be video/mp4 with optional parameters or application/octet-stream)
    const rawContentType = request.headers["content-type"];
    if (!rawContentType) {
      return reply.status(415).send({
        error: "unsupported_media_type",
        message:
          "Missing Content-Type header. Expected video/mp4 or application/octet-stream",
      });
    }
    const normalizedCt = rawContentType.split(";")[0]?.trim().toLowerCase();
    if (
      normalizedCt !== "video/mp4" &&
      normalizedCt !== "application/octet-stream"
    ) {
      return reply.status(415).send({
        error: "unsupported_media_type",
        message: `Unsupported Content-Type "${rawContentType}". Expected video/mp4 or application/octet-stream`,
      });
    }

    // 3. Content-Length header validation
    const contentLengthHeader = request.headers["content-length"];
    if (!contentLengthHeader) {
      return reply.status(411).send({
        error: "length_required",
        message: "Content-Length header is required for media upload",
      });
    }

    const contentLength = Number(contentLengthHeader);
    if (!Number.isInteger(contentLength) || contentLength <= 0) {
      return reply.status(400).send({
        error: "invalid_content_length",
        message: "Content-Length header must be a positive integer",
      });
    }

    if (contentLength > storageConfig.maxUploadSizeBytes) {
      return reply.status(413).send({
        error: "payload_too_large",
        message: `Upload exceeds maximum allowed size of ${storageConfig.maxUploadSizeBytes} bytes (100 MB)`,
      });
    }

    // 4. Preflight check: authenticate token and inspect asset state without leaking
    const preflight = await mediaService.findAssetForUploadPreflight(
      assetId,
      rawUploadToken,
    );
    if (!preflight.claimed) {
      switch (preflight.reason) {
        case "invalid_token":
          return reply.status(401).send({
            error: "unauthorized",
            message: "Invalid upload credentials",
          });
        case "expired":
          return reply.status(403).send({
            error: "token_expired",
            message: "Upload token has expired",
          });
        case "already_uploaded":
          return reply.status(409).send({
            error: "asset_already_uploaded",
            message: "This media asset has already been ingested",
          });
        case "in_progress_or_consumed":
        default:
          return reply.status(409).send({
            error: "upload_in_progress_or_consumed",
            message:
              "Upload token has already been consumed or an upload is already in progress",
          });
      }
    }

    // Verify Content-Length matches registered file_size_bytes before consuming token
    if (contentLength !== preflight.asset.fileSizeBytes) {
      return reply.status(400).send({
        error: "content_length_mismatch",
        message: `Content-Length header (${contentLength}) does not match declared file_size_bytes (${preflight.asset.fileSizeBytes})`,
      });
    }

    // Resolve destination before consuming upload token so claim deadline uses its PUT+HEAD budget.
    const expectedDestinationId = preflight.asset.storageDestinationId ?? null;
    const uploadTarget = resolveUploadBackend(
      options.storageRuntime,
      expectedDestinationId,
      fallbackOriginalPublisher,
      options.publicationTimeoutMs,
    );

    // Project-scoped upload admission strictly before token consumption or reading bytes.
    if (
      !(await enforceRateLimit(fastify, reply, {
        bucket: "uploadProject",
        subject: `project:${preflight.asset.projectId}`,
        failClosed: true,
        closeOnReject: true,
      }))
    ) {
      return;
    }

    // 5. Atomically lock project, check processing capacity, claim upload token, and reserve slot.
    let claimResult: Awaited<ReturnType<MediaService["claimUploadToken"]>>;
    try {
      claimResult = await mediaService.claimUploadToken(
        assetId,
        rawUploadToken,
        storageConfig.maxUploadDurationMs,
        uploadTarget.publicationTimeoutMs,
        expectedDestinationId,
        uploadTarget.resolvedDestinationId,
        preflight.asset.projectId,
      );
    } catch (claimErr) {
      if (claimErr instanceof UploadClaimOutcomeUnknownError) {
        fastify.log.error(
          {
            event: "processing_capacity.claim_outcome_unknown",
            requestId: request.id,
            projectId: preflight.asset.projectId,
            assetId,
          },
          "Upload claim COMMIT outcome is unknown; returning 500 without opening writer",
        );
        return reply.status(500).send({
          error: "internal_error",
          message: "An internal error occurred during upload admission",
        });
      }
      throw claimErr;
    }
    if (!claimResult.claimed) {
      switch (claimResult.reason) {
        case "invalid_token":
          return reply.status(401).send({
            error: "unauthorized",
            message: "Invalid upload credentials",
          });
        case "expired":
          return reply.status(403).send({
            error: "token_expired",
            message: "Upload token has expired",
          });
        case "already_uploaded":
          return reply.status(409).send({
            error: "asset_already_uploaded",
            message: "This media asset has already been ingested",
          });
        case "processing_capacity_exceeded": {
          reply.header("Cache-Control", "no-store");
          reply.header("Connection", "close");
          fastify.log.info(
            {
              event: "processing_capacity.rejected",
              requestId: request.id,
              projectId: preflight.asset.projectId,
              assetId,
              reason: "processing_capacity_exceeded",
              activeCount: claimResult.activeCount,
              limit: claimResult.limit,
              rejectionsTotal: capacityMetrics.snapshot().rejectionsTotal,
            },
            "Upload claim rejected due to project processing capacity; token preserved",
          );
          return reply.status(429).send({
            error: "processing_capacity_exceeded",
            message:
              "Project has reached its active video processing capacity limit",
          });
        }
        case "in_progress_or_consumed":
        default:
          return reply.status(409).send({
            error: "upload_in_progress_or_consumed",
            message:
              "Upload token has already been consumed or an upload is already in progress",
          });
      }
    }

    const asset = claimResult.asset;
    fastify.log.info(
      {
        event: "processing_capacity.reserved",
        requestId: request.id,
        projectId: asset.projectId,
        assetId: asset.id,
        claimId: asset.claimId,
      },
      "Processing capacity slot reserved for upload claim",
    );
    const pinnedDestinationId = asset.storageDestinationId ?? null;
    const expectedPinnedDestinationId =
      uploadTarget.resolvedDestinationId ?? expectedDestinationId;
    if (pinnedDestinationId !== expectedPinnedDestinationId) {
      throw new Error("Upload storage destination changed during claim");
    }

    // 6. Prepare temporary file stream and lifecycle trackers
    const tempFileName = `${asset.id}.${asset.claimId}.upload.tmp`;
    const { writeStream, tempFilePath } =
      uploadTarget.scratchStorage.createTempWriteStream(tempFileName);
    const inspector = new Mp4StreamInspector(asset.fileSizeBytes);
    const hashTransform = createSha256Transform();

    let tempFileConsumed = false;
    let tempCleanupDone = false;
    let publishedByThisAttempt = false;
    let ownsTempFile = false;
    writeStream.once("open", () => { ownsTempFile = true; });
    const cleanupTempFile = async () => {
      if (ownsTempFile && !tempFileConsumed && !tempCleanupDone) {
        tempCleanupDone = true;
        await uploadTarget.scratchStorage.unlinkFile(tempFilePath);
      }
    };
    const sendResponse = async (status: number, body: unknown) => {
      await cleanupTempFile();
      return reply.status(status).send(body);
    };
    let uploadSucceeded = false;
    let timedOut = false;
    let durationTimer: NodeJS.Timeout | null = null;
    let inactivityTimer: NodeJS.Timeout | null = null;

    const sock = request.raw.socket;
    const isMockSocket = !sock || sock.constructor.name === "MockSocket";

    // Safe stream teardown: unpipe and close socket on real HTTP to prevent unbounded reading
    const teardownStream = () => {
      request.raw.unpipe();
      if (!isMockSocket) {
        reply.header("Connection", "close");
        reply.raw.once("finish", () => {
          if (sock && !sock.destroyed) {
            sock.destroy();
          }
        });
      } else {
        request.raw.resume();
      }
    };

    const resetInactivityTimer = () => {
      if (inactivityTimer) clearTimeout(inactivityTimer);
      inactivityTimer = setTimeout(async () => {
        timedOut = true;
        fastify.log.warn(
          { assetId: asset.id },
          "Upload stream timed out due to inactivity",
        );
        try {
          await mediaService.markUploadFailed(asset.id, asset.claimId);
        } catch {}
        reply.header("Connection", "close");
        reply.status(408).send({
          error: "upload_timeout",
          message: "Upload stream timed out due to inactivity",
        });
        teardownStream();
        request.raw.destroy();
      }, storageConfig.uploadInactivityTimeoutMs);
    };

    durationTimer = setTimeout(async () => {
      timedOut = true;
      fastify.log.warn(
        { assetId: asset.id },
        "Upload exceeded maximum duration window",
      );
      try {
        await mediaService.markUploadFailed(asset.id, asset.claimId);
      } catch {}
      reply.header("Connection", "close");
      reply.status(408).send({
        error: "upload_timeout",
        message: "Upload exceeded maximum duration window",
      });
      teardownStream();
      request.raw.destroy();
    }, storageConfig.maxUploadDurationMs);

    request.raw.on("data", resetInactivityTimer);
    resetInactivityTimer();

    inspector.on("error", teardownStream);
    writeStream.on("error", teardownStream);
    request.raw.on("error", teardownStream);

    try {
      try {
        await pipeline(request.raw, inspector, hashTransform, writeStream);
      } finally {
        if (durationTimer) clearTimeout(durationTimer);
        if (inactivityTimer) clearTimeout(inactivityTimer);
        request.raw.off("data", resetInactivityTimer);
      }

      // If a timeout already fired, abort finalization
      if (timedOut) {
        return;
      }

      // Verify total bytes received match expected
      const receivedBytes = inspector.getBytesReceived();
      if (receivedBytes !== asset.fileSizeBytes) {
        const mismatchErr = new Error(
          `Stream byte count mismatch: received ${receivedBytes} bytes, expected ${asset.fileSizeBytes}`,
        );
        (mismatchErr as any).code = "ERR_STREAM_BYTE_MISMATCH";
        throw mismatchErr;
      }

      const expectedSha256 = hashTransform.getDigest();
      const tempVerification = await verifyLocalTempUploadFile(
        uploadTarget.scratchStorage,
        tempFilePath,
        asset.fileSizeBytes,
        expectedSha256,
      );
      if (tempVerification.status !== "matched") {
        throw new Error(
          `Temporary upload verification failed (${tempVerification.status})`,
        );
      }

      const intent: ClaimedUploadIntent = {
        assetId: asset.id,
        projectId: asset.projectId,
        claimId: asset.claimId,
        storageKey: asset.storageKey,
        storageDestinationId: pinnedDestinationId,
        fileSizeBytes: asset.fileSizeBytes,
        expectedSha256,
      };

      // 7. Persist write-once expected SHA-256 bound to claim/key/size before publication.
      let intentConfirmed = false;
      try {
        const recorded = await mediaService.recordUploadExpectedSha256(intent);
        if (!recorded.recorded) {
          fastify.log.warn(
            { assetId: asset.id, claimId: asset.claimId },
            "Expected upload checksum intent was rejected; skipping publication",
          );
          return sendResponse(500, {
            error: "internal_error",
            message: "An internal error occurred during upload finalization",
          });
        }
        intentConfirmed = true;
      } catch (intentErr: any) {
        fastify.log.warn(
          { assetId: asset.id, claimId: asset.claimId, err: intentErr?.message },
          "Expected upload checksum intent outcome uncertain; checking persisted state",
        );
        try {
          const persisted = await mediaService.getClaimedUploadIntent(
            intent.projectId,
            intent.assetId,
            intent.claimId,
          );
          if (
            persisted.kind === "uploading" &&
            persisted.claimActive &&
            persisted.intent.storageKey === intent.storageKey &&
            (persisted.intent.storageDestinationId ?? null) ===
              (intent.storageDestinationId ?? null) &&
            persisted.intent.fileSizeBytes === intent.fileSizeBytes &&
            persisted.intent.expectedSha256 === intent.expectedSha256
          ) {
            intentConfirmed = true;
          }
        } catch (readErr: any) {
          fastify.log.error(
            { assetId: asset.id, claimId: asset.claimId, err: readErr?.message },
            "Unable to confirm persisted upload checksum intent; skipping publication",
          );
        }
      }

      if (!intentConfirmed) {
        return sendResponse(500, {
          error: "internal_error",
          message: "An internal error occurred during upload finalization",
        });
      }

      // 8. Publish create-only immutable object OUTSIDE any PostgreSQL transaction/lock.
      try {
        const published = await uploadTarget.originalPublisher.publishOriginal(
          tempFilePath,
          intent,
        );
        tempFileConsumed = published.tempFileConsumed;
        publishedByThisAttempt = true;
      } catch (publishErr: any) {
        fastify.log.warn(
          { assetId: asset.id, claimId: asset.claimId, err: publishErr?.message },
          "Upload publication did not return cleanly; verifying destination object",
        );
        const destinationVerification = await verifyOriginalWithIntent(
          uploadTarget.originalPublisher,
          intent,
        );
        if (destinationVerification.status !== "matched") {
          fastify.log.error(
            {
              assetId: asset.id,
              claimId: asset.claimId,
              verification: destinationVerification.status,
              reason:
                "reason" in destinationVerification
                  ? destinationVerification.reason
                  : undefined,
            },
            "Upload publication unverified; retaining any existing object without finalization",
          );
          return sendResponse(500, {
            error: "internal_error",
            message: "An internal error occurred during upload finalization",
          });
        }
        // Safe adoption path: verified object matches persisted intent; do not delete on error.
      }

      // 9. Finalize PostgreSQL state (uploading -> ready) with a short fenced transaction.
      try {
        const publicAsset = await mediaService.finalizeClaimedUpload(intent);
        uploadSucceeded = true;
        fastify.log.info(
          { assetId: asset.id, bytes: receivedBytes },
          "Media asset upload finalized successfully",
        );
        return sendResponse(200, publicAsset);
      } catch (finalizeErr: any) {
        fastify.log.error(
          { assetId: asset.id, claimId: asset.claimId, err: finalizeErr?.message },
          "Exception during PostgreSQL finalization after publication",
        );

        // Reserve a terminal failure before removing only an object published by this attempt.
        // Ambiguous COMMIT outcomes and adopted/unowned objects must never be deleted.
        if (finalizeErr instanceof UploadNotCommittedError) {
          try {
            if (await mediaService.markUploadFailed(asset.id, asset.claimId)) {
              if (publishedByThisAttempt) {
                if (!uploadTarget.originalPublisher.removeUncommittedOriginal) {
                  fastify.log.warn(
                    { assetId: asset.id, storageKey: asset.storageKey },
                    "Adapter does not perform rollback deletion; retaining uncommitted original",
                  );
                } else if (
                  !(await uploadTarget.originalPublisher.removeUncommittedOriginal(intent))
                ) {
                  fastify.log.warn(
                    { assetId: asset.id, storageKey: asset.storageKey },
                    "Failed to remove unpublished original",
                  );
                }
              }
              return sendResponse(500, {
                error: "internal_error",
                message: "An internal error occurred during upload finalization",
              });
            }
          } catch (error) {
            fastify.log.warn({ assetId: asset.id, err: error }, "Upload failure cleanup could not be confirmed");
          }
        }

        // Only a positive read can confirm success. An older snapshot may miss COMMIT.
        let confirmedStatus: string | null = null;
        try {
          confirmedStatus = await mediaService.checkAssetStatus(asset.id, asset.claimId);
        } catch (statusCheckErr: any) {
          fastify.log.error(
            { assetId: asset.id, err: statusCheckErr?.message },
            "CRITICAL: Unable to verify asset status from database; commit outcome uncertain",
          );
        }

        if (confirmedStatus === "ready") {
          const publicAsset = await mediaService.getMediaAsset(
            asset.projectId,
            asset.id,
          );
          if (publicAsset) {
            uploadSucceeded = true;
            return sendResponse(200, publicAsset);
          }
        }

        fastify.log.error(
          { assetId: asset.id, storageKey: asset.storageKey },
          "Upload finalization not confirmed; preserving any published original",
        );

        return sendResponse(500, {
          error: "internal_error",
          message: "An internal error occurred during upload finalization",
        });
      }
    } catch (err: any) {
      if (timedOut) {
        return;
      }

      fastify.log.error(
        { assetId: asset.id, err: err?.message, code: err?.code },
        "Media asset upload failed during ingestion",
      );

      // Mark asset failed in DB
      try {
        await mediaService.markUploadFailed(asset.id, asset.claimId);
      } catch (markErr: any) {
        fastify.log.warn(
          { assetId: asset.id, err: markErr?.message },
          "Failed to mark asset as failed in DB",
        );
      }

      if (err?.code === "ERR_INVALID_CONTAINER") {
        return sendResponse(400, {
          error: "invalid_media_container",
          message: err.message,
        });
      }

      if (err?.code === "ERR_PAYLOAD_TOO_LARGE") {
        return sendResponse(413, {
          error: "payload_too_large",
          message: err.message,
        });
      }

      if (
        err?.code === "ERR_STREAM_TIMEOUT" ||
        err?.code === "ERR_UPLOAD_DURATION_EXCEEDED"
      ) {
        return sendResponse(408, {
          error: "upload_timeout",
          message: err.message,
        });
      }

      if (err?.code === "ERR_STREAM_BYTE_MISMATCH") {
        return sendResponse(400, {
          error: "stream_byte_mismatch",
          message: err.message,
        });
      }

      // Catch aborts or client disconnects
      if (
        err?.code === "ABORT_ERR" ||
        err?.name === "AbortError" ||
        err?.code === "ECONNRESET"
      ) {
        return sendResponse(400, {
          error: "client_disconnected",
          message: "Client disconnected before upload completed",
        });
      }

      return sendResponse(500, {
        error: "internal_error",
        message: "An internal error occurred during media ingestion",
      });
    } finally {
      if (durationTimer) clearTimeout(durationTimer);
      if (inactivityTimer) clearTimeout(inactivityTimer);
      request.raw.off("data", resetInactivityTimer);
      inspector.off("error", teardownStream);
      writeStream.off("error", teardownStream);
      request.raw.off("error", teardownStream);

      // Remove our exclusive temp file whenever it was not consumed by publication.
      await cleanupTempFile();
    }
  });

  // GET /v1/media/:id (Get media asset metadata)
  fastify.get(
    "/v1/media/:id",
    {
      onRequest: [preAuthRateLimit(fastify, false)],
      preHandler: [
        (fastify as any).authenticateApiKey,
        projectRateLimit(fastify, "mediaStatus", false, (req) => req.project?.id),
      ],
    },
    async (request, reply) => {
      const project = request.project!;
      const { id: assetId } = request.params as { id: string };

      const asset = await mediaService.getMediaAsset(project.id, assetId);
      if (!asset) {
        return reply.status(404).send({
          error: "asset_not_found",
          message: "Media asset not found in this project",
        });
      }

      return reply.status(200).send(asset);
    },
  );

  // POST /v1/media/:id/export/confirm (Idempotently confirm customer copy of an export output)
  fastify.post(
    "/v1/media/:id/export/confirm",
    {
      onRequest: [
        async (_request, reply) => {
          reply.header("Cache-Control", "no-store");
        },
        preAuthRateLimit(fastify, true),
      ],
      preHandler: [
        (fastify as any).authenticateApiKey,
        projectRateLimit(fastify, "projectWrite", true, (req) => req.project?.id),
      ],
      schema: {
        params: assetIdParamsSchema,
        body: confirmExportOutputBodySchema,
      },
    },
    async (request, reply) => {
      const project = request.project!;
      const { id: assetId } = request.params as { id: string };
      const { output_id: outputId, version } = request.body as {
        output_id: string;
        version: number;
      };

      const outcome = await mediaService.confirmExportOutput(
        project.id,
        assetId,
        outputId,
        version,
      );

      switch (outcome.status) {
        case "confirmed":
          return reply.status(200).send(outcome.result);
        case "asset_not_found":
          return reply.status(404).send({
            error: "asset_not_found",
            message: "Media asset not found in this project",
          });
        case "invalid_processing_mode":
          return reply.status(409).send({
            error: "invalid_processing_mode",
            message: "Export confirmation is only supported for export-mode assets",
          });
        case "output_not_found":
          return reply.status(404).send({
            error: "output_not_found",
            message: "Export output not found for this asset and version",
          });
        case "export_expired":
          return reply.status(410).send({
            error: "export_expired",
            message: "Export retention window has expired for this media asset",
          });
      }
    },
  );

  // GET /v1/media/:id/thumbnail (Stream thumbnail image)
  fastify.get(
    "/v1/media/:id/thumbnail",
    {
      onRequest: [preAuthRateLimit(fastify, false)],
      preHandler: [
        (fastify as any).authenticateApiKey,
        projectRateLimit(fastify, "mediaDelivery", false, (req) => req.project?.id),
      ],
    },
    async (request, reply) => {
      const project = request.project!;
      const { id: assetId } = request.params as { id: string };

      const thumbnail = await mediaService.getThumbnail(project.id, assetId);
      if (!thumbnail) {
        return reply.status(404).send({
          error: "thumbnail_not_found",
          message: "Thumbnail not found or not ready for this media asset",
        });
      }

      if (thumbnail.status === "expired") {
        reply.header("Cache-Control", "private, no-store");
        return reply.status(410).send({
          error: "export_expired",
          message: "Export retention window has expired for this media asset",
        });
      }

      const deliveryBackend = resolveDeliveryBackend({
        storageRuntime: options.storageRuntime,
        storageDestinationId: thumbnail.storageDestinationId,
        fallbackStorage: defaultStorageService,
        fallbackObjectReader: options.objectReader,
      });

      return deliverThumbnailFile({
        request,
        reply,
        storage: deliveryBackend.storage,
        objectReader: deliveryBackend.objectReader,
        storageKey: thumbnail.storageKey,
        mimeType: thumbnail.mimeType,
        fileSizeBytes: thumbnail.fileSizeBytes,
        cacheControl:
          thumbnail.processingMode === "export"
            ? "private, no-store"
            : "private, max-age=86400",
        unavailable: () =>
          reply.status(404).send({
            error: "thumbnail_not_found",
            message: "Thumbnail file is missing from storage",
          }),
      });
    },
  );

  // GET /v1/media/:id/renditions/:profile (Stream transcoded rendition MP4)
  fastify.get(
    "/v1/media/:id/renditions/:profile",
    {
      onRequest: [
        async (_request, reply) => {
          reply.header("Cache-Control", "no-store");
        },
        preAuthRateLimit(fastify, false),
      ],
      preHandler: [
        (fastify as any).authenticateApiKey,
        projectRateLimit(fastify, "mediaDelivery", false, (req) => req.project?.id),
      ],
      schema: {
        params: {
          type: "object",
          required: ["id", "profile"],
          properties: {
            id: {
              type: "string",
              pattern:
                "^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$",
            },
            profile: { type: "string" },
          },
        },
      },
    },
    async (request, reply) => {
      const project = request.project!;
      const { id: assetId, profile } = request.params as {
        id: string;
        profile: string;
      };

      const rendition = await mediaService.getRendition(
        project.id,
        assetId,
        profile,
      );

      if (rendition.processingMode === "export") {
        reply.header("Cache-Control", "private, no-store");
      }

      if (rendition.status === "expired") {
        return reply.status(410).send({
          error: "export_expired",
          message: "Export retention window has expired for this media asset",
        });
      }

      if (rendition.status === "asset_not_found") {
        return reply.status(404).send({
          error: "media_asset_not_found",
          message: "Media asset not found in this project",
        });
      }

      if (
        rendition.status === "invalid_profile" ||
        rendition.status === "not_found"
      ) {
        return reply.status(404).send({
          error: "rendition_not_found",
          message: `Rendition "${profile}" not found or not configured for this media asset`,
        });
      }

      if (rendition.status === "processing") {
        return reply.status(409).send({
          error: "rendition_processing",
          message: `Rendition "${profile}" is currently being processed`,
        });
      }

      if (rendition.status === "failed") {
        return reply.status(409).send({
          error: "rendition_failed",
          message: `Rendition "${profile}" processing failed`,
        });
      }

      // Ready: validate file handle and stream full or single byte-range MP4
      const deliveryBackend = resolveDeliveryBackend({
        storageRuntime: options.storageRuntime,
        storageDestinationId: rendition.storageDestinationId,
        fallbackStorage: defaultStorageService,
        fallbackObjectReader: options.objectReader,
      });

      return deliverRenditionFile({
        request,
        reply,
        storage: deliveryBackend.storage,
        objectReader: deliveryBackend.objectReader,
        storageKey: rendition.storageKey,
        mimeType: rendition.mimeType,
        fileSizeBytes: rendition.fileSizeBytes,
        unavailable: () =>
          reply.status(404).send({
            error: "rendition_not_found",
            message: "Rendition file is missing from storage",
          }),
      });
    },
  );
};

export default mediaRoutes;
