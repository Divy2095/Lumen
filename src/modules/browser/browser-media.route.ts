import type { FastifyPluginAsync } from "fastify";
import { MediaService } from "../media/media.service.js";
import type { RegisterMediaInput } from "../media/media.types.js";
import {
  deliverRenditionFile,
  deliverThumbnailFile,
  resolveDeliveryBackend,
} from "../media/rendition-delivery.js";
import { registrationBodySchema } from "../media/media.schema.js";
import { InvalidTranscodingConfigError } from "../media/transcoding-profiles.js";
import {
  defaultStorageService,
  type StorageService,
} from "../../shared/storage/local-storage.service.js";
import type { ObjectStorageReader } from "../../shared/storage/object-reader.js";
import type { StorageRuntime } from "../../shared/storage/storage-runtime.js";
import {
  BrowserContextService,
  requireBrowserProject,
} from "./browser-context.service.js";
import {
  enforceRateLimit,
  normalizeClientIp,
  projectRateLimit,
} from "../../plugins/rate-limit.js";
import { BrowserMediaService } from "./browser-media.service.js";
import {
  browserAssetParams,
  browserErrorResponses,
  browserRegistrationResponse,
  browserRenditionParams,
  browserStatusResponse,
} from "./browser-media.schema.js";

export const browserMediaRoutes: FastifyPluginAsync<{
  storageRuntime?: StorageRuntime;
  storage?: Pick<StorageService, "resolvePath" | "fileExists">;
  objectReader?: ObjectStorageReader;
}> = async (fastify, options) => {
  const media = new MediaService(fastify.db, options.storageRuntime);
  const browserMedia = new BrowserMediaService(fastify.db);
  const context = new BrowserContextService(fastify.db);
  const storage = options.storage ?? defaultStorageService;
  const preHandler = [
    fastify.authenticateClerk,
    requireBrowserProject(context),
  ];

  fastify.addHook("onRequest", async (request, reply) => {
    reply.header("Cache-Control", "no-store");
    if (request.method === "OPTIONS") {
      return;
    }
    const failClosed = request.method !== "GET" && request.method !== "HEAD";
    await enforceRateLimit(fastify, reply, {
      bucket: "preAuth",
      subject: `ip:${normalizeClientIp(request.ip)}`,
      failClosed,
    });
  });

  fastify.post(
    "/v1/browser/media",
    {
      preHandler: [
        ...preHandler,
        projectRateLimit(
          fastify,
          "mediaRegister",
          true,
          (req) => req.browserProject?.id,
        ),
      ],
      // Reject authority fields before Fastify removes additional body properties.
      preValidation: async (request, reply) => {
        for (const source of [request.body, request.query]) {
          if (
            source &&
            typeof source === "object" &&
            ["account_id", "project_id", "accountId", "projectId"].some((key) =>
              Object.hasOwn(source, key),
            )
          ) {
            return reply
              .status(400)
              .send({
                error: "bad_request",
                message: "Account and project selection is not accepted.",
              });
          }
        }
      },
      schema: {
        body: registrationBodySchema(),
        response: {
          201: browserRegistrationResponse,
          ...browserErrorResponses,
        },
      },
    },
    async (request, reply) => {
      const body = request.body as RegisterMediaInput;
      try {
        const registered = await media.registerMedia(
          request.browserProject!.id,
          {
            ...body,
            original_filename: body.original_filename.replace(/^.*[\\/]/, ""),
          },
        );
        return reply.status(201).send(registered);
      } catch (error) {
        if (error instanceof InvalidTranscodingConfigError) {
          return reply
            .status(400)
            .send({ error: "bad_request", message: error.message });
        }
        throw error;
      }
    },
  );

  fastify.get(
    "/v1/browser/media/:id",
    {
      preHandler: [
        ...preHandler,
        projectRateLimit(
          fastify,
          "mediaStatus",
          false,
          (req) => req.browserProject?.id,
        ),
      ],
      schema: {
        params: browserAssetParams,
        response: { 200: browserStatusResponse, ...browserErrorResponses },
      },
    },
    async (request, reply) => {
      const { id } = request.params as { id: string };
      const asset = await browserMedia.getStatus(
        request.browserProject!.id,
        id,
      );
      if (!asset)
        return reply
          .status(404)
          .send({
            error: "asset_not_found",
            message: "Media asset not found in this project",
          });
      return reply.send(asset);
    },
  );

  fastify.get(
    "/v1/browser/media/:id/thumbnail",
    {
      preHandler: [
        ...preHandler,
        projectRateLimit(
          fastify,
          "mediaDelivery",
          false,
          (req) => req.browserProject?.id,
        ),
      ],
      schema: {
        params: browserAssetParams,
        response: {
          200: { type: "string", format: "binary" },
          ...browserErrorResponses,
        },
      },
    },
    async (request, reply) => {
      const { id } = request.params as { id: string };
      const thumbnail = await media.getThumbnail(
        request.browserProject!.id,
        id,
      );
      if (!thumbnail)
        return reply
          .status(404)
          .send({
            error: "thumbnail_not_found",
            message: "Thumbnail not found or not ready",
          });
      if (thumbnail.status === "expired") {
        return reply.status(410).send({
          error: "export_expired",
          message: "Export retention window has expired for this media asset",
        });
      }
      const deliveryBackend = resolveDeliveryBackend({
        storageRuntime: options.storageRuntime,
        storageDestinationId: thumbnail.storageDestinationId,
        fallbackStorage: storage,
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
        unavailable: () =>
          reply.status(404).send({
            error: "thumbnail_not_found",
            message: "Thumbnail not found or not ready",
          }),
      });
    },
  );

  fastify.get(
    "/v1/browser/media/:id/renditions/:profile",
    {
      preHandler: [
        ...preHandler,
        projectRateLimit(
          fastify,
          "mediaDelivery",
          false,
          (req) => req.browserProject?.id,
        ),
      ],
      schema: {
        params: browserRenditionParams,
        response: {
          200: { type: "string", format: "binary" },
          206: { type: "string", format: "binary" },
          ...browserErrorResponses,
        },
      },
    },
    async (request, reply) => {
      const { id, profile } = request.params as { id: string; profile: string };
      const rendition = await media.getRendition(
        request.browserProject!.id,
        id,
        profile,
      );
      const unavailable = () =>
        reply.status(404).send({
          error: "rendition_not_found",
          message: "Rendition is not available",
        });
      if (rendition.status === "expired") {
        return reply.status(410).send({
          error: "export_expired",
          message: "Export retention window has expired for this media asset",
        });
      }
      if (rendition.status === "asset_not_found") {
        return reply.status(404).send({
          error: "asset_not_found",
          message: "Media asset not found in this project",
        });
      }
      if (rendition.status === "processing" || rendition.status === "failed") {
        const processing = rendition.status === "processing";
        return reply.status(409).send({
          error: processing ? "rendition_processing" : "rendition_failed",
          message: processing
            ? "Rendition is still processing"
            : "Rendition processing failed",
        });
      }
      if (rendition.status !== "ready") {
        return unavailable();
      }

      const deliveryBackend = resolveDeliveryBackend({
        storageRuntime: options.storageRuntime,
        storageDestinationId: rendition.storageDestinationId,
        fallbackStorage: storage,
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
        unavailable,
      });
    },
  );
};
