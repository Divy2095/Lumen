import type { FastifyPluginAsync } from "fastify";
import {
  preAuthRateLimit,
  projectRateLimit,
} from "../../plugins/rate-limit.js";
import {
  BrowserContextService,
  requireBrowserProject,
} from "./browser-context.service.js";

export const browserProjectRoutes: FastifyPluginAsync = async (fastify) => {
  const context = new BrowserContextService(fastify.db);

  fastify.get(
    "/v1/browser/project",
    {
      onRequest: [
        async (_request, reply) => {
          reply.header("Cache-Control", "no-store");
        },
        preAuthRateLimit(fastify, false),
      ],
      preHandler: [
        fastify.authenticateClerk,
        requireBrowserProject(context),
        projectRateLimit(
          fastify,
          "projectRead",
          false,
          (req) => req.browserProject?.id,
        ),
      ],
    },
    async (request, reply) => {
      return reply.send(request.browserProject!);
    },
  );
};
