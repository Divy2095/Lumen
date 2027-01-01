import type { FastifyPluginAsync, FastifyReply } from "fastify";
import { ProvisioningError, type DatabaseTarget } from "../auth/provisioning.service.js";
import { enforceRateLimit, normalizeClientIp } from "../../plugins/rate-limit.js";
import { DashboardService } from "./dashboard.service.js";

type ProjectParams = { projectId: string };
type KeyParams = ProjectParams & { keyId: string };
type NameBody = { name: string };
type ProcessingModeBody = { processing_mode: "hosted" | "export" };
type KeyBody = NameBody & { expiresAt?: string };

const projectPath = "/v1/browser/dashboard/projects";
const nameBody = {
  type: "object", required: ["name"], additionalProperties: false,
  properties: { name: { type: "string", minLength: 1, maxLength: 100 } },
};
const processingModeBody = {
  type: "object", required: ["processing_mode"], additionalProperties: false,
  properties: { processing_mode: { type: "string", enum: ["hosted", "export"] } },
};
const keyBody = {
  ...nameBody,
  properties: { ...nameBody.properties, expiresAt: { type: "string", maxLength: 24 } },
};

function failure(error: unknown, reply: FastifyReply) {
  if (!(error instanceof ProvisioningError)) throw error;
  switch (error.code) {
    case "INVALID_UUID":
      return reply.code(400).send({ error: "invalid_id", message: "Choose a valid project or key." });
    case "INVALID_NAME":
      return reply.code(400).send({ error: "invalid_name", message: "Enter a name between 1 and 100 characters." });
    case "INVALID_EXPIRATION":
      return reply.code(400).send({ error: "invalid_expiration", message: "Choose an expiration date in the future." });
    case "PROJECT_NOT_FOUND":
    case "KEY_NOT_FOUND":
      return reply.code(404).send({ error: "not_found", message: "This project or key is unavailable." });
    case "PROJECT_INACTIVE":
    case "PREDECESSOR_INACTIVE":
      return reply.code(409).send({ error: "inactive", message: "This project or key is no longer active." });
    case "COMMIT_OUTCOME_UNKNOWN":
      return reply.code(503).send({ error: "outcome_unknown", message: "Refresh the list to check whether the change succeeded." });
    default:
      throw error;
  }
}

export const dashboardRoutes: FastifyPluginAsync<{ target: DatabaseTarget }> = async (app, { target }) => {
  const service = new DashboardService(app.db, target);
  app.addHook("onRequest", async (request, reply) => {
    reply.header("Cache-Control", "no-store");
    if (request.method === "OPTIONS") {
      return;
    }
    const failClosed = request.method !== "GET" && request.method !== "HEAD";
    await enforceRateLimit(app, reply, {
      bucket: "preAuth",
      subject: `ip:${normalizeClientIp(request.ip)}`,
      failClosed,
    });
  });
  app.addHook("preHandler", app.authenticateClerk);
  app.addHook("preHandler", async (request, reply) => {
    const subject = request.clerkIdentity?.subject;
    if (!subject) {
      return;
    }
    const isRead = request.method === "GET" || request.method === "HEAD";
    await enforceRateLimit(app, reply, {
      bucket: isRead ? "dashboardRead" : "dashboardWrite",
      subject: `identity:${subject}`,
      failClosed: !isRead,
    });
  });
  app.setErrorHandler((error, _request, reply) => failure(error, reply));

  app.get(projectPath, async (request) => ({
    projects: await service.listProjects(request.clerkIdentity!),
  }));
  app.post<{ Body: NameBody }>(projectPath, { schema: { body: nameBody } }, async (request, reply) =>
    reply.code(201).send(await service.createProject(request.clerkIdentity!, request.body.name)),
  );
  app.patch<{ Params: ProjectParams; Body: NameBody }>(
    `${projectPath}/:projectId`, { schema: { body: nameBody } },
    async (request) => service.renameProject(request.clerkIdentity!, request.params.projectId, request.body.name),
  );
  app.patch<{ Params: ProjectParams; Body: ProcessingModeBody }>(
    `${projectPath}/:projectId/processing-mode`, { schema: { body: processingModeBody } },
    async (request) => service.setProcessingMode(request.clerkIdentity!, request.params.projectId, request.body.processing_mode),
  );
  app.get<{ Params: ProjectParams }>(`${projectPath}/:projectId/keys`, async (request) => ({
    keys: await service.listKeys(request.clerkIdentity!, request.params.projectId),
  }));
  app.post<{ Params: ProjectParams; Body: KeyBody }>(
    `${projectPath}/:projectId/keys`, { schema: { body: keyBody } },
    async (request, reply) => reply.code(201).send(
      await service.issueKey(request.clerkIdentity!, request.params.projectId, request.body),
    ),
  );
  app.post<{ Params: KeyParams; Body: KeyBody }>(
    `${projectPath}/:projectId/keys/:keyId/rotate`, { schema: { body: keyBody } },
    async (request, reply) => reply.code(201).send(
      await service.rotateKey(request.clerkIdentity!, request.params.projectId, request.params.keyId, request.body),
    ),
  );
  app.post<{ Params: KeyParams }>(`${projectPath}/:projectId/keys/:keyId/revoke`, async (request) =>
    service.revokeKey(request.clerkIdentity!, request.params.projectId, request.params.keyId),
  );
};
