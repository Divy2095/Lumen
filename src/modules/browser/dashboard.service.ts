import { randomUUID } from "node:crypto";
import type { Pool } from "pg";
import { ClerkIdentityResolver } from "../auth/clerk-identity.service.js";
import type { VerifiedClerkIdentity } from "../auth/clerk.service.js";
import {
  ProvisioningError,
  ProvisioningService,
  validateId,
  validateName,
  type DatabaseTarget,
  type IssueKeyInput,
  type Project,
} from "../auth/provisioning.service.js";

type DashboardProject = Pick<Project, "id" | "name" | "status">;
type KeyFields = Pick<IssueKeyInput, "name" | "expiresAt">;

export class DashboardService {
  constructor(
    private readonly db: Pick<Pool, "query" | "connect">,
    private readonly target: DatabaseTarget,
  ) {}

  async listProjects(identity: VerifiedClerkIdentity): Promise<DashboardProject[]> {
    const accountId = await new ClerkIdentityResolver(this.db).resolveAccountId(identity);
    if (!accountId) return [];
    return (await this.db.query<DashboardProject>(
      "SELECT id, name, status FROM projects WHERE account_id = $1 ORDER BY created_at, id",
      [accountId],
    )).rows;
  }

  async createProject(identity: VerifiedClerkIdentity, rawName: string): Promise<DashboardProject> {
    const name = validateName(rawName);
    const projectId = randomUUID();
    const client = await this.db.connect();
    let discard = false;
    try {
      const identities = new ClerkIdentityResolver(client);
      const provisioning = new ProvisioningService(client, this.target);
      return await provisioning.transaction({ projectId }, async () => {
        let accountId = await identities.resolveAccountId(identity);
        if (!accountId) {
          // The same unique identity link arbitrates concurrent dashboard and CLI
          // onboarding. Roll back the candidate account if another writer wins.
          await client.query("SAVEPOINT dashboard_account");
          const candidate = randomUUID();
          await client.query("INSERT INTO accounts (id) VALUES ($1)", [candidate]);
          const link = await client.query(
            `INSERT INTO account_identities (account_id, provider, provider_subject)
             VALUES ($1, 'clerk', $2)
             ON CONFLICT (provider, provider_subject) DO NOTHING`,
            [candidate, identity.subject],
          );
          if (link.rowCount === 1) {
            accountId = candidate;
          } else {
            await client.query("ROLLBACK TO SAVEPOINT dashboard_account");
            accountId = await identities.resolveAccountId(identity);
            if (!accountId) throw new ProvisioningError("DATABASE_OPERATION_FAILED");
          }
          await client.query("RELEASE SAVEPOINT dashboard_account");
        }
        const result = await client.query<DashboardProject>(
          `INSERT INTO projects (id, account_id, name) VALUES ($1, $2, $3)
           RETURNING id, name, status`,
          [projectId, accountId, name],
        );
        if (!result.rows[0]) throw new ProvisioningError("DATABASE_OPERATION_FAILED");
        return result.rows[0];
      });
    } catch (error) {
      discard = true;
      throw error;
    } finally {
      client.release(discard);
    }
  }

  async renameProject(identity: VerifiedClerkIdentity, rawId: string, rawName: string) {
    const id = validateId(rawId);
    const name = validateName(rawName);
    const accountId = await new ClerkIdentityResolver(this.db).resolveAccountId(identity);
    if (!accountId) throw new ProvisioningError("PROJECT_NOT_FOUND");
    const result = await this.db.query<DashboardProject>(
      `UPDATE projects SET name = $3, updated_at = clock_timestamp()
       WHERE id = $1 AND account_id = $2 AND status = 'active'
       RETURNING id, name, status`,
      [id, accountId, name],
    );
    if (!result.rows[0]) throw new ProvisioningError("PROJECT_NOT_FOUND");
    return result.rows[0];
  }

  async setProcessingMode(
    identity: VerifiedClerkIdentity,
    rawId: string,
    processingMode: "hosted" | "export",
  ) {
    const id = validateId(rawId);
    const accountId = await new ClerkIdentityResolver(this.db).resolveAccountId(identity);
    if (!accountId) throw new ProvisioningError("PROJECT_NOT_FOUND");
    const result = await this.db.query<DashboardProject & { processing_mode: "hosted" | "export" }>(
      `UPDATE projects SET processing_mode = $3, updated_at = clock_timestamp()
       WHERE id = $1 AND account_id = $2 AND status = 'active'
       RETURNING id, name, status, processing_mode`,
      [id, accountId, processingMode],
    );
    if (!result.rows[0]) throw new ProvisioningError("PROJECT_NOT_FOUND");
    return result.rows[0];
  }

  private async withKeys<T>(
    identity: VerifiedClerkIdentity,
    action: (keys: ReturnType<typeof ProvisioningService.forAccount>) => Promise<T>,
  ) {
    const client = await this.db.connect();
    let discard = false;
    try {
      const accountId = await new ClerkIdentityResolver(client).resolveAccountId(identity);
      if (!accountId) throw new ProvisioningError("PROJECT_NOT_FOUND");
      return await action(ProvisioningService.forAccount(client, this.target, accountId));
    } catch (error) {
      discard = !(error instanceof ProvisioningError) ||
        ["COMMIT_OUTCOME_UNKNOWN", "DATABASE_OPERATION_FAILED"].includes(error.code);
      throw error;
    } finally {
      client.release(discard);
    }
  }

  listKeys(identity: VerifiedClerkIdentity, projectId: string) {
    return this.withKeys(identity, (keys) => keys.listKeys(projectId));
  }

  issueKey(identity: VerifiedClerkIdentity, projectId: string, input: KeyFields) {
    return this.withKeys(identity, (keys) => keys.issueKey({
      projectId, name: input.name,
      ...(input.expiresAt !== undefined ? { expiresAt: input.expiresAt } : {}),
    }));
  }

  rotateKey(identity: VerifiedClerkIdentity, projectId: string, keyId: string, input: KeyFields) {
    return this.withKeys(identity, (keys) => keys.rotateKey({
      projectId, keyId, name: input.name,
      ...(input.expiresAt !== undefined ? { expiresAt: input.expiresAt } : {}),
    }));
  }

  revokeKey(identity: VerifiedClerkIdentity, projectId: string, keyId: string) {
    return this.withKeys(identity, (keys) => keys.revokeKey({ projectId, keyId }));
  }
}
