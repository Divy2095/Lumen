import { runWebhookCli } from "../modules/webhooks/webhook-management.cli.js";
import { UploadRecoveryService } from "../modules/media/upload-recovery.service.js";
import { UploadExpirationService } from "../modules/media/upload-expiration.service.js";
import {
  createBullMqDeliveryInspector,
  StuckWorkRecoveryService,
} from "../workers/stuck-work-recovery.js";
import { WebhookManagementService } from "../modules/webhooks/webhook-management.service.js";
import {
  WebhookEncryption,
  hostnameAllowlist,
} from "../modules/webhooks/webhook-security.js";
import { Client } from "pg";
import { createInterface } from "node:readline";
import { getDatabasePoolConfig } from "../database/pool.js";
import {
  ProvisioningError,
  ProvisioningService,
} from "../modules/auth/provisioning.service.js";
import {
  runProvisioningCli,
  type ProvisioningIO,
} from "../modules/auth/provisioning.cli.js";

const interactive = () =>
  process.stdin.isTTY === true && process.stdout.isTTY === true;
function write(message: string): Promise<void> {
  return new Promise((resolve, reject) => {
    process.stdout.write(`${message}\n`, (error) =>
      error ? reject(error) : resolve(),
    );
  });
}
// Handle stream errors without Node printing unsanitized connection/output details.
process.stdout.on("error", () => {});
process.stderr.on("error", () => {});
process.stdin.on("error", () => {});
const io: ProvisioningIO = {
  interactive,
  write,
  error: (message) => {
    process.stderr.write(`${message}\n`);
  },
  question: (prompt) =>
    new Promise((resolve, reject) => {
      const rl = createInterface({
        input: process.stdin,
        output: process.stdout,
        terminal: true,
      });
      rl.once("close", () =>
        reject(new ProvisioningError("CONFIRMATION_CANCELLED")),
      );
      rl.once("SIGINT", () => rl.close());
      rl.question(prompt, (answer) => {
        resolve(answer);
        rl.close();
      });
    }),
  reveal: async (secret, label = "API key") => {
    if (!interactive())
      throw new ProvisioningError("INTERACTIVE_TERMINAL_REQUIRED");
    await write(`${label} (shown once): ${secret}`);
  },
};

const webhook = process.argv[2]?.startsWith("webhook:") === true;
const uploadExpiration = process.argv[2] === "upload:expire";
const uploadRecovery = uploadExpiration || process.argv[2] === "upload:expired:list";
const jobRedispatch = process.argv[2] === "job:redispatch";
const jobRecovery = jobRedispatch || process.argv[2] === "job:recovery:report";
const boundedWrite = uploadExpiration || jobRedispatch;
const boundedRead = uploadRecovery || jobRecovery;
const checkedDatabaseConfig = (target: { database: string; role: string }) => {
  const config = getDatabasePoolConfig();
  const host = config.host ?? "127.0.0.1";
  if (
    config.database !== target.database ||
    config.user !== target.role ||
    !/^[A-Za-z0-9_./:\[\]-]{1,255}$/.test(host)
  )
    throw new ProvisioningError("DATABASE_IDENTITY_MISMATCH");
  return { config, endpoint: { host, port: config.port ?? 5432 } };
};
const openConnection = async ({ config, endpoint }: ReturnType<typeof checkedDatabaseConfig>) => {
  const client = new Client({
    ...config,
    application_name: "lumen-operator-provisioning",
    ...(boundedRead ? {
      statement_timeout: 5_000,
      query_timeout: 8_000,
    } : {}),
    ...(boundedWrite ? {
      connectionTimeoutMillis: 5_000,
      idle_in_transaction_session_timeout: 10_000,
    } : {}),
  });
  client.on("error", () => {});
  try {
    await client.connect();
  } catch {
    await client.end().catch(() => {});
    throw new ProvisioningError("DATABASE_OPERATION_FAILED");
  }
  return { client, endpoint };
};
const connect = async (target: { database: string; role: string }) => {
  const databaseConfig = checkedDatabaseConfig(target);
  const encryption = webhook
    ? WebhookEncryption.fromEnvironment(process.env)
    : undefined;
  const allowlist = webhook
    ? hostnameAllowlist(process.env.WEBHOOK_HOSTNAME_ALLOWLIST)
    : [];
  const redisInspector = jobRecovery
    ? createBullMqDeliveryInspector()
    : undefined;
  const { client, endpoint } = await openConnection(databaseConfig);
  const openRecoveryDb = async () => {
    const { client: operationClient } = await openConnection(checkedDatabaseConfig(target));
    const service = new ProvisioningService(operationClient, target);
    return {
      db: operationClient,
      verifyTarget: () => service.verifyTarget(),
      close: () => operationClient.end(),
    };
  };
  return {
    service: new ProvisioningService(client, target),
    uploadRecoveryService: new UploadRecoveryService(client),
    ...(uploadExpiration ? {
      uploadExpirationService: new UploadExpirationService(openRecoveryDb),
    } : {}),
    ...(redisInspector ? {
      stuckWorkRecoveryService: new StuckWorkRecoveryService(
        openRecoveryDb,
        redisInspector,
      ),
    } : {}),
    webhookService: encryption
      ? new WebhookManagementService(client, target, encryption, allowlist)
      : undefined,
    endpoint,
    close: async () => {
      try {
        await redisInspector?.close();
      } finally {
        await client.end();
      }
    },
  };
};
process.exitCode = webhook
  ? await runWebhookCli(process.argv.slice(2), io, async (target) => {
      const session = await connect(target);
      return { ...session, service: session.webhookService! };
    })
  : await runProvisioningCli(process.argv.slice(2), io, connect);
