import { getPipelineReliabilityConfig } from "../config/pipeline-reliability.js";
import { createDatabasePool } from "../database/pool.js";
import { createRedisReadinessChecker } from "../modules/health/redis-readiness.js";
import { readPipelineStatusReadOnly } from "../workers/pipeline-status.js";

const usage =
  "Usage: npm run pipeline:status (operator-only read-only diagnostics; exit 0 idle/active, 2 delayed, 1 unknown/error)";

async function main(): Promise<void> {
  const args = process.argv.slice(2);
  if (args.length === 1 && args[0] === "--help") {
    process.stdout.write(`${usage}\n`);
    return;
  }
  if (args.length !== 0) {
    process.stderr.write(`${usage}\n`);
    process.exitCode = 1;
    return;
  }

  let pool: ReturnType<typeof createDatabasePool> | undefined;
  let redis: ReturnType<typeof createRedisReadinessChecker> | undefined;
  try {
    const config = getPipelineReliabilityConfig();
    pool = createDatabasePool({
      max: 1,
      connectionTimeoutMillis: 2_000,
      statement_timeout: 5_000,
      query_timeout: 5_500,
    });
    redis = createRedisReadinessChecker({ timeoutMs: config.readinessCheckTimeoutMs });
    const [snapshot, redisOk] = await Promise.all([
      readPipelineStatusReadOnly(pool, config),
      redis.check().catch(() => false),
    ]);
    process.stdout.write(`${JSON.stringify({
      ...snapshot,
      dependencies: {
        database: snapshot.state === "unknown" ? "unknown" : "ok",
        redis: redisOk ? "ok" : "error",
      },
    })}\n`);
    if (snapshot.state === "unknown") {
      process.exitCode = 1;
    } else if (snapshot.state === "delayed" || !redisOk) {
      process.exitCode = 2;
    }
  } catch {
    process.stderr.write(
      "Unable to inspect pipeline status safely. Check configuration and PostgreSQL access.\n",
    );
    process.exitCode = 1;
  } finally {
    await redis?.close?.();
    await pool?.end().catch(() => {});
  }
}

void main();
