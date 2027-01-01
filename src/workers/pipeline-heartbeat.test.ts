import { it } from "node:test";
import assert from "node:assert/strict";
import { setTimeout as delay } from "node:timers/promises";
import type { Pool, QueryConfig, QueryResult } from "pg";
import {
  PipelineHeartbeatRunner,
  prunePipelineHeartbeats,
  upsertPipelineHeartbeat,
} from "./pipeline-heartbeat.js";

const quiet = { info: () => {}, warn: () => {}, error: () => {} };

function result(rowCount = 1): QueryResult {
  return { rows: [], rowCount, command: "OK", oid: 0, fields: [] };
}

it("writes monotonic DB-timestamped heartbeats and prunes boundedly with SKIP LOCKED", async () => {
  const queries: QueryConfig[] = [];
  const db = {
    query: async (q: QueryConfig) => {
      queries.push(q);
      return result(q.text.includes("DELETE FROM") ? 3 : 1);
    },
  } as unknown as Pick<Pool, "query">;

  await upsertPipelineHeartbeat(db, "outbox_publisher", "pub-1", 1_500);
  assert.match(queries[0]!.text, /INSERT INTO pipeline_component_heartbeats/);
  assert.match(queries[0]!.text, /clock_timestamp\(\)/);
  assert.match(queries[0]!.text, /GREATEST\(/);
  assert.deepEqual(queries[0]!.values, ["outbox_publisher", "pub-1"]);
  assert.equal((queries[0] as { query_timeout?: number }).query_timeout, 1_500);

  const deleted = await prunePipelineHeartbeats(db, 86_400_000, 50, 1_200);
  assert.equal(deleted, 3);
  assert.match(queries[1]!.text, /LIMIT \$2/);
  assert.match(queries[1]!.text, /FOR UPDATE SKIP LOCKED/);
  assert.deepEqual(queries[1]!.values, [86_400_000, 50]);
  assert.equal((queries[1] as { query_timeout?: number }).query_timeout, 1_200);
});

it("prevents overlapping ticks and marks cleanly stopped without running extra prune during shutdown", async () => {
  const upsertStarted = Promise.withResolvers<void>();
  const finishUpsert = Promise.withResolvers<void>();
  const calls: string[] = [];
  const db = {
    query: async (q: QueryConfig) => {
      if (q.text.includes("INSERT INTO pipeline_component_heartbeats")) {
        calls.push("upsert");
        upsertStarted.resolve();
        await finishUpsert.promise;
        return result(1);
      }
      if (q.text.includes("DELETE FROM pipeline_component_heartbeats")) {
        calls.push("prune");
        return result(0);
      }
      if (q.text.includes("SET status = 'stopped'")) {
        calls.push("stop");
        return result(1);
      }
      throw new Error(`Unexpected SQL: ${q.text}`);
    },
  } as unknown as Pick<Pool, "query">;

  const runner = new PipelineHeartbeatRunner(db, "media_worker", "worker-1", {
    intervalMs: 100,
    retentionMs: 60_000,
    pruneBatchSize: 20,
    logger: quiet,
  });

  runner.start();
  await upsertStarted.promise;

  // Concurrent beatOnce() shares the in-flight promise instead of overlapping.
  const overlapping = runner.beatOnce();
  const stopPromise = runner.stop();
  finishUpsert.resolve();
  assert.equal(await overlapping, true);
  await stopPromise;

  assert.deepEqual(calls, ["upsert", "stop"]);

  // Stopped runner schedules no further ticks.
  await delay(140);
  assert.deepEqual(calls, ["upsert", "stop"]);
});

it("keeps running on transient heartbeat or prune errors and rejects invalid instance IDs", async () => {
  const warnings: Record<string, unknown>[] = [];
  let failUpsert = true;
  let failPrune = true;
  const db = {
    query: async (q: QueryConfig) => {
      if (q.text.includes("INSERT INTO pipeline_component_heartbeats") && failUpsert) {
        failUpsert = false;
        throw Object.assign(new Error("db secret error"), { code: "57P01" });
      }
      if (q.text.includes("DELETE FROM pipeline_component_heartbeats") && failPrune) {
        failPrune = false;
        throw new Error("prune failed");
      }
      return result(1);
    },
  } as unknown as Pick<Pool, "query">;

  assert.throws(
    () =>
      new PipelineHeartbeatRunner(db, "media_worker", "  padded  ", {
        logger: quiet,
      }),
    /instanceId/,
  );

  const runner = new PipelineHeartbeatRunner(db, "outbox_publisher", "pub-2", {
    logger: {
      ...quiet,
      warn: (obj) => warnings.push(obj),
    },
  });

  assert.equal(await runner.beatOnce(), false);
  assert.equal(await runner.beatOnce(), true);
  assert.equal(warnings[0]?.event, "pipeline.heartbeat_failed");
  assert.equal(warnings[0]?.code, "57P01");
  assert.equal(JSON.stringify(warnings).includes("db secret error"), false);
  assert.equal(warnings[1]?.event, "pipeline.heartbeat_prune_failed");
});
