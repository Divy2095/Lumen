import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import { createServer, type Socket } from "node:net";
import { setTimeout as delay } from "node:timers/promises";
import { it } from "node:test";
import { Queue } from "bullmq";
import { Pool, type ClientBase } from "pg";
import { closeOutboxResources, createOutboxProducer, OutboxPublisher } from "./outbox-publisher.js";

const disconnect = () => new Error("Connection terminated unexpectedly");
const event = {
  id: "test-event",
  aggregate_id: "01900000-0000-7000-8000-000000000001",
  attempts_count: 1,
  payload: {
    jobId: "01900000-0000-7000-8000-000000000001",
    projectId: "01900000-0000-7000-8000-000000000002",
    mediaAssetId: "01900000-0000-7000-8000-000000000003",
    operation: "extract_metadata" as const,
  },
};
const quiet = { info: () => {}, warn: () => {}, error: () => {} };

function database(query: (sql: string, parameters: unknown[]) => Promise<unknown>): Pick<Pool, "query"> {
  return { query } as Pick<Pool, "query">;
}

function queue(add: (id: string) => Promise<void>) {
  const result = {
    add: async (_name: unknown, _data: unknown, options: { jobId: string }) =>
      add(options.jobId),
  };
  return result as unknown as ConstructorParameters<typeof OutboxPublisher>[1];
}

it("retries unavailable PostgreSQL and a client error during claim using the real pool lifecycle", { timeout: 2000 }, async () => {
  let connections = 0;
  let closed = 0;
  let claims = 0;
  const backoff: unknown[] = [];
  const complete = Promise.withResolvers<void>();
  const jobs: string[] = [];

  // Use pg.Pool's real checkout, error and release code without opening a socket.
  class FakeClient extends EventEmitter {
    readonly _queryable = true;

    connect(done: (error?: Error) => void) {
      const offline = ++connections === 1;
      setImmediate(() => done(offline ? Object.assign(new Error("refused"), { code: "ECONNREFUSED" }) : undefined));
    }

    query(sql: string, _params: unknown[], done: (error: Error | null, result?: unknown) => void) {
      if (sql.includes("WITH claimable")) {
        if (++claims === 1) {
          setImmediate(() => {
            this.emit("error", disconnect());
            done(disconnect());
          });
        } else {
          done(null, { rows: [event], rowCount: 1 });
        }
      } else if (sql.includes("SET published_at")) {
        done(null, { rowCount: 1 });
      } else {
        done(new Error("Unexpected statement"));
      }
    }

    end(done?: () => void) {
      closed++;
      setImmediate(() => done?.());
    }
  }

  const pool = new Pool({ max: 1, Client: FakeClient as unknown as new () => ClientBase });
  const publisher = new OutboxPublisher(pool, queue(async (id) => { jobs.push(id); }), {
    pollIntervalMs: 2,
    logger: {
      ...quiet,
      info: (_fields, message) => { if (message?.includes("successfully published")) complete.resolve(); },
      warn: (fields) => { backoff.push(fields.retryDelayMs); },
    },
  });

  try {
    publisher.start(complete.reject);
    await complete.promise;
    await publisher.stop();
    assert.deepEqual(backoff, [2, 4]);
    assert.deepEqual(jobs, ["outbox-test-event"]);
    assert.equal(connections, 3);
    assert.equal(claims, 2);
    assert.equal(pool.waitingCount, 0);
    assert.equal(pool.idleCount, 1);
  } finally {
    await publisher.stop();
    await pool.end();
  }
  assert.equal(closed, 2);
  assert.equal(pool.totalCount, 0);
});

it("leaves an uncertain acknowledgement leased and redelivers with the original BullMQ ID", async () => {
  let claimable = true;
  let acknowledged = false;
  const ids: string[] = [];
  const logicalJobs = new Set<string>();
  const db = database(async (sql, parameters) => {
    if (sql.includes("WITH claimable")) {
      if (!claimable || acknowledged) return { rows: [] };
      claimable = false;
      return { rows: [event] };
    }
    assert.match(sql, /SET published_at/);
    assert.match(sql, /locked_by = \$2 AND attempts_count = \$3 AND locked_until >= clock_timestamp\(\)/);
    assert.equal(parameters[2], event.attempts_count);
    if (ids.length === 1) throw disconnect();
    acknowledged = true;
    return { rowCount: 1 };
  });
  const redis = queue(async (id) => { ids.push(id); logicalJobs.add(id); });
  const original = new OutboxPublisher(db, redis, { logger: quiet });
  await assert.rejects(original.pollOnce(), /Connection terminated unexpectedly/);
  await original.stop();
  const replacement = new OutboxPublisher(db, redis, { logger: quiet });
  assert.equal(await replacement.pollOnce(), 0);
  claimable = true; // Database time has passed the original lease expiry.
  assert.equal(await replacement.pollOnce(), 1);
  assert.equal(await replacement.pollOnce(), 0);
  assert.deepEqual(ids, ["outbox-test-event", "outbox-test-event"]);
  assert.equal(logicalJobs.size, 1);
});

it("does not enqueue again when an acknowledgement committed but its reply was lost", async () => {
  let committed = false;
  let enqueues = 0;
  const publisher = new OutboxPublisher(
    database(async (sql) => {
      if (sql.includes("WITH claimable")) return { rows: committed ? [] : [event] };
      assert.match(sql, /SET published_at/);
      committed = true;
      throw disconnect();
    }),
    queue(async () => { enqueues++; }),
    { logger: quiet },
  );
  await assert.rejects(publisher.pollOnce(), /Connection terminated unexpectedly/);
  assert.equal(await publisher.pollOnce(), 0);
  assert.equal(enqueues, 1);
});

it("releases a transient Redis publication failure for retry and acknowledges only after recovery", async () => {
  let publications = 0;
  let unlocked = 0;
  let acknowledged = false;
  const ids: string[] = [];
  let claimable = true;
  const publisher = new OutboxPublisher(
    database(async (sql, parameters) => {
      if (sql.includes("WITH claimable")) {
        assert.match(sql, /event_type = 'processing_job.created'[\s\S]+available_at <= NOW\(\)/);
        return { rows: acknowledged || !claimable ? [] : [event, { ...event, id: "batch-suffix" }] };
      }
      if (sql.includes("SET published_at")) acknowledged = true;
      else {
        assert.match(sql, /SET locked_by = NULL[\s\S]+locked_by = \$3 AND attempts_count = \$4 AND locked_until >= clock_timestamp\(\)/);
        assert.match(sql, /available_at = clock_timestamp\(\)/);
        assert.deepEqual(parameters.slice(2), [publisher.publisherId, event.attempts_count, 1000]);
        claimable = false;
        unlocked++;
      }
      return { rowCount: 1 };
    }),
    queue(async (id) => {
      ids.push(id);
      if (++publications === 1) throw new Error("Redis connection timed out");
    }),
    { logger: quiet },
  );
  await assert.rejects(publisher.pollOnce(), /Redis enqueue failed/);
  assert.equal(unlocked, 1);
  assert.equal(acknowledged, false);
  assert.equal(await publisher.pollOnce(), 0);
  claimable = true;
  assert.equal(await publisher.pollOnce(), 2);
  assert.equal(await publisher.pollOnce(), 0);
  assert.deepEqual(ids, ["outbox-test-event", "outbox-test-event", "outbox-batch-suffix"]);
});

it("defers malformed media events and still dispatches valid events in the same batch", async () => {
  const malformed = [
    { ...event, id: "bad-json", payload: "{" },
    { ...event, id: "unsupported-operation", payload: { ...event.payload, operation: "test-job" } },
    { ...event, id: "mismatched-job", payload: { ...event.payload, jobId: event.payload.projectId } },
    { ...event, id: "missing-project", payload: { ...event.payload, projectId: undefined } },
  ];
  const deferred: unknown[] = [];
  const ids: string[] = [];
  const publisher = new OutboxPublisher(
    database(async (sql, parameters) => {
      if (sql.includes("WITH claimable")) return { rows: [...malformed, event] };
      if (sql.includes("SET published_at")) {
        assert.equal(parameters[0], event.id);
      } else {
        assert.match(sql, /available_at = clock_timestamp\(\)/);
        assert.equal(parameters[4], 300_000);
        deferred.push(parameters[0]);
      }
      return { rowCount: 1 };
    }),
    queue(async (id) => { ids.push(id); }),
    { logger: quiet },
  );
  assert.equal(await publisher.pollOnce(), 1);
  assert.deepEqual(deferred, malformed.map(({ id }) => id));
  assert.deepEqual(ids, ["outbox-test-event"]);
});

it("takes fatal Redis authorization errors out of the retry path", async () => {
  const error = new Error("WRONGPASS test credential rejected");
  const fatal = Promise.withResolvers<unknown>();
  const publisher = new OutboxPublisher(
    database(async (sql) => {
      assert.match(sql, /WITH claimable/);
      return { rows: [event] };
    }),
    queue(async () => { throw error; }),
    { logger: quiet },
  );
  try {
    publisher.start(fatal.resolve);
    assert.equal(await fatal.promise, error);
  } finally {
    await publisher.stop();
  }
});

it("drains BullMQ on timeout and aborts an in-flight retry on an asynchronous fatal Redis error", { timeout: 9000 }, async (t) => {
  const sockets = new Set<Socket>();
  const retryConnected = Promise.withResolvers<void>();
  const operations: { queue: Queue; settled: boolean }[] = [];
  const originalAdd = Queue.prototype.add;
  t.mock.method(Queue.prototype, "add", function (this: Queue, ...args: Parameters<Queue["add"]>) {
    const call = { queue: this, settled: false };
    operations.push(call);
    return originalAdd.apply(this, args).finally(() => { call.settled = true; });
  });
  let connections = 0;
  const server = createServer((socket) => {
    connections++;
    sockets.add(socket);
    socket.on("close", () => sockets.delete(socket));
    socket.resume();
    if (connections === 2) retryConnected.resolve();
  });
  server.listen(0, "127.0.0.1");
  await new Promise<void>((resolve, reject) => {
    server.once("listening", resolve);
    server.once("error", reject);
  });
  const address = server.address();
  assert.ok(address && typeof address !== "string");
  const settings = {
    REDIS_HOST: "127.0.0.1", REDIS_PORT: String(address.port), REDIS_PASSWORD: "", REDIS_DB: "0",
  };
  const previous = Object.entries(settings).map(([key]) => [key, process.env[key]] as const);
  Object.assign(process.env, settings);
  const producer = createOutboxProducer(quiet);
  try {
    await assert.rejects(
      producer.add("extract_metadata", event.payload, { jobId: event.id }),
      /Redis enqueue deadline exceeded|Command timed out/,
    );
    assert.equal(operations[0]?.settled, true, "BullMQ must settle before retry");
    const deadline = performance.now() + 1000;
    while (sockets.size && performance.now() < deadline) await delay(10);
    assert.equal(sockets.size, 0);

    const fatal = new Error("NOPERM test authorization removed");
    const retry = producer.add("extract_metadata", event.payload, { jobId: event.id });
    const rejected = assert.rejects(retry, (error) => error === fatal);
    await retryConnected.promise;
    assert.equal(connections, 2);
    const operation = operations[1];
    assert.ok(operation);
    assert.notEqual(operation.queue, operations[0]?.queue);
    assert.equal(operation.settled, false);
    operation.queue.emit("error", fatal);
    const guard = new AbortController();
    try {
      await Promise.race([
        rejected,
        delay(1000, undefined, { signal: guard.signal }).then(() => assert.fail("Fatal queue error did not interrupt enqueue")),
      ]);
    } finally {
      guard.abort();
    }
    assert.equal(operation.settled, true);
  } finally {
    await producer.close();
    for (const [key, value] of previous) {
      if (value === undefined) delete process.env[key];
      else process.env[key] = value;
    }
    for (const socket of sockets) socket.destroy();
    await new Promise<void>((resolve) => server.close(() => resolve()));
  }
});

it("standalone cleanup closes the producer even when polling stop and database close fail", async () => {
  const calls: string[] = [];
  const stopError = new Error("stop failed");
  const databaseError = new Error("database close failed");
  await assert.rejects(
    closeOutboxResources(
      { stop: async () => { calls.push("stop"); throw stopError; } },
      { close: async () => { calls.push("producer"); } },
      { end: async () => { calls.push("database"); throw databaseError; } },
    ),
    (error) => {
      assert.ok(error instanceof AggregateError);
      assert.deepEqual(error.errors, [stopError, databaseError]);
      return true;
    },
  );
  assert.deepEqual(calls, ["stop", "producer", "database"]);
});

it("cancels a planned database retry on graceful stop", { timeout: 1000 }, async () => {
  const retry = Promise.withResolvers<void>();
  let claims = 0;
  const publisher = new OutboxPublisher(
    database(async () => { claims++; throw disconnect(); }),
    queue(async () => assert.fail("No work was claimed")),
    { pollIntervalMs: 25, logger: { ...quiet, warn: () => retry.resolve() } },
  );
  try {
    publisher.start(retry.reject);
    await retry.promise;
    await publisher.stop();
    await delay(50);
    assert.equal(claims, 1);
  } finally {
    await publisher.stop();
  }
});

it("waits for active publication and acknowledgement before stopping", { timeout: 1000 }, async () => {
  const enqueueStarted = Promise.withResolvers<void>();
  const finishEnqueue = Promise.withResolvers<void>();
  let stopped = false;
  let claims = 0;
  let acknowledged = false;
  const publisher = new OutboxPublisher(
    database(async (sql) => {
      if (sql.includes("WITH claimable")) {
        claims++;
        return { rows: [event, { ...event, id: "unstarted" }] };
      }
      acknowledged = true;
      return { rowCount: 1 };
    }),
    queue(async (id) => {
      assert.equal(id, "outbox-test-event");
      enqueueStarted.resolve();
      await finishEnqueue.promise;
    }),
    { pollIntervalMs: 5, logger: quiet },
  );
  try {
    publisher.start(enqueueStarted.reject);
    await enqueueStarted.promise;
    const shutdown = publisher.stop().then(() => { stopped = true; });
    await delay(10);
    assert.equal(stopped, false);
    assert.equal(acknowledged, false);
    finishEnqueue.resolve();
    await shutdown;
    assert.equal(acknowledged, true);
    assert.equal(claims, 1);
  } finally {
    finishEnqueue.resolve();
    await publisher.stop();
  }
});

it("reports configuration and unexpected database errors instead of retrying", { timeout: 1000 }, async () => {
  for (const code of ["28P01", "42703", "08P01"]) {
    const error = Object.assign(new Error("fatal test error"), { code });
    const fatal = Promise.withResolvers<unknown>();
    let claims = 0;
    const publisher = new OutboxPublisher(
      database(async () => { claims++; throw error; }),
      queue(async () => assert.fail("No work was claimed")),
      { pollIntervalMs: 5, logger: quiet },
    );
    try {
      publisher.start(fatal.resolve);
      assert.equal(await fatal.promise, error);
      await delay(15);
      assert.equal(claims, 1);
    } finally {
      await publisher.stop();
    }
  }
});

it("rejects an invalid polling interval before launching any work", () => {
  assert.throws(() => new OutboxPublisher(
    database(async () => assert.fail("No claim")),
    queue(async () => assert.fail("No publication")),
    { pollIntervalMs: 0, logger: quiet },
  ), /OUTBOX_POLL_INTERVAL_MS must be an integer/);
});
