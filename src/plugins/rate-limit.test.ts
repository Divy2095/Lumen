import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { Writable } from "node:stream";
import { randomUUID } from "node:crypto";
import fp from "fastify-plugin";
import type { Pool } from "pg";
import { buildApp } from "../app.js";
import {
  applyLogRedaction,
  getRateLimitConfig,
  parseTrustProxyConfig,
  type RateLimitBucketName,
  type RateLimitConfig,
} from "../config/rate-limit.js";
import {
  createRateLimiter,
  normalizeClientIp,
  RATE_LIMIT_LUA_SCRIPT,
  RedisRateLimitStore,
  type RateLimitDecision,
  type RateLimitRedisClient,
  type RateLimitStore,
} from "./rate-limit.js";
import authenticatePlugin from "./authenticate.js";
import { mediaRoutes } from "../modules/media/media.route.js";
import { browserProjectRoutes } from "../modules/browser/browser-project.route.js";
import { browserMediaRoutes } from "../modules/browser/browser-media.route.js";
import { dashboardRoutes } from "../modules/browser/dashboard.route.js";
import {
  browserOrigin,
  browserToken,
  testClerkService,
} from "../modules/browser/browser-test-fixtures.js";
import { hashSha256 } from "../shared/crypto.js";

function memoryStore(): RateLimitStore & {
  counters: Map<string, number>;
  fail: boolean;
  calls: Array<{ key: string; limit: number; windowMs: number }>;
} {
  const counters = new Map<string, number>();
  const calls: Array<{ key: string; limit: number; windowMs: number }> = [];
  return {
    counters,
    fail: false,
    calls,
    async consume(key, limit, windowMs): Promise<RateLimitDecision> {
      calls.push({ key, limit, windowMs });
      if (this.fail) {
        return { allowed: false, unavailable: true };
      }
      const next = (counters.get(key) ?? 0) + 1;
      counters.set(key, next);
      if (next <= limit) {
        return { allowed: true };
      }
      return {
        allowed: false,
        retryAfterSeconds: Math.max(1, Math.ceil(windowMs / 1000)),
      };
    },
  };
}

function testConfig(
  overrides: Partial<Record<RateLimitBucketName, number>> = {},
): RateLimitConfig {
  const base = getRateLimitConfig({});
  const buckets = { ...base.buckets };
  for (const [name, max] of Object.entries(overrides)) {
    buckets[name as RateLimitBucketName] = {
      max: max as number,
      windowMs: 5_000,
    };
  }
  return { ...base, buckets };
}

function createFakeDb(ids: {
  projectA: string;
  projectB: string;
  assetA: string;
  assetB: string;
  keyA1: string;
  keyA2: string;
  keyB1: string;
  uploadTokenA: string;
  uploadTokenB: string;
}) {
  let preflightCalls = 0;
  let claimCalls = 0;
  let registerCalls = 0;
  const now = new Date("2026-01-01T00:00:00Z");

  const db = {
    async query(sql: string, values: unknown[] = []) {
      if (sql === "BEGIN" || sql === "COMMIT" || sql === "ROLLBACK") {
        return { command: sql, rows: [] };
      }
      if (sql.includes("current_database() AS database")) {
        return {
          rows: [{ database: "lumen", role: "lumen", session_role: "lumen" }],
        };
      }
      if (sql.includes("INSERT INTO projects")) {
        return {
          rows: [{ id: values[0], name: values[2], status: "active" }],
        };
      }
      if (sql.includes("FROM api_keys")) {
        const hash = values[0];
        if (hash === hashSha256(ids.keyA1)) {
          return {
            rows: [
              {
                project_id: ids.projectA,
                account_id: "account-a",
                project_name: "Project A",
                project_status: "active",
                api_key_id: "key-a1",
              },
            ],
          };
        }
        if (hash === hashSha256(ids.keyA2)) {
          return {
            rows: [
              {
                project_id: ids.projectA,
                account_id: "account-a",
                project_name: "Project A",
                project_status: "active",
                api_key_id: "key-a2",
              },
            ],
          };
        }
        if (hash === hashSha256(ids.keyB1)) {
          return {
            rows: [
              {
                project_id: ids.projectB,
                account_id: "account-b",
                project_name: "Project B",
                project_status: "active",
                api_key_id: "key-b1",
              },
            ],
          };
        }
        return { rows: [] };
      }
      if (sql.includes("UPDATE api_keys")) {
        return { rows: [] };
      }
      if (sql.includes("account_identities")) {
        if (values[0] === "user_a") return { rows: [{ account_id: "account-a" }] };
        if (values[0] === "user_b") return { rows: [{ account_id: "account-b" }] };
        return { rows: [] };
      }
      if (sql.includes("default_storage_destination_id")) {
        return { rows: [{ default_storage_destination_id: null }] };
      }
      if (sql.includes("FROM projects") && sql.includes("account_id = $1")) {
        const pid = values[0] === "account-a" ? ids.projectA : ids.projectB;
        return {
          rows: [{ id: pid, name: "Project", status: "active" }],
        };
      }
      if (sql.includes("SELECT id, name, status, processing_mode FROM projects")) {
        return {
          rows: [
            {
              id: values[0],
              name: "Project",
              status: "active",
              processing_mode: "hosted",
            },
          ],
        };
      }
      if (sql.includes("INSERT INTO media_assets")) {
        registerCalls++;
        const id = values[0] as string;
        const projectId = values[1] as string;
        return {
          rows: [
            {
              id,
              project_id: projectId,
              status: "uploading",
              processing_mode: "hosted",
              original_filename: values[2],
              mime_type: values[3],
              file_size_bytes: String(values[4]),
              uploaded_bytes: "0",
              transcoding_config: null,
              created_at: now,
              upload_token_expires_at: new Date(now.getTime() + 3_600_000),
            },
          ],
        };
      }
      if (sql.includes("upload_token_expires_at <= clock_timestamp() AS token_expired")) {
        preflightCalls++;
        if (values[0] === ids.assetA) {
          return {
            rows: [
              {
                id: ids.assetA,
                project_id: ids.projectA,
                file_size_bytes: "16",
                storage_key: `media/${ids.projectA}/${ids.assetA}/original.mp4`,
                storage_destination_id: null,
                status: "uploading",
                upload_token_hash: hashSha256(ids.uploadTokenA),
                token_expired: false,
                consumed_token_hash: null,
              },
            ],
          };
        }
        if (values[0] === ids.assetB) {
          return {
            rows: [
              {
                id: ids.assetB,
                project_id: ids.projectB,
                file_size_bytes: "16",
                storage_key: `media/${ids.projectB}/${ids.assetB}/original.mp4`,
                storage_destination_id: null,
                status: "uploading",
                upload_token_hash: hashSha256(ids.uploadTokenB),
                token_expired: false,
                consumed_token_hash: null,
              },
            ],
          };
        }
        return { rows: [] };
      }
      if (sql.includes("upload_claim_id = $3")) {
        claimCalls++;
        throw new Error("claimUploadToken should not have been called");
      }
      if (sql.includes("FROM media_assets") && sql.includes("WHERE id = $1 AND project_id = $2")) {
        return { rows: [] };
      }
      if (sql.includes("FROM media_assets a") && sql.includes("WHERE a.id = $1 AND a.project_id = $2")) {
        return { rows: [] };
      }
      throw new Error(`Unexpected SQL in rate-limit test: ${sql}`);
    },
    async connect() {
      return {
        query: db.query,
        release() {},
      };
    },
  } as unknown as Pool;

  return {
    db,
    counts: () => ({ preflightCalls, claimCalls, registerCalls }),
  };
}

async function createTestApp(
  config: RateLimitConfig,
  store: ReturnType<typeof memoryStore>,
  db: Pool,
) {
  const previousBackend = process.env.STORAGE_BACKEND;
  const previousCors = process.env.CORS_ALLOWED_ORIGINS;
  process.env.STORAGE_BACKEND = "local";
  process.env.CORS_ALLOWED_ORIGINS = browserOrigin;
  const app = buildApp({
    skipDatabase: true,
    logger: false,
    clerkService: testClerkService(),
    rateLimiter: createRateLimiter(config, store),
  });
  app.addHook("onClose", async () => {
    if (previousBackend === undefined) delete process.env.STORAGE_BACKEND;
    else process.env.STORAGE_BACKEND = previousBackend;
    if (previousCors === undefined) delete process.env.CORS_ALLOWED_ORIGINS;
    else process.env.CORS_ALLOWED_ORIGINS = previousCors;
  });
  app.register(
    fp(
      async (instance) => {
        instance.decorate("db", db);
      },
      { name: "database" },
    ),
  );
  app.register(authenticatePlugin);
  app.register(mediaRoutes);
  app.register(browserProjectRoutes);
  app.register(browserMediaRoutes);
  app.register(dashboardRoutes, { target: { database: "lumen", role: "lumen" } });
  await app.ready();
  return app;
}

describe("Rate limit configuration", () => {
  it("loads safe defaults and validates overrides", () => {
    const defaults = getRateLimitConfig({});
    assert.equal(defaults.trustProxy, false);
    assert.equal(defaults.keyPrefix, "lumen:rl");
    assert.ok(defaults.buckets.mediaRegister.max < defaults.buckets.mediaStatus.max);
    assert.ok(defaults.buckets.dashboardWrite.max < defaults.buckets.dashboardRead.max);

    const custom = getRateLimitConfig({
      RATE_LIMIT_WINDOW_MS: "10000",
      RATE_LIMIT_REGISTER_MAX: "5",
      RATE_LIMIT_STATUS_MAX: "50",
      RATE_LIMIT_KEY_PREFIX: "prod:api",
      TRUST_PROXY: "127.0.0.1, 10.0.0.0/8",
    });
    assert.equal(custom.buckets.mediaRegister.windowMs, 10_000);
    assert.equal(custom.buckets.mediaRegister.max, 5);
    assert.equal(custom.buckets.mediaStatus.max, 50);
    assert.equal(custom.keyPrefix, "prod:api");
    assert.deepEqual(custom.trustProxy, ["127.0.0.1", "10.0.0.0/8"]);

    assert.throws(() => parseTrustProxyConfig("true"), /explicit proxy/);
    assert.throws(() => parseTrustProxyConfig("*"), /explicit proxy/);
    assert.throws(() => parseTrustProxyConfig("0.0.0.0/0"), /CIDR prefix/);
    assert.throws(() => parseTrustProxyConfig("not-an-ip"), /invalid IP/);
    assert.throws(() => getRateLimitConfig({ RATE_LIMIT_KEY_PREFIX: "bad prefix!" }));
    assert.throws(() => getRateLimitConfig({ RATE_LIMIT_REGISTER_MAX: "0" }));
  });

  it("normalizes IPv4-mapped IPv6 addresses", () => {
    assert.equal(normalizeClientIp("::ffff:127.0.0.1"), "127.0.0.1");
    assert.equal(normalizeClientIp("203.0.113.7"), "203.0.113.7");
    assert.equal(normalizeClientIp(undefined), "unknown");
  });
});

describe("RedisRateLimitStore", () => {
  it("runs atomic Lua script, computes Retry-After, and fails closed on errors/malformed replies", async () => {
    const evalArgs: unknown[][] = [];
    let count = 0;
    let mode: "ok" | "error" | "malformed" = "ok";
    const client: RateLimitRedisClient = {
      status: "wait",
      async connect() {
        this.status = "connecting";
        await Promise.resolve();
        this.status = "ready";
      },
      async eval(...args) {
        evalArgs.push(args);
        if (mode === "error") throw new Error("redis password secret");
        if (mode === "malformed") return "unexpected";
        count++;
        return [count, 2_100];
      },
      async quit() {
        return "OK";
      },
      disconnect() {},
    };

    const store = new RedisRateLimitStore(
      { redisCommandTimeoutMs: 250, redisConnectTimeoutMs: 250 },
      client,
    );
    assert.deepEqual(await Promise.all([
      store.consume("k", 2, 5_000),
      store.consume("k", 2, 5_000),
    ]), [{ allowed: true }, { allowed: true }]);
    assert.deepEqual(await store.consume("k", 2, 5_000), {
      allowed: false,
      retryAfterSeconds: 3,
    });
    assert.deepEqual(evalArgs[0], [RATE_LIMIT_LUA_SCRIPT, 1, "k", 5_000]);

    mode = "error";
    assert.deepEqual(await store.consume("k", 2, 5_000), {
      allowed: false,
      unavailable: true,
    });

    mode = "malformed";
    assert.deepEqual(await store.consume("k", 2, 5_000), {
      allowed: false,
      unavailable: true,
    });
  });

  it("caps hanging Redis calls with command timeout", async () => {
    const client: RateLimitRedisClient = {
      status: "ready",
      async connect() {},
      async eval() {
        return new Promise(() => {});
      },
      async quit() {
        return "OK";
      },
      disconnect() {},
    };
    const store = new RedisRateLimitStore(
      { redisCommandTimeoutMs: 50, redisConnectTimeoutMs: 50 },
      client,
    );
    const start = Date.now();
    const result = await store.consume("k", 5, 5_000);
    assert.deepEqual(result, { allowed: false, unavailable: true });
    assert.ok(Date.now() - start < 500);
  });
});

describe("HTTP rate limiting enforcement", () => {
  const ids = {
    projectA: randomUUID(),
    projectB: randomUUID(),
    assetA: randomUUID(),
    assetB: randomUUID(),
    keyA1: "lm_key_a1",
    keyA2: "lm_key_a2",
    keyB1: "lm_key_b1",
    uploadTokenA: "tok_upload_a",
    uploadTokenB: "tok_upload_b",
  };
  const registerBody = {
    original_filename: "clip.mp4",
    mime_type: "video/mp4",
    file_size_bytes: 16,
  };

  it("keeps /health and /ready exempt when rate-limit backend is unavailable", async () => {
    const store = memoryStore();
    store.fail = true;
    const { db } = createFakeDb(ids);
    const app = await createTestApp(testConfig({ preAuth: 1 }), store, db);
    try {
      const health = await app.inject({ method: "GET", url: "/health" });
      assert.equal(health.statusCode, 200);
      assert.equal(store.calls.length, 0);

      // Mock ready DB check response
      const appReady = buildApp({
        skipDatabase: true,
        rateLimiter: createRateLimiter(testConfig({ preAuth: 1 }), store),
        readinessRedis: { check: async () => true },
      });
      appReady.decorate("db", {
        query: async () => ({ rows: [{ ok: 1 }] }),
      } as unknown as Pool);
      await appReady.ready();
      try {
        const ready = await appReady.inject({ method: "GET", url: "/ready" });
        assert.equal(ready.statusCode, 200);
        assert.equal(store.calls.length, 0);
      } finally {
        await appReady.close();
      }
    } finally {
      await app.close();
    }
  });

  it("ignores spoofed forward headers when trustProxy is false", async () => {
    const store = memoryStore();
    const { db } = createFakeDb(ids);
    const app = await createTestApp(testConfig({ preAuth: 2 }), store, db);
    try {
      for (let i = 0; i < 2; i++) {
        const res = await app.inject({
          method: "GET",
          url: "/v1/project",
          headers: {
            authorization: `Bearer ${ids.keyA1}`,
            "x-forwarded-for": `198.51.100.${i + 1}`,
            forwarded: `for=198.51.100.${i + 10}`,
            "x-real-ip": `203.0.113.${i + 1}`,
          },
        });
        assert.equal(res.statusCode, 200);
      }
      const blocked = await app.inject({
        method: "GET",
        url: "/v1/project",
        headers: {
          authorization: `Bearer ${ids.keyA1}`,
          "x-forwarded-for": "198.51.100.99",
          "x-real-ip": "203.0.113.99",
        },
      });
      assert.equal(blocked.statusCode, 429);
      assert.equal(blocked.headers["retry-after"], "5");
      assert.deepEqual(blocked.json(), {
        error: "rate_limited",
        message: "Too many requests. Please retry later.",
      });
      // Redis keys must be hashed, never raw IP or project IDs.
      assert.ok(store.calls.every((c) => !c.key.includes("127.0.0.1") && !c.key.includes(ids.projectA)));
    } finally {
      await app.close();
    }
  });

  it("shares project limits across API keys and browser Clerk scope, separates projects, and keeps registration tighter than status", async () => {
    const store = memoryStore();
    const { db } = createFakeDb(ids);
    const app = await createTestApp(
      testConfig({ preAuth: 50, mediaRegister: 2, mediaStatus: 4 }),
      store,
      db,
    );
    const clerkTokenA = await browserToken("user_a");
    try {
      // Key A1 uses slot 1 of project A mediaRegister.
      const r1 = await app.inject({
        method: "POST",
        url: "/v1/media",
        headers: { authorization: `Bearer ${ids.keyA1}` },
        payload: registerBody,
      });
      assert.equal(r1.statusCode, 201);

      // Browser Clerk request for same project A uses slot 2 of mediaRegister.
      const r2 = await app.inject({
        method: "POST",
        url: "/v1/browser/media",
        headers: { authorization: `Bearer ${clerkTokenA}` },
        payload: registerBody,
      });
      assert.equal(r2.statusCode, 201);

      // Key A2 on the same project A is now blocked on mediaRegister.
      const r3 = await app.inject({
        method: "POST",
        url: "/v1/media",
        headers: { authorization: `Bearer ${ids.keyA2}` },
        payload: registerBody,
      });
      assert.equal(r3.statusCode, 429);
      assert.equal(r3.headers["retry-after"], "5");
      assert.equal(r3.json().error, "rate_limited");

      // Project B remains independent and allowed.
      const rB = await app.inject({
        method: "POST",
        url: "/v1/media",
        headers: { authorization: `Bearer ${ids.keyB1}` },
        payload: registerBody,
      });
      assert.equal(rB.statusCode, 201);

      // Status reads for project A still work because mediaStatus has a separate, larger budget.
      for (let i = 0; i < 4; i++) {
        const statusRes = await app.inject({
          method: "GET",
          url: `/v1/media/${ids.assetA}`,
          headers: { authorization: `Bearer ${ids.keyA1}` },
        });
        assert.equal(statusRes.statusCode, 404);
      }
      const statusBlocked = await app.inject({
        method: "GET",
        url: `/v1/media/${ids.assetA}`,
        headers: { authorization: `Bearer ${ids.keyA2}` },
      });
      assert.equal(statusBlocked.statusCode, 429);
      assert.equal(statusBlocked.json().error, "rate_limited");
    } finally {
      await app.close();
    }
  });

  it("enforces separate dashboard write limits by verified Clerk identity without consuming project media quota", async () => {
    const store = memoryStore();
    const { db } = createFakeDb(ids);
    const app = await createTestApp(
      testConfig({ preAuth: 50, dashboardWrite: 1, mediaRegister: 1 }),
      store,
      db,
    );
    const tokenA = await browserToken("user_a");
    const tokenB = await browserToken("user_b");
    try {
      const wA1 = await app.inject({
        method: "POST",
        url: "/v1/browser/dashboard/projects",
        headers: { authorization: `Bearer ${tokenA}` },
        payload: { name: "Alpha" },
      });
      assert.equal(wA1.statusCode, 201);

      const wA2 = await app.inject({
        method: "POST",
        url: "/v1/browser/dashboard/projects",
        headers: { authorization: `Bearer ${tokenA}` },
        payload: { name: "Beta" },
      });
      assert.equal(wA2.statusCode, 429);
      assert.equal(wA2.headers["retry-after"], "5");
      assert.equal(wA2.json().error, "rate_limited");

      // Different verified Clerk identity has its own write limit.
      const wB1 = await app.inject({
        method: "POST",
        url: "/v1/browser/dashboard/projects",
        headers: { authorization: `Bearer ${tokenB}` },
        payload: { name: "Other" },
      });
      assert.equal(wB1.statusCode, 201);

      // Project A's media registration budget is unaffected by dashboard writes.
      const mA = await app.inject({
        method: "POST",
        url: "/v1/browser/media",
        headers: { authorization: `Bearer ${tokenA}` },
        payload: registerBody,
      });
      assert.equal(mA.statusCode, 201);
    } finally {
      await app.close();
    }
  });

  it("admits uploads before token consumption or reading bytes", async () => {
    const ipStore = memoryStore();
    const ipFake = createFakeDb(ids);
    const ipApp = await createTestApp(
      testConfig({ uploadIp: 1, uploadProject: 10 }),
      ipStore,
      ipFake.db,
    );
    try {
      // Consume uploadIp with an invalid token request (never touches preflight or claim).
      const first = await ipApp.inject({
        method: "PUT",
        url: `/v1/media/${ids.assetA}/upload`,
        headers: { authorization: "Bearer bad-token" },
      });
      assert.equal(first.statusCode, 415);
      assert.equal(ipFake.counts().preflightCalls, 0);

      const second = await ipApp.inject({
        method: "PUT",
        url: `/v1/media/${ids.assetA}/upload`,
        headers: {
          authorization: `Bearer ${ids.uploadTokenA}`,
          "content-type": "video/mp4",
          "content-length": "16",
        },
        payload: Buffer.alloc(16, 1),
      });
      assert.equal(second.statusCode, 429);
      assert.equal(second.headers["retry-after"], "5");
      assert.equal(second.headers.connection, "close");
      assert.equal(ipFake.counts().preflightCalls, 0);
      assert.equal(ipFake.counts().claimCalls, 0);
    } finally {
      await ipApp.close();
    }

    // Project admission blocks strictly before claimUploadToken.
    const projStore = memoryStore();
    const projFake = createFakeDb(ids);
    const projApp = await createTestApp(
      testConfig({ uploadIp: 10, uploadProject: 0 }),
      projStore,
      projFake.db,
    );
    try {
      const res = await projApp.inject({
        method: "PUT",
        url: `/v1/media/${ids.assetA}/upload`,
        headers: {
          authorization: `Bearer ${ids.uploadTokenA}`,
          "content-type": "video/mp4",
          "content-length": "16",
        },
        payload: Buffer.alloc(16, 1),
      });
      assert.equal(res.statusCode, 429);
      assert.equal(res.headers["retry-after"], "5");
      assert.equal(res.headers.connection, "close");
      assert.equal(projFake.counts().preflightCalls, 1);
      assert.equal(projFake.counts().claimCalls, 0);
    } finally {
      await projApp.close();
    }
  });

  it("fails closed with 503 on Redis outage for protected writes and fails open for reads", async () => {
    const store = memoryStore();
    store.fail = true;
    const fake = createFakeDb(ids);
    const app = await createTestApp(testConfig(), store, fake.db);
    const tokenA = await browserToken("user_a");
    try {
      const registerRes = await app.inject({
        method: "POST",
        url: "/v1/media",
        headers: { authorization: `Bearer ${ids.keyA1}` },
        payload: registerBody,
      });
      assert.equal(registerRes.statusCode, 503);
      assert.equal(registerRes.json().error, "rate_limit_unavailable");

      const browserRegisterRes = await app.inject({
        method: "POST",
        url: "/v1/browser/media",
        headers: { authorization: `Bearer ${tokenA}` },
        payload: registerBody,
      });
      assert.equal(browserRegisterRes.statusCode, 503);
      assert.equal(browserRegisterRes.json().error, "rate_limit_unavailable");

      const uploadRes = await app.inject({
        method: "PUT",
        url: `/v1/media/${ids.assetA}/upload`,
        headers: {
          authorization: `Bearer ${ids.uploadTokenA}`,
          "content-type": "video/mp4",
          "content-length": "16",
        },
        payload: Buffer.alloc(16, 1),
      });
      assert.equal(uploadRes.statusCode, 503);
      assert.equal(uploadRes.headers.connection, "close");
      assert.equal(uploadRes.json().error, "rate_limit_unavailable");
      assert.equal(fake.counts().claimCalls, 0);

      const dashWrite = await app.inject({
        method: "POST",
        url: "/v1/browser/dashboard/projects",
        headers: { authorization: `Bearer ${tokenA}` },
        payload: { name: "Blocked" },
      });
      assert.equal(dashWrite.statusCode, 503);
      assert.equal(dashWrite.json().error, "rate_limit_unavailable");

      const confirmWrite = await app.inject({
        method: "POST",
        url: `/v1/media/${ids.assetA}/export/confirm`,
        headers: { authorization: `Bearer ${ids.keyA1}` },
        payload: { output_id: randomUUID(), version: 1 },
      });
      assert.equal(confirmWrite.statusCode, 503);
      assert.equal(confirmWrite.json().error, "rate_limit_unavailable");

      assert.equal(fake.counts().registerCalls, 0);

      // Reads fail open so existing read availability is preserved.
      const readRes = await app.inject({
        method: "GET",
        url: "/v1/project",
        headers: { authorization: `Bearer ${ids.keyA1}` },
      });
      assert.equal(readRes.statusCode, 200);
    } finally {
      await app.close();
    }
  });
});

describe("Runtime log redaction", () => {
  it("redacts credential headers in Pino logs", async () => {
    const chunks: string[] = [];
    const stream = new Writable({
      write(chunk, _encoding, cb) {
        chunks.push(chunk.toString("utf8"));
        cb();
      },
    });
    const app = buildApp({
      skipDatabase: true,
      logger: { stream },
    });
    app.get("/echo", async (request, reply) => {
      reply.header("Set-Cookie", "session=secret-cookie-value");
      request.log.info({ headers: request.headers }, "test log");
      return { ok: true };
    });
    await app.ready();
    try {
      const res = await app.inject({
        method: "GET",
        url: "/echo",
        headers: {
          authorization: "Bearer super-secret-token",
          "x-api-key": "lm_secret_api_key",
          cookie: "sid=secret-sid",
          "proxy-authorization": "Basic secret-proxy",
        },
      });
      assert.equal(res.statusCode, 200);
    } finally {
      await app.close();
    }

    const output = chunks.join("");
    assert.doesNotMatch(output, /super-secret-token/);
    assert.doesNotMatch(output, /lm_secret_api_key/);
    assert.doesNotMatch(output, /secret-sid/);
    assert.doesNotMatch(output, /secret-proxy/);
    assert.doesNotMatch(output, /secret-cookie-value/);
    assert.match(output, /\[Redacted\]/);

    const redactedFromBool = applyLogRedaction(true) as { redact: { paths: string[]; censor: string } };
    assert.equal(redactedFromBool.redact.censor, "[Redacted]");
    assert.ok(redactedFromBool.redact.paths.includes("req.headers.authorization"));
    assert.ok(redactedFromBool.redact.paths.includes('req.headers["x-api-key"]'));
  });
});
