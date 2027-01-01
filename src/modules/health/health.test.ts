import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { createServer, type Socket } from "node:net";
import { setTimeout as delay } from "node:timers/promises";
import type { FastifyInstance } from "fastify";
import { buildApp } from "../../app.js";
import {
  createRedisReadinessChecker,
  type RedisReadinessClient,
} from "./redis-readiness.js";

describe("Health & Readiness Endpoints", () => {
  describe("GET /health (Liveness)", () => {
    it("should return 200 with service status and cache control header without requiring database or redis", async () => {
      const app = buildApp({ skipDatabase: true });
      await app.ready();

      const response = await app.inject({
        method: "GET",
        url: "/health",
      });

      assert.strictEqual(response.statusCode, 200);
      assert.strictEqual(
        response.headers["cache-control"],
        "no-store, no-cache, must-revalidate, proxy-revalidate",
      );

      const body = JSON.parse(response.payload);
      assert.strictEqual(body.status, "ok");
      assert.strictEqual(body.service, "lumen");
      assert.ok(typeof body.timestamp === "string");
      assert.ok(!Number.isNaN(Date.parse(body.timestamp)));

      await app.close();
    });
  });

  describe("GET /ready (Readiness - Mocked)", () => {
    it("should return 200 with checks.database: ok and checks.redis: ok when both succeed", async () => {
      const app = buildApp({
        skipDatabase: true,
        readinessRedis: { check: async () => true },
      });

      app.decorate("db", {
        query: async () => ({ rows: [{ "?column?": 1 }] }),
      } as unknown as FastifyInstance["db"]);

      await app.ready();

      const response = await app.inject({
        method: "GET",
        url: "/ready",
      });

      assert.strictEqual(response.statusCode, 200);
      assert.strictEqual(
        response.headers["cache-control"],
        "no-store, no-cache, must-revalidate, proxy-revalidate",
      );

      const body = JSON.parse(response.payload);
      assert.strictEqual(body.status, "ready");
      assert.strictEqual(body.service, "lumen");
      assert.deepStrictEqual(body.checks, { database: "ok", redis: "ok" });
      assert.ok(typeof body.timestamp === "string");
      assert.ok(!Number.isNaN(Date.parse(body.timestamp)));

      await app.close();
    });

    it("should return 503 with checks.database: error when database query fails and Redis succeeds", async () => {
      const app = buildApp({
        skipDatabase: true,
        readinessRedis: { check: async () => true },
      });

      app.decorate("db", {
        query: async () => {
          throw new Error("Connection terminated unexpectedly secret=123");
        },
      } as unknown as FastifyInstance["db"]);

      await app.ready();

      const response = await app.inject({
        method: "GET",
        url: "/ready",
      });

      assert.strictEqual(response.statusCode, 503);
      assert.strictEqual(
        response.headers["cache-control"],
        "no-store, no-cache, must-revalidate, proxy-revalidate",
      );

      const body = JSON.parse(response.payload);
      assert.strictEqual(body.status, "not_ready");
      assert.strictEqual(body.service, "lumen");
      assert.deepStrictEqual(body.checks, { database: "error", redis: "ok" });
      assert.strictEqual(response.payload.includes("secret=123"), false);
      assert.strictEqual(response.payload.includes("terminated"), false);

      await app.close();
    });

    it("should return 503 with checks.redis: error when Redis check fails or throws without leaking details", async () => {
      const app = buildApp({
        skipDatabase: true,
        readinessRedis: {
          check: async () => {
            throw new Error("WRONGPASS redis-secret-value");
          },
        },
      });

      app.decorate("db", {
        query: async () => ({ rows: [{ "?column?": 1 }] }),
      } as unknown as FastifyInstance["db"]);

      await app.ready();

      const response = await app.inject({
        method: "GET",
        url: "/ready",
      });

      assert.strictEqual(response.statusCode, 503);
      const body = JSON.parse(response.payload);
      assert.strictEqual(body.status, "not_ready");
      assert.deepStrictEqual(body.checks, { database: "ok", redis: "error" });
      assert.strictEqual(response.payload.includes("WRONGPASS"), false);
      assert.strictEqual(
        response.payload.includes("redis-secret-value"),
        false,
      );

      await app.close();
    });

    it("should fail closed with 503 when readinessRedis checker is missing", async () => {
      const app = buildApp({ skipDatabase: true });
      app.decorate("db", {
        query: async () => ({ rows: [{ "?column?": 1 }] }),
      } as unknown as FastifyInstance["db"]);
      await app.ready();

      const response = await app.inject({
        method: "GET",
        url: "/ready",
      });

      assert.strictEqual(response.statusCode, 503);
      const body = JSON.parse(response.payload);
      assert.strictEqual(body.status, "not_ready");
      assert.deepStrictEqual(body.checks, { database: "ok", redis: "error" });

      await app.close();
    });

    it("should keep /ready returning 503 when both PostgreSQL and Redis fail", async () => {
      const app = buildApp({
        skipDatabase: true,
        readinessRedis: { check: async () => false },
      });
      app.decorate("db", {
        query: async () => {
          throw new Error("pg down");
        },
      } as unknown as FastifyInstance["db"]);
      await app.ready();

      const response = await app.inject({ method: "GET", url: "/ready" });
      assert.strictEqual(response.statusCode, 503);
      const body = JSON.parse(response.payload);
      assert.strictEqual(body.status, "not_ready");
      assert.deepStrictEqual(body.checks, {
        database: "error",
        redis: "error",
      });

      await app.close();
    });
  });

  describe("RedisReadinessChecker", () => {
    it("is lazy, single-flight, rejects non-PONG, disposes failed clients, and stays closed after close()", async () => {
      let created = 0;
      let connects = 0;
      let pings = 0;
      let disconnects = 0;
      let mode: "ok" | "wrong_reply" | "hang" = "ok";
      const finishPing = Promise.withResolvers<string>();

      const checker = createRedisReadinessChecker({
        timeoutMs: 120,
        clientFactory: () => {
          created++;
          const client: RedisReadinessClient = {
            status: "wait",
            async connect() {
              connects++;
              this.status = "ready";
            },
            async ping() {
              pings++;
              if (mode === "wrong_reply") return "LOADING";
              if (mode === "hang") return await finishPing.promise;
              return "PONG";
            },
            disconnect() {
              disconnects++;
              this.status = "end";
            },
          };
          return client;
        },
      });

      // Lazy: no client constructed before first probe.
      assert.strictEqual(created, 0);

      // Single-flight: concurrent checks share one connect + ping.
      const [r1, r2] = await Promise.all([checker.check(), checker.check()]);
      assert.strictEqual(r1, true);
      assert.strictEqual(r2, true);
      assert.strictEqual(created, 1);
      assert.strictEqual(connects, 1);
      assert.strictEqual(pings, 1);

      // Unexpected reply disposes client and returns false.
      mode = "wrong_reply";
      assert.strictEqual(await checker.check(), false);
      assert.strictEqual(disconnects, 1);

      // Timeout bounds hanging ping and disposes client without leaking.
      mode = "hang";
      const started = performance.now();
      assert.strictEqual(await checker.check(), false);
      assert.ok(performance.now() - started < 1_000);
      assert.strictEqual(disconnects, 2);
      finishPing.resolve("PONG");

      // After close(), no further client is created.
      await checker.close?.();
      assert.strictEqual(await checker.check(), false);
      assert.strictEqual(created, 2);
    });

    it("does not reconnect-storm or leak sockets against a stalled TCP endpoint", { timeout: 3_000 }, async () => {
      const sockets = new Set<Socket>();
      let accepted = 0;
      const server = createServer((socket) => {
        accepted++;
        sockets.add(socket);
        socket.on("close", () => sockets.delete(socket));
        socket.resume();
      });
      await new Promise<void>((resolve, reject) => {
        server.once("listening", resolve);
        server.once("error", reject);
        server.listen(0, "127.0.0.1");
      });
      const address = server.address();
      assert.ok(address && typeof address !== "string");

      const prevEnv = {
        REDIS_HOST: process.env.REDIS_HOST,
        REDIS_PORT: process.env.REDIS_PORT,
        REDIS_PASSWORD: process.env.REDIS_PASSWORD,
        REDIS_DB: process.env.REDIS_DB,
      };
      process.env.REDIS_HOST = "127.0.0.1";
      process.env.REDIS_PORT = String(address.port);
      process.env.REDIS_PASSWORD = "";
      process.env.REDIS_DB = "0";

      const checker = createRedisReadinessChecker({ timeoutMs: 120 });
      try {
        // Before first check, zero sockets opened (no startup reconnect storm).
        assert.strictEqual(accepted, 0);
        const [a, b] = await Promise.all([checker.check(), checker.check()]);
        assert.strictEqual(a, false);
        assert.strictEqual(b, false);
        assert.strictEqual(accepted, 1);
        const deadline = performance.now() + 1_000;
        while (sockets.size > 0 && performance.now() < deadline) {
          await delay(10);
        }
        assert.strictEqual(sockets.size, 0);
      } finally {
        await checker.close?.();
        for (const socket of sockets) socket.destroy();
        await new Promise<void>((resolve) => server.close(() => resolve()));
        for (const [key, value] of Object.entries(prevEnv)) {
          if (value === undefined) delete process.env[key];
          else process.env[key] = value;
        }
      }
    });
  });

  describe("GET /ready (Readiness - Live Database Integration)", () => {
    it("should connect to PostgreSQL and Redis and return 200 ready when both are available", async () => {
      if (!process.env.PGPASSWORD) {
        return;
      }

      const app = buildApp();
      await app.ready();

      const response = await app.inject({
        method: "GET",
        url: "/ready",
      });

      assert.strictEqual(response.statusCode, 200);
      const body = JSON.parse(response.payload);
      assert.strictEqual(body.status, "ready");
      assert.deepStrictEqual(body.checks, { database: "ok", redis: "ok" });

      await app.close();
    });
  });
});
