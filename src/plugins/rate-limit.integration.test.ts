import "../test/integration-preload.js";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { it } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { createRateLimiter } from "./rate-limit.js";
import { getRateLimitConfig } from "../config/rate-limit.js";

it("shares the project budget across Redis clients and resets it on expiry", async () => {
  const config = getRateLimitConfig({ RATE_LIMIT_KEY_PREFIX: `lumen:test:${randomUUID()}` });
  config.buckets.mediaRegister = { max: 2, windowMs: 1_000 };
  const first = createRateLimiter(config);
  const second = createRateLimiter(config);
  try {
    assert.deepEqual(await first.check("mediaRegister", "project-a"), { allowed: true });
    assert.deepEqual(await second.check("mediaRegister", "project-a"), { allowed: true });
    assert.deepEqual(await first.check("mediaRegister", "project-a"), {
      allowed: false,
      retryAfterSeconds: 1,
    });
    assert.deepEqual(await second.check("mediaRegister", "project-b"), { allowed: true });
    await delay(1_050);
    assert.deepEqual(await second.check("mediaRegister", "project-a"), { allowed: true });
  } finally {
    await Promise.all([first.close?.(), second.close?.()]);
  }
});
