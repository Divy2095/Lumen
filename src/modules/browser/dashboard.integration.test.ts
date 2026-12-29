import "../../test/integration-preload.js";
import { it } from "node:test";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { buildApp } from "../../app.js";
import { hashSha256 } from "../../shared/crypto.js";
import { TestPool } from "../../test/db-guard.js";
import { browserToken, testClerkService } from "./browser-test-fixtures.js";

it("onboards Clerk owners, isolates projects, and manages keys that authorize the media API", { timeout: 30000 }, async (test) => {
  const previousBackend = process.env.STORAGE_BACKEND;
  process.env.STORAGE_BACKEND = "local";
  const app = buildApp({ logger: false, clerkService: testClerkService() });
  const db = new TestPool();
  test.after(async () => {
    if (previousBackend === undefined) delete process.env.STORAGE_BACKEND;
    else process.env.STORAGE_BACKEND = previousBackend;
    await Promise.all([app.close(), db.end()]);
  });
  const subject = () => `user_${randomUUID().replaceAll("-", "")}`;
  const ownerSubject = subject();
  const otherSubject = subject();
  const ownerToken = await browserToken(ownerSubject);
  const otherToken = await browserToken(otherSubject);
  const origin = await app.listen({ host: "127.0.0.1", port: 0 });
  const projects = "/v1/browser/dashboard/projects";
  const owner = (path: string, method = "GET", body?: unknown) => request(ownerToken, path, method, body);
  const other = (path: string, method = "GET", body?: unknown) => request(otherToken, path, method, body);
  function request(token: string, path: string, method = "GET", body?: unknown) {
    return fetch(origin + path, {
      method,
      headers: { authorization: `Bearer ${token}`, ...(body === undefined ? {} : { "content-type": "application/json" }) },
      ...(body === undefined ? {} : { body: JSON.stringify(body) }),
      signal: AbortSignal.timeout(8_000),
    });
  }

  assert.deepEqual(await (await owner(projects)).json(), { projects: [] });
  const [first, second] = await Promise.all([
    owner(projects, "POST", { name: "Studio" }),
    owner(projects, "POST", { name: "Delivery" }),
  ]);
  assert.equal(first.status, 201);
  assert.equal(second.status, 201);
  const studio = await first.json() as { id: string; name: string };
  const delivery = await second.json() as { id: string; name: string };
  assert.deepEqual(Object.keys(studio).sort(), ["id", "name", "status"]);
  const stored = await db.query(
    `SELECT a.email, p.id FROM account_identities i JOIN accounts a ON a.id = i.account_id
     JOIN projects p ON p.account_id = a.id WHERE i.provider_subject = $1`,
    [ownerSubject],
  );
  assert.equal(stored.rowCount, 2);
  assert.ok(stored.rows.every(row => row.email === null));
  const named = await owner(`${projects}/${delivery.id}`, "PATCH", { name: "Studio" });
  assert.equal(named.status, 200);
  assert.equal((await named.json()).name, "Studio");
  assert.equal((await owner("/v1/browser/project")).status, 409);
  assert.deepEqual(await (await owner(`/v1/browser/project?project=${delivery.id}`)).json(), { id: delivery.id, name: "Studio" });
  assert.equal((await owner("/v1/browser/project?project=invalid")).status, 400);

  const existingAccount = randomUUID();
  await db.query("INSERT INTO accounts (id, email) VALUES ($1, $2)", [existingAccount, `${existingAccount}@test.invalid`]);
  await db.query("INSERT INTO account_identities (account_id, provider, provider_subject) VALUES ($1, 'clerk', $2)", [existingAccount, otherSubject]);
  const operatorProject = await other(projects, "POST", { name: "Operator linked" });
  assert.equal(operatorProject.status, 201);
  assert.equal((await db.query("SELECT account_id FROM projects WHERE id = $1", [(await operatorProject.json()).id])).rows[0].account_id, existingAccount);
  const keys = `${projects}/${delivery.id}/keys`;
  assert.equal((await other(keys)).status, 404);
  assert.equal((await other(`${projects}/${delivery.id}`, "PATCH", { name: "Foreign" })).status, 404);
  assert.equal((await other(keys, "POST", { name: "Foreign" })).status, 404);
  assert.equal((await other(`/v1/browser/project?project=${delivery.id}`)).status, 404);

  const created = await owner(keys, "POST", { name: "App backend", noExpiry: true });
  assert.equal(created.status, 201);
  assert.equal(created.headers.get("cache-control"), "no-store");
  const issued = await created.json() as { id: string; projectId: string; secret: string; expiresAt: string };
  assert.equal(issued.projectId, delivery.id);
  assert.ok(Date.parse(issued.expiresAt) > Date.now() + 89 * 86_400_000);
  const keyRow = await db.query("SELECT key_hash FROM api_keys WHERE id = $1", [issued.id]);
  assert.ok(keyRow.rows[0].key_hash === hashSha256(issued.secret));
  const listed = await (await owner(keys)).json();
  assert.equal(listed.keys.length, 1);
  assert.ok(!JSON.stringify(listed).includes(issued.secret));
  assert.equal((await request(issued.secret, projects)).status, 401);
  assert.equal((await other(`${keys}/${issued.id}/revoke`, "POST")).status, 404);
  assert.equal((await owner(`${projects}/${studio.id}/keys/${issued.id}/revoke`, "POST")).status, 404);

  const video = { original_filename: "clip.mp4", mime_type: "video/mp4", file_size_bytes: 1024 };
  assert.equal((await request(issued.secret, "/v1/media", "POST", video)).status, 201);
  const browserMedia = await owner(`/v1/browser/media?project=${delivery.id}`, "POST", video);
  assert.equal(browserMedia.status, 201);
  const browserAsset = await browserMedia.json();
  assert.equal((await db.query("SELECT project_id FROM media_assets WHERE id = $1", [browserAsset.id])).rows[0].project_id, delivery.id);
  assert.equal((await owner(`/v1/browser/media/${browserAsset.id}?project=${studio.id}`)).status, 404);
  assert.equal((await owner(`/v1/browser/media/${browserAsset.id}?project=${delivery.id}`)).status, 200);

  const rotation = await owner(`${keys}/${issued.id}/rotate`, "POST", { name: "Replacement" });
  assert.equal(rotation.status, 201);
  const replacement = await rotation.json();
  assert.equal(replacement.predecessorId, issued.id);
  assert.ok(replacement.secret !== issued.secret);
  assert.equal((await request(issued.secret, "/v1/media", "POST", video)).status, 201);
  const revoked = await owner(`${keys}/${issued.id}/revoke`, "POST");
  assert.equal(revoked.status, 200);
  const revocation = await revoked.json();
  assert.equal(revocation.status, "revoked");
  assert.equal((await (await owner(`${keys}/${issued.id}/revoke`, "POST")).json()).revokedAt, revocation.revokedAt);
  assert.equal((await request(issued.secret, "/v1/media", "POST", video)).status, 401);
  assert.equal((await request(replacement.secret, "/v1/media", "POST", video)).status, 201);
});
