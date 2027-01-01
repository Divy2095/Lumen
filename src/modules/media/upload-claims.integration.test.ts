import "../../test/integration-preload.js";
import assert from "node:assert/strict";
import { createHash, randomUUID } from "node:crypto";
import { mkdir, readFile, readdir, writeFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import { it, type TestContext } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import type { PoolClient, QueryResult } from "pg";
import fp from "fastify-plugin";
import { buildApp } from "../../app.js";
import { hashSha256 } from "../../shared/crypto.js";
import { defaultStorageService, LocalStorageService } from "../../shared/storage/local-storage.service.js";
import {
  createStorageRuntime,
  mediaRouteStorageOptions,
} from "../../shared/storage/storage-runtime.js";
import { TestPool } from "../../test/db-guard.js";
import { readTestMigrationPlan } from "../../test/migration-plan.js";
import { removeTestStorage, testStorageDirectory } from "../../test/test-environment.js";
import { mediaRoutes } from "./media.route.js";
import { MediaService } from "./media.service.js";
import { InvalidStateTransitionError } from "./media.types.js";
import { recoverClaimedUpload } from "./upload-publication.js";

const bytes = Buffer.from("000000106674797069736f6d00000000", "hex");

async function project(client: Pick<TestPool, "query">) {
  const accountId = randomUUID();
  const projectId = randomUUID();
  await client.query("INSERT INTO accounts(id,email) VALUES($1,$2)", [accountId, `${accountId}@test.invalid`]);
  await client.query("INSERT INTO projects(id,account_id,name) VALUES($1,$2,'Upload claim fixture')", [projectId, accountId]);
  return { accountId, projectId };
}

it("fresh guarded migration ledger includes 005 and enforces paired finite claim fields", async () => {
  const pool = new TestPool();
  const client = await pool.connect();
  try {
    assert.deepEqual((await client.query("SELECT name FROM pgmigrations ORDER BY id")).rows.map(row => row.name),
      (await readTestMigrationPlan()).map(entry => entry.name.slice(0, -4)));
    const columns = await client.query(`SELECT column_name, data_type, is_nullable, column_default
      FROM information_schema.columns WHERE table_schema='public' AND table_name='media_assets'
      AND column_name IN ('upload_claim_id','upload_claim_deadline_at') ORDER BY column_name`);
    assert.deepEqual(columns.rows, [
      { column_name: "upload_claim_deadline_at", data_type: "timestamp with time zone", is_nullable: "YES", column_default: null },
      { column_name: "upload_claim_id", data_type: "uuid", is_nullable: "YES", column_default: null },
    ]);
    await client.query("BEGIN");
    const { projectId } = await project(client);
    const asset = await client.query(`INSERT INTO media_assets(project_id,original_filename,mime_type,file_size_bytes,storage_key)
      VALUES($1,'fixture.mp4','video/mp4',16,'fixture.mp4') RETURNING id`, [projectId]);
    const id = asset.rows[0].id;
    const claim = randomUUID();
    const finite = new Date();
    const update = (claimId: string | null, deadline: Date | string | null) => client.query(
      "UPDATE media_assets SET upload_claim_id=$2,upload_claim_deadline_at=$3 WHERE id=$1", [id, claimId, deadline]);
    assert.equal((await update(claim, finite)).rowCount, 1);
    assert.equal((await update(null, null)).rowCount, 1);
    // Catch each constraint failure in a subtransaction so the per-query guard
    // can keep verifying the connected marker in the outer transaction.
    assert.match(id, /^[0-9a-f-]{36}$/);
    const rejected = await client.query(`DO $$ DECLARE candidate record; failed_constraint text; BEGIN
      FOR candidate IN SELECT * FROM (VALUES
        (gen_random_uuid(), NULL::timestamptz),
        (NULL::uuid, clock_timestamp()),
        (gen_random_uuid(), 'infinity'::timestamptz),
        (gen_random_uuid(), '-infinity'::timestamptz)
      ) AS cases(claim_id, deadline) LOOP
        BEGIN
          UPDATE media_assets SET upload_claim_id=candidate.claim_id,
            upload_claim_deadline_at=candidate.deadline WHERE id='${id}'::uuid;
          RAISE EXCEPTION 'invalid upload claim accepted';
        EXCEPTION WHEN check_violation THEN
          GET STACKED DIAGNOSTICS failed_constraint = CONSTRAINT_NAME;
          IF failed_constraint <> 'chk_media_assets_upload_claim' THEN RAISE; END IF;
        END;
      END LOOP;
    END $$;`);
    assert.equal(rejected.command, "DO");
    assert.deepEqual((await client.query("SELECT upload_claim_id,upload_claim_deadline_at FROM media_assets WHERE id=$1", [id])).rows,
      [{ upload_claim_id: null, upload_claim_deadline_at: null }]);
  } finally {
    await client.query("ROLLBACK").finally(() => client.release());
    await pool.end();
  }
});

it("005 schema-level upgrade retains legacy assets and their stored original", async () => {
  const dir = testStorageDirectory(`claim-upgrade-${randomUUID()}`);
  const pool = new TestPool();
  const client = await pool.connect();
  try {
    await client.query("BEGIN");
    const schema = "lumen_test_webhook_upgrade";
    const verified = await client.query(`SELECT pg_get_userbyid(nspowner)=current_user AS owned,
      NOT EXISTS(SELECT 1 FROM pg_class WHERE relnamespace=n.oid)
      AND NOT EXISTS(SELECT 1 FROM pg_proc WHERE pronamespace=n.oid) AS empty
      FROM pg_namespace n WHERE nspname=$1`, [schema]);
    assert.deepEqual(verified.rows, [{ owned: true, empty: true }]);
    await client.query(`SET LOCAL search_path TO "${schema}", pg_catalog`);
    const plan = await readTestMigrationPlan();
    for (const entry of plan.slice(0, 4)) await client.query(entry.up);
    const { projectId } = await project(client);
    const token = "upgrade-fixture";
    const legacy = await client.query(`INSERT INTO media_assets(project_id,original_filename,mime_type,file_size_bytes,
      uploaded_bytes,storage_key,upload_token_hash,upload_token_expires_at,status,metadata)
      VALUES($1,'pending.mp4','video/mp4',16,0,'pending.mp4',$2,clock_timestamp()+interval '1 hour','uploading',NULL),
      ($1,'consumed.mp4','video/mp4',16,0,'consumed.mp4',NULL,NULL,'uploading',jsonb_build_object('consumed_token_hash',$2::text)),
      ($1,'original.mp4','video/mp4',16,16,'original.mp4',NULL,NULL,'ready',NULL),
      ($1,'failed.mp4','video/mp4',16,0,'failed.mp4',NULL,NULL,'failed',NULL)
      RETURNING id, original_filename`, [projectId, hashSha256(token)]);
    await writeFile(join(dir, "original.mp4"), bytes, { flag: "wx" });
    const before = await client.query("SELECT to_jsonb(a) AS row FROM media_assets a ORDER BY id");
    await client.query(plan[4]!.up);
    const after = await client.query("SELECT to_jsonb(a) AS row FROM media_assets a ORDER BY id");
    assert.deepEqual(after.rows, before.rows.map(({ row }) => ({
      row: { ...row, upload_claim_id: null, upload_claim_deadline_at: null },
    })));
    assert.deepEqual(await readFile(join(dir, "original.mp4")), bytes);
    for (const entry of plan.slice(5)) await client.query(entry.up);
    const after008 = await client.query("SELECT to_jsonb(a) AS row FROM media_assets a ORDER BY id");
    assert.ok(after008.rows.every(({ row }) => row.storage_destination_id === null));
    const service = new MediaService(client as unknown as TestPool);
    const pending = legacy.rows.find(row => row.original_filename === "pending.mp4");
    assert.equal((await service.findAssetForUploadPreflight(pending.id, token)).claimed, true);
    assert.deepEqual(await readdir(dir), ["original.mp4"]);
  } finally {
    await client.query("ROLLBACK").finally(() => client.release());
    await pool.end();
    await removeTestStorage(dir);
  }
});

type Query = (sql: string, values?: unknown[]) => Promise<QueryResult>;
type Fault = (query: Query, sql: string, values?: unknown[]) => Promise<QueryResult>;

function adapt(pool: TestPool, onQuery?: Fault, onClientQuery?: Fault): TestPool {
  return new Proxy(pool, {
    get(target, key) {
      if (key === "query" && onQuery)
        return (sql: string, values?: unknown[]) => onQuery(target.query.bind(target), sql, values);
      if (key === "connect" && onClientQuery) return async () => {
        const client = await target.connect();
        return new Proxy(client, {
          get(session, member) {
            if (member === "query")
              return (sql: string, values?: unknown[]) => onClientQuery(session.query.bind(session), sql, values);
            if (member === "release") return session.release.bind(session);
            return Reflect.get(session, member, session);
          },
        });
      };
      const value = Reflect.get(target, key, target);
      return typeof value === "function" ? value.bind(target) : value;
    },
  });
}

async function fixture(t: TestContext) {
  const dir = testStorageDirectory(`claim-http-${randomUUID()}`);
  const previous = process.env.STORAGE_BASE_DIR;
  const previousBackend = process.env.STORAGE_BACKEND;
  process.env.STORAGE_BASE_DIR = dir;
  process.env.STORAGE_BACKEND = "local";
  const runtime = createStorageRuntime();
  const observer = new TestPool({ statement_timeout: 6000 });
  const pools = [observer];
  const apps: ReturnType<typeof buildApp>[] = [];
  let ids: Awaited<ReturnType<typeof project>> | undefined;
  const assets: string[] = [];
  t.after(async () => {
    try {
      for (const app of apps) await app.close();
      await observer.query("DELETE FROM outbox_events WHERE payload->>'mediaAssetId' = ANY($1::text[])", [assets]);
      await observer.query("DELETE FROM processing_jobs WHERE media_asset_id = ANY($1::uuid[])", [assets]);
      await observer.query("DELETE FROM processing_capacity_reservations WHERE media_asset_id = ANY($1::uuid[])", [assets]);
      await observer.query("DELETE FROM media_assets WHERE id = ANY($1::uuid[])", [assets]);
      if (ids) {
        await observer.query("DELETE FROM projects WHERE id=$1", [ids.projectId]);
        await observer.query("DELETE FROM accounts WHERE id=$1", [ids.accountId]);
      }
    } finally {
      try {
        await Promise.all(pools.map(pool => pool.end()));
      } finally {
        runtime.close();
        if (previous === undefined) delete process.env.STORAGE_BASE_DIR;
        else process.env.STORAGE_BASE_DIR = previous;
        if (previousBackend === undefined) delete process.env.STORAGE_BACKEND;
        else process.env.STORAGE_BACKEND = previousBackend;
        await removeTestStorage(dir);
      }
    }
  });
  const { projectId } = ids = await project(observer);
  const service = new MediaService(observer, runtime);
  const register = async () => {
    const result = await service.registerMedia(projectId, {
      original_filename: "fixture.mp4", mime_type: "video/mp4", file_size_bytes: bytes.length,
    });
    assets.push(result.id);
    return result;
  };
  const pool = () => {
    const p = new TestPool({ max: 1, statement_timeout: 6000, application_name: `upload-claim-${randomUUID()}` });
    pools.push(p);
    return p;
  };
  const app = async (db: TestPool) => {
    const server = buildApp({ skipDatabase: true });
    apps.push(server);
    server.register(fp(async (scope) => {
      scope.decorate("db", db);
      scope.decorate("authenticateApiKey", async () => {});
    }));
    server.register(mediaRoutes, mediaRouteStorageOptions(runtime));
    await server.ready();
    return server;
  };
  const snapshot = async (id: string) => {
    const { rows: [asset] } = await observer.query(`SELECT *,
      upload_claim_deadline_at > clock_timestamp() AS claim_active FROM media_assets WHERE id=$1`, [id]);
    assert.ok(asset);
    return asset;
  };
  const work = async (id: string, expected: number) => {
    const jobs = await observer.query("SELECT id, operation, status FROM processing_jobs WHERE media_asset_id=$1 ORDER BY operation", [id]);
    const events = await observer.query("SELECT aggregate_id, event_type, published_at FROM outbox_events WHERE payload->>'mediaAssetId'=$1", [id]);
    assert.equal(jobs.rowCount, expected);
    assert.equal(events.rowCount, expected);
    if (expected) {
      assert.deepEqual(jobs.rows.map(row => row.operation), ["extract_metadata", "generate_thumbnail"]);
      assert.ok(jobs.rows.every(row => row.status === "queued"));
      assert.deepEqual(events.rows.map(row => row.aggregate_id).sort(), jobs.rows.map(row => row.id).sort());
      assert.ok(events.rows.every(row => row.event_type === "processing_job.created" && row.published_at === null));
    }
  };
  return { dir, runtime, observer, service, register, pool, app, snapshot, work };
}

it("recovers a verified original from a fresh connection without duplicating jobs", async (t) => {
  const f = await fixture(t);
  const asset = await f.register();
  const claimed = await f.service.claimUploadToken(asset.id, asset.upload_token);
  assert.ok(claimed.claimed);
  const { id: assetId, projectId, claimId, storageKey, storageDestinationId, fileSizeBytes } = claimed.asset;
  assert.equal(storageDestinationId, f.runtime.defaultDestinationId);
  const target = { projectId, assetId, claimId };
  const expectedSha256 = createHash("sha256").update(bytes).digest("hex");
  const intent = { ...target, storageKey, storageDestinationId, fileSizeBytes, expectedSha256 };
  assert.deepEqual(await f.service.recordUploadExpectedSha256(intent), { recorded: true });
  await assert.rejects(
    f.observer.query("UPDATE media_assets SET upload_expected_sha256=$2 WHERE id=$1", [assetId, "f".repeat(64)]),
    { code: "23514" },
  );
  await assert.rejects(
    f.observer.query("UPDATE media_assets SET storage_key=$2 WHERE id=$1", [assetId, "different.mp4"]),
    { code: "23514" },
  );
  await assert.rejects(
    f.observer.query("UPDATE media_assets SET storage_destination_id=$2 WHERE id=$1", [assetId, "other-dest"]),
    { code: "23514" },
  );

  const filePath = defaultStorageService.resolvePath(storageKey);
  await mkdir(dirname(filePath), { recursive: true });
  await writeFile(filePath, bytes, { flag: "wx" });
  await f.work(assetId, 0);

  const recovery = new MediaService(f.pool(), f.runtime);
  const competingRecovery = new MediaService(f.pool(), f.runtime);
  const outcomes = await Promise.all([
    recoverClaimedUpload(recovery, f.runtime, target),
    recoverClaimedUpload(competingRecovery, f.runtime, target),
  ]);
  assert.deepEqual(outcomes.map(result => result.outcome).sort(), ["already_ready", "recovered"]);
  assert.equal((await recoverClaimedUpload(recovery, f.runtime, target)).outcome, "already_ready");
  assert.equal((await f.snapshot(assetId)).status, "ready");
  assert.deepEqual(await readFile(filePath), bytes);
  await f.work(assetId, 2);
});

it("reserves the remote publication budget after the transfer window", async (t) => {
  const f = await fixture(t);
  const asset = await f.register();
  const before = (await f.observer.query("SELECT clock_timestamp() AS now")).rows[0].now as Date;
  // Zero transfer time models an upload that has exhausted its transfer window.
  const claim = await f.service.claimUploadToken(asset.id, asset.upload_token, 0, 80_000);
  assert.ok(claim.claimed);
  const after = (await f.observer.query("SELECT clock_timestamp() AS now")).rows[0].now as Date;
  const deadline = (await f.snapshot(asset.id)).upload_claim_deadline_at as Date;
  assert.ok(deadline.getTime() >= before.getTime() + 110_000);
  assert.ok(deadline.getTime() <= after.getTime() + 110_000);
});

function upload(app: ReturnType<typeof buildApp>, asset: { upload_url: string; upload_token: string }) {
  return app.inject({
    method: "PUT", url: asset.upload_url,
    headers: { authorization: `Bearer ${asset.upload_token}`, "content-type": "video/mp4", "content-length": String(bytes.length) },
    payload: bytes,
  });
}

async function waitFor(condition: () => Promise<boolean>, reason: string) {
  const end = performance.now() + 4000;
  while (performance.now() < end) {
    if (await condition()) return;
    await delay(15);
  }
  assert.fail(reason);
}

async function pid(connection: Pick<TestPool, "query">) {
  return (await connection.query("SELECT pg_backend_pid() AS pid")).rows[0].pid as number;
}

async function blocking(observer: TestPool, waiter: number): Promise<number[]> {
  return (await observer.query("SELECT pg_blocking_pids($1) AS blockers", [waiter])).rows[0].blockers;
}

it("two HTTP uploads contend on one token and only the winner opens a writer", { timeout: 15_000 }, async (t) => {
  const f = await fixture(t);
  const asset = await f.register();
  const first = f.pool();
  const second = f.pool();
  const firstPid = await pid(first), secondPid = await pid(second);
  const winner = Promise.withResolvers<string>();
  const resume = Promise.withResolvers<void>();
  let firstClaimCommitPending = false;
  const pause: Fault = async (query, sql, values) => {
    const result = await query(sql, values);
    if (sql.includes("RETURNING id, project_id, file_size_bytes, storage_key, storage_destination_id, upload_claim_id") &&
        values?.[0] === asset.id && result.rowCount === 1) {
      firstClaimCommitPending = true;
    }
    if (sql === "COMMIT" && firstClaimCommitPending) {
      firstClaimCommitPending = false;
      // Wait for the winner AFTER COMMIT so the loser wakes up immediately and receives 409.
      const claimId = (await f.snapshot(asset.id)).upload_claim_id as string | null;
      if (claimId) {
        winner.resolve(claimId);
        await resume.promise;
      }
    }
    return result;
  };
  const a = await f.app(adapt(first, undefined, pause));
  const b = await f.app(adapt(second, undefined, pause));
  const writers = t.mock.method(defaultStorageService, "createTempWriteStream");
  const blocker = await f.pool().connect();
  const pending: ReturnType<typeof upload>[] = [];
  try {
    const owner = await pid(blocker);
    await blocker.query("BEGIN");
    await blocker.query("SELECT id FROM media_assets WHERE id=$1 FOR UPDATE", [asset.id]);
    pending.push(upload(a, asset), upload(b, asset));
    const responses = pending.map(response => Promise.resolve(response));
    await waitFor(async () => {
      const [left, right] = await Promise.all([blocking(f.observer, firstPid), blocking(f.observer, secondPid)]);
      return (left.includes(owner) && (right.includes(owner) || right.includes(firstPid))) ||
        (right.includes(owner) && (left.includes(owner) || left.includes(secondPid)));
    }, "Two upload claim sessions did not reach the observed lock wait");
    await blocker.query("ROLLBACK");
    const loser = await Promise.race(responses);
    assert.equal(loser.statusCode, 409);
    assert.equal(loser.json().error, "upload_in_progress_or_consumed");
    const claim = (await f.snapshot(asset.id)).upload_claim_id;
    assert.equal(await winner.promise, claim);
    assert.equal(writers.mock.callCount(), 0);
    resume.resolve();
    assert.deepEqual((await Promise.all(responses)).map(response => response.statusCode).sort(), [200, 409]);
    const after = await f.snapshot(asset.id);
    assert.equal(after.upload_claim_id, claim);
    assert.equal(after.upload_token_hash, null);
    assert.equal(after.upload_token_expires_at, null);
    assert.equal(after.metadata.consumed_token_hash, hashSha256(asset.upload_token));
    assert.ok(after.upload_claim_deadline_at instanceof Date);
    assert.equal(after.status, "ready");
    assert.equal(writers.mock.callCount(), 1);
    assert.equal(writers.mock.calls[0]?.arguments[0], `${asset.id}.${claim}.upload.tmp`);
    assert.deepEqual(await readFile(join(f.dir, after.storage_key)), bytes);
    assert.deepEqual(await readdir(join(f.dir, ".tmp")), []);
    await f.work(asset.id, 2);
  } finally {
    resume.resolve();
    await blocker.query("ROLLBACK").finally(() => blocker.release());
    await Promise.allSettled(pending);
  }
});

for (const action of ["finalize", "fail", "claim"] as const)
it(`${action} rechecks PostgreSQL time after waiting for the asset lock`, { timeout: 12_000 }, async (t) => {
  const f = await fixture(t);
  const asset = await f.register();
  const claim = action === "claim" ? null : await f.service.claimUploadToken(asset.id, asset.upload_token);
  const claimId = claim?.claimed ? claim.asset.claimId : null;
  if (action !== "claim") assert.ok(claimId);
  const blockedPool = f.pool();
  const waiter = await pid(blockedPool);
  const blocker = await f.pool().connect();
  let pending: Promise<unknown> | undefined;
  let publications = 0;
  try {
    const owner = await pid(blocker);
    const deadlineColumn = action === "claim" ? "upload_token_expires_at" : "upload_claim_deadline_at";
    await f.observer.query(`UPDATE media_assets SET ${deadlineColumn}=clock_timestamp()+interval '2 seconds' WHERE id=$1`, [asset.id]);
    const active = async () => (await f.observer.query(
      `SELECT ${deadlineColumn} > clock_timestamp() AS active FROM media_assets WHERE id=$1`, [asset.id],
    )).rows[0].active as boolean;
    await blocker.query("BEGIN");
    await blocker.query("SELECT id FROM media_assets WHERE id=$1 FOR UPDATE", [asset.id]);
    const service = new MediaService(blockedPool);
    if (action === "claim") {
      pending = service.claimUploadToken(asset.id, asset.upload_token)
        .then(result => assert.deepEqual(result, { claimed: false, reason: "expired" }));
    } else if (action === "fail") {
      pending = service.markUploadFailed(asset.id, claimId).then(result => assert.equal(result, false));
    } else {
      assert.ok(claimId);
      pending = assert.rejects(service.finalizeUpload(asset.id, bytes.length, {
        id: claimId, publish: async () => { publications++; },
      }), InvalidStateTransitionError);
    }
    void pending.catch(() => {});
    await waitFor(async () => (await blocking(f.observer, waiter)).includes(owner), "Finalizer did not wait for the asset lock");
    assert.equal(await active(), true);
    await waitFor(async () => !(await active()), "Deadline did not expire on PostgreSQL time");
    await blocker.query("ROLLBACK");
    await pending;
    const after = await f.snapshot(asset.id);
    assert.equal(after.status, "uploading");
    assert.equal(after.upload_claim_id, claimId);
    if (action === "claim") assert.equal(after.upload_token_hash, hashSha256(asset.upload_token));
    assert.equal(Number(after.uploaded_bytes), 0);
    assert.equal(publications, 0);
    await assert.rejects(readFile(join(f.dir, after.storage_key)), { code: "ENOENT" });
    await f.work(asset.id, 0);
  } finally {
    await blocker.query("ROLLBACK").finally(() => blocker.release());
    await pending?.catch(() => {});
  }
});

it("committed claim with simulated lost acknowledgement opens no writer", async (t) => {
  const f = await fixture(t);
  const asset = await f.register();
  const writers = t.mock.method(defaultStorageService, "createTempWriteStream");
  let claimCommitted = false;
  const app = await f.app(adapt(f.pool(), undefined, async (query, sql, values) => {
    if (sql.includes("RETURNING id, project_id, file_size_bytes, storage_key, storage_destination_id, upload_claim_id") &&
        values?.[0] === asset.id) {
      const result = await query(sql, values);
      if (result.rowCount === 1) claimCommitted = true;
      return result;
    }
    const result = await query(sql, values);
    if (claimCommitted && sql === "COMMIT") {
      claimCommitted = false;
      assert.ok((await f.snapshot(asset.id)).upload_claim_id);
      throw new Error("simulated lost claim reply after PostgreSQL commit");
    }
    return result;
  }));
  assert.equal((await upload(app, asset)).statusCode, 500);
  const retry = await upload(app, asset);
  assert.equal(retry.statusCode, 409);
  assert.equal(retry.json().error, "upload_in_progress_or_consumed");
  const after = await f.snapshot(asset.id);
  assert.equal(after.status, "uploading");
  assert.equal(after.upload_token_hash, null);
  assert.equal(after.metadata.consumed_token_hash, hashSha256(asset.upload_token));
  assert.equal(writers.mock.callCount(), 0);
  assert.deepEqual(await readdir(join(f.dir, ".tmp")), []);
  await assert.rejects(readFile(join(f.dir, after.storage_key)), { code: "ENOENT" });
  await f.work(asset.id, 0);
});

for (const boundary of ["committed-lost-reply", "committed-unreadable", "pre-commit-rejected", "commit-not-forwarded"] as const) {
  it(`finalization preserves the right files at ${boundary}`, async (t) => {
    const f = await fixture(t);
    const asset = await f.register();
    let targeted = false;
    let abortedReadback = false;
    const app = await f.app(adapt(f.pool(), async (query, sql, values) => {
      if (boundary === "committed-unreadable" && targeted && sql.includes("SELECT status") &&
          values?.[0] === asset.id) {
        abortedReadback = true;
        throw new Error("simulated unavailable commit readback");
      }
      return query(sql, values);
    }, async (query, sql, values) => {
      if (sql.includes("SET status = 'ready'") && values?.[0] === asset.id) targeted = true;
      if (targeted && boundary === "pre-commit-rejected" && sql.includes("INSERT INTO processing_jobs")) {
        const published = await f.snapshot(asset.id);
        assert.deepEqual(await readFile(join(f.dir, published.storage_key)), bytes);
        // Force a real database error inside the transaction.
        return query("SELECT 1 / 0");
      }
      if (targeted && sql === "COMMIT") {
        if (boundary === "commit-not-forwarded") throw new Error("simulated unknown COMMIT outcome");
        assert.equal((await query(sql)).command, "COMMIT");
        assert.equal((await f.snapshot(asset.id)).status, "ready");
        await f.work(asset.id, 2);
        throw new Error("simulated lost finalization reply after PostgreSQL commit");
      }
      return query(sql, values);
    }));
    const response = await upload(app, asset);
    const committed = boundary === "committed-lost-reply" || boundary === "committed-unreadable";
    assert.equal(response.statusCode, boundary === "committed-lost-reply" ? 200 : 500);
    assert.equal(targeted, true);
    const after = await f.snapshot(asset.id);
    const path = join(f.dir, after.storage_key);
    assert.equal(after.status, boundary === "pre-commit-rejected" ? "failed" :
      boundary === "commit-not-forwarded" ? "uploading" : "ready");
    await f.work(asset.id, committed ? 2 : 0);
    if (boundary === "pre-commit-rejected") await assert.rejects(readFile(path), { code: "ENOENT" });
    else assert.deepEqual(await readFile(path), bytes);
    assert.deepEqual(await readdir(join(f.dir, ".tmp")), []);
    if (committed) {
      assert.equal(abortedReadback, boundary === "committed-unreadable");
      const replay = await upload(app, asset);
      assert.equal(replay.statusCode, 409);
      assert.equal(replay.json().error, "asset_already_uploaded");
      await f.work(asset.id, 2);
    }
  });
}

it("claimless legacy operations work and cannot bypass a real claim, even with a wrong ID", async (t) => {
  const f = await fixture(t);
  const legacy = await f.register(), legacyFailure = await f.register(), current = await f.register();
  const legacyRow = await f.snapshot(legacy.id);
  assert.equal(legacyRow.upload_claim_id, null);
  assert.equal(legacyRow.upload_claim_deadline_at, null);
  const legacyPath = join(f.dir, legacyRow.storage_key);
  const storage = new LocalStorageService(f.dir);
  await storage.init();
  const temp = storage.createTempFilePath("legacy");
  await writeFile(temp, bytes, { flag: "wx" });
  await storage.commitFile(temp, legacyRow.storage_key);
  assert.equal((await f.service.finalizeUpload(legacy.id, bytes.length)).status, "ready");
  assert.equal((await f.snapshot(legacy.id)).upload_claim_id, null);
  assert.deepEqual(await readFile(legacyPath), bytes);
  await f.work(legacy.id, 2);
  assert.equal(await f.service.markUploadFailed(legacyFailure.id), true);
  const failed = await f.snapshot(legacyFailure.id);
  assert.equal(failed.status, "failed");
  assert.equal(failed.upload_claim_id, null);
  await f.work(legacyFailure.id, 0);
  await assert.rejects(readFile(join(f.dir, failed.storage_key)), { code: "ENOENT" });

  const claim = await f.service.claimUploadToken(current.id, current.upload_token);
  assert.ok(claim.claimed);
  const before = await f.snapshot(current.id);
  const otherSession = new MediaService(f.pool());
  await assert.rejects(otherSession.finalizeUpload(current.id, bytes.length), InvalidStateTransitionError);
  assert.equal(await otherSession.markUploadFailed(current.id), false);
  const wrong = randomUUID();
  await assert.rejects(otherSession.finalizeUpload(current.id, bytes.length, {
    id: wrong, publish: async () => assert.fail("Wrong claim reached publication"),
  }), InvalidStateTransitionError);
  assert.equal(await otherSession.markUploadFailed(current.id, wrong), false);
  assert.deepEqual(await f.snapshot(current.id), before);
  await f.work(current.id, 0);
  await assert.rejects(readFile(join(f.dir, before.storage_key)), { code: "ENOENT" });
  const ownTemp = storage.createTempFilePath("owner");
  await writeFile(ownTemp, bytes, { flag: "wx" });
  assert.equal((await f.service.finalizeUpload(current.id, bytes.length, {
    id: claim.asset.claimId, publish: () => storage.commitFile(ownTemp, claim.asset.storageKey),
  })).status, "ready");
  await f.work(current.id, 2);
  assert.deepEqual(await readFile(join(f.dir, before.storage_key)), bytes);
});
