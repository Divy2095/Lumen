import "../../test/integration-preload.js";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { readFile, readdir, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { it, type TestContext } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import type { QueryResult } from "pg";
import { ProvisioningService } from "../auth/provisioning.service.js";
import { TestPool } from "../../test/db-guard.js";
import {
  removeTestStorage, testStorageDirectory, TEST_DATABASE, TEST_ROLE,
} from "../../test/test-environment.js";
import { MediaService } from "./media.service.js";
import { InvalidStateTransitionError } from "./media.types.js";
import {
  UploadExpirationService,
  type UploadClaimSelection,
  type UploadExpirationSession,
} from "./upload-expiration.service.js";

type Query = (sql: string, values?: unknown[]) => Promise<QueryResult>;
type Adapter = (query: Query, sql: string, values?: unknown[]) => Promise<QueryResult>;
const oldDeadline = "2000-01-01T00:00:00.123456Z";
const futureDeadline = "2999-01-01T00:00:00.123456Z";

async function fixture(t: TestContext) {
  const pool = new TestPool({ statement_timeout: 6_000, connectionTimeoutMillis: 5_000 });
  const dir = testStorageDirectory(`upload-expiration-${randomUUID()}`);
  const files = ["original.mp4", "published.mp4", "temporary.part"];
  const projectId = randomUUID();
  const otherProjectId = randomUUID();
  const accountId = randomUUID();
  const assetIds: string[] = [];
  t.after(async () => {
    try {
      await pool.query("DELETE FROM outbox_events WHERE payload->>'mediaAssetId' = ANY($1::text[])", [assetIds]);
      await pool.query("DELETE FROM processing_jobs WHERE media_asset_id = ANY($1::uuid[])", [assetIds]);
      await pool.query("DELETE FROM processing_capacity_reservations WHERE media_asset_id = ANY($1::uuid[])", [assetIds]);
      await pool.query("DELETE FROM media_assets WHERE id = ANY($1::uuid[])", [assetIds]);
      await pool.query("DELETE FROM projects WHERE id = ANY($1::uuid[])", [[projectId, otherProjectId]]);
      await pool.query("DELETE FROM accounts WHERE id = $1", [accountId]);
    } finally {
      await pool.end().finally(() => removeTestStorage(dir));
    }
  });
  for (const file of files) await writeFile(join(dir, file), file, { flag: "wx" });
  await pool.query("INSERT INTO accounts(id,email) VALUES($1,$2)", [accountId, `${accountId}@test.invalid`]);
  await pool.query(
    "INSERT INTO projects(id,account_id,name) VALUES($1,$3,'Expiration'),($2,$3,'Other project')",
    [projectId, otherProjectId, accountId],
  );
  const asset = async ({
    deadline = oldDeadline as string | null,
    status = "uploading",
    project = projectId,
    metadata = { consumed_token_hash: "private-token-hash", nested: { untouched: [1, 2] } } as object | null,
  } = {}): Promise<UploadClaimSelection> => {
    const id = randomUUID();
    const claimId = randomUUID();
    assetIds.push(id);
    await pool.query(
      `INSERT INTO media_assets(id,project_id,status,upload_claim_id,upload_claim_deadline_at,
         original_filename,mime_type,file_size_bytes,storage_key,metadata)
       VALUES($1,$2,$3,$4,$5,'original.mp4','video/mp4',16,$6,$7)`,
      [id, project, status, deadline === null ? null : claimId, deadline, join(dir, "original.mp4"), metadata],
    );
    return { asset_id: id, claim_id: claimId };
  };
  const operator = (adapter?: Adapter) => new UploadExpirationService(async () => {
    const client = await pool.connect();
    const target = new ProvisioningService(client, { database: TEST_DATABASE, role: TEST_ROLE });
    const query: Query = client.query.bind(client);
    return {
      db: { query: ((sql: string, values?: unknown[]) =>
        adapter ? adapter(query, sql, values) : query(sql, values)) as UploadExpirationSession["db"]["query"] },
      verifyTarget: () => target.verifyTarget(),
      close: async () => { client.release(true); },
    };
  });
  const snapshot = async (claim: UploadClaimSelection) => {
    const { rows } = await pool.query("SELECT to_jsonb(a) AS asset FROM media_assets a WHERE id=$1", [claim.asset_id]);
    return rows[0]!.asset;
  };
  const snapshotWork = async (claim: UploadClaimSelection) => {
    const { rows: jobs } = await pool.query(
      "SELECT to_jsonb(j) AS record FROM processing_jobs j WHERE media_asset_id = $1 ORDER BY id",
      [claim.asset_id],
    );
    const { rows: events } = await pool.query(
      `SELECT to_jsonb(e) AS record FROM outbox_events e
       WHERE payload->>'mediaAssetId' = $1::text
          OR (aggregate_type = 'processing_job' AND aggregate_id = ANY($2::uuid[]))
       ORDER BY id`,
      [claim.asset_id, jobs.map(({ record }) => record.id)],
    );
    return { jobs, events };
  };
  const checkWorkAndFiles = async (jobs = 0) => {
    assert.equal((await pool.query("SELECT id FROM processing_jobs WHERE media_asset_id = ANY($1::uuid[])", [assetIds])).rowCount, jobs);
    assert.equal((await pool.query("SELECT id FROM outbox_events WHERE payload->>'mediaAssetId' = ANY($1::text[])", [assetIds])).rowCount, jobs);
    assert.deepEqual((await readdir(dir)).sort(), files);
    for (const file of files) assert.equal(await readFile(join(dir, file), "utf8"), file);
  };
  return { pool, projectId, otherProjectId, asset, operator, snapshot, snapshotWork, checkWorkAndFiles };
}

it("previews without writes, expires only eligible pairs and preserves unrelated fields, files and work", async t => {
  const f = await fixture(t);
  const expired = await f.asset();
  const noMetadata = await f.asset({ metadata: null });
  const future = await f.asset({ deadline: futureDeadline });
  const legacy = await f.asset({ deadline: null });
  const terminal = await f.asset({ status: "ready" });
  const otherProject = await f.asset({ project: f.otherProjectId });
  const wrong = { ...await f.asset(), claim_id: randomUUID() };
  const unusableMetadata = await f.asset();
  await f.pool.query("UPDATE media_assets SET metadata = '[1,2]'::jsonb WHERE id = $1",
    [unusableMetadata.asset_id]);
  const claims = [unusableMetadata, future, expired, wrong, noMetadata, legacy, terminal, otherProject];
  const selection = { projectId: f.projectId, claims };
  const jobId = randomUUID();
  await f.pool.query(
    `INSERT INTO processing_jobs (id, project_id, media_asset_id, operation, parameters,
       status, current_attempt_number, created_at, started_at, completed_at)
     VALUES ($1,$2,$3,'generate_thumbnail','{"offset_seconds":1}', 'completed',1,
       '1999-12-31T23:59:58.123456Z','2000-01-01T00:00:00.123456Z','2000-01-01T00:00:01.123456Z')`,
    [jobId, f.projectId, expired.asset_id],
  );
  await f.pool.query(
    `INSERT INTO outbox_events (aggregate_type,aggregate_id,event_type,payload,created_at,published_at,attempts_count)
     VALUES ('processing_job',$1,'processing_job.created',$2,
       '1999-12-31T23:59:58.123456Z','1999-12-31T23:59:59.123456Z',1)`,
    [jobId, { jobId, mediaAssetId: expired.asset_id, operation: "generate_thumbnail" }],
  );
  const work = await f.snapshotWork(expired);
  assert.equal(work.jobs.length, 1);
  assert.equal(work.events.length, 1);
  const original = await Promise.all(claims.map(f.snapshot));
  const operator = f.operator();
  const expected = ["metadata_unusable", "not_expired", "eligible", "stale_claim", "eligible", "unclaimed", "already_terminal", "not_found"];
  assert.deepEqual((await operator.preview(selection)).map(result => result.outcome), expected);
  assert.deepEqual(await Promise.all(claims.map(f.snapshot)), original);
  assert.deepEqual(await f.snapshotWork(expired), work);
  await f.checkWorkAndFiles(1);
  assert.deepEqual((await operator.expire(selection)).map(result => result.outcome),
    expected.map(outcome => outcome === "eligible" ? "expired" : outcome));
  const updated = await Promise.all(claims.map(f.snapshot));
  for (const index of [2, 4]) {
    const before = original[index];
    const { updated_at, status, metadata, ...other } = updated[index];
    const { updated_at: originalTimestamp, status: originalStatus, metadata: originalMetadata, ...originalOther } = before;
    assert.equal(originalStatus, "uploading");
    assert.equal(status, "failed");
    assert.notEqual(updated_at, originalTimestamp);
    assert.deepEqual(other, originalOther);
    const { lumen_upload_expiration: receipt, ...unrelated } = metadata;
    assert.deepEqual(unrelated, originalMetadata ?? {});
    assert.equal(receipt.claim_id, claims[index]!.claim_id);
    assert.equal(receipt.reason, "upload_claim_expired");
    assert.match(receipt.operation_id, /^[\da-f-]{36}$/);
    assert.match(receipt.expired_at, /\.\d{6}Z$/);
    assert.equal((await f.pool.query(
      "SELECT updated_at = $2::timestamptz AS matches FROM media_assets WHERE id = $1",
      [claims[index]!.asset_id, receipt.expired_at],
    )).rows[0].matches, true);
  }
  for (const index of [0, 1, 3, 5, 6, 7]) assert.deepEqual(updated[index], original[index]);
  assert.deepEqual(await f.snapshotWork(expired), work);
  await f.checkWorkAndFiles(1);
});

for (const fault of ["lost acknowledgement", "readback failure", "plain failed row"] as const) {
  it(`handles ${fault} using an independent guarded PostgreSQL session`, async t => {
    const f = await fixture(t);
    const claim = await f.asset();
    const next = await f.asset();
    const before = await f.snapshot(next);
    let writePid: number | undefined;
    let readPid: number | undefined;
    let operationId: unknown;
    let writes = 0;
    let commitCommand: string | undefined;
    const operator = f.operator(async (query, sql, values) => {
      if (sql.includes("UPDATE media_assets")) {
        writes++;
        operationId = values?.[3];
        writePid = (await query("SELECT pg_backend_pid() AS pid")).rows[0].pid;
      }
      if (sql === "COMMIT") {
        if (fault === "plain failed row") {
          commitCommand = (await query("ROLLBACK")).command;
          await f.pool.query("UPDATE media_assets SET status = 'failed' WHERE id = $1", [claim.asset_id]);
        } else {
          commitCommand = (await query(sql, values)).command;
        }
        throw new Error("test-only loss of COMMIT acknowledgement");
      }
      if (sql.includes("FOR UPDATE NOWAIT")) {
        readPid = (await query("SELECT pg_backend_pid() AS pid")).rows[0].pid;
        if (fault === "readback failure") throw new Error("test-only readback failure");
      }
      return query(sql, values);
    });
    const results = await operator.expire({ projectId: f.projectId, claims: [claim, next] });
    assert.equal(writePid !== undefined && readPid !== undefined && writePid !== readPid, true);
    assert.equal(commitCommand, fault === "plain failed row" ? "ROLLBACK" : "COMMIT");
    assert.deepEqual(results.map(row => row.outcome), [
      fault === "lost acknowledgement" ? "expired" : "outcome_unknown", "not_attempted",
    ]);
    assert.equal(writes, 1);
    const persisted = await f.snapshot(claim);
    assert.equal(persisted.status, "failed");
    assert.equal(persisted.metadata.lumen_upload_expiration?.operation_id,
      fault === "plain failed row" ? undefined : operationId);
    if (fault !== "lost acknowledgement") assert.equal(results[0]!.operation_id, operationId);
    assert.deepEqual(await f.snapshot(next), before);
    await f.checkWorkAndFiles();
  });
}

it("a second operator skips a locked eligible claim and observes the first operator's terminal state", async t => {
  const f = await fixture(t);
  const claim = await f.asset();
  const selection = { projectId: f.projectId, claims: [claim] };
  const reachedCommit = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  const winner = f.operator(async (query, sql, values) => {
    if (sql === "COMMIT") {
      reachedCommit.resolve();
      await release.promise;
    }
    return query(sql, values);
  }).expire(selection);
  try {
    await Promise.race([reachedCommit.promise, winner.then(() => assert.fail("operator did not reach COMMIT"))]);
    assert.equal((await f.operator().expire(selection))[0]?.outcome, "busy_or_changed");
    assert.equal((await f.snapshot(claim)).status, "uploading");
  } finally {
    release.resolve();
    assert.equal((await winner)[0]?.outcome, "expired");
  }
  assert.equal((await f.operator().expire(selection))[0]?.outcome, "already_terminal");
  await f.checkWorkAndFiles();
});

for (const operation of ["finalization", "failure transition"]) {
  it(`expiration prevents a stale ${operation} waiting on its row lock`, async t => {
    const f = await fixture(t);
    const claim = await f.asset();
    const before = await f.snapshot(claim);
    const application = `expiration-race-${randomUUID()}`;
    const uploadPool = new TestPool({ statement_timeout: 6_000, application_name: application });
    const upload = new MediaService(uploadPool);
    const reachedCommit = Promise.withResolvers<number>();
    const release = Promise.withResolvers<void>();
    let pendingAsset: unknown;
    let operationId: unknown;
    const expiration = f.operator(async (query, sql, values) => {
      if (sql.includes("UPDATE media_assets")) operationId = values?.[3];
      if (sql === "COMMIT") {
        pendingAsset = (await query("SELECT to_jsonb(a) AS asset FROM media_assets a WHERE id=$1",
          [claim.asset_id])).rows[0]!.asset;
        reachedCommit.resolve((await query("SELECT pg_backend_pid() AS pid")).rows[0].pid);
        await release.promise;
      }
      return query(sql, values);
    }).expire({ projectId: f.projectId, claims: [claim] });
    let staleUpload: Promise<unknown> | undefined;
    try {
      const operatorPid = await Promise.race([
        reachedCommit.promise, expiration.then(() => assert.fail("expiration did not reach COMMIT")),
      ]);
      staleUpload = operation === "finalization"
        ? assert.rejects(upload.finalizeUpload(claim.asset_id, 16, {
            id: claim.claim_id, publish: async () => assert.fail("stale upload attempted publication"),
          }), InvalidStateTransitionError)
        : upload.markUploadFailed(claim.asset_id, claim.claim_id).then(result => assert.equal(result, false));
      void staleUpload.catch(() => {});
      for (let attempt = 0; ; attempt++) {
        const waiting = await f.pool.query(
          "SELECT pid FROM pg_stat_activity WHERE application_name = $1 AND $2 = ANY(pg_blocking_pids(pid))",
          [application, operatorPid],
        );
        if (waiting.rowCount === 1) break;
        assert.ok(attempt < 60, "upload operation did not wait on the expiration lock");
        await delay(25);
      }
    } finally {
      release.resolve();
      try {
        const [result] = await Promise.allSettled([expiration, staleUpload]);
        assert.equal(result.status === "fulfilled" && result.value[0]?.outcome, "expired");
        await staleUpload;
      } finally {
        await uploadPool.end();
      }
    }
    const after = await f.snapshot(claim);
    assert.equal(after.status, "failed");
    assert.equal(after.upload_claim_id, claim.claim_id);
    assert.equal(after.upload_claim_deadline_at, before.upload_claim_deadline_at);
    assert.notEqual(after.updated_at, before.updated_at);
    const receipt = after.metadata.lumen_upload_expiration;
    assert.match(String(operationId), /^[\da-f-]{36}$/);
    assert.deepEqual(receipt, {
      operation_id: operationId, claim_id: claim.claim_id,
      reason: "upload_claim_expired", expired_at: receipt.expired_at,
    });
    assert.equal((await f.pool.query(
      "SELECT updated_at = $2::timestamptz AS matches FROM media_assets WHERE id=$1",
      [claim.asset_id, receipt.expired_at],
    )).rows[0].matches, true);
    assert.deepEqual(after, pendingAsset);
    await f.checkWorkAndFiles();
  });
}

it("preserves the failure transition when the upload session holds and commits the row first", async t => {
  const f = await fixture(t);
  const claim = await f.asset({ deadline: futureDeadline });
  const selection = { projectId: f.projectId, claims: [claim] };
  const before = await f.snapshot(claim);
  const writer = await f.pool.connect();
  let committedAsset: unknown;
  try {
    await writer.query("BEGIN");
    const writerPid = (await writer.query("SELECT pg_backend_pid() AS pid")).rows[0].pid;
    // markUploadFailed uses only query. Pin it to this guarded transaction.
    const upload = new MediaService(writer as unknown as TestPool);
    assert.equal(await upload.markUploadFailed(claim.asset_id, claim.claim_id), true);
    committedAsset = (await writer.query("SELECT to_jsonb(a) AS asset FROM media_assets a WHERE id=$1",
      [claim.asset_id])).rows[0].asset;
    let operatorPid: number | undefined;
    let lockedRows: number | null | undefined;
    const operator = f.operator(async (query, sql, values) => {
      if (!sql.includes("FOR UPDATE SKIP LOCKED")) return query(sql, values);
      operatorPid = (await query("SELECT pg_backend_pid() AS pid")).rows[0].pid;
      const result = await query(sql, values);
      lockedRows = result.rowCount;
      return result;
    });
    assert.equal((await operator.expire(selection))[0]?.outcome, "not_expired");
    assert.ok(operatorPid && operatorPid !== writerPid);
    assert.equal(lockedRows, 0, "the operator skipped the row locked by upload failure");
    assert.deepEqual(await f.snapshot(claim), before);
    assert.equal((await writer.query("COMMIT")).command, "COMMIT");
  } finally {
    writer.release(true);
  }
  const after = await f.snapshot(claim);
  assert.equal(after.status, "failed");
  assert.deepEqual(after.metadata, before.metadata);
  assert.equal(after.metadata.lumen_upload_expiration, undefined);
  assert.equal(after.upload_claim_id, claim.claim_id);
  assert.equal(after.upload_claim_deadline_at, before.upload_claim_deadline_at);
  assert.notEqual(after.updated_at, before.updated_at);
  assert.deepEqual(after, committedAsset);
  assert.equal((await f.operator().expire(selection))[0]?.outcome, "already_terminal");
  assert.deepEqual(await f.snapshot(claim), after);
  await f.checkWorkAndFiles();
});

it("expiration preserves ready and failed assets after the upload request wins", async t => {
  const f = await fixture(t);
  const finalizing = await f.asset({ deadline: futureDeadline });
  const failing = await f.asset({ deadline: futureDeadline });
  const media = new MediaService(f.pool);
  const selection = { projectId: f.projectId, claims: [finalizing, failing] };
  const reachedPublish = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  const finalization = media.finalizeUpload(finalizing.asset_id, 16, {
    id: finalizing.claim_id,
    publish: async () => {
      reachedPublish.resolve();
      await release.promise;
    },
  });
  try {
    await Promise.race([reachedPublish.promise, finalization.then(() => assert.fail("no publication call"))]);
    assert.equal((await f.operator().expire(selection))[0]?.outcome, "not_expired");
  } finally {
    release.resolve();
    await finalization;
  }
  assert.equal(await media.markUploadFailed(failing.asset_id, failing.claim_id), true);
  const before = await Promise.all(selection.claims.map(f.snapshot));
  assert.deepEqual((await f.operator().expire(selection)).map(row => row.outcome), ["already_terminal", "already_terminal"]);
  assert.deepEqual(await Promise.all(selection.claims.map(f.snapshot)), before);
  await f.checkWorkAndFiles(2);
});
