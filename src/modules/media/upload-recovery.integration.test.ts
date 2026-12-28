import "../../test/integration-preload.js";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { it } from "node:test";
import { TestPool } from "../../test/db-guard.js";
import { parseExpiredUploadSelection, UploadRecoveryService } from "./upload-recovery.service.js";

it("reports only expired claims in deterministic microsecond pages without changing PostgreSQL rows", async () => {
  const pool = new TestPool();
  const accountId = randomUUID();
  const [projectId, otherProjectId] = [randomUUID(), randomUUID()] as const;
  const [tiedFirst, tiedSecond] = [randomUUID(), randomUUID()].sort();
  const later = randomUUID();
  const deadline = "2000-01-01T12:00:00.123456Z";
  const laterDeadline = "2000-01-01T12:00:00.123457Z";
  const assets = [
    { id: tiedSecond!, project: projectId, status: "uploading", deadline },
    { id: later, project: projectId, status: "uploading", deadline: laterDeadline },
    { id: tiedFirst!, project: projectId, status: "uploading", deadline },
    { id: randomUUID(), project: projectId, status: "uploading", deadline: "2999-01-01T00:00:00.000000Z" },
    { id: randomUUID(), project: projectId, status: "uploading", deadline: null },
    { id: randomUUID(), project: projectId, status: "ready", deadline },
    { id: randomUUID(), project: projectId, status: "failed", deadline },
    { id: randomUUID(), project: otherProjectId, status: "uploading", deadline },
  ].map(asset => ({ ...asset, claimId: asset.deadline === null ? null : randomUUID() }));
  const ids = assets.map(asset => asset.id);
  const snapshot = async () => (await pool.query(
    "SELECT to_jsonb(a) AS row FROM media_assets a WHERE id = ANY($1::uuid[]) ORDER BY id", [ids],
  )).rows;

  try {
    await pool.query("INSERT INTO accounts(id,email) VALUES($1,$2)", [accountId, `${accountId}@test.invalid`]);
    await pool.query("INSERT INTO projects(id,account_id,name) VALUES($1,$3,'Report fixture'),($2,$3,'Other fixture')",
      [projectId, otherProjectId, accountId]);
    for (const asset of assets) {
      await pool.query(
        `INSERT INTO media_assets(id,project_id,status,upload_claim_id,upload_claim_deadline_at,
          original_filename,mime_type,file_size_bytes,storage_key,metadata)
         VALUES($1,$2,$3,$4,$5,'private.mp4','video/mp4',16,'private/path','{"private":"metadata"}')`,
        [asset.id, asset.project, asset.status, asset.claimId, asset.deadline],
      );
    }
    const before = await snapshot();
    const client = await pool.connect();
    try {
      await client.query("BEGIN READ ONLY");
      const report = new UploadRecoveryService(client);
      const first = await report.listExpired(parseExpiredUploadSelection(projectId, "1"));
      assert.ok(first.next_cursor);
      const second = await report.listExpired(parseExpiredUploadSelection(projectId, "1", first.next_cursor));
      assert.ok(second.next_cursor);
      const third = await report.listExpired(parseExpiredUploadSelection(projectId, "1", second.next_cursor));
      assert.equal(third.next_cursor, undefined);
      assert.equal(second.as_of, first.as_of);
      assert.equal(third.as_of, first.as_of);
      assert.deepEqual([...first.claims, ...second.claims, ...third.claims],
        [tiedFirst, tiedSecond, later].map(id => {
          const asset = assets.find(entry => entry.id === id)!;
          return { asset_id: asset.id, claim_id: asset.claimId, deadline_at: asset.deadline };
        }),
      );
    } finally {
      await client.query("ROLLBACK").finally(() => client.release());
    }
    assert.deepEqual(await snapshot(), before);
  } finally {
    try {
      await pool.query("DELETE FROM media_assets WHERE id = ANY($1::uuid[])", [ids]);
      await pool.query("DELETE FROM projects WHERE id = ANY($1::uuid[])", [[projectId, otherProjectId]]);
      await pool.query("DELETE FROM accounts WHERE id = $1", [accountId]);
    } finally {
      await pool.end();
    }
  }
});
