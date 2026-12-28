import assert from "node:assert/strict";
import { it } from "node:test";
import type { Client } from "pg";
import { parseExpiredUploadSelection, UploadRecoveryService } from "./upload-recovery.service.js";

const projectId = "01900000-0000-7000-8000-000000000001";
const assetId = "01900000-0000-7000-8000-000000000002";
const claimId = "01900000-0000-7000-8000-000000000003";
const asOf = "2026-12-21T00:00:01.000002Z";
const deadline = "2026-12-21T00:00:00.123456Z";
const encode = (value: unknown) => Buffer.from(JSON.stringify(value)).toString("base64url");

it("rejects malformed, invalid, reversed and cross-project upload cursors", () => {
  const fields = [1, projectId, asOf, deadline, assetId];
  for (const value of [
    "!", "a".repeat(257), encode(fields) + "=", encode({ fields }),
    encode([2, ...fields.slice(1)]), encode([1, claimId, asOf, deadline, assetId]),
    encode([1, projectId, asOf, deadline, "invalid-uuid"]),
    encode([1, projectId, asOf, "2026-02-30T00:00:00.123456Z", assetId]),
    encode([1, projectId, asOf, "2026-12-21T00:00:00.123Z", assetId]),
    encode([1, projectId, deadline, asOf, assetId]),
  ]) {
    assert.throws(() => parseExpiredUploadSelection(projectId, undefined, value), {
      code: "INVALID_UPLOAD_REPORT_CURSOR",
    });
  }
});

it("uses one read-only page query and preserves precise cutoff and keyset across pages", async () => {
  const calls: unknown[][] = [];
  const claim = { asset_id: assetId, claim_id: claimId, deadline_at: deadline };
  const service = new UploadRecoveryService({
    query: async (sql: string, values: unknown[]) => {
      calls.push(values);
      assert.match(sql, /^WITH cutoff AS MATERIALIZED/);
      assert.equal(sql.match(/clock_timestamp\(\)/g)?.length, 1);
      assert.doesNotMatch(sql, /\b(?:UPDATE|INSERT|DELETE|TRUNCATE|LOCK)\b/i);
      assert.match(sql, /project_id = \$1 AND status = 'uploading'/);
      assert.match(sql, /upload_claim_id IS NOT NULL AND upload_claim_deadline_at IS NOT NULL/);
      assert.match(sql, /upload_claim_deadline_at <= cutoff.as_of/);
      assert.match(sql, /\(upload_claim_deadline_at, id\) > \(\$3::timestamptz, \$4::uuid\)/);
      const row = { ...claim, as_of: asOf, storage_key: "private/path", upload_token_hash: "private-hash",
        original_filename: "private.mp4", metadata: { token: "private" } };
      return { rows: calls.length === 1 ? [row, row] : [
        { as_of: asOf, asset_id: null, claim_id: null, deadline_at: null },
      ] };
    },
  } as unknown as Pick<Client, "query">);
  const page = await service.listExpired(parseExpiredUploadSelection(projectId, "1"));
  assert.deepEqual(page.claims, [claim]);
  assert.equal(page.as_of, asOf);
  assert.ok(page.next_cursor);
  const next = await service.listExpired(parseExpiredUploadSelection(projectId, "1", page.next_cursor));
  assert.deepEqual(next, { as_of: asOf, claims: [] });
  assert.deepEqual(calls, [[projectId, null, null, null, 2], [projectId, asOf, deadline, assetId, 2]]);
});
