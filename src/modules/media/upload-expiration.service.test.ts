import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { it } from "node:test";
import {
  UploadExpirationService,
  type UploadExpirationResult,
  type UploadExpirationSession,
} from "./upload-expiration.service.js";

const projectId = "01900000-0000-7000-8000-000000000001";
const claimId = "01900000-0000-7000-8000-000000000002";
const claims = ["003", "004", "005"].map(suffix => ({
  asset_id: `01900000-0000-7000-8000-000000000${suffix}`,
  claim_id: claimId,
}));
const selection = { projectId, claims };
const expiredAt = "2026-12-21T16:24:00.123456Z";
const privateError = new Error("SELECT raw_metadata FROM postgresql://secret");

type Reply = { rows?: object[]; command?: string };

function harness(...handlers: Array<(sql: string) => Reply>) {
  const events: string[] = [];
  const queries: { sql: string; values: unknown[] | undefined }[] = [];
  let connections = 0;
  const service = new UploadExpirationService(async () => {
    const id = connections++;
    events.push(`connect ${id}`);
    const handler = handlers[id];
    if (!handler) throw privateError;
    return {
      db: {
        query: (async (sql: string, values?: unknown[]) => {
          queries.push({ sql, values });
          return { rows: [], ...handler(sql) };
        }) as UploadExpirationSession["db"]["query"],
      },
      verifyTarget: async () => { events.push(`verify ${id}`); },
      close: async () => { events.push(`close ${id}`); },
    };
  });
  return { service, events, queries };
}

function eligible(sql: string): Reply {
  if (sql.includes("SKIP LOCKED")) return { rows: [{ id: claims[0]!.asset_id }] };
  if (sql.includes("AS outcome")) return { rows: [{ outcome: "eligible" }] };
  if (sql.includes("UPDATE media_assets")) return { rows: [{ expired_at: expiredAt }] };
  if (sql === "COMMIT") return { command: "COMMIT" };
  return {};
}

function outcomes(results: UploadExpirationResult[]) {
  return results.map(result => result.outcome);
}

it("performs only project-scoped eligibility reads during preview", async () => {
  const f = harness(() => ({ rows: [{ outcome: "eligible" }] }));
  assert.deepEqual(await f.service.preview(selection), claims.map(claim => ({
    ...claim, outcome: "eligible",
  })));
  assert.deepEqual(f.events, ["connect 0", "verify 0", "close 0"]);
  assert.equal(f.queries.length, claims.length);
  f.queries.forEach(({ sql, values }, index) => {
    assert.match(sql.trim(), /^SELECT CASE/);
    assert.match(sql, /clock_timestamp\(\)/);
    assert.doesNotMatch(sql, /\b(UPDATE|INSERT|DELETE|FOR SHARE|COMMIT)\b/i);
    assert.deepEqual(values, [projectId, claims[index]!.asset_id, claimId]);
  });
});

it("classifies ineligible and locked rows in selection order after a bounded nonlocking follow-up", async () => {
  const reject = (outcome: string, locked = true) => (sql: string) => {
    if (sql.includes("SKIP LOCKED")) return { rows: locked ? [{ id: "asset" }] : [] };
    if (sql.includes("AS outcome")) return { rows: outcome === "not_found" ? [] : [{ outcome }] };
    return {};
  };
  const expected = ["not_found", "unclaimed", "stale_claim", "not_expired", "already_terminal", "busy_or_changed"];
  const f = harness(
    reject("not_found", false), reject("unclaimed"), reject("stale_claim"),
    reject("not_expired"), reject("already_terminal", false), reject("eligible", false),
  );
  const selected = expected.map(() => ({ ...claims[0]!, asset_id: randomUUID() }));
  const results = await f.service.expire({ projectId, claims: selected });
  assert.deepEqual(outcomes(results), expected);
  assert.deepEqual(results.map(row => row.asset_id), selected.map(row => row.asset_id));
  assert.equal(f.queries.filter(({ sql }) => sql === "ROLLBACK").length, expected.length);
  assert.ok(!f.queries.some(({ sql }) => /UPDATE media_assets|^COMMIT$/.test(sql)));
});

it("previews a metadata blocker and rechecks metadata after locking without halting the batch", async () => {
  let previews = 0;
  const f = harness(
    () => ({ rows: [{ outcome: previews++ === 1 ? "metadata_unusable" : "eligible" }] }),
    (sql) => sql.includes("AS outcome") ? { rows: [{ outcome: "metadata_unusable" }] } : eligible(sql),
    (sql) => sql.includes("AS outcome") ? { rows: [{ outcome: "metadata_unusable" }] } : eligible(sql),
    eligible,
  );
  assert.deepEqual(outcomes(await f.service.preview(selection)), ["eligible", "metadata_unusable", "eligible"]);
  const results = await f.service.expire(selection);
  assert.deepEqual(outcomes(results), ["metadata_unusable", "metadata_unusable", "expired"]);
  assert.deepEqual(results.map(({ asset_id }) => asset_id), claims.map(({ asset_id }) => asset_id));
  const queries = f.queries.map(({ sql }) => sql);
  const metadataGuard = "(metadata IS NULL OR jsonb_typeof(metadata) = 'object')";
  assert.ok(queries.filter(sql => sql.includes("AS outcome")).every(
    sql => sql.includes(`WHEN NOT ${metadataGuard} THEN 'metadata_unusable'`),
  ));
  const writes = f.queries.filter(({ sql }) => sql.includes("UPDATE media_assets"));
  assert.equal(writes.length, 1);
  assert.equal(writes[0]!.values?.[1], claims[2]!.asset_id);
  assert.ok(writes[0]!.sql.includes(`AND ${metadataGuard}`));
  assert.equal(queries.filter(sql => sql === "ROLLBACK").length, 2);
  assert.equal(queries.filter(sql => sql === "COMMIT").length, 1);
  assert.ok(queries.every(sql => !sql.includes("NOWAIT")));
});

it("changes status and one JSONB key atomically and rechecks eligibility after locking", async () => {
  const f = harness(eligible);
  assert.deepEqual(outcomes(await f.service.expire({ projectId, claims: claims.slice(0, 1) })), ["expired"]);
  const sql = f.queries.map(query => query.sql);
  assert.ok(sql.findIndex(query => query.includes("SKIP LOCKED")) < sql.findIndex(query => query.includes("AS outcome")));
  const update = f.queries.find(query => query.sql.includes("UPDATE media_assets"))!;
  assert.match(update.sql, /SET status = 'failed', updated_at = cutoff.expiration_time/);
  assert.match(update.sql, /jsonb_set\(\s*COALESCE\(asset.metadata, '\{\}'::jsonb\), '\{lumen_upload_expiration\}'/);
  assert.match(update.sql, /asset.project_id = \$1 AND asset.id = \$2 AND asset.status = 'uploading'/);
  assert.match(update.sql, /asset.upload_claim_id = \$3::uuid/);
  assert.match(update.sql, /asset.upload_claim_deadline_at <= cutoff.expiration_time/);
  assert.match(update.sql, /'reason', 'upload_claim_expired'/);
  assert.doesNotMatch(update.sql, /SET[\s\S]*upload_claim_(?:id|deadline_at)\s*=[\s\S]*FROM cutoff/);
  assert.deepEqual(update.values!.slice(0, 3), [projectId, claims[0]!.asset_id, claimId]);
  assert.match(String(update.values![3]), /^[\da-f-]{36}$/);
  assert.equal(sql.at(-1), "COMMIT");
});

it("retains committed results and skips remaining selections after a pre-COMMIT error", async () => {
  const f = harness(eligible, sql => {
    if (sql.includes("UPDATE media_assets")) throw privateError;
    return eligible(sql);
  });
  const results = await f.service.expire(selection);
  assert.deepEqual(outcomes(results), ["expired", "not_committed", "not_attempted"]);
  assert.deepEqual(f.events, ["connect 0", "verify 0", "close 0", "connect 1", "verify 1", "close 1"]);
  assert.equal(f.queries.filter(({ sql }) => sql === "COMMIT").length, 1);
  assert.doesNotMatch(JSON.stringify(results), /secret|raw_metadata/);
});

it("classifies an explicit PostgreSQL ROLLBACK acknowledgement as not committed", async () => {
  const f = harness(sql => sql === "COMMIT" ? { command: "ROLLBACK" } : eligible(sql));
  assert.deepEqual(outcomes(await f.service.expire(selection)), ["not_committed", "not_attempted", "not_attempted"]);
  assert.deepEqual(f.events, ["connect 0", "verify 0", "close 0"]);
});

for (const scenario of ["match", "different receipt", "read failure", "reconnect failure"]) {
  it(`uses an independent verified locking read after lost COMMIT acknowledgement: ${scenario}`, async () => {
    const failedCommit = (sql: string) => {
      if (sql === "COMMIT") throw privateError;
      return eligible(sql);
    };
    const f = scenario === "reconnect failure" ? harness(failedCommit) : harness(failedCommit, sql => {
      if (!sql.includes("FOR UPDATE NOWAIT")) return {};
      if (scenario === "read failure") throw privateError;
      return { rows: [{ matches: scenario === "match", status: "failed" }] };
    });
    const results = await f.service.expire(selection);
    assert.deepEqual(outcomes(results), [scenario === "match" ? "expired" : "outcome_unknown", "not_attempted", "not_attempted"]);
    assert.deepEqual(f.events.slice(0, 4), ["connect 0", "verify 0", "close 0", "connect 1"]);
    assert.equal(f.queries.filter(({ sql }) => sql.includes("UPDATE media_assets")).length, 1);
    const update = f.queries.find(({ sql }) => sql.includes("UPDATE media_assets"))!;
    if (scenario !== "reconnect failure") {
      assert.deepEqual(f.events.slice(4), ["verify 1", "close 1"]);
      const readback = f.queries.find(({ sql }) => sql.includes("FOR UPDATE NOWAIT"))!;
      assert.match(readback.sql, /metadata->'lumen_upload_expiration' = jsonb_build_object/);
      assert.deepEqual(readback.values, [...update.values!, expiredAt]);
    }
    assert.equal(results[0]!.operation_id, scenario === "match" ? undefined : update.values![3]);
  });
}
