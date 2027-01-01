import { it } from "node:test";
import assert from "node:assert/strict";
import { mkdtemp, readFile, writeFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { readTestMigrationPlan } from "./migration-plan.js";

it("returns only the reviewed 001 through 011 up sections", async () => {
  const plan = await readTestMigrationPlan();
  assert.deepEqual(
    plan.map((entry) => entry.name),
    [
      "001_initial_schema.sql",
      "002_add_transcoding_config.sql",
      "003_webhook_contract.sql",
      "004_webhook_encryption_key_metadata.sql",
      "005_upload_claims.sql",
      "006_optional_account_email.sql",
      "007_upload_expected_checksum.sql",
      "008_storage_destinations.sql",
      "009_process_and_export.sql",
      "010_processing_capacity.sql",
      "011_pipeline_reliability.sql",
    ],
  );
  assert.match(
    plan[2]!.up,
    /ADD COLUMN available_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP/,
  );
  assert.doesNotMatch(plan[2]!.up, /Migration 003 is forward-only/);
  assert.match(
    await readFile("migrations/003_webhook_contract.sql", "utf8"),
    /-- Down Migration\s+DO \$\$ BEGIN\s+RAISE EXCEPTION 'Migration 003 is forward-only/,
  );
});

it("fails closed for missing, extra, or unsafe migration files", async () => {
  const directory = await mkdtemp(join(tmpdir(), "lumen-migration-plan-"));
  try {
    const names = [
      "001_initial_schema.sql",
      "002_add_transcoding_config.sql",
      "003_webhook_contract.sql",
      "004_webhook_encryption_key_metadata.sql",
      "005_upload_claims.sql",
      "006_optional_account_email.sql",
      "007_upload_expected_checksum.sql",
      "008_storage_destinations.sql",
      "009_process_and_export.sql",
      "010_processing_capacity.sql",
      "011_pipeline_reliability.sql",
    ];
    for (const name of names)
      await writeFile(
        join(directory, name),
        "-- Up Migration\nSELECT 1;\n-- Down Migration\nSELECT 1;\n",
      );
    assert.equal((await readTestMigrationPlan(directory)).length, 11);
    await writeFile(
      join(directory, "012_unreviewed.sql"),
      "-- Up Migration\nSELECT 1;\n-- Down Migration\n",
    );
    await assert.rejects(readTestMigrationPlan(directory), /requires review/);
    await rm(join(directory, "012_unreviewed.sql"));
    await rm(join(directory, names[2]!));
    await assert.rejects(readTestMigrationPlan(directory), /requires review/);
    for (const unsafe of [
      "DELETE FROM accounts;",
      "TRUNCATE accounts;",
      "DROP TABLE accounts;",
    ]) {
      await writeFile(
        join(directory, names[2]!),
        `-- Up Migration\n${unsafe}\n-- Down Migration\n`,
      );
      await assert.rejects(readTestMigrationPlan(directory), /Unsafe/);
    }
    await writeFile(join(directory, names[2]!), "-- Up Migration\nSELECT 1;");
    await assert.rejects(
      readTestMigrationPlan(directory),
      /missing up section/,
    );
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

it("005 adds a nullable, paired finite upload claim without rewriting historical rows", async () => {
  const up = (await readTestMigrationPlan())[4]!.up;
  assert.match(up, /ADD COLUMN upload_claim_id UUID NULL/);
  assert.match(up, /ADD COLUMN upload_claim_deadline_at TIMESTAMPTZ NULL/);
  assert.match(up, /upload_claim_id IS NULL AND upload_claim_deadline_at IS NULL/);
  assert.match(up, /upload_claim_id IS NOT NULL AND upload_claim_deadline_at IS NOT NULL\s+AND isfinite/);
  assert.doesNotMatch(up, /^\s*(UPDATE|INSERT|DELETE|DROP|TRUNCATE)\b/im);
  assert.match(await readFile("migrations/005_upload_claims.sql", "utf8"), /Migration 005 is forward-only/);
});

it("004 preserves historical ciphertext and guards new managed metadata without weakening 003", async () => {
  const up = (await readTestMigrationPlan())[3]!.up;
  assert.match(up, /ADD COLUMN encryption_key_id VARCHAR\(64\) NULL/);
  assert.match(up, /ADD COLUMN previous_encryption_key_id VARCHAR\(64\) NULL/);
  assert.doesNotMatch(up, /^\s*(UPDATE|INSERT|DELETE|DROP|TRUNCATE)\b/im);
  assert.match(up, /NEW.config_version = 1 AND NEW.encryption_key_id IS NULL/);
  assert.match(
    up,
    /previous_signing_key_id IS NOT NULL AND previous_encryption_key_id IS NOT NULL/,
  );
  assert.match(up, /NEW.url IS DISTINCT FROM OLD.url/);
  assert.match(up, /BEFORE INSERT OR UPDATE/);
  assert.doesNotMatch(up, /Migration 004 is forward-only/);
});

it("007 adds a nullable write-once expected upload checksum bound to an active claim", async () => {
  const up = (await readTestMigrationPlan())[6]!.up;
  assert.match(up, /ADD COLUMN upload_expected_sha256 VARCHAR\(64\) NULL/);
  assert.match(up, /upload_claim_id IS NOT NULL/);
  assert.match(up, /\^\[0-9a-f\]\{64\}\$/);
  assert.match(up, /BEFORE UPDATE ON media_assets/);
  assert.match(up, /NEW\.upload_expected_sha256 IS DISTINCT FROM OLD\.upload_expected_sha256/);
  assert.match(up, /NEW\.storage_key IS DISTINCT FROM OLD\.storage_key/);
  assert.match(up, /NEW\.file_size_bytes IS DISTINCT FROM OLD\.file_size_bytes/);
  assert.doesNotMatch(up, /^\s*(UPDATE|INSERT|DELETE|DROP|TRUNCATE)\b/im);
  assert.match(
    await readFile("migrations/007_upload_expected_checksum.sql", "utf8"),
    /Migration 007 is forward-only/,
  );
});

it("008 adds nullable immutable storage destination metadata without guessing legacy rows", async () => {
  const up = (await readTestMigrationPlan())[7]!.up;
  assert.match(up, /ADD COLUMN default_storage_destination_id VARCHAR\(64\) NULL/);
  assert.match(up, /ADD COLUMN storage_destination_id VARCHAR\(64\) NULL/);
  assert.match(up, /chk_projects_default_storage_destination/);
  assert.match(up, /chk_media_assets_storage_destination/);
  assert.match(up, /chk_media_outputs_storage_destination/);
  assert.match(up, /trg_media_assets_storage_destination/);
  assert.match(up, /trg_media_outputs_storage_destination/);
  assert.match(up, /NEW\.storage_destination_id IS DISTINCT FROM OLD\.storage_destination_id/);
  assert.doesNotMatch(up, /^\s*(UPDATE|INSERT|DELETE|DROP|TRUNCATE)\b/im);
  assert.match(
    await readFile("migrations/008_storage_destinations.sql", "utf8"),
    /Migration 008 is forward-only/,
  );
});

it("009 adds hosted-default project mode and immutable export lifecycle without touching historical rows", async () => {
  const up = (await readTestMigrationPlan())[8]!.up;
  assert.match(up, /ADD COLUMN processing_mode VARCHAR\(20\) NOT NULL DEFAULT 'hosted'/);
  assert.match(up, /ADD COLUMN processing_mode VARCHAR\(20\) NULL/);
  assert.match(up, /export_expires_at = export_settled_at \+ INTERVAL '24 hours'/);
  assert.match(up, /chk_media_assets_export_state/);
  assert.match(up, /trg_media_assets_pin_processing_mode/);
  assert.match(up, /trg_media_assets_export_guard/);
  assert.match(up, /trg_media_outputs_export_guard/);
  assert.match(up, /ADD COLUMN export_confirmed_at TIMESTAMPTZ NULL/);
  assert.match(up, /ADD COLUMN export_deleted_at TIMESTAMPTZ NULL/);
  assert.doesNotMatch(up, /^\s*(UPDATE|INSERT|DELETE|DROP|TRUNCATE)\b/im);
  assert.match(
    await readFile("migrations/009_process_and_export.sql", "utf8"),
    /Migration 009 is forward-only/,
  );
});

it("010 creates forward-only durable processing capacity reservations and backfills active assets", async () => {
  const up = (await readTestMigrationPlan())[9]!.up;
  assert.match(up, /CREATE TABLE processing_capacity_reservations/);
  assert.match(up, /media_asset_id UUID PRIMARY KEY/);
  assert.match(up, /owner_claim_id UUID NULL/);
  assert.match(up, /acquired_at TIMESTAMPTZ NOT NULL/);
  assert.match(up, /released_at TIMESTAMPTZ NULL/);
  assert.match(up, /fk_processing_capacity_project_asset/);
  assert.match(up, /chk_processing_capacity_timestamps/);
  assert.match(up, /chk_processing_capacity_release_state/);
  assert.match(up, /trg_processing_capacity_reservations_guard/);
  assert.match(up, /INSERT INTO processing_capacity_reservations/);
  assert.match(up, /a\.status = 'uploading'\s+AND a\.upload_claim_id IS NOT NULL/);
  assert.match(up, /ON CONFLICT \(media_asset_id\) DO NOTHING/);
  assert.doesNotMatch(up, /^\s*(DELETE|DROP|TRUNCATE|UPDATE)\b/im);
  assert.match(
    await readFile("migrations/010_processing_capacity.sql", "utf8"),
    /Migration 010 is forward-only/,
  );
});

it("011 creates forward-only durable pipeline component heartbeats and diagnostic indexes", async () => {
  const up = (await readTestMigrationPlan())[10]!.up;
  assert.match(up, /CREATE TABLE pipeline_component_heartbeats/);
  assert.match(up, /PRIMARY KEY \(component, instance_id\)/);
  assert.match(up, /chk_pipeline_heartbeat_component/);
  assert.match(up, /chk_pipeline_heartbeat_instance_id/);
  assert.match(up, /chk_pipeline_heartbeat_status/);
  assert.match(up, /chk_pipeline_heartbeat_timestamps/);
  assert.match(up, /idx_pipeline_heartbeats_component_status/);
  assert.match(up, /idx_pipeline_heartbeats_prune/);
  assert.match(up, /idx_outbox_events_published_at/);
  assert.match(up, /idx_processing_jobs_completed_at/);
  assert.doesNotMatch(up, /^\s*(UPDATE|INSERT|DELETE|DROP|TRUNCATE)\b/im);
  assert.match(
    await readFile("migrations/011_pipeline_reliability.sql", "utf8"),
    /Migration 011 is forward-only/,
  );
});
