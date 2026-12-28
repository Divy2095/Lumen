-- Up Migration
ALTER TABLE media_assets
  ADD COLUMN upload_expected_sha256 VARCHAR(64) NULL,
  ADD CONSTRAINT chk_media_assets_upload_expected_sha256 CHECK (
    upload_expected_sha256 IS NULL
    OR (
      upload_claim_id IS NOT NULL
      AND upload_expected_sha256 ~ '^[0-9a-f]{64}$'
    )
  );

CREATE FUNCTION media_assets_upload_expected_sha256_guard() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
  IF OLD.upload_expected_sha256 IS NOT NULL THEN
    IF NEW.upload_expected_sha256 IS DISTINCT FROM OLD.upload_expected_sha256
      OR NEW.id IS DISTINCT FROM OLD.id
      OR NEW.project_id IS DISTINCT FROM OLD.project_id
      OR NEW.upload_claim_id IS DISTINCT FROM OLD.upload_claim_id
      OR NEW.upload_claim_deadline_at IS DISTINCT FROM OLD.upload_claim_deadline_at
      OR NEW.storage_key IS DISTINCT FROM OLD.storage_key
      OR NEW.file_size_bytes IS DISTINCT FROM OLD.file_size_bytes
    THEN
      RAISE EXCEPTION 'Expected upload checksum and bound claim identity are immutable once recorded'
        USING ERRCODE = '23514';
    END IF;
  ELSIF NEW.upload_expected_sha256 IS NOT NULL THEN
    IF OLD.status <> 'uploading' OR NEW.status <> 'uploading'
      OR OLD.upload_claim_id IS NULL
      OR OLD.upload_claim_deadline_at <= clock_timestamp()
    THEN
      RAISE EXCEPTION 'Expected upload checksum can only be recorded while upload is active'
        USING ERRCODE = '23514';
    END IF;
    IF NEW.id IS DISTINCT FROM OLD.id
      OR NEW.project_id IS DISTINCT FROM OLD.project_id
      OR NEW.upload_claim_id IS DISTINCT FROM OLD.upload_claim_id
      OR NEW.upload_claim_deadline_at IS DISTINCT FROM OLD.upload_claim_deadline_at
      OR NEW.storage_key IS DISTINCT FROM OLD.storage_key
      OR NEW.file_size_bytes IS DISTINCT FROM OLD.file_size_bytes
    THEN
      RAISE EXCEPTION 'Expected upload checksum must match the existing upload claim identity'
        USING ERRCODE = '23514';
    END IF;
  END IF;
  RETURN NEW;
END;
$$;

CREATE TRIGGER trg_media_assets_upload_expected_sha256
  BEFORE UPDATE ON media_assets
  FOR EACH ROW EXECUTE FUNCTION media_assets_upload_expected_sha256_guard();

COMMENT ON COLUMN media_assets.upload_expected_sha256 IS 'Write-once lowercase hex SHA-256 intent bound to the exact upload claim, deadline, storage key, project, and expected size before publication. NULL preserves legacy, already-ready, and pre-intent rows.';

-- Down Migration
DO $$ BEGIN
  RAISE EXCEPTION 'Migration 007 is forward-only: preserve expected upload checksum intent with a reviewed forward migration';
END $$;
