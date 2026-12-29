-- Up Migration

ALTER TABLE projects
  ADD COLUMN default_storage_destination_id VARCHAR(64) NULL,
  ADD CONSTRAINT chk_projects_default_storage_destination CHECK (
    default_storage_destination_id IS NULL
    OR default_storage_destination_id ~ '^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$'
  );

ALTER TABLE media_assets
  ADD COLUMN storage_destination_id VARCHAR(64) NULL,
  ADD CONSTRAINT chk_media_assets_storage_destination CHECK (
    storage_destination_id IS NULL
    OR storage_destination_id ~ '^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$'
  );

CREATE FUNCTION media_assets_storage_destination_guard() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
  IF OLD.storage_destination_id IS NOT NULL THEN
    IF NEW.storage_destination_id IS DISTINCT FROM OLD.storage_destination_id THEN
      RAISE EXCEPTION 'Media asset storage destination is immutable once set'
        USING ERRCODE = '23514';
    END IF;
  ELSIF NEW.storage_destination_id IS NOT NULL THEN
    IF OLD.status = 'uploading' AND OLD.upload_claim_id IS NOT NULL THEN
      RAISE EXCEPTION 'Media asset storage destination cannot be set while an upload claim is active'
        USING ERRCODE = '23514';
    END IF;
  END IF;
  RETURN NEW;
END;
$$;

CREATE TRIGGER trg_media_assets_storage_destination
  BEFORE UPDATE ON media_assets
  FOR EACH ROW EXECUTE FUNCTION media_assets_storage_destination_guard();

ALTER TABLE media_outputs
  ADD COLUMN storage_destination_id VARCHAR(64) NULL,
  ADD CONSTRAINT chk_media_outputs_storage_destination CHECK (
    storage_destination_id IS NULL
    OR storage_destination_id ~ '^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$'
  );

CREATE FUNCTION media_outputs_storage_destination_guard() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
  IF OLD.storage_destination_id IS NOT NULL
    AND NEW.storage_destination_id IS DISTINCT FROM OLD.storage_destination_id
  THEN
    RAISE EXCEPTION 'Media output storage destination is immutable once set'
      USING ERRCODE = '23514';
  END IF;
  RETURN NEW;
END;
$$;

CREATE TRIGGER trg_media_outputs_storage_destination
  BEFORE UPDATE ON media_outputs
  FOR EACH ROW EXECUTE FUNCTION media_outputs_storage_destination_guard();

COMMENT ON COLUMN projects.default_storage_destination_id IS 'Optional configured storage destination identifier override for new assets in this project. NULL uses deployment default. No credentials are stored in PostgreSQL.';
COMMENT ON COLUMN media_assets.storage_destination_id IS 'Immutable configured storage destination identifier where the original asset is stored. NULL preserves preexisting legacy rows without guessing from relative keys.';
COMMENT ON COLUMN media_outputs.storage_destination_id IS 'Immutable configured storage destination identifier where this output artifact is stored. NULL preserves preexisting legacy rows without guessing from relative keys.';

-- Down Migration
DO $$ BEGIN
  RAISE EXCEPTION 'Migration 008 is forward-only: preserve storage destination provenance with a reviewed forward migration';
END $$;
