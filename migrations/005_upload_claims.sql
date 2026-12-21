-- Up Migration
ALTER TABLE media_assets
  ADD COLUMN upload_claim_id UUID NULL,
  ADD COLUMN upload_claim_deadline_at TIMESTAMPTZ NULL,
  ADD CONSTRAINT chk_media_assets_upload_claim CHECK (
    (upload_claim_id IS NULL AND upload_claim_deadline_at IS NULL)
    OR (upload_claim_id IS NOT NULL AND upload_claim_deadline_at IS NOT NULL
        AND isfinite(upload_claim_deadline_at))
  );

-- Down Migration
DO $$ BEGIN
  RAISE EXCEPTION 'Migration 005 is forward-only: preserve upload ownership with a reviewed forward migration';
END $$;
