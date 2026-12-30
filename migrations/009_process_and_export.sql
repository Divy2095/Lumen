-- Up Migration

ALTER TABLE projects
  ADD COLUMN processing_mode VARCHAR(20) NOT NULL DEFAULT 'hosted',
  ADD CONSTRAINT chk_projects_processing_mode CHECK (
    processing_mode IN ('hosted', 'export')
  );

ALTER TABLE media_assets
  ADD COLUMN processing_mode VARCHAR(20) NULL,
  ADD COLUMN export_settled_at TIMESTAMPTZ NULL,
  ADD COLUMN export_expires_at TIMESTAMPTZ NULL,
  ADD COLUMN export_expired_at TIMESTAMPTZ NULL,
  ADD COLUMN export_original_deleted_at TIMESTAMPTZ NULL,
  ADD COLUMN export_outputs_deleted_at TIMESTAMPTZ NULL,
  ADD COLUMN export_cleanup_attempts INTEGER NOT NULL DEFAULT 0,
  ADD COLUMN export_cleanup_next_attempt_at TIMESTAMPTZ NULL,
  ADD COLUMN export_cleanup_last_error TEXT NULL,
  ADD CONSTRAINT chk_media_assets_processing_mode CHECK (
    processing_mode IS NULL
    OR processing_mode IN ('hosted', 'export')
  ),
  ADD CONSTRAINT chk_media_assets_export_state CHECK (
    (
      processing_mode IS DISTINCT FROM 'export'
      AND export_settled_at IS NULL
      AND export_expires_at IS NULL
      AND export_expired_at IS NULL
      AND export_original_deleted_at IS NULL
      AND export_outputs_deleted_at IS NULL
      AND export_cleanup_attempts = 0
      AND export_cleanup_next_attempt_at IS NULL
      AND export_cleanup_last_error IS NULL
    )
    OR
    (
      processing_mode = 'export'
      AND export_cleanup_attempts >= 0
      AND (
        (export_settled_at IS NULL AND export_expires_at IS NULL)
        OR (
          export_settled_at IS NOT NULL
          AND export_expires_at IS NOT NULL
          AND isfinite(export_settled_at)
          AND isfinite(export_expires_at)
          AND export_expires_at = export_settled_at + INTERVAL '24 hours'
        )
      )
      AND (export_expired_at IS NULL OR (export_settled_at IS NOT NULL AND isfinite(export_expired_at)))
      AND (export_original_deleted_at IS NULL OR (export_settled_at IS NOT NULL AND isfinite(export_original_deleted_at)))
      AND (export_outputs_deleted_at IS NULL OR (export_expires_at IS NOT NULL AND isfinite(export_outputs_deleted_at)))
      AND (export_cleanup_next_attempt_at IS NULL OR isfinite(export_cleanup_next_attempt_at))
    )
  );

CREATE FUNCTION media_assets_pin_processing_mode() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
  IF NEW.processing_mode IS NULL THEN
    SELECT processing_mode INTO NEW.processing_mode
    FROM projects
    WHERE id = NEW.project_id;
  END IF;
  RETURN NEW;
END;
$$;

CREATE TRIGGER trg_media_assets_pin_processing_mode
  BEFORE INSERT ON media_assets
  FOR EACH ROW EXECUTE FUNCTION media_assets_pin_processing_mode();

CREATE FUNCTION media_assets_export_guard() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
  IF OLD.processing_mode IS DISTINCT FROM NEW.processing_mode THEN
    RAISE EXCEPTION 'Media asset processing mode is immutable'
      USING ERRCODE = '23514';
  END IF;
  IF OLD.export_settled_at IS NOT NULL
    AND (
      NEW.export_settled_at IS DISTINCT FROM OLD.export_settled_at
      OR NEW.export_expires_at IS DISTINCT FROM OLD.export_expires_at
    )
  THEN
    RAISE EXCEPTION 'Export retention deadline is immutable once settled'
      USING ERRCODE = '23514';
  END IF;
  IF OLD.export_expired_at IS NOT NULL
    AND NEW.export_expired_at IS DISTINCT FROM OLD.export_expired_at
  THEN
    RAISE EXCEPTION 'Export expiration timestamp is immutable once recorded'
      USING ERRCODE = '23514';
  END IF;
  IF OLD.export_original_deleted_at IS NOT NULL
    AND NEW.export_original_deleted_at IS DISTINCT FROM OLD.export_original_deleted_at
  THEN
    RAISE EXCEPTION 'Export original deletion timestamp is immutable once recorded'
      USING ERRCODE = '23514';
  END IF;
  IF OLD.export_outputs_deleted_at IS NOT NULL
    AND NEW.export_outputs_deleted_at IS DISTINCT FROM OLD.export_outputs_deleted_at
  THEN
    RAISE EXCEPTION 'Export outputs deletion timestamp is immutable once recorded'
      USING ERRCODE = '23514';
  END IF;
  RETURN NEW;
END;
$$;

CREATE TRIGGER trg_media_assets_export_guard
  BEFORE UPDATE ON media_assets
  FOR EACH ROW EXECUTE FUNCTION media_assets_export_guard();

CREATE INDEX idx_media_assets_export_reconcile
  ON media_assets (created_at, id)
  WHERE processing_mode = 'export' AND status = 'ready' AND export_settled_at IS NULL;

CREATE INDEX idx_media_assets_export_original_cleanup
  ON media_assets (export_settled_at, id)
  WHERE processing_mode = 'export' AND status = 'ready'
    AND export_settled_at IS NOT NULL AND export_original_deleted_at IS NULL;

CREATE INDEX idx_media_assets_export_outputs_cleanup
  ON media_assets (export_expires_at, id)
  WHERE processing_mode = 'export' AND status = 'ready'
    AND export_expires_at IS NOT NULL AND export_outputs_deleted_at IS NULL;

ALTER TABLE media_outputs
  ADD COLUMN export_confirmed_at TIMESTAMPTZ NULL,
  ADD COLUMN export_deleted_at TIMESTAMPTZ NULL,
  ADD CONSTRAINT chk_media_outputs_export_timestamps CHECK (
    (export_confirmed_at IS NULL OR isfinite(export_confirmed_at))
    AND (export_deleted_at IS NULL OR isfinite(export_deleted_at))
  );

CREATE FUNCTION media_outputs_export_guard() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE
  parent_mode VARCHAR(20);
BEGIN
  IF TG_OP = 'UPDATE' THEN
    IF OLD.export_confirmed_at IS NOT NULL
      AND NEW.export_confirmed_at IS DISTINCT FROM OLD.export_confirmed_at
    THEN
      RAISE EXCEPTION 'Export confirmation timestamp is immutable once set'
        USING ERRCODE = '23514';
    END IF;
    IF OLD.export_deleted_at IS NOT NULL
      AND NEW.export_deleted_at IS DISTINCT FROM OLD.export_deleted_at
    THEN
      RAISE EXCEPTION 'Export output deletion timestamp is immutable once set'
        USING ERRCODE = '23514';
    END IF;
  END IF;

  IF NEW.export_confirmed_at IS NOT NULL OR NEW.export_deleted_at IS NOT NULL THEN
    SELECT processing_mode INTO parent_mode
    FROM media_assets
    WHERE id = NEW.media_asset_id;
    IF parent_mode IS DISTINCT FROM 'export' THEN
      RAISE EXCEPTION 'Export confirmation and cleanup metadata require an export-mode media asset'
        USING ERRCODE = '23514';
    END IF;
  END IF;

  RETURN NEW;
END;
$$;

CREATE TRIGGER trg_media_outputs_export_guard
  BEFORE INSERT OR UPDATE ON media_outputs
  FOR EACH ROW EXECUTE FUNCTION media_outputs_export_guard();

CREATE INDEX idx_media_outputs_export_undeleted
  ON media_outputs (media_asset_id, created_at, id)
  WHERE export_deleted_at IS NULL;

COMMENT ON COLUMN projects.processing_mode IS 'Default delivery mode pinned by newly registered assets: hosted (default) or export (Process and Export).';
COMMENT ON COLUMN media_assets.processing_mode IS 'Immutable processing mode pinned at registration (hosted or export). NULL preserves legacy hosted rows.';
COMMENT ON COLUMN media_assets.export_settled_at IS 'Authoritative DB timestamp of the last terminal processing job for export-mode assets.';
COMMENT ON COLUMN media_assets.export_expires_at IS 'Authoritative DB retention deadline (export_settled_at + 24 hours). Never shortened by output confirmations.';
COMMENT ON COLUMN media_assets.export_expired_at IS 'Public expiration timestamp recorded when the 24-hour export window closes, independent of physical deletion outcome.';
COMMENT ON COLUMN media_outputs.export_confirmed_at IS 'Idempotent per-output customer copy confirmation timestamp for export-mode assets; does not shorten retention or hide downloads.';
COMMENT ON COLUMN media_outputs.export_deleted_at IS 'Timestamp when this exact persisted export output object was deleted from storage or confirmed absent.';

-- Down Migration
DO $$ BEGIN
  RAISE EXCEPTION 'Migration 009 is forward-only: preserve process-and-export lifecycle state with a reviewed forward migration';
END $$;
