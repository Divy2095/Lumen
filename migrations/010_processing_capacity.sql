-- Up Migration
-- Rollout note: pause uploads and stop/drain old workers while applying this migration.
-- Existing above-limit active assets are preserved and allowed to drain naturally.

CREATE TABLE processing_capacity_reservations (
  media_asset_id UUID PRIMARY KEY,
  project_id UUID NOT NULL REFERENCES projects(id) ON DELETE RESTRICT,
  owner_claim_id UUID NULL,
  acquired_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  released_at TIMESTAMPTZ NULL,
  release_reason VARCHAR(40) NULL,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  CONSTRAINT fk_processing_capacity_project_asset
    FOREIGN KEY (project_id, media_asset_id)
    REFERENCES media_assets(project_id, id) ON DELETE RESTRICT,
  CONSTRAINT chk_processing_capacity_timestamps CHECK (
    isfinite(acquired_at)
    AND isfinite(updated_at)
    AND (released_at IS NULL OR (isfinite(released_at) AND released_at >= acquired_at))
  ),
  CONSTRAINT chk_processing_capacity_release_state CHECK (
    (released_at IS NULL AND release_reason IS NULL)
    OR (
      released_at IS NOT NULL
      AND release_reason IS NOT NULL
      AND release_reason IN (
        'upload_failed',
        'upload_expired',
        'processing_terminal',
        'asset_terminal'
      )
    )
  )
);

CREATE INDEX idx_processing_capacity_active_project
  ON processing_capacity_reservations (project_id, acquired_at, media_asset_id)
  WHERE released_at IS NULL;

CREATE INDEX idx_processing_capacity_reconcile
  ON processing_capacity_reservations (acquired_at, media_asset_id)
  WHERE released_at IS NULL;

CREATE INDEX idx_processing_jobs_asset_active
  ON processing_jobs (media_asset_id, project_id)
  WHERE status IN ('queued', 'processing');

CREATE INDEX idx_processing_jobs_asset_operation
  ON processing_jobs (media_asset_id, project_id, operation);

CREATE FUNCTION processing_capacity_reservations_guard() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
  IF NEW.media_asset_id IS DISTINCT FROM OLD.media_asset_id
    OR NEW.project_id IS DISTINCT FROM OLD.project_id
    OR NEW.owner_claim_id IS DISTINCT FROM OLD.owner_claim_id
    OR NEW.acquired_at IS DISTINCT FROM OLD.acquired_at
  THEN
    RAISE EXCEPTION 'Processing capacity reservation identity and acquired timestamp are immutable'
      USING ERRCODE = '23514';
  END IF;
  IF OLD.released_at IS NOT NULL
    AND (
      NEW.released_at IS DISTINCT FROM OLD.released_at
      OR NEW.release_reason IS DISTINCT FROM OLD.release_reason
    )
  THEN
    RAISE EXCEPTION 'Processing capacity reservation release is immutable once recorded'
      USING ERRCODE = '23514';
  END IF;
  RETURN NEW;
END;
$$;

CREATE TRIGGER trg_processing_capacity_reservations_guard
  BEFORE UPDATE ON processing_capacity_reservations
  FOR EACH ROW EXECUTE FUNCTION processing_capacity_reservations_guard();

-- Backfill active reservations for:
-- 1. Claimed uploads (including expired claims awaiting upload recovery/expiration).
-- 2. Ready assets that still have queued/processing jobs or are missing either initial job
--    (so assets that can still fan out or need recovery remain reserved).
-- Unclaimed registrations and terminal assets are excluded.
INSERT INTO processing_capacity_reservations (
  media_asset_id,
  project_id,
  owner_claim_id,
  acquired_at,
  updated_at
)
SELECT
  a.id,
  a.project_id,
  a.upload_claim_id,
  LEAST(a.updated_at, clock_timestamp()),
  clock_timestamp()
FROM media_assets a
WHERE (
  a.status = 'uploading'
  AND a.upload_claim_id IS NOT NULL
)
OR (
  a.status = 'ready'
  AND (
    EXISTS (
      SELECT 1 FROM processing_jobs jo
      WHERE jo.media_asset_id = a.id
        AND jo.project_id = a.project_id
        AND jo.status IN ('queued', 'processing')
    )
    OR NOT EXISTS (
      SELECT 1 FROM processing_jobs jm
      WHERE jm.media_asset_id = a.id
        AND jm.project_id = a.project_id
        AND jm.operation = 'extract_metadata'
    )
    OR NOT EXISTS (
      SELECT 1 FROM processing_jobs jt
      WHERE jt.media_asset_id = a.id
        AND jt.project_id = a.project_id
        AND jt.operation = 'generate_thumbnail'
    )
  )
)
ON CONFLICT (media_asset_id) DO NOTHING;

COMMENT ON TABLE processing_capacity_reservations IS 'One durable per-asset active processing capacity reservation shared across SDK, browser, hosted, and export modes.';
COMMENT ON COLUMN processing_capacity_reservations.owner_claim_id IS 'Upload claim UUID owning this reservation when claimed; NULL for backfilled legacy ready assets.';
COMMENT ON COLUMN processing_capacity_reservations.acquired_at IS 'Timestamp when the capacity slot was durably acquired (or backfilled from asset updated_at).';
COMMENT ON COLUMN processing_capacity_reservations.released_at IS 'Immutable timestamp when the capacity slot was durably released on terminal failure or terminal processing.';
COMMENT ON COLUMN processing_capacity_reservations.release_reason IS 'Bounded terminal release reason: upload_failed, upload_expired, processing_terminal, or asset_terminal.';

-- Down Migration
DO $$ BEGIN
  RAISE EXCEPTION 'Migration 010 is forward-only: preserve processing capacity reservation state with a reviewed forward migration';
END $$;
