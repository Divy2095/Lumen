-- Up Migration
-- Forward-only migration adding durable per-instance pipeline heartbeats and
-- supporting partial indexes for read-only pipeline delay diagnostics.

CREATE TABLE pipeline_component_heartbeats (
  component VARCHAR(30) NOT NULL,
  instance_id VARCHAR(128) NOT NULL,
  status VARCHAR(20) NOT NULL DEFAULT 'active',
  started_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  last_heartbeat_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  stopped_at TIMESTAMPTZ NULL,
  PRIMARY KEY (component, instance_id),
  CONSTRAINT chk_pipeline_heartbeat_component
    CHECK (component IN ('outbox_publisher', 'media_worker')),
  CONSTRAINT chk_pipeline_heartbeat_instance_id
    CHECK (btrim(instance_id) <> '' AND instance_id = btrim(instance_id)),
  CONSTRAINT chk_pipeline_heartbeat_status
    CHECK (status IN ('active', 'stopped')),
  CONSTRAINT chk_pipeline_heartbeat_timestamps
    CHECK (
      isfinite(started_at)
      AND isfinite(last_heartbeat_at)
      AND last_heartbeat_at >= started_at
      AND (
        (status = 'active' AND stopped_at IS NULL)
        OR (
          status = 'stopped'
          AND stopped_at IS NOT NULL
          AND isfinite(stopped_at)
          AND stopped_at >= started_at
        )
      )
    )
);

CREATE INDEX idx_pipeline_heartbeats_component_status
  ON pipeline_component_heartbeats (component, status, last_heartbeat_at DESC);

CREATE INDEX idx_pipeline_heartbeats_prune
  ON pipeline_component_heartbeats (last_heartbeat_at ASC, component, instance_id);

CREATE INDEX idx_outbox_events_published_at
  ON outbox_events (published_at DESC)
  WHERE published_at IS NOT NULL;

CREATE INDEX idx_processing_jobs_completed_at
  ON processing_jobs (completed_at DESC)
  WHERE status = 'completed' AND completed_at IS NOT NULL;

COMMENT ON TABLE pipeline_component_heartbeats IS 'Durable per-instance liveness heartbeats for outbox publisher and media worker replicas. Successful progress is derived separately from committed outbox_events, processing_jobs, and media_outputs rows.';
COMMENT ON COLUMN pipeline_component_heartbeats.status IS 'active while running (or crashed before clean shutdown); stopped after graceful shutdown.';
COMMENT ON COLUMN pipeline_component_heartbeats.last_heartbeat_at IS 'Monotonic PostgreSQL clock_timestamp() of the last recorded heartbeat or clean stop.';

-- Down Migration
DO $$ BEGIN
  RAISE EXCEPTION 'Migration 011 is forward-only: preserve pipeline reliability metadata with a reviewed forward migration';
END $$;
