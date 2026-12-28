-- Up Migration
ALTER TABLE accounts ALTER COLUMN email DROP NOT NULL;

-- Down Migration
-- Refuse rollback while any account depends on email being optional.
ALTER TABLE accounts ALTER COLUMN email SET NOT NULL;
