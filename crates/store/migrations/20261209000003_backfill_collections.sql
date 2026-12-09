-- The mapped collections to copy again while the checkpoint is kept
-- (`SyncState::backfill`): a stream added to a sync, or one whose mapping
-- changed. Additive: old rows read as "none". A process of the previous
-- version still running during a deploy never sets the column and leaves
-- it as it is.
ALTER TABLE sync_state ADD COLUMN IF NOT EXISTS backfill TEXT[] NOT NULL DEFAULT '{}';
