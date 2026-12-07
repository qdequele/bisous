-- The mapped collections the source last found gone from the origin
-- (`SyncState::dropped`): a table dropped since the sync started. The sync
-- streams the others and flags these. Additive: old rows read as "none". A
-- process of the previous version still running during a deploy never sets
-- the column and leaves it as it is.
ALTER TABLE sync_state ADD COLUMN IF NOT EXISTS dropped TEXT[] NOT NULL DEFAULT '{}';
