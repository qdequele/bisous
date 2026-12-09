-- What a sync has seen at its origin (`server::sync_discovery`): the
-- collections listed so far, so that only the ones created later are
-- proposed, and the proposals themselves (`GET /syncs/{id}/status`,
-- `discovered_collections`; the Lab's `sync.collections_discovered`). One
-- row per sync, written whole by the discovery probe; no row until its
-- first probe, which records what exists and proposes nothing. Additive: a
-- process of the previous version never reads or writes the table.
CREATE TABLE IF NOT EXISTS sync_discovery (
    sync_id    TEXT PRIMARY KEY REFERENCES syncs (id) ON DELETE CASCADE,
    -- Every collection accounted for: all of them at the first probe, then
    -- each new one once it can be synced. Names gone from the origin leave.
    seen       TEXT[] NOT NULL DEFAULT '{}',
    -- [{"name": ..., "discovered_at": ..., "announced": bool}], oldest first.
    discovered JSONB NOT NULL DEFAULT '[]',
    probed_at  TIMESTAMPTZ NOT NULL
);
