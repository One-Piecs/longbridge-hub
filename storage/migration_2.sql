-- Preserve all existing bars and coverage; old fetch times are unknown.
ALTER TABLE coverage_ranges ADD COLUMN fetched_at INTEGER NOT NULL DEFAULT 0 CHECK(fetched_at>=0);
PRAGMA user_version=2;
