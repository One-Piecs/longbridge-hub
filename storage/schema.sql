CREATE TABLE IF NOT EXISTS datasets (
    id INTEGER PRIMARY KEY,
    identity TEXT NOT NULL UNIQUE
);
CREATE TABLE IF NOT EXISTS commits (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    observed_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS bar_versions (
    dataset_id INTEGER NOT NULL REFERENCES datasets(id),
    open_at INTEGER NOT NULL,
    revision INTEGER NOT NULL,
    commit_id INTEGER NOT NULL REFERENCES commits(id),
    payload TEXT NOT NULL,
    PRIMARY KEY(dataset_id,open_at,revision)
);
CREATE INDEX IF NOT EXISTS bar_versions_commit ON bar_versions(dataset_id,open_at,commit_id);
CREATE TABLE IF NOT EXISTS bars (
    dataset_id INTEGER NOT NULL REFERENCES datasets(id),
    open_at INTEGER NOT NULL,
    revision INTEGER NOT NULL,
    payload TEXT NOT NULL,
    PRIMARY KEY(dataset_id,open_at),
    FOREIGN KEY(dataset_id,open_at,revision) REFERENCES bar_versions(dataset_id,open_at,revision)
);
CREATE TABLE IF NOT EXISTS event_outbox (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    dataset_id INTEGER NOT NULL REFERENCES datasets(id),
    commit_id INTEGER NOT NULL REFERENCES commits(id),
    event_type TEXT NOT NULL,
    payload TEXT NOT NULL
);
-- Reserved for future VERIFIED coverage evidence; never infer from counts.
CREATE TABLE IF NOT EXISTS coverage_ranges (
    dataset_id INTEGER NOT NULL REFERENCES datasets(id),
    start_at INTEGER NOT NULL,
    end_at INTEGER NOT NULL CHECK(end_at>start_at),
    status TEXT NOT NULL CHECK(status IN ('verified','gap','unknown')),
    evidence TEXT NOT NULL,
    PRIMARY KEY(dataset_id,start_at,end_at)
);
PRAGMA user_version=1;
