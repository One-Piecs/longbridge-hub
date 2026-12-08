-- Pending repair work is distinct from coverage and bar revisions.
CREATE TABLE repair_tasks (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    dataset_id INTEGER NOT NULL REFERENCES datasets(id),
    start_at INTEGER NOT NULL CHECK(start_at>0 AND start_at%60000=0),
    end_at INTEGER NOT NULL CHECK(end_at>start_at AND end_at%60000=0 AND end_at-start_at<=2678400000),
    reason TEXT NOT NULL CHECK(reason IN ('disconnect','late_trade','capacity','conflict','epoch_changed','explicit_gap')),
    generation INTEGER NOT NULL CHECK(generation>0),
    raised_at INTEGER NOT NULL CHECK(raised_at>=end_at),
    attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts>=0),
    attempted_at INTEGER NOT NULL DEFAULT 0 CHECK(attempted_at>=0),
    status TEXT NOT NULL CHECK(status IN ('pending','running','interrupted','failed','unverified','reference_verified')),
    UNIQUE(dataset_id,start_at,end_at)
);
PRAGMA user_version=4;
