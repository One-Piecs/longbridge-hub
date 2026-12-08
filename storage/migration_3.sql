-- Local admission accounting, not authoritative provider quotas.
CREATE TABLE history_budget (
    scope TEXT PRIMARY KEY,
    window_ms INTEGER NOT NULL CHECK(window_ms BETWEEN 1 AND 86400000),
    last_at INTEGER NOT NULL CHECK(last_at>0)
);
CREATE TABLE history_budget_symbols (
    scope TEXT NOT NULL REFERENCES history_budget(scope),
    symbol TEXT NOT NULL,
    PRIMARY KEY(scope,symbol)
);
CREATE TABLE history_budget_attempts (
    id INTEGER PRIMARY KEY,
    scope TEXT NOT NULL REFERENCES history_budget(scope),
    admitted_at INTEGER NOT NULL CHECK(admitted_at>0)
);
CREATE INDEX history_budget_attempts_scope_time ON history_budget_attempts(scope,admitted_at,id);
PRAGMA user_version=3;
