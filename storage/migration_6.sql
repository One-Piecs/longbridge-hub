-- Durable high-water mark of deleted dataset event prefixes. No rows pruned by migration.
CREATE TABLE outbox_retention (
    dataset_id INTEGER PRIMARY KEY REFERENCES datasets(id),
    pruned_through INTEGER NOT NULL CHECK(pruned_through>0)
);
PRAGMA user_version=6;
