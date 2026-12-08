-- Stable identity for cursor validation under the single-owner contract.
CREATE TABLE store_identity (
    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
    database_id TEXT NOT NULL CHECK(length(database_id)=32 AND database_id NOT GLOB '*[^0-9a-f]*')
);
INSERT INTO store_identity VALUES(1,lower(hex(randomblob(16))));
CREATE INDEX event_outbox_dataset_id ON event_outbox(dataset_id,id);
PRAGMA user_version=5;
