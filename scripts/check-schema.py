#!/usr/bin/env python3
"""SQLite schema/transaction smoke. Does not exercise Go driver or Store."""
import sqlite3, tempfile, pathlib
schema = pathlib.Path(__file__).resolve().parents[1] / 'storage' / 'schema.sql'
with tempfile.TemporaryDirectory() as tmp:
    path = pathlib.Path(tmp) / 'test.db'
    db = sqlite3.connect(path)
    db.execute('PRAGMA foreign_keys=ON')
    assert db.execute('PRAGMA journal_mode=WAL').fetchone()[0] == 'wal'
    db.executescript(schema.read_text())
    with db:
        db.execute('INSERT INTO datasets VALUES(1,?)', ('demo',))
        db.execute('INSERT INTO commits VALUES(1,100)')
        db.execute('INSERT INTO bar_versions VALUES(1,10,1,1,?)', ('old',))
        db.execute('INSERT INTO bars VALUES(1,10,1,?)', ('old',))
        db.execute('INSERT INTO event_outbox(dataset_id,commit_id,event_type,payload) VALUES(1,1,?,?)', ('bar.observed','old'))
    try:
        with db:
            db.execute('INSERT INTO commits VALUES(2,200)')
            db.execute('INSERT INTO bar_versions VALUES(1,10,2,2,?)', ('new',))
            db.execute('UPDATE bars SET revision=2,payload=?', ('new',))
            db.execute('INSERT INTO event_outbox(dataset_id,commit_id,event_type,payload) VALUES(1,2,?,?)', ('bar.revised','new'))
            raise RuntimeError('simulated failure')
    except RuntimeError:
        pass
    assert db.execute('SELECT payload FROM bars').fetchone()[0] == 'old'
    assert db.execute('SELECT COUNT(*) FROM event_outbox').fetchone()[0] == 1
    with db:
        db.execute('INSERT INTO commits VALUES(2,200)')
        db.execute('INSERT INTO bar_versions VALUES(1,10,2,2,?)', ('new',))
        db.execute('UPDATE bars SET revision=2,payload=?', ('new',))
        db.execute('INSERT INTO event_outbox(dataset_id,commit_id,event_type,payload) VALUES(1,2,?,?)', ('bar.revised','new'))
    db.close()
    db = sqlite3.connect(path)
    assert db.execute('SELECT payload FROM bars').fetchone()[0] == 'new'
    assert db.execute('SELECT payload FROM bar_versions WHERE commit_id<=1 ORDER BY revision DESC LIMIT 1').fetchone()[0] == 'old'
    assert db.execute('SELECT COUNT(*) FROM event_outbox').fetchone()[0] == 2
    assert db.execute('PRAGMA integrity_check').fetchone()[0] == 'ok'
    db.close()
print('PASS: SQLite schema, WAL, rollback, revision retention, outbox, reopen, integrity_check')
