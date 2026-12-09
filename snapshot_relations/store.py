"""Logical MVCC over short SQLite transactions."""
import json
import os
import sqlite3
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path

MIN_KEY = -(1 << 63)
MAX_INT = (1 << 63) - 1
KEY_LIMIT = 16384
VERSION_LIMIT = 65536
RELATIONS = ('accounts', 'labels')
APP_ID = 0x53524C31


class Error(Exception):
    pass


def encode(value):
    return json.dumps(value, ensure_ascii=True, separators=(',', ':'), sort_keys=True)


@dataclass(eq=False)
class View:
    snapshot: int
    deadline: float
    token: str
    writes: dict = field(default_factory=dict)
    revision: int = 0


class Store:
    def __init__(self, path, barrier=None, lifetime=60, shared=False):
        self.path = path
        self.gate = threading.Lock()
        self.views = set()
        self.cursor = None
        self.progress = {'keys': 0, 'deleted': 0, 'frontier': None}
        self.poisoned = False
        self.barrier = barrier
        self.lifetime = lifetime
        # Dual-process mode: another process may open the same directory in
        # --shared mode. Active logical snapshots are registered in SQLite so
        # every process's collector respects views held by the others.
        self.shared = shared
        self.pid = os.getpid()
        self.start_ticks = self.process_start_ticks(self.pid)
        with self.connection() as db:
            app = db.execute('PRAGMA application_id').fetchone()[0]
            version = db.execute('PRAGMA user_version').fetchone()[0]
            schema = dict(db.execute('SELECT name,sql FROM sqlite_schema'))
            fresh = not path.stat().st_size and not schema and app == version == 0
            if not fresh and (app != APP_ID or version != 1):
                raise Error('INCOMPATIBLE_FORMAT')
            if db.execute('PRAGMA quick_check').fetchall() != [('ok',)]:
                raise Error('CORRUPT_DATABASE')
            if db.execute('PRAGMA journal_mode=WAL').fetchone()[0] != 'wal':
                raise Error('WAL_UNAVAILABLE')
            if fresh:
                db.executescript(f'''
                    BEGIN IMMEDIATE;
                    PRAGMA application_id={APP_ID};
                    PRAGMA user_version=1;
                    CREATE TABLE state(id INTEGER PRIMARY KEY CHECK(id=1), seq INTEGER NOT NULL,
                                       keys INTEGER NOT NULL, versions INTEGER NOT NULL);
                    INSERT INTO state VALUES(1,0,0,0);
                    CREATE TABLE heads(rel TEXT, k INTEGER, seq INTEGER NOT NULL,
                                       PRIMARY KEY(rel,k)) WITHOUT ROWID;
                    CREATE TABLE history(rel TEXT, k INTEGER, seq INTEGER, body TEXT,
                                         PRIMARY KEY(rel,k,seq)) WITHOUT ROWID;
                    CREATE TABLE receipts(slot INTEGER PRIMARY KEY CHECK(slot BETWEEN 1 AND 32),
                                          step INTEGER NOT NULL, seq INTEGER NOT NULL, writes TEXT NOT NULL);
                    COMMIT;
                ''')
            seq, keys, versions = self.state(db)
            actual = db.execute('SELECT (SELECT count(*) FROM heads), (SELECT count(*) FROM history), '
                                '(SELECT coalesce(max(seq),0) FROM history)').fetchone()
            invalid = db.execute('''SELECT 1 FROM heads h WHERE rel NOT IN ('accounts','labels') OR
                seq IS NOT (SELECT max(v.seq) FROM history v WHERE v.rel=h.rel AND v.k=h.k)
                UNION ALL SELECT 1 FROM history v WHERE seq < 1 OR NOT EXISTS
                (SELECT 1 FROM heads h WHERE h.rel=v.rel AND h.k=v.k)
                UNION ALL SELECT 1 FROM receipts WHERE slot NOT BETWEEN 1 AND 32 OR step < 1
                OR seq NOT BETWEEN 1 AND ? LIMIT 1''', (seq,)).fetchone()
            if invalid or actual != (keys, versions, seq) or not (
                    0 <= keys <= KEY_LIMIT and keys <= versions <= VERSION_LIMIT):
                raise Error('CORRUPT_METADATA')
            if shared:
                # Added lazily so databases created by the exclusive build open
                # directly in shared mode without any format migration.
                db.execute('''CREATE TABLE IF NOT EXISTS shared_views(
                    token TEXT PRIMARY KEY,
                    snapshot INTEGER NOT NULL,
                    pid INTEGER NOT NULL,
                    start_ticks INTEGER NOT NULL DEFAULT 0)''')
                db.execute('DELETE FROM shared_views WHERE pid=? AND start_ticks=?',
                           (self.pid, self.start_ticks))

    @staticmethod
    def process_start_ticks(pid):
        try:
            stat = Path(f'/proc/{pid}/stat').read_text()
        except OSError:
            return 0
        cut = stat.rfind(')')
        if cut < 0:
            return 0
        fields = stat[cut + 1:].split()  # first field is state (field 3)
        try:
            return int(fields[19])      # starttime is field 22
        except (IndexError, ValueError):
            return 0

    def pid_is_alive(self, pid, start_ticks):
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return False
        except PermissionError:
            return True
        if start_ticks:
            return self.process_start_ticks(pid) == start_ticks
        return True

    def prune_shared_views(self, db):
        """Drop registry rows of processes that exited (including SIGKILL).

        A dead peer's views vanish with its process; its registry rows must not
        hold back collection. PID plus /proc start time also rejects recycled
        PIDs. No transaction/connection timeout is waited for.
        """
        if not self.shared:
            return
        rows = db.execute('SELECT token,pid,start_ticks FROM shared_views').fetchall()
        stale = [token for token, pid, start in rows
                 if not self.pid_is_alive(pid, start)]
        if stale:
            db.execute('DELETE FROM shared_views WHERE token IN (%s)'
                       % ','.join('?' * len(stale)), stale)

    @contextmanager
    def connection(self):
        db = sqlite3.connect(self.path, isolation_level=None, timeout=3)
        try:
            db.execute('PRAGMA synchronous=FULL')
            yield db
        finally:
            db.close()

    @staticmethod
    def state(db):
        rows = db.execute('SELECT id, seq, keys, versions FROM state').fetchall()
        if len(rows) != 1 or rows[0][0] != 1 or any(type(n) is not int for n in rows[0]):
            raise Error('CORRUPT_METADATA')
        return rows[0][1:]

    def begin(self, db, token):
        with self.gate:
            view = View(self.state(db)[0], time.monotonic() + self.lifetime, token)
            self.views.add(view)
            if self.shared:
                db.execute('INSERT INTO shared_views(token,snapshot,pid,start_ticks) '
                           'VALUES(?,?,?,?)',
                           (token, view.snapshot, self.pid, self.start_ticks))
            return view

    def release(self, view, db=None):
        with self.gate:
            self.views.discard(view)
            if self.shared and db is not None:
                db.execute('DELETE FROM shared_views WHERE token=?', (view.token,))

    def active(self, db=None):
        # Called under the gate. An expired view cannot return another read result.
        now = time.monotonic()
        expired = {view for view in self.views if view.deadline <= now}
        self.views.difference_update(expired)
        if self.shared and db is not None:
            for view in expired:
                db.execute('DELETE FROM shared_views WHERE token=?', (view.token,))
            self.prune_shared_views(db)
        return sorted(view.snapshot for view in self.views)

    def shared_snapshots(self, db):
        return sorted(row[0] for row in db.execute('SELECT snapshot FROM shared_views'))

    def status(self, db):
        with self.gate:
            snapshot, keys, versions = self.state(db)
            local = self.active(db)
            views = self.shared_snapshots(db) if self.shared else local
            return dict(snapshot=snapshot, keys=keys, versions=versions, views=views,
                        writable=not self.poisoned, collection=self.progress)

    @staticmethod
    def get(db, view, rel, key):
        if (rel, key) in view.writes:
            return view.writes[rel, key], None
        found = db.execute('SELECT body,seq FROM history WHERE rel=? AND k=? AND seq<=? '
                           'ORDER BY seq DESC LIMIT 1', (rel, key, view.snapshot)).fetchone()
        if found is None:
            return None, None
        body, seq = found
        return (json.loads(body), seq) if body is not None else (None, None)

    @staticmethod
    def scan(db, view, rel, lower, upper, after, limit):
        # At most one committed candidate per key. Extra candidates cover staged deletions.
        candidates = db.execute('''SELECT h.k,v.body,v.seq FROM heads h JOIN history v
            ON v.rel=h.rel AND v.k=h.k AND v.seq=(SELECT max(seq) FROM history
                WHERE rel=h.rel AND k=h.k AND seq<=?)
            WHERE h.rel=? AND h.k>=? AND (? IS NULL OR h.k<?)
                AND (? IS NULL OR h.k>?) AND v.body IS NOT NULL ORDER BY h.k LIMIT ?''',
            (view.snapshot, rel, lower, upper, upper, after, after, limit + 1 + len(view.writes)))
        rows = {key: (json.loads(body), seq) for key, body, seq in candidates}
        for (relation, key), body in view.writes.items():
            if relation == rel and key >= lower and (upper is None or key < upper) and (
                    after is None or key > after):
                if body is None:
                    rows.pop(key, None)
                else:
                    rows[key] = body, None
        ordered = sorted(rows)[:limit + 1]
        return [dict(key=k, row=rows[k][0], version=rows[k][1]) for k in ordered[:limit]], len(ordered) > limit

    @staticmethod
    def outcome(db, slot):
        row = db.execute('SELECT step,seq,writes FROM receipts WHERE slot=?', (slot,)).fetchone()
        return dict(slot=slot, step=row[0] if row else 0, sequence=row[1] if row else None)

    @contextmanager
    def writing(self, db):
        if self.poisoned:
            raise Error('REOPEN_REQUIRED')
        try:
            db.execute('BEGIN IMMEDIATE')
            yield
            db.execute('COMMIT')
        except sqlite3.Error as exc:
            self.poisoned = True
            raise Error('OUTCOME_UNKNOWN_REOPEN') from exc
        finally:
            if db.in_transaction:
                try:
                    db.execute('ROLLBACK')
                except sqlite3.Error as exc:
                    self.poisoned = True
                    raise Error('OUTCOME_UNKNOWN_REOPEN') from exc

    def commit(self, db, view, slot, step):
        with self.gate:
            if view.deadline <= time.monotonic():
                raise Error('TX_EXPIRED')
            if not view.writes:
                return dict(sequence=None, replayed=False)
            entries = sorted(view.writes.items())
            canonical = encode([[rel, key, body] for (rel, key), body in entries])
            with self.writing(db):
                prior = db.execute('SELECT step,seq,writes FROM receipts WHERE slot=?', (slot,)).fetchone()
                last = prior[0] if prior else 0
                if prior and step == last:
                    if prior[2] != canonical:
                        raise Error('STEP_MISMATCH')
                    return dict(slot=slot, step=step, sequence=prior[1], replayed=True)
                if step != last + 1:
                    raise Error('INVALID_STEP')
                seq, keys, versions = self.state(db)
                new_keys = 0
                for (rel, key), _ in entries:
                    head = db.execute('SELECT seq FROM heads WHERE rel=? AND k=?', (rel, key)).fetchone()
                    if head and head[0] > view.snapshot:
                        raise Error('WRITE_CONFLICT')
                    new_keys += head is None
                if keys + new_keys > KEY_LIMIT or versions + len(entries) > VERSION_LIMIT or seq == MAX_INT:
                    raise Error('CAPACITY')
                seq += 1
                for index, ((rel, key), body) in enumerate(entries):
                    db.execute('INSERT INTO history VALUES(?,?,?,?)',
                               (rel, key, seq, None if body is None else encode(body)))
                    db.execute('INSERT OR REPLACE INTO heads VALUES(?,?,?)', (rel, key, seq))
                    if index == 0 and self.barrier:
                        self.barrier('partial_sql', slot=slot, step=step)
                db.execute('UPDATE state SET seq=?, keys=?, versions=?',
                           (seq, keys + new_keys, versions + len(entries)))
                db.execute('INSERT OR REPLACE INTO receipts VALUES(?,?,?,?)', (slot, step, seq, canonical))
            if self.barrier:
                self.barrier('after_commit', slot=slot, step=step)
            return dict(slot=slot, step=step, sequence=seq, replayed=False)

    def collect(self, db):
        with self.gate:
            local_views = self.active(db)
            if self.shared:
                # The frontier must cover snapshots registered by every live
                # peer process, not just the views of this process.
                peer_views = self.shared_snapshots(db)
                views = peer_views
                frontier = views[0] if views else self.state(db)[0]
            else:
                views = local_views
                frontier = views[0] if views else self.state(db)[0]
            with self.writing(db):
                if self.cursor is None:
                    heads = db.execute('SELECT rel,k FROM heads ORDER BY rel,k LIMIT 65').fetchall()
                else:
                    heads = db.execute('SELECT rel,k FROM heads WHERE (rel,k)>(?,?) '
                                       'ORDER BY rel,k LIMIT 65', self.cursor).fetchall()
                deleted = 0
                visited = 0
                cursor = self.cursor
                for rel, key in heads[:64]:
                    doomed = db.execute('''SELECT seq FROM history WHERE rel=? AND k=? AND seq <
                        (SELECT max(seq) FROM history WHERE rel=? AND k=? AND seq<=?)
                        ORDER BY seq LIMIT ?''', (rel, key, rel, key, frontier, 256 - deleted)).fetchall()
                    db.executemany('DELETE FROM history WHERE rel=? AND k=? AND seq=?',
                                   ((rel, key, seq) for seq, in doomed))
                    deleted += len(doomed)
                    visited += 1
                    cursor = (rel, key)
                    if deleted == 256:
                        break
                db.execute('UPDATE state SET versions=versions-?', (deleted,))
            self.cursor = None if visited == len(heads) else cursor
            self.progress = dict(keys=visited, deleted=deleted, frontier=frontier, cursor=self.cursor)
            return dict(**self.progress, views=views)
