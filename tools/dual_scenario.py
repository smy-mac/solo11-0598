"""Fixed dual-process acceptance scenario.

Two explicitly-enabled ``snapshot_relations serve --shared`` processes share one
data directory and one committed history over loopback TCP. The script drives the
exact event order from the acceptance brief and records every request the
surviving side completes inside the two coordinated windows:

* ``A_cursor_held``: B's commit / collect / new-transaction read while A still
  holds the first-page cursor of the fixed ``[1, 5)`` scan;
* ``A_killed_to_rejoin``: B's continuation pages, collection, verification reads
  and continuation writes between A's SIGKILL and A's rejoin.

The same function backs ``tests/test_dual_process.py`` and
``tools/verify_dual.py`` (one warmup + three measured rounds). It always returns a
record; ``record['passed']`` is False and ``record['error']`` carries the
traceback when an assertion or transport failure occurs.
"""
import json
import signal
import sqlite3
import time
import traceback
from hashlib import sha256
from pathlib import Path

from snapshot_relations.store import encode
from tools.processes import Service, ready_line

MODE = 'tcp'
WINDOW_CURSOR = 'A_cursor_held'
WINDOW_KILL = 'A_killed_to_rejoin'


class Model:
    """Small oracle of committed logical state for the fixed script."""

    def __init__(self):
        self.seq = 0
        self.hist = {}

    def commit(self, changes):
        self.seq += 1
        for relation, key, body in changes:
            self.hist.setdefault((relation, key), []).append((self.seq, body))
        return self.seq

    def visible(self, relation, key, snapshot):
        for seq, body in reversed(self.hist.get((relation, key), ())):
            if seq <= snapshot:
                return body, seq
        return None, None

    def scan(self, relation, lower, upper, snapshot):
        result = []
        for (rel, key), history in sorted(self.hist.items()):
            if rel != relation:
                continue
            if upper is not None and not (lower <= key < upper):
                continue
            if upper is None and key < lower:
                continue
            body, version = self.visible(rel, key, snapshot)
            if body is not None:
                result.append(dict(key=key, row=body, version=version))
        return result


class Recorder:
    def __init__(self):
        self.entries = []

    def call(self, window, client, op, **fields):
        start = time.perf_counter_ns()
        try:
            reply = client.call(op, **fields)
            ms = (time.perf_counter_ns() - start) / 1e6
            self.entries.append(dict(window=window, op=op, ok=True, ms=round(ms, 3)))
            return reply
        except Exception as exc:
            ms = (time.perf_counter_ns() - start) / 1e6
            self.entries.append(dict(window=window, op=op, ok=False, ms=round(ms, 3),
                                     error=f'{type(exc).__name__}: {exc}'))
            raise

    def request(self, window, client, op, **fields):
        start = time.perf_counter_ns()
        reply = client.request(op, **fields)
        ms = (time.perf_counter_ns() - start) / 1e6
        self.entries.append(dict(window=window, op=op, ok=bool(reply.get('ok')),
                                 ms=round(ms, 3),
                                 error=None if reply.get('ok') else reply.get('error')))
        return reply

    def window(self, name):
        return [dict(entry) for entry in self.entries if entry['window'] == name]


class Clients:
    def __init__(self):
        self.items = []

    def get(self, service):
        client = service.client()
        self.items.append(client)
        return client

    def close(self, client):
        try:
            client.close()
        except OSError:
            pass
        if client in self.items:
            self.items.remove(client)

    def close_all(self):
        for client in self.items:
            try:
                client.close()
            except OSError:
                pass
        self.items.clear()


def check(checks, name, condition, detail=''):
    checks.append(dict(name=name, passed=bool(condition), detail=str(detail)[:800]))
    if not condition:
        raise AssertionError(f'{name} failed: {detail}')


def raw_snapshot(db):
    connection = sqlite3.connect(str(db), timeout=5)
    try:
        return dict(
            state=connection.execute('SELECT seq,keys,versions FROM state').fetchone(),
            heads=connection.execute('SELECT rel,k,seq FROM heads ORDER BY rel,k').fetchall(),
            history=connection.execute('SELECT rel,k,seq,body FROM history ORDER BY rel,k,seq').fetchall(),
            views=connection.execute('SELECT token,snapshot,pid,start_ticks '
                                   'FROM shared_views ORDER BY token').fetchall(),
            receipts=connection.execute('SELECT slot,step,seq FROM receipts ORDER BY slot').fetchall())
    finally:
        connection.close()


def kill_at_barrier(service, client, slot, stage):
    """Send the commit without reading the reply, wait for barrier, SIGKILL."""
    request = json.dumps(dict(op='commit', slot=slot, step=1)).encode() + b'\n'
    client.socket.sendall(request)
    barrier = ready_line(service.fd, stage, timeout=10)
    if barrier.get('barrier') != stage or barrier.get('slot') != slot:
        raise AssertionError(f'unexpected barrier line: {barrier}')
    code = service.stop(force=True)
    if code != -signal.SIGKILL:
        raise AssertionError(f'expected SIGKILL wait status -9, got {code}')
    reply = client.replies.readline()
    if reply != b'':
        raise AssertionError(f'killed commit connection should see EOF, got {reply!r}')
    client.close()
    return barrier, code


def collect_until_drained(rec, window, client):
    batches = []
    while True:
        reply = rec.call(window, client, 'collect')
        batches.append(reply)
        if reply.get('cursor') is None:
            return batches


def _batch_summary(batches):
    return [{k: b.get(k) for k in ('keys', 'deleted', 'frontier', 'views', 'cursor')}
            for b in batches]


def outcome_fields(reply):
    return {k: reply[k] for k in ('slot', 'step', 'sequence')}


def run_acceptance_round(workdir, index=0, kill_stage='after_commit'):
    """Execute the complete fixed narrative in one independent data directory."""
    if kill_stage not in ('partial_sql', 'after_commit'):
        raise ValueError(kill_stage)
    workdir = Path(workdir)
    workdir.mkdir(parents=True, exist_ok=True)
    data_dir = workdir / 'data'
    data_dir.mkdir(exist_ok=True)
    db = data_dir / 'relations.sqlite'
    checks = []
    rec = Recorder()
    clients = Clients()
    model = Model()
    started = time.monotonic()
    record = dict(kind='dual-acceptance-round', index=index, workdir=str(workdir),
                  db=str(db), kill_stage=kill_stage, checks=checks, error=None,
                  windows={WINDOW_CURSOR: [], WINDOW_KILL: []},
                  pids={}, timings={}, contention={}, collection={}, kill_event=None,
                  passed=False)

    s_b = Service(db, MODE, shared=True)
    s_a = Service(db, MODE, shared=True, test_stage=kill_stage,
                  extra_env={'SR_BARRIER_SLOT': '8'})
    s_a2 = None
    try:
        record['pids']['b'] = s_b.pid
        record['pids']['a_initial'] = s_a.pid
        check(checks, 'two shared servers ready on loopback TCP',
              bool(s_b.endpoint.get('port')) and bool(s_a.endpoint.get('port')),
              (s_b.endpoint, s_a.endpoint))

        # ---- Phase 0: fixed seed commit through B -----------------------
        c_seed = clients.get(s_b)
        rec.call('setup', c_seed, 'begin')
        seed_changes = [
            ('accounts', 1, {'balance': 10, 'note': None}),
            ('accounts', 2, {'balance': 20, 'note': None}),
            ('accounts', 3, {'balance': 30, 'note': None}),
            ('labels', 1, {'label': 'old', 'weight': None}),
        ]
        for relation, key, body in seed_changes:
            rec.call('setup', c_seed, 'put', relation=relation, key=key, row=body)
        seed_reply = rec.call('setup', c_seed, 'commit', slot=1, step=1)
        seed_seq = model.commit(seed_changes)
        check(checks, 'seed: accounts 1/2/3 = 10/20/30 and labels 1 = old',
              seed_reply['sequence'] == 1 == seed_seq, seed_reply)
        clients.close(c_seed)

        # ---- Phase 1: A opens the reconciliation scan, first page only --
        c_a_cursor = clients.get(s_a)
        a_snap = rec.call('setup', c_a_cursor, 'begin')['snapshot']
        check(checks, 'A begins at committed upper bound 1', a_snap == 1, a_snap)
        a_page1 = rec.call('setup', c_a_cursor, 'scan', relation='accounts',
                           lower=1, upper=5, limit=1)
        check(checks, 'A first page is key 1 (balance 10, version 1) with cursor',
              a_page1['rows'] == [dict(key=1, row={'balance': 10, 'note': None}, version=1)]
              and bool(a_page1['cursor']), a_page1)
        a_cursor = a_page1['cursor']

        # ---- WINDOW 1: B's cross-relation commit, collect, new read -----
        c_b_post = clients.get(s_b)
        rec.call(WINDOW_CURSOR, c_b_post, 'begin')
        b_changes = [
            ('accounts', 2, None),
            ('accounts', 3, {'balance': 300, 'note': None}),
            ('accounts', 4, {'balance': 40, 'note': None}),
            ('labels', 1, {'label': 'new', 'weight': None}),
        ]
        for relation, key, body in b_changes:
            if body is None:
                rec.call(WINDOW_CURSOR, c_b_post, 'delete', relation=relation, key=key)
            else:
                rec.call(WINDOW_CURSOR, c_b_post, 'put', relation=relation, key=key, row=body)
        b_commit = rec.call(WINDOW_CURSOR, c_b_post, 'commit', slot=2, step=1)
        b_seq = model.commit(b_changes)
        check(checks, 'B cross-relation commit is sequence 2',
              b_commit['sequence'] == 2 == b_seq, b_commit)

        b_collect = rec.call(WINDOW_CURSOR, c_b_post, 'collect')
        check(checks, 'B collect while A cursor held protects A snapshot 1 (no deletion)',
              b_collect['frontier'] == 1 and b_collect['views'] == [1]
              and b_collect['deleted'] == 0, b_collect)

        b_new_snap = rec.call(WINDOW_CURSOR, c_b_post, 'begin')['snapshot']
        b_new_rows = rec.call(WINDOW_CURSOR, c_b_post, 'scan', relation='accounts',
                              lower=1, upper=5, limit=64)['rows']
        b_new_label = rec.call(WINDOW_CURSOR, c_b_post, 'get',
                               relation='labels', key=1)
        check(checks, 'B new transaction sees the complete cross change',
              b_new_snap == 2
              and b_new_rows == model.scan('accounts', 1, 5, 2)
              and [(r['key'], r['row']['balance'], r['version']) for r in b_new_rows]
              == [(1, 10, 1), (3, 300, 2), (4, 40, 2)]
              and b_new_label['row'] == {'label': 'new', 'weight': None}
              and b_new_label['version'] == 2,
              (b_new_snap, b_new_rows, b_new_label))
        rec.call(WINDOW_CURSOR, c_b_post, 'abort')
        clients.close(c_b_post)

        # ---- A continues with the ORIGINAL cursor/connection ------------
        a_page2 = rec.call('A_pagination', c_a_cursor, 'scan', relation='accounts',
                           lower=1, upper=5, limit=1, cursor=a_cursor)
        check(checks, 'A page 2 still reads original key 2 = 20 v1',
              a_page2['rows'] == [dict(key=2, row={'balance': 20, 'note': None}, version=1)]
              and bool(a_page2['cursor']), a_page2)
        a_page3 = rec.call('A_pagination', c_a_cursor, 'scan', relation='accounts',
                           lower=1, upper=5, limit=1, cursor=a_page2['cursor'])
        check(checks, 'A page 3 still reads original key 3 = 30 v1 and cursor ends',
              a_page3['rows'] == [dict(key=3, row={'balance': 30, 'note': None}, version=1)]
              and a_page3['cursor'] is None, a_page3)
        a_old_label = rec.call('A_pagination', c_a_cursor, 'get',
                               relation='labels', key=1)
        check(checks, 'A old view still reads labels key 1 = old v1',
              a_old_label['row'] == {'label': 'old', 'weight': None}
              and a_old_label['version'] == 1, a_old_label)

        # ---- Phase 2: same upper bound staging, contention --------------
        c_a_race = clients.get(s_a)
        c_b_race = clients.get(s_b)
        check(checks, 'both contention transactions start at upper bound 2',
              rec.call('contention', c_a_race, 'begin')['snapshot'] == 2
              and rec.call('contention', c_b_race, 'begin')['snapshot'] == 2)
        # Different keys from the same upper bound: both succeed.
        rec.call('contention', c_a_race, 'put', relation='accounts', key=6,
                 row={'balance': 60, 'note': None})
        a_diff = rec.call('contention', c_a_race, 'commit', slot=3, step=1)
        model.commit([('accounts', 6, {'balance': 60, 'note': None})])
        rec.call('contention', c_b_race, 'put', relation='accounts', key=7,
                 row={'balance': 70, 'note': None})
        b_diff = rec.call('contention', c_b_race, 'commit', slot=4, step=1)
        model.commit([('accounts', 7, {'balance': 70, 'note': None})])
        check(checks, 'different-key transactions from same snapshot both commit (seq 3, 4)',
              a_diff['sequence'] == 3 and b_diff['sequence'] == 4, (a_diff, b_diff))
        record['contention']['different_keys'] = dict(a_seq=a_diff['sequence'],
                                                      b_seq=b_diff['sequence'])

        # Same key, fresh common upper bound 4: exactly one wins.
        check(checks, 'race pair restarts at common upper bound 4',
              rec.call('contention', c_a_race, 'begin')['snapshot'] == 4
              and rec.call('contention', c_b_race, 'begin')['snapshot'] == 4)
        rec.call('contention', c_a_race, 'put', relation='accounts', key=5,
                 row={'balance': 80, 'note': None})
        a_win = rec.call('contention', c_a_race, 'commit', slot=3, step=2)
        model.commit([('accounts', 5, {'balance': 80, 'note': None})])
        rec.call('contention', c_b_race, 'put', relation='accounts', key=5,
                 row={'balance': 800, 'note': None})
        b_lose = rec.request('contention', c_b_race, 'commit', slot=4, step=2)
        b_outcome = rec.call('contention', c_b_race, 'outcome', slot=4)
        c_b_check = clients.get(s_b)
        rec.call('contention', c_b_check, 'begin')
        race_value = rec.call('contention', c_b_check, 'get',
                              relation='accounts', key=5)
        rec.call('contention', c_b_check, 'abort')
        clients.close(c_b_check)
        check(checks, 'same-key race: A wins seq 5, B gets WRITE_CONFLICT and slot stays at step 1',
              a_win['sequence'] == 5 and not b_lose['ok']
              and b_lose.get('error') == 'WRITE_CONFLICT'
              and outcome_fields(b_outcome) == dict(slot=4, step=1, sequence=4)
              and race_value['row'] == {'balance': 80, 'note': None}
              and race_value['version'] == 5,
              (a_win, b_lose, b_outcome, race_value))
        record['contention']['same_key'] = dict(winner='A', winner_seq=a_win['sequence'],
                                                 loser_error=b_lose.get('error'),
                                                 slot4_outcome=outcome_fields(b_outcome))
        clients.close(c_b_race)
        clients.close(c_a_race)

        # ---- Phase 3: B keeps a cross-change read txn + continuation --
        c_b_hold = clients.get(s_b)
        b_hold_snap = rec.call('setup', c_b_hold, 'begin')['snapshot']
        b_hold_page1 = rec.call('setup', c_b_hold, 'scan', relation='accounts',
                                lower=1, upper=5, limit=1)
        check(checks, 'B held cursor starts at current bound 5 and sees key 1',
              b_hold_snap == 5
              and b_hold_page1['rows'] == [dict(key=1, row={'balance': 10, 'note': None},
                                                version=1)]
              and bool(b_hold_page1['cursor']), b_hold_page1)
        b_cursor = b_hold_page1['cursor']

        # ---- A launches the next cross-relation commit (slot 8) --------
        c_a_kill = clients.get(s_a)
        rec.call('setup', c_a_kill, 'begin')
        c3_changes = [
            ('accounts', 3, {'balance': 3000, 'note': None}),
            ('accounts', 1, {'balance': 100, 'note': None}),
            ('labels', 1, {'label': 'newer', 'weight': 7}),
        ]
        for relation, key, body in c3_changes:
            rec.call('setup', c_a_kill, 'put', relation=relation, key=key, row=body)
        barrier, wait_code = kill_at_barrier(s_a, c_a_kill, 8, kill_stage)
        record['kill_event'] = dict(stage=kill_stage, barrier=barrier, wait_status=wait_code)
        record['pids']['a_killed'] = record['pids']['a_initial']
        check(checks, f'A SIGKILLed at {kill_stage} barrier (wait status -9)',
              wait_code == -signal.SIGKILL, record['kill_event'])

        # ===== WINDOW 2: B keeps serving with original PID/connection =====
        check(checks, 'B process PID survived A exit',
              Path(f'/proc/{s_b.pid}').exists(), s_b.pid)
        b_page2 = rec.call(WINDOW_KILL, c_b_hold, 'scan', relation='accounts',
                           lower=1, upper=5, limit=1, cursor=b_cursor)
        b_page3 = rec.call(WINDOW_KILL, c_b_hold, 'scan', relation='accounts',
                           lower=1, upper=5, limit=1, cursor=b_page2['cursor'])
        check(checks, 'B old cursor finishes on the original connection with original rows',
              b_page2['rows'] == [dict(key=3, row={'balance': 300, 'note': None}, version=2)]
              and b_page3['rows'] == [dict(key=4, row={'balance': 40, 'note': None}, version=2)]
              and b_page3['cursor'] is None, (b_page2, b_page3))

        c_b_collect = clients.get(s_b)
        kill_collect_batches = collect_until_drained(rec, WINDOW_KILL, c_b_collect)
        kill_collect = kill_collect_batches[-1]
        record['collection']['kill_window_batches'] = _batch_summary(kill_collect_batches)
        check(checks, 'B collect in kill window prunes dead A views and protects B snapshot 5',
              kill_collect['frontier'] == 5 and kill_collect['views'] == [5]
              and kill_collect['deleted'] == 3, kill_collect)

        c_b_verify = clients.get(s_b)
        verify_snap = rec.call(WINDOW_KILL, c_b_verify, 'begin')['snapshot']
        verify_rows = rec.call(WINDOW_KILL, c_b_verify, 'scan', relation='accounts',
                               lower=1, upper=5, limit=64)['rows']
        verify_label = rec.call(WINDOW_KILL, c_b_verify, 'get',
                               relation='labels', key=1)
        outcome8 = rec.call(WINDOW_KILL, c_b_verify, 'outcome', slot=8)

        c_b_write = clients.get(s_b)
        rec.call(WINDOW_KILL, c_b_write, 'begin')
        for relation, key, body in c3_changes:
            rec.call(WINDOW_KILL, c_b_write, 'put', relation=relation, key=key, row=body)
        if kill_stage == 'partial_sql':
            check(checks, 'pre-durable kill: B new txn sees complete pre-commit state, '
                          'slot 8 step not advanced',
                  verify_snap == 5
                  and [(r['key'], r['row']['balance'], r['version']) for r in verify_rows]
                  == [(1, 10, 1), (3, 300, 2), (4, 40, 2)]
                  and verify_label['row'] == {'label': 'new', 'weight': None}
                  and outcome_fields(outcome8) == dict(slot=8, step=0, sequence=None),
                  (verify_snap, verify_rows, verify_label, outcome8))
            # Complete the step per the verified result: re-issue the lost intent
            # from B with the same slot/step and identical writes.
            redo = rec.call(WINDOW_KILL, c_b_write, 'commit', slot=8, step=1)
            c3_seq = model.commit(c3_changes)
            check(checks, 'pre-durable kill: re-issued C3 commits as sequence 6',
                  redo['sequence'] == 6 and redo['replayed'] is False and c3_seq == 6, redo)
        else:
            check(checks, 'post-commit kill: B new txn sees complete new commit and receipt',
                  verify_snap == 6
                  and [(r['key'], r['row']['balance'], r['version']) for r in verify_rows]
                  == [(1, 100, 6), (3, 3000, 6), (4, 40, 2)]
                  and verify_label['row'] == {'label': 'newer', 'weight': 7}
                  and verify_label['version'] == 6
                  and outcome_fields(outcome8) == dict(slot=8, step=1, sequence=6),
                  (verify_snap, verify_rows, verify_label, outcome8))
            # Resend the original content from the surviving side: replay returns
            # the original sequence and consumes no new sequence.
            replay = rec.call(WINDOW_KILL, c_b_write, 'commit', slot=8, step=1)
            c3_seq = model.commit(c3_changes)
            check(checks, 'post-commit kill: identical resend replays original sequence 6',
                  replay['replayed'] is True and replay['sequence'] == 6 and c3_seq == 6,
                  (replay, c3_seq))

        # B submits the next step; sequences must be consecutive and both
        # relations consistent. This write completes while A is still absent.
        c4_changes = [
            ('accounts', 4, {'balance': 400, 'note': None}),
            ('labels', 1, {'label': 'b-next', 'weight': 9}),
        ]
        rec.call(WINDOW_KILL, c_b_write, 'begin')  # previous txn closed by commit
        for relation, key, body in c4_changes:
            rec.call(WINDOW_KILL, c_b_write, 'put', relation=relation, key=key, row=body)
        c4_reply = rec.call(WINDOW_KILL, c_b_write, 'commit', slot=9, step=1)
        c4_seq = model.commit(c4_changes)
        check(checks, 'B next commit is sequence 7, consecutive after C3 seq 6',
              c4_reply['sequence'] == 7 == c4_seq == c3_seq + 1, c4_reply)
        rec.call(WINDOW_KILL, c_b_verify, 'abort')
        c_b_hold.call('abort')  # B's held cursor view is done; release cleanly
        clients.close(c_b_verify)
        clients.close(c_b_hold)
        clients.close(c_b_write)

        # ---- A rejoins and must read the identical result ----------------
        s_a2 = Service(db, MODE, shared=True)
        record['pids']['a_rejoin'] = s_a2.pid
        c_a_back = clients.get(s_a2)
        a_back_snap = rec.call('rejoin', c_a_back, 'begin')['snapshot']
        a_back_accounts = rec.call('rejoin', c_a_back, 'scan', relation='accounts',
                                   lower=1, upper=None, limit=64)['rows']
        a_back_labels = rec.call('rejoin', c_a_back, 'scan', relation='labels',
                                 lower=1, upper=None, limit=64)['rows']
        c_b_final = clients.get(s_b)
        rec.call('rejoin', c_b_final, 'begin')
        b_back_accounts = rec.call('rejoin', c_b_final, 'scan', relation='accounts',
                                   lower=1, upper=None, limit=64)['rows']
        b_back_labels = rec.call('rejoin', c_b_final, 'scan', relation='labels',
                                 lower=1, upper=None, limit=64)['rows']
        a_outcome8 = rec.call('rejoin', c_a_back, 'outcome', slot=8)
        a_outcome9 = rec.call('rejoin', c_a_back, 'outcome', slot=9)
        check(checks, 'A rejoin reads upper bound 7 and identical both relations',
              a_back_snap == 7 and a_back_accounts == b_back_accounts
              and a_back_labels == b_back_labels
              and a_back_accounts == model.scan('accounts', 1, None, 7)
              and a_back_labels == model.scan('labels', 1, None, 7)
              and outcome_fields(a_outcome8) == dict(slot=8, step=1, sequence=6)
              and outcome_fields(a_outcome9) == dict(slot=9, step=1, sequence=7),
              (a_back_snap, a_back_accounts, a_back_labels, a_outcome8, a_outcome9))
        rec.call('rejoin', c_b_final, 'abort')
        clients.close(c_b_final)

        # ---- Collection finale ------------------------------------------
        # c_a_back already holds an OLD A view at snapshot 7 and stays open.
        c_a_old = c_a_back
        c5_changes = [
            ('accounts', 1, {'balance': 1000, 'note': None}),
            ('labels', 1, {'label': 'finale', 'weight': 11}),
        ]
        c6_changes = [('accounts', 1, {'balance': 10000, 'note': None})]
        c_b_gen = clients.get(s_b)
        rec.call('finale', c_b_gen, 'begin')
        for relation, key, body in c5_changes:
            rec.call('finale', c_b_gen, 'put', relation=relation, key=key, row=body)
        c5_reply = rec.call('finale', c_b_gen, 'commit', slot=10, step=1)
        model.commit(c5_changes)
        rec.call('finale', c_b_gen, 'begin')
        for relation, key, body in c6_changes:
            rec.call('finale', c_b_gen, 'put', relation=relation, key=key, row=body)
        c6_reply = rec.call('finale', c_b_gen, 'commit', slot=10, step=2)
        model.commit(c6_changes)
        check(checks, 'finale generations commit sequences 8 and 9',
              c5_reply['sequence'] == 8 and c6_reply['sequence'] == 9, (c5_reply, c6_reply))

        c_b_old = clients.get(s_b)
        b_old_snap = rec.call('finale', c_b_old, 'begin')['snapshot']
        check(checks, "B's own old view starts at snapshot 9", b_old_snap == 9, b_old_snap)
        c7_changes = [('accounts', 1, {'balance': 100000, 'note': None})]
        rec.call('finale', c_b_gen, 'begin')
        rec.call('finale', c_b_gen, 'put', relation='accounts', key=1,
                 row=c7_changes[0][2])
        c7_reply = rec.call('finale', c_b_gen, 'commit', slot=11, step=1)
        model.commit(c7_changes)
        check(checks, 'final generation is sequence 10', c7_reply['sequence'] == 10, c7_reply)
        clients.close(c_b_gen)

        before_f1 = raw_snapshot(db)
        f1_batches = collect_until_drained(rec, 'finale', c_b_collect)
        f1 = f1_batches[-1]
        after_f1 = raw_snapshot(db)
        record['collection']['while_a_alive'] = {
            'batches': _batch_summary(f1_batches),
            'history_rows_before': len(before_f1['history']),
            'history_rows_after': len(after_f1['history'])}
        check(checks, 'collect while A old view alive uses frontier 7 and reports [7, 9]',
              f1['frontier'] == 7 and sorted(f1['views']) == [7, 9], f1)
        a_old_a1 = rec.call('finale', c_a_old, 'get', relation='accounts', key=1)
        a_old_l1 = rec.call('finale', c_a_old, 'get', relation='labels', key=1)
        a_old_scan = rec.call('finale', c_a_old, 'scan', relation='accounts',
                              lower=1, upper=5, limit=64)['rows']
        b_old_a1 = rec.call('finale', c_b_old, 'get', relation='accounts', key=1)
        check(checks, 'every valid view reads consistent rows/versions after collect',
              a_old_a1['row'] == {'balance': 100, 'note': None} and a_old_a1['version'] == 6
              and a_old_l1['row'] == {'label': 'b-next', 'weight': 9} and a_old_l1['version'] == 7
              and a_old_scan == model.scan('accounts', 1, 5, 7)
              and b_old_a1['row'] == {'balance': 10000, 'note': None}
              and b_old_a1['version'] == 9,
              (a_old_a1, a_old_l1, a_old_scan, b_old_a1))
        check(checks, "A-protected version accounts/1 seq 6 survives first collect",
              any(r[:3] == ('accounts', 1, 6) for r in after_f1['history']),
              after_f1['history'])

        # Confirm A has exited (SIGKILL + reaped); no timeout is waited for.
        a_rejoin_pid = record['pids']['a_rejoin']
        s_a2.stop(force=True)
        record['a_rejoin_rss_kib'] = s_a2.rss
        record['pids']['a_final'] = 'reaped'
        s_a2 = None
        clients.close(c_a_back)
        check(checks, 'A rejoin process confirmed exited and B still alive',
              Path(f'/proc/{a_rejoin_pid}').exists() is False
              and Path(f'/proc/{s_b.pid}').exists(), record['pids'])
        b_status_after_a = rec.call('finale', c_b_collect, 'status')
        check(checks, 'B answers immediately after peer exit',
              b_status_after_a.get('ok') is True, b_status_after_a)

        before_f2 = raw_snapshot(db)
        f2_batches = collect_until_drained(rec, 'finale', c_b_collect)
        f2 = f2_batches[-1]
        after_f2 = raw_snapshot(db)
        record['collection']['after_a_exit'] = {
            'batches': _batch_summary(f2_batches),
            'history_rows_before': len(before_f2['history']),
            'history_rows_after': len(after_f2['history']),
            'stale_a_view_rows': [v for v in after_f2['views']
                                  if v[1] == a_rejoin_pid]}
        check(checks, "A's dead view no longer blocks collection; B old view at 9 protected",
              f2['frontier'] == 9 and f2['views'] == [9]
              and not [v for v in after_f2['views'] if v[1] == a_rejoin_pid],
              (f2, after_f2['views']))
        check(checks, 'A-only-protected accounts/1 seq 6 reclaimed after A exit',
              not any(r[:3] == ('accounts', 1, 6) for r in after_f2['history'])
              and any(r[:3] == ('accounts', 1, 9) for r in after_f2['history']),
              after_f2['history'])
        b_old_a1_after = rec.call('finale', c_b_old, 'get', relation='accounts', key=1)
        check(checks, "B's own old view still reads accounts/1 = 10000 v9",
              b_old_a1_after['row'] == {'balance': 10000, 'note': None}
              and b_old_a1_after['version'] == 9, b_old_a1_after)

        # End B's old view, then collect again: unneeded versions cleared,
        # tombstone heads retained.
        rec.call('finale', c_b_old, 'abort')
        clients.close(c_b_old)
        f3_batches = collect_until_drained(rec, 'finale', c_b_collect)
        f3 = f3_batches[-1]
        final_raw = raw_snapshot(db)
        record['collection']['after_b_view_end'] = {
            'batches': _batch_summary(f3_batches),
            'raw': {'state': final_raw['state'],
                    'heads': final_raw['heads'],
                    'history': final_raw['history'],
                    'views': final_raw['views']}}
        head_seqs = {(rel, key): seq for rel, key, seq in final_raw['heads']}
        hist_index = {(rel, key, seq): body
                      for rel, key, seq, body in final_raw['history']}
        one_head_version = all(
            (rel, key, seq) in hist_index
            and sum(1 for h in final_raw['history'] if h[0] == rel and h[1] == key) == 1
            for (rel, key), seq in head_seqs.items())
        tombstone_head = hist_index.get(('accounts', 2, 2), 'missing') is None
        check(checks, 'final collect leaves exactly one head version per key',
              f3['frontier'] == 10 and f3['views'] == [] and one_head_version, f3)
        check(checks, 'tombstone head for deleted accounts/2 retained (body NULL)',
              tombstone_head, final_raw['history'])
        check(checks, 'logical counters match surviving rows and no views remain',
              final_raw['state'] == (10, len(final_raw['heads']), len(final_raw['history']))
              and final_raw['views'] == [], final_raw['state'])

        # B writes and reads back a brand-new transaction after collection.
        c_b_new = clients.get(s_b)
        rec.call('finale', c_b_new, 'begin')
        new_changes = [
            ('accounts', 100, {'balance': 7, 'note': 'after-collect'}),
            ('labels', 2, {'label': 'fresh', 'weight': 3}),
        ]
        for relation, key, body in new_changes:
            rec.call('finale', c_b_new, 'put', relation=relation, key=key, row=body)
        new_reply = rec.call('finale', c_b_new, 'commit', slot=12, step=1)
        model.commit(new_changes)
        rec.call('finale', c_b_new, 'begin')  # commit closed the write transaction
        readback = rec.call('finale', c_b_new, 'scan', relation='accounts',
                            lower=100, upper=101, limit=1)
        label_readback = rec.call('finale', c_b_new, 'get', relation='labels', key=2)
        rec.call('finale', c_b_new, 'abort')
        check(checks, 'post-collect B write commits seq 11 and reads back exactly',
              new_reply['sequence'] == 11 and readback['rows'] == [
                  dict(key=100, row={'balance': 7, 'note': 'after-collect'}, version=11)]
              and label_readback['row'] == {'label': 'fresh', 'weight': 3}
              and label_readback['version'] == 11,
              (new_reply, readback, label_readback))
        final_state = raw_snapshot(db)
        record['final_digest'] = sha256(encode(
            [final_state['state'], final_state['heads'], final_state['history'],
             final_state['receipts']]).encode()).hexdigest()
        record['final_state'] = dict(state=final_state['state'],
                                     heads=final_state['heads'],
                                     history=final_state['history'],
                                     receipts=final_state['receipts'])

        # ---- window records and timing enforcement ----------------------
        record['windows'][WINDOW_CURSOR] = rec.window(WINDOW_CURSOR)
        record['windows'][WINDOW_KILL] = rec.window(WINDOW_KILL)
        for window_name in (WINDOW_CURSOR, WINDOW_KILL):
            entries = record['windows'][window_name]
            check(checks, f'{window_name}: every recorded B request succeeded',
                  bool(entries) and all(e['ok'] for e in entries), entries)
            check(checks, f'{window_name}: no request exceeded 5 s',
                  all(e['ms'] < 5000 for e in entries),
                  max((e['ms'] for e in entries), default=0))
        record['timings'] = {
            'total_seconds': round(time.monotonic() - started, 3),
            WINDOW_CURSOR + '_ms': round(sum(e['ms'] for e in record['windows'][WINDOW_CURSOR]), 1),
            WINDOW_KILL + '_ms': round(sum(e['ms'] for e in record['windows'][WINDOW_KILL]), 1),
            WINDOW_CURSOR + '_requests': len(record['windows'][WINDOW_CURSOR]),
            WINDOW_KILL + '_requests': len(record['windows'][WINDOW_KILL]),
            'b_pid_stable': record['pids']['b'] == s_b.pid,
        }
        check(checks, 'B PID stable for the whole round',
              record['timings']['b_pid_stable'], record['pids'])
        record['passed'] = all(c['passed'] for c in checks)
    except Exception:
        record['error'] = traceback.format_exc()
        record['passed'] = False
    finally:
        clients.close_all()
        if s_a2 is not None and s_a2.pid is not None:
            try:
                s_a2.stop(force=True)
            except Exception:
                pass
        if s_a is not None and s_a.pid is not None:
            try:
                s_a.stop(force=True)
            except Exception:
                pass
        if s_b.pid is not None:
            s_b.stop(force=False)
        record['b_rss_kib'] = s_b.rss
        record['a_rss_kib'] = s_a.rss
        record['timings']['total_seconds'] = round(time.monotonic() - started, 3)
        record['windows'][WINDOW_CURSOR] = rec.window(WINDOW_CURSOR)
        record['windows'][WINDOW_KILL] = rec.window(WINDOW_KILL)
        record['passed'] = bool(record['passed']) and all(c['passed'] for c in checks)
    return record
