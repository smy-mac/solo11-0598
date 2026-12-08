import json
import signal
import sqlite3
import subprocess
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from snapshot_relations.store import MAX_INT, MIN_KEY, Store
from tools.processes import CLI, Service, ready_line, rejected, transport
from tools.workload import History, Worker, pages, row, write

MODE = transport()


def put(client, key, value, relation='accounts'):
    return client.call('put', relation=relation, key=key, row=row(relation, value))


class Transactions(unittest.TestCase):
    def setUp(self):
        directory = self.enterContext(tempfile.TemporaryDirectory(prefix='sr-test-'))
        self.db = Path(directory) / 'db'

    def service(self, **options):
        return self.enterContext(Service(self.db, MODE, **options))

    def test_protocol_overlay_and_range_edges(self):
        service = self.service()
        with service.client() as client:
            self.assertEqual(client.raw(b'{"op":"begin","op":"abort"}\n')['error'], 'INVALID_JSON')
            self.assertEqual(client.request('get', relation='accounts', key=0)['error'], 'NO_TRANSACTION')
            changes = [('accounts', key, row('accounts', 1)) for key in (MIN_KEY, 0, 1, MAX_INT)]
            write(client, changes, 1, 1)
            client.call('begin')
            spec = dict(relation='accounts', lower=MIN_KEY, upper=None, limit=1)
            first = client.call('scan', **spec)
            self.assertEqual(first['rows'][0]['key'], MIN_KEY)
            self.assertIsNone(first['rows'][0]['row']['note'])
            self.assertEqual(client.request('scan', **(spec | {'upper': MAX_INT}),
                                            cursor=first['cursor'])['error'], 'INVALID_CURSOR')
            client.call('delete', relation='accounts', key=0)
            put(client, -1, 2)
            put(client, -1, 3)
            self.assertEqual(client.call('get', relation='accounts', key=-1)['row'], row('accounts', 3))
            self.assertIsNone(client.call('get', relation='accounts', key=0)['row'])
            self.assertEqual(client.request('scan', **spec, cursor=first['cursor'])['error'], 'INVALID_CURSOR')
            rows = client.call('scan', **(spec | {'limit': 64}))['rows']
            self.assertEqual([r['key'] for r in rows], [MIN_KEY, -1, 1, MAX_INT])
            self.assertIsNone(rows[1]['version'])
            self.assertEqual(client.request('put', relation='accounts', key=True,
                                            row=row('accounts', 1))['error'], 'INVALID_INTEGER')
            for note in ('界' * 43, '\ud800', 123):
                self.assertEqual(client.request('put', relation='accounts', key=2,
                                                row={'balance': 2, 'note': note})['error'], 'INVALID_TEXT')
            client.call('abort')
            client.call('begin')
            self.assertEqual(client.request('scan', **spec, cursor=first['cursor'])['error'], 'INVALID_CURSOR')
            self.assertIsNone(client.call('commit')['sequence'])
            self.assertEqual(client.call('status')['snapshot'], 1)
            self.assertEqual(client.raw(b'x' * 32768)['error'], 'FRAME_TOO_LARGE')

    def test_atomic_conflicts_independent_keys_and_receipts(self):
        service = self.service()
        with service.client() as a, service.client() as b:
            a.call('begin')
            b.call('begin')
            a.call('delete', relation='accounts', key=7)
            put(b, 7, 1)
            put(b, 9, 1, 'labels')
            a.call('commit', slot=1, step=1)
            self.assertEqual(b.request('commit', slot=2, step=1)['error'], 'WRITE_CONFLICT')
            self.assertEqual(b.call('outcome', slot=2)['step'], 0)
            a.call('begin')
            b.call('begin')
            put(a, 7, 15)
            put(b, 9, 20, 'labels')
            self.assertIsNone(b.call('get', relation='accounts', key=7)['row'])
            self.assertIsNone(b.call('get', relation='labels', key=8)['row'])
            self.assertEqual(a.call('commit', slot=1, step=2)['sequence'], 2)
            self.assertEqual(b.call('commit', slot=2, step=1)['sequence'], 3)
            a.call('begin')
            put(a, 7, 15)
            self.assertTrue(a.call('commit', slot=1, step=2)['replayed'])
            for step, error in ((2, 'STEP_MISMATCH'), (1, 'INVALID_STEP'), (4, 'INVALID_STEP')):
                a.call('begin')
                put(a, 7, 16)
                self.assertEqual(a.request('commit', slot=1, step=step)['error'], error)
            self.assertEqual(a.call('status')['snapshot'], 3)

    def test_collection_with_independent_readers(self):
        service = self.service()
        with service.client() as writer:
            history = History()
            changes = [('accounts', key, row('accounts', key)) for key in range(1, 43, 2)]
            history.apply(changes, write(writer, changes, 1, 1)[0])
            old = Worker(service.next_endpoint())
            self.addCleanup(old.close)
            middle = Worker(service.next_endpoint())
            self.addCleanup(middle.close)
            spec = ('accounts', 0, 44)
            old.send('first', range=spec)
            first = old.result('old initial page')
            changes = [('accounts', 34, row('accounts', 10)), ('accounts', 35, row('accounts', 20)),
                       ('accounts', 37, None), ('labels', 5, row('labels', 30))]
            history.apply(changes, write(writer, changes, 1, 2)[0])
            middle.send('first', range=spec)
            second = middle.result('middle initial page')
            changes = [('accounts', 35, row('accounts', 40)), ('accounts', 39, None)]
            history.apply(changes, write(writer, changes, 1, 3)[0])
            collected = writer.call('collect')
            self.assertEqual(collected['views'], [1, 2])
            self.assertEqual(collected['deleted'], 0)
            middle.send('rest')
            self.assertEqual(second[1] + middle.result('middle remaining')[0], history.range(*spec, 2))
            middle.send('finish')
            middle.result('middle release')
            self.assertEqual(writer.call('collect')['frontier'], 1)
            old.send('rest')
            self.assertEqual(first[1] + old.result('old remaining')[0], history.range(*spec, 1))
            old.send('finish')
            old.result('old release')
            before = writer.call('status')['versions']
            self.assertEqual(writer.call('collect')['deleted'], 4)
            self.assertEqual(writer.call('status')['versions'], before - 4)
            writer.call('begin')
            self.assertEqual(pages(writer, spec)[0], history.range(*spec, 3))
            self.assertEqual(writer.call('get', relation='labels', key=5)['version'], 2)

    def test_expiry_disconnect_directory_lock_and_cli(self):
        service = self.service(lifetime=.3)
        with service.client() as observer:
            with service.client() as other:
                other.call('begin')
                put(other, 1, 2)
                self.assertEqual(observer.call('status')['views'], [0])
            deadline = time.monotonic() + 2
            while observer.call('status')['views'] and time.monotonic() < deadline:
                time.sleep(.01)
            self.assertEqual(observer.call('status')['views'], [])
            with service.client() as other:
                other.call('begin')
                time.sleep(.35)
                stream = other.replies
                self.assertEqual(json.loads(stream.readline())['error'], 'TX_EXPIRED')
                self.assertEqual(observer.call('status')['views'], [])
            result = rejected(self.db.with_name('other.db'), MODE)
            self.assertIn('DIRECTORY_BUSY', result.stderr)
            self.assertFalse(self.db.with_name('other.db').exists())
            if MODE == 'tcp':
                result = subprocess.run(CLI + ['client', '--port', str(service.endpoint['port'])],
                                        input='{"op":"begin"}\n{"op":"abort"}\n', text=True,
                                        capture_output=True, check=True, timeout=5)
                self.assertEqual([json.loads(line)['ok'] for line in result.stdout.splitlines()], [True, True])

    def test_capacity_and_bounded_collection(self):
        # Lower persistent budgets in a core test to exercise exact boundaries cheaply.
        store = Store(self.db)
        from snapshot_relations.service import Session
        with store.connection() as db:
            session = Session(store, db)

            def request(op, **fields):
                return session.request(json.dumps(dict(op=op, **fields)).encode())

            with patch('snapshot_relations.store.KEY_LIMIT', 1), patch('snapshot_relations.store.VERSION_LIMIT', 2):
                for step in (1, 2):
                    request('begin')
                    request('delete', relation='accounts', key=1)
                    request('commit', slot=1, step=step)
                request('begin')
                request('delete', relation='accounts', key=1)
                with self.assertRaisesRegex(Exception, 'CAPACITY'):
                    request('commit', slot=1, step=3)
                self.assertEqual(request('collect')['deleted'], 1)
                request('begin')
                request('delete', relation='accounts', key=2)
                with self.assertRaisesRegex(Exception, 'CAPACITY'):
                    request('commit', slot=1, step=3)
                self.assertEqual(request('status')['snapshot'], 2)
            request('begin')
            for key in range(32):
                request('delete', relation='labels', key=key)
            with self.assertRaisesRegex(Exception, 'TX_CAPACITY'):
                request('delete', relation='labels', key=32)
            request('abort')
            for step in range(3, 263):
                request('begin')
                request('delete', relation='accounts', key=1)
                request('commit', slot=1, step=step)
            self.assertEqual(request('collect')['deleted'], 256)
            self.assertEqual(request('collect')['deleted'], 4)
            self.assertEqual(request('collect')['deleted'], 0)

    def test_sigkill_before_and_after_commit(self):
        initial = [('accounts', 1, row('accounts', 15))]
        with Service(self.db, MODE) as service, service.client() as client:
            self.assertEqual(write(client, initial, 1, 1)[0], 1)
        for stage in ('partial_sql', 'after_commit'):
            with self.subTest(stage=stage), Service(self.db, MODE, test_stage=stage) as service:
                with service.client() as old, service.client() as client:
                    old.call('begin')
                    client.call('begin')
                    put(client, 2, 2)
                    put(client, 2, 3, 'labels')
                    command = b'{"op":"commit","slot":1,"step":2}\n'
                    if client.socket:
                        client.socket.sendall(command)
                    else:
                        client.writer.write(command)
                    self.assertEqual(ready_line(service.fd, stage)['barrier'], stage)
                    self.assertEqual(service.stop(force=True), -signal.SIGKILL)
                    self.assertEqual(client.replies.readline(), b'')
                    self.assertEqual(old.replies.readline(), b'')
                durable = stage == 'after_commit'
                with Service(self.db, MODE) as restarted, restarted.client() as probe:
                    state = probe.call('status')
                    self.assertEqual(state['views'], [])
                    self.assertEqual(state['snapshot'], 1 + durable)
                    receipt = probe.call('outcome', slot=1)
                    self.assertEqual((receipt['step'], receipt['sequence']), (1 + durable,) * 2)
                    probe.call('begin')
                    for relation, value in [('accounts', 2), ('labels', 3)]:
                        result = probe.call('get', relation=relation, key=2)
                        self.assertEqual(result['row'], row(relation, value) if durable else None)
                        self.assertEqual(result['version'], 2 if durable else None)
                    self.assertEqual(probe.call('get', relation='accounts', key=1)['row'], initial[0][2])
                    if durable:
                        put(probe, 2, 2)
                        put(probe, 2, 3, 'labels')
                        self.assertTrue(probe.call('commit', slot=1, step=2)['replayed'])
                        self.assertEqual(probe.call('status')['snapshot'], 2)

    def test_refuses_damage_and_incompatible_format(self):
        for kind in ('damaged', 'foreign'):
            with tempfile.TemporaryDirectory() as directory:
                path = Path(directory) / 'db'
                if kind == 'foreign':
                    with sqlite3.connect(path) as db:
                        db.execute('CREATE TABLE foreign_data(value)')
                    db.close()
                else:
                    path.write_bytes(b'not a sqlite header' * 200)
                before = path.read_bytes()
                result = rejected(path, MODE)
                self.assertEqual(result.returncode, 1)
                self.assertIn('INCOMPATIBLE_FORMAT' if kind == 'foreign' else 'not a database', result.stderr)
                self.assertEqual(path.read_bytes(), before)
