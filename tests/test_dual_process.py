"""Automated regression for explicitly-enabled dual-process serving.

Covers the fixed acceptance scenario (both SIGKILL points, exact fixed inputs,
cursor isolation, cross-process contention and collection), directory lock/mode
negotiation, per-process connection/frame/transaction limits, and the shared
persistent capacity budget. Everything runs over the official loopback TCP entry
points with real child ``snapshot_relations serve --shared`` processes.
"""
import tempfile
import time
import unittest
from pathlib import Path

from tools.processes import Service, rejected, transport
from tools.dual_scenario import run_acceptance_round

MODE = transport()


def _failed_checks(record):
    return [c for c in record['checks'] if not c['passed']]


@unittest.skipUnless(MODE == 'tcp', 'dual-process acceptance requires loopback TCP')
class DualProcessScenario(unittest.TestCase):
    def setUp(self):
        self._tempdirs = []

    def tearDown(self):
        for directory in self._tempdirs:
            directory.cleanup()

    def tempdir(self):
        directory = tempfile.TemporaryDirectory(prefix='sr-dual-test-')
        self._tempdirs.append(directory)
        return Path(directory.name)

    def test_fixed_scenario_after_durable_kill_and_before_durable_kill(self):
        digests = {}
        for stage in ('after_commit', 'partial_sql'):
            with self.subTest(kill_stage=stage):
                root = self.tempdir()
                record = run_acceptance_round(root / 'round', index=0, kill_stage=stage)
                if not record['passed']:
                    failures = '\n'.join(f"- {c['name']} :: {c['detail']}"
                                         for c in _failed_checks(record))
                    self.fail(f'{stage} scenario failed:\n{record.get("error")}\n{failures}')
                windows = record['windows']
                cursor_ops = [e['op'] for e in windows['A_cursor_held']]
                kill_ops = [e['op'] for e in windows['A_killed_to_rejoin']]
                self.assertGreaterEqual(len(windows['A_cursor_held']), 10)
                self.assertGreaterEqual(len(windows['A_killed_to_rejoin']), 15)
                self.assertTrue(all(e['ok'] for e in windows['A_cursor_held']))
                self.assertTrue(all(e['ok'] for e in windows['A_killed_to_rejoin']))
                for op in ('commit', 'collect', 'begin', 'scan', 'get'):
                    self.assertIn(op, cursor_ops)
                for op in ('scan', 'collect', 'commit', 'outcome'):
                    self.assertIn(op, kill_ops)
                self.assertTrue(record['timings']['b_pid_stable'])
                self.assertIsInstance(record['final_digest'], str)
                self.assertEqual(len(record['final_digest']), 64)
                self.assertLess(record['timings']['A_killed_to_rejoin_ms'], 5000)
                digests[stage] = record['final_digest']
        # Both kill points recover to the same committed state (the pre-durable
        # intent is re-issued; the post-durable reply loss is replayed).
        self.assertEqual(digests['partial_sql'], digests['after_commit'])


class DualProcessLocksAndLimits(unittest.TestCase):
    def setUp(self):
        self._tempdirs = []

    def tearDown(self):
        for directory in self._tempdirs:
            directory.cleanup()

    def tempdir(self):
        directory = tempfile.TemporaryDirectory(prefix='sr-dual-lock-')
        self._tempdirs.append(directory)
        return Path(directory.name)

    def test_existing_database_shared_pair_and_mode_contention(self):
        root = self.tempdir()
        db = root / 'data' / 'relations.sqlite'

        # An existing database created by the original exclusive entry point
        # must open directly in dual mode without migration.
        with Service(db, MODE) as original:
            with original.client() as seed:
                seed.call('begin')
                seed.call('put', relation='accounts', key=1,
                          row={'balance': 10, 'note': None})
                seed.call('commit', slot=1, step=1)

        with Service(db, MODE, shared=True) as a, Service(db, MODE, shared=True) as b:
            with a.client() as ca:
                ca.call('begin')
                self.assertEqual(ca.call('get', relation='accounts', key=1)['row'],
                                 {'balance': 10, 'note': None})
                ca.call('abort')
            with a.client() as wa:
                wa.call('begin')
                wa.call('put', relation='accounts', key=2,
                        row={'balance': 20, 'note': None})
                self.assertEqual(wa.call('commit', slot=2, step=1)['sequence'], 2)
            with b.client() as wb:
                wb.call('begin')
                wb.call('put', relation='labels', key=1,
                        row={'label': 'shared', 'weight': None})
                self.assertEqual(wb.call('commit', slot=3, step=1)['sequence'], 3)
            # Each process sees the other's committed history.
            with b.client() as rb:
                rb.call('begin')
                self.assertEqual(rb.call('get', relation='accounts', key=2)['row'],
                                 {'balance': 20, 'note': None})
                rb.call('abort')
            with a.client() as ra:
                ra.call('begin')
                self.assertEqual(ra.call('get', relation='labels', key=1)['row'],
                                 {'label': 'shared', 'weight': None})
                ra.call('abort')
            # Exclusive latecomer against a shared pair is explicitly refused.
            result = rejected(db, MODE)
            self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
            self.assertIn('DIRECTORY_BUSY', result.stderr)
            self.assertFalse((root / 'data' / 'new.db').exists())

        # Reverse direction: an exclusive holder refuses a --shared latecomer.
        with Service(db, MODE) as exclusive:
            result = rejected(db, MODE, shared=True)
            self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
            self.assertIn('DIRECTORY_BUSY', result.stderr)
            result_default = rejected(db, MODE)
            self.assertEqual(result_default.returncode, 1)
            self.assertIn('DIRECTORY_BUSY', result_default.stderr)
            with exclusive.client() as probe:
                self.assertEqual(probe.call('status')['snapshot'], 3)

        # Default exclusive startup still owns the directory after shared exit.
        with Service(db, MODE) as reopened:
            with reopened.client() as probe:
                probe.call('begin')
                self.assertEqual(probe.call('status')['snapshot'], 3)
                self.assertEqual(probe.call('get', relation='labels', key=1)['row'],
                                 {'label': 'shared', 'weight': None})
                probe.call('abort')

    def test_per_process_connection_frame_transaction_and_slot_limits(self):
        root = self.tempdir()
        db = root / 'data' / 'relations.sqlite'

        def wait_available():
            """Open a connection that the server actually accepted (slot free)."""
            deadline = time.monotonic() + 5
            last = None
            while time.monotonic() < deadline:
                probe = server.client()
                reply = probe.request('status')
                if reply.get('ok'):
                    return probe
                last = reply
                probe.close()
                time.sleep(0.05)
            raise AssertionError(f'server never accepted a new connection: {last}')

        with Service(db, MODE, shared=True) as server:
            holders = [server.client() for _ in range(8)]
            for client in holders:
                self.assertTrue(client.call('status')['ok'])
            ninth = server.client()
            busy = ninth.request('status')
            self.assertFalse(busy['ok'])
            self.assertEqual(busy['error'], 'SERVER_BUSY')
            ninth.close()
            for client in holders:
                client.close()

            frame_client = wait_available()
            try:
                framed = frame_client.raw(b'x' * 32768)
                self.assertEqual(framed['error'], 'FRAME_TOO_LARGE')
            finally:
                frame_client.close()

            tx_client = wait_available()
            try:
                tx_client.call('begin')
                for key in range(32):
                    tx_client.call('put', relation='labels', key=key,
                                   row={'label': f'l{key}', 'weight': key})
                overflow = tx_client.request('put', relation='labels', key=32,
                                             row={'label': 'x', 'weight': 1})
                self.assertEqual(overflow['error'], 'TX_CAPACITY')
                bad_slot = tx_client.request('commit', slot=33, step=1)
                self.assertEqual(bad_slot['error'], 'INVALID_INTEGER')
                tx_client.call('abort')
            finally:
                tx_client.close()

    def test_shared_persistent_capacity_budget(self):
        # Key budget shrunk in BOTH real shared processes via the test launcher.
        root = self.tempdir()
        db = root / 'key' / 'relations.sqlite'
        env = {'SR_TEST_KEY_LIMIT': '6', 'SR_TEST_VERSION_LIMIT': '1000'}
        with Service(db, MODE, shared=True, test_stage='-', extra_env=env) as a, \
                Service(db, MODE, shared=True, test_stage='-', extra_env=env) as b:
            with a.client() as ca:
                ca.call('begin')
                for key, value in ((1, 10), (2, 20), (3, 30)):
                    ca.call('put', relation='accounts', key=key,
                            row={'balance': value, 'note': None})
                ca.call('put', relation='labels', key=1,
                        row={'label': 'old', 'weight': None})
                self.assertEqual(ca.call('commit', slot=1, step=1)['sequence'], 1)
            with b.client() as cb:
                cb.call('begin')
                cb.call('put', relation='accounts', key=4,
                        row={'balance': 40, 'note': None})
                self.assertEqual(cb.call('commit', slot=2, step=1)['sequence'], 2)
            with a.client() as ca:
                ca.call('begin')
                ca.call('put', relation='accounts', key=5,
                        row={'balance': 50, 'note': None})
                self.assertEqual(ca.call('commit', slot=3, step=1)['sequence'], 3)
            with b.client() as cb:
                cb.call('begin')
                cb.call('put', relation='accounts', key=6,
                        row={'balance': 60, 'note': None})
                rejected_commit = cb.request('commit', slot=4, step=1)
                self.assertEqual(rejected_commit['error'], 'CAPACITY')
                self.assertEqual(cb.call('outcome', slot=4)['step'], 0)
                status = cb.call('status')
                self.assertEqual(status['snapshot'], 3)
                self.assertEqual(status['keys'], 6)

        # Version budget is the same shared counter across the two processes.
        root2 = self.tempdir()
        db2 = root2 / 'ver' / 'relations.sqlite'
        env2 = {'SR_TEST_KEY_LIMIT': '16384', 'SR_TEST_VERSION_LIMIT': '5'}
        with Service(db2, MODE, shared=True, test_stage='-', extra_env=env2) as a, \
                Service(db2, MODE, shared=True, test_stage='-', extra_env=env2) as b:
            with a.client() as ca:
                ca.call('begin')
                for key in (1, 2, 3):
                    ca.call('put', relation='accounts', key=key,
                            row={'balance': key, 'note': None})
                ca.call('put', relation='labels', key=1,
                        row={'label': 'old', 'weight': None})
                ca.call('commit', slot=1, step=1)  # 4 versions
            with b.client() as cb:
                cb.call('begin')
                cb.call('put', relation='accounts', key=4,
                        row={'balance': 4, 'note': None})
                cb.call('put', relation='labels', key=2,
                        row={'label': 'new', 'weight': 2})  # +2 > budget 5
                denied = cb.request('commit', slot=2, step=1)
                self.assertEqual(denied['error'], 'CAPACITY')
                self.assertEqual(cb.call('status')['versions'], 4)


if __name__ == '__main__':
    unittest.main(verbosity=2)
