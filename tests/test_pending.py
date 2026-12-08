import json
import signal
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from snapshot_relations.store import Store
from tools.processes import Service, ready_line, transport

MODE = transport()

STAGED = {'balance': 777, 'note': 'pending'}
REVIEW = [dict(relation='accounts', key=990001), dict(relation='labels', key=7),
          dict(relation='accounts', key=0)]
FROZEN = [dict(relation='accounts', key=990001, row=STAGED, version=None),
          dict(relation='labels', key=7, row=None, version=None),
          dict(relation='accounts', key=0, row={'balance': 1, 'note': None}, version=1)]


def account(balance, note=None):
    return {'balance': balance, 'note': note}


class PendingApproval(unittest.TestCase):
    def setUp(self):
        directory = self.enterContext(tempfile.TemporaryDirectory(prefix='sr-pending-'))
        self.db = Path(directory) / 'db'

    def service(self, **options):
        return self.enterContext(Service(self.db, MODE, **options))

    def load(self, client):
        """Slot 1 step 1: accounts 0..31 with balance 1 and empty note."""
        client.call('begin')
        for key in range(32):
            client.call('put', relation='accounts', key=key, row=account(1))
        self.assertEqual(client.call('commit', slot=1, step=1)['sequence'], 1)

    def suspend(self, client):
        """Stage the import and hand it over at slot 1 step 2; returns the token."""
        client.call('begin')
        client.call('put', relation='accounts', key=990001, row=STAGED)
        client.call('delete', relation='labels', key=7)
        reply = client.call('suspend', slot=1, step=2, review=REVIEW)
        self.assertEqual((reply['slot'], reply['step']), (1, 2))
        return reply['token']

    def test_handover_online_progress(self):
        service = self.service()
        with service.client() as loader:
            self.load(loader)
        with service.client() as importer:
            token = self.suspend(importer)
            # The importer may disconnect right after the suspend acknowledgement.
        with service.client() as observer, service.client() as worker, \
                service.client() as maintenance:
            record = observer.call('pending')['pending']
            self.assertIsNotNone(record)
            self.assertEqual((record['slot'], record['step'], record['token']), (1, 2, token))
            self.assertEqual(record['review'], FROZEN)
            # The occupied slot cannot be advanced by ordinary requests; others can.
            worker.call('begin')
            worker.call('put', relation='accounts', key=40, row=account(9))
            self.assertEqual(worker.request('commit', slot=1, step=2)['error'], 'SLOT_PENDING')
            worker.call('begin')
            worker.call('put', relation='accounts', key=40, row=account(9))
            self.assertEqual(worker.request('commit', slot=1, step=3)['error'], 'INVALID_STEP')
            # 64 ordinary commits on slot 2, balances equal to slot step + 1.
            events = []
            for step in range(1, 65):
                worker.call('begin')
                for key in range(32 * (step - 1), 32 * step):
                    worker.call('put', relation='accounts', key=key, row=account(step + 1))
                reply = worker.call('commit', slot=2, step=step)
                self.assertFalse(reply['replayed'])
                events.append(reply['sequence'])
            self.assertEqual(events, list(range(2, 66)))
            # Maintenance completes at least one full collection traversal meanwhile.
            batches = 0
            while True:
                collected = maintenance.call('collect')
                batches += 1
                if collected['cursor'] is None:
                    break
            self.assertGreater(batches, 1)
            self.assertIsNotNone(observer.call('pending')['pending'])
            # Ordinary readers see updated accounts but never the staged account.
            observer.call('begin')
            self.assertEqual(observer.call('get', relation='accounts', key=0)['row'], account(2))
            self.assertIsNone(observer.call('get', relation='accounts', key=990001)['row'])
            observer.call('abort')
        self.assertEqual(service.stop(force=True), -signal.SIGKILL)
        service = self.service()
        with service.client() as approver:
            # After a SIGKILL restart the frozen review matches suspend-time reads.
            record = approver.call('pending')['pending']
            self.assertIsNotNone(record)
            self.assertEqual(record['token'], token)
            self.assertEqual(record['review'], FROZEN)
            self.assertEqual(approver.request('approve', token='0' * 32)['error'],
                             'PENDING_MISMATCH')
            reply = approver.call('approve', token=token)
            self.assertEqual((reply['sequence'], reply['replayed']), (66, False))
            self.assertEqual((reply['slot'], reply['step']), (1, 2))
            # Both relations share one sequence; readers see all or nothing.
            approver.call('begin')
            got = approver.call('get', relation='accounts', key=990001)
            self.assertEqual((got['row'], got['version']), (STAGED, 66))
            self.assertIsNone(approver.call('get', relation='labels', key=7)['row'])
            self.assertEqual(approver.call('get', relation='accounts', key=0)['row'], account(2))
            approver.call('abort')
            receipt = approver.call('outcome', slot=1)
            self.assertEqual((receipt['step'], receipt['sequence']), (2, 66))
            receipt = approver.call('outcome', slot=2)
            self.assertEqual((receipt['step'], receipt['sequence']), (64, 65))
            replay = approver.call('approve', token=token)
            self.assertEqual((replay['sequence'], replay['replayed']), (66, True))
            self.assertEqual(approver.call('status')['snapshot'], 66)
            self.assertIsNone(approver.call('pending')['pending'])

    def test_approve_conflict_write_back_and_slot_reuse(self):
        service = self.service()
        with service.client() as loader:
            self.load(loader)
        with service.client() as importer:
            token = self.suspend(importer)
        with service.client() as client:
            # An ordinary transaction modifies a pending write key after the snapshot.
            client.call('begin')
            client.call('put', relation='accounts', key=990001, row=account(5))
            self.assertEqual(client.call('commit', slot=2, step=1)['sequence'], 2)
            # Writing back the identical staged value still counts as a change.
            client.call('begin')
            client.call('put', relation='accounts', key=990001, row=STAGED)
            self.assertEqual(client.call('commit', slot=2, step=2)['sequence'], 3)
            # Reclaiming the superseded versions does not lift the conflict either.
            while client.call('collect')['cursor'] is not None:
                pass
            self.assertEqual(client.request('approve', token=token)['error'], 'WRITE_CONFLICT')
            # The conflict closes the pending transaction without publishing staged writes.
            self.assertIsNone(client.call('pending')['pending'])
            client.call('begin')
            self.assertEqual(client.call('get', relation='accounts', key=990001)['row'], STAGED)
            self.assertIsNone(client.call('get', relation='labels', key=7)['row'])
            client.call('abort')
            # The slot accepts a new transaction at the same uncommitted step.
            client.call('begin')
            client.call('put', relation='accounts', key=50, row=account(8))
            self.assertEqual(client.call('commit', slot=1, step=2)['sequence'], 4)

    def test_abandon_and_stale_token_isolation(self):
        service = self.service()
        with service.client() as loader:
            self.load(loader)
        with service.client() as importer:
            token = self.suspend(importer)
        with service.client() as client:
            self.assertEqual(client.request('abandon', token='0' * 32)['error'],
                             'PENDING_MISMATCH')
            self.assertEqual(client.request('approve', token='0' * 32)['error'],
                             'PENDING_MISMATCH')
            client.call('abandon', token=token)
            self.assertIsNone(client.call('pending')['pending'])
            self.assertEqual(client.request('abandon', token=token)['error'], 'NO_PENDING')
            self.assertEqual(client.request('approve', token=token)['error'], 'NO_PENDING')
            # Staged content was not published and the slot can start over at step 2.
            client.call('begin')
            self.assertIsNone(client.call('get', relation='accounts', key=990001)['row'])
            client.call('put', relation='labels', key=9, row={'label': 'x', 'weight': None})
            newer = client.call('suspend', slot=1, step=2, review=[])['token']
            # Requests for the abandoned transaction cannot touch the newer one.
            self.assertEqual(client.request('approve', token=token)['error'], 'PENDING_MISMATCH')
            self.assertEqual(client.request('abandon', token=token)['error'], 'PENDING_MISMATCH')
            record = client.call('pending')['pending']
            self.assertEqual(record['token'], newer)
            self.assertEqual(client.call('approve', token=newer)['sequence'], 2)
            client.call('begin')
            self.assertEqual(client.call('get', relation='labels', key=9)['row'],
                             {'label': 'x', 'weight': None})
            client.call('abort')

    def test_suspend_validation_and_slot_protection(self):
        service = self.service()
        with service.client() as loader:
            self.load(loader)
        with service.client() as client:
            self.assertEqual(client.request('approve', token='0' * 32)['error'], 'NO_PENDING')
            self.assertEqual(client.request('abandon', token='0' * 32)['error'], 'NO_PENDING')
            self.assertEqual(client.request('approve', token='x')['error'], 'INVALID_TOKEN')
            self.assertEqual(client.request('suspend', slot=1, step=2, review=[])['error'],
                             'NO_TRANSACTION')
            client.call('begin')
            self.assertEqual(client.request('suspend', slot=1, step=2, review=[])['error'],
                             'EMPTY_WRITE_SET')
            # Entering suspend processing ends the transaction even on failure.
            self.assertEqual(client.request('get', relation='accounts', key=0)['error'],
                             'NO_TRANSACTION')
            client.call('begin')
            client.call('put', relation='accounts', key=1, row=account(2))
            for slot, step in ((0, 2), (33, 2), (1, 0)):
                self.assertEqual(client.request('suspend', slot=slot, step=step,
                                                review=[])['error'], 'INVALID_INTEGER')
            bad_reviews = (
                'x', [1], [{'relation': 'accounts'}], [{'relation': 'accounts', 'key': 1, 'x': 1}],
                [dict(relation='accounts', key=1)] * 2,
                [dict(relation='accounts', key=key) for key in range(33)],
            )
            for review in bad_reviews:
                self.assertEqual(client.request('suspend', slot=1, step=2,
                                                review=review)['error'], 'INVALID_REVIEW')
            self.assertEqual(client.request('suspend', slot=1, step=2,
                                            review=[dict(relation='bogus', key=1)])['error'],
                             'INVALID_RELATION')
            self.assertEqual(client.request('suspend', slot=1, step=2,
                                            review=[dict(relation='accounts', key='1')])['error'],
                             'INVALID_INTEGER')
            # Field validation leaves the transaction alive; store checks end it.
            self.assertEqual(client.request('suspend', slot=1, step=1, review=[])['error'],
                             'INVALID_STEP')
            client.call('begin')
            client.call('put', relation='accounts', key=1, row=account(2))
            self.assertEqual(client.request('suspend', slot=1, step=3, review=[])['error'],
                             'INVALID_STEP')
            client.call('begin')
            client.call('put', relation='accounts', key=1, row=account(2))
            first = client.call('suspend', slot=1, step=2, review=REVIEW)['token']
            client.call('begin')
            client.call('put', relation='accounts', key=2, row=account(3))
            self.assertEqual(client.request('suspend', slot=2, step=1, review=[])['error'],
                             'PENDING_EXISTS')
            # A replay on the occupied slot is confirmed without advancing it.
            client.call('begin')
            for key in range(32):
                client.call('put', relation='accounts', key=key, row=account(1))
            replay = client.call('commit', slot=1, step=1)
            self.assertTrue(replay['replayed'])
            self.assertEqual(replay['sequence'], 1)
            client.call('abandon', token=first)

    def test_approve_capacity_keeps_pending(self):
        store = Store(self.db)
        from snapshot_relations.service import Session
        with store.connection() as db:
            session = Session(store, db)

            def request(op, **fields):
                return session.request(json.dumps(dict(op=op, **fields)).encode())

            def commit(op_fields, slot, step):
                request('begin')
                for relation, key, body in op_fields:
                    request('put', relation=relation, key=key, row=body)
                return request('commit', slot=slot, step=step)

            with patch('snapshot_relations.store.KEY_LIMIT', 8), \
                    patch('snapshot_relations.store.VERSION_LIMIT', 8):
                commit([('accounts', 3, account(1))], 1, 1)
                for step in range(1, 4):
                    commit([('accounts', 1, account(step)), ('accounts', 2, account(step))],
                           2, step)
                self.assertEqual(request('status')['versions'], 7)
                request('begin')
                request('put', relation='accounts', key=10, row=STAGED)
                request('delete', relation='labels', key=5)
                reply = request('suspend', slot=1, step=2,
                                review=[dict(relation='accounts', key=10),
                                        dict(relation='labels', key=5),
                                        dict(relation='accounts', key=3)])
                token = reply['token']
                # No version quota for the approval: CAPACITY keeps it reviewable.
                with self.assertRaisesRegex(Exception, 'CAPACITY'):
                    request('approve', token=token)
                record = request('pending')['pending']
                self.assertEqual(record['token'], token)
                self.assertEqual(len(record['review']), 3)
                self.assertEqual(request('status')['snapshot'], 4)
                self.assertEqual(request('outcome', slot=1)['step'], 1)
                request('abandon', token=token)
                self.assertEqual(request('collect')['deleted'], 4)
                self.assertEqual(request('status')['versions'], 3)
                # After abandon and collection the slot completes an ordinary step 2.
                reply = commit([('accounts', 10, account(1))], 1, 2)
                self.assertEqual(reply['sequence'], 5)

    def test_sigkill_suspend_boundaries(self):
        for stage in ('suspend_partial', 'suspend_durable'):
            with self.subTest(stage=stage), tempfile.TemporaryDirectory() as directory:
                db = Path(directory) / 'db'
                with Service(db, MODE, test_stage=stage) as service:
                    with service.client() as loader:
                        self.load(loader)
                    with service.client() as importer:
                        importer.call('begin')
                        importer.call('put', relation='accounts', key=990001, row=STAGED)
                        importer.call('delete', relation='labels', key=7)
                        command = json.dumps(dict(op='suspend', slot=1, step=2,
                                                  review=REVIEW)).encode() + b'\n'
                        if importer.socket:
                            importer.socket.sendall(command)
                        else:
                            importer.writer.write(command)
                        self.assertEqual(ready_line(service.fd, stage)['barrier'], stage)
                        self.assertEqual(service.stop(force=True), -signal.SIGKILL)
                        self.assertEqual(importer.replies.readline(), b'')
                durable = stage == 'suspend_durable'
                with Service(db, MODE) as restarted, restarted.client() as probe:
                    record = probe.call('pending')['pending']
                    if not durable:
                        # A suspend that never became durable cannot be taken over.
                        self.assertIsNone(record)
                        probe.call('begin')
                        probe.call('put', relation='accounts', key=60, row=account(3))
                        self.assertEqual(probe.call('commit', slot=1, step=2)['sequence'], 2)
                    else:
                        self.assertEqual(record['review'], FROZEN)
                        reply = probe.call('approve', token=record['token'])
                        self.assertEqual(reply['sequence'], 2)
                        probe.call('begin')
                        got = probe.call('get', relation='accounts', key=990001)
                        self.assertEqual((got['row'], got['version']), (STAGED, 2))
                        probe.call('abort')

    def test_sigkill_approve_boundaries(self):
        for stage in ('approve_partial', 'approve_durable'):
            with self.subTest(stage=stage), tempfile.TemporaryDirectory() as directory:
                db = Path(directory) / 'db'
                with Service(db, MODE, test_stage=stage) as service:
                    with service.client() as loader:
                        self.load(loader)
                    with service.client() as importer:
                        token = self.suspend(importer)
                    with service.client() as approver:
                        command = json.dumps(dict(op='approve', token=token)).encode() + b'\n'
                        if approver.socket:
                            approver.socket.sendall(command)
                        else:
                            approver.writer.write(command)
                        self.assertEqual(ready_line(service.fd, stage)['barrier'], stage)
                        self.assertEqual(service.stop(force=True), -signal.SIGKILL)
                        self.assertEqual(approver.replies.readline(), b'')
                durable = stage == 'approve_durable'
                with Service(db, MODE) as restarted, restarted.client() as probe:
                    record = probe.call('pending')['pending']
                    if not durable:
                        # The approval never took effect: still pending, nothing advanced.
                        self.assertIsNotNone(record)
                        self.assertEqual(probe.call('outcome', slot=1)['step'], 1)
                        probe.call('begin')
                        self.assertIsNone(probe.call('get', relation='accounts',
                                                     key=990001)['row'])
                        probe.call('abort')
                        reply = probe.call('approve', token=token)
                        self.assertEqual((reply['sequence'], reply['replayed']), (2, False))
                    else:
                        self.assertIsNone(record)
                        self.assertEqual(probe.call('outcome', slot=1)['step'], 2)
                        probe.call('begin')
                        got = probe.call('get', relation='accounts', key=990001)
                        self.assertEqual((got['row'], got['version']), (STAGED, 2))
                        self.assertIsNone(probe.call('get', relation='labels', key=7)['row'])
                        self.assertEqual(probe.call('get', relation='accounts', key=0)['row'],
                                         account(1))
                        probe.call('abort')
                        # Resending the approval confirms the sequence without a second write.
                        before = probe.call('status')
                        replay = probe.call('approve', token=token)
                        self.assertEqual((replay['sequence'], replay['replayed']), (2, True))
                        after = probe.call('status')
                        self.assertEqual((before['snapshot'], before['versions']),
                                         (after['snapshot'], after['versions']))

    def test_frozen_staged_delete_and_tombstone_conflict(self):
        service = self.service()
        with service.client() as loader:
            self.load(loader)
            loader.call('begin')
            loader.call('put', relation='labels', key=7, row={'label': 'old', 'weight': 3})
            self.assertEqual(loader.call('commit', slot=3, step=1)['sequence'], 2)
        with service.client() as importer:
            importer.call('begin')
            importer.call('delete', relation='labels', key=7)
            token = importer.call('suspend', slot=1, step=2,
                                  review=[dict(relation='labels', key=7)])['token']
        with service.client() as client:
            # A staged deletion of an existing row freezes as a missing row.
            record = client.call('pending')['pending']
            self.assertEqual(record['review'],
                             [dict(relation='labels', key=7, row=None, version=None)])
            # An ordinary tombstone over a pending write key conflicts, even reclaimed.
            client.call('begin')
            client.call('delete', relation='labels', key=7)
            self.assertEqual(client.call('commit', slot=2, step=1)['sequence'], 3)
            while client.call('collect')['cursor'] is not None:
                pass
            self.assertEqual(client.request('approve', token=token)['error'], 'WRITE_CONFLICT')
            self.assertIsNone(client.call('pending')['pending'])

    def test_existing_directory_without_pending_table(self):
        service = self.service()
        with service.client() as client:
            self.load(client)
        service.stop()
        # Simulate a directory written before pending approval existed.
        with sqlite3.connect(self.db) as db:
            db.execute('DROP TABLE pending')
        service = self.service()
        with service.client() as client:
            self.assertEqual(client.call('outcome', slot=1)['step'], 1)
            client.call('begin')
            self.assertEqual(client.call('get', relation='accounts', key=0)['row'], account(1))
            client.call('abort')
        with service.client() as importer:
            token = self.suspend(importer)
        with service.client() as client:
            self.assertEqual(client.call('pending')['pending']['token'], token)
            client.call('abandon', token=token)
