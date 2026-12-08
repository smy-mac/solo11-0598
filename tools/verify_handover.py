"""Pending-approval handover verification: online progress and capacity trials.

Each round uses fresh data directories and the three client roles (importer,
slot-2 writer, maintenance) plus observer and approver clients. Round 0 is the
warmup; rounds 1..3 are measured. Inputs are fully deterministic.
"""
import json
import platform
import signal
import sqlite3
import sys
import tempfile
import time
import traceback
from contextlib import contextmanager
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from snapshot_relations.store import VERSION_LIMIT
from tools.processes import Service, transport
from tools.workload import digest, require


@contextmanager
def deadline(seconds, phase):
    def expired(*_):
        raise TimeoutError(phase)

    previous = signal.signal(signal.SIGALRM, expired)
    signal.alarm(seconds)
    try:
        yield
    finally:
        signal.alarm(0)
        signal.signal(signal.SIGALRM, previous)

STAGED = {'balance': 777, 'note': 'pending'}
REVIEW = [dict(relation='accounts', key=990001), dict(relation='labels', key=7),
          dict(relation='accounts', key=0)]
FROZEN = [dict(relation='accounts', key=990001, row=STAGED, version=None),
          dict(relation='labels', key=7, row=None, version=None),
          dict(relation='accounts', key=0, row={'balance': 1, 'note': None}, version=1)]
ONLINE_COMMITS = 64
CAPACITY_COMMITS = 2047
SPAN = 4096


def account(balance):
    return {'balance': balance, 'note': None}


def load(client):
    client.call('begin')
    for key in range(32):
        client.call('put', relation='accounts', key=key, row=account(1))
    reply = client.call('commit', slot=1, step=1)
    require(reply['sequence'] == 1 and not reply['replayed'], ('load', reply))


def suspend(client):
    client.call('begin')
    client.call('put', relation='accounts', key=990001, row=STAGED)
    client.call('delete', relation='labels', key=7)
    reply = client.call('suspend', slot=1, step=2, review=REVIEW)
    require(reply['ok'] and reply['token'], ('suspend', reply))
    return reply['token']


def overwrite(client, step):
    """One slot-2 commit: 32 accounts in key order, balance = slot step + 1."""
    first = 32 * (step - 1) % SPAN
    client.call('begin')
    for key in range(first, first + 32):
        client.call('put', relation='accounts', key=key, row=account(step + 1))
    reply = client.call('commit', slot=2, step=step)
    require(not reply['replayed'], ('replayed commit', step))
    return reply['sequence']


def traversal(client):
    batches = deleted = 0
    while True:
        reply = client.call('collect')
        batches += 1
        deleted += reply['deleted']
        if reply['cursor'] is None:
            return batches, deleted


def online_trial(db, mode, events):
    with Service(db, mode) as service:
        with service.client() as loader:
            load(loader)
        with service.client() as importer:
            token = suspend(importer)
        with service.client() as worker, service.client() as maintenance, \
                service.client() as observer:
            record = observer.call('pending')['pending']
            require(record is not None and record['token'] == token
                    and (record['slot'], record['step']) == (1, 2)
                    and record['review'] == FROZEN, ('pending record', record))
            for step in range(1, ONLINE_COMMITS + 1):
                sequence = overwrite(worker, step)
                require(sequence == step + 1, ('sequence', step, sequence))
                events.append(['commit', step, sequence])
            batches, deleted = traversal(maintenance)
            events.append(['collect', batches, deleted])
            require(observer.call('pending')['pending'] is not None, 'pending lost under load')
            observer.call('begin')
            got = observer.call('get', relation='accounts', key=0)
            require(got['row'] == account(2) and got['version'] == 2, ('account 0', got))
            require(observer.call('get', relation='accounts', key=990001)['row'] is None,
                    'staged account visible before approval')
            observer.call('abort')
        require(service.stop(force=True) == -signal.SIGKILL, 'kill before approval')
    with Service(db, mode) as service, service.client() as approver:
        record = approver.call('pending')['pending']
        require(record is not None and record['token'] == token
                and record['review'] == FROZEN, ('recovered pending', record))
        reply = approver.call('approve', token=token)
        require(reply['sequence'] == ONLINE_COMMITS + 2 and not reply['replayed'],
                ('approve', reply))
        events.append(['approve', reply['sequence']])
        approver.call('begin')
        got = approver.call('get', relation='accounts', key=990001)
        require(got['row'] == STAGED and got['version'] == reply['sequence'],
                ('approved account', got))
        require(approver.call('get', relation='labels', key=7)['row'] is None,
                'staged label delete missing')
        approver.call('abort')
        receipt = approver.call('outcome', slot=1)
        require((receipt['step'], receipt['sequence']) == (2, reply['sequence']),
                ('slot 1 receipt', receipt))


def conflict_trial(db, mode, events):
    with Service(db, mode) as service:
        with service.client() as loader:
            load(loader)
        with service.client() as importer:
            token = suspend(importer)
        with service.client() as client:
            client.call('begin')
            client.call('put', relation='accounts', key=990001, row=account(9))
            reply = client.call('commit', slot=2, step=1)
            events.append(['ordinary-commit', reply['sequence']])
            reply = client.request('approve', token=token)
            require(reply['error'] == 'WRITE_CONFLICT', ('expected conflict', reply))
            events.append(['conflict'])
            client.call('begin')
            got = client.call('get', relation='accounts', key=990001)
            require(got['row'] == account(9) and got['version'] == 2,
                    ('ordinary modification retained', got))
            require(client.call('get', relation='labels', key=7)['row'] is None,
                    'staged delete published')
            client.call('abort')


def capacity_trial(db, mode, events):
    with Service(db, mode) as service:
        with service.client() as loader:
            load(loader)
        with service.client() as importer:
            token = suspend(importer)
        with service.client() as worker, service.client() as observer:
            for step in range(1, CAPACITY_COMMITS + 1):
                sequence = overwrite(worker, step)
                require(sequence == step + 1, ('capacity sequence', step, sequence))
                if step % 256 == 0 or step == CAPACITY_COMMITS:
                    versions = observer.call('status')['versions']
                    require(versions == 32 + 32 * step <= VERSION_LIMIT,
                            ('version budget', step, versions))
            events.append(['capacity-commits', CAPACITY_COMMITS, sequence])
            require(observer.call('status')['versions'] == VERSION_LIMIT, 'budget not filled')
        require(service.stop(force=True) == -signal.SIGKILL, 'kill at full budget')
    with Service(db, mode) as service:
        with service.client() as maintenance, service.client() as approver:
            frontier = approver.call('status')['snapshot']
            require(frontier == CAPACITY_COMMITS + 1, ('recovered frontier', frontier))
            batches, deleted = traversal(maintenance)
            events.append(['capacity-collect', batches, deleted])
            record = approver.call('pending')['pending']
            require(record is not None and record['token'] == token
                    and record['review'] == FROZEN, ('capacity review', record))
            versions = approver.call('status')['versions']
            require(versions + 2 <= VERSION_LIMIT, ('no quota after collection', versions))
            reply = approver.call('approve', token=token)
            require(reply['ok'] and reply['sequence'] == CAPACITY_COMMITS + 2,
                    ('capacity approve', reply))
            events.append(['capacity-approve', reply['sequence']])
            require(approver.call('status')['versions'] <= VERSION_LIMIT, 'budget exceeded')
        require(service.stop(force=True) == -signal.SIGKILL, 'kill after approval')
    with Service(db, mode) as service, service.client() as client:
        status = client.call('status')
        require(status['snapshot'] == CAPACITY_COMMITS + 2, ('recovery frontier', status))
        receipt = client.call('outcome', slot=1)
        require((receipt['step'], receipt['sequence']) == (2, CAPACITY_COMMITS + 2),
                ('slot 1 receipt', receipt))
        client.call('begin')
        client.call('put', relation='accounts', key=5000, row=account(1))
        reply = client.call('commit', slot=2, step=CAPACITY_COMMITS + 1)
        require(reply['sequence'] == CAPACITY_COMMITS + 3, ('post-recovery write', reply))
        events.append(['post-recovery-commit', reply['sequence']])


def cgroup_value(name):
    try:
        return (Path('/sys/fs/cgroup') / name).read_text().strip()
    except OSError:
        return 'unknown'


def main():
    artifact = Path(tempfile.mkdtemp(prefix='sr-handover-', dir='/tmp'))
    mode = transport()
    checks, rounds = [], []
    report = dict(kind='systems-handover-v1',
                  command=['python3', '-B', 'tools/verify_handover.py'],
                  artifact_dir=str(artifact),
                  environment=dict(machine=platform.node() or 'unknown',
                                   architecture=platform.machine(),
                                   python=platform.python_version(),
                                   sqlite=sqlite3.sqlite_version,
                                   cpu_max=cgroup_value('cpu.max'),
                                   memory_max=cgroup_value('memory.max'),
                                   pids_max=cgroup_value('pids.max'),
                                   transport='loopback TCP' if mode == 'tcp'
                                   else 'inherited pipes (test harness)'),
                  trials=dict(online_commits=ONLINE_COMMITS, capacity_commits=CAPACITY_COMMITS,
                              account_span=SPAN, review_keys=len(REVIEW), warmup=1,
                              repetitions=3, version_budget=VERSION_LIMIT,
                              round_timeout_seconds=180),
                  checks=checks, rounds=rounds)
    phase = 'setup'
    try:
        for index in range(4):
            phase = f'round {index}'
            events = []
            start = time.monotonic()
            base = artifact / f'round-{index}'
            with deadline(180, f'round {index}'):
                online_trial(base / 'online-db', mode, events)
                conflict_trial(base / 'conflict-db', mode, events)
                capacity_trial(base / 'capacity-db', mode, events)
            seconds = time.monotonic() - start
            # Per round: confirmations while pending and event order.
            commits = [event for event in events if event[0] == 'commit']
            require(len(commits) == ONLINE_COMMITS
                    and [event[2] for event in commits] == list(range(2, ONLINE_COMMITS + 2)),
                    ('online confirmations', len(commits)))
            approve_at = next(position for position, event in enumerate(events)
                              if event[0] == 'approve')
            require(all(position < approve_at for position, event in enumerate(events)
                        if event[0] in ('commit', 'collect')), 'event order')
            capacity = next(event for event in events if event[0] == 'capacity-commits')
            require(capacity[2] == CAPACITY_COMMITS + 1, ('capacity confirmations', capacity))
            rounds.append(dict(index=index, seconds=seconds, events=len(events),
                               event_digest=digest(events)))
            checks.append(dict(name=f'{"warmup" if index == 0 else "measured"} round {index}',
                               passed=True))
            print(f'Round {index} complete, {seconds:.3f}s', flush=True)
    except Exception:
        diagnostic = traceback.format_exc()
        print(diagnostic, file=sys.stderr)
        (artifact / 'failure.log').write_text(diagnostic)
        checks.append(dict(name=phase, passed=False))
    report['passed'] = bool(checks) and all(check['passed'] for check in checks)
    encoded = json.dumps(report, allow_nan=False, sort_keys=True) + '\n'
    (artifact / 'report.json').write_text(encoded)
    print(encoded, end='', flush=True)
    return 0 if report['passed'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
