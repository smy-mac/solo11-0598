"""Deterministic input plan, historical oracle, and coordinated client processes."""
import hashlib
import json
import os
import random
import subprocess
import sys
import time
from contextlib import ExitStack

from snapshot_relations.store import encode
from tools.processes import Client, PYTHON, ready_line

SEED = 46271
RELATIONS = ('accounts', 'labels')
RECORDS = 4096
WAVES = 24
COMMITS = 4
PAGE = 16


def require(condition, detail):
    if not condition:
        raise AssertionError(detail)


def digest(value):
    return hashlib.sha256(encode(value).encode()).hexdigest()


def row(relation, value):
    if relation == 'accounts':
        return {'balance': value, 'note': None if value % 2 else f'n{value}'}
    return {'label': f'l{value}', 'weight': value if value % 2 else None}


def plan(seed=SEED):
    rng = random.Random(seed)
    load = [[relation, key, row(relation, rng.randrange(100000))]
            for relation in RELATIONS for key in range(1, 4096, 2)]
    waves = []
    for wave in range(WAVES):
        lower = 2 * rng.randrange(1800)
        ranges = [[RELATIONS[wave % 2], lower, lower + 32],
                  [RELATIONS[(wave + 1) % 2], lower, lower + 256]]
        writes = []
        for index in range(COMMITS):
            changes = []
            for relation in RELATIONS:
                for offset in (1, 3, 5, 6):
                    body = None if index == 1 and offset in (3, 6) else row(relation, rng.randrange(100000))
                    changes.append([relation, lower + offset, body])
            writes.append(changes)
        waves.append(dict(ranges=ranges, writes=writes))
    return dict(seed=seed, load=load, waves=waves)


class History:
    def __init__(self):
        self.rows = {}
        self.sequence = 0

    def apply(self, changes, sequence):
        require(sequence == self.sequence + 1, ('unexpected sequence', sequence, self.sequence))
        for relation, key, body in changes:
            self.rows.setdefault((relation, key), []).append((sequence, body))
        self.sequence = sequence

    def range(self, relation, lower, upper, snapshot):
        result = []
        for (rel, key), history in sorted(self.rows.items()):
            if rel != relation or not lower <= key < upper:
                continue
            visible = next(((seq, body) for seq, body in reversed(history) if seq <= snapshot), None)
            if visible and visible[1] is not None:
                result.append(dict(key=key, row=visible[1], version=visible[0]))
        return result


def write(client, changes, slot, step):
    client.call('begin')
    for relation, key, body in changes:
        if body is None:
            client.call('delete', relation=relation, key=key)
        else:
            client.call('put', relation=relation, key=key, row=body)
    start = time.perf_counter_ns()
    reply = client.call('commit', slot=slot, step=step)
    return reply['sequence'], (time.perf_counter_ns() - start) / 1e6


def pages(client, spec, cursor=None, first_only=False):
    relation, lower, upper = spec
    rows, times = [], []
    while True:
        args = dict(relation=relation, lower=lower, upper=upper, limit=PAGE)
        if cursor is not None:
            args['cursor'] = cursor
        start = time.perf_counter_ns()
        reply = client.call('scan', **args)
        times.append((time.perf_counter_ns() - start) / 1e6)
        rows.extend(reply['rows'])
        cursor = reply['cursor']
        if first_only or cursor is None:
            return rows, times, cursor


def worker(endpoint):
    with Client(endpoint) as client:
        spec = cursor = None
        for line in sys.stdin:
            task = json.loads(line)
            op = task['op']
            if op == 'first':
                spec = task['range']
                snap = client.call('begin')['snapshot']
                rows, times, cursor = pages(client, spec, first_only=True)
                result = [snap, rows, times]
            elif op == 'rest':
                rows, times, _ = pages(client, spec, cursor) if cursor is not None else ([], [], None)
                result = [rows, times]
            elif op == 'writes':
                result = []
                for step, changes in enumerate(task['writes'], start=task['step']):
                    seq, elapsed = write(client, changes, 2, step)
                    collected = client.call('collect')
                    result.append([seq, elapsed, collected])
            else:
                client.call('abort')
                result = True
            print(encode(result), flush=True)


class Worker:
    def __init__(self, endpoint):
        passed = endpoint.get('pipes', ())
        try:
            self.child = subprocess.Popen([PYTHON, '-B', '-m', 'tools.workload', '--worker', encode(endpoint)],
                                          stdin=subprocess.PIPE, stdout=subprocess.PIPE, pass_fds=passed)
        finally:
            for fd in passed:
                os.close(fd)

    def send(self, op, **fields):
        self.child.stdin.write(encode(dict(op=op, **fields)).encode() + b'\n')
        self.child.stdin.flush()

    def result(self, phase):
        return ready_line(self.child.stdout.fileno(), phase, 10)

    def close(self):
        try:
            self.child.stdin.close()
            try:
                self.child.wait(timeout=2)
            except subprocess.TimeoutExpired:
                self.child.kill()
                self.child.wait(timeout=3)
        finally:
            self.child.stdout.close()


def run_round(service, workload):
    history = History()
    load_start = time.monotonic()
    with service.client() as client:
        for step, offset in enumerate(range(0, RECORDS, 32), 1):
            changes = workload['load'][offset:offset + 32]
            seq, _ = write(client, changes, 1, step)
            history.apply(changes, seq)
    load_seconds = time.monotonic() - load_start
    commit_times, page_times, scan_digests = [], [], []
    returned = collected_keys = deleted = 0
    with ExitStack() as stack:
        workers = []
        for _ in range(3):
            client_worker = Worker(service.next_endpoint())
            stack.callback(client_worker.close)
            workers.append(client_worker)
        writer, *readers = workers
        mixed_start = time.monotonic()
        for index, wave in enumerate(workload['waves']):
            snapshot = history.sequence
            for reader, spec in zip(readers, wave['ranges']):
                reader.send('first', range=spec)
            first = [reader.result(f'wave {index} first') for reader in readers]
            writer.send('writes', step=index * COMMITS + 1, writes=wave['writes'])
            for reader in readers:
                reader.send('rest')
            commits = writer.result(f'wave {index} writes')
            for (seq, elapsed, gc), changes in zip(commits, wave['writes'], strict=True):
                history.apply(changes, seq)
                require(gc['views'] == [snapshot, snapshot] and gc['frontier'] == snapshot, gc)
                commit_times.append(elapsed)
                collected_keys += gc['keys']
                deleted += gc['deleted']
            for reader, (snap, leading, first_times), spec in zip(readers, first, wave['ranges']):
                remaining, later_times = reader.result(f'wave {index} pagination')
                rows = leading + remaining
                expected = history.range(*spec, snapshot)
                require(snap == snapshot and rows == expected, ('snapshot mismatch', index, spec, snap))
                returned += len(rows)
                scan_digests.append(digest(rows))
                page_times.extend(first_times + later_times)
                reader.send('finish')
            for reader in readers:
                reader.result(f'wave {index} release')
        mixed_seconds = time.monotonic() - mixed_start
    end_start = time.monotonic()
    with service.client() as client:
        before = client.call('status')
        reclaimed = 0
        surplus = before['versions'] - before['keys']
        # The first pass may start partway through an earlier traversal.
        while reclaimed < surplus:
            batch = client.call('collect')
            reclaimed += batch['deleted']
        after = client.call('status')
        require(before['versions'] - after['versions'] == reclaimed and after['versions'] == after['keys'],
                ('final collection mismatch', before, after, reclaimed))
        require(client.call('begin')['snapshot'] == history.sequence, 'final sequence')
        for relation in RELATIONS:
            spec = relation, 0, 4096
            require(pages(client, spec)[0] == history.range(*spec, history.sequence), ('final range', relation))
        client.call('abort')
    return dict(load_seconds=load_seconds, mixed_seconds=mixed_seconds,
                final_seconds=time.monotonic() - end_start, commits=len(commit_times), scans=len(scan_digests),
                rows=returned, result_digest=digest(scan_digests), collected_keys=collected_keys,
                mixed_deleted_versions=deleted, final_deleted_versions=reclaimed,
                commit_ms=commit_times, page_ms=page_times)


if __name__ == '__main__':
    import argparse
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--seed', type=int, default=SEED)
    parser.add_argument('--worker', help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.worker:
        worker(json.loads(args.worker))
    else:
        data = plan(args.seed)
        print(encode(dict(input_sha256=digest(data), **data)))
