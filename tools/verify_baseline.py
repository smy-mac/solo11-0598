"""Build, verify, and measure in an isolated temporary workspace."""
import hashlib
import json
import math
import os
import platform
import shutil
import signal
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import time
import traceback
from contextlib import contextmanager
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from snapshot_relations import store
from tools.processes import PYTHON, Service, transport
from tools.workload import COMMITS, PAGE, RECORDS, SEED, WAVES, digest, plan, require, run_round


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


def percentile(values):
    return sorted(values)[math.ceil(.95 * len(values)) - 1]


def run_logged(command, folder, log, timeout):
    with log.open('wb') as stream:
        result = subprocess.run(command, cwd=folder, stdout=stream, stderr=subprocess.STDOUT,
                                timeout=timeout)
    print(log.read_text(), end='', flush=True)
    result.check_returncode()


def measure(index, workspace, mode, workload):
    directory = workspace / f'r{index}'
    directory.mkdir()
    with deadline(90, f'round {index}'), Service(directory / 'db', mode, connections=5) as service:
        result = run_round(service, workload)
    name = f'round-{index}.json'
    (workspace / name).write_text(json.dumps(result) + '\n')
    require(result['commits'] == WAVES * COMMITS and result['scans'] == WAVES * 2, 'round sample counts')
    result['commit_p95_ms'] = percentile(result['commit_ms'])
    result['page_p95_ms'] = percentile(result['page_ms'])
    result['commit_samples'] = len(result.pop('commit_ms'))
    result['page_samples'] = len(result.pop('page_ms'))
    result['transactions_per_second'] = result['commits'] / result['mixed_seconds']
    result['scans_per_second'] = result['scans'] / result['mixed_seconds']
    result['rss_kib'] = service.rss
    if index:
        require(service.rss is not None and math.isfinite(service.rss) and service.rss > 0,
                ('invalid wait4 service RSS', service.rss))
    print(f'Round {index} complete, {result["mixed_seconds"]:.3f}s mixed', flush=True)
    return result


def cgroup_value(name):
    path = Path('/sys/fs/cgroup') / name
    try:
        return path.read_text().strip()
    except OSError:
        return 'unknown'


def main():
    artifact = Path(tempfile.mkdtemp(prefix='sr-baseline-', dir='/tmp'))
    folder = artifact / 'source'
    folder.mkdir()
    checks, rounds, measurements = [], [], []
    command = ['python3', '-B', 'tools/verify_baseline.py']
    report = dict(kind='systems-baseline-v1', command=command, artifact_dir=str(artifact),
                  environment=dict(machine=platform.node() or 'unknown', architecture=platform.machine(),
                                   runtime_platform=sys.platform, host_platform='unknown', image='unknown',
                                   image_digest='unknown', python=platform.python_version(),
                                   sqlite=sqlite3.sqlite_version, cpu_max=cgroup_value('cpu.max'),
                                   memory_max=cgroup_value('memory.max'), pids_max=cgroup_value('pids.max')),
                  workload=dict(records=RECORDS, concurrency=3, warmup=1, repetitions=3, seed=SEED,
                                records_per_relation=RECORDS // 2, load_batch=32, waves=WAVES,
                                commits_per_wave=COMMITS, keys_per_commit=8, page_size=PAGE,
                                range_widths=[32, 256], scans_per_wave=2, round_timeout_seconds=90),
                  checks=checks, measurements=measurements, rounds=rounds,
                  rss_scope='max of three service PID lifetime ru_maxrss values from direct-parent wait4, '
                            'including service threads and load, excluding clients, controller and warmup')
    (artifact / 'command.json').write_text(json.dumps(command) + '\n')
    phase = 'source provenance and isolated copy'
    try:
        imported = Path(store.__file__).resolve()
        require(imported.is_relative_to(ROOT), imported)
        report['source_module'] = str(imported)
        for name in ('snapshot_relations', 'tools', 'tests'):
            shutil.copytree(ROOT / name, folder / name, ignore=shutil.ignore_patterns('__pycache__'))
        os.chdir(folder)
        # Spawned commands import from the isolated copy. The controller was loaded from the source tree.
        phase = 'offline bytecode build and isolated module import'
        script = ('from pathlib import Path; import py_compile, snapshot_relations.store as store; '
                  'root=Path.cwd(); assert Path(store.__file__).resolve().is_relative_to(root); '
                  'files=sorted(root.rglob("*.py")); out=root.parent/"bytecode"; out.mkdir(); '
                  '[py_compile.compile(str(p),str(out/(str(i)+".pyc")),doraise=True) '
                  'for i,p in enumerate(files)]; print(store.__file__, len(files))')
        run_logged([PYTHON, '-B', '-c', script], folder, artifact / 'build.log', 30)
        checks.append(dict(name=phase, passed=True))
        mode = transport()
        report['environment']['transport'] = 'loopback TCP' if mode == 'tcp' else 'inherited pipes (test harness)'
        checks.append(dict(name='official loopback TCP entry points available', passed=mode == 'tcp'))
        if mode != 'tcp':
            report['limitation'] = ('Sandbox denied loopback socket creation or bind. Tests and measurements '
                                    'use the same request handler over inherited pipes. The official TCP '
                                    'entry points and target runner performance remain unverified.')
        phase = 'suite: normal, concurrent, protocol errors, limits and recovery'
        start = time.monotonic()
        run_logged([PYTHON, '-B', '-m', 'unittest', 'discover', '-v'], folder, artifact / 'tests.log', 60)
        report['test_seconds'] = time.monotonic() - start
        checks.append(dict(name=phase, passed=True))
        phase = 'SIGKILL before SQLite commit and after commit before reply'
        start = time.monotonic()
        run_logged([PYTHON, '-B', '-m', 'unittest', '-v',
                    'tests.test_service.Transactions.test_sigkill_before_and_after_commit'],
                   folder, artifact / 'recovery.log', 35)
        report['fault_seconds'] = time.monotonic() - start
        checks.append(dict(name=phase, passed=True))
        workload = plan()
        input_digest = digest(workload)
        report['workload']['input_sha256'] = input_digest
        (artifact / 'input.json').write_text(json.dumps(dict(input_sha256=input_digest, **workload)) + '\n')
        phase = 'warmup'
        report['warmup_round'] = measure(0, artifact, mode, workload)
        for index in range(1, 4):
            phase = f'measured mixed round {index}'
            rounds.append(measure(index, artifact, mode, workload))
            checks.append(dict(name=phase, passed=True))
        phase = 'deterministic result digest and finite performance measurements'
        require(len({entry['result_digest'] for entry in [report['warmup_round'], *rounds]}) == 1,
                'inconsistent result digests')
        metrics = [('transactions_per_second', 'durable_throughput', 'transactions/s'),
                   ('scans_per_second', 'range_scan_throughput', 'scans/s'),
                   ('commit_p95_ms', 'commit_p95', 'ms'), ('page_p95_ms', 'page_p95', 'ms')]
        for field, name, unit in metrics:
            value = statistics.median(item[field] for item in rounds)
            require(math.isfinite(value) and value > 0, name)
            measurements.append(dict(name=name, unit=unit, value=value))
        durable_throughput = next(metric for metric in measurements if metric['name'] == 'durable_throughput')
        measurements.append(dict(durable_throughput, name='throughput'))
        measurements.append(dict(name='peak_rss', unit='KiB', value=max(item['rss_kib'] for item in rounds)))
        checks.append(dict(name=phase, passed=True))
    except Exception:
        diagnostic = traceback.format_exc()
        print(diagnostic, file=sys.stderr)
        (artifact / 'failure.log').write_text(diagnostic)
        checks.append(dict(name=phase, passed=False))
    report['passed'] = all(check['passed'] for check in checks)
    encoded = json.dumps(report, allow_nan=False, sort_keys=True) + '\n'
    (artifact / 'report.json').write_text(encoded)
    hashes = {str(path.relative_to(artifact)): hashlib.sha256(path.read_bytes()).hexdigest()
              for path in sorted(artifact.iterdir()) if path.is_file()}
    (artifact / 'sha256.json').write_text(json.dumps(hashes, sort_keys=True) + '\n')
    print(encoded, end='', flush=True)
    return 0 if report['passed'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
