"""Dual-process acceptance and measurement runner.

Runs the fixed two-process scenario (see tools/dual_scenario.py) once as a
warmup and then three measured rounds in independent data directories, each
with two fixed ``snapshot_relations serve --shared`` processes over loopback TCP
under the local cgroup limits. Every round records the B-side requests completed
while A holds its cursor and the B-side continuation pages / collection /
writes completed between A's SIGKILL and A's rejoin.

Also runs the full original + dual unittest suite as the regression gate.

Outputs (in a fresh /tmp/sr-dual-* artifact directory):
  tests.log, warmup-round.json, round-1..3.json, report.json, sha256.json
The last stdout line is the ``systems-dual-v1`` report JSON.
"""
import hashlib
import json
import os
import platform
import signal
import sqlite3
import subprocess
import sys
import tempfile
import time
import traceback
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from tools.processes import PYTHON, transport  # noqa: E402
from tools.dual_scenario import (WINDOW_CURSOR, WINDOW_KILL,  # noqa: E402
                                 run_acceptance_round)
from contextlib import contextmanager  # noqa: E402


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


def cgroup_value(name):
    path = Path('/sys/fs/cgroup') / name
    try:
        return path.read_text().strip()
    except OSError:
        return 'unknown'


def run_logged(command, log_path, timeout):
    with log_path.open('wb') as stream:
        result = subprocess.run(command, cwd=ROOT, stdout=stream,
                                stderr=subprocess.STDOUT, timeout=timeout)
    text = log_path.read_text(errors='replace')
    print(text[-4000:], end='', flush=True)
    result.check_returncode()


def round_summary(record):
    return {
        'index': record['index'],
        'workdir': record['workdir'],
        'kill_stage': record['kill_stage'],
        'passed': record['passed'],
        'pids': record['pids'],
        'timings': record['timings'],
        'contention': record['contention'],
        'collection': record['collection'],
        'kill_event': record['kill_event'],
        'final_digest': record.get('final_digest'),
        'rss_kib': {'b': record.get('b_rss_kib'),
                    'a_initial_barrier': record.get('a_rss_kib'),
                    'a_rejoin': record.get('a_rejoin_rss_kib')},
        'windows': record['windows'],
        'failed_checks': [c for c in record['checks'] if not c['passed']],
        'error': record.get('error'),
    }


def measure_round(artifact, index, kill_stage):
    directory = artifact / (f'warmup' if index == 0 else f'round-{index}')
    directory.mkdir(parents=True, exist_ok=True)
    with deadline(120, f'dual round {index}'):
        record = run_acceptance_round(directory, index=index, kill_stage=kill_stage)
    name = 'warmup-round.json' if index == 0 else f'round-{index}.json'
    (artifact / name).write_text(json.dumps(record, indent=1, sort_keys=True) + '\n')
    summary = round_summary(record)
    (artifact / (name.replace('.json', '-summary.json'))).write_text(
        json.dumps(summary, indent=1, sort_keys=True) + '\n')
    print(f"{'Warmup' if index == 0 else f'Round {index}'} "
          f"passed={record['passed']} total={record['timings'].get('total_seconds')}s "
          f"W1={record['timings'].get(WINDOW_CURSOR + '_requests')} req/"
          f"{record['timings'].get(WINDOW_CURSOR + '_ms')}ms "
          f"W2={record['timings'].get(WINDOW_KILL + '_requests')} req/"
          f"{record['timings'].get(WINDOW_KILL + '_ms')}ms", flush=True)
    if not record['passed']:
        print('FAILED CHECKS:', json.dumps(summary['failed_checks'], ensure_ascii=False),
              file=sys.stderr)
        if record.get('error'):
            print(record['error'], file=sys.stderr)
    return summary


def main():
    artifact = Path(tempfile.mkdtemp(prefix='sr-dual-', dir='/tmp'))
    report = dict(kind='systems-dual-v1', artifact_dir=str(artifact),
                  command=[PYTHON, '-B', 'tools/verify_dual.py'],
                  environment=dict(
                      machine=platform.node() or 'unknown',
                      architecture=platform.machine(),
                      python=platform.python_version(),
                      sqlite=sqlite3.sqlite_version,
                      transport=transport(),
                      cpu_max=cgroup_value('cpu.max'),
                      memory_max=cgroup_value('memory.max'),
                      pids_max=cgroup_value('pids.max'),
                      pids_current=cgroup_value('pids.current')),
                  scenario=dict(
                      mode='two explicit --shared processes per round, loopback TCP',
                      fixed_seed={'accounts': {1: (10, None), 2: (20, None), 3: (30, None)},
                                  'labels': {1: ('old', None)}},
                      warmup=1, measured_rounds=3, kill_stage='after_commit',
                      windows=[WINDOW_CURSOR, WINDOW_KILL],
                      independent_data_dir_per_round=True),
                  checks=[], rounds=[], warmup=None, passed=False)
    (artifact / 'command.json').write_text(json.dumps(report['command']) + '\n')
    try:
        phase = 'full regression suite (original single-process + dual-process)'
        run_logged([PYTHON, '-B', '-m', 'unittest', 'discover', '-v'],
                   artifact / 'tests.log', 180)
        report['checks'].append(dict(name=phase, passed=True))

        warmup = measure_round(artifact, 0, 'after_commit')
        report['warmup'] = warmup
        report['checks'].append(dict(name='warmup round', passed=warmup['passed']))
        rounds = []
        for index in range(1, 4):
            summary = measure_round(artifact, index, 'after_commit')
            rounds.append(summary)
            report['rounds'].append(summary)
            report['checks'].append(dict(name=f'measured dual round {index}',
                                         passed=summary['passed']))

        digests = [warmup['final_digest']] + [r['final_digest'] for r in rounds]
        deterministic = all(d and d == digests[0] for d in digests)
        report['checks'].append(dict(name='warmup + 3 rounds converge on identical final state',
                                     passed=deterministic, detail=digests))
        window_ok = all(
            r['passed']
            and len(r['windows'][WINDOW_CURSOR]) >= 10
            and len(r['windows'][WINDOW_KILL]) >= 15
            and all(e['ok'] for e in r['windows'][WINDOW_CURSOR])
            and all(e['ok'] for e in r['windows'][WINDOW_KILL])
            and r['timings']['b_pid_stable']
            and r['timings'][WINDOW_KILL + '_ms'] < 5000
            for r in [warmup, *rounds])
        report['checks'].append(dict(
            name='all event-window B requests succeed without reconnect/resend and stay fast',
            passed=window_ok))
        report['measurements'] = {
            WINDOW_CURSOR + '_requests_per_round': [
                r['timings'][WINDOW_CURSOR + '_requests'] for r in [warmup, *rounds]],
            WINDOW_KILL + '_requests_per_round': [
                r['timings'][WINDOW_KILL + '_requests'] for r in [warmup, *rounds]],
            WINDOW_CURSOR + '_ms_per_round': [
                r['timings'][WINDOW_CURSOR + '_ms'] for r in [warmup, *rounds]],
            WINDOW_KILL + '_ms_per_round': [
                r['timings'][WINDOW_KILL + '_ms'] for r in [warmup, *rounds]],
            'total_seconds_per_round': [r['timings']['total_seconds']
                                        for r in [warmup, *rounds]],
            'b_peak_rss_kib': max(r['rss_kib']['b'] or 0 for r in [warmup, *rounds]),
        }
    except Exception:
        diagnostic = traceback.format_exc()
        print(diagnostic, file=sys.stderr)
        (artifact / 'failure.log').write_text(diagnostic)
        report['checks'].append(dict(name='verifier execution', passed=False,
                                     detail=diagnostic[-1000:]))
    report['passed'] = all(c['passed'] for c in report['checks'])
    encoded = json.dumps(report, allow_nan=False, sort_keys=True) + '\n'
    (artifact / 'report.json').write_text(encoded)
    hashes = {str(path.relative_to(artifact)): hashlib.sha256(path.read_bytes()).hexdigest()
              for path in sorted(artifact.iterdir()) if path.is_file()}
    (artifact / 'sha256.json').write_text(json.dumps(hashes, sort_keys=True) + '\n')
    final = dict(kind='systems-dual-v1', passed=report['passed'],
                 artifact_dir=str(artifact),
                 checks=[dict(name=c['name'], passed=c['passed']) for c in report['checks']],
                 measurements=report.get('measurements'))
    print(json.dumps(final, sort_keys=True), flush=True)
    return 0 if report['passed'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
