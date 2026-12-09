"""Compare persistent index footprint of the frozen baseline and v2 segments.

Both systems run on the same local file system under the same resource shape
(2 CPUs via the ambient cgroup, 2048 MiB address space and 128 PIDs via
rlimits). A single sequential client submits the seed-27183 prefill in batches
of 16 and waits for compact after every batch. Each system performs one warmup
round and then three measured rounds in fresh empty directories. A round is
measured only after the last compact returns and no retired segment remains.
Only managed segment files (and any new persistent index files) count toward
the budget; MANIFEST and LOCK are excluded. The same directory is then reopened
in a new process, re-measured, and queried against the independent oracle.
"""
import argparse
import json
import resource
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from tools.harness import (FROZEN_COMMIT, Oracle, Service, materialize_frozen,
                           mutate, query)
from tools.workload import BATCH, SEED, generate

LIMIT_BYTES = 225_000
WARMUP = 1
ROUNDS = 3
MEMORY_LIMIT = 2048 * 1024 * 1024
PID_LIMIT = 128
PROBES = [
    query('echo', 'echo'), query('rare', 'signal'), query('hot', 'warm'),
    query('near', 'hot', 'near'), query('missing',),
    query('hot', 'warm', mode='all'), query('near', 'echo', 'w01', mode='all'),
    query('w08', 'w17', mode='all'), query('hot', limit=1), query('echo', 'echo', limit=1),
]


def resource_shape():
    def read(path):
        try:
            return Path(path).read_text().strip()
        except OSError:
            return 'unknown'

    return {
        'cpu_quota': read('/sys/fs/cgroup/cpu.max'),
        'memory_limit_bytes': read('/sys/fs/cgroup/memory.max'),
        'pid_limit': read('/sys/fs/cgroup/pids.max'),
        'applied_rlimit_as': MEMORY_LIMIT, 'applied_rlimit_nproc': PID_LIMIT,
    }


def rlimits():
    # The ambient cgroup already enforces the 128-PID and 2-CPU shape; applying
    # RLIMIT_NPROC here would count the parent's threads and reject the child.
    return {resource.RLIMIT_AS: MEMORY_LIMIT}


def managed_bytes(directory):
    """Logical size of every persistent index file except MANIFEST and LOCK."""
    total = 0
    files = []
    for path in sorted(Path(directory).iterdir()):
        if path.name in ('MANIFEST', 'LOCK') or path.name.startswith('.tmp-'):
            continue
        if path.is_file():
            size = path.stat().st_size
            files.append((path.name, size))
            total += size
    return total, files


def wait_quiescent(service):
    deadline = time.monotonic() + 25
    last = None
    while time.monotonic() < deadline:
        status = service.request({'op': 'compact'})
        if not status['ok']:
            raise RuntimeError(status)
        last = status
        if status['retired_bytes'] == 0:
            return status
    raise RuntimeError(f'segments never reaped: {last}')


def prefill(service, initial):
    revisions = []
    for start in range(0, len(initial), BATCH):
        result = service.request(mutate(*initial[start:start + BATCH]))
        if not result['ok']:
            raise RuntimeError(result)
        revisions.append((result['first_revision'], result['last_revision']))
    return revisions, wait_quiescent(service)


def check_queries(service, initial, expected_upper):
    history = list(initial)
    oracle = Oracle()
    oracle.advance(history, expected_upper)
    for probe in PROBES:
        actual = service.request(probe)
        if actual != oracle.expected(probe):
            raise AssertionError({'probe': probe, 'actual': actual,
                                  'expected': oracle.expected(probe)})


def run_round(code_root, initial, directory):
    with Service(directory, code_root=code_root, rlimits=rlimits()) as service:
        revisions, status = prefill(service, initial)
        upper = status['upper']
        if upper != len(initial):
            raise AssertionError(f'upper {upper} != {len(initial)}')
        if status['retired_bytes'] != 0:
            raise AssertionError(f'retired segments remain: {status}')
        check_queries(service, initial, upper)
    # Reopen in a brand new process and re-measure the same directory.
    with Service(directory, code_root=code_root, rlimits=rlimits()) as reopened:
        reopen_status = wait_quiescent(reopened)
        if reopen_status['upper'] != upper:
            raise AssertionError(f'upper changed across reopen: {reopen_status}')
        check_queries(reopened, initial, upper)
    total, files = managed_bytes(directory)
    return {'bytes': total, 'upper': upper, 'status': status,
            'reopen_status': reopen_status, 'files': files,
            'revision_batches': revisions}


def evaluate(label, code_root, initial):
    rounds = []
    for index in range(WARMUP + ROUNDS):
        directory = Path(tempfile.mkdtemp(prefix=f'pri-foot-{label}-{index}-'))
        result = run_round(code_root, initial, directory)
        result['round'] = index
        result['warmup'] = index < WARMUP
        result['directory'] = str(directory)
        rounds.append(result)
        phase = 'warmup' if result['warmup'] else 'measured'
        print(f'{label} round {index} ({phase}): {result["bytes"]} bytes, upper {result["upper"]}',
              flush=True)
    measured = [round_['bytes'] for round_ in rounds[WARMUP:]]
    return {'label': label, 'code_root': str(code_root), 'rounds': rounds,
            'measured_bytes': measured, 'max_bytes': max(measured),
            'within_budget': all(value <= LIMIT_BYTES for value in measured),
            'budget_bytes': LIMIT_BYTES}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--only', choices=('frozen', 'v2'), help='evaluate one system only')
    parser.add_argument('--report', help='write the full JSON report here')
    args = parser.parse_args()
    initial, _, _ = generate()
    report = {'kind': 'systems-footprint-v2', 'seed': SEED,
              'records': len(initial), 'batch': BATCH, 'frozen_commit': FROZEN_COMMIT,
              'environment': resource_shape(), 'systems': [], 'passed': False}
    if args.only in (None, 'frozen'):
        frozen_root = Path(tempfile.mkdtemp(prefix='pri-frozen-code-'))
        materialize_frozen(frozen_root)
        report['systems'].append(evaluate('frozen-v1', frozen_root, initial))
    if args.only in (None, 'v2'):
        report['systems'].append(evaluate('v2', ROOT, initial))
    v2 = next((system for system in report['systems'] if system['label'] == 'v2'), None)
    report['passed'] = v2 is not None and v2['within_budget']
    if len(report['systems']) == 2:
        frozen, changed = report['systems']
        report['reduction'] = {
            'frozen_bytes': frozen['max_bytes'], 'v2_bytes': changed['max_bytes'],
            'bytes_saved': frozen['max_bytes'] - changed['max_bytes'],
            'ratio': changed['max_bytes'] / frozen['max_bytes'],
        }
    encoded = json.dumps(report, ensure_ascii=False, indent=2)
    if args.report:
        Path(args.report).write_text(encoded + '\n')
    print(encoded)
    return 0 if report['passed'] else 1


if __name__ == '__main__':
    sys.exit(main())
