"""Compile, test, and measure the actual service using only the standard library."""
import hashlib
import json
import math
import os
import platform
import py_compile
import shutil
import signal
import socket
import statistics
import subprocess
import sys
import tempfile
import time
import traceback
from collections import Counter
from contextlib import ExitStack
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from positional_run_index import __main__ as endpoint
from positional_run_index import index, segment
from tools.harness import Oracle, PYTHON, Service, mutate, spawn
from tools.workload import BACKGROUND, BATCH, HOT, RECORDS, SEED, WIDTH, generate

WARMUP = 1
REPETITIONS = 3
NAMES = {
    'changes_per_second': 'ops/s', 'queries_per_second': 'ops/s',
    'batch_rtt_p95': 'ms', 'query_rtt_p95': 'ms', 'peak_rss': 'KiB',
}


def verify_imports(root):
    paths = {}
    for module in (endpoint, index, segment):
        path = Path(module.__file__).resolve()
        if not path.is_relative_to(root / 'positional_run_index'):
            raise RuntimeError(f'unexpected import path: {path}')
        paths[module.__name__] = str(path)
    return paths


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def parent_request(service, value):
    result = service.request(value)
    require(result['ok'], result)
    return result


def p95(entries):
    values = sorted((row['end'] - row['begin']) / 1e6 for row in entries)
    return values[math.ceil(len(values) * .95) - 1]


def rows(root, role):
    return [json.loads(line) for line in (root / (role + '.jsonl')).read_text().splitlines()]


def stop_client(proc):
    if proc.poll() is None:
        proc.kill()
    proc.wait(timeout=5)


def round_run(root):
    verify_imports(ROOT)
    root.mkdir()
    initial, updates, queries = generate()
    history = list(initial)
    boundaries = {len(history)}
    with Service(root / 'data') as service:
        for start in range(0, len(initial), BATCH):
            result = parent_request(service, mutate(*initial[start:start + BATCH]))
            require((result['first_revision'], result['last_revision']) == (start + 1, start + BATCH), result)
        prefill = parent_request(service, {'op': 'compact'})
        require(prefill['levels'][2]['segments'] > 0, prefill)
        with ExitStack() as stack:
            clients = []
            roles = ('writer', 'reader')
            for role in roles:
                fds = ()
                if service.pipe_mode:
                    lane, fds = service.take_channel()
                    stack.callback(service.return_channel, lane)
                proc = spawn([*PYTHON, 'tools/workload.py', str(service.port or 0), str(root), role],
                             env=service.client_env(fds), pass_fds=fds)
                stack.callback(stop_client, proc)
                clients.append(proc)
            deadline = time.monotonic() + 15
            while not all((root / (role + '.ready')).exists() for role in roles):
                if time.monotonic() >= deadline or any(proc.poll() is not None for proc in clients):
                    raise RuntimeError('workload clients failed to reach barrier')
                time.sleep(.002)
            start_ns = time.monotonic_ns()
            (root / 'start').touch()
            for proc in clients:
                require(proc.wait(timeout=65) == 0, f'workload client exit {proc.returncode}')
        final = parent_request(service, {'op': 'status'})
        committed, returned = rows(root, 'writer'), rows(root, 'reader')
        require(len(committed) == len(updates) and len(returned) == len(queries), 'incomplete workload')
        observed = max(row.get('observed_compactions', 0) for row in committed)
        require(observed > prefill['compactions'], 'no compaction observed before end of mixed window')
        for batch, actual in zip(updates, committed):
            first = len(history) + 1
            history.extend(batch['operations'])
            require(actual['response'] == {'ok': True, 'first_revision': first,
                                           'last_revision': len(history)}, actual)
            boundaries.add(len(history))
        require(final['upper'] == len(history), final)
        oracle = Oracle()
        previous_upper = RECORDS
        for probe, entry in zip(queries, returned):
            upper = entry['response']['upper']
            require(upper in boundaries and upper >= previous_upper, f'invalid snapshot {upper}')
            previous_upper = upper
            oracle.advance(history, upper)
            require(oracle.expected(probe) == entry['response'], {'probe': probe, 'actual': entry})
        require(max(returned[0]['begin'], committed[0]['begin']) < min(returned[-1]['end'], committed[-1]['end']),
                'writer and reader windows did not overlap')
        end_ns = max(committed[-1]['end'], returned[-1]['end'])
        seconds = (end_ns - start_ns) / 1e9
    rss = service.usage.ru_maxrss
    if sys.platform == 'darwin':
        rss /= 1024
    elif not sys.platform.startswith('linux'):
        raise RuntimeError(f'unknown ru_maxrss unit on {sys.platform}')
    return {
        'changes_per_second': (len(history) - RECORDS) / seconds,
        'queries_per_second': len(returned) / seconds,
        'batch_rtt_p95': p95(committed), 'query_rtt_p95': p95(returned), 'peak_rss': rss,
        'service_pid': service.proc.pid, 'window_seconds': seconds,
        'initial_operations': len(initial), 'changes': len(history) - RECORDS,
        'batch_samples': len(committed), 'query_samples': len(returned),
        'mixed_compactions_observed': observed - prefill['compactions'],
        'prefill_status': prefill, 'mixed_end_status': final,
        'mixed_query_distribution': dict(Counter(q['mode'] for q in queries)),
    }


def bounded(command, cwd, log, timeout):
    with log.open('w') as out:
        proc = subprocess.Popen(command, cwd=cwd, stdout=out, stderr=subprocess.STDOUT, start_new_session=True)
        try:
            code = proc.wait(timeout=timeout)
        except BaseException:
            os.killpg(proc.pid, signal.SIGKILL)
            proc.wait(timeout=5)
            raise
    require(code == 0, f'exit {code}: {log}')


def read_optional(path):
    try:
        return Path(path).read_text().strip()
    except OSError:
        return 'unknown'


def transport():
    requested = os.environ.get('PRI_VERIFY_TRANSPORT', 'auto')
    require(requested in ('auto', 'tcp', 'pipes'), 'unknown verification transport')
    if requested == 'pipes':
        return 'pipes', 'pipe transport selected explicitly'
    try:
        with socket.socket() as probe:
            probe.bind(('127.0.0.1', 0))
            probe.listen(1)
    except PermissionError as exc:
        if requested == 'tcp':
            raise
        return 'pipes', f'loopback probe denied: {exc}'
    return 'tcp', 'loopback bind and listen succeeded'


def baseline():
    evidence = Path(tempfile.mkdtemp(prefix='pri-baseline-'))
    report = {'kind': 'systems-baseline-v1', 'artifact_directory': str(evidence), 'passed': False,
              'checks': [], 'measurements': [], 'rounds': [],
              'workload': {'records': RECORDS, 'concurrency': 2, 'warmup': WARMUP, 'repetitions': REPETITIONS,
                           'seed': SEED, 'tokens_per_document': WIDTH, 'mutation_batches': 48,
                           'operations_per_batch': BATCH, 'replaces_per_batch': 12, 'deletes_per_batch': 4,
                           'query_count': RECORDS, 'query_modes': {'all': 384, 'phrase': 384},
                           'fan_in': index.FAN_IN, 'background_vocabulary': BACKGROUND, 'hot_terms': HOT,
                           'hot_draw_probability': .25, 'echo_injection_every': 3,
                           'rare_phrase_injection_every': 23, 'rare_phrase': ['rare', 'signal']},
              'environment': {'machine': platform.node(), 'platform': platform.system(),
                              'platform_release': platform.release(), 'architecture': platform.machine(),
                              'python': platform.python_version(), 'host_machine': os.getenv('PRI_HOST_MACHINE', 'unknown'),
                              'host_platform': os.getenv('PRI_HOST_PLATFORM', 'unknown'),
                              'image': os.getenv('PRI_IMAGE', 'unknown'),
                              'image_digest': os.getenv('PRI_IMAGE_DIGEST', 'unknown'),
                              'cpu_quota': read_optional('/sys/fs/cgroup/cpu.max'),
                              'memory_limit_bytes': read_optional('/sys/fs/cgroup/memory.max'),
                              'pid_limit': read_optional('/sys/fs/cgroup/pids.max')},
              'rss_scope': 'maximum wait4 ru_maxrss of the three normally reaped measured service PIDs; '
                           'service lifetime including prefill and all service threads; Linux KiB or Darwin bytes / 1024'}
    phase = 'source import and compile'
    try:
        report['source_imports'] = verify_imports(ROOT)
        environment, detail = transport()
        os.environ['PRI_VERIFY_TRANSPORT'] = environment
        report['transport'] = {'mode': environment, 'detail': detail}
        os.environ['PRI_COMMAND_LOG'] = str(evidence / 'commands.jsonl')
        copy = evidence / 'source'
        copy.mkdir()
        digest = hashlib.sha256()
        for directory in ('positional_run_index', 'tests', 'tools'):
            for file in sorted((ROOT / directory).glob('*.py')):
                relative = file.relative_to(ROOT)
                path = copy / relative
                path.parent.mkdir(exist_ok=True)
                shutil.copyfile(file, path)
                digest.update(str(relative).encode() + b'\0' + path.read_bytes() + b'\0')
                compiled = evidence / 'compile' / relative.with_suffix('.pyc')
                py_compile.compile(str(path), cfile=str(compiled), doraise=True)
        shutil.copyfile(ROOT / 'README.md', copy / 'README.md')
        digest.update(b'README.md\0' + (copy / 'README.md').read_bytes() + b'\0')
        report['source_sha256'] = digest.hexdigest()
        phase = 'isolated source import'
        subcheck = [*PYTHON, 'tools/verify_baseline.py', '--imports']
        phase_names = ['normal positional queries and validation', 'pinned concurrent query, writer and compaction',
                       'partial merges, L1/L2 and restart', 'directory lock and input bounds',
                       'SIGKILL at four write/compaction durability boundaries', 'referenced corruption and orphan cleanup']

        def run(command, name, timeout):
            with (evidence / 'commands.jsonl').open('a') as out:
                print(json.dumps(command), file=out)
            log = evidence / (name + '.log')
            bounded(command, copy, log, timeout)
            return log

        report['isolated_imports'] = json.loads(run(subcheck, 'imports', 10).read_text())
        report['checks'].append({'name': 'source imports and compilation', 'passed': True})
        phase = 'unittest integration and recovery suite'
        run([*PYTHON, '-m', 'unittest', 'discover', '-s', 'tests', '-v'], 'unittest', 150)
        report['checks'].extend({'name': name, 'passed': True} for name in phase_names)
        for i in range(WARMUP + REPETITIONS):
            phase = f'workload round {i}'
            log = run([*PYTHON, 'tools/verify_baseline.py', '--round', str(evidence / f'round-{i}')],
                      f'round-{i}', 90)
            result = json.loads(log.read_text().splitlines()[-1])
            if i < WARMUP:
                report['warmup_results'] = [result]
            else:
                report['rounds'].append(result)
        phase = 'performance aggregation'
        for name, unit in NAMES.items():
            values = [result[name] for result in report['rounds']]
            require(all(math.isfinite(v) and v > 0 for v in values), (name, values))
            report['measurements'].append({'name': name, 'unit': unit,
                                           'value': max(values) if name == 'peak_rss' else statistics.median(values)})
        mutation_throughput = next(metric for metric in report['measurements']
                                   if metric['name'] == 'changes_per_second')
        report['measurements'].append({**mutation_throughput, 'name': 'throughput',
                                       'description': 'Median durable document mutations per second during mixed load'})
        report['checks'].append({'name': 'mixed subprocess clients and revision-specific query oracle', 'passed': True})
        report['passed'] = True
    except Exception as exc:
        traceback.print_exc()
        report['checks'].append({'name': phase, 'passed': False, 'error': str(exc)})
    encoded = json.dumps(report, ensure_ascii=False, allow_nan=False)
    (evidence / 'report.json').write_text(encoded + '\n')
    (evidence / 'report.sha256').write_text(hashlib.sha256((encoded + '\n').encode()).hexdigest() + '\n')
    print(encoded, flush=True)
    return 0 if report['passed'] else 1


if __name__ == '__main__':
    if sys.argv[1:] == ['--imports']:
        print(json.dumps(verify_imports(ROOT)))
    elif len(sys.argv) == 3 and sys.argv[1] == '--round':
        print(json.dumps(round_run(Path(sys.argv[2]))))
    else:
        sys.exit(baseline())
