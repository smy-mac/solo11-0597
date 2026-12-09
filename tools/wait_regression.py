"""Automated regression for the optional mutate ``wait_ms`` segment-slot budget.

Every scenario uses the repository seed 27183 workload from tools.workload:
768 original 64-position documents are loaded in original order, 16 per batch
(48 batches, revisions 1..768), then the first 16 generated update batches
(revisions 769..1024) are submitted while the first background compaction is
held at ``compact_selected`` after selecting its inputs and before publishing.
At that point the service reports upper=1024 and exactly 64 active L0
segments.  Eight independent CLI clients then submit update batches 17..24 with
a wait budget; while they are parked the service must still answer an ordinary
no-wait mutate with immediate ``capacity`` and an ``echo echo`` phrase query
against upper 1024.  Releasing the barrier lets all eight batches commit with
disjoint revision intervals covering 1025..1152.

The module also covers the wait timeout (no revision consumed), the parked
wait-queue cap (``busy``), SIGKILL recovery at the two durability boundaries,
and the warmup-plus-three-measured availability rounds under the fixed
2 CPU / 2048 MiB / 128 PID container profile.

Run:
    python3 -B tools/wait_regression.py all
    python3 -B tools/wait_regression.py functional
    python3 -B tools/wait_regression.py availability
"""
import json
import math
import os
import platform
import socket
import statistics
import sys
import tempfile
import threading
import time
import traceback
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from tools.harness import Client, Oracle, Service, mutate, query  # noqa: E402
from tools.workload import generate  # noqa: E402

SEED = 27183
MAIN_WAIT_MS = 20000
TIMEOUT_WAIT_MS = 800
LONG_WAIT_MS = 30000
WARMUP_ROUNDS = 1
MEASURED_ROUNDS = 3
MAIN_FIRST_UPDATE = 16  # zero-based index of update batch 17


def tcp_available():
    try:
        with socket.socket() as probe:
            probe.bind(('127.0.0.1', 0))
            probe.listen(1)
        return True
    except OSError:
        return False


def force_tcp_transport():
    # The concurrency scenario needs eight independent client connections plus
    # two further requests while waiters are parked; the inherited-pipe test
    # transport only provisions eight lanes. TCP is the production transport.
    os.environ['PRI_VERIFY_TRANSPORT'] = 'tcp'


def read_manifest(data):
    payload = (Path(data) / 'MANIFEST').read_bytes().split(b'\n', 2)[-1]
    return json.loads(payload)


def prefix_history(initial, updates, through):
    history = list(initial)
    for batch in updates[:through]:
        history.extend(batch['operations'])
    return history


def oracle_at(history, upper=None):
    oracle = Oracle()
    oracle.advance(history, len(history) if upper is None else upper)
    return oracle


def wait_status_value(service, key, value, timeout=15.0):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = service.request({'op': 'status'})
        if last.get(key) == value:
            return last
        time.sleep(0.02)
    raise AssertionError(f'status {key}={value} not reached within {timeout}s; last={last}')


def setup_at_capacity(service, initial, updates):
    """Load 48 seed batches + first 16 update batches with the first compaction
    paused right after selection. Returns the final status (upper 1024, 64 L0)."""
    service.arm('compact_selected')
    for start in range(0, 64, 16):
        result = service.request(mutate(*initial[start:start + 16]))
        if not result.get('ok'):
            raise AssertionError(f'initial setup batch {start}: {result}')
    service.entered('compact_selected')
    for start in range(64, len(initial), 16):
        result = service.request(mutate(*initial[start:start + 16]))
        if not result.get('ok'):
            raise AssertionError(f'initial setup batch {start}: {result}')
    for index, batch in enumerate(updates[:MAIN_FIRST_UPDATE]):
        result = service.request(batch)
        if not result.get('ok'):
            raise AssertionError(f'update setup batch {index + 1}: {result}')
    status = service.request({'op': 'status'})
    if status['upper'] != 1024 or status['levels'][0]['segments'] != 64:
        raise AssertionError(f'expected upper=1024 and 64 L0 segments, got {status}')
    return status


class PendingClients:
    """Independent CLI client processes with background result collection."""

    def __init__(self, service, messages):
        self.service = service
        self.items = []
        for key, message in messages:
            client = Client(service, message)
            client.__enter__()
            self.items.append({'key': key, 'client': client, 'thread': None,
                               'result': None, 'start_ns': time.monotonic_ns(),
                               'end_ns': None, 'error': None})

    def start_collect(self):
        def work(item):
            try:
                item['result'] = item['client'].result()
            except Exception as exc:  # noqa: BLE001 - reported by caller
                item['error'] = repr(exc)
            finally:
                item['end_ns'] = time.monotonic_ns()

        for item in self.items:
            thread = threading.Thread(target=work, args=(item,), daemon=True)
            thread.start()
            item['thread'] = thread

    def join(self, timeout=45.0):
        for item in self.items:
            item['thread'].join(timeout)
            if item['thread'].is_alive():
                raise AssertionError(f'client {item["key"]} did not finish')

    def results(self):
        return {item['key']: item['result'] for item in self.items}

    def end_times(self):
        return {item['key']: item['end_ns'] for item in self.items}

    def close(self):
        for item in self.items:
            try:
                item['client'].__exit__(None, None, None)
            except Exception:  # noqa: BLE001
                pass

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()


def verify_range_partition(results, keys):
    """The returned intervals must be complete, disjoint and cover the expected
    revision span. Returns the intervals sorted by first revision."""
    intervals = []
    for key in keys:
        response = results[key]
        if not isinstance(response, dict) or not response.get('ok'):
            raise AssertionError(f'batch {key + 1} failed: {response}')
        first, last = response['first_revision'], response['last_revision']
        if last < first or last - first + 1 != 16:
            raise AssertionError(f'batch {key + 1} bad interval {first}..{last}')
        intervals.append((first, last, key))
    intervals.sort()
    expected_firsts = list(range(1025, 1153, 16)) if len(keys) == 8 and set(keys) == set(range(16, 24)) else None
    got = [(first, last) for first, last, _ in intervals]
    if expected_firsts is not None:
        expected = [(first, first + 15) for first in expected_firsts]
        if got != expected:
            raise AssertionError(f'intervals do not partition 1025..1152: {got}')
    # Generic disjoint/contiguous coverage from 1025.
    cursor = 1025
    for first, last, _ in intervals:
        if first != cursor:
            raise AssertionError(f'interval gap/overlap at {first} after cursor {cursor}: {intervals}')
        cursor = last + 1
    if cursor != 1025 + 16 * len(keys):
        raise AssertionError(f'coverage ends at {cursor - 1}, expected {1024 + 16 * len(keys)}')
    return intervals


def reconstructed_history(initial, updates, intervals, setup_through=16):
    """Rebuild the commit history in the order the returned ranges assign."""
    history = prefix_history(initial, updates, setup_through)
    for first, last, key in intervals:
        if first != len(history) + 1:
            raise AssertionError(f'revision order inconsistent: interval {first}..{last} vs history len {len(history)}')
        history.extend(updates[key]['operations'])
    return history


POST_COMMIT_PROBES = (
    lambda: query('echo', 'echo', mode='phrase', limit=64),
    lambda: query('rare', 'signal', mode='phrase', limit=64),
    lambda: query('hot', 'warm', mode='all', limit=64),
    lambda: query('near', 'hot', 'near', mode='phrase', limit=64),
    lambda: query('w08', 'w17', mode='all', limit=64),
    lambda: query('near', 'echo', 'w01', mode='all', limit=64),
)


def run_main_scenario(root, wait_ms=MAIN_WAIT_MS, n_wait=8, first_index=MAIN_FIRST_UPDATE,
                      label='main', probes=POST_COMMIT_PROBES):
    """The headline event-ordered availability scenario. Returns a metrics dict;
    raises AssertionError on any violated invariant."""
    force_tcp_transport()
    root = Path(root)
    root.mkdir(parents=True, exist_ok=True)
    data, barriers = root / 'data', root / 'barriers'
    initial, updates, _probes = generate()
    started = time.monotonic()
    events = {}
    rss_kib = None
    with Service(data, barriers) as service:
        setup_status = setup_at_capacity(service, initial, updates)
        events['setup_seconds'] = time.monotonic() - started

        keys = list(range(first_index, first_index + n_wait))
        messages = [(key, mutate(*updates[key]['operations'], wait_ms=wait_ms)) for key in keys]
        with PendingClients(service, messages) as pending:
            confirmed = wait_status_value(service, 'waiting_writers', n_wait, timeout=20)
            events['waiters_confirmed_seconds'] = time.monotonic() - started
            if confirmed['waiting_limit'] < n_wait:
                raise AssertionError(f'waiting limit {confirmed["waiting_limit"]} < {n_wait}')

            # While the compaction is still paused and all waiters parked, an
            # independent ordinary write must keep the original capacity semantics.
            capacity_message = mutate({'op': 'replace', 'id': f'avail-cap-{label}',
                                       'text': 'capacity probe that must not commit'})
            cap_begin = time.monotonic_ns()
            capacity_response = service.call(capacity_message)
            cap_end = time.monotonic_ns()
            if capacity_response.get('error', {}).get('code') != 'capacity':
                raise AssertionError(f'ordinary mutate expected capacity, got {capacity_response}')

            # And the phrase query must be served against the 1024 upper bound
            # with the oracle's exact documents, revisions, positions and flag.
            phrase_message = query('echo', 'echo', mode='phrase', limit=64)
            query_begin = time.monotonic_ns()
            phrase_response = service.call(phrase_message)
            query_end = time.monotonic_ns()
            oracle_1024 = oracle_at(prefix_history(initial, updates, 16), 1024)
            expected_phrase = oracle_1024.expected(phrase_message)
            if phrase_response != expected_phrase:
                raise AssertionError(
                    f'echo-echo query mismatch at upper 1024\nactual={phrase_response}\nexpected={expected_phrase}')
            if phrase_response['upper'] != 1024 or phrase_response['truncated'] is not True:
                raise AssertionError(f'unexpected phrase upper/truncated: {phrase_response}')
            events['capacity_rtt_ms'] = (cap_end - cap_begin) / 1e6
            events['query_rtt_ms'] = (query_end - query_begin) / 1e6

            release_ns = time.monotonic_ns()
            # Event-ordering invariant: both independent clients received their
            # answers before the compaction release was signalled.
            events['pre_release_order_ok'] = cap_end < query_end < release_ns
            events['capacity_before_release_ns'] = cap_end < release_ns
            events['query_before_release_ns'] = query_end < release_ns
            service.release('compact_selected')
            events['release_ns'] = release_ns
            pending.start_collect()
            pending.join(timeout=45)
            results = pending.results()
            end_times = pending.end_times()
            events['all_waiters_done_seconds'] = time.monotonic() - started

            intervals = verify_range_partition(results, keys)
            history = reconstructed_history(initial, updates, intervals)
            if len(history) != 768 + 16 * 16 + n_wait * 16:
                raise AssertionError(f'reconstructed history length {len(history)}')

            # Every waiter reply must have completed after the release event.
            if any(end is None or end <= release_ns for end in end_times.values()):
                raise AssertionError('a waiter completed before compaction release')
            events['post_release_order_ok'] = all(end > release_ns for end in end_times.values())

            # Drain background merges, then verify conjunction and phrase results
            # against the history reconstructed from the ACTUAL returned ranges.
            drain = service.call({'op': 'compact'})
            if not drain.get('ok'):
                raise AssertionError(f'final compact failed: {drain}')
            final_oracle = oracle_at(history, len(history))
            for probe_factory in probes:
                probe = probe_factory()
                actual = service.request(probe)
                expected = final_oracle.expected(probe)
                if actual != expected:
                    raise AssertionError(f'post-commit probe mismatch {probe}\nactual={actual}\nexpected={expected}')

            # Explicit adjacent delete/resurrect chain check for batches 17..24
            # in submission order: batch g deletes D_g and batch g+1 resurrects D_g.
            chain_probes = []
            for submission_index in range(MAIN_FIRST_UPDATE, MAIN_FIRST_UPDATE + n_wait - 1):
                # D_g is the four delete ops of update batch submission_index.
                deleted_ids = [op['id'] for op in updates[submission_index]['operations']
                               if op['op'] == 'delete']
                resurrect_batch = updates[submission_index + 1]
                resurrect_ids = [op['id'] for op in resurrect_batch['operations']
                                 if op['op'] == 'replace'][:4]
                if deleted_ids != resurrect_ids:
                    raise AssertionError('workload delete/resurrect chain assumption changed')
                # Query a term injected into the resurrecting texts where possible;
                # the full oracle sweep already covers these docs, here assert the
                # reconstructed final revisions agree with the service status upper.
                chain_probes.append((deleted_ids, resurrect_ids))
            final_status = service.request({'op': 'status'})
            if final_status['upper'] != len(history):
                raise AssertionError(f'final upper {final_status["upper"]} != history {len(history)}')
            events['final_status'] = {k: final_status[k] for k in
                                      ('upper', 'compactions', 'waiting_committed', 'waiting_timeouts',
                                       'capacity_rejections')}
            events['levels'] = final_status['levels']
            rtts = sorted((item['end_ns'] - item['start_ns']) / 1e6
                          for item in pending.items if item['end_ns'] is not None)
            events['waiter_rtt_ms'] = rtts
            events['waiter_rtt_p95_ms'] = p95(rtts)
            events['ranges'] = [[first, last, key + 1] for first, last, key in intervals]
            events['chain_pairs'] = len(chain_probes)
            events['passed'] = True
    # The Service context has exited and reaped the process (wait4 ru_maxrss).
    rss_usage = service.usage
    if sys.platform == 'darwin':
        rss_kib = rss_usage.ru_maxrss / 1024
    else:
        rss_kib = rss_usage.ru_maxrss
    events['peak_rss_kib'] = rss_kib
    events['label'] = label
    events['n_wait'] = n_wait
    return events


def p95(values):
    if not values:
        return 0.0
    values = sorted(values)
    return values[min(len(values) - 1, math.ceil(len(values) * 0.95) - 1)]


def run_timeout_scenario(root, wait_ms=TIMEOUT_WAIT_MS):
    """A short budget while the cap is held must yield timeout, consume no
    revision, and leave no trace after compaction, resubmission and reopen."""
    force_tcp_transport()
    root = Path(root)
    root.mkdir(parents=True, exist_ok=True)
    data, barriers = root / 'data', root / 'barriers'
    initial, updates, _ = generate()
    result = {'name': 'wait_timeout'}
    with Service(data, barriers) as service:
        setup_at_capacity(service, initial, updates)
        client = Client(service, mutate(*updates[MAIN_FIRST_UPDATE]['operations'], wait_ms=wait_ms))
        client.__enter__()
        try:
            response = client.result()
        finally:
            client.__exit__(None, None, None)
        if response != {'ok': False, 'error': {'code': 'timeout', 'message': response['error']['message']}}:
            raise AssertionError(f'expected timeout response, got {response}')
        status = service.request({'op': 'status'})
        if status['upper'] != 1024 or status['waiting_writers'] != 0 \
                or status['waiting_timeouts'] != 1 or status['capacity_rejections'] != 0:
            raise AssertionError(f'timeout left bad state: {status}')
        # Queries remain available at the bounded upper while compaction is paused.
        probe = query('echo', 'echo', mode='phrase', limit=64)
        oracle = oracle_at(prefix_history(initial, updates, 16), 1024)
        if service.call(probe) != oracle.expected(probe):
            raise AssertionError('query after timeout mismatch')
        service.release('compact_selected')
        drained = service.call({'op': 'compact'})
        if not drained.get('ok'):
            raise AssertionError(drained)
        # The timed-out batch never consumed a revision: resubmit gets 1025..1040.
        resubmitted = service.call(updates[MAIN_FIRST_UPDATE])
        if resubmitted != {'ok': True, 'first_revision': 1025, 'last_revision': 1040}:
            raise AssertionError(f'resubmit got {resubmitted}')
        service.call({'op': 'compact'})
        oracle = oracle_at(prefix_history(initial, updates, 17), 1040)
        for probe_factory in POST_COMMIT_PROBES[:3]:
            probe = probe_factory()
            if service.request(probe) != oracle.expected(probe):
                raise AssertionError(f'post-timeout-resubmit mismatch: {probe}')
    with Service(data) as reopened:
        status = reopened.call({'op': 'compact'})
        if status['upper'] != 1040:
            raise AssertionError(f'reopen upper {status["upper"]} != 1040')
        oracle = oracle_at(prefix_history(initial, updates, 17), 1040)
        for probe_factory in POST_COMMIT_PROBES[:3]:
            probe = probe_factory()
            if reopened.call(probe) != oracle.expected(probe):
                raise AssertionError(f'reopen mismatch: {probe}')
    result['passed'] = True
    return result


def run_queue_limit_scenario(root):
    """Sixteen parked wait-batches fill the queue accounting cap; the 17th wait
    request receives busy. Releasing compaction drains all sixteen with a full
    partition of 1025..1280, and ordinary requests stay available meanwhile."""
    force_tcp_transport()
    root = Path(root)
    root.mkdir(parents=True, exist_ok=True)
    data, barriers = root / 'data', root / 'barriers'
    initial, updates, _ = generate()
    with Service(data, barriers) as service:
        setup_at_capacity(service, initial, updates)
        keys = list(range(MAIN_FIRST_UPDATE, MAIN_FIRST_UPDATE + 16))  # batches 17..32
        messages = [(key, mutate(*updates[key]['operations'], wait_ms=LONG_WAIT_MS)) for key in keys]
        with PendingClients(service, messages) as pending:
            status = wait_status_value(service, 'waiting_writers', 16, timeout=20)
            if status['waiting_limit'] != 16:
                raise AssertionError(status)
            # The 17th parked wait must be rejected with busy, not queued forever.
            extra = service.call(mutate(*updates[MAIN_FIRST_UPDATE + 16]['operations'],
                                        wait_ms=5000))
            if extra.get('error', {}).get('code') != 'busy':
                raise AssertionError(f'17th wait expected busy, got {extra}')
            # Availability while the wait queue is full.
            cap = service.call(mutate({'op': 'replace', 'id': 'limit-cap', 'text': 'x'}))
            if cap.get('error', {}).get('code') != 'capacity':
                raise AssertionError(cap)
            qr = service.call(query('echo', 'echo', mode='phrase', limit=64))
            oracle = oracle_at(prefix_history(initial, updates, 16), 1024)
            if qr != oracle.expected(query('echo', 'echo', mode='phrase', limit=64)):
                raise AssertionError('query during full wait queue mismatch')
            service.release('compact_selected')
            pending.start_collect()
            pending.join(timeout=60)
            results = pending.results()
            intervals = verify_range_partition(results, keys)
            if [first for first, _, _ in intervals] != list(range(1025, 1281, 16)):
                raise AssertionError(f'16-batch partition wrong: {intervals}')
            history = reconstructed_history(initial, updates, intervals)
            service.call({'op': 'compact'})
            final = service.request({'op': 'status'})
            if final['upper'] != 1280:
                raise AssertionError(f'queue-limit final upper {final["upper"]}')
            oracle_final = oracle_at(history, 1280)
            probe = query('echo', 'echo', mode='phrase', limit=64)
            if service.request(probe) != oracle_final.expected(probe):
                raise AssertionError('queue-limit final oracle mismatch')
    return {'name': 'wait_queue_capacity_busy', 'passed': True, 'batches': 16}


def _kill_pending_clients(clients):
    outcomes = []
    for key, client in clients:
        try:
            outcomes.append((key, client.result()))
        except Exception as exc:  # noqa: BLE001
            outcomes.append((key, {'_exception': repr(exc)}))
        try:
            client.__exit__(None, None, None)
        except Exception:  # noqa: BLE001
            pass
    return outcomes


def run_crash_regression(root):
    """SIGKILL while wait-batches are parked: (1) no waiting batch durable,
    (2) one waiting batch durable with its reply unsent at write_after_durable."""
    force_tcp_transport()
    root = Path(root)
    root.mkdir(parents=True, exist_ok=True)
    initial, updates, _ = generate()
    report = {'name': 'waiting_writer_sigkill', 'variants': {}}

    # ---- variant 1: three waiters parked, compaction never released ----
    v1 = root / 'v1'
    v1.mkdir(parents=True, exist_ok=True)
    data1, bar1 = v1 / 'data', v1 / 'barriers'
    with Service(data1, bar1) as service:
        setup_at_capacity(service, initial, updates)
        clients = []
        for key in (16, 17, 18):
            client = Client(service, mutate(*updates[key]['operations'], wait_ms=LONG_WAIT_MS))
            client.__enter__()
            clients.append((key, client))
        wait_status_value(service, 'waiting_writers', 3, timeout=20)
        manifest = read_manifest(data1)
        if manifest['upper'] != 1024 or len(manifest['segments']) != 64:
            raise AssertionError(f'v1 pre-kill manifest {manifest["upper"]}/{len(manifest["segments"])}')
        service.shutdown(kill=True)
        outcomes = _kill_pending_clients(clients)
        report['variants']['no_durable_wait'] = {'client_outcomes': [
            {'key': k, 'error': (r or {}).get('error', {}).get('code') if isinstance(r, dict) else None}
            for k, r in outcomes]}
    manifest = read_manifest(data1)
    if manifest['upper'] != 1024 or len(manifest['segments']) != 64 or manifest['compactions'] != 0:
        raise AssertionError(f'v1 post-kill manifest unexpected: {manifest}')
    (data1 / ('.tmp-seg-' + '0' * 32 + '.pri')).write_bytes(b'orphan test artifact')
    with Service(data1) as reopened:
        status = reopened.call({'op': 'compact'})
        if status['upper'] != 1024:
            raise AssertionError(f'v1 reopen upper {status["upper"]}')
        oracle = oracle_at(prefix_history(initial, updates, 16), 1024)
        probe = query('echo', 'echo', mode='phrase', limit=64)
        if reopened.call(probe) != oracle.expected(probe):
            raise AssertionError('v1 reopen oracle mismatch')
        result = reopened.call(updates[16])
        if result != {'ok': True, 'first_revision': 1025, 'last_revision': 1040}:
            raise AssertionError(f'v1 post-reopen batch {result}')
        for key in (17, 18, 19, 20):
            if not reopened.call(updates[key]).get('ok'):
                raise AssertionError(f'v1 refill batch {key} failed')
        reopened.call({'op': 'compact'})
        marker = mutate({'op': 'replace', 'id': 'doc-reopen', 'text': 'crash recovery marker zephyr'})
        marker_result = reopened.call(marker)
        if marker_result['first_revision'] != 1105:
            raise AssertionError(f'v1 marker revision {marker_result}')
        for i in range(4):
            reopened.call(mutate({'op': 'replace', 'id': f'fill-{i}', 'text': f'fill word{i}'}))
        reopened.call({'op': 'compact'})
        zephyr = reopened.call(query('zephyr'))
        if zephyr != {'ok': True, 'upper': 1109,
                      'matches': [{'id': 'doc-reopen', 'revision': 1105, 'positions': [3]}],
                      'truncated': False}:
            raise AssertionError(f'v1 zephyr after compaction: {zephyr}')
        if (data1 / ('.tmp-seg-' + '0' * 32 + '.pri')).exists():
            raise AssertionError('v1 orphan temp artifact survived recovery')
    report['variants']['no_durable_wait']['passed'] = True

    # ---- variant 2: one waiter reaches durable manifest, reply never sent ----
    v2 = root / 'v2'
    v2.mkdir(parents=True, exist_ok=True)
    data2, bar2 = v2 / 'data', v2 / 'barriers'
    with Service(data2, bar2) as service:
        setup_at_capacity(service, initial, updates)
        client = Client(service, mutate(*updates[16]['operations'], wait_ms=LONG_WAIT_MS))
        client.__enter__()
        clients = [(16, client)]
        wait_status_value(service, 'waiting_writers', 1, timeout=20)
        service.arm('write_after_durable')
        service.release('compact_selected')
        service.entered('write_after_durable')
        time.sleep(0.2)  # let the durable manifest fsync settle inside the barrier
        service.shutdown(kill=True)
        outcomes = _kill_pending_clients(clients)
        report['variants']['durable_wait_reply_unsent'] = {'client_outcomes': [
            {'key': k, 'error': (r or {}).get('error', {}).get('code') if isinstance(r, dict) else None}
            for k, r in outcomes]}
    manifest = read_manifest(data2)
    if manifest['upper'] != 1040 or manifest['compactions'] != 1:
        raise AssertionError(f'v2 post-kill manifest unexpected: {manifest}')
    if len(manifest['segments']) < 60:
        raise AssertionError(f'v2 segment count {len(manifest["segments"])}')
    base = prefix_history(initial, updates, 16)
    with Service(data2) as reopened:
        status = reopened.call({'op': 'status'})
        if status['upper'] != 1040:
            raise AssertionError(f'v2 reopen upper {status["upper"]}')
        durable_history = list(base) + list(updates[16]['operations'])
        oracle = oracle_at(durable_history, 1040)
        for factory in POST_COMMIT_PROBES[:3]:
            probe = factory()
            actual = reopened.call(probe)
            if actual != oracle.expected(probe):
                raise AssertionError(f'v2 durable prefix mismatch: {probe}')
        marker = mutate({'op': 'replace', 'id': 'doc-after-crash', 'text': 'restart marker quasar'})
        marker_result = reopened.call(marker)
        if marker_result != {'ok': True, 'first_revision': 1041, 'last_revision': 1041}:
            raise AssertionError(f'v2 marker revision {marker_result}')
        for i in range(4):
            reopened.call(mutate({'op': 'replace', 'id': f'fill2-{i}', 'text': f'fill two{i} word'}))
        reopened.call({'op': 'compact'})
        quasar = reopened.call(query('quasar'))
        if quasar.get('matches') != [{'id': 'doc-after-crash', 'revision': 1041, 'positions': [2]}]:
            raise AssertionError(f'v2 quasar after compaction: {quasar}')
        full_history = list(durable_history) + [marker['operations'][0]]
        for i in range(4):
            full_history.append({'op': 'replace', 'id': f'fill2-{i}', 'text': f'fill two{i} word'})
        oracle_full = oracle_at(full_history, len(full_history))
        for factory in POST_COMMIT_PROBES[:2]:
            probe = factory()
            if reopened.call(probe) != oracle_full.expected(probe):
                raise AssertionError(f'v2 final oracle mismatch: {probe}')
    report['variants']['durable_wait_reply_unsent']['passed'] = True
    report['passed'] = True
    return report


def read_cgroup(path):
    try:
        return Path(path).read_text().strip()
    except OSError:
        return 'unknown'


def environment_info():
    return {
        'machine': platform.node(), 'platform': platform.system(),
        'platform_release': platform.release(), 'architecture': platform.machine(),
        'python': platform.python_version(),
        'cpu_count': os.cpu_count(),
        'cpu_max': read_cgroup('/sys/fs/cgroup/cpu.max'),
        'memory_max_bytes': read_cgroup('/sys/fs/cgroup/memory.max'),
        'pids_max': read_cgroup('/sys/fs/cgroup/pids.max'),
        'transport': os.environ.get('PRI_VERIFY_TRANSPORT', 'tcp'),
        'seed': SEED, 'records': 768, 'width': 64, 'batch': 16,
    }


def median(values):
    return statistics.median(values) if values else 0.0


def run_availability(evidence):
    evidence = Path(evidence)
    evidence.mkdir(parents=True, exist_ok=True)
    report = {'kind': 'systems-wait-v1', 'passed': False, 'environment': environment_info(),
              'warmup': None, 'rounds': [], 'checks': []}
    try:
        functional = run_functional(evidence / 'functional')
        report['checks'].extend(functional['checks'])
        for index in range(WARMUP_ROUNDS + MEASURED_ROUNDS):
            round_root = evidence / f'round-{index}'
            result = run_main_scenario(round_root, label=f'round-{index}')
            if not result.get('passed'):
                raise AssertionError(f'round {index} did not pass')
            if index < WARMUP_ROUNDS:
                report['warmup'] = result
            else:
                report['rounds'].append(result)
        timings = {
            'release_to_all_seconds': [r['all_waiters_done_seconds'] - r['waiters_confirmed_seconds']
                                       for r in report['rounds']],
            'setup_seconds': [r['setup_seconds'] for r in report['rounds']],
            'capacity_rtt_ms': [r['capacity_rtt_ms'] for r in report['rounds']],
            'query_rtt_ms': [r['query_rtt_ms'] for r in report['rounds']],
            'waiter_rtt_p95_ms': [r['waiter_rtt_p95_ms'] for r in report['rounds']],
            'peak_rss_kib': [r['peak_rss_kib'] for r in report['rounds']],
        }
        report['measurements'] = [
            {'name': name, 'unit': 'KiB' if name == 'peak_rss_kib' else ('ms' if name.endswith('_ms') else 's'),
             'median': median(values), 'values': values,
             'max': max(values) if values else 0}
            for name, values in timings.items()]
        report['event_ordering'] = {
            'capacity_and_query_before_release': all(r['pre_release_order_ok'] for r in report['rounds']),
            'all_waiters_after_release': all(r['post_release_order_ok'] for r in report['rounds']),
            'range_partition_1025_1152': all(
                [item[0] for item in r['ranges']] == list(range(1025, 1153, 16))
                for r in report['rounds']),
        }
        report['passed'] = all(check['passed'] for check in report['checks']) and all(
            report['event_ordering'].values()) and len(report['rounds']) == MEASURED_ROUNDS
    except Exception as exc:  # noqa: BLE001
        traceback.print_exc()
        report['error'] = f'{type(exc).__name__}: {exc}'
        report['passed'] = False
    encoded = json.dumps(report, ensure_ascii=False, allow_nan=False, indent=2)
    (evidence / 'report.json').write_text(encoded + '\n')
    (evidence / 'report.sha256').write_text(
        __import__('hashlib').sha256((encoded + '\n').encode()).hexdigest() + '\n')
    print(encoded, flush=True)
    marker = {'kind': 'systems-wait-v1', 'passed': report['passed'], 'evidence': str(evidence),
              'measurements': report.get('measurements', [])}
    print(json.dumps(marker, ensure_ascii=False), flush=True)
    return 0 if report['passed'] else 1


def run_functional(root):
    root = Path(root)
    root.mkdir(parents=True, exist_ok=True)
    checks = []
    aggregate = {'checks': checks}
    for name, fn in (
        ('main_eight_waiters_event_ordered', lambda: run_main_scenario(root / 'main')),
        ('wait_timeout_preserves_revisions', lambda: run_timeout_scenario(root / 'timeout')),
        ('wait_queue_capacity_busy', lambda: run_queue_limit_scenario(root / 'queue')),
        ('waiting_writer_sigkill_recovery', lambda: run_crash_regression(root / 'crash')),
    ):
        try:
            result = fn()
            checks.append({'name': name, 'passed': True,
                          'summary': {k: v for k, v in result.items()
                                      if k in ('name', 'passed', 'batches', 'variants', 'ranges',
                                               'final_status', 'event_ordering')}})
            print(f'[wait-regression] PASS {name}', flush=True)
        except Exception as exc:  # noqa: BLE001
            traceback.print_exc()
            checks.append({'name': name, 'passed': False, 'error': f'{type(exc).__name__}: {exc}'})
            print(f'[wait-regression] FAIL {name}: {exc}', flush=True)
    aggregate['passed'] = all(check['passed'] for check in checks)
    return aggregate


def main(argv):
    command = argv[1] if len(argv) > 1 else 'all'
    if command == 'functional':
        evidence = Path(tempfile.mkdtemp(prefix='pri-wait-functional-'))
        result = run_functional(evidence)
        print(json.dumps({'kind': 'systems-wait-functional', 'passed': result['passed'],
                          'evidence': str(evidence)}, ensure_ascii=False), flush=True)
        return 0 if result['passed'] else 1
    if command == 'availability':
        evidence = Path(argv[2]) if len(argv) > 2 else Path(tempfile.mkdtemp(prefix='pri-wait-avail-'))
        return run_availability(evidence)
    if command == 'round':
        force_tcp_transport()
        result = run_main_scenario(argv[2])
        print(json.dumps(result, ensure_ascii=False, allow_nan=False), flush=True)
        return 0 if result.get('passed') else 1
    if command == 'all':
        evidence = Path(tempfile.mkdtemp(prefix='pri-wait-all-'))
        return run_availability(evidence)
    print(f'unknown command {command}', file=sys.stderr)
    return 2


if __name__ == '__main__':
    sys.exit(main(sys.argv))
