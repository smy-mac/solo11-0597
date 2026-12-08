import json
from contextlib import closing
import socket
import subprocess
import tempfile
import unittest
from pathlib import Path

from tools.harness import CLI, Oracle, Service, delete, mutate, query, replace, spawn


class ServiceTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='pri-test-')
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.data = self.root / 'data'
        self.barriers = self.root / 'barriers'
        self.history = []

    def commit(self, service, *ops):
        result = service.call(mutate(*ops))
        first = len(self.history) + 1
        self.history.extend(ops)
        self.assertEqual(result, {'ok': True, 'first_revision': first, 'last_revision': len(self.history)})

    def expect(self, service, request, upper=None, response=None):
        if upper is None:
            upper = len(self.history)
        model = Oracle()
        model.advance(self.history, upper)
        if response is None:
            response = service.call(request)
        self.assertEqual(response, model.expected(request))

    def reject_open(self, code):
        with spawn([*CLI, '--dir', str(self.data), 'serve', '--port', '0'],
                   stdout=subprocess.PIPE) as proc:
            try:
                stdout, _ = proc.communicate(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.communicate(timeout=5)
                raise
            self.assertEqual(proc.returncode, 1)
            self.assertEqual(json.loads(stdout)['error']['code'], code)

    def status(self, service, compact=False):
        result = service.call({'op': 'compact' if compact else 'status'})
        self.assertTrue(result['ok'], result)
        return result

    def references(self):
        payload = (self.data / 'MANIFEST').read_bytes().split(b'\n', 2)[-1]
        return {name for name, _ in json.loads(payload)['segments']}

    def files(self):
        return {file.name for file in self.data.glob('seg-*.pri')}

    def test_queries_batches_and_validation(self):
        with Service(self.data) as service:
            self.commit(service, replace('a', '红 红 红 ＡＢＣ Straße Ⅷ foo_bar'),
                        replace('b', '红 蓝 红'), replace('final', 'left'), replace('final', 'right'),
                        replace('empty', ''), delete('unknown'))
            self.commit(service, replace('c', '红 红'), replace('d', 'red left'),
                        replace('e', 'right red'), replace('b', '蓝 红'))
            for probe in (query('红', '红'), query('红', '红', limit=1), query('abc', 'STRASSE', 'Ⅷ', 'foo_bar'),
                          query('红', '蓝', mode='all'), query('left', 'right', mode='all'),
                          query('红', '红', mode='all'), query('left'), query('unknown')):
                self.expect(service, probe)
            self.commit(service, delete('a'), replace('d', 'right'), replace('unknown', '重 建'))
            for probe in (query('红', '红'), query('left', 'right'), query('abc'), query('重', '建')):
                self.expect(service, probe)
            before = self.status(service)['upper']
            for message in (mutate(replace('bad', 'ghost'), replace('bad2', 'x ' * 257)),
                            mutate(replace('bad', 'x' * 8193)), mutate(replace('bad', 'x' * 129)),
                            mutate(*(delete(str(i)) for i in range(17))), query('two words'),
                            query(*['x'] * 9), query('x', limit=65)):
                self.assertEqual(service.call(message)['error']['code'], 'invalid_request')
            if service.pipe_mode:
                from positional_run_index.__main__ import read_frame
                from positional_run_index.local import Channel
                lane, fds = service.take_channel()
                channel = Channel(*fds)
                channel.sendall(b' ' * (192 * 1024 + 1))
                result = read_frame(channel, 5)
                service.return_channel(lane)
            else:
                with socket.create_connection(('127.0.0.1', service.port), timeout=5) as sock:
                    sock.sendall(b' ' * (192 * 1024 + 1))
                    with closing(sock.makefile('rb')) as stream:
                        result = json.loads(stream.readline())
            self.assertEqual(result['error']['code'], 'invalid_request')
            self.reject_open('directory_locked')
            self.assertEqual(self.status(service)['upper'], before)
            self.expect(service, query('ghost'))

    def test_capacity_rejection_preserves_revisions(self):
        with Service(self.data) as service:
            for start in range(0, 4096, 16):
                operations = [delete(f'id-{n:04}') for n in range(start, start + 16)]
                result = service.request(mutate(*operations))
                self.assertEqual(result, {'ok': True, 'first_revision': start + 1,
                                          'last_revision': start + 16})
                if start % 256 == 240:
                    self.assertTrue(service.request({'op': 'compact'})['ok'])
            rejected = service.call(mutate(replace('id-0000', 'ghost'), delete('overflow')))
            self.assertEqual(rejected['error']['code'], 'capacity')
            status = self.status(service)
            self.assertEqual(status['capacity_rejections'], 1)
            self.assertEqual(status['upper'], 4096)
            probe = query('ghost')
            self.assertEqual(service.call(probe), {'ok': True, 'upper': 4096, 'matches': [], 'truncated': False})
            self.assertEqual(service.call(mutate(replace('id-0000', 'live')))['last_revision'], 4097)
            self.assertEqual(service.call(query('live'))['matches'],
                             [{'id': 'id-0000', 'revision': 4097, 'positions': [0]}])

    def test_pinned_query_and_partial_merges(self):
        with Service(self.data, self.barriers) as service:
            self.commit(service, replace('a', 'red red'), replace('b', 'red red'))
            for i in range(2):
                self.commit(service, replace(f'initial{i}', 'left'))
            service.arm('compact_selected')
            self.commit(service, replace('last', 'right'))
            service.entered('compact_selected')
            old_files = self.references()
            old_upper = len(self.history)
            probe = query('red', 'red')
            service.arm('query_snapshot')
            with service.client(probe) as pending:
                service.entered('query_snapshot')
                self.commit(service, delete('a'), replace('b', 'blue red'), replace('c', 'red red'))
                service.release('compact_selected')
                status = self.status(service, compact=True)
                self.assertEqual(status['levels'][1]['segments'], 1)
                self.assertGreater(status['retired_bytes'], 0)
                self.assertLessEqual(old_files, self.files())
                self.expect(service, probe)
                service.release('query_snapshot')
                self.expect(service, probe, old_upper, pending.result())
            self.assertTrue(old_files.isdisjoint(self.files()))
            # The next L0 merge selects the tombstone, but leaves the old L1 posting.
            for i in range(3):
                self.commit(service, replace(f'next{i}', 'red blue'))
            self.assertEqual(self.status(service, compact=True)['levels'][1]['segments'], 2)
            self.expect(service, probe)
            for i in range(8):
                self.commit(service, replace(f'next{i}', 'blue red red'))
            self.assertEqual(self.status(service, compact=True)['levels'][2]['segments'], 1)
            self.expect(service, probe)
        with Service(self.data) as service:
            self.expect(service, probe)
            self.assertEqual(self.status(service)['levels'][2]['segments'], 1)

    def crash_case(self, operation, durable, directory):
        self.data = directory
        self.barriers = directory.with_suffix('.barriers')
        self.history = []
        stage = operation + ('_after_durable' if durable else '_before_manifest')
        variants = (replace('a', 'new new'), delete('b'), replace('c', 'new red'))
        with Service(self.data, self.barriers) as service:
            self.commit(service, replace('a', 'red red'), replace('b', 'red blue'))
            if operation == 'compact':
                self.commit(service, *variants)
                self.commit(service, replace('d', 'blue new'))
            before = self.references()
            service.arm(stage)
            if operation == 'write':
                with service.client(mutate(*variants)) as pending:
                    service.entered(stage)
                    service.shutdown(kill=True)
                    self.assertFalse(pending.result()['ok'])
                if durable:
                    self.history.extend(variants)
            else:
                self.commit(service, replace('e', 'red red new'))
                service.entered(stage)
                service.shutdown(kill=True)
            root_after_kill = self.references()
            self.assertTrue(root_after_kill <= self.files())
            self.assertEqual(bool(self.files() - root_after_kill), operation == 'compact' or not durable)
            if operation == 'write':
                self.assertEqual(len(root_after_kill - before), int(durable))
            else:
                self.assertEqual(len(before - root_after_kill), 3 if durable else 0)
        temp = self.data / ('.tmp-seg-' + '0' * 32 + '.pri')
        temp.write_bytes(b'unpublished test artifact')
        unrelated = self.data / 'notes.txt'
        unrelated.touch()
        with Service(self.data) as reopened:
            for probe in (query('red'), query('red', 'red'), query('new', 'new'), query('new', 'red'),
                          query('red', 'blue', mode='all'), query('blue', 'new'), query('missing')):
                self.expect(reopened, probe)
            status = self.status(reopened, compact=True)
            self.assertEqual(status['upper'], len(self.history))
            self.assertFalse(temp.exists())
            self.assertTrue(unrelated.exists())
            self.assertEqual(self.files(), self.references())
            if operation == 'compact':
                self.assertEqual(status['compactions'], 1)
                self.assertTrue((self.files() & root_after_kill) if durable else not (self.files() & root_after_kill))

    def test_sigkill_write_and_compaction_boundaries(self):
        for operation in ('write', 'compact'):
            for durable in (False, True):
                with self.subTest(operation=operation, durable=durable):
                    self.crash_case(operation, durable, self.root / f'{operation}-{durable}')

    def test_corrupt_referenced_segment_rejected(self):
        with Service(self.data) as service:
            self.commit(service, replace('a', 'only term'))
        segment = self.data / next(iter(self.references()))
        with segment.open('r+b') as handle:
            header = handle.read(72)
            start = int.from_bytes(header[8:16], 'big')
            handle.seek(start)
            byte = handle.read(1)[0]
            handle.seek(start)
            handle.write(bytes([byte ^ 1]))
        self.reject_open('open_failed')
        self.assertTrue(segment.exists())
