import json
import os
import subprocess
import tempfile
import unittest
from hashlib import sha256
from pathlib import Path
from unittest import mock

from positional_run_index import segment
from positional_run_index.segment import HEADER, Corrupt, open_segment
from positional_run_index.v1 import write_segment as write_v1
from positional_run_index.v2 import SegmentV2, write_segment as write_v2
from tools.harness import (CLI, Oracle, Service, delete, mutate, query,
                           replace, spawn)


def write_manifest(directory, segments, upper, generation=1, compactions=0):
    payload = json.dumps({'generation': generation, 'upper': upper,
                          'compactions': compactions,
                          'segments': [[Path(path).name, level] for path, level in segments]},
                         separators=(',', ':')).encode()
    (Path(directory) / 'MANIFEST').write_bytes(
        b'PRIM1\n' + sha256(payload).hexdigest().encode() + b'\n' + payload)


def rows_from(words_by_doc):
    """words_by_doc maps doc id to (revision, list of tokens)."""
    rows = []
    for doc, (rev, words) in words_by_doc.items():
        positions = {}
        for index, term in enumerate(words):
            positions.setdefault(term, []).append(index)
        for term, hits in positions.items():
            rows.append((term, doc, rev, hits))
    rows.sort()
    return rows


def table_from(words_by_doc):
    """Document table records: doc id to (revision, deleted flag)."""
    return {doc: (rev, False) for doc, (rev, _words) in words_by_doc.items()}


def rewrite_checksum(path):
    with open(path, 'r+b') as handle:
        raw = handle.read()
    fields = HEADER.unpack(raw[:HEADER.size])[:-1]
    checksum = sha256(HEADER.pack(*fields, bytes(32))[:-32])
    checksum.update(raw[HEADER.size:])
    with open(path, 'r+b') as handle:
        handle.seek(0)
        handle.write(HEADER.pack(*fields, checksum.digest()))


class SegmentV2Tests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='pri-v2-')
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)

    def build(self, words_by_doc, name='seg.pri'):
        path = self.root / name
        write_v2(path, table_from(words_by_doc), rows_from(words_by_doc))
        upper = max(rev for rev, _ in words_by_doc.values())
        return open_segment(path, 2, upper)

    def test_v2_magic_and_smaller_than_v1(self):
        words_by_doc = {f'doc-{index:04}': (index + 1, f't{index % 7} red blue'.split())
                        for index in range(128)}
        table = table_from(words_by_doc)
        rows = rows_from(words_by_doc)
        v1_path, v2_path = self.root / 'v1.pri', self.root / 'v2.pri'
        write_v1(v1_path, table, rows)
        write_v2(v2_path, table, rows)
        with open(v2_path, 'rb') as handle:
            self.assertEqual(handle.read(8), segment.MAGIC_V2)
        self.assertLess(v2_path.stat().st_size, v1_path.stat().st_size)
        seg = self.build(words_by_doc)
        self.assertIsInstance(seg, SegmentV2)
        self.assertEqual([doc for doc, _, _ in seg.lookup('red')][:3],
                         sorted(words_by_doc)[:3])

    def test_term_lookup_does_not_read_whole_posting(self):
        # One term spans a posting range well above the 4 KiB read buffer.
        docs = {f'doc-{index:04}': (index + 1, ['shared'] * 64) for index in range(512)}
        seg = self.build(docs)
        entry = next(seg.entry(i) for i in range(seg.terms) if seg.entry(i)[0] == 'shared')
        self.assertGreater(entry[2], 8192)
        observed = []
        real_pread = os.pread

        def tracking(fd, length, offset):
            observed.append(length)
            return real_pread(fd, length, offset)

        with mock.patch('positional_run_index.segment.os.pread', side_effect=tracking):
            matches = list(seg.lookup('shared'))
        self.assertEqual(len(matches), 512)
        self.assertTrue(observed, 'lookup performed no reads')
        self.assertLessEqual(max(observed), 4096)
        self.assertLess(sum(observed), entry[2] * 2)
        # A missing term only probes dictionary pages.
        with mock.patch('positional_run_index.segment.os.pread', side_effect=tracking):
            self.assertEqual(list(seg.lookup('absent-term')), [])

    def test_valid_checksum_but_invalid_records_rejected(self):
        docs = {f'doc-{index:04}': (index + 1, ['red', 'red']) for index in range(8)}
        good = self.build(docs, 'good.pri')
        good_post = good.post
        good.close()
        # Flip the first posting byte after recomputing the checksum: the
        # leading docno delta becomes a non-canonical oversized varint.
        broken = self.root / 'broken-docno.pri'
        broken.write_bytes((self.root / 'good.pri').read_bytes())
        with open(broken, 'r+b') as handle:
            handle.seek(good_post)
            handle.write(bytes([0x80]))
        rewrite_checksum(broken)
        with self.assertRaises(Corrupt):
            open_segment(broken, 2, 8)

        # A zero position delta is an invalid position record.
        broken_pos = self.root / 'broken-position.pri'
        broken_pos.write_bytes((self.root / 'good.pri').read_bytes())
        with open(broken_pos, 'r+b') as handle:
            handle.seek(good_post + 2)
            handle.write(bytes([0]))
        rewrite_checksum(broken_pos)
        with self.assertRaises(Corrupt):
            open_segment(broken_pos, 2, 8)

        # A posting referencing a tombstoned document is an invalid owner even
        # though the recomputed checksum covers the tampered bytes.
        tomb_path = self.root / 'tomb.pri'
        tomb_path.write_bytes((self.root / 'good.pri').read_bytes())
        raw = bytearray(tomb_path.read_bytes())
        # Doc table first row: count(1 byte) + id length prefix + id bytes +
        # revision varint, then the one-byte deletion flag.
        flag_offset = HEADER.size + 1 + 1 + len(b'doc-0000') + 1
        self.assertEqual(raw[flag_offset], 0)
        raw[flag_offset] = 1
        tomb_path.write_bytes(raw)
        rewrite_checksum(tomb_path)
        with self.assertRaises(Corrupt):
            open_segment(tomb_path, 2, 8)

    def test_missing_referenced_segment_rejected(self):
        words_by_doc = {'a': (1, ['red'])}
        path = self.root / f'seg-{"b" * 32}.pri'
        write_v2(path, table_from(words_by_doc), rows_from(words_by_doc))
        write_manifest(self.root, [(path, 2)], upper=1)
        path.unlink()
        with spawn([*CLI, '--dir', str(self.root), 'serve', '--port', '0'],
                   stdout=subprocess.PIPE) as proc:
            stdout, _ = proc.communicate(timeout=10)
            self.assertEqual(proc.returncode, 1)
            self.assertEqual(json.loads(stdout)['error']['code'], 'open_failed')


class OnlineUpgradeTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='pri-upgrade-')
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.data = self.root / 'data'
        self.barriers = self.root / 'barriers'
        self.history = []

    def frozen_v1_directory(self):
        """Build a directory whose active segments are frozen version 1 files."""
        self.data.mkdir()
        words_by_doc = {}
        for index in range(32):
            doc = f'old-{index:03}'
            words = ['red', 'blue'] + ([f'w{index % 5}'] * 2)
            words_by_doc[doc] = (index + 1, words)
            self.history.append(replace(doc, ' '.join(words)))
        segment_path = self.data / f'seg-{"a" * 32}.pri'
        write_v1(segment_path, table_from(words_by_doc), rows_from(words_by_doc))
        write_manifest(self.data, [(segment_path, 2)], upper=len(words_by_doc),
                       generation=2, compactions=1)
        with open(segment_path, 'rb') as handle:
            self.assertEqual(handle.read(8), segment.MAGIC_V1)
        return words_by_doc

    def expect(self, service, request, upper=None):
        if upper is None:
            upper = len(self.history)
        oracle = Oracle()
        oracle.advance(self.history, upper)
        self.assertEqual(service.request(request), oracle.expected(request))

    def test_frozen_directory_opens_without_rewrite(self):
        self.frozen_v1_directory()
        original = {path.name: path.stat().st_size for path in self.data.glob('seg-*.pri')}
        with Service(self.data) as service:
            # Startup succeeded and the original v1 active segment is untouched.
            self.assertEqual({path.name: path.stat().st_size
                              for path in self.data.glob('seg-*.pri')}, original)
            self.expect(service, query('red', 'blue', mode='all'))
            self.expect(service, query('w1', 'w2', mode='all'))
            # New writes publish version 2 while v1 stays live (mixed versions).
            ops = [replace('new-000', 'red green'), replace('new-001', 'red red green'),
                   delete('old-001')]
            result = service.request(mutate(*ops))
            self.assertTrue(result['ok'], result)
            self.history.extend(ops)
            self.expect(service, query('red'))
            self.expect(service, query('red', 'red'))
            status = service.request({'op': 'compact'})
            self.assertTrue(status['ok'], status)
            self.expect(service, query('red', 'blue', mode='all'))
            self.expect(service, query('green', 'red'))
        # After restart every segment is still readable and results match.
        with Service(self.data) as service:
            self.expect(service, query('red'))
            self.expect(service, query('green', 'red'))
            self.expect(service, query('zzzmissing'))
            magics = {}
            for path in self.data.glob('seg-*.pri'):
                with open(path, 'rb') as handle:
                    magics[path.name] = handle.read(8)
            self.assertIn(segment.MAGIC_V2, set(magics.values()))

    def test_pinned_view_spans_writes_and_mixed_compaction(self):
        self.frozen_v1_directory()
        with Service(self.data, self.barriers) as service:
            old_upper = len(self.history)
            probe = query('red', 'blue', mode='all')
            service.arm('query_snapshot')
            with service.client(probe) as pending:
                service.entered('query_snapshot')
                ops = [replace('old-000', 'purple purple'), delete('old-002'),
                       replace('fresh', 'red blue')]
                result = service.request(mutate(*ops))
                self.assertTrue(result['ok'], result)
                new_upper = result['last_revision']
                status = service.request({'op': 'compact'})
                self.assertTrue(status['ok'], status)
                # Later queries see replacements and deletions.
                self.history.extend(ops)
                self.expect(service, query('purple'))
                self.assertEqual(service.request(query('zzzmissing'))['matches'], [])
                service.release('query_snapshot')
                # The pinned query still answers at its captured upper bound.
                pinned = pending.result()
                oracle = Oracle()
                oracle.advance(self.history[:old_upper], old_upper)
                self.assertEqual(pinned, oracle.expected(probe))
                self.assertEqual(pinned['upper'], old_upper)
                self.assertNotEqual(new_upper, old_upper)

    def test_capacity_rejection_keeps_revision_upper(self):
        self.frozen_v1_directory()
        with Service(self.data) as service:
            status = service.request({'op': 'status'})
            upper_before = status['upper']
            room = 4096 - upper_before
            # Fill every remaining document ID; the very next new ID is rejected.
            for start in range(room):
                operations = [delete(f'fill-{start:05}')]
                result = service.request(mutate(*operations))
                self.assertTrue(result['ok'], result)
                self.history.extend(operations)
            overflow = mutate(replace('one-too-many', 'red'))
            result = service.request(overflow)
            self.assertEqual(result['error']['code'], 'capacity')
            rejected_upper = 4096
            self.assertEqual(service.request({'op': 'status'})['upper'], rejected_upper)
            # Rejected batches never consume a revision.
            again = service.request(mutate(replace('also-too-many', 'blue')))
            self.assertEqual(again['error']['code'], 'capacity')
            self.assertEqual(service.request({'op': 'status'})['upper'], rejected_upper)
            # Replacing a known ID needs no new document slot and still commits.
            follow_up = [replace('fill-00000', 'green green')]
            accepted = service.request(mutate(*follow_up))
            self.assertEqual(accepted['first_revision'], rejected_upper + 1)
            self.history.extend(follow_up)
            self.expect(service, query('green', 'green'))

    def test_continue_writes_after_reopen(self):
        self.frozen_v1_directory()
        with Service(self.data) as service:
            ops = [replace(f'reopen-{index}', 'red blue green') for index in range(4)]
            self.assertTrue(service.request(mutate(*ops))['ok'])
            self.history.extend(ops)
        with Service(self.data) as service:
            self.expect(service, query('red', 'blue', 'green', mode='all'))
            more = [replace('post-reopen', 'echo echo')]
            self.assertTrue(service.request(mutate(*more))['ok'])
            self.history.extend(more)
            self.expect(service, query('echo', 'echo'))
            status = service.request({'op': 'compact'})
            self.assertTrue(status['ok'], status)
            self.expect(service, query('echo', 'echo'))


if __name__ == '__main__':
    unittest.main()
