"""SIGKILL recovery across independent directories at compaction boundaries.

Each subtest gets its own empty directory. The service is killed either before
the manifest replacement or after the durable publication of a compaction.
Reopening must expose exactly the confirmed write batches (queries match the
recovered revision history), and a subsequent batch must commit and become
queryable in the same directory.
"""
import tempfile
import unittest
from pathlib import Path

from tools.harness import Oracle, Service, delete, mutate, query, replace


class CrashRecoveryTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='pri-crash2-')
        self.root = Path(self.temp.name)
        self.addCleanup(self.temp.cleanup)
        self.history = []

    def commit(self, service, *operations):
        result = service.request(mutate(*operations))
        self.assertTrue(result['ok'], result)
        self.history.extend(operations)
        return result

    def expect_all(self, service):
        oracle = Oracle()
        oracle.advance(self.history, len(self.history))
        for probe in (query('red'), query('red', 'red'), query('blue', 'red', mode='all'),
                      query('missing',), query('red', 'blue')):
            self.assertEqual(service.request(probe), oracle.expected(probe))

    def recover_case(self, durable):
        directory = self.root / f'compact-{durable}'
        barriers = self.root / f'barriers-{durable}'
        stage = 'compact' + ('_after_durable' if durable else '_before_manifest')
        with Service(directory, barriers) as service:
            # Three L0 segments: below the fan-in of four, so the worker is idle
            # until the next write after the barrier is armed.
            for batch in range(3):
                self.commit(service, replace(f'a-{batch}', 'red red'),
                            replace(f'b-{batch}', 'red blue'), replace(f'c-{batch}', 'blue red'))
            service.arm(stage)
            # The fourth write wakes the worker, which parks at the barrier.
            self.commit(service, replace('f', 'red red new'))
            service.entered(stage)
            service.shutdown(kill=True)
        with Service(directory) as reopened:
            status = reopened.request({'op': 'status'})
            self.assertTrue(status['ok'], status)
            self.assertEqual(status['upper'], len(self.history))
            self.expect_all(reopened)
            # Continue writing after recovery; background compaction must work.
            self.commit(reopened, replace('g', 'green green'), delete('b'),
                        replace('a', 'red new'))
            compacted = reopened.request({'op': 'compact'})
            self.assertTrue(compacted['ok'], compacted)
            self.expect_all(reopened)
            follow = reopened.request(query('green', 'green'))
            self.assertEqual([match['id'] for match in follow['matches']], ['g'])
        # A second reopen keeps the same answers and supports another batch.
        with Service(directory) as again:
            self.expect_all(again)
            self.commit(again, replace('h', 'red red'))
            self.expect_all(again)

    def test_sigkill_before_compaction_manifest(self):
        self.recover_case(False)

    def test_sigkill_after_durable_compaction(self):
        self.recover_case(True)


if __name__ == '__main__':
    unittest.main()
