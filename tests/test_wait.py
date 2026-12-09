"""End-to-end regression for the optional mutate wait_ms segment-slot budget.

These tests drive the real service subprocess over TCP with the seed 27183
workload. The heavy eight-client availability scenario and the crash/timeout
cases live in tools/wait_regression.py so they can also run as a standalone
availability report (warmup + three measured rounds).
"""
import tempfile
import unittest
from pathlib import Path

import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from tools import wait_regression as wr


@unittest.skipUnless(wr.tcp_available(), 'loopback TCP is unavailable; wait concurrency regression requires TCP')
class WaitBudgetTests(unittest.TestCase):
    def setUp(self):
        wr.force_tcp_transport()
        self.temp = tempfile.TemporaryDirectory(prefix='pri-wait-test-')
        self.root = Path(self.temp.name)

    def tearDown(self):
        self.temp.cleanup()

    def test_eight_waiters_availability_and_revision_history(self):
        result = wr.run_main_scenario(self.root / 'main')
        self.assertTrue(result['passed'], result)
        self.assertEqual([item[0] for item in result['ranges']], list(range(1025, 1153, 16)))
        self.assertTrue(result['post_release_order_ok'])
        self.assertGreater(result['waiter_rtt_p95_ms'], 0)
        # The budgets were 20s; the whole release drain finished in seconds.
        self.assertLess(result['all_waiters_done_seconds'] - result['waiters_confirmed_seconds'], 15)

    def test_wait_timeout_consumes_no_revision(self):
        result = wr.run_timeout_scenario(self.root / 'timeout')
        self.assertTrue(result['passed'], result)

    def test_wait_queue_cap_rejects_17th_with_busy(self):
        result = wr.run_queue_limit_scenario(self.root / 'queue')
        self.assertTrue(result['passed'], result)

    def test_sigkill_during_waiting_writes(self):
        result = wr.run_crash_regression(self.root / 'crash')
        self.assertTrue(result['passed'], result)
        self.assertTrue(result['variants']['no_durable_wait']['passed'])
        self.assertTrue(result['variants']['durable_wait_reply_unsent']['passed'])


if __name__ == '__main__':
    unittest.main()
