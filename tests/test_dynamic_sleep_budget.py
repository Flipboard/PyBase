from __future__ import absolute_import, print_function, unicode_literals

import unittest

from pybase import exceptions
from pybase.exceptions import RegionServerException


class _Clock(object):
    """A time source the test advances by hand, so a 60s attempt costs no wall time."""

    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now

    def advance(self, seconds):
        self.now += seconds


class TestDynamicSleepBudget(unittest.TestCase):
    """
    The retry budget has to bound wall-clock time, not just attempts.

    Flipboard/engineering#877: a read against an unresponsive region server returns only after
    call_timeout (60s), and the budget used to restart whenever the gap since the last failure
    exceeded ~21.8s. A 60s gap always did, so the budget never applied.
    """

    def setUp(self):
        self.clock = _Clock()
        self.slept = []
        self._real_time, self._real_sleep = exceptions.time, exceptions.sleep
        exceptions.time = self.clock
        exceptions.sleep = self.slept.append
        exceptions._exception_count.clear()

    def tearDown(self):
        exceptions.time, exceptions.sleep = self._real_time, self._real_sleep
        exceptions._exception_count.clear()

    def _attempts_until_giving_up(self, seconds_per_attempt, limit=500):
        """Drive one failing region and return how many attempts it was allowed."""
        error = RegionServerException(host='rs1', port=16020)
        for attempt in range(1, limit + 1):
            self.clock.advance(seconds_per_attempt)
            if not exceptions._dynamic_sleep(error, 'rs1'):
                return attempt
        return None

    def test_a_slow_failure_is_abandoned(self):
        """The regression: 60s per attempt is the stalled-read case that hung for hours."""
        attempts = self._attempts_until_giving_up(60.0)

        self.assertIsNotNone(attempts, 'a 60s-per-attempt failure must not retry forever')
        # The episode starts at the first failure and overruns the budget before the attempt
        # that notices, so two attempts of slack is the real bound, not one.
        self.assertLessEqual(attempts * 60.0, exceptions._max_episode_sec + 2 * 60.0)

    def test_a_failure_slower_than_the_old_reset_window_is_abandoned(self):
        """22s used to be the cliff: one second either side decided forever versus 8 attempts."""
        for seconds in (21.0, 22.0, 30.0, 120.0):
            exceptions._exception_count.clear()
            self.assertIsNotNone(self._attempts_until_giving_up(seconds),
                                 'gave up never at %ss per attempt' % seconds)

    def test_a_fast_failure_still_gets_its_full_retry_count(self):
        """The attempt budget is what bounds a fast failure, and it is unchanged."""
        self.assertEqual(self._attempts_until_giving_up(1.0), exceptions._max_retries + 1)

    def test_the_sleep_still_backs_off(self):
        self._attempts_until_giving_up(1.0)

        self.assertEqual(self.slept[0], 0.0)
        self.assertEqual(self.slept, sorted(self.slept), 'back-off must be non-decreasing')
        self.assertGreater(self.slept[-1], self.slept[0])

    def test_recovery_starts_a_fresh_episode(self):
        """A region that failed, recovered, and failed again much later is not still on trial."""
        error = RegionServerException(host='rs1', port=16020)
        self.clock.advance(1.0)
        exceptions._dynamic_sleep(error, 'rs1')

        self.clock.advance(exceptions._max_episode_sec * 2)

        self.assertEqual(self._attempts_until_giving_up(1.0), exceptions._max_retries + 1)

    def test_regions_are_budgeted_separately(self):
        """One sick region server must not spend the budget of a healthy one."""
        self._attempts_until_giving_up(60.0)

        other = RegionServerException(host='rs2', port=16020)
        self.clock.advance(1.0)

        self.assertTrue(exceptions._dynamic_sleep(other, 'rs2'))


if __name__ == '__main__':
    unittest.main()
