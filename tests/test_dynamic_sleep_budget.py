from __future__ import absolute_import, print_function, unicode_literals

import unittest
from unittest import mock

from pybase import exceptions
from pybase.exceptions import MasterServerException, RegionServerException
from pybase.helpers import region_cache_key


class _RegionClient(object):
    def __init__(self, host, port):
        self.host, self.port = host, port


class _Region(object):
    """Just the two attributes _clear_retry_budget reads off a region."""

    def __init__(self, host, port, region_name):
        self.region_client = _RegionClient(host, port)
        self.region_name = region_name


class _Clock(object):
    """A monotonic source the test advances by hand, so a 60s attempt costs no wall time."""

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
        self._real_time, self._real_sleep = exceptions.monotonic, exceptions.sleep
        exceptions.monotonic = self.clock
        exceptions.sleep = self.slept.append
        exceptions._exception_count.clear()

    def tearDown(self):
        exceptions.monotonic, exceptions.sleep = self._real_time, self._real_sleep
        exceptions._exception_count.clear()

    def _attempts_until_giving_up(self, seconds_per_attempt, limit=500):
        """Drive one failing region and return how many attempts it was allowed."""
        error = RegionServerException(host='rs1', port='16020')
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

    def test_attempts_at_or_above_the_budget_are_abandoned(self):
        """
        call_timeout is configurable, so an attempt can outlast the budget itself. Any reset
        keyed on the gap between failures restarts the episode every time once it does, which
        is the original bug at a new threshold rather than a fix for it.
        """
        for seconds in (exceptions._max_episode_sec,
                        exceptions._max_episode_sec + 1.0,
                        exceptions._max_episode_sec * 10):
            exceptions._exception_count.clear()
            self.assertIsNotNone(self._attempts_until_giving_up(seconds),
                                 'gave up never at %ss per attempt' % seconds)

    def test_the_budget_holds_when_back_off_is_counted_as_elapsed_time(self):
        """The sleep is wall-clock time too, so a fake sleep has to advance the clock."""
        exceptions.sleep = self.clock.advance

        self.assertIsNotNone(self._attempts_until_giving_up(exceptions._max_episode_sec))

    def test_a_fast_failure_still_gets_its_full_retry_count(self):
        """The attempt budget is what bounds a fast failure, and it is unchanged."""
        self.assertEqual(self._attempts_until_giving_up(1.0), exceptions._max_retries + 1)

    def test_the_deadline_ignores_a_wall_clock_jump(self):
        """
        An unreachable region server is exactly when an operator corrects a clock. On time() a
        backwards step would stretch the deadline and a forwards one would cut retries short.
        """
        error = RegionServerException(host='rs1', port='16020')
        self.clock.advance(1.0)
        exceptions._dynamic_sleep(error, 'rs1')
        before = exceptions._exception_count[('RegionServerException', 'rs1')]

        with mock.patch.object(exceptions, 'time', lambda: 0.0, create=True):
            self.clock.advance(1.0)
            exceptions._dynamic_sleep(error, 'rs1')

        after = exceptions._exception_count[('RegionServerException', 'rs1')]
        self.assertEqual(before[1], after[1], 'the episode start must not move with the clock')
        self.assertEqual(after[0], before[0] + 1)

    def test_the_sleep_still_backs_off(self):
        self._attempts_until_giving_up(1.0)

        self.assertEqual(self.slept[0], 0.0)
        self.assertEqual(self.slept, sorted(self.slept), 'back-off must be non-decreasing')
        self.assertGreater(self.slept[-1], self.slept[0])

    def test_an_idle_gap_alone_does_not_restart_the_episode(self):
        """
        The heart of the fix. A long gap between failures is not evidence of recovery, so it
        must not buy more retries: that is what made the previous budget unreachable, and
        rebasing it on a larger threshold would only move the same bug.
        """
        error = RegionServerException(host='rs1', port='16020')
        self.clock.advance(1.0)
        exceptions._dynamic_sleep(error, 'rs1')

        self.clock.advance(exceptions._max_episode_sec * 100)

        self.assertFalse(exceptions._dynamic_sleep(error, 'rs1'),
                         'an idle gap must not hand the episode a fresh budget')

    def test_a_success_clears_the_budget(self):
        """Recovery is the only signal that ends an episode early, so it has to actually work."""
        region = _Region('rs1', '16020', 'table,,1.r1')
        error = RegionServerException(host='rs1', port='16020')
        self.clock.advance(1.0)
        exceptions._dynamic_sleep(error, region_cache_key('rs1', '16020'))
        exceptions._dynamic_sleep(error, 'table,,1.r1')
        self.assertTrue(exceptions._exception_count)

        exceptions._clear_retry_budget(region)

        self.assertFalse(exceptions._exception_count)
        self.assertEqual(self._attempts_until_giving_up(1.0), exceptions._max_retries + 1)

    def test_clearing_one_region_leaves_another_alone(self):
        rs1, rs2 = region_cache_key('rs1', '16020'), region_cache_key('rs2', '16020')
        exceptions._dynamic_sleep(RegionServerException(host='rs1', port='16020'), rs1)
        exceptions._dynamic_sleep(RegionServerException(host='rs2', port='16020'), rs2)

        exceptions._clear_retry_budget(_Region('rs1', '16020', 'table,,1.r1'))

        self.assertEqual([data for _, data in exceptions._exception_count], [rs2])

    def test_a_nameless_region_does_not_clear_unnamed_entries(self):
        """Without the guard a region arriving without a name matches every unnamed entry."""
        exceptions._dynamic_sleep(RegionServerException(host='rs1', port='16020'), None)

        exceptions._clear_retry_budget(_Region('rs9', '16020', None))

        self.assertEqual([data for _, data in exceptions._exception_count], [None])

    def test_clearing_survives_a_region_client_without_host_details(self):
        """Housekeeping on the success path must never turn a working request into a failure."""
        region = _Region('rs1', '16020', 'table,,1.r1')
        del region.region_client.host

        exceptions._clear_retry_budget(region)  # must not raise

    def test_a_successful_metadata_rpc_clears_the_master_budget(self):
        exceptions._dynamic_sleep(MasterServerException('m1', '16000'),
                                  exceptions.master_budget_key('m1', '16000'))
        self.assertTrue(exceptions._exception_count)

        exceptions._clear_master_retry_budget('m1', '16000')

        self.assertFalse(exceptions._exception_count)

    def test_each_master_is_budgeted_separately(self):
        """
        hbase_global_client keeps one client per cluster in a single process. On a shared key a
        healthy cluster's metadata success cleared a failing cluster's budget on every lookup,
        which handed the failing one unlimited retries.
        """
        for host in ('m1', 'm2'):
            exceptions._dynamic_sleep(MasterServerException(host, '16000'),
                                      exceptions.master_budget_key(host, '16000'))

        exceptions._clear_master_retry_budget('m1', '16000')

        self.assertEqual([data for _, data in exceptions._exception_count],
                         [exceptions.master_budget_key('m2', '16000')])

    def test_clearing_the_master_leaves_regions_alone(self):
        rs1 = region_cache_key('rs1', '16020')
        exceptions._dynamic_sleep(RegionServerException(host='rs1', port='16020'), rs1)
        exceptions._dynamic_sleep(MasterServerException('m1', '16000'),
                                  exceptions.master_budget_key('m1', '16000'))

        exceptions._clear_master_retry_budget('m1', '16000')

        self.assertEqual([data for _, data in exceptions._exception_count], [rs1])

    def test_a_master_with_no_address_falls_back_to_the_quorum(self):
        """
        A master that never connected raises MasterServerException(None, None). Keying that on
        the address raises TypeError straight out of the handler, so _recreate_master_client
        never runs and the master can never come back.
        """
        key = exceptions.master_budget_key(None, None, 'zk1,zk2')

        self.assertEqual(key, ('master', 'zk1,zk2'))
        self.assertTrue(exceptions._dynamic_sleep(MasterServerException(None, None), key))

    def test_the_handler_survives_a_master_with_no_address(self):
        """The whole point: backoff and reconnection must still be reachable."""
        error = MasterServerException(None, None)
        client = mock.Mock(zkquorum='zk1,zk2', master_client=None)

        error._handle_exception(client)  # must not raise TypeError

        client._recreate_master_client.assert_called_once()

    def test_recovery_clears_an_episode_opened_without_an_address(self):
        """The outage that began with no master address is the one this recovery ends."""
        exceptions._dynamic_sleep(MasterServerException(None, None),
                                  exceptions.master_budget_key(None, None, 'zk1,zk2'))

        exceptions._clear_master_retry_budget('m1', '16000', 'zk1,zk2')

        self.assertFalse(exceptions._exception_count)

    def test_an_integer_port_does_not_raise(self):
        """
        The regression. A region server's port is a string but a master's is an int, so routing
        it through region_cache_key, which concatenates, raised TypeError on the success path of
        _discover_region and broke every region lookup. Production, not a corner case.
        """
        self.assertEqual(exceptions.master_budget_key('m1', 16000), ('master', 'm1:16000'))

    def test_every_address_spelling_gives_one_key(self):
        """
        MasterServerException encodes str to bytes in __init__, while _discover_region passes
        the client's raw values. The failure and the recovery must land on the same key or the
        budget is never cleared.
        """
        keys = {exceptions.master_budget_key(h, p)
                for h, p in [('m1', 16000), ('m1', '16000'), (b'm1', b'16000'), (b'm1', 16000)]}

        self.assertEqual(keys, {('master', 'm1:16000')})

    def test_a_master_key_cannot_collide_with_a_region(self):
        """Same host and port, different roles: the namespace is what keeps them apart."""
        self.assertNotEqual(exceptions.master_budget_key('h', '16000'),
                            region_cache_key('h', '16000'))

    def test_a_stale_episode_is_what_clearing_prevents(self):
        """
        Why every success path has to signal recovery, not just get() and _mutate(): an entry
        left behind by a healed region makes its next, unrelated failure give up immediately.
        """
        error = RegionServerException(host='rs1', port='16020')
        self.clock.advance(1.0)
        exceptions._dynamic_sleep(error, 'rs1')

        self.clock.advance(exceptions._max_episode_sec * 2)

        self.assertFalse(exceptions._dynamic_sleep(error, 'rs1'), 'stale episode, no retries')

    def test_regions_are_budgeted_separately(self):
        """One sick region server must not spend the budget of a healthy one."""
        self._attempts_until_giving_up(60.0)

        other = RegionServerException(host='rs2', port='16020')
        self.clock.advance(1.0)

        self.assertTrue(exceptions._dynamic_sleep(other, 'rs2'))


if __name__ == '__main__':
    unittest.main()
