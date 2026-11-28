from __future__ import absolute_import, print_function, unicode_literals

import time
import unittest
from concurrent.futures import ThreadPoolExecutor

from pybase import exceptions
from pybase.client import MainClient
from pybase.exceptions import RegionMovedException


class _FakeRegionClient(object):
    """Stands in for a region client, recording which one parsed what."""

    def __init__(self, host):
        self.host = host
        self.port = '16020'
        self.parsed = []

    def _parse_exception(self, name, value):
        self.parsed.append(name)
        return RegionMovedException(region_client=self)

    def _send_request(self, rq, _async=False):
        return self.response


class _FakeRegion(object):
    def __init__(self, host, name):
        self.region_client = _FakeRegionClient(host)
        self.region_name = name


class _ScanResponse(object):
    """A scan response that reports no further results, so the continuation loop ends."""

    scanner_id = 1
    more_results_in_region = False
    cells = []

    def __init__(self):
        self.results = []


class _Exc(object):
    def __init__(self, name=''):
        self.name = name
        self.value = ''


class _RowResult(object):
    """One resultOrException entry: an error when named, otherwise a row that came back."""

    def __init__(self, name=''):
        self.exception = _Exc(name)


class _RegionActionResult(object):
    def __init__(self, name, rows=()):
        self.exception = _Exc(name)
        self.resultOrException = [_RowResult(r) for r in rows]


class _Response(object):
    def __init__(self, *results):
        self.regionActionResult = [r if isinstance(r, _RegionActionResult)
                                   else _RegionActionResult(r) for r in results]


class TestGetManyAttribution(unittest.TestCase):
    """A bulk response must be attributed to the region that produced it."""

    def setUp(self):
        self.client = MainClient.__new__(MainClient)
        self.client.call_timeout = 5
        self.regions = {b'rs1': _FakeRegion('rs1', b'table,,1.r1'),
                        b'rs2': _FakeRegion('rs2', b'table,,2.r2')}
        self.client._find_hosting_region = lambda table, key: self.regions[key]

    def test_an_error_is_parsed_by_its_own_region_client(self):
        """
        _parse_exception stamps region_client=self onto what it builds, and that object is what
        _handle_exception later purges and backs off against. Parsing rs2's error with rs1's
        client takes a healthy region server out of the cache instead of the failing one.
        """
        with ThreadPoolExecutor(2) as pool:
            for key, region in self.regions.items():
                # The error must be on the FIRST submitted region: the stale variable this guards
                # against holds the LAST one, so putting it on rs2 would pass either way.
                response = _Response('SomeRegionError' if key == b'rs1' else '')
                region.region_client._send_request = \
                    lambda rq, _async=False, r=response: pool.submit(lambda: r)

            self.client.get_many('table', [b'rs1', b'rs2'], families={b'cf': [b'q']})

        self.assertEqual(self.regions[b'rs1'].region_client.parsed, ['SomeRegionError'])
        self.assertEqual(self.regions[b'rs2'].region_client.parsed, [],
                         'a healthy region must not be blamed for another region error')

    def test_only_the_regions_that_succeeded_are_cleared(self):
        """
        One Multi covers every region on a server and can come back with some of them failing,
        so RPC success is not recovery for all of them. Results line up with the regions sent.
        """
        from pybase import exceptions
        first, second = _FakeRegion('rs1', b'table,,1.r1'), _FakeRegion('rs1', b'table,,2.r2')
        second.region_client = first.region_client
        self.client._find_hosting_region = \
            lambda table, key: first if key == b'k1' else second
        for region in (first, second):
            exceptions._exception_count[('RegionServerException', region.region_name)] = (3, 0.0)

        with ThreadPoolExecutor(1) as pool:
            # The FAILING region goes first: clearing regions[0] wholesale, the bug this
            # guards, would otherwise land on the one that actually succeeded.
            response = _Response('SomeRegionError', '')
            first.region_client._send_request = \
                lambda rq, _async=False: pool.submit(lambda: response)
            self.client.get_many('table', [b'k1', b'k2'], families={b'cf': [b'q']})

        remaining = [data for _, data in exceptions._exception_count]
        self.assertIn(first.region_name, remaining, 'a failed region must not be cleared')
        self.assertNotIn(second.region_name, remaining,
                         'the region that succeeded must have its budget cleared')

    def test_a_region_whose_every_row_failed_is_not_cleared(self):
        """
        RegionOpeningException and its kin arrive per row and mean the region is not serving,
        so a response carrying nothing but row errors is a failure dressed as a reply. Treating
        it as recovery lets a failing bulk read replenish the budget for every other caller.
        """
        region = _FakeRegion('rs1', b'table,,1.r1')
        self.client._find_hosting_region = lambda table, key: region
        key = ('RegionServerException', region.region_name)
        exceptions._exception_count[key] = (3, 0.0)

        with ThreadPoolExecutor(1) as pool:
            rows = ('org.apache.hadoop.hbase.exceptions.RegionOpeningException',)
            response = _Response(_RegionActionResult('', rows))
            region.region_client._send_request = \
                lambda rq, _async=False: pool.submit(lambda: response)
            _, errors = self.client.get_many('table', [b'k1'], families={b'cf': [b'q']})

        self.assertIn(key, exceptions._exception_count,
                      'a response of nothing but row errors is not recovery')
        self.assertEqual(len(errors), 1)

    def test_a_timeout_is_returned_as_an_error_not_raised(self):
        """
        concurrent.futures.TimeoutError is only the builtin TimeoutError from python 3.11 on, so
        catching the bare name let the timeout escape get_many entirely on 3.10.
        """
        with ThreadPoolExecutor(2) as pool:
            self.client.call_timeout = 0.01
            for region in self.regions.values():
                region.region_client._send_request = \
                    lambda rq, _async=False: pool.submit(time.sleep, 2)

            results, errors = self.client.get_many('table', [b'rs1', b'rs2'], families={b'cf': [b'q']})

        self.assertEqual(results, [])
        self.assertEqual(len(errors), 1)
        self.assertIsInstance(errors[0], Exception)


if __name__ == '__main__':
    unittest.main()


class TestScanRecoverySignal(unittest.TestCase):
    """Opening a scanner is not recovery; completing the region's scan is."""

    def test_reopening_a_scanner_does_not_refresh_the_episode(self):
        """
        A continuation that keeps failing rescans the region, which reopens the scanner. If the
        open cleared the budget, every rescan would hand the scan a fresh deadline and the
        unbounded retry this PR removes would come straight back through the scan path.
        """
        client = MainClient.__new__(MainClient)
        region = _FakeRegion('rs1', b'table,,1.r1')
        client._find_hosting_region = lambda table, key: region
        region.region_client._send_request = lambda rq, _async=False: _ScanResponse()
        key = ('RegionServerException', region.region_name)
        exceptions._exception_count[key] = (3, 0.0)

        client._scan_hit_region_once(b'', 'table', b'', None, {b'cf': [b'q']}, None)

        self.assertIn(key, exceptions._exception_count,
                      'opening a scanner must not clear the episode')

    def test_completing_a_region_scan_is_the_recovery_signal(self):
        client = MainClient.__new__(MainClient)
        region = _FakeRegion('rs1', b'table,,1.r1')
        region.region_client._send_request = lambda rq, _async=False: _ScanResponse()
        key = ('RegionServerException', region.region_name)
        exceptions._exception_count[key] = (3, 0.0)

        client._scan_region_while_more_results(region, _ScanResponse())

        self.assertNotIn(key, exceptions._exception_count,
                         'a completed region scan is recovery')


class TestMasterRecoverySignal(unittest.TestCase):
    """A metadata RPC that returns is the master recovering."""

    def setUp(self):
        exceptions._exception_count.clear()

    def tearDown(self):
        exceptions._exception_count.clear()

    def _client(self):
        client = MainClient.__new__(MainClient)
        client.secondary = False
        client.zkquorum = 'zk1,zk2'
        client.master_client = _FakeRegionClient('m1')
        client.master_client.port = '16000'
        client.master_client._send_request = lambda rq, _async=False: _ScanResponse()
        client._create_new_region = lambda response, table: 'region'
        return client

    def test_a_successful_discovery_clears_the_master_episode(self):
        """
        End to end through _discover_region rather than calling the helper directly, since the
        question is whether the call site is on the path a real lookup takes.
        """
        client = self._client()
        key = ('MasterServerException', exceptions.master_budget_key('m1', '16000'))
        exceptions._exception_count[key] = (3, 0.0)

        client._discover_region('table', b'key')

        self.assertNotIn(key, exceptions._exception_count)

    def test_a_successful_discovery_leaves_region_episodes_alone(self):
        client = self._client()
        region_key = ('RegionServerException', 'rs1:16020')
        exceptions._exception_count[region_key] = (3, 0.0)

        client._discover_region('table', b'key')

        self.assertIn(region_key, exceptions._exception_count)
