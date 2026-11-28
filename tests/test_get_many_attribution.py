from __future__ import absolute_import, print_function, unicode_literals

import time
import unittest
from concurrent.futures import ThreadPoolExecutor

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


class _Exc(object):
    def __init__(self, name=''):
        self.name = name
        self.value = ''


class _RegionActionResult(object):
    def __init__(self, name):
        self.exception = _Exc(name)
        self.resultOrException = []


class _Response(object):
    def __init__(self, name):
        self.regionActionResult = [_RegionActionResult(name)]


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
