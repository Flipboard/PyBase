"""
   Copyright 2015 Samuel Curley

   Licensed under the Apache License, Version 2.0 (the "License");
   you may not use this file except in compliance with the License.
   You may obtain a copy of the License at

       http://www.apache.org/licenses/LICENSE-2.0

   Unless required by applicable law or agreed to in writing, software
   distributed under the License is distributed on an "AS IS" BASIS,
   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
   See the License for the specific language governing permissions and
   limitations under the License.
"""
from __future__ import absolute_import, print_function, unicode_literals
from collections import defaultdict

import logging
from builtins import str
from concurrent.futures import TimeoutError as FuturesTimeoutError
from concurrent.futures import as_completed
from itertools import chain
from threading import Condition, Lock

import pybase.region.client as region
import pybase.zk.client as zk
from intervaltree import IntervalTree

from .exceptions import (
    MasterServerException,
    NoSuchTableException,
    PyBaseException,
    RegionException,
    RegionServerException,
    ZookeeperException,
    _clear_master_retry_budget,
    _clear_retry_budget
)
from .filters import _to_filter
from .helpers import region_cache_key
from .region.region import region_from_cell
from .request import request

logger = logging.getLogger(__name__)

# Stops a permanently failing row spinning; not a memory limit, since the loop
# frees each attempt. Must exceed a region reconnect's attempts: 10 did not.
MAX_REQUEST_ATTEMPTS = 100


class MainClient(object):

    def __init__(self, zkquorum, pool_size, secondary, call_timeout=60):
        # Location of the ZooKeeper quorum (csv)
        self.zkquorum = zkquorum
        # Connection pool size per region server (and master!)
        self.pool_size = pool_size
        # Persistent connection to the master server.
        self.master_client = None
        # IntervalTree data structure that allows me to create ranges
        # representing known row keys that fall within a specific region. Any
        # 'region look up' is then O(logn)
        self.region_cache = IntervalTree()
        # Takes a client's host:port as key and maps it to a client instance.
        self.reverse_client_cache = {}
        # Mutex used for all caching operations.
        self._cache_lock = Lock()
        # Mutex used so only one thread can request meta information from
        # the master at a time.
        self._master_lookup_lock = Lock()
        # Capture if this client is being used for secondary operations
        # We don't really care if it fails, best effort only.
        self.secondary = secondary
        # How long to wait before a call times out
        self.call_timeout = call_timeout

        self.zk_client = zk.connect(zkquorum)

        wait_for_master = Condition()
        wait_for_master.acquire()

        # register a callback handler when master znode data changes
        @self.zk_client.DataWatch(zk.master_znode)
        def _update_master_info(data, stat):
            initial = self.master_client is None
            if data:
                with self._master_lookup_lock:
                    self.update_master_client(*zk.parse_master_info(data))

                    if initial:
                        wait_for_master.acquire()
                        wait_for_master.notify_all()
                        wait_for_master.release()

        wait_time = 0.0
        # wait up to 10s
        while self.master_client is None and wait_time < 10.0:
            wait_for_master.wait(1.0)
            wait_time += 1.0

        if self.master_client is None:
            raise ZookeeperException("Timed out waiting for master server watch to fire")

    """
        HERE LAY CACHE OPERATIONS
    """

    def _add_to_region_cache(self, new_region):
        # Only let one person touch the cache at once.
        with self._cache_lock:
            self._add_to_region_cache_locked(new_region)

    def _add_to_region_cache_locked(self, new_region):
        # Caller holds _cache_lock, so discovery can select a client and insert
        # its region in the same critical section as retirement.
        stop_key = new_region.stop_key
        if stop_key == b'':
            # This is hacky but our interval tree requires hard interval stops.
            # So what's the largest char out there? chr(255) -> '\xff'. If
            # you're using '\xff' as a prefix for your rows then this'll cause
            # a cache miss on every request.
            stop_key = b'\xff'
        # Keys are formatted like: 'tablename,key'
        start_key = new_region.table + b',' + new_region.start_key
        stop_key = new_region.table + b',' + stop_key

        # Get all overlapping regions (overlapping == stale)
        overlapping_regions = self.region_cache[start_key:stop_key]
        # Detach the stale regions from their clients.
        displaced = self._forget_old_regions(overlapping_regions)
        # Remove the overlapping regions.
        self.region_cache.remove_overlap(start_key, stop_key)
        # Insert my region.
        self.region_cache[start_key:stop_key] = new_region
        # Add this region to the region_client's internal
        # list of all the regions it serves.
        new_region.region_client.regions.append(new_region)
        # A displaced client that no longer serves any cached region would
        # otherwise sit in reverse_client_cache with its sockets and executor
        # open until MainClient.close(). Retire it; a later region on that
        # server simply reconnects.
        for client in displaced:
            if client is not new_region.region_client and not client.regions:
                key = region_cache_key(client.host, client.port)
                if self.reverse_client_cache.get(key) is client:
                    del self.reverse_client_cache[key]
                client.close()

    def _get_from_region_cache(self, table, key):
        # Only let one person touch the cache at once.
        with self._cache_lock:
            # We don't care about the last two characters ',:' in the meta_key.
            # 'table,key,:' --> 'table,key'
            meta_key = self._construct_meta_key(table, key)[:-2]
            # Fetch the region that serves this key
            regions = self.region_cache[meta_key]
            try:
                # Returns a set. Pop the element from the set.
                # (there shouldn't be more than 1 elem in the set)
                a = regions.pop()
                return a.data
            except KeyError:
                # Returned set is empty? Cache miss!
                return None

    def _delete_from_region_cache(self, table, start_key):
        # Don't acquire the lock because the calling function should have done
        # so already
        self.region_cache.remove_overlap(table + b"," + start_key)

    """
        HERE LAY REQUESTS
    """

    def get(self, table, key, families={}, filters=None):
        """
        get a row or specified cell with optional filter
        :param table: hbase table
        :param key: row key
        :param families: (optional) specifies columns to get,
          e.g., {"columnFamily1":["col1","col2"], "colFamily2": "col3"}
        :param filters: (optional) column filters
        :return: response with cells
        """
        for attempt in range(MAX_REQUEST_ATTEMPTS):
            try:
                # Bound before the call so the except block can read it even when
                # _find_hosting_region is what threw.
                dest_region = None
                dest_region = self._find_hosting_region(table, key)
                rq = request.get_request(dest_region, key, families, filters)
                response = dest_region.region_client._send_request(rq)
                _clear_retry_budget(dest_region)
                return Result(response)
            except PyBaseException as e:
                # Reestablishes the region client so the next attempt can succeed,
                # or re-raises here if the error is unrecoverable.
                e._handle_exception(self, dest_region=dest_region)
                if attempt == MAX_REQUEST_ATTEMPTS - 1:
                    raise
    
    def get_many(self, table, keys, families=None):
        """
        get row or specified cell with optional filter for all provided keys
        :param table: hbase table
        :param key: list of row key
        :param families: (optional) specifies columns to get,
          e.g., {"columnFamily1":["col1","col2"], "colFamily2": "col3"}
        :return: tuple of (list of responses with cells, list of exceptions that occurred)
        """
        if len(keys) == 0:
            return []

        grouped_by_server = defaultdict(lambda: defaultdict(list))
        for key in keys:
            dest_region = self._find_hosting_region(table, key)
            # we must call each region server, which can server many key ranges
            grouped_by_server[dest_region.region_client.host][dest_region].append(key)

        results = []
        errors = []
        tasks = []
        # Which region issued which request. Without it a response can only be attributed to
        # whichever region the loop above happened to leave behind.
        task_regions = {}
        for grouped_by_region in grouped_by_server.values():
            regions = list(grouped_by_region.keys())
            try:
                rq = request.multi_get(grouped_by_region, families)
                task = regions[0].region_client._send_request(rq, _async=True)
                tasks.append(task)
                task_regions[task] = regions
            except PyBaseException as e:
                e._handle_exception(self, dest_region=regions[0])
                errors.append(e)

        try:
            for f in as_completed(tasks, timeout=self.call_timeout * len(grouped_by_server)):
                regions = task_regions[f]
                try:
                    response = f.result()
                    # HBase answers a Multi in the order the regionActions were sent, which is
                    # the order of `regions`, so a result can be attributed to its own region.
                    # _parse_exception stamps region_client=self onto what it builds, and that
                    # object is what _handle_exception later purges and backs off against.
                    for region, ra_result in zip(regions, response.regionActionResult):
                        region_client = region.region_client
                        if ra_result.exception.name != "":
                            errors.append(region_client._parse_exception(
                                ra_result.exception.name, ra_result.exception.value))
                            continue
                        # Row errors count against recovery: RegionOpeningException and its
                        # kin arrive per row and mean the region is not serving, so a response
                        # whose every row failed must not replenish its budget.
                        region_failed = False
                        for res_or_err in ra_result.resultOrException:
                            if res_or_err.exception.name != "":
                                region_failed = True
                                errors.append(region_client._parse_exception(
                                    res_or_err.exception.name, res_or_err.exception.value))
                            else:
                                results.append(Result(res_or_err))
                        if not region_failed:
                            _clear_retry_budget(region)
                except PyBaseException as e:
                    e._handle_exception(self, dest_region=regions[0])
                    errors.append(e)
        except FuturesTimeoutError as timeout:
            errors.append(timeout)
        return results, errors

    def put(self, table, key, values):
        return self._mutate(table, key, values, request.put_request)

    def delete(self, table, key, values):
        return self._mutate(table, key, values, request.delete_request)

    def append(self, table, key, values):
        return self._mutate(table, key, values, request.append_request)

    def increment(self, table, key, values):
        return self._mutate(table, key, values, request.increment_request)

    def _mutate(self, table, key, values, rq_type):
        # Shared by put/delete/append/increment; same retry shape as 'get'.
        for attempt in range(MAX_REQUEST_ATTEMPTS):
            try:
                dest_region = None
                dest_region = self._find_hosting_region(table, key)
                rq = rq_type(dest_region, key, values)
                response = dest_region.region_client._send_request(rq)
                _clear_retry_budget(dest_region)
                return Result(response)
            except PyBaseException as e:
                e._handle_exception(self, dest_region=dest_region)
                if attempt == MAX_REQUEST_ATTEMPTS - 1:
                    raise

    # Scan can get a bit gnarly - be prepared.
    def scan(self, table, start_key='', stop_key=None, families={}, filters=None):
        # We convert the filter immediately such that it doesn't have to be done
        # for every region. However if the filter has already been converted then
        # we can't convert it again. This means that even though we send out N RPCs
        # we only have to package the filter pb type once.
        if filters is not None and type(filters).__name__ != "Filter":
            filters = _to_filter(filters)
        previous_stop_key = start_key
        # Holds the contents of all responses. We return this at the end.
        result_set = Result(None)
        # We're going to need to loop over every relevant region. Break out
        # of this loop once we discover there are no more regions left to scan.
        while True:
            # Finds the first region and sends the initial message to it.
            first_response, cur_region = self._scan_hit_region_once(
                previous_stop_key, table, start_key, stop_key, families, filters)
            try:
                # Now we need to keep pinging this region for more results until
                # it has no more results to return. We can change how many rows it
                # returns for each call in the Requests module but I picked a
                # pseudo-arbitrary figure (alright, fine, I stole it from
                # asynchbase)
                #
                # We pass in first_response so it can pull out the scanner_id
                # from the first response.
                second_response = self._scan_region_while_more_results(
                    cur_region, first_response)
            except PyBaseException as e:
                # Something happened to the region/region client in the middle
                # of a scan. We're going to handle it by...
                #
                # Handle the exception.
                e._handle_exception(self, dest_region=cur_region)
                # Recursively scan JUST this range of keys in the region (it could have been split
                # or merged so this recursive call may be scanning multiple regions or only half
                # of one region).
                result_set._append_response(self.scan(
                    table, start_key=previous_stop_key, stop_key=cur_region.stop_key,
                    families=families, filters=filters))
                # We continue here because we don't want to append the
                # first_response results to the result_set. When we did the
                # recursive scan it rescanned whatever the first_response
                # initially contained. Appending both will produce duplicates.
                previous_stop_key = cur_region.stop_key
                if previous_stop_key == b'' or \
                        (stop_key is not None and previous_stop_key > stop_key):
                    break
                continue
            # Both calls succeeded! Append the results to the result_set.
            result_set._append_response(first_response)
            result_set._append_response(second_response)
            # Update the new previous_stop_key (so the next iteration can
            # lookup the next region to scan)
            previous_stop_key = cur_region.stop_key
            # Stopping criteria. This region is either the end ('') or the end of this region is
            # beyond the specific stop_key.
            if previous_stop_key == b'' or (stop_key is not None and previous_stop_key > stop_key):
                break
        return result_set

    def _scan_hit_region_once(self, previous_stop_key, table, start_key, stop_key, families,
                              filters):
        try:
            # Lookup the next region to scan by searching for the
            # previous_stop_key (region keys are inclusive on the start and
            # exclusive on the end)
            cur_region = self._find_hosting_region(
                table, previous_stop_key)
        except PyBaseException as e:
            # This means that either Master is down or something's funky with the META region.
            # Try handling it and recursively perform the same call again.
            e._handle_exception(self)
            return self._scan_hit_region_once(previous_stop_key, table, start_key, stop_key,
                                              families, filters)
        # Create the scan request object. The last two values are 'Close' and
        # 'Scanner_ID' respectively.
        rq = request.scan_request(
            cur_region, start_key, stop_key, families, filters, False, None)
        try:
            # Send the request.
            response = cur_region.region_client._send_request(rq)
        except PyBaseException as e:
            # Uh oh. Probably a region/region server issue. Handle it and try
            # again.
            e._handle_exception(self, dest_region=cur_region)
            return self._scan_hit_region_once(previous_stop_key, table, start_key, stop_key,
                                              families, filters)
        return response, cur_region

    def _scan_region_while_more_results(self, cur_region, response):
        # Create our own intermediate response set.
        response_set = Result(None)
        # Grab the scanner_id from the first_response.
        scanner_id = response.scanner_id
        # We only need to specify the scanner_id here because the region we're
        # pinging remembers our query based on the scanner_id.
        rq = request.scan_request(
            cur_region, None, None, None, None, False, scanner_id)
        while response.more_results_in_region:
            # Repeatedly hit it until empty. Note that we're not handling any
            # exceptions here, instead letting them bubble up because if any
            # of these calls fail we need to rescan the whole region (it seems
            # like a lot of work to search the results for the max row key that
            # we've received so far and rescan from there up)
            response = cur_region.region_client._send_request(rq)
            response_set._append_response(response)
        # Now close the scanner.
        rq = request.scan_request(
            cur_region, None, None, None, None, True, scanner_id)
        cur_region.region_client._send_request(rq)
        _clear_retry_budget(cur_region)
        # Close it and return the results!
        return response_set

    """
        HERE LAY REGION AND CLIENT DISCOVERY
    """

    def _find_hosting_region(self, table, key):
        # Check if it's in the cache already.
        dest_region = self._get_from_region_cache(table, key)
        if dest_region is None:
            # We have to reach out to master for the results.
            with self._master_lookup_lock:
                # Not ideal that we have to lock every thread however we limit
                # concurrent meta requests to one. This is because of the case
                # where 1000 greenlets all fail simultaneously we don't want
                # 1000 requests shot off to the master (all looking for the
                # same response). My solution is to only let one through at a
                # time and then when it's your turn, check the cache again to
                # see if one of the greenlets let in before you already fetched
                # the meta or not. We can't bucket greenlets and selectively
                # wake them up simply because we have no idea which key falls
                # into which region. We can bucket based on key but that's a
                # lot of overhead for an unlikely scenario.
                dest_region = self._get_from_region_cache(table, key)
                if dest_region is None:
                    # Nope, still not in the cache.
                    logger.debug('Region cache miss! Table: %s, Key: %s', table, key)
                    # Ask master for region information.
                    dest_region = self._discover_region(table, key)
        return dest_region

    def _discover_region(self, table, key):
        meta_key = self._construct_meta_key(table, key)
        # Try closest_row_before Get first (HBase 1.x). If it fails with an
        # unrecognized remote exception (HBase 2.0+ removed it, HBASE-20237),
        # fall back to a reverse Scan which achieves the same semantics.
        meta_rq = request.master_request(meta_key)
        try:
            response = self.master_client._send_request(meta_rq)
        except (AttributeError, RegionServerException, RegionException):
            if self.master_client is None:
                raise MasterServerException(None, None, secondary=self.secondary)
            raise MasterServerException(
                self.master_client.host, self.master_client.port, secondary=self.secondary)
        except PyBaseException:
            # closest_row_before not supported (HBase 2.0+); retry with reverse scan
            logger.info("closest_row_before failed, falling back to reverse scan for meta lookup")
            meta_rq = request.master_request_scan(meta_key)
            try:
                response = self.master_client._send_request(meta_rq)
            except (AttributeError, RegionServerException, RegionException):
                if self.master_client is None:
                    raise MasterServerException(None, None, secondary=self.secondary)
                raise MasterServerException(
                    self.master_client.host, self.master_client.port, secondary=self.secondary)
        # Master gave us a response. We need to run and parse the response,
        # then do all necessary work for entering it into our structures.
        _clear_master_retry_budget(self.master_client.host, self.master_client.port,
                                   getattr(self, 'zkquorum', None))
        return self._create_new_region(response, table)

    def _create_new_region(self, response, table):
        # Handle both GetResponse (closest_row_before, HBase 1.x) and
        # ScanResponse (reverse scan fallback, HBase 2.0+).
        if hasattr(response, 'results'):
            # ScanResponse: cells are in results[0].cell
            if len(response.results) == 0:
                raise NoSuchTableException("Table does not exist.")
            cells = response.results[0].cell
        else:
            # GetResponse: cells are in result.cell
            cells = response.result.cell
        # We have a valid response but no cells? Apparently that means the
        # table doesn't exist!
        if len(cells) == 0:
            raise NoSuchTableException("Table does not exist.")
        server_loc = None
        # We get ~4 cells back each holding different information. We only care
        # about two of them.
        for cell in cells:
            if cell.qualifier == b"regioninfo":
                # Take the regioninfo information and parse it into our own
                # Region representation.
                new_region = region_from_cell(cell)
            elif cell.qualifier == b"server":
                # Grab the host, port of the Region Server that this region is
                # hosted on.
                host, port = cell.value.split(b':')
                server_loc = region_cache_key(host, port)
            else:
                continue
        self._attach_region_to_live_client(new_region, host, port, server_loc)
        logger.info("Successfully discovered new region %s", new_region)
        return new_region

    def _attach_region_to_live_client(self, new_region, host, port, server_loc):
        # Selecting the client and inserting the region happen under _cache_lock
        # together, so _purge_client cannot retire the client in between and
        # leave a cached region pointing at a closed client. Connecting is slow
        # and stays outside the lock; if another thread connected first, or
        # retired the cached client while we connected, the second pass sees it.
        candidate = None
        while True:
            with self._cache_lock:
                cached = self.reverse_client_cache.get(server_loc)
                live = cached if cached is not None and not cached.shutting_down else None
                if live is None and candidate is not None:
                    logger.info("Created new Client for RegionServer %s", server_loc)
                    self.reverse_client_cache[server_loc] = candidate
                    live = candidate
                if live is not None:
                    if candidate is not None and candidate is not live:
                        candidate.close()
                    new_region.region_client = live
                    self._add_to_region_cache_locked(new_region)
                    return
            candidate = region.NewClient(host, port, self.pool_size,
                                         secondary=self.secondary, call_timeout=self.call_timeout)
            if candidate is None:
                # Welp. We can't connect to the server that the Master
                # supplied. Raise an exception.
                raise RegionServerException(host=host, port=port, secondary=self.secondary)

    def update_master_client(self, ip, port):
        if self.master_client:
            self.master_client.close()

        try:
            # Try creating a new client instance and setting it as the new master_client.
            self.master_client = region.NewClient(ip, port, self.pool_size,
                                                  secondary=self.secondary,
                                                  call_timeout=self.call_timeout)
            logger.info("Updated master client to %s:%s", ip, port)
        except RegionServerException:
            raise MasterServerException(ip, port, secondary=self.secondary)

    """
        HERE LAY THE MISCELLANEOUS
    """

    def _forget_old_regions(self, overlapping_region_intervals):
        # A stale region says nothing about its region server, which usually
        # still serves every other region cached against the same client.
        # Closing that client here left those regions pointing at a dead
        # client, so only drop the stale regions from the client's list and
        # hand the touched clients back for the caller to retire if empty.
        displaced = []
        for reg in overlapping_region_intervals:
            client = reg.data.region_client
            try:
                client.regions.remove(reg.data)
            except ValueError:
                pass
            if client not in displaced:
                displaced.append(client)
        return displaced

    def _purge_client(self, region_client):
        # Given a client to close, purge all of it's known hosted regions from
        # our cache, delete the reverse lookup entry and close the client
        # clearing up any file descriptors.
        with self._cache_lock:
            key = region_cache_key(region_client.host, region_client.port)
            if self.reverse_client_cache.get(key) is not region_client:
                # A healthy client already took this address, so a late failure
                # from the old one must retire it without evicting its successor.
                region_client.close()
                return
            for reg in region_client.regions:
                self._delete_from_region_cache(reg.table, reg.start_key)
            self.reverse_client_cache.pop(key, None)
            region_client.close()

    def _purge_region(self, reg):
        # Given a region, deletes it's entry from the cache and removes itself
        # from it's region client's region list.
        with self._cache_lock:
            self._delete_from_region_cache(reg.table, reg.start_key)
            try:
                reg.region_client.regions.remove(reg)
            except ValueError:
                pass

    def _construct_meta_key(self, table, key):
        if isinstance(table, str):
            table = table.encode('utf8')
        if isinstance(key, str):
            key = key.encode('utf8')
        return table + b',' + key + b',:'

    def close(self):
        logger.info("Main client received close request.")
        # Close the master client.
        if self.master_client is not None:
            self.master_client.close()
        # Clear the region cache.
        self.region_cache.clear()
        # Close each open region client.
        for location, client in self.reverse_client_cache.items():
            client.close()
        self.reverse_client_cache = {}


class Result(object):

    # Called like Result(my_response), takes all the wanted data from
    # my_response and puts it into our own result structure.
    def __init__(self, rsp):
        self.stale = False
        self.cells = []
        if rsp is not None:
            # We're a mutate/get
            self.cells = rsp.result.cell
            self.exists = rsp.result.exists
            self.stale = self.stale or rsp.result.stale
            try:
                self.processed = rsp.processed
            except AttributeError:
                # We're a get. Don't need no processed.
                pass

    # Scans come back with an embedded list of cells (each sublist represents
    # a row so a scan over 1000 rows => [[cell1,cell2]*1000])
    #
    # This is a quick helper that flattens the list of lists into a single
    # list of cells. Picked chain to flatten as apparently it's pretty quick.
    def flatten_cells(self):
        try:
            return list(chain.from_iterable(self.cells))
        except TypeError:
            # We have a single cell.
            return self.cells

    # Result(my_rsp1)._append_response(my_rsp2) will concatenate the results
    # of the two responses. If any of the N responses are stale I set the
    # stale bit for everything.
    def _append_response(self, rsp):
        try:
            self.cells.extend([result.cell for result in rsp.results])
            self.stale = self.stale or rsp.stale
        except AttributeError:
            # This is a single result object we're merging instead.
            self.cells.extend(rsp.cells)
            self.stale = self.stale or rsp.stale


# Entrypoint into the whole system. Given a string representing the
# location of ZooKeeper this function will ask ZK for the location of the
# meta table and create the region client responsible for future meta
# lookups (masterclient). Returns an instance of MainClient
def NewClient(zkquorum, socket_pool_size=1, secondary=False, call_timeout=60):
    return MainClient(zkquorum, socket_pool_size, secondary, call_timeout=call_timeout)
