# Copyright (c) 2026, Aalborg University (pygrametl@cs.aau.dk)
# All rights reserved.

# Redistribution and use in source and binary forms, with or without
# modification, are permitted provided that the following conditions are met:

# - Redistributions of source code must retain the above copyright notice, this
#   list of conditions and the following disclaimer.

# - Redistributions in binary form must reproduce the above copyright notice,
#   this list of conditions and the following disclaimer in the documentation
#   and/or other materials provided with the distribution.

# THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS"
# AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE
# IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE
# DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT HOLDER OR CONTRIBUTORS BE LIABLE
# FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL
# DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR
# SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER
# CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY,
# OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE
# OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.

import queue
import sqlite3
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor

import pygrametl
from pygrametl import ConnectionWrapper, parallel
from pygrametl.datasources import (
    DynamicForEachSource,
    ProcessSource,
    ThreadSource,
)
from pygrametl.parallel import (
    Decoupled,
    createflow,
    endsplits,
    getsharedsequencefactory,
    shareconnectionwrapper,
    splitpoint,
)


class ProcessSourceTest(unittest.TestCase):
    def test_iterates_rows_in_batches(self):
        source = ProcessSource(
            ({"i": i} for i in range(100)),
            batchsize=7,
            queuesize=2,
        )
        self.assertEqual([row["i"] for row in source], list(range(100)))

    def test_thread_source_alias(self):
        self.assertIs(ProcessSource, ThreadSource)

    def test_propagates_exception(self):
        def failing_source():
            yield {"i": 1}
            raise RuntimeError("source failed")

        source = iter(ProcessSource(failing_source(), batchsize=1))
        self.assertEqual(next(source), {"i": 1})
        with self.assertRaisesRegex(RuntimeError, "source failed"):
            next(source)

    def test_dynamic_for_each_source_shared_between_workers(self):
        def make_source(value):
            return ({"value": value} for _ in range(2))

        source = DynamicForEachSource(range(40), make_source)

        def consume(_):
            return [row["value"] for row in ProcessSource(source, batchsize=2)]

        with ThreadPoolExecutor(max_workers=4) as pool:
            results = list(pool.map(consume, range(4)))

        values = [value for result in results for value in result]
        self.assertEqual(len(values), 80)
        self.assertEqual(
            sorted(values), sorted(value for value in range(40) for _ in range(2))
        )


class SharedSequenceFactoryTest(unittest.TestCase):
    def test_concurrent_unique_values(self):
        factory = getsharedsequencefactory(10, intervallen=5)
        getters = [factory() for _ in range(8)]
        results = []
        lock = threading.Lock()

        def fetch(getter):
            values = [getter() for _ in range(500)]
            with lock:
                results.extend(values)

        with ThreadPoolExecutor(max_workers=8) as pool:
            list(pool.map(fetch, getters))

        self.assertEqual(len(results), 4000)
        self.assertEqual(len(set(results)), 4000)
        self.assertEqual(min(results), 10)
        self.assertEqual(max(results), 4009)

    def test_non_positive_interval(self):
        with self.assertRaises(ValueError):
            getsharedsequencefactory(0, intervallen=0)


class SplitpointTest(unittest.TestCase):
    def test_instances_output_and_splitno(self):
        output = queue.Queue()
        seen = []
        seen_lock = threading.Lock()

        @splitpoint(instances=3, output=output)
        def work(value):
            with seen_lock:
                seen.append((value, parallel.splitno))
            return value * 2

        for i in range(30):
            work(i)
        endsplits()

        results = []
        while not output.empty():
            results.append(output.get())
        self.assertEqual(sorted(results), [i * 2 for i in range(30)])
        self.assertEqual(sorted(value for value, _ in seen), list(range(30)))
        self.assertTrue(all(splitno in (0, 1, 2) for _, splitno in seen))
        self.assertIsNone(parallel.splitno)

    def test_direct_decorator_and_zero_instances(self):
        calls = []

        @splitpoint
        def direct(value):
            calls.append(value)

        @splitpoint(instances=0)
        def synchronous(value):
            calls.append(value)

        direct(1)
        synchronous(2)
        endsplits()
        self.assertEqual(sorted(calls), [1, 2])

    def test_invalid_keyword(self):
        with self.assertRaises(TypeError):

            @splitpoint(instances=1, invalid=True)
            def func():
                pass


class FlowTest(unittest.TestCase):
    def test_flow_runs_functions_in_order(self):
        flow = createflow(
            lambda row: row.append("a"),
            (lambda row: row.append("b"), lambda row: row.append("c")),
        )
        rows = [["x"], ["y"]]
        for row in rows:
            flow(row)
        flow.close()

        self.assertEqual(flow.getall(), [["x", "a", "b", "c"], ["y", "a", "b", "c"]])
        flow.join()
        self.assertTrue(flow.finished)
        with self.assertRaises(ValueError):
            flow(["z"])

    def test_single_argument_flow(self):
        flow = createflow(lambda row: row.update({"value": row["value"] + 1}))
        flow({"value": 1})
        flow({"value": 2})
        flow.close()
        self.assertEqual(flow.getall(), [{"value": 2}, {"value": 3}])
        self.assertTrue(flow.finished)

    def test_flow_iteration(self):
        flow = createflow(lambda value: None, batchsize=2)
        flow(1)
        flow(2)
        flow.close()
        self.assertEqual(list(flow), [1, 2])


class DecoupledTest(unittest.TestCase):
    class Wrapped:
        name = "wrapped"

        def __init__(self):
            self.total = 0

        def add(self, row):
            row["mutated"] = True
            self.total += row["value"]
            return self.total

        def double(self, value):
            return value * 2

        def fail(self):
            raise ValueError("wrapped failed")

    def test_future_result_with_shared_arguments(self):
        wrapped = self.Wrapped()
        decoupled = Decoupled(wrapped, batchsize=1)
        row = {"value": 5}
        try:
            future = decoupled.add(row)
            self.assertEqual(decoupled._getresult(future), 5)
            self.assertIn("mutated", row)
            self.assertEqual(future.creator, decoupled._Decoupled__instancenumber)
        finally:
            decoupled.shutdowndecoupled()

    def test_exception_propagation(self):
        decoupled = Decoupled(self.Wrapped(), batchsize=1)
        try:
            future = decoupled.fail()
            with self.assertRaisesRegex(ValueError, "wrapped failed"):
                decoupled._getresult(future)
        finally:
            decoupled.shutdowndecoupled()

    def test_consumes_future_results(self):
        class Dim:
            def ensure(self, row, namemapping={}):
                return row["value"] * 10

        class Fact:
            def __init__(self):
                self.rows = []

            def insert(self, row, namemapping={}):
                self.rows.append(row)

        from pygrametl.tables import DecoupledDimension

        dim = DecoupledDimension(Dim(), batchsize=1)
        fact_table = Fact()
        fact = Decoupled(
            fact_table,
            consumes=[dim],
            batchsize=1,
            returnvalues=False,
        )
        try:
            future = dim.ensure({"value": 4})
            fact.insert({"key": future})
        finally:
            fact.shutdowndecoupled()
            dim.shutdowndecoupled()
        self.assertEqual(fact_table.rows, [{"key": 40}])

    def test_concurrent_enqueue(self):
        decoupled = Decoupled(self.Wrapped(), batchsize=10)
        try:

            def enqueue(value):
                return value, decoupled.double(value)

            with ThreadPoolExecutor(max_workers=8) as pool:
                futures = list(pool.map(enqueue, range(1, 81)))
            for value, future in futures:
                self.assertEqual(decoupled._getresult(future), value * 2)
        finally:
            decoupled.shutdowndecoupled()


class SharedConnectionWrapperTest(unittest.TestCase):
    def setUp(self):
        self.previous_default = pygrametl._defaulttargetconnection
        pygrametl._defaulttargetconnection = None
        self.connection = sqlite3.connect(":memory:", check_same_thread=False)
        self.wrapped = ConnectionWrapper(self.connection)

    def tearDown(self):
        try:
            self.connection.close()
        except Exception:
            pass
        pygrametl._defaulttargetconnection = self.previous_default

    def test_concurrent_clients(self):
        shared = shareconnectionwrapper(self.wrapped, maxclients=1)
        setup = shared.copy()
        setup.execute("CREATE TABLE t (id INTEGER)")
        setup.commit()

        def insert_range(start):
            client = shared.copy()
            for value in range(start, start + 20):
                client.execute("INSERT INTO t VALUES (%(id)s)", {"id": value})
            client.commit()

        with ThreadPoolExecutor(max_workers=4) as pool:
            list(pool.map(insert_range, range(0, 80, 20)))

        reader = shared.copy()
        reader.execute("SELECT id FROM t ORDER BY id")
        rows = [row["id"] for row in reader.rowfactory()]
        self.assertEqual(rows, list(range(80)))

    def test_user_function_is_shared(self):
        calls = []

        def record(value):
            calls.append(value)

        shared = shareconnectionwrapper(self.wrapped, userfuncs=(record,))
        shared.copy().record(1)
        shared.copy().record(2)
        self.assertEqual(calls, [1, 2])

    def test_copied_clients_have_independent_results(self):
        shared = shareconnectionwrapper(self.wrapped)
        setup = shared.copy()
        setup.execute("CREATE TABLE t (id INTEGER)")
        setup.execute("INSERT INTO t VALUES (%(id)s)", {"id": 1})
        setup.execute("INSERT INTO t VALUES (%(id)s)", {"id": 2})
        setup.commit()

        first = shared.copy()
        second = shared.copy()
        first.execute("SELECT id FROM t ORDER BY id")
        second.execute("SELECT id FROM t ORDER BY id")
        self.assertEqual([row["id"] for row in first.rowfactory()], [1, 2])
        self.assertEqual([row["id"] for row in second.rowfactory()], [1, 2])


if __name__ == "__main__":
    unittest.main()
