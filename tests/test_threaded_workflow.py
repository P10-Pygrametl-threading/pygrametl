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

import datetime
import locale
import queue
import sqlite3
import tempfile
import threading
import unittest
from pathlib import Path

import pygrametl
from pygrametl import ConnectionWrapper, parallel
from pygrametl.datasources import ProcessSource
from pygrametl.parallel import (
    createflow,
    endsplits,
    getsharedsequencefactory,
    shareconnectionwrapper,
    splitpoint,
)
from pygrametl.tables import (
    BulkFactTable,
    CachedDimension,
    DecoupledDimension,
    DecoupledFactTable,
    DimensionPartitioner,
    SlowlyChangingDimension,
)


def strip_url(row):
    row["url"] = row["url"].strip()
    row["test"] = row["test"].strip()


def enrich_row(row):
    url = row["url"]
    host = url.split("://", 1)[-1].split("/", 1)[0].lower()
    domain = host
    topleveldomain = domain.rsplit(".", 1)[-1]
    server = "server-%d" % (sum(ord(c) for c in domain) % 4)
    serverversion = "1.%d" % (row["size"] % 3)
    size = row["size"] + len(url) % 7
    errors = row["errors"] * 3 - (row["seq"] % 11)
    return {
        **row,
        "domain": domain,
        "topleveldomain": topleveldomain,
        "server": server,
        "serverversion": serverversion,
        "size": size,
        "errors": errors,
    }


def add_size_bucket(row):
    row["size"] = row["size"] + 1
    row["size_bucket"] = row["size"] // 10


def add_tag(row):
    row["tag"] = "%s|%s" % (row["domain"], row["test"])


def make_source_rows():
    base = datetime.date(2020, 1, 1)
    page_records = []
    for page_index in range(18):
        url = "  https://Example%d.Test/%s?q=hello%%20world&tag=%d  " % (
            page_index % 3,
            "Path With Spaces/Ünicode-%d" % page_index,
            page_index,
        )
        for version in range(2 + page_index % 3):
            record_date = base + datetime.timedelta(
                days=page_index * 2 + version * 3 + 1
            )
            duplicate = version == 1 and page_index % 2 == 0
            size = 100 + page_index * 10 + version * 7
            page_records.append(
                {
                    "url": url,
                    "size": size,
                    "lastmoddate": record_date.isoformat(),
                    "downloaddate": record_date.isoformat(),
                }
            )
            if duplicate:
                page_records.append(
                    {
                        "url": url,
                        "size": size,
                        "lastmoddate": record_date.isoformat(),
                        "downloaddate": record_date.isoformat(),
                    }
                )

    tests = ["TestAlpha", "TestBeta", "TestGamma"]
    source_rows = []
    for page_record in page_records:
        for test_index, test_name in enumerate(tests):
            errors = (len(page_record["url"]) + len(test_name)) * (
                test_index + 1
            ) - page_record["size"]
            source_rows.append(
                {
                    "url": page_record["url"],
                    "size": page_record["size"],
                    "lastmoddate": page_record["lastmoddate"],
                    "downloaddate": page_record["downloaddate"],
                    "test": test_name,
                    "errors": errors,
                }
            )

    source_rows.sort(
        key=lambda row: (
            row["lastmoddate"],
            row["url"],
            row["test"],
        )
    )
    for seq, row in enumerate(source_rows):
        row["seq"] = seq
    return source_rows, tests


class ThreadedWorkflowTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.source_rows, cls.tests = make_source_rows()

    def setUp(self):
        self.previous_tables = pygrametl._alltables
        self.previous_default = pygrametl._defaulttargetconnection
        pygrametl._alltables = []
        pygrametl._defaulttargetconnection = None
        self.tempdir = tempfile.TemporaryDirectory()
        self.dbpath = Path(self.tempdir.name) / "warehouse.sqlite"
        self.raw_connection = sqlite3.connect(self.dbpath, check_same_thread=False)

    def tearDown(self):
        try:
            self.raw_connection.close()
        except Exception:
            pass
        pygrametl._alltables = self.previous_tables
        pygrametl._defaulttargetconnection = self.previous_default
        self.tempdir.cleanup()

    def _create_schema(self):
        connection = self.raw_connection
        connection.executescript(
            """
            CREATE TABLE page (
                pageid INTEGER PRIMARY KEY,
                url TEXT,
                size INTEGER,
                domain TEXT,
                topleveldomain TEXT,
                serverversion TEXT,
                server TEXT,
                validfrom TEXT,
                validto TEXT,
                version INTEGER
            );
            CREATE TABLE test (
                testid INTEGER PRIMARY KEY,
                testname TEXT,
                testauthor TEXT
            );
            CREATE TABLE date (
                dateid INTEGER PRIMARY KEY,
                date TEXT,
                day INTEGER,
                month INTEGER,
                year INTEGER
            );
            CREATE TABLE testresults (
                pageid INTEGER,
                testid INTEGER,
                dateid INTEGER,
                errors INTEGER
            );
            """
        )

        for test_index, test_name in enumerate(self.tests, start=1):
            connection.execute(
                "INSERT INTO test VALUES (?, ?, ?)",
                (test_index, test_name, "Author %d" % test_index),
            )

        dates = sorted(
            {row["lastmoddate"] for row in self.source_rows}
            | {row["downloaddate"] for row in self.source_rows}
        )
        for date_index, datestr in enumerate(dates, start=1):
            date_value = datetime.date.fromisoformat(datestr)
            connection.execute(
                "INSERT INTO date VALUES (?, ?, ?, ?, ?)",
                (
                    date_index,
                    datestr,
                    date_value.day,
                    date_value.month,
                    date_value.year,
                ),
            )
        connection.commit()
        return dates

    def _expected_versions(self, processed_rows):
        expected = {}
        rows = []
        for row in sorted(processed_rows, key=lambda item: item["seq"]):
            versions = expected.setdefault(row["url"], [])
            attrs = (
                row["size"],
                row["domain"],
                row["topleveldomain"],
                row["serverversion"],
                row["server"],
            )
            if not versions:
                versions.append(
                    {
                        "version": 1,
                        "validfrom": row["lastmoddate"],
                        "validto": None,
                        "attrs": attrs,
                    }
                )
            else:
                current = versions[-1]
                if current["attrs"] != attrs:
                    current["validto"] = row["lastmoddate"]
                    versions.append(
                        {
                            "version": current["version"] + 1,
                            "validfrom": row["lastmoddate"],
                            "validto": None,
                            "attrs": attrs,
                        }
                    )
            rows.append((row, len(versions)))
        return expected, rows

    def test_complex_scd_splitpoint_flow_pipeline(self):
        self._create_schema()
        wrapped = ConnectionWrapper(self.raw_connection)
        encoding = locale.getpreferredencoding()

        def bulkloader(name, atts, fieldsep, rowsep, nullval, filename):
            values = []
            with open(filename, encoding=encoding) as file:
                for line in file:
                    line = line.rstrip("\r\n")
                    if not line:
                        continue
                    fields = line.split(fieldsep)
                    row = []
                    for value in fields:
                        if nullval is not None and value == nullval:
                            row.append(None)
                        else:
                            try:
                                row.append(int(value))
                            except ValueError:
                                row.append(value)
                    values.append(row)
            sql = "INSERT INTO {} ({}) VALUES ({})".format(
                name,
                ",".join(atts),
                ",".join("?" for _ in atts),
            )
            self.raw_connection.executemany(sql, values)

        shared = shareconnectionwrapper(wrapped, maxclients=10, userfuncs=(bulkloader,))

        transformed_queue = queue.Queue()
        split_seen_workers = set()
        split_seen_lock = threading.Lock()

        @splitpoint(instances=4, output=transformed_queue)
        def split_transform(source_row):
            row = enrich_row(dict(source_row))
            with split_seen_lock:
                split_seen_workers.add(parallel.splitno)
            return row

        try:
            source = ProcessSource(self.source_rows, batchsize=7, queuesize=2)
            for row in source:
                split_transform(row)
            endsplits()

            transformed = []
            while True:
                try:
                    transformed.append(transformed_queue.get_nowait())
                except queue.Empty:
                    break
            self.assertEqual(len(transformed), len(self.source_rows))
            self.assertEqual(
                sorted(row["seq"] for row in transformed),
                list(range(len(self.source_rows))),
            )
            self.assertTrue(split_seen_workers <= {0, 1, 2, 3})
            self.assertIsNone(parallel.splitno)
            transformed.sort(key=lambda row: row["seq"])

            flow = createflow(
                strip_url,
                (add_size_bucket, add_tag),
                batchsize=5,
            )
            try:
                for row in transformed:
                    flow(row)
                flow.close()
                processed = flow.getall()
                flow.join()
                self.assertTrue(flow.finished)
            finally:
                if not flow.finished:
                    flow.close()

            self.assertEqual(len(processed), len(self.source_rows))
            self.assertEqual(
                [row["seq"] for row in processed],
                list(range(len(self.source_rows))),
            )

            expected_versions, expected_rows = self._expected_versions(processed)

            idfactory = getsharedsequencefactory(100)
            parts = [
                DecoupledDimension(
                    SlowlyChangingDimension(
                        name="page",
                        key="pageid",
                        attributes=[
                            "url",
                            "size",
                            "domain",
                            "topleveldomain",
                            "serverversion",
                            "server",
                            "validfrom",
                            "validto",
                            "version",
                        ],
                        lookupatts=["url"],
                        versionatt="version",
                        fromatt="validfrom",
                        toatt="validto",
                        srcdateatt="lastmoddate",
                        srcdateparser=pygrametl.keepasis,
                        cachesize=-1,
                        prefill=True,
                        idfinder=idfactory(),
                        targetconnection=shared.copy(),
                    ),
                    batchsize=11,
                    queuesize=3,
                )
                for _ in range(2)
            ]
            pagedim = DimensionPartitioner(
                parts,
                partitioner=lambda row: hash(row["url"]),
            )
            testdim = CachedDimension(
                name="test",
                key="testid",
                attributes=["testname", "testauthor"],
                lookupatts=["testname"],
                prefill=True,
                targetconnection=shared.copy(),
            )
            datedim = CachedDimension(
                name="date",
                key="dateid",
                attributes=["date", "day", "month", "year"],
                lookupatts=["date"],
                prefill=True,
                targetconnection=shared.copy(),
            )
            fact_temp = tempfile.NamedTemporaryFile(dir=self.tempdir.name, delete=False)
            facttbl = DecoupledFactTable(
                BulkFactTable(
                    name="testresults",
                    keyrefs=["pageid", "testid", "dateid"],
                    measures=["errors"],
                    bulkloader=shared.copy().bulkloader,
                    bulksize=17,
                    tempdest=fact_temp,
                    usefilename=True,
                ),
                batchsize=13,
                queuesize=3,
                consumes=parts,
                returnvalues=False,
            )

            expected_fact_rows = []
            for row, expected_version in expected_rows:
                fact = {
                    "pageid": pagedim.scdensure(row),
                    "dateid": datedim.lookup(row, {"date": "downloaddate"}),
                    "testid": testdim.lookup(row, {"testname": "test"}),
                    "errors": row["errors"],
                }
                facttbl.insert(fact)
                expected_fact_rows.append(
                    (
                        row["url"],
                        expected_version,
                        row["size"],
                        row["domain"],
                        row["topleveldomain"],
                        row["serverversion"],
                        row["server"],
                        row["test"],
                        row["downloaddate"],
                        row["errors"],
                    )
                )
            shared.commit()
        finally:
            for part in locals().get("parts", []):
                part.shutdowndecoupled()
            facttbl = locals().get("facttbl")
            if facttbl is not None:
                facttbl.shutdowndecoupled()
            shared.close()
            fact_temp = locals().get("fact_temp")
            if fact_temp is not None:
                fact_temp.close()

        connection = sqlite3.connect(self.dbpath)
        try:
            actual_page_rows = connection.execute(
                """
                SELECT url, version, size, domain, topleveldomain,
                       serverversion, server, validfrom, validto, pageid
                FROM page
                """
            ).fetchall()
            self.assertEqual(
                len(actual_page_rows),
                sum(len(versions) for versions in expected_versions.values()),
            )
            self.assertEqual(
                len({row[9] for row in actual_page_rows}), len(actual_page_rows)
            )
            self.assertTrue(all(row[9] >= 100 for row in actual_page_rows))

            actual_versions = {}
            for (
                url,
                version,
                size,
                domain,
                topleveldomain,
                serverversion,
                server,
                validfrom,
                validto,
                pageid,
            ) in actual_page_rows:
                actual_versions.setdefault(url, []).append(
                    {
                        "version": version,
                        "validfrom": validfrom,
                        "validto": validto,
                        "attrs": (
                            size,
                            domain,
                            topleveldomain,
                            serverversion,
                            server,
                        ),
                        "pageid": pageid,
                    }
                )
            for url, versions in actual_versions.items():
                versions.sort(key=lambda item: item["version"])
                expected = expected_versions[url]
                self.assertEqual(len(versions), len(expected))
                for actual, expected_version in zip(versions, expected):
                    self.assertEqual(actual["version"], expected_version["version"])
                    self.assertEqual(actual["validfrom"], expected_version["validfrom"])
                    self.assertEqual(actual["validto"], expected_version["validto"])
                    self.assertEqual(actual["attrs"], expected_version["attrs"])

            actual_fact_rows = connection.execute(
                """
                SELECT p.url, p.version, p.size, p.domain, p.topleveldomain,
                       p.serverversion, p.server, t.testname, d.date, f.errors
                FROM testresults f
                JOIN page p ON f.pageid = p.pageid
                JOIN test t ON f.testid = t.testid
                JOIN date d ON f.dateid = d.dateid
                """
            ).fetchall()
            self.assertEqual(len(actual_fact_rows), len(expected_fact_rows))
            self.assertEqual(
                sorted(actual_fact_rows),
                sorted(expected_fact_rows),
            )
        finally:
            connection.close()


if __name__ == "__main__":
    unittest.main()
