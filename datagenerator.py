# /// script
# requires-python = ">=3.11"
# dependencies = [
#     "pyarrow",
# ]
# ///

# A program for generating example data.
#
#  Copyright (c) 2009-2011 Christian Thomsen (chr@cs.aau.dk)
#
#  This file is free software: you may copy, redistribute and/or modify it
#  under the terms of the GNU General Public License version 2
#  as published by the Free Software Foundation.
#
#  This file is distributed in the hope that it will be useful, but
#  WITHOUT ANY WARRANTY; without even the implied warranty of
#  MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the GNU
#  General Public License for more details.
#
#  You should have received a copy of the GNU General Public License
#  along with this program.  If not, see <http://www.gnu.org/licenses/>.

import argparse
import importlib
import os
import random

import pyarrow as pa  # pyright: ignore[reportMissingImports]
import pyarrow.parquet as pq  # pyright: ignore[reportMissingImports]

try:
    params = importlib.import_module("params")
except ModuleNotFoundError:
    params = None


def read_param(name, default):
    if params is None:
        return default
    return getattr(params, name, default)


toplevels = read_param("toplevels", 15)
domains = read_param("domains", 50)
pages = read_param("pages", 100)
months = read_param("months", 12)
changeprob = read_param("changeprob", 50)
startyear = read_param("startyear", 2008)
tests = read_param("tests", 5)

DOWNLOAD_SCHEMA = pa.schema(
    [
        ("localfile", pa.string()),
        ("url", pa.string()),
        ("serverversion", pa.string()),
        ("size", pa.int64()),
        ("downloaddate", pa.string()),
        ("lastmoddate", pa.string()),
    ]
)

TEST_SCHEMA = pa.schema(
    [
        ("localfile", pa.string()),
        ("test", pa.string()),
        ("errors", pa.int64()),
    ]
)


def generateurls():
    toplevellist = [f"tl{i}" for i in range(toplevels)]
    domainlist = [f"domain{i}" for i in range(domains)]  # in each toplevel
    pagelist = [f"page{i}.html" for i in range(pages)]  # in each domain

    for t in toplevellist:
        for d in domainlist:
            for p in pagelist:
                yield f"http://www.{d}.{t}/{p}"


def write_parquet_files(directory=".", page_count=None, chunk_size=100_000):
    global pages
    if page_count is not None:
        if page_count < 1:
            raise ValueError(f"--pages must be a positive integer, got {page_count}")
        pages = page_count

    os.makedirs(directory, exist_ok=True)
    dl_path = os.path.join(directory, "downloadlog.parquet")
    tr_path = os.path.join(directory, "testresults.parquet")

    servers = ["SomeServer/1.0", "SomeServer/2.0", "SuperServer/3.0"]
    testlist = [(f"Test{t}", t) for t in range(tests)]
    cache = {}
    rnd = random.Random(1)

    dl_buf = []
    tr_buf = []

    def flush_dl(writer):
        if not dl_buf:
            return
        cols = list(zip(*dl_buf))
        table = pa.table(
            {
                "localfile": cols[0],
                "url": cols[1],
                "serverversion": cols[2],
                "size": cols[3],
                "downloaddate": cols[4],
                "lastmoddate": cols[5],
            },
            schema=DOWNLOAD_SCHEMA,
        )
        writer.write_table(table)
        dl_buf.clear()

    def flush_tr(writer):
        if not tr_buf:
            return
        cols = list(zip(*tr_buf))
        table = pa.table(
            {
                "localfile": cols[0],
                "test": cols[1],
                "errors": cols[2],
            },
            schema=TEST_SCHEMA,
        )
        writer.write_table(table)
        tr_buf.clear()

    with (
        pq.ParquetWriter(dl_path, DOWNLOAD_SCHEMA) as dl_writer,
        pq.ParquetWriter(tr_path, TEST_SCHEMA) as tr_writer,
    ):
        i = 0
        year = startyear
        for month in range(1, months + 1):
            if month > 1 and month % 12 == 1:
                year += 1
            downloaddate = f"{year}-{12 if month % 12 == 0 else month % 12:02d}-01"

            for url in generateurls():
                i += 1
                localfile = f"{i:08d}.tmp"
                if rnd.randint(1, 100) <= 100 - changeprob and url in cache:
                    line = cache[url]
                    line[0] = localfile
                    line[4] = downloaddate
                else:
                    tmp = int(url.split(".tl")[0].split("domain")[1])
                    server = servers[tmp % len(servers)]
                    size = rnd.randint(100, 15000)
                    day = rnd.randint(2, 28)
                    if month % 12 == 1:
                        lastmoddate = f"{year - 1}-12-{day:02d}"
                    elif month % 12 == 0:
                        lastmoddate = f"{year}-11-{day:02d}"
                    else:
                        lastmoddate = f"{year}-{month % 12 - 1:02d}-{day:02d}"
                    line = [localfile, url, server, size, downloaddate, lastmoddate]
                    cache[url] = line

                dl_buf.append(tuple(line))
                size_val = line[3]
                day_val = int(line[5].split("-")[-1])
                for test_name, test_no in testlist:
                    tr_buf.append(
                        (localfile, test_name, (test_no * size_val) % day_val)
                    )

                if len(dl_buf) >= chunk_size:
                    flush_dl(dl_writer)
                if len(tr_buf) >= chunk_size:
                    flush_tr(tr_writer)

        flush_dl(dl_writer)
        flush_tr(tr_writer)


def main():
    parser = argparse.ArgumentParser(
        description="Generate Parquet source data for the ETL benchmark."
    )
    parser.add_argument(
        "--pages",
        type=int,
        help="Number of pages per domain. Defaults to the module configuration.",
    )
    parser.add_argument(
        "--out-dir",
        type=str,
        default="data",
        help="Output directory for Parquet files (default: data).",
    )
    parser.add_argument(
        "--chunk-size",
        type=int,
        default=100_000,
        help="Rows per Parquet row group flush (default: 100000).",
    )

    args = parser.parse_args()
    write_parquet_files(
        directory=args.out_dir,
        page_count=args.pages,
        chunk_size=args.chunk_size,
    )


if __name__ == "__main__":
    main()
