#!/usr/bin/env python3
"""Run the TiForth SQL demo against isolated local TiDB servers."""

import argparse
import json
import math
import os
from pathlib import Path
import re
import subprocess
import tempfile
import time

import pymysql

QUERIES = {
    "Q1": """SELECT id,a,b,a*2+b AS score FROM t1
             WHERE a>100 AND b<=500 ORDER BY score DESC,id LIMIT 20""",
    "Q2": """SELECT /*+ HASH_AGG() */ grp,COUNT(*) AS cnt,COUNT(DISTINCT v) AS dcnt
             FROM t1 WHERE a>10 GROUP BY grp ORDER BY cnt DESC,grp LIMIT 20""",
    "Q3": """SELECT /*+ HASH_JOIN(t1,t2) HASH_AGG() */ t1.grp,COUNT(*) AS cnt
             FROM t1 JOIN t2 ON t1.k=t2.k
             WHERE t1.a>10 AND t2.b<500 AND t1.a+t2.b>50
             GROUP BY t1.grp ORDER BY cnt DESC,t1.grp LIMIT 20""",
    "Q4": """SELECT /*+ HASH_JOIN(t1,t2) */ t1.id,t2.val
             FROM t1 LEFT JOIN t2 ON t1.k=t2.k WHERE t1.a>10
             ORDER BY t1.id LIMIT 50""",
}

OPERATORS = {
    "Q1": {"filter", "project", "order"},
    "Q2": {"filter", "aggregate", "order"},
    "Q3": {"filter", "join", "aggregate", "order"},
    "Q4": {"join", "order"},
}

TRACE = re.compile(
    r"tiforth:\{ops:([\w+]+), rows_in:(\d+), rows_out:(\d+), "
    r"source:([^,]+), convert:([^,]+), step:([^}]+)\}"
)


def run(sql, connection, params=None):
    with connection.cursor() as cursor:
        cursor.execute(sql, params)
        return cursor.fetchall()


def start(binary, env, directory, port):
    command = [str(binary.resolve()), "--host=127.0.0.1", f"-P={port}",
               "--store=unistore", "--report-status=false", "-L=error",
               f"--path={directory / 'db'}", f"--socket={directory / 'sock'}",
               f"--temp-dir={directory / 'tmp'}", f"--log-file={directory / 'server.log'}",
               f"--log-slow-query={directory / 'slow.log'}"]
    directory.mkdir()
    with (directory / "server.stderr").open("w") as log:
        process = subprocess.Popen(command, env=env, stdout=log, stderr=log)
    try:
        for _ in range(150):
            if process.poll() is not None:
                raise RuntimeError((directory / "server.stderr").read_text())
            try:
                connection = pymysql.connect(host="127.0.0.1", port=port, user="root",
                                             autocommit=True, connect_timeout=1)
                return process, connection
            except pymysql.err.OperationalError:
                time.sleep(0.1)
        raise RuntimeError(f"TiDB did not listen on {port}")
    except BaseException:
        process.terminate()
        process.wait()
        raise


def seed(connection, rows, concurrency):
    run("CREATE DATABASE demo", connection)
    run("USE demo", connection)
    run("CREATE TABLE t1(id BIGINT PRIMARY KEY, a INT, b INT, grp INT, k INT, v INT)", connection)
    run("CREATE TABLE t2(k INT PRIMARY KEY, b INT, val INT)", connection)
    size = min(rows, 20000)
    with connection.cursor() as cursor:
        for start_row in range(1, rows + 1, 2000):
            cursor.executemany(
                "INSERT INTO t1 VALUES (%s,%s,%s,%s,%s,%s)",
                [
                    (i, None if i % 41 == 0 else i % 1003, None if i % 13 == 0 else (i * 13) % 997,
                     i % 101, None if i % 11 == 0 else i % (size * 2),
                     None if i % 7 == 0 else i % 211)
                    for i in range(start_row, min(start_row + 2000, rows + 1))
                ],
            )
        for start_row in range(0, size, 2000):
            cursor.executemany(
                "INSERT INTO t2 VALUES (%s,%s,%s)",
                [(i, (i * 17) % 701, i + 100)
                 for i in range(start_row, min(start_row + 2000, size))],
            )
    # Identical controls make the root predicates observable in both plans.
    for fn in ("gt", "le", "lt", "plus", "mul"):
        run("INSERT INTO mysql.expr_pushdown_blacklist VALUES (%s, 'tikv', 'demo')",
            connection, (fn,))
    run("ADMIN RELOAD EXPR_PUSHDOWN_BLACKLIST", connection)
    run("""SET tidb_opt_projection_push_down=0, tidb_opt_agg_push_down=0,
               tidb_opt_distinct_agg_push_down=0""", connection)
    if concurrency is not None:
        run("SET SESSION tidb_executor_concurrency = %s", connection, (concurrency,))
    run("ANALYZE TABLE t1,t2", connection)


def traces(plan):
    return [m.groups() for line in plan for field in line
            if isinstance(field, str) for m in TRACE.finditer(field)]


def percentile(samples, fraction):
    values = sorted(samples)
    return round(values[math.ceil(fraction * len(values)) - 1], 4)


def verify(native, candidate, repetitions):
    report = {}
    for name, query in QUERIES.items():
        expected = run(query, native)
        actual = run(query, candidate)
        assert actual == expected, (name, expected, actual)
        assert not traces(run("EXPLAIN ANALYZE " + query, native))
        plan = run("EXPLAIN ANALYZE " + query, candidate)
        hits = traces(plan)
        assert any(OPERATORS[name] <= set(hit[0].split("+")) and int(hit[1]) > 0 for hit in hits), (name, plan)
        case = {"rows": len(actual), "fragment_stats": hits}
        if repetitions:
            durations = [[], []]
            for _ in range(3):
                for connection in (native, candidate):
                    assert run(query, connection) == expected
            for i in range(repetitions):
                for j in ((0, 1) if i % 2 == 0 else (1, 0)):
                    start_time = time.perf_counter()
                    sampled = run(query, (native, candidate)[j])
                    durations[j].append((time.perf_counter() - start_time) * 1000)
                    assert sampled == expected
            case["latency_ms"] = {
                engine: {"p50": percentile(samples, 0.50),
                         "p95": percentile(samples, 0.95),
                         "p99": percentile(samples, 0.99), "samples": samples}
                for engine, samples in zip(("go", "tiforth"), durations)
            }
        report[name] = case
    # A nonnumeric result type exercises a Go-only plan.
    sql = "SELECT CONCAT('row-', id) FROM t1 WHERE id=2"
    assert run(sql, native) == run(sql, candidate)
    assert not traces(run("EXPLAIN ANALYZE " + sql, candidate))

    run("SET GLOBAL tidb_mem_oom_action = 'CANCEL'", candidate)
    run("SET SESSION tidb_mem_quota_query = 1048576", candidate)
    try:
        run(QUERIES["Q2"], candidate)
    except pymysql.MySQLError as exc:
        assert exc.args[0] == 8175, exc
        report["Q6"] = {"errno": exc.args[0], "message": exc.args[1]}
    else:
        raise AssertionError("Q6 did not hit the query memory quota")
    run("SET SESSION tidb_mem_quota_query = DEFAULT", candidate)
    assert run(QUERIES["Q2"], native) == run(QUERIES["Q2"], candidate)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", required=True, type=Path)
    parser.add_argument("--baseline", type=Path, help="Defaults to the same binary with TiForth off")
    parser.add_argument("--rows", type=int, default=1000)
    parser.add_argument("--repetitions", type=int, default=0)
    parser.add_argument("--concurrency", type=int, help="Set tidb_executor_concurrency in both sessions")
    parser.add_argument("--port", type=int, default=14406)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="tidb-tiforth-") as scratch:
        servers = []
        try:
            for name, binary, enabled, port in (
                ("go", args.baseline or args.server, "0", args.port),
                ("tiforth", args.server, "1", args.port + 1),
            ):
                process, connection = start(binary, dict(os.environ, TIDB_ENABLE_TIFORTH=enabled),
                                            Path(scratch) / name, port)
                servers.append((process, connection))
                seed(connection, args.rows, args.concurrency)
            report = verify(servers[0][1], servers[1][1], args.repetitions)
            print(json.dumps({"input_rows": args.rows, "executor_concurrency": args.concurrency, "cases": report}, indent=2))
        finally:
            for process, connection in reversed(servers):
                connection.close()
                process.terminate()
                process.wait(timeout=20)


if __name__ == "__main__":
    main()
