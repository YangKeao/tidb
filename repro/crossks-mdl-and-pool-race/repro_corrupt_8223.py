#!/usr/bin/env python3
"""Reproduce silent data/index corruption (ERROR 8223) in Classic TiDB caused by
pkg/ddl/session/session_pool.go calling sg.resPool.Put(ctx) before
infosync.DeleteInternalSession(ctx).

Uses TiDB's background MVService scheduled refresh so there is NO external
MySQL client session holding MDL on mv_mdl; both MVService's outer session and
refreshSctx are internal sessions borrowed from the shared do.sysSessionPool
that DXF backfill wraps in pkg/ddl/backfilling_dist_executor.go:157.

Prerequisites:
  Start a Classic TiDB playground with:
    GO_FAILPOINTS="github.com/pingcap/tidb/pkg/server/enableTestAPI=return(true)" \\
    ~/.tiup/bin/tiup playground:v1.17.0 v9.0.0-beta.2.pre-nightly \\
      --mode tidb --tag repro-corrupt-8223 \\
      --db 1 --pd 1 --kv 1 --tiflash 0 --without-monitor \\
      --db.binpath "$SCRATCH/tidb-server-classic-fp" \\
      --db.config "$SCRATCH/tidb-classic.toml" \\
      --port-offset 40000
"""

import os
import re
import subprocess
import sys
import time
import urllib.error
import urllib.request

PORT = int(os.environ.get("PORT", "44000"))
STATUS_PORT = int(os.environ.get("STATUS_PORT", "50080"))
LOG_PATH = os.environ.get(
    "LOG_PATH",
    os.path.expanduser("~/.tiup/data/repro-corrupt-8223/tidb-0/tidb.log"),
)

FP_SHARED_LOG = "github.com/pingcap/tidb/pkg/ddl/session/logBeforePauseSharedPoolPut"
FP_SHARED_PAUSE = "github.com/pingcap/tidb/pkg/ddl/session/pauseAfterSharedPoolPutBeforeDeleteInternalSession"
FP_MV_LOG = "github.com/pingcap/tidb/pkg/executor/logBeforePauseMVRefreshAfterDataChanges"
FP_MV_PAUSE = "github.com/pingcap/tidb/pkg/executor/pauseRefreshMaterializedViewAfterDataChanges"


def mysql_exec(sql, check=True, timeout=60):
    res = subprocess.run(
        ["mysql", "-h", "127.0.0.1", "-P", str(PORT), "-u", "root", "--batch", "--raw", "-e", sql],
        capture_output=True,
        text=True,
        timeout=timeout,
    )
    if check and res.returncode != 0:
        raise RuntimeError(f"SQL failed (rc={res.returncode}):\nSQL: {sql}\nSTDOUT: {res.stdout}\nSTDERR: {res.stderr}")
    return res


def mysql_popen(sql):
    return subprocess.Popen(
        ["mysql", "-h", "127.0.0.1", "-P", str(PORT), "-u", "root", "--batch", "--raw", "-e", sql],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )


def fp_put(path, expr):
    url = f"http://127.0.0.1:{STATUS_PORT}/fail/{path}"
    req = urllib.request.Request(url, data=expr.encode(), method="PUT")
    with urllib.request.urlopen(req, timeout=5) as resp:
        assert resp.status in (200, 204), f"PUT {url} -> {resp.status}"


def fp_delete(path):
    url = f"http://127.0.0.1:{STATUS_PORT}/fail/{path}"
    req = urllib.request.Request(url, method="DELETE")
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            return resp.status
    except urllib.error.HTTPError as e:
        body = e.read().decode(errors="replace")
        if e.code in (400, 404) and ("not" in body.lower() or "exist" in body.lower() or "disable" in body.lower()):
            return e.code
        raise RuntimeError(f"DELETE {url} -> {e.code}: {body}") from e


def read_log_since(offset):
    with open(LOG_PATH, "r", errors="replace") as f:
        f.seek(offset)
        data = f.read()
        return data, f.tell()


def main():
    print(f"=== Verify failpoint HTTP endpoint http://127.0.0.1:{STATUS_PORT}/fail/ ===")
    with urllib.request.urlopen(f"http://127.0.0.1:{STATUS_PORT}/fail/", timeout=5) as resp:
        print("GET /fail/ status:", resp.status)

    print("=== Step 1: Configure globals & create t_other + mv_mdl ===")
    print(mysql_exec("SELECT tidb_version();").stdout.strip())
    mysql_exec("""
        SET GLOBAL tidb_enable_dist_task = ON;
        SET GLOBAL tidb_ddl_enable_fast_reorg = ON;
        SET GLOBAL tidb_ddl_reorg_worker_cnt = 16;
        SET GLOBAL tidb_enable_metadata_lock = ON;
        SET GLOBAL tidb_mview_enable = ON;
        DROP DATABASE IF EXISTS repro_corrupt;
        CREATE DATABASE repro_corrupt;
        CREATE TABLE repro_corrupt.t_other (id INT PRIMARY KEY, a INT);
        SET SESSION cte_max_recursion_depth = 20000;
        INSERT INTO repro_corrupt.t_other
            WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < 16000)
            SELECT n, n FROM seq;
        SPLIT TABLE repro_corrupt.t_other BETWEEN (0) AND (16000) REGIONS 16;

        SET SESSION tidb_mview_enable = ON;
        CREATE TABLE repro_corrupt.src_mv_mdl (id INT PRIMARY KEY, g INT NOT NULL, v INT NOT NULL);
        INSERT INTO repro_corrupt.src_mv_mdl VALUES (1, 1, 10);
        CREATE MATERIALIZED VIEW LOG ON repro_corrupt.src_mv_mdl (id, g, v);
        CREATE MATERIALIZED VIEW repro_corrupt.mv_mdl (g, s, cnt)
            REFRESH FAST AS
            SELECT g, SUM(v), COUNT(*) FROM repro_corrupt.src_mv_mdl GROUP BY g;
        INSERT INTO repro_corrupt.src_mv_mdl VALUES (2, 1, 20), (3, 2, 30);
    """)
    print("Created t_other (16000 rows, 16 regions) and mv_mdl (unscheduled, with pending delta rows).")

    for fp in (FP_SHARED_LOG, FP_SHARED_PAUSE, FP_MV_LOG, FP_MV_PAUSE):
        fp_delete(fp)

    log_offset = os.path.getsize(LOG_PATH)
    # Pause ALL workers returning sessions to the shared DestroyableSessionPool
    # so both MVService's outer session and refreshSctx borrow armed sessions.
    fp_put(FP_SHARED_LOG, "return(true)")
    fp_put(FP_SHARED_PAUSE, "pause")
    fp_put(FP_MV_LOG, "return(true)")
    fp_put(FP_MV_PAUSE, "pause")

    print("\n=== Step 2: Launch DXF ADD INDEX on t_other (arms shared pool sessions) ===")
    ddl_other = mysql_popen("ALTER TABLE repro_corrupt.t_other ADD INDEX idx_a(a);")

    armed_sctxs = set()
    buf = ""
    deadline = time.monotonic() + 60.0
    shared_pat = re.compile(r'repro: pausing after shared pool Put before DeleteInternalSession.*?sctx=(0x[0-9a-f]+)')
    while time.monotonic() < deadline:
        chunk, log_offset = read_log_since(log_offset)
        if chunk:
            buf += chunk
            for m in shared_pat.finditer(buf):
                armed_sctxs.add(m.group(1))
            # Keep only trailing fragment for next match check
            buf = ""
        if len(armed_sctxs) >= 2:
            # Give remaining concurrent workers a brief moment to finish Put()
            time.sleep(1.5)
            chunk, log_offset = read_log_since(log_offset)
            for m in shared_pat.finditer(chunk):
                armed_sctxs.add(m.group(1))
            break
        time.sleep(0.1)

    if len(armed_sctxs) < 2:
        fp_delete(FP_SHARED_PAUSE)
        fp_delete(FP_SHARED_LOG)
        fp_delete(FP_MV_PAUSE)
        fp_delete(FP_MV_LOG)
        out, err = ddl_other.communicate(timeout=30)
        raise RuntimeError(f"Expected >= 2 armed sctxs, got {armed_sctxs}; ddl_other rc={ddl_other.returncode} err={err!r}")

    print(f"Armed {len(armed_sctxs)} paused worker Put(sctx) calls before DeleteInternalSession:")
    for ptr in sorted(armed_sctxs):
        print(f"  armed sctx = {ptr}")

    print("\n=== Step 3: Trigger background MVService scheduled refresh (NO client session!) ===")
    mysql_exec("SET SESSION tidb_mview_enable = ON; ALTER MATERIALIZED VIEW repro_corrupt.mv_mdl REFRESH START WITH NOW() NEXT NOW() + INTERVAL 2 SECOND;")

    mv_pat = re.compile(r'repro: pausing MV refresh after data changes before commit.*?sctx=(0x[0-9a-f]+).*?enableMDL=(true|false)')
    mv_match = None
    buf = ""
    deadline = time.monotonic() + 45.0
    while time.monotonic() < deadline:
        chunk, log_offset = read_log_since(log_offset)
        if chunk:
            buf += chunk
            mv_match = mv_pat.search(buf)
            if mv_match:
                break
        time.sleep(0.1)

    if not mv_match:
        fp_delete(FP_SHARED_PAUSE)
        fp_delete(FP_SHARED_LOG)
        fp_delete(FP_MV_PAUSE)
        fp_delete(FP_MV_LOG)
        ddl_other.wait(timeout=30)
        raise RuntimeError("MVService did not hit pauseRefreshMaterializedViewAfterDataChanges within 30s!")

    refresh_sctx, enable_mdl = mv_match.group(1), mv_match.group(2)
    print(f"MVService background refresh PAUSED: refreshSctx={refresh_sctx}, enableMDL={enable_mdl}")
    print(f"Is refreshSctx in armed_sctxs? {refresh_sctx in armed_sctxs}")
    assert enable_mdl == "true", f"Expected enableMDL=true, got {enable_mdl}"
    assert refresh_sctx in armed_sctxs, f"refreshSctx={refresh_sctx} not in armed_sctxs={armed_sctxs}"

    print(f"\n=== Step 4: Resume Goroutine A workers -> DeleteInternalSession evicts active MVService session(s) ===")
    fp_delete(FP_SHARED_PAUSE)
    fp_delete(FP_SHARED_LOG)
    out, err = ddl_other.communicate(timeout=30)
    print(f"ALTER TABLE t_other ADD INDEX idx_a(a) finished: rc={ddl_other.returncode} stderr={err.strip()!r}")
    assert ddl_other.returncode == 0, f"t_other DDL failed: {err}"
    time.sleep(0.5)

    print("\n=== Step 5: Run ALTER TABLE repro_corrupt.mv_mdl ADD INDEX idx_s(s) (must NOT block on MDL!) ===")
    t0 = time.monotonic()
    res_ddl = mysql_exec("ALTER TABLE repro_corrupt.mv_mdl ADD INDEX idx_s(s);", check=False, timeout=20)
    elapsed = time.monotonic() - t0
    print(f"ALTER TABLE mv_mdl ADD INDEX idx_s(s) finished in {elapsed:.3f}s: rc={res_ddl.returncode} stderr={res_ddl.stderr.strip()!r}")
    assert res_ddl.returncode == 0, f"Expected ADD INDEX on mv_mdl to bypass MDL and succeed, got rc={res_ddl.returncode}: {res_ddl.stderr}"

    print("\n=== Step 6: Resume MVService background refresh (commits silently with NO error!) ===")
    fp_delete(FP_MV_PAUSE)
    fp_delete(FP_MV_LOG)

    mview_id = mysql_exec(
        "SELECT TIDB_TABLE_ID FROM information_schema.tables WHERE table_schema='repro_corrupt' AND table_name='mv_mdl';"
    ).stdout.strip().splitlines()[1]
    hist_out = ""
    deadline = time.monotonic() + 30.0
    while time.monotonic() < deadline:
        res_h = mysql_exec(
            f"SELECT REFRESH_STATUS, REFRESH_METHOD, REFRESH_ROWS, REFRESH_FAILED_REASON "
            f"FROM mysql.tidb_mview_refresh_hist "
            f"WHERE MVIEW_ID = {mview_id} ORDER BY REFRESH_START_TIME DESC LIMIT 3;",
            check=False,
        )
        hist_out = res_h.stdout.strip()
        if "\tsuccess\t" in hist_out.lower():
            break
        time.sleep(0.5)
    print("mysql.tidb_mview_refresh_hist:\n" + hist_out)

    print("\n=== Step 7: Verify silent data/index corruption on repro_corrupt.mv_mdl ===")
    admin_res = mysql_exec("ADMIN CHECK TABLE repro_corrupt.mv_mdl;", check=False)
    print(f"ADMIN CHECK TABLE repro_corrupt.mv_mdl: rc={admin_res.returncode}")
    print("STDOUT:", admin_res.stdout.strip())
    print("STDERR:", admin_res.stderr.strip())

    print("\nSHOW INDEX FROM repro_corrupt.mv_mdl:")
    print(mysql_exec("SHOW INDEX FROM repro_corrupt.mv_mdl;").stdout.strip())

    print("\nFull table scan (USE INDEX () ORDER BY g):")
    print(mysql_exec("SELECT g, s, cnt FROM repro_corrupt.mv_mdl USE INDEX () ORDER BY g;").stdout.strip())

    print("\nSecondary index scan (USE INDEX (idx_s) ORDER BY s):")
    print(mysql_exec("SELECT g, s, cnt FROM repro_corrupt.mv_mdl USE INDEX (idx_s) ORDER BY s;").stdout.strip())

    if admin_res.returncode == 0 or "8223" not in admin_res.stderr:
        print("FAILED: Did not observe ERROR 8223!", file=sys.stderr)
        sys.exit(1)
    print("\nSUCCESS: Reproduced ERROR 8223 silent data/index corruption on Classic TiDB via MVService!")


if __name__ == "__main__":
    main()
