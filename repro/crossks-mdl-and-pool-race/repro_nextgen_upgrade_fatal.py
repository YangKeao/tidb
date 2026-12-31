#!/usr/bin/env python3
"""Reproduce NextGen destructive consequences of cross-keyspace internal-session
misregistration into SYSTEM's Server.internalSessions:

  Part 2A — Short-txn MDL livelock:
    Multiple overlapping short (~2-6s) keyspace1 AutoAnalyze transactions keep
    re-blocking SYSTEM KS's `ALTER TABLE mysql.stats_meta` across distinct
    startTS values, because bumping SYSTEM's schemaVer does NOT bump keyspace1's
    schemaVer. Dozens of short AutoAnalyze tasks succeed while SYSTEM DDL starves.

  Part 2B — Real rolling-upgrade indefinite hang + user KS FATAL cascade:
    An in-flight keyspace1 AutoAnalyze stats save held on SYSTEM TiDB #1 blocks
    an upgrading SYSTEM TiDB #2 (v326) running real `doReentrantDDL` (which sets
    a 75s `internalSQLTimeout` context deadline, but `DoDDLJobWrapper` in
    `pkg/ddl/executor.go:8625-8660` ignores `ctx.Done()` while polling
    `GetHistoryJobByID`), so SYSTEM TiDB #2 hangs indefinitely past 75s while
    leaving `tidb_server_version = 325`. Immediately afterward, an upgrading
    keyspace1 TiDB #2 (v326) crashes with FATAL
    `bootstrap version of user keyspace must be smaller or equal to that of SYSTEM keyspace`.

  Also records PD etcd `minstartts` keys showing keyspace1 activity inside
  SYSTEM's `Server.internalSessions`.

Prerequisites:
  Start SeaweedFS S3 on 127.0.0.1:9105 and a NextGen tiup playground:v1.17.0
  (--mode tidb-x, --tag repro-nextgen-fatal, --port-offset 50000) with:
    GO_FAILPOINTS="github.com/pingcap/tidb/pkg/server/enableTestAPI=return(true)"
  Set TIDB_BIN to the NextGen failpoint-enabled tidb-server binary path.
"""

import base64
import json
import os
import re
import subprocess
import sys
import time
import urllib.request

SYS_PORT = int(os.environ.get("SYS_PORT", "53000"))
SYS_STATUS = int(os.environ.get("SYS_STATUS", "60080"))
USR_PORT = int(os.environ.get("USR_PORT", "54000"))
USR_STATUS = int(os.environ.get("USR_STATUS", "60081"))
PD_ADDR = os.environ.get("PD_ADDR", "127.0.0.1:52379")
DATA_DIR = os.environ.get("DATA_DIR", os.path.expanduser("~/.tiup/data/repro-nextgen-fatal"))
SYS_LOG = os.path.join(DATA_DIR, "tidb-0", "tidb.log")
SYS_TOML = os.path.join(DATA_DIR, "tidb-0", "tidb.toml")
USR_TOML = os.path.join(DATA_DIR, "tidb-1", "tidb.toml")
TIDB_BIN = os.environ["TIDB_BIN"]
SCRATCH = os.environ.get("SCRATCH", "/tmp/repro-nextgen-fatal")

FP_LOCK_STATS_META = "github.com/pingcap/tidb/pkg/statistics/handle/storage/pauseAfterLockStatsMetaForUpdate"
FP_SIMULATE_UPGRADE = "github.com/pingcap/tidb/pkg/session/simulateNextReleaseStatsMetaUpgrade"


def mysql_exec(port, sql, check=True, timeout=60):
    res = subprocess.run(
        ["mysql", "-h", "127.0.0.1", "-P", str(port), "-u", "root", "--batch", "--raw", "-e", sql],
        capture_output=True,
        text=True,
        timeout=timeout,
    )
    if check and res.returncode != 0:
        raise RuntimeError(f"SQL failed on port {port} (rc={res.returncode}):\nSQL: {sql}\nSTDERR: {res.stderr}")
    return res


def mysql_popen(port, sql):
    return subprocess.Popen(
        ["mysql", "-h", "127.0.0.1", "-P", str(port), "-u", "root", "--batch", "--raw", "-e", sql],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )


def fp_put(status_port, path, expr):
    url = f"http://127.0.0.1:{status_port}/fail/{path}"
    req = urllib.request.Request(url, data=expr.encode(), method="PUT")
    with urllib.request.urlopen(req, timeout=5) as resp:
        assert resp.status in (200, 204), f"PUT {url} -> {resp.status}"


def fp_delete(status_port, path):
    url = f"http://127.0.0.1:{status_port}/fail/{path}"
    req = urllib.request.Request(url, method="DELETE")
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            return resp.status
    except Exception:
        return None


def get_metrics(status_port, prefix="tidb_server_internal_sessions"):
    text = urllib.request.urlopen(f"http://127.0.0.1:{status_port}/metrics", timeout=5).read().decode()
    return [line for line in text.splitlines() if prefix in line and not line.startswith("#")]


def etcd_find_keys_containing(prefix, substr):
    key = prefix.encode()
    end = bytearray(key)
    for i in range(len(end) - 1, -1, -1):
        if end[i] < 0xFF:
            end[i] += 1
            end = bytes(end[: i + 1])
            break
    body = json.dumps({
        "key": base64.b64encode(key).decode(),
        "range_end": base64.b64encode(end).decode(),
    }).encode()
    req = urllib.request.Request(
        f"http://{PD_ADDR}/v3/kv/range",
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=5) as resp:
        data = json.loads(resp.read().decode())
    out = []
    for kv in data.get("kvs", []):
        k = base64.b64decode(kv["key"]).decode(errors="replace")
        if substr in k:
            v = base64.b64decode(kv["value"]).decode(errors="replace")
            out.append((k, v))
    return out


def read_count(port, sql):
    try:
        res = mysql_exec(port, sql, check=False, timeout=25)
    except subprocess.TimeoutExpired:
        return -1
    if res.returncode != 0:
        return -1
    lines = res.stdout.strip().splitlines()
    return int(lines[1]) if len(lines) >= 2 else 0


def read_internal_sessions_count(status_port):
    lines = get_metrics(status_port)
    if not lines:
        return 0
    return int(float(lines[0].split()[-1]))


def read_schema_version(port):
    out = mysql_exec(port, "SHOW STATUS LIKE 'ddl_schema_version';").stdout.strip().splitlines()
    return int(out[1].split("\t")[1])


def read_succeed_count():
    live = read_count(SYS_PORT, "SELECT COUNT(*) FROM mysql.tidb_global_task WHERE type='AutoAnalyze' AND state='succeed';")
    hist = read_count(SYS_PORT, "SELECT COUNT(*) FROM mysql.tidb_global_task_history WHERE type='AutoAnalyze' AND state='succeed';")
    return max(live, 0) + max(hist, 0)


def read_running_count():
    return read_count(SYS_PORT, "SELECT COUNT(*) FROM mysql.tidb_global_task WHERE type='AutoAnalyze' AND state='running';")


def read_log_since(offset):
    with open(SYS_LOG, "r", errors="replace") as f:
        f.seek(offset)
        return f.read()


def main():
    os.makedirs(SCRATCH, exist_ok=True)
    num_tables = 40
    sys_up = None
    usr_up = None
    try:
        print("=== Setup: Create 40 dirty unanalyzed tables in keyspace1 ===")
        print("SYS:", mysql_exec(SYS_PORT, "SELECT tidb_version();").stdout.strip())
        mysql_exec(USR_PORT, "SET GLOBAL tidb_enable_auto_analyze = OFF; DROP DATABASE IF EXISTS repro_db; CREATE DATABASE repro_db;")

        for b in range(0, num_tables, 10):
            stmts = ["SET SESSION cte_max_recursion_depth = 5000;"]
            for t in range(b, b + 10):
                stmts.append(f"CREATE TABLE repro_db.t{t} (id INT PRIMARY KEY, v INT);")
                stmts.append(
                    f"INSERT INTO repro_db.t{t} "
                    f"WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM seq WHERE n < 1500) "
                    f"SELECT n, n FROM seq;"
                )
            mysql_exec(USR_PORT, "\n".join(stmts), timeout=120)
        mysql_exec(USR_PORT, "FLUSH STATS_DELTA *.*;")
        for i in range(40):
            cnt = read_count(USR_PORT, "SELECT COUNT(*) FROM mysql.stats_meta WHERE count >= 1000;")
            if cnt >= num_tables:
                print(f"All {cnt} tables reflected in keyspace1 mysql.stats_meta after {i * 0.5:.1f}s.")
                break
            time.sleep(0.5)
        else:
            raise RuntimeError(f"Expected >= {num_tables} rows in mysql.stats_meta with count >= 1000")

        usr_ver = read_schema_version(USR_PORT)
        sys_ver = read_schema_version(SYS_PORT)
        target_sys_ver = usr_ver + 100
        i = 0
        while sys_ver < target_sys_ver:
            stmts = []
            for _ in range(10):
                stmts.append(f"CREATE TABLE IF NOT EXISTS test.bump_{i}(a INT); DROP TABLE IF EXISTS test.bump_{i};")
                i += 1
            mysql_exec(SYS_PORT, "\n".join(stmts), timeout=60)
            sys_ver = read_schema_version(SYS_PORT)
        print(f"SYS ddl_schema_version: {sys_ver}")
        print(f"USR ddl_schema_version: {usr_ver}")
        print("SYS stats_meta TID:", mysql_exec(SYS_PORT, "SELECT TIDB_TABLE_ID FROM information_schema.tables WHERE table_schema='mysql' AND table_name='stats_meta';").stdout.strip().replace("\n", " | "))
        print("USR stats_meta TID:", mysql_exec(USR_PORT, "SELECT TIDB_TABLE_ID FROM information_schema.tables WHERE table_schema='mysql' AND table_name='stats_meta';").stdout.strip().replace("\n", " | "))
        print("SYS tidb_server_version before:", mysql_exec(SYS_PORT, "SELECT variable_name, variable_value FROM mysql.tidb WHERE variable_name='tidb_server_version';").stdout.strip().replace("\n", " | "))

        # =====================================================================
        # Part 2A: Short-txn MDL livelock (DXF scheduler remains active!)
        # =====================================================================
        print("\n=== Part 2A: Infinite MDL livelock from short (~2-6s) keyspace1 AutoAnalyze txns ===")
        base_internal = read_internal_sessions_count(SYS_STATUS)
        print(f"  baseline SYS internal_sessions={base_internal}")
        fp_put(SYS_STATUS, FP_LOCK_STATS_META, "1*sleep(2000)->1*sleep(4000)->1*sleep(6000)->sleep(4500)")
        mysql_exec(USR_PORT, """
            SET GLOBAL tidb_auto_analyze_ratio = 0.01;
            SET GLOBAL tidb_auto_analyze_start_time = '00:00 +0000';
            SET GLOBAL tidb_auto_analyze_end_time = '23:59 +0000';
            SET GLOBAL tidb_enable_auto_analyze = ON;
            SET GLOBAL tidb_auto_analyze_concurrency = 6;
        """)

        for i in range(90):
            running = read_running_count()
            cur_internal = read_internal_sessions_count(SYS_STATUS)
            if i % 4 == 0 or (running >= 4 and cur_internal >= base_internal + 4):
                print(f"  [wait t+{i * 0.5:.1f}s] running={running} internal_sessions={cur_internal}")
            if running >= 4 and cur_internal >= base_internal + 4:
                # Give tasks 1.5s to reach SaveAnalyzeResultToStorage (FOR UPDATE on stats_meta)
                time.sleep(1.5)
                break
            time.sleep(0.5)
        else:
            raise RuntimeError("Part 2A: never observed >= 4 concurrent AutoAnalyze tasks with misregistered sessions")

        livelock_log_offset = os.path.getsize(SYS_LOG)
        succeed_start = read_succeed_count()
        t_ll = time.monotonic()
        alter_proc = mysql_popen(SYS_PORT, "ALTER TABLE mysql.stats_meta COMMENT = 'livelock_by_short_user_txns';")
        printed_minstartts = False
        for sec in range(1, 70):
            rc = alter_proc.poll()
            if rc is not None:
                livelock_elapsed = time.monotonic() - t_ll
                out, err = alter_proc.communicate()
                succeed_end = read_succeed_count()
                print(f"  [t+{livelock_elapsed:.2f}s] ALTER TABLE finished rc={rc} succeed={succeed_start}->{succeed_end} stderr={err.strip()!r}")
                break
            if sec % 5 == 0:
                running = read_running_count()
                succeed = read_succeed_count()
                mdl = mysql_exec(SYS_PORT, "SELECT job_id, version, table_ids FROM mysql.tidb_mdl_info;", check=False).stdout.strip().replace("\n", " | ")
                print(f"  [t+{sec}s] ALTER blocked; running={running} succeed={succeed} internal_sessions={get_metrics(SYS_STATUS)} mdl_info={mdl}")
                if not printed_minstartts:
                    kvs = etcd_find_keys_containing("/keyspaces/", "minstartts")
                    if kvs:
                        print(f"  etcd /keyspaces/*minstartts*: {kvs}")
                        printed_minstartts = True
            time.sleep(1.0)
        else:
            alter_proc.terminate()
            alter_proc.wait(timeout=5)
            livelock_elapsed = time.monotonic() - t_ll
            succeed_end = read_succeed_count()
            print(f"  [t+{livelock_elapsed:.2f}s] ALTER TABLE still blocked after 70s! succeed={succeed_start}->{succeed_end}")

        ll_log = read_log_since(livelock_log_offset)
        ll_block_lines = [l for l in ll_log.splitlines() if "old running transaction block DDL" in l]
        distinct_start_ts = sorted(set(re.findall(r"startTS=(\d+)", "\n".join(ll_block_lines))))
        print(f"Part 2A summary: elapsed={livelock_elapsed:.2f}s, succeed_delta={succeed_end - succeed_start}, "
              f"block_log_lines={len(ll_block_lines)}, distinct_startTS_count={len(distinct_start_ts)}")
        print(f"Distinct blocking startTS values (first 10): {distinct_start_ts[:10]}")
        for line in ll_block_lines[:3]:
            print("  ", line)
        if len(ll_block_lines) > 6:
            print("   ...")
            for line in ll_block_lines[-3:]:
                print("  ", line)

        # Drain Part 2A cleanly before Part 2B.
        mysql_exec(USR_PORT, "SET GLOBAL tidb_enable_auto_analyze = OFF;")
        fp_delete(SYS_STATUS, FP_LOCK_STATS_META)
        for _ in range(60):
            if read_running_count() == 0:
                break
            time.sleep(0.5)
        time.sleep(1.0)

        assert livelock_elapsed >= 15.0, f"Part 2A: expected elapsed >= 15s, got {livelock_elapsed:.2f}s"
        assert len(distinct_start_ts) >= 3, f"Part 2A: expected >= 3 distinct blocking startTS, got {len(distinct_start_ts)}"
        assert (succeed_end - succeed_start) >= 10, f"Part 2A: expected >= 10 succeeded tasks, got {succeed_end - succeed_start}"
        print("Part 2A PASSED: short (~2-6s) keyspace1 AutoAnalyze txns repeatedly re-blocked SYSTEM DDL across distinct startTS values!")

        # =====================================================================
        # Part 2B: Real 75s rolling-upgrade FATAL crash-loop + user KS FATAL
        # =====================================================================
        print("\n=== Part 2B: Real SYSTEM KS rolling-upgrade hang (past 75s internalSQLTimeout) + keyspace1 FATAL ===")
        mysql_exec(USR_PORT, """
            CREATE TABLE repro_db.t_upgrade_blocker (id INT PRIMARY KEY, v INT);
            SET SESSION cte_max_recursion_depth = 5000;
            INSERT INTO repro_db.t_upgrade_blocker
                WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM seq WHERE n < 1500)
                SELECT n, n FROM seq;
            FLUSH STATS_DELTA *.*;
        """)
        blocker_tid = mysql_exec(
            USR_PORT,
            "SELECT TIDB_TABLE_ID FROM information_schema.tables WHERE table_schema='repro_db' AND table_name='t_upgrade_blocker';",
        ).stdout.strip().splitlines()[1]
        for _ in range(30):
            if read_count(USR_PORT, f"SELECT COUNT(*) FROM mysql.stats_meta WHERE table_id = {blocker_tid} AND count >= 1000;") >= 1:
                break
            time.sleep(0.5)
        print(f"Created repro_db.t_upgrade_blocker (TID={blocker_tid}) reflected in mysql.stats_meta.")

        print("SYS internal_sessions BEFORE blocker AutoAnalyze:", get_metrics(SYS_STATUS))
        fp_put(SYS_STATUS, FP_LOCK_STATS_META, "pause")
        mysql_exec(USR_PORT, """
            SET GLOBAL tidb_enable_auto_analyze = ON;
            SET GLOBAL tidb_auto_analyze_concurrency = 2;
        """)
        for i in range(60):
            running = read_running_count()
            if running >= 1:
                print(f"  [wait t+{i * 0.5:.1f}s] blocker AutoAnalyze running={running}; internal_sessions={get_metrics(SYS_STATUS)}")
                break
            time.sleep(0.5)
        else:
            raise RuntimeError("Part 2B: blocker AutoAnalyze task did not start")

        time.sleep(3.0)
        print("SYS internal_sessions WHILE blocker paused on stats_meta:", get_metrics(SYS_STATUS))
        for prefix in ("/keyspaces/", "/tidb/"):
            kvs = etcd_find_keys_containing(prefix, "minstartts")
            print(f"etcd {prefix}*minstartts*: {kvs}")
        print("Running AutoAnalyze task:\n", mysql_exec(SYS_PORT, "SELECT id, task_key, keyspace, state, step, start_time FROM mysql.tidb_global_task WHERE type='AutoAnalyze' AND state='running';").stdout.strip())

        upgrade_log_offset = os.path.getsize(SYS_LOG)
        sys_up_log = os.path.join(SCRATCH, "sys-upgrade.log")
        sys_up_tmp = os.path.join(SCRATCH, "sys-upgrade-tmp")
        os.makedirs(sys_up_tmp, exist_ok=True)
        env = os.environ.copy()
        env["GO_FAILPOINTS"] = f"{FP_SIMULATE_UPGRADE}=return(true)"
        t0 = time.monotonic()
        with open(sys_up_log, "w") as logf:
            sys_up = subprocess.Popen(
                [
                    TIDB_BIN,
                    "-P", "53002",
                    "--status", "60082",
                    "--store=tikv",
                    f"--path={PD_ADDR}",
                    f"--config={SYS_TOML}",
                    f"--temp-dir={sys_up_tmp}",
                ],
                env=env,
                stdout=logf,
                stderr=subprocess.STDOUT,
                text=True,
            )
            print(f"  [t+0s] Upgrading SYSTEM TiDB #2 started (pid={sys_up.pid})")
            sys_hung_past_90s = False
            for sec in range(1, 91):
                rc = sys_up.poll()
                if rc is not None:
                    elapsed = time.monotonic() - t0
                    print(f"  [t+{elapsed:.1f}s] SYSTEM TiDB #2 EXITED with rc={rc}!")
                    break
                if sec % 10 == 0:
                    mdl = mysql_exec(SYS_PORT, "SELECT job_id, version, table_ids FROM mysql.tidb_mdl_info;", check=False).stdout.strip().replace("\n", " | ")
                    print(f"  [t+{sec}s] still hung in upgrade mode; mdl_info={mdl}")
                time.sleep(1.0)
            else:
                sys_hung_past_90s = True
                elapsed = time.monotonic() - t0
                print(f"  [t+{elapsed:.1f}s] CONFIRMED: SYSTEM TiDB #2 still hung past doReentrantDDL's 75s timeout!")

            sys_ver_after = mysql_exec(SYS_PORT, "SELECT variable_name, variable_value FROM mysql.tidb WHERE variable_name='tidb_server_version';").stdout.strip()
            print("\nSYSTEM tidb_server_version while SYSTEM TiDB #2 hung in upgrade mode:\n" + sys_ver_after)

            up_block_lines = [l for l in read_log_since(upgrade_log_offset).splitlines() if "old running transaction block DDL" in l]
            print(f"\n=== SYSTEM TiDB #1 'old running transaction block DDL' count during upgrade: {len(up_block_lines)} ===")
            for line in up_block_lines[:3]:
                print("  ", line)
            if len(up_block_lines) > 6:
                print("   ...")
                for line in up_block_lines[-3:]:
                    print("  ", line)

            print("\n=== Launching upgrading keyspace1 TiDB #2 (v326 -> immediate FATAL cascade) ===")
            usr_up_log = os.path.join(SCRATCH, "usr-upgrade.log")
            usr_up_tmp = os.path.join(SCRATCH, "usr-upgrade-tmp")
            os.makedirs(usr_up_tmp, exist_ok=True)
            with open(usr_up_log, "w") as usr_logf:
                usr_up = subprocess.Popen(
                    [
                        TIDB_BIN,
                        "-P", "54002",
                        "--status", "60083",
                        "--store=tikv",
                        f"--path={PD_ADDR}",
                        f"--config={USR_TOML}",
                        f"--temp-dir={usr_up_tmp}",
                    ],
                    env=env,
                    stdout=usr_logf,
                    stderr=subprocess.STDOUT,
                    text=True,
                )
                usr_rc = usr_up.wait(timeout=30)
            print(f"keyspace1 TiDB #2 EXITED with rc={usr_rc}")
            with open(usr_up_log, "r", errors="replace") as f:
                usr_log_text = f.read()
            print("\n=== keyspace1 TiDB #2 FATAL log lines ===")
            for line in usr_log_text.splitlines():
                if "[FATAL]" in line or "bootstrap version of user keyspace" in line:
                    print(line)

        with open(sys_up_log, "r", errors="replace") as f:
            up_log_text = f.read()
        tail_lines = [l for l in up_log_text.splitlines() if "DDL job is not in history" in l]
        print(f"\n=== SYSTEM TiDB #2 upgrade log summary ===")
        print(f"  'DDL job is not in history, maybe not run' count: {len(tail_lines)}")
        if tail_lines:
            print("  first:", tail_lines[0])
            print("  last: ", tail_lines[-1])

        ok_sys = sys_hung_past_90s
        ok_usr = usr_rc != 0 and "bootstrap version of user keyspace must be smaller or equal to that of SYSTEM keyspace" in usr_log_text
        ok_ver = "\t325" in sys_ver_after
        if not (ok_sys and ok_usr and ok_ver and len(up_block_lines) > 0):
            print(f"FAILED: ok_sys={ok_sys} ok_usr={ok_usr} ok_ver={ok_ver} block_lines={len(up_block_lines)}", file=sys.stderr)
            sys.exit(1)
        print("\nSUCCESS: Reproduced Part 2A (short-txn MDL livelock) + Part 2B (SYSTEM upgrade indefinite hang past 75s + keyspace1 FATAL cascade)!")
    finally:
        for p in (sys_up, usr_up):
            if p is not None and p.poll() is None:
                p.terminate()
                try:
                    p.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    p.kill()
        fp_delete(SYS_STATUS, FP_LOCK_STATS_META)


if __name__ == "__main__":
    main()
