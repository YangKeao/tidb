# Reproduction: Cross-Keyspace Internal-Session Misregistration & `ddl/session/session_pool.go` Put/Delete Race

Base commit: `upstream/master` @ `1bbbb9ec706a313f20eb935d2af2d2c0bb4fb125`

This branch contains **zero production logic changes**. It only adds minimal, inert failpoints (restored via `make failpoint-disable`) and two external Python drivers so anyone can deterministically reproduce the destructive consequences against real Classic and NextGen TiDB clusters.

## Failpoints Added

| File | Failpoint Name | Purpose |
| --- | --- | --- |
| `pkg/ddl/session/session_pool.go` | `logBeforePauseSharedPoolPut` | Logs the `sctx` pointer when a `util.DestroyableSessionPool` wrapper returns a session in `Put()`, right between `sg.resPool.Put(ctx)` (L87) and `infosync.DeleteInternalSession(ctx)` (L88). Guarded by `_, isShared := sg.resPool.(util.DestroyableSessionPool)` so DDL's private `*pools.ResourcePool` is unaffected. |
| `pkg/ddl/session/session_pool.go` | `pauseAfterSharedPoolPutBeforeDeleteInternalSession` | External HTTP `pause` between `sg.resPool.Put(ctx)` and `infosync.DeleteInternalSession(ctx)`. |
| `pkg/executor/mview_refresh.go` | `logBeforePauseMVRefreshAfterDataChanges` | Logs `refreshSctx` pointer and `EnableMDL` flag right after existing `refreshMaterializedViewAfterDataChanges` callback. |
| `pkg/executor/mview_refresh.go` | `pauseRefreshMaterializedViewAfterDataChanges` | External HTTP `pause` right after MV refresh data changes and before commit. |
| `pkg/statistics/handle/storage/save.go` | `pauseAfterLockStatsMetaForUpdate` | External HTTP `sleep(...)` or `pause` immediately after `SELECT ... FROM mysql.stats_meta WHERE table_id IN (...) FOR UPDATE` (so `mysql.stats_meta` is already recorded in `TxnCtx.relatedTableForMDL`). |
| `pkg/session/session.go` | `simulateNextReleaseStatsMetaUpgrade` | Opt-in via `GO_FAILPOINTS` on upgrading nodes only; appends a synthetic `version326` upgrade step executing real `doReentrantDDL(s, "ALTER TABLE mysql.stats_meta ADD COLUMN IF NOT EXISTS repro_upgrade_col INT DEFAULT 0")`. |

## Build

```bash
# Classic binary (Repro 1)
make failpoint-enable
make server TARGET="$SCRATCH/tidb-server-classic-fp"
# NextGen binary (Repro 2)
NEXT_GEN=1 make server TARGET="$SCRATCH/tidb-server-nextgen-fp"
make failpoint-disable
```

Confirm versions:
- Classic: `Kernel Type: Classic`
- NextGen: `Kernel Type: Next Generation`

Note: if `/tmp` is a small `tmpfs`, set `temp-dir` in `tidb-*.toml` to a directory with sufficient free disk space to avoid `ERROR 8256` during DXF `ADD INDEX` ingest.

---

## Repro 1 — Classic TiDB Silent Data/Index Corruption (`ERROR 8223`)

Demonstrates the `pkg/ddl/session/session_pool.go:87-88` `Put()`-before-`DeleteInternalSession()` race evicting an active background `MVService` write session (`EnableMDL=true`) from `Server.internalSessions`, letting a concurrent `ALTER TABLE ... ADD INDEX` bypass MDL and silently corrupt the secondary index.

### Run

```bash
GO_FAILPOINTS="github.com/pingcap/tidb/pkg/server/enableTestAPI=return(true)" \
  ~/.tiup/bin/tiup playground:v1.17.0 v9.0.0-beta.2.pre-nightly \
  --mode tidb --tag repro-corrupt-8223 \
  --db 1 --pd 1 --kv 1 --tiflash 0 --without-monitor \
  --db.binpath "$SCRATCH/tidb-server-classic-fp" \
  --db.config "$SCRATCH/tidb-classic.toml" \
  --port-offset 40000

python3 repro/crossks-mdl-and-pool-race/repro_corrupt_8223.py
```

HTTP failpoints toggled automatically by `repro_corrupt_8223.py` on `http://127.0.0.1:50080/fail/`:
- `PUT .../pkg/ddl/session/logBeforePauseSharedPoolPut` = `return(true)`
- `PUT .../pkg/ddl/session/pauseAfterSharedPoolPutBeforeDeleteInternalSession` = `pause`
- `PUT .../pkg/executor/logBeforePauseMVRefreshAfterDataChanges` = `return(true)`
- `PUT .../pkg/executor/pauseRefreshMaterializedViewAfterDataChanges` = `pause`
- Then `DELETE` each pair to advance the exact interleaving.

### Verified Live Output

```text
=== Step 2: Launch DXF ADD INDEX on t_other (arms shared pool sessions) ===
Armed 8 paused worker Put(sctx) calls before DeleteInternalSession:
  armed sctx = 0x1662d73ca508
  ...
  armed sctx = 0x1662dbf73908
  ...

=== Step 3: Trigger background MVService scheduled refresh (NO client session!) ===
MVService background refresh PAUSED: refreshSctx=0x1662dbf73908, enableMDL=true
Is refreshSctx in armed_sctxs? True

=== Step 4: Resume Goroutine A workers -> DeleteInternalSession evicts active MVService session(s) ===
ALTER TABLE t_other ADD INDEX idx_a(a) finished: rc=0 stderr=''

=== Step 5: Run ALTER TABLE repro_corrupt.mv_mdl ADD INDEX idx_s(s) (must NOT block on MDL!) ===
ALTER TABLE mv_mdl ADD INDEX idx_s(s) finished in 1.948s: rc=0 stderr=''

=== Step 6: Resume MVService background refresh (commits silently with NO error!) ===
mysql.tidb_mview_refresh_hist:
REFRESH_STATUS	REFRESH_METHOD	REFRESH_ROWS	REFRESH_FAILED_REASON
success	fast auto	2	NULL

=== Step 7: Verify silent data/index corruption on repro_corrupt.mv_mdl ===
ADMIN CHECK TABLE repro_corrupt.mv_mdl: rc=1
STDERR: ERROR 8223 (HY000) at line 1: data inconsistency in table: mv_mdl, index: idx_s, handle: ?, index-values:"?" != record-values:"?"

Full table scan (USE INDEX () ORDER BY g):
g	s	cnt
1	30	2
2	30	1

Secondary index scan (USE INDEX (idx_s) ORDER BY s):
g	s	cnt
1	30	2
```

---

## Repro 2 — NextGen Cross-KS MDL Livelock, Rolling-Upgrade Hang + User KS `FATAL` Cascade, and GC `minStartTS` Pollution

Demonstrates that tenant `keyspace1`'s DXF `AutoAnalyze` sessions misregister into `SYSTEM`'s `Server.internalSessions` (where `mysql.stats_meta` shares the reserved table ID `281474976710638` across all keyspaces).

### Run

Start a local S3 server (e.g., SeaweedFS on `127.0.0.1:9105`) and a NextGen cluster:

```bash
GO_FAILPOINTS="github.com/pingcap/tidb/pkg/server/enableTestAPI=return(true)" \
  ~/.tiup/bin/tiup playground:v1.17.0 --mode tidb-x \
  --tag repro-nextgen-fatal \
  --db.binpath "$SCRATCH/tidb-server-nextgen-fp" \
  --db.system.binpath "$SCRATCH/tidb-server-nextgen-fp" \
  --db.system.config "$SCRATCH/tidb-system.toml" \
  --db.config "$SCRATCH/tidb-user.toml" \
  --pd.binpath /path/to/pd-nextgen/bin/pd-server \
  --kv.binpath /path/to/tikv-server \
  --tikv.worker.binpath /path/to/tikv-worker \
  --cse.bucket tidbx-repro-fatal-3 \
  --cse.access_key minioadmin --cse.secret_key minioadmin \
  --cse.s3_endpoint http://127.0.0.1:9105 \
  --port-offset 50000 --without-monitor

TIDB_BIN="$SCRATCH/tidb-server-nextgen-fp" SCRATCH="$SCRATCH" \
  python3 repro/crossks-mdl-and-pool-race/repro_nextgen_upgrade_fatal.py
```

Failpoints used:
- Part 2A (on `SYSTEM` TiDB #1 status port `60080`):
  `PUT .../pkg/statistics/handle/storage/pauseAfterLockStatsMetaForUpdate` = `1*sleep(2000)->1*sleep(4000)->1*sleep(6000)->sleep(4500)`
- Part 2B (on `SYSTEM` TiDB #1 status port `60080`):
  `PUT .../pkg/statistics/handle/storage/pauseAfterLockStatsMetaForUpdate` = `pause`
- Upgrading nodes (`SYSTEM` TiDB #2 and `keyspace1` TiDB #2):
  `GO_FAILPOINTS="github.com/pingcap/tidb/pkg/session/simulateNextReleaseStatsMetaUpgrade=return(true)"`

### Verified Live Outputs

#### Part 2A — Short-txn MDL Livelock (21 brand-new `keyspace1` `startTS` values)

```text
Part 2A summary: elapsed=69.99s, succeed_delta=16, block_log_lines=1405, distinct_startTS_count=21
Distinct blocking startTS values (first 10): ['471519965792436323', '471519965792436324', '471519965792436325', '471519965792436326', '471519965792436327', '471519965792436328', '471519967365300248', '471519967850266625', '471519969488666643', '471519970589671443']
   [2026/12/31 16:32:05.847 +08:00] [DEBUG] [session.go:4309] ["old running transaction block DDL"] [keyspaceName=SYSTEM] ["table ID"=281474976710638] [jobID=158] ["connection ID"=0] [internal=true] [requestSource=StatsForegroundPriority] [startTS=471519965792436323] ["elapsed time"=1.651631131s]
   ...
   [2026/12/31 16:33:15.807 +08:00] [DEBUG] [session.go:4309] ["old running transaction block DDL"] [keyspaceName=SYSTEM] ["table ID"=281474976710638] [jobID=158] ["connection ID"=0] [internal=true] [requestSource=StatsForegroundPriority] [startTS=471519983565799443] ["elapsed time"=3.811044962s]
```

#### Cross-KS GC `minStartTS` Evidence (PD etcd)

- During Part 2A: `SYSTEM = 471519954690637825` vs `keyspace1 = 471519959710695424` (`SYSTEM` pinned ~19s behind `keyspace1`).
- During Part 2B pause: `SYSTEM = 471519978205216769` vs `keyspace1 = 471519981337575425` (`SYSTEM` pinned ~12s behind `keyspace1`).
- After draining: `SYSTEM = 471520013594394625` vs `keyspace1 = 471520010828775425` (`SYSTEM` caught back up).

#### Part 2B — `SYSTEM` Rolling-Upgrade Indefinite Hang (Even Worse Than 75s `FATAL`) + `keyspace1` `FATAL` Cascade

Although `doReentrantDDL` (`pkg/session/upgrade_def.go:841`) wraps `ExecuteInternal(ctx, sql)` with `context.WithTimeout(..., 75s)`, `DoDDLJobWrapper` (`pkg/ddl/executor.go:8625-8660`) does **not** check `ctx.Done()` while polling `GetHistoryJobByID`. In live execution, upgrading `SYSTEM` TiDB #2 **hung past 75s** (`jobID=159`, `104s` elapsed with `2,090` `old running transaction block DDL` lines up to `elapsed time=1m57.16s` until externally terminated at `115s`), leaving `SYSTEM`'s `tidb_server_version = 325`.

While `SYSTEM` remained stuck at `325`, launching upgrading `keyspace1` TiDB #2 (`v326`) immediately exited with `rc=1`:

```text
[2026/12/31 16:36:08.342 +08:00] [FATAL] [session.go:4836] ["bootstrap version of user keyspace must be smaller or equal to that of SYSTEM keyspace. if you are upgrading user keyspace, please make sure to upgrade SYSTEM keyspace first"] [keyspaceName=keyspace1] [userCurr=325] [userTarget=326] [system=325]
```
