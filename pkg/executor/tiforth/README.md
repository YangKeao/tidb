# Go TiDB with TiForth

The demo runs real SQL through the standard Go TiDB server and planner.
It delegates supported parts of a physical plan to the TiForth operators,
then compares results and verifies the delegated operators in
`EXPLAIN ANALYZE`.

## Run locally

Use Linux, a C compiler, Go 1.25.12, Rust 1.94 or newer, and Python with PyMySQL.
Check out [Go TiDB's `tiforth-go-demo` branch](https://github.com/YangKeao/tidb/tree/tiforth-go-demo)
and [TiForth's `go-tidb-demo` branch](https://github.com/YangKeao/tiforth/tree/go-tidb-demo)
as siblings. Run from the Go TiDB checkout.

    (cd ../tiforth && cargo build --release --locked -p tiforth-go-cabi)
    pkg/executor/tiforth/demo.sh ../tiforth --rows 1000

The second command builds and starts two loopback-only Unistore servers on
ports 14406 and 14407, seeds independent copies of the data, and stops both
servers. Use `--port` if either port is busy. The report includes a comparison
of four queries and the memory-quota test. Add `--rows 100000 --repetitions 100`
to measure wall-clock p50, p95, and p99 with alternating native and TiForth
runs. Pass `--baseline /path/to/tidb-server` to compare against a separate
native build. The default compares the same binary with the opt-in off.

The `tiforth` build tag links the Rust static library. A linked binary
uses TiForth when started with `TIDB_ENABLE_TIFORTH=1`. Both the Go
and Rust libraries are built locally.

## Execution boundary

- Go lowers the planner's chosen physical operators and bound expressions
  to a JSON descriptor. The Rust binder checks that it can execute the
  fragment before TiDB delegates it. Unsupported subtrees stay in TiDB.
- The Go executor drives the existing Go sources. It hands chunks to Rust
  through cgo, where signed integer buffers are copied into Arrow storage.
  TiForth uses its Broken Pipeline executor with one serial lane. Rust
  returns a page or asks Go for the next batch on a particular source.
- TiDB's statement memory tracker owns all native reservations. The Rust
  allocator borrows quota in 2 MiB blocks, returns unused whole blocks beyond
  its spare reservation during execution, and returns the rest at close.
  TiDB's quota action can panic inside the Go callback. The callback refunds
  that failed reservation and returns an error. Go drops the Rust fragment,
  checks its live bytes, and rethrows the original panic on the Go side.
- Go retains client-go, storage retries, the planner, and the result encoder.
  The format supports signed integers and Boolean results. The demo uses
  integer predicates, arithmetic provably within the signed range, integer
  order keys, COUNT, COUNT DISTINCT, and eligible inner/left hash joins.
  Diagnostic-dependent arithmetic, spilling, other types, windows, and
  distributed operators remain outside the demonstrated coverage.

Q1 verifies filter, computed projection and TopN. Q2 verifies grouped COUNT
and COUNT DISTINCT. Q3 verifies a two-input join with a residual predicate,
aggregation and ordering. Q4 verifies left-join NULL padding. Its physical
plan may contain a Go Limit on the left input. The tests include nullable
input and unmatched keys. Q6 lowers the query quota to 1 MiB and checks Go
TiDB error 8175 and successful reuse of the connection.

The native bridge tests also fail a quota request while an already allocated
column is live. This exercises cleanup on the error path and verifies that
both Rust live bytes and Go tracker charges return to zero.

## Measured results

The release run used 100,000 rows in `t1`, 20,000 in `t2`, and two local Unistore
servers. After three warmups per query and engine, 100 samples per query
and engine alternated which engine went first. Timings cover the client
round trip and fetching all rows. Every sampled result matched.

The run compared Go TiDB `b82bed1eca2` with the demo at Go TiDB
`47f263da2a2` and TiForth `144c7939`. Both Go builds used Go 1.25.12.
The TiForth static library used the Cargo release profile.

| Query | Native p50 / p95 / p99 (ms) | TiForth p50 / p95 / p99 (ms) | TiForth / native p50 |
| --- | ---: | ---: | ---: |
| Q1 | 10.61 / 12.15 / 13.19 | 15.55 / 17.40 / 18.31 | 1.46× |
| Q2 | 11.83 / 13.16 / 14.81 | 15.25 / 17.49 / 17.96 | 1.29× |
| Q3 | 15.38 / 16.64 / 17.24 | 65.10 / 67.38 / 68.90 | 4.23× |
| Q4 | 3.81 / 4.57 / 4.91 | 3.19 / 4.20 / 4.58 | 0.84× |

These stage times come from one `EXPLAIN ANALYZE` per query. The conversion
column includes input marshalling, copying into Arrow and copying output
into Go chunks. The Rust step column includes TiForth computation, BP
scheduling and the cgo call. Go source time includes any work delegated by
the child executor, such as Q4's filter.

| Query | Go source (ms) | Chunk and Arrow conversion (ms) | Rust step (ms) |
| --- | ---: | ---: | ---: |
| Q1 | 2.54 | 0.50 | 11.28 |
| Q2 | 2.70 | 0.44 | 11.31 |
| Q3 | 4.22 | 0.52 | 59.55 |
| Q4 | 1.59 | 0.10 | 0.59 |

Q4's p50 was 16% lower. The optimizer limited the left input to 50 rows
before the join, so the main fragment saw 20,050 rows including the right
input. Q1–Q3 regressed. Q3's execution time concentrated in the Rust step
for the join, residual predicate, aggregation and ordering. Per-operator
profiling is needed to attribute the slowdown within that step. Removing
Chunk conversion alone can recover about 0.52 ms on the observed Q3 trace.


### Executor concurrency control

With `--concurrency 1`, both sessions set `tidb_executor_concurrency=1`.
The dataset and binaries stayed the same. This run collected 30 samples
per query and engine. The setting controls the Go executor workers.
Storage and server background work retain their normal concurrency.

| Query | Native p50 (ms) | TiForth p50 (ms) | TiForth / native p50 |
| --- | ---: | ---: | ---: |
| Q1 | 10.41 | 15.26 | 1.47× |
| Q2 | 13.15 | 15.13 | 1.15× |
| Q3 | 17.35 | 65.94 | 3.80× |
| Q4 | 3.81 | 3.26 | 0.86× |

Q3 remained 3.80× slower with the same executor concurrency setting.
Its residual predicate selects the general TiForth hash join path.
The stage timer covers the complete fragment, so it does not isolate the
join from the other operators or separate cgo call time from Rust work.

## Adapter size

These counts include non-blank implementation lines and comments. Tests,
sample queries, build manifests and documentation are excluded.

| Layer | Go | Rust | C |
| --- | ---: | ---: | ---: |
| Physical-plan lowering and binding | 353 | 425 | |
| Executor hook and source integration | 243 | | |
| Broken Pipeline driver | | 258 | |
| C ABI lifecycle and cgo | 157 | 258 | 52 |
| Batch exchange | 138 | 153 | |
| Native memory and Go Tracker | 36 | 88 | |
| **Total** | **927** | **1,182** | **52** |

The largest responsibility is translating the physical plan. A common
fragment descriptor would keep TiDB's field and expression mapping while
allowing multiple hosts to share TiForth's binder and validation. A
ready-made BP driver for hosts that push input and pull output could also
replace the adapter's driver. A source that produces Arrow directly could
remove the Chunk-to-Arrow copy at that boundary. Reading from `NextRaw`
would shift decoding into the Arrow-producing source, with TiDB retaining
request construction, storage retries and response metadata handling.
