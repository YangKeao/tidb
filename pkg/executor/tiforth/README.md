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
