#!/usr/bin/env bash
set -euo pipefail

tiforth=$(cd "${1:?pass the TiForth checkout path}" && pwd)
shift
cd "$(dirname "$0")/../../.."

work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
export GOTOOLCHAIN="${GOTOOLCHAIN:-go1.25.12}"
export CGO_ENABLED=1
export CGO_CFLAGS="${CGO_CFLAGS:-} -I$tiforth/crates/tiforth-go-cabi/include"
export CGO_LDFLAGS="${CGO_LDFLAGS:-} -L$tiforth/target/release"
go build -tags tiforth -o "$work/tidb-server" ./cmd/tidb-server
python3 pkg/executor/tiforth/demo.py --server "$work/tidb-server" "$@"
