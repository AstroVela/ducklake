#!/usr/bin/env bash
set -euo pipefail

if [[ $# != 1 ]]; then
  echo "usage: $0 /absolute/path/to/duckdb-postgres" >&2
  exit 2
fi

scanner=$(cd -- "$1" && pwd)
ducklake=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
connector="$scanner/database-connector"
scanner_revision=41223e51559cd581f1c06e170b71c71df25bbaac
connector_revision=43e79061e5d00411612fee98482586a0e7a756cd

if [[ "$(git -C "$scanner" rev-parse HEAD)" != "$scanner_revision" ||
      "$(git -C "$connector" rev-parse HEAD)" != "$connector_revision" ]]; then
  echo "Expected duckdb-postgres $scanner_revision with database-connector $connector_revision" >&2
  exit 1
fi

scanner_patch="$ducklake/scripts/patches/vane_postgres_scanner.patch"
connector_patch="$ducklake/scripts/patches/vane_postgres_connector.patch"
git -C "$scanner" apply --check "$scanner_patch"
git -C "$connector" apply --check "$connector_patch"
git -C "$scanner" apply "$scanner_patch"
git -C "$connector" apply "$connector_patch"
install -m 644 "$ducklake/src/include/common/vane_postgres_interrupt.hpp" "$scanner/src/include/"
