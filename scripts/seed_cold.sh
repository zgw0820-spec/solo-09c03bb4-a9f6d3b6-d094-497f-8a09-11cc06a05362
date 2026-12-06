#!/usr/bin/env bash
# Seed ./data/cold with deterministic spectrum archives and ./data/work as an
# empty working volume. Re-running refreshes the cold files (work is emptied).
set -euo pipefail
cd "$(dirname "$0")/.."

COLD_DIR_HOST=${COLD_DIR_HOST:-./data/cold}
WORK_DIR_HOST=${WORK_DIR_HOST:-./data/work}
mkdir -p "$COLD_DIR_HOST" "$WORK_DIR_HOST"

make_archive() { # <archive_id> <size_mib>
  python3 - "$COLD_DIR_HOST/$1" "$1" "$2" <<'PY'
import hashlib, sys

path, name, mib = sys.argv[1], sys.argv[2], int(sys.argv[3])
# Deterministic content derived from the archive id (1 MiB unique blocks).
block = b"".join(hashlib.sha256(f"{name}:{i}".encode()).digest() for i in range(32768))
with open(path, "wb") as f:
    for _ in range(mib):
        f.write(block)
PY
  chmod 444 "$COLD_DIR_HOST/$1"
  echo "seeded $1 ($2 MiB)"
}

rm -f "$COLD_DIR_HOST"/* "$WORK_DIR_HOST"/* 2>/dev/null || true

make_archive SPEC-0001 4
make_archive SPEC-0002 4
make_archive SPEC-0003 4
make_archive SPEC-0004 4
make_archive SPEC-FLAKY 1
make_archive SPEC-HUGE 24   # larger than the 16 MiB work quota

# The container runs as uid 1000; make sure it can write the work volume
# regardless of the host user's uid.
chmod 777 "$WORK_DIR_HOST"
echo "cold volume: $COLD_DIR_HOST (read-only files)"
echo "work volume: $WORK_DIR_HOST (empty, writable)"
