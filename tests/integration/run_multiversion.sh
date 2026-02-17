#!/usr/bin/env bash
# Run state-compat matrix tests across multiple PySpark versions.
#
# Each version produces its own JSON file:
#   state_compat_matrix_<version>.json
#
# Usage:
#   cd bluegreen/bluegreen
#   bash tests/integration/run_multiversion.sh
#
# For cross-version checkpoint compatibility, see run_cross_version.sh.

set -euo pipefail

VERSIONS=("3.5.8" "4.0.2" "4.1.1")
TEST_FILE="tests/integration/test_state_compat_matrix.py"
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"

echo "╔══════════════════════════════════════════════════════════════════╗"
echo "║  Multi-version State Compatibility Matrix                       ║"
echo "║  Versions: ${VERSIONS[*]}                               ║"
echo "║  3.5.8: latest 3.5 (client/server streaming fixes)             ║"
echo "║  4.0.2: RocksDB state store iterator fix + more                ║"
echo "║  4.1.1: RTM maintenance fixes on top of 4.1.0                  ║"
echo "╚══════════════════════════════════════════════════════════════════╝"
echo

for V in "${VERSIONS[@]}"; do
    echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
    echo "  PySpark ${V}"
    echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
    uv run --group integration --with "pyspark==${V}" \
        pytest "${TEST_FILE}" \
        -v --tb=short -s --override-ini="addopts=" \
        || echo "  [WARNING] PySpark ${V} tests had failures (see above)"
    echo
done

echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "  Results written to:"
for V in "${VERSIONS[@]}"; do
    JSON="${SCRIPT_DIR}/state_compat_matrix_${V}.json"
    if [ -f "$JSON" ]; then
        ENTRIES=$(python3 -c "import json; print(len(json.load(open('$JSON'))))" 2>/dev/null || echo "?")
        echo "    ${JSON}  (${ENTRIES} entries)"
    else
        echo "    ${JSON}  (NOT FOUND)"
    fi
done
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
