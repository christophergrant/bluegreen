#!/usr/bin/env bash
# Cross-version checkpoint compatibility tests.
#
# Builds V1 state with each PySpark version, then attempts V2 restarts
# with every other version.
#
# Usage:
#   cd bluegreen/bluegreen
#   bash tests/integration/run_cross_version.sh
#
# Produces JSON files like:
#   cross_version_3.5.5_to_4.1.1.json

set -euo pipefail

VERSIONS=("3.5.8" "4.0.2" "4.1.1")
CHECKPOINT_BASE="${TMPDIR:-/tmp}/bluegreen_cross_version"
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"

echo "╔══════════════════════════════════════════════════════════════════╗"
echo "║  Cross-Version Checkpoint Compatibility                         ║"
echo "║  Versions: ${VERSIONS[*]}                               ║"
echo "║  3.5.8: latest 3.5 (client/server streaming fixes)             ║"
echo "║  4.0.2: RocksDB state store iterator fix + more                ║"
echo "║  4.1.1: RTM maintenance fixes on top of 4.1.0                  ║"
echo "╚══════════════════════════════════════════════════════════════════╝"
echo

# Phase 1: Build V1 state with each version
echo "Phase 1: Building V1 state"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
for V in "${VERSIONS[@]}"; do
    OUTDIR="${CHECKPOINT_BASE}/${V}"
    if [ -f "${OUTDIR}/manifest.json" ]; then
        echo "  [CACHED] PySpark ${V} state already exists at ${OUTDIR}"
        continue
    fi
    echo "  Building state with PySpark ${V}..."
    uv run --group integration --with "pyspark==${V}" \
        python tests/integration/build_v1_state.py \
        --output-dir "${OUTDIR}" \
        || echo "  [WARNING] PySpark ${V} build had failures"
done
echo

# Phase 2: Cross-version restarts
echo "Phase 2: Cross-version restarts"
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
for V1 in "${VERSIONS[@]}"; do
    for V2 in "${VERSIONS[@]}"; do
        if [ "$V1" = "$V2" ]; then
            continue  # same-version is covered by run_multiversion.sh
        fi
        CPDIR="${CHECKPOINT_BASE}/${V1}"
        if [ ! -f "${CPDIR}/manifest.json" ]; then
            echo "  [SKIP] No V1 state for PySpark ${V1}"
            continue
        fi
        echo "  Testing ${V1} -> ${V2}..."
        uv run --group integration --with "pyspark==${V2}" \
            pytest tests/integration/test_cross_version_compat.py \
            --checkpoint-dir "${CPDIR}" \
            -v --tb=short -s --override-ini="addopts=" \
            || echo "  [WARNING] ${V1} -> ${V2} tests had failures"
        echo
    done
done

# Summary
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
echo "  Results:"
for JSON in "${SCRIPT_DIR}"/cross_version_*.json; do
    if [ -f "$JSON" ]; then
        ENTRIES=$(python3 -c "import json; print(len(json.load(open('$JSON'))))" 2>/dev/null || echo "?")
        echo "    $(basename "$JSON")  (${ENTRIES} entries)"
    fi
done
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
