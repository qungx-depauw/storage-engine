#!/usr/bin/env bash
# One-shot dev setup: configure, build, run tests. Mirrors what
# scripts/README-flagged commands you'd run by hand, kept here so
# onboarding (per the proposal's own "Inclusivity and Accessibility" ethics
# note: "comprehensive setup tutorials") is copy-pasteable.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BUILD_DIR="${ROOT_DIR}/build"

echo "==> Configuring (Release, tests + benchmark ON)"
cmake -S "${ROOT_DIR}" -B "${BUILD_DIR}" -G Ninja \
  -DCMAKE_BUILD_TYPE=Release \
  -DENGINE_BUILD_TESTS=ON \
  -DENGINE_BUILD_BENCH=ON

echo "==> Building"
cmake --build "${BUILD_DIR}" -j"$(nproc 2>/dev/null || sysctl -n hw.ncpu)"

echo "==> Running tests"
ctest --test-dir "${BUILD_DIR}" --output-on-failure

echo
echo "Build complete."
echo "  CLI:       ${BUILD_DIR}/engine_cli [data_dir]"
echo "  Benchmark: ${BUILD_DIR}/bench_skiplist"
echo
echo "Optional: start local MinIO for later checkpoints:"
echo "  docker compose -f ${ROOT_DIR}/docker/docker-compose.yml up -d"
