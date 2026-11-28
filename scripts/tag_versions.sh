#!/usr/bin/env bash
# Version tags on YOUR real repo. Run from the root of your pathrank checkout (not the zip).
#   bash scripts/tag_versions.sh baseline   BEFORE applying pathrank-v2.patch: tags the original code
#   bash scripts/tag_versions.sh candidate  after `git apply pathrank-v2.patch && git commit`
#   bash scripts/tag_versions.sh validated  only after scripts/mac_validation.sh passes
# No intermediate v1.1/v1.2/v1.3 tags: v2 was written as one change, and inventing a commit
# history that never happened is exactly what docs/engineering_evolution.md says not to do.
set -euo pipefail
case "${1:-}" in
  baseline)  git diff --quiet || { echo "working tree not clean"; exit 1; }
             git tag -a v1.0-baseline -m "Original PathRank (before the v2 reliability work)"; ;;
  candidate) git tag -a v2.0-candidate -m "v2 code: correctness, failure handling, telemetry, analytics (not yet validated on the laptop)"; ;;
  validated) [ -f docs/before_after_benchmarks.md ] && grep -q "n=" docs/before_after_benchmarks.md || { echo "no measured results in docs yet"; exit 1; }
             git tag -a v2.0-validated -m "v2 validated: see docs/before_after_benchmarks.md and docs/failure_injection_results.md"; ;;
  *) echo "usage: $0 baseline|candidate|validated"; exit 2;;
esac
git tag -n1 | grep -E "v1.0|v2.0"
