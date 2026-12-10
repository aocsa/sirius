#!/usr/bin/env bash
# typed-translate.sh <query folder>: the translator of a CN in typed mode (--typed-translate).
# Writes <query folder>/stages, the stage files of the query whose fragments the CNs recorded
# under <query folder>/cn<i>/ (src/typed_mode.rs).
#
# EXPORT_PLANS is export_plans.py of the plan capture tools: it turns the CNs' fragment dumps
# into the manifest.json and cn<i>/fragment-NNNN.json that stages_from_fragments.py reads, and
# needs the thrift compiler of this folder's pixi environment `cn`.
set -euo pipefail
dir=$1
REPO=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)
PYTHON=${PYTHON:-python3}
REPO=$REPO "$PYTHON" -I -B "${EXPORT_PLANS:?set EXPORT_PLANS to export_plans.py}" "$dir" "$dir" >"$dir/export.log"
"$PYTHON" -I -B "$REPO/test/cpp/starrocks/stages_from_fragments.py" "$dir" "$dir/stages.partial" >"$dir/stages.log"
mv "$dir/stages.partial" "$dir/stages"
