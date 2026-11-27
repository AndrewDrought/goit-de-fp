#!/usr/bin/env bash
set -euo pipefail
cd /opt/project
jar_list=$(python -c 'from pathlib import Path; print(",".join(str(p) for p in sorted(Path("jars").glob("*.jar"))))')
exec spark-submit --master 'local[2]' --driver-memory 1g \
  --conf spark.ui.showConsoleProgress=false --jars "$jar_list" "$@"
