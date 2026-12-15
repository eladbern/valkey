#!/usr/bin/env bash
# Usage: run.sh <model-name> [extra TLC args]
# Runs TLC on models/<model-name>.cfg. Set TLA2TOOLS to the tla2tools.jar path.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
jar="${TLA2TOOLS:-$HOME/tools/tla/tla2tools.jar}"
model="$1"; shift
work="$(mktemp -d)"
cp "$here/ValkeyCluster.tla" "$here/models/MC.tla" "$here/models/$model.cfg" "$work/"
cd "$work"
exec java -XX:+UseParallelGC -Xmx${TLC_HEAP:-8g} -cp "$jar" tlc2.TLC \
    -workers "${TLC_WORKERS:-auto}" -cleanup -config "$model.cfg" "$@" MC.tla
