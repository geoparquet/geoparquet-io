#!/usr/bin/env bash
# Time matrix commands on two revisions on this machine, interleaved (base, head, base, head).
# Usage: bash scripts/run_matrix.sh BASE HEAD OUTPUT_DIR SIZE PAIRS COMMAND...
set -euo pipefail
base=$1 head=$2 size=$4 pairs=$5
mkdir "$3"
out=$(cd "$3" && pwd)
shift 5
mkdir "$out/inputs"

for side in base head; do
  revision=$(git rev-parse --verify --end-of-options "${!side}^{commit}")
  git worktree add --detach "$out/$side-tree" "$revision"
  # Both revisions run this checkout's harness, so an old release can be measured too.
  mkdir -p "$out/$side-tree/scripts"
  cp -R scripts/__init__.py scripts/profile_command.py scripts/profile_matrix "$out/$side-tree/scripts/"
  # One generated input for both, or a pyarrow bump would change what is being read.
  mkdir "$out/$side"
  ln -s ../inputs "$out/$side/inputs"
  (cd "$out/$side-tree" && UV_PROJECT_ENVIRONMENT=.venv uv sync --frozen)
done

measure() { # side command size runs output
  (cd "$out/$1-tree" && .venv/bin/python -m scripts.profile_command \
    --command "$2" --size "$3" --runs "$4" --output "$out/$1/$5.json")
}

for command in "$@"; do
  # Extensions are downloaded here, outside the kept runs.
  for side in base head; do measure "$side" "$command" small 1 "warm/$command"; done
  for ((pair = 1; pair <= pairs; pair++)); do
    for side in base head; do
      # A repeated call keeps the finished runs, so each one adds a single measurement.
      measure "$side" "$command" "$size" "$pair" "$command"
    done
  done
done
