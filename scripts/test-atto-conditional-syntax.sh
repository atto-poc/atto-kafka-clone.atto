#!/usr/bin/env bash
set -euo pipefail
# Source-shape gate only. Bare 'if' remains valid when used as a
# value-producing expression elsewhere in AttoLang.
for path in guest/kafka_partition_stdio.atto guest/partition_actor_smoke.atto; do
  test -s "$path"
  # These two guests use imperative control flow exclusively.
  if grep -En '^[[:space:]]*if[[:space:]]' "$path"; then
    echo "Bare imperative if in $path; use do if ... then ... fi" >&2
    exit 1
  fi
  if grep -En '^[[:space:]]*(do if|elseif)[[:space:]].*;[[:space:]]*do([[:space:]]*)$' "$path"; then
    echo "Legacy if/elseif syntax in $path" >&2
    exit 1
  fi
  grep -Eq '^[[:space:]]*do if[[:space:]].*[[:space:]]then$' "$path" || {
    echo "No canonical imperative do if found in $path" >&2
    exit 1
  }
done
echo "KAFKA_ATTO_CONDITIONAL_SOURCE_SHAPE=PASS GUEST_COMPILATION=NOT_EXECUTED"
