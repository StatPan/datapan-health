#!/bin/sh
set -eu
root=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)
filter="$root/scripts/check-go-build-info.jq"
valid='{"GoVersion":"go1.26.12","Deps":[{"Path":"golang.org/x/net","Version":"v0.64.0"},{"Path":"golang.org/x/text","Version":"v0.41.0"}]}'
check() {
  expected=$1 cli=$2 input=$3
  if printf '%s\n' "$input" | jq -e --argjson cli "$cli" -f "$filter" >/dev/null 2>&1; then actual=pass; else actual=fail; fi
  if [ "$actual" != "$expected" ]; then echo "expected $expected, got $actual: $input" >&2; exit 1; fi
}
check pass true "$valid"
check pass false '{"GoVersion":"go1.26.12","Deps":[]}'
check fail true '{"GoVersion":"go1.26.9","Deps":[{"Path":"golang.org/x/net","Version":"v0.64.0"},{"Path":"golang.org/x/text","Version":"v0.41.0"}]}'
for version in v0.62.0 v0.63.0; do
  below_floor=$(printf '%s' "$valid" | jq --arg version "$version" '.Deps[0].Version=$version')
  check fail true "$below_floor"
  check fail false "$below_floor"
done
check fail true "$(printf '%s' "$valid" | jq '.Deps[1].Version="v0.40.0"')"
check fail true "$(printf '%s' "$valid" | jq 'del(.Deps[0])')"
check fail true "$(printf '%s' "$valid" | jq 'del(.Deps[1])')"
check fail true "$(printf '%s' "$valid" | jq '.Deps[0].Replace={"Path":"example.com/net","Version":"v0.99.0"}')"
check fail false "$(printf '%s' "$valid" | jq '.Deps[1].Replace={"Path":"example.com/text"}')"
check fail false "$(printf '%s' "$valid" | jq '.Deps += [.Deps[0]]')"
check fail false "$(printf '%s' "$valid" | jq '.Deps[0].Version="v0.64.0-rc.1"')"
echo 'Go build metadata gate fixtures passed'
