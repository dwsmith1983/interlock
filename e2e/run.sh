#!/usr/bin/env bash
# Runs the e2e tests once the stack is deployed (the harness command in
# docker-compose.yml). With E2E_SHARD unset it runs the whole suite. With
# E2E_SHARD=k/n it runs shard k of n: every nth top-level test of ./e2e/ in
# list order, starting at the kth, and shard 1 also runs ./e2e/mock/.
set -euo pipefail

shard=${E2E_SHARD:-}
if [ -z "$shard" ]; then
  exec go test -tags e2e -count=1 -timeout 30m -v ./e2e/ ./e2e/mock/
fi

if ! [[ $shard =~ ^([0-9]+)/([0-9]+)$ ]]; then
  echo "run.sh: E2E_SHARD must be k/n, got '$shard'" >&2
  exit 2
fi
k=$((10#${BASH_REMATCH[1]})) n=$((10#${BASH_REMATCH[2]}))
if ((k < 1 || k > n)); then
  echo "run.sh: E2E_SHARD needs 1 <= k <= n, got '$shard'" >&2
  exit 2
fi

# -list runs TestMain, which waits for the deployed stack.
if ! all=$(go test -tags e2e -count=1 -list '^Test' ./e2e/); then
  echo "$all" >&2
  exit 1
fi
names=()
i=0
while read -r name; do
  if ((i % n == k - 1)); then names+=("$name"); fi
  i=$((i + 1))
done < <(grep '^Test' <<<"$all" || true)
if ((${#names[@]} == 0)); then
  echo "run.sh: shard $shard has no tests" >&2
  exit 1
fi

echo "e2e shard $shard runs ${#names[@]} tests: ${names[*]}"
rc=0
go test -tags e2e -count=1 -timeout 15m -v -run "^($(IFS='|'; echo "${names[*]}"))$" ./e2e/ || rc=$?
if ((k == 1)); then
  go test -tags e2e -count=1 -timeout 15m -v ./e2e/mock/ || rc=$?
fi
exit "$rc"
