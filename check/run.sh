#!/bin/bash
# Runs the Doris upgrade check on Flink 1.13 and 1.15, at parallelism 1 and 2.
# A 3.1.0 savepoint that holds pre-committed Doris transactions is restored with the PR build.
set -u
B=$GITHUB_WORKSPACE
W=$B/seatunnel
R=$B/work
M=$W/seatunnel-e2e/seatunnel-connector-v2-e2e/connector-kafka-e2e
CP="$R/out:$(cat "$M/target/it-cp.txt")"
fail=0
{
  echo "## #13775 Doris upgrade check (with the #13994 and #13962 fixes applied)"
  echo "PR commit \`$(git -C "$W" rev-parse HEAD)\`, 3.1.0 release savepoint restored with the PR build"
  echo
} >> "$GITHUB_STEP_SUMMARY"
for v in 13 15; do
  for p in 1 2; do
    # The Flink containers write files as their own user; the harness recreates this directory.
    sudo rm -rf /tmp/seatunnel_mnt
    L=$R/logs/doris-flink-1.$v-p$p.log
    echo "######## Flink 1.$v, parallelism $p"
    (cd "$M" && timeout -k 30 2400 java -Duser.dir="$M" -cp "$CP" DorisFlinkUpgradeCheck "$v" "$R/stage/old-$v" "$R/stage/new-$v" "$p" > "$L" 2>&1)
    rc=$?
    grep -E "^UPG" "$L" | grep -E "STEP|RESULT|ERROR|EXIT|NOCOMMIT|metrics of" | cut -c1-1500
    grep -h "NOCOMMIT" "$L" | head -5
    echo "exit=$rc"
    [ "$rc" = 0 ] || fail=1
    {
      echo "### Flink 1.$v, parallelism $p: $([ "$rc" = 0 ] && echo PASS || echo FAIL)"
      echo '```'
      grep -E "^UPG" "$L" | grep -E "STEP B (visible|savepoint)|RESULT (rows|held|PASS|FAIL|restore)" | cut -c1-600
      echo '```'
    } >> "$GITHUB_STEP_SUMMARY"
  done
done
exit $fail
