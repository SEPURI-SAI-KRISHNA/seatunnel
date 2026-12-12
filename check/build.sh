#!/bin/bash
# Builds what the Doris upgrade check needs, on the GitHub runner.
#  1. Builds the PR commit (checked out in ./seatunnel): starters, transforms, connector-kafka,
#     connector-doris and the Kafka e2e module, and writes its test classpath.
#  2. Downloads the SeaTunnel 3.1.0 release jars and checks their sha1.
#  3. Makes a copy of the 3.1.0 Doris jar whose committer does not commit.
#  4. Puts together the homes: old-XX = 3.1.0 jars, new-XX = the PR build.
set -euo pipefail
B=$GITHUB_WORKSPACE
W=$B/seatunnel
C=$B/check
R=$B/work
mkdir -p "$R/dl" "$R/stage" "$R/logs" "$R/out" "$R/out-nocommit"

cd "$W"
echo "PR commit: $(git rev-parse HEAD)"
for i in 1 2 3; do
  if ./mvnw -B -T 1C package -DskipTests -Dskip.spotless=true -Dmaven.javadoc.skip=true \
      -Dlicense.skipAddThirdParty=true -Dskip.ui=true \
      -pl seatunnel-core/seatunnel-starter,seatunnel-core/seatunnel-flink-starter/seatunnel-flink-13-starter,seatunnel-core/seatunnel-flink-starter/seatunnel-flink-15-starter,seatunnel-transforms-v2,seatunnel-connectors-v2/connector-kafka,seatunnel-connectors-v2/connector-doris,seatunnel-e2e/seatunnel-connector-v2-e2e/connector-kafka-e2e \
      -am dependency:build-classpath -De2e.dependency.skip=false -Dmdep.outputFile=target/it-cp.txt > "$R/logs/build-$i.log" 2>&1; then
    echo "build ok (attempt $i)"; break
  fi
  tail -30 "$R/logs/build-$i.log"
  [ "$i" = 3 ] && { echo "build failed 3 times"; exit 1; }
  sleep 60
done

M=https://repo1.maven.org/maven2/org/apache/seatunnel
for a in seatunnel-flink-13-starter seatunnel-flink-15-starter connector-kafka connector-doris seatunnel-transforms-v2; do
  f=$R/dl/$a-3.1.0.jar
  curl -sSfL --retry 5 --retry-delay 10 -o "$f" "$M/$a/3.1.0/$a-3.1.0.jar"
  want=$(curl -sSfL --retry 5 --retry-delay 10 "$M/$a/3.1.0/$a-3.1.0.jar.sha1" | cut -c1-40)
  have=$(sha1sum "$f" | cut -c1-40)
  [ "$want" = "$have" ] && echo "sha1 ok $a-3.1.0.jar" || { echo "sha1 MISMATCH $a"; exit 1; }
done
T=https://raw.githubusercontent.com/apache/seatunnel/3.1.0
curl -sSfL --retry 5 -o "$R/dl/plugin-mapping-3.1.0.properties" "$T/plugin-mapping.properties"
for v in 13 15; do
  curl -sSfL --retry 5 -o "$R/dl/start-seatunnel-flink-$v-connector-v2-3.1.0.sh" \
    "$T/seatunnel-core/seatunnel-flink-starter/seatunnel-flink-$v-starter/src/main/bin/start-seatunnel-flink-$v-connector-v2.sh"
done

# 3.1.0 Doris jar whose committer leaves the pre-committed transactions open (writer and state classes untouched)
N=$R/dl/connector-doris-3.1.0-nocommit.jar
javac --release 8 -nowarn -proc:none -cp "$R/dl/connector-doris-3.1.0.jar:$R/dl/seatunnel-flink-13-starter-3.1.0.jar" \
  -d "$R/out-nocommit" "$C/DorisCommitter.java"
cp "$R/dl/connector-doris-3.1.0.jar" "$N"
jar uf "$N" -C "$R/out-nocommit" org
K=org/apache/seatunnel/connectors/doris/sink/committer/DorisCommitter.class
unzip -p "$N" "$K" | cmp - "$R/out-nocommit/$K" && echo "nocommit jar ok"

for v in 13 15; do
  for side in old new; do
    mkdir -p "$R/stage/$side-$v/bin" "$R/stage/$side-$v/starter" "$R/stage/$side-$v/connectors" "$R/stage/$side-$v/lib"
  done
  O=$R/stage/old-$v
  cp "$R/dl/start-seatunnel-flink-$v-connector-v2-3.1.0.sh" "$O/bin/start-seatunnel-flink-$v-connector-v2.sh"
  cp "$R/dl/seatunnel-flink-$v-starter-3.1.0.jar" "$O/starter/seatunnel-flink-$v-starter.jar"
  cp "$R/dl/connector-kafka-3.1.0.jar" "$O/connectors/connector-kafka-3.1.0.jar"
  cp "$N" "$O/connectors/connector-doris-3.1.0.jar"
  cp "$R/dl/plugin-mapping-3.1.0.properties" "$O/connectors/plugin-mapping.properties"
  cp "$R/dl/seatunnel-transforms-v2-3.1.0.jar" "$O/lib/seatunnel-transforms-v2.jar"
  P=$R/stage/new-$v
  cp "$W/seatunnel-core/seatunnel-flink-starter/seatunnel-flink-$v-starter/src/main/bin/start-seatunnel-flink-$v-connector-v2.sh" "$P/bin/"
  cp "$W/seatunnel-core/seatunnel-flink-starter/seatunnel-flink-$v-starter/target/seatunnel-flink-$v-starter.jar" "$P/starter/"
  cp "$W/seatunnel-connectors-v2/connector-kafka/target/connector-kafka-3.1.1-SNAPSHOT-2.12.15.jar" "$P/connectors/"
  cp "$W/seatunnel-connectors-v2/connector-doris/target/connector-doris-3.1.1-SNAPSHOT-2.12.15.jar" "$P/connectors/"
  cp "$W/plugin-mapping.properties" "$P/connectors/"
  cp "$W/seatunnel-transforms-v2/target/seatunnel-transforms-v2.jar" "$P/lib/"
done
find "$R/stage" -type f -exec ls -l {} \; | awk '{print $5, $NF}'

E=$W/seatunnel-e2e/seatunnel-connector-v2-e2e/connector-kafka-e2e/target/it-cp.txt
javac --release 11 -nowarn -cp "$(cat "$E")" -d "$R/out" "$C/DorisFlinkUpgradeCheck.java"
echo "harness compiled"
