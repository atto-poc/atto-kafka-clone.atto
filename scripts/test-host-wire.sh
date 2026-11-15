#!/usr/bin/env bash
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd -P)"
command -v javac >/dev/null || { echo 'JDK 21+ required' >&2; exit 69; }
command -v java >/dev/null || { echo 'JDK 21+ required' >&2; exit 69; }
dir="$(mktemp -d)"
trap 'rm -rf "$dir"' EXIT
javac --release 21 -d "$dir" \
  "$root/bridge/KafkaWire.java" \
  "$root/bridge/KafkaRecords.java" \
  "$root/bridge/KafkaRequests.java" \
  "$root/bridge/KafkaResponses.java" \
  "$root/bridge/KafkaProtocolProbe.java" \
  "$root/bridge/KafkaWireTest.java" \
  "$root/bridge/KafkaPartitionReference.java" \
  "$root/bridge/KafkaPartitionReferenceTest.java" \
  "$root/bridge/KafkaJavaReferenceServer.java" \
  "$root/bridge/KafkaJavaReferenceServerTest.java" \
  "$root/bridge/KafkaTcpProbeTest.java" \
  "$root/bridge/KafkaAttoTcpBridge.java" \
  "$root/bridge/KafkaSegmentJournal.java" \
  "$root/bridge/KafkaSegmentJournalTest.java"
java -ea -cp "$dir" KafkaWireTest
java -ea -cp "$dir" KafkaTcpProbeTest
java -ea -cp "$dir" KafkaPartitionReferenceTest
java -ea -cp "$dir" KafkaJavaReferenceServerTest
java -ea -cp "$dir" KafkaSegmentJournalTest
