#!/usr/bin/env bash
# Creates the project's Redpanda topics. Safe to run more than once.
set -euo pipefail

RPK="docker exec redpanda rpk"
PARTITIONS=3
RETENTION_MS=$((7 * 24 * 60 * 60 * 1000))   # 7 days in milliseconds
RETENTION_BYTES=$((1024 * 1024 * 1024))      # 1 GiB per partition

# Fail loudly on typos instead of silently creating new topics
$RPK cluster config set auto_create_topics_enabled false

for topic in vehicles.raw predictions.raw vehicles.replay predictions.replay; do
  if $RPK topic describe "$topic" > /dev/null 2>&1; then
    echo "Topic $topic already exists, skipping"
  else
    $RPK topic create "$topic" \
      --partitions "$PARTITIONS" \
      --replicas 1 \
      --topic-config retention.ms="$RETENTION_MS" \
      --topic-config retention.bytes="$RETENTION_BYTES" \
      --topic-config cleanup.policy=delete
  fi
done

$RPK topic list