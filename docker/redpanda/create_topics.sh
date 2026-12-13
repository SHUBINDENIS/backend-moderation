#!/bin/sh
set -eu

ensure_topic() {
    topic=$1
    partitions=$2
    topics=$(docker compose exec -T redpanda rpk topic list)
    existing_partitions=$(printf '%s\n' "$topics" | awk -v topic="$topic" '$1 == topic {print $2}')
    if [ -z "$existing_partitions" ]; then
        docker compose exec -T redpanda rpk topic create "$topic" -p "$partitions"
    elif [ "$existing_partitions" != "$partitions" ]; then
        printf '%s: expected %s partitions, found %s\n' \
            "$topic" "$partitions" "$existing_partitions" >&2
        return 1
    fi
}

ensure_topic moderation.requests 3
ensure_topic moderation.requests.dlq 1
