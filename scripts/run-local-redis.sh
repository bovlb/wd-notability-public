#!/bin/sh
set -eu

image=${WD_NOTABILITY_REDIS_IMAGE:-redis:7.4-alpine}
container_name=${WD_NOTABILITY_REDIS_CONTAINER:-wd-notability-redis}
port=${REDIS_PORT:-6379}

exec docker run --rm \
  --name "$container_name" \
  --publish "127.0.0.1:${port}:6379" \
  "$image" \
  redis-server --save '' --appendonly no
