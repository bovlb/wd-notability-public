#!/bin/sh
set -eu

if ! command -v openssl >/dev/null 2>&1; then
  echo "openssl is required to generate a Redis key prefix" >&2
  exit 1
fi

# Hex avoids separators and shell-special characters while retaining the
# 256 bits of randomness recommended by the Toolforge Redis documentation.
printf 'wd-notability:%s:' "$(openssl rand -hex 32)"
printf '\n'
