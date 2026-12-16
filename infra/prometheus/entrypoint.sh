#!/bin/sh
set -eu

umask 077
printf '%s' "${QDRANT_API_KEY:-}" > /tmp/qdrant_api_key
chmod 600 /tmp/qdrant_api_key

exec /bin/prometheus "$@"
