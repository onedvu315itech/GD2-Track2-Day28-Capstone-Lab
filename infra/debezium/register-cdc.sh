#!/bin/sh
set -eu

if [ -z "${CDC_PASSWORD:-}" ]; then
  echo "register-cdc: CDC_PASSWORD environment variable is required and must not be empty" >&2
  exit 1
fi

CONNECT_URL="${CONNECT_URL:-http://connect:8083}"
CONNECTOR_NAME="${CONNECTOR_NAME:-vin-day28-pg-cdc}"
CONFIG_FILE="${CONFIG_FILE:-/config/connector.json}"
MAX_WAIT_ATTEMPTS="${MAX_WAIT_ATTEMPTS:-60}"
MAX_STATUS_ATTEMPTS="${MAX_STATUS_ATTEMPTS:-60}"
SLEEP_SECONDS="${SLEEP_SECONDS:-2}"

if [ ! -f "$CONFIG_FILE" ]; then
  echo "register-cdc: config template not found at $CONFIG_FILE" >&2
  exit 1
fi

umask 077
TMP_CFG="$(mktemp /tmp/register-cdc-cfg.XXXXXX)"
TMP_RESP="$(mktemp /tmp/register-cdc-resp.XXXXXX)"
trap 'rm -f "$TMP_CFG" "$TMP_RESP"' EXIT INT TERM

# 1. Wait for Kafka Connect REST API to return HTTP 200 on /connectors
attempt=1
ready=0
while [ "$attempt" -le "$MAX_WAIT_ATTEMPTS" ]; do
  http_code="$(curl -sS -o /dev/null -w "%{http_code}" "${CONNECT_URL%/}/connectors" 2>/dev/null || true)"
  if [ "$http_code" = "200" ]; then
    ready=1
    break
  fi
  attempt=$((attempt + 1))
  sleep "$SLEEP_SECONDS"
done

if [ "$ready" -ne 1 ]; then
  echo "register-cdc: Kafka Connect at $CONNECT_URL did not become ready after $MAX_WAIT_ATTEMPTS attempts" >&2
  exit 1
fi

# 2. Extract the inner "config" JSON object and safely substitute ${CDC_PASSWORD}
#    without echoing the secret or passing it through regex/command-line arguments.
awk '
BEGIN {
  raw_pw = ENVIRON["CDC_PASSWORD"]
  pw = ""
  for (i = 1; i <= length(raw_pw); i++) {
    ch = substr(raw_pw, i, 1)
    if (ch == "\\" || ch == "\"") {
      pw = pw "\\" ch
    } else {
      pw = pw ch
    }
  }
  in_cfg = 0
  depth = 0
  in_str = 0
  esc = 0
  done = 0
}
{
  if (done) {
    next
  }
  line = $0
  rendered = ""
  pos = index(line, "${CDC_PASSWORD}")
  while (pos > 0) {
    rendered = rendered substr(line, 1, pos - 1) pw
    line = substr(line, pos + 15)
    pos = index(line, "${CDC_PASSWORD}")
  }
  line = rendered line

  start = 1
  if (!in_cfg) {
    if (match(line, /"config"[[:space:]]*:[[:space:]]*\{/)) {
      start = RSTART + RLENGTH - 1
      in_cfg = 1
    } else {
      next
    }
  }

  out = ""
  for (i = start; i <= length(line); i++) {
    c = substr(line, i, 1)
    out = out c
    if (in_str) {
      if (esc) {
        esc = 0
      } else if (c == "\\") {
        esc = 1
      } else if (c == "\"") {
        in_str = 0
      }
    } else {
      if (c == "\"") {
        in_str = 1
      } else if (c == "{") {
        depth++
      } else if (c == "}") {
        depth--
        if (depth == 0) {
          done = 1
          break
        }
      }
    }
  }
  print out
}
END {
  if (!done) {
    exit 2
  }
}
' "$CONFIG_FILE" > "$TMP_CFG"

# 3. Idempotently PUT connector config (returns 200 on update or 201 on create)
put_code="$(curl -sS -o "$TMP_RESP" -w "%{http_code}" \
  -X PUT \
  -H "Content-Type: application/json" \
  --data-binary "@$TMP_CFG" \
  "${CONNECT_URL%/}/connectors/${CONNECTOR_NAME}/config")"

if [ "$put_code" != "200" ] && [ "$put_code" != "201" ]; then
  echo "register-cdc: PUT /connectors/${CONNECTOR_NAME}/config failed with HTTP ${put_code}" >&2
  exit 1
fi

# 4. Poll connector status until both connector and task 0 are RUNNING
status_attempt=1
last_status=""
while [ "$status_attempt" -le "$MAX_STATUS_ATTEMPTS" ]; do
  status_code="$(curl -sS -o "$TMP_RESP" -w "%{http_code}" "${CONNECT_URL%/}/connectors/${CONNECTOR_NAME}/status" 2>/dev/null || true)"
  if [ "$status_code" = "200" ]; then
    last_status="$(cat "$TMP_RESP")"
    compact="$(printf '%s' "$last_status" | tr -d ' \n\r\t')"
    conn_running=0
    task0_running=0
    case "$compact" in
      *'"connector":{"state":"RUNNING"'*) conn_running=1 ;;
    esac
    case "$compact" in
      *'"tasks":['*'"id":0,"state":"RUNNING"'*) task0_running=1 ;;
      *'"tasks":['*'"state":"RUNNING","id":0'*) task0_running=1 ;;
    esac
    if [ "$conn_running" -eq 1 ] && [ "$task0_running" -eq 1 ]; then
      echo "register-cdc: connector ${CONNECTOR_NAME} and task 0 are RUNNING"
      exit 0
    fi
  fi
  status_attempt=$((status_attempt + 1))
  sleep "$SLEEP_SECONDS"
done

echo "register-cdc: connector ${CONNECTOR_NAME} did not reach RUNNING after ${MAX_STATUS_ATTEMPTS} attempts; last status: ${last_status}" >&2
exit 1
