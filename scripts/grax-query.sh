#!/usr/bin/env bash
#
# grax-query.sh — send a query to a running grax HTTP server and print the response.
#
# Start the server first (in another terminal):
#     cargo run -p grax-server --example serve
#
# Then run queries:
#     scripts/grax-query.sh 'MATCH (p:Person) RETURN p.name AS name, p.age AS age'
#     scripts/grax-query.sh -m write 'CREATE (:Person {name: "Ada", age: 36})'
#     scripts/grax-query.sh -f ndjson 'MATCH (p:Person) RETURN p.name AS name'
#     scripts/grax-query.sh -p '{"n": "Ada"}' 'MATCH (p:Person) WHERE p.name = $n RETURN p.age AS age'
#     scripts/grax-query.sh --health
#
# Options go before the statement, which is the last argument:
#     -m MODE     execution mode: read | write | auto   (default: auto)
#     -f FRAMING  response framing: json | ndjson        (default: json)
#     -p PARAMS   query parameters as a JSON object       (default: {})
#     -u URL      server base URL                         (default: $GRAX_URL or http://127.0.0.1:8080)
#     --health    call GET /health instead of POST /query
#     -h          show this help
#
# Requires: curl and python3 (python3 builds the request JSON so statements with
# quotes/braces are escaped correctly — no fragile shell quoting).

set -euo pipefail

URL="${GRAX_URL:-http://127.0.0.1:8080}"
MODE="auto"
FRAMING="json"
PARAMS="{}"
HEALTH=0

usage() { sed -n '3,27p' "$0" | sed 's/^# \{0,1\}//'; }

# Run curl, print the response body, and turn a silent connection failure into a
# clear hint. -s: no progress meter; -S: still show errors; -N: unbuffered (NDJSON).
run_curl() {
  local rc=0
  curl -sSN "$@" || rc=$?
  echo
  if [ "$rc" -eq 7 ]; then
    echo "error: could not connect to ${URL} — is the server running?" >&2
    echo "  start it with:  cargo run -p grax-server --example serve" >&2
    exit 7
  elif [ "$rc" -ne 0 ]; then
    echo "error: curl failed (exit ${rc})" >&2
    exit "$rc"
  fi
}

# Support the long option --health before getopts (which only handles short flags).
args=()
for a in "$@"; do
  case "$a" in
    --health) HEALTH=1 ;;
    --help) usage; exit 0 ;;
    *) args+=("$a") ;;
  esac
done
set -- ${args[@]+"${args[@]}"}

while getopts "m:f:p:u:h" opt; do
  case "$opt" in
    m) MODE="$OPTARG" ;;
    f) FRAMING="$OPTARG" ;;
    p) PARAMS="$OPTARG" ;;
    u) URL="$OPTARG" ;;
    h) usage; exit 0 ;;
    *) echo "run with -h for usage" >&2; exit 2 ;;
  esac
done
shift $((OPTIND - 1))

# getopts stops at the first word that is not an option. Whatever follows the statement would be
# dropped, and a dropped `-m read` or `-u URL` changes what the statement does, so refuse it.
refuse_extra() {
  echo "error: unexpected argument '$1': options go before the statement (run with -h for usage)" >&2
  exit 2
}

if [ "$HEALTH" -eq 1 ]; then
  [ "$#" -eq 0 ] || refuse_extra "$1"
  run_curl "$URL/health"
  exit 0
fi

[ "$#" -le 1 ] || refuse_extra "$2"
STMT="${1:-}"
if [ -z "$STMT" ]; then
  echo "error: no statement given (run with -h for usage)" >&2
  exit 2
fi

# Build the WireRequest JSON. Statement/params come in via the environment so the
# shell never has to re-quote them into JSON.
BODY="$(
  GRAX_STMT="$STMT" GRAX_PARAMS="$PARAMS" GRAX_MODE="$MODE" GRAX_FRAMING="$FRAMING" \
  python3 - <<'PY'
import base64, json, os, secrets, sys
try:
    params = json.loads(os.environ["GRAX_PARAMS"])
except json.JSONDecodeError as exc:
    sys.exit(f"error: -p params is not valid JSON: {exc}")
print(json.dumps({
    "query_handle": base64.urlsafe_b64encode(secrets.token_bytes(16)).rstrip(b"=").decode("ascii"),
    "statement": os.environ["GRAX_STMT"],
    "params": params,
    "mode": os.environ["GRAX_MODE"],
    "framing": os.environ["GRAX_FRAMING"],
    "format_version": 3,
}))
PY
)"

run_curl -X POST "$URL/query" \
  -H 'content-type: application/json' \
  -d "$BODY"
