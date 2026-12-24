#!/usr/bin/env bash
set -euo pipefail

BASE_URL="${BASE_URL:-https://status.statpan.com}"
BASE_URL="${BASE_URL%/}"
MAX_LIVENESS_BYTES=524288
FAIL_COUNT=0
TOTAL_CHECKS=4

pass() {
  echo "[PASS] $1: $2"
}

fail() {
  echo "[FAIL] $1: $2"
  FAIL_COUNT=$((FAIL_COUNT + 1))
}

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT

# 1. Owned services: HTTP 200 and all 4 services operational (unknown == 0, outage == 0)
SVC_BODY="$TMP_DIR/services.json"
SVC_CODE="$(curl -sS -m 15 -o "$SVC_BODY" -w '%{http_code}' "$BASE_URL/datapan/v1/services" || echo "000")"
if [ "$SVC_CODE" != "200" ]; then
  fail "owned_services" "HTTP $SVC_CODE"
else
  SVC_CHECK="$(python3 - "$SVC_BODY" <<'PY'
import json, sys
doc = json.load(open(sys.argv[1]))
services = doc.get("services", [])
if len(services) != 4:
    print(f"expected 4 services, got {len(services)}")
    sys.exit(1)
bad = [f"{s.get('id') or s.get('service_id')}={s.get('state')}" for s in services if s.get("state") != "operational"]
if bad:
    print("non-operational services: " + ", ".join(bad))
    sys.exit(1)
print("4/4 operational")
PY
)" && pass "owned_services" "$SVC_CHECK" || fail "owned_services" "$SVC_CHECK"
fi

# 2. Liveness pagination: HTTP 200, size <= 512KB, pagination.returned <= 10
LIV_BODY="$TMP_DIR/liveness.json"
LIV_CODE="$(curl -sS -m 15 -o "$LIV_BODY" -w '%{http_code}' "$BASE_URL/datapan/v1/liveness?limit=10&offset=0" || echo "000")"
if [ "$LIV_CODE" != "200" ]; then
  fail "liveness_paginated" "HTTP $LIV_CODE ($(head -c 120 "$LIV_BODY" | tr '\n' ' '))"
else
  LIV_BYTES="$(wc -c < "$LIV_BODY" | tr -d ' ')"
  if [ "$LIV_BYTES" -gt "$MAX_LIVENESS_BYTES" ]; then
    fail "liveness_paginated" "payload ${LIV_BYTES}B > ${MAX_LIVENESS_BYTES}B"
  else
    LIV_CHECK="$(python3 - "$LIV_BODY" <<'PY'
import json, sys
doc = json.load(open(sys.argv[1]))
ret = (doc.get("pagination") or {}).get("returned")
if not isinstance(ret, int) or ret > 10:
    print(f"pagination.returned={ret} > 10")
    sys.exit(1)
print(f"returned={ret}")
PY
)" && pass "liveness_paginated" "$LIV_CHECK (${LIV_BYTES}B)" || fail "liveness_paginated" "$LIV_CHECK"
  fi
fi

# 3. Pipelines freshness: HTTP 200, receipt_state == fresh, gate_passed == true
PIP_BODY="$TMP_DIR/pipelines.json"
PIP_CODE="$(curl -sS -m 15 -o "$PIP_BODY" -w '%{http_code}' "$BASE_URL/datapan/v1/pipelines" || echo "000")"
if [ "$PIP_CODE" != "200" ]; then
  fail "pipelines_fresh" "HTTP $PIP_CODE"
else
  PIP_CHECK="$(python3 - "$PIP_BODY" <<'PY'
import json, sys
doc = json.load(open(sys.argv[1]))
rs = doc.get("receipt_state")
gp = doc.get("gate_passed")
if rs != "fresh" or gp is not True:
    print(f"receipt_state={rs} gate_passed={gp}")
    sys.exit(1)
print("receipt_state=fresh gate_passed=true")
PY
)" && pass "pipelines_fresh" "$PIP_CHECK" || fail "pipelines_fresh" "$PIP_CHECK"
fi

# 4. Coverage scheduled: HTTP 200, automation_status == scheduled, zero forbidden strings
COV_BODY="$TMP_DIR/coverage.json"
COV_CODE="$(curl -sS -m 15 -o "$COV_BODY" -w '%{http_code}' "$BASE_URL/datapan/v1/coverage" || echo "000")"
if [ "$COV_CODE" != "200" ]; then
  fail "coverage_scheduled" "HTTP $COV_CODE"
else
  COV_CHECK="$(python3 - "$COV_BODY" <<'PY'
import json, sys
raw = open(sys.argv[1], encoding="utf-8").read()
if "unverified" in raw.lower() or "\ubbf8\ud655\uc778" in raw:
    print("forbidden label detected in coverage response")
    sys.exit(1)
doc = json.loads(raw)
auto = doc.get("automation_status")
if auto != "scheduled":
    print(f"automation_status={auto}")
    sys.exit(1)
print("automation_status=scheduled")
PY
)" && pass "coverage_scheduled" "$COV_CHECK" || fail "coverage_scheduled" "$COV_CHECK"
fi

if [ "$FAIL_COUNT" -gt 0 ]; then
  echo "RESULT: FAIL ($FAIL_COUNT/$TOTAL_CHECKS failed)"
  exit 1
fi
echo "RESULT: PASS ($TOTAL_CHECKS/$TOTAL_CHECKS)"
exit 0
