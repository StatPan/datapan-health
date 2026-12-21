#!/usr/bin/env bash
set -euo pipefail

BASE_URL=""
CONTRACT_PATH="$(cd "$(dirname "$0")/.." && pwd)/config/public-query-contract.v1.json"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --base-url)
      BASE_URL="${2:?--base-url requires a URL}"
      shift 2
      ;;
    --contract)
      CONTRACT_PATH="${2:?--contract requires a file path}"
      shift 2
      ;;
    -h|--help)
      echo "Usage: $0 --base-url <http://127.0.0.1:PORT|https://status.statpan.com> [--contract PATH]"
      exit 0
      ;;
    *)
      echo "Unknown option: $1" >&2
      exit 2
      ;;
  esac
done

if [[ -z "$BASE_URL" ]]; then
  echo "ERROR: --base-url is required" >&2
  exit 2
fi

BASE_URL="${BASE_URL%/}"

python3 - "$BASE_URL" "$CONTRACT_PATH" <<'PY'
from __future__ import annotations

import html
import json
import pathlib
import re
import sys
import urllib.error
import urllib.parse
import urllib.request

base_url = sys.argv[1]
contract_path = pathlib.Path(sys.argv[2])
contract = json.loads(contract_path.read_text(encoding="utf-8"))

allowed_labels = set(contract["allowed_verdict_labels"])
allowed_patterns = [re.compile(p) for p in contract["allowed_verdict_patterns"]]

failures: list[str] = []


def fetch(path_or_url: str) -> tuple[int, str]:
    target = path_or_url if path_or_url.startswith(("http://", "https://")) else f"{base_url}{path_or_url}"
    req = urllib.request.Request(target, headers={"User-Agent": "datapan-health-qa/1.0"})
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            return resp.status, resp.read().decode("utf-8", "replace")
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode("utf-8", "replace")
    except Exception as exc:  # noqa: BLE001
        return 0, str(exc)


def check_verdict(label: str) -> bool:
    if label in allowed_labels:
        return True
    return any(p.match(label) for p in allowed_patterns)


# 1. Dashboard root & BETA / navigation hygiene checks
status_root, html_root = fetch("/datapan/")
if status_root != 200:
    failures.append(f"GET /datapan/ expected HTTP 200, got {status_root}")
else:
    print(f"PASS GET /datapan/ -> HTTP {status_root} ({len(html_root)} bytes)")

if "BETA" not in html_root:
    failures.append("GET /datapan/ missing BETA badge")
else:
    print("PASS BETA badge visible on /datapan/")

for dead_ref in ("datapan.statpan.com/datasets", "/datapan/dependencies/", "/datapan/services/"):
    if dead_ref in html_root:
        failures.append(f"GET /datapan/ contains unfinished/broken reference: {dead_ref}")
if not any("unfinished/broken reference" in f for f in failures):
    print("PASS Zero unfinished/broken nav or detail links on /datapan/")

# 2. Extract and verify ALL /datapan/... href links rendered in HTML
hrefs = sorted({html.unescape(m) for m in re.findall(r'href="(/datapan[^"]*)"', html_root)})
for href in hrefs:
    code, _body = fetch(href)
    if code != 200:
        failures.append(f"Rendered link GET {href} returned HTTP {code}")
    else:
        print(f"PASS rendered link {href} -> HTTP 200")

# 3. Verify all contract qa_queries return HTTP 200
for query_path in contract["qa_queries"]:
    code, body = fetch(query_path)
    if code != 200:
        failures.append(f"Contract query GET {query_path} returned HTTP {code}")
    else:
        print(f"PASS contract query {query_path} -> HTTP 200")
        # Also verify verdict pills on every fetched HTML page
        for pill in re.findall(r'<span class="code-pill"[^>]*>([^<]+)</span>', body):
            text = html.unescape(pill).strip()
            if not check_verdict(text):
                failures.append(f"Disallowed verdict label {text!r} on {query_path}")

# 3b. Contract-driven boundary & rejection checks
query_params = contract["query_params"]
q_max = int(query_params["q"]["max_bytes"])
page_min = int(query_params["page"]["min"])
page_max = int(query_params["page"]["max"])

boundary_checks = [
    ("q == max_bytes", f"/datapan/?q={'a' * q_max}", 200),
    ("q == max_bytes + 1", f"/datapan/?q={'a' * (q_max + 1)}", 400),
    ("page < min", f"/datapan/?page={page_min - 1}", 400),
    ("page > max", f"/datapan/?page={page_max + 1}", 400),
    ("invalid status", "/datapan/?status=invalid_status", 400),
    ("invalid sort", "/datapan/?sort=invalid_sort", 400),
]
for label, path, expected_code in boundary_checks:
    code, _ = fetch(path)
    if code != expected_code:
        failures.append(f"Boundary check {label} ({path}) expected HTTP {expected_code}, got {code}")
    else:
        print(f"PASS boundary {label} -> HTTP {expected_code}")

# Verify data.go.kr row detail link format
row_links = re.findall(r'<a class="api-title" href="([^"]+)"', html_root)
if not row_links:
    failures.append("Expected at least one dataset row link on /datapan/")
else:
    bad_links = [u for u in row_links if not re.match(r"^https://www\.data\.go\.kr/data/[^/]+/openapi\.do$", u)]
    if bad_links:
        failures.append(f"Unexpected dataset detail URLs: {bad_links[:3]}")
    else:
        print(f"PASS all {len(row_links)} row detail links use https://www.data.go.kr/data/<id>/openapi.do")

# 4. Verify /datapan/v1/liveness paginated summary contract, compression, ETag, and detail endpoint
import gzip


def fetch_full(path_or_url: str, headers: dict[str, str] | None = None) -> tuple[int, dict[str, str], bytes]:
    target = path_or_url if path_or_url.startswith(("http://", "https://")) else f"{base_url}{path_or_url}"
    hdrs = {"User-Agent": "datapan-health-qa/1.0"}
    if headers:
        hdrs.update(headers)
    req = urllib.request.Request(target, headers=hdrs)
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            return resp.status, {k.lower(): v for k, v in resp.headers.items()}, resp.read()
    except urllib.error.HTTPError as exc:
        return exc.code, {k.lower(): v for k, v in exc.headers.items()}, exc.read()
    except Exception as exc:  # noqa: BLE001
        return 0, {}, str(exc).encode("utf-8", "replace")


code_json, hdrs_json, raw_json = fetch_full("/datapan/v1/liveness")
if code_json != 200:
    failures.append(f"GET /datapan/v1/liveness returned HTTP {code_json}")
else:
    payload = json.loads(raw_json.decode("utf-8"))
    summary = payload.get("summary") or {}
    pagination = payload.get("pagination") or {}
    monitored = int(summary.get("total_monitored") or 0)
    total_rest = int(summary.get("total_rest_in_catalog") or 0)
    pag_total = int(pagination.get("total") or 0)
    pag_limit = int(pagination.get("limit") or 0)
    entries = payload.get("entries") or []
    if monitored <= 0 or monitored != total_rest or pag_total != monitored:
        failures.append(
            f"Liveness completeness mismatch: monitored={monitored}, total_rest={total_rest}, pagination.total={pag_total}"
        )
    elif len(entries) > pag_limit or any("history" in e for e in entries):
        failures.append(
            f"Liveness list contract violation: len(entries)={len(entries)}, limit={pag_limit}, has_history={any('history' in e for e in entries)}"
        )
    else:
        vary = hdrs_json.get("vary", "")
        if "accept-encoding" not in vary.lower():
            failures.append(f"GET /datapan/v1/liveness missing Accept-Encoding in Vary: {vary!r}")
        print(
            f"PASS /datapan/v1/liveness -> HTTP 200 ({len(raw_json)}B, monitored={monitored}, "
            f"returned={len(entries)}/{pag_limit}, no_history=true, operational={summary.get('operational')}, "
            f"degraded={summary.get('degraded')}, spec_broken={summary.get('spec_broken')}, "
            f"pending={summary.get('pending')})"
        )

    # Verify gzip negotiation and ETag / If-None-Match 304
    code_gz, hdrs_gz, raw_gz = fetch_full("/datapan/v1/liveness", {"Accept-Encoding": "gzip"})
    if code_gz != 200 or hdrs_gz.get("content-encoding") != "gzip":
        failures.append(f"gzip negotiation failed: status={code_gz} content-encoding={hdrs_gz.get('content-encoding')!r}")
    else:
        decompressed = gzip.decompress(raw_gz)
        if decompressed != raw_json:
            failures.append("gzip decompressed payload does not match identity response")
        else:
            etag_gz = hdrs_gz.get("etag", "")
            code_304, _, _ = fetch_full("/datapan/v1/liveness", {"Accept-Encoding": "gzip", "If-None-Match": etag_gz})
            if code_304 != 304:
                failures.append(f"If-None-Match expected HTTP 304, got {code_304}")
            else:
                print(f"PASS gzip ({len(raw_gz)}B vs {len(raw_json)}B raw) + ETag 304")

    # Verify br negotiation header (decompress if brotli module available)
    code_br, hdrs_br, raw_br = fetch_full("/datapan/v1/liveness", {"Accept-Encoding": "br"})
    if code_br != 200 or hdrs_br.get("content-encoding") != "br":
        failures.append(f"br negotiation failed: status={code_br} content-encoding={hdrs_br.get('content-encoding')!r}")
    else:
        print(f"PASS br ({len(raw_br)}B vs {len(raw_json)}B raw)")

    # Verify detail endpoint with compact.v1 history
    if entries:
        first_id = urllib.parse.quote(str(entries[0]["dataset_id"]), safe="")
        code_det, _, raw_det = fetch_full(f"/datapan/v1/liveness/{first_id}")
        if code_det != 200:
            failures.append(f"GET /datapan/v1/liveness/{first_id} returned HTTP {code_det}")
        else:
            det = json.loads(raw_det.decode("utf-8"))
            if (
                det.get("schema_version") != "datapan.health-liveness-detail.v1"
                or det.get("history_encoding") != "compact.v1"
                or det.get("history_fields") != ["t", "s", "c", "ms", "r"]
            ):
                failures.append(f"Unexpected detail contract payload: {det.get('schema_version')} / {det.get('history_encoding')}")
            else:
                print(f"PASS /datapan/v1/liveness/{first_id} -> HTTP 200 ({len(raw_det)}B, history_pts={len(det.get('history') or [])})")

    # Liveness API boundary checks
    for label, path, expected_code in [
        ("liveness limit=0", "/datapan/v1/liveness?limit=0", 400),
        ("liveness limit=501", "/datapan/v1/liveness?limit=501", 400),
        ("liveness offset=-1", "/datapan/v1/liveness?offset=-1", 400),
        ("liveness status=invalid", "/datapan/v1/liveness?status=invalid", 400),
        ("liveness unknown dataset", "/datapan/v1/liveness/nonexistent-dataset-qa", 404),
    ]:
        c, _, _ = fetch_full(path)
        if c != expected_code:
            failures.append(f"Boundary check {label} ({path}) expected HTTP {expected_code}, got {c}")
        else:
            print(f"PASS boundary {label} -> HTTP {expected_code}")

if failures:
    print("\nFAILURES:", file=sys.stderr)
    for item in failures:
        print(f" - {item}", file=sys.stderr)
    sys.exit(1)

print("\nALL WHITELIST E2E QA CHECKS PASSED")
PY
