#!/usr/bin/env python3
"""Generate live-verified REST liveness target manifest from canonical datapan-registry.

Stale/migrated/deleted Registry URLs (NO_OPENAPI_SERVICE_ERROR, HTTP 404/410) are
NEVER admitted into public Health monitoring so healthy government APIs are never
falsely displayed as broken due to an outdated Registry URL.
"""

from __future__ import annotations

import argparse
import hashlib
import ipaddress
import json
import ssl
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

DEFAULT_REGISTRY = Path("/home/statpan/workspace/opensource/datapan-registry/data/data-go-kr.registry.json")
DEFAULT_OUTPUT = Path("config/liveness-targets.v1.json")
ALLOWED_PORTS = {None, 80, 443, 8080, 8443}
FORBIDDEN_QUERY_KEYS = {"servicekey", "apikey", "api_key", "key", "token", "authorization"}


def sanitize_public_url(raw_url: str) -> tuple[str, str] | None:
    url = raw_url.strip()
    if not url:
        return None
    parsed = urlparse(url)
    if parsed.scheme not in ("http", "https"):
        return None
    if parsed.username or parsed.password:
        return None
    host = (parsed.hostname or "").strip().lower()
    if not host or "." not in host or host in ("localhost", "localhost.localdomain"):
        return None
    try:
        ip = ipaddress.ip_address(host)
        if ip.is_private or ip.is_loopback or ip.is_link_local or ip.is_multicast or ip.is_reserved:
            return None
    except ValueError:
        pass
    try:
        port = parsed.port
    except ValueError:
        return None
    if port not in ALLOWED_PORTS:
        return None

    clean_query = [
        (k, v)
        for k, v in parse_qsl(parsed.query, keep_blank_values=True)
        if k.strip().lower() not in FORBIDDEN_QUERY_KEYS
    ]
    cleaned = urlunparse(
        (
            parsed.scheme,
            parsed.netloc,
            parsed.path or "/",
            "",
            urlencode(clean_query),
            "",
        )
    )
    if len(cleaned) > 512:
        return None
    return cleaned, host


def pick_best_rest_operation(dataset: dict) -> dict | None:
    ops = dataset.get("operations") or []
    best = None
    for op in ops:
        raw = (op.get("source") or {}).get("raw") or {}
        if str(raw.get("api_type") or "").upper() != "REST":
            continue
        if raw.get("is_deleted") in ("Y", True) or raw.get("is_list_deleted") in ("Y", True):
            continue
        op_url = (raw.get("operation_url") or "").strip()
        ep_url = (raw.get("end_point_url") or "").strip()
        candidate = ""
        if op_url.startswith(("http://", "https://")):
            candidate = op_url
        elif ep_url.startswith(("http://", "https://")):
            if op_url and not op_url.startswith(" "):
                candidate = ep_url.rstrip("/") + "/" + op_url.lstrip("/")
            else:
                candidate = ep_url
        sanitized = sanitize_public_url(candidate)
        if not sanitized:
            continue
        url, host = sanitized
        req_cnt = int(raw.get("request_cnt") or 0)
        score = (
            1 if host == "apis.data.go.kr" else 0,
            1 if url.startswith("https://") else 0,
            1 if len(urlparse(url).path.strip("/").split("/")) >= 2 else 0,
            req_cnt,
        )
        entry = {
            "score": score,
            "request_count": req_cnt,
            "operation_name": str(op.get("name") or raw.get("operation_nm") or "").strip()[:160],
            "endpoint_url": url,
            "host": host,
            "category": str(raw.get("new_category_nm") or raw.get("category_nm") or dataset.get("source_category") or "").strip()[:80],
        }
        if best is None or entry["score"] > best["score"]:
            best = entry
    return best


def verify_endpoint_not_stale(item: dict) -> tuple[dict, bool, str]:
    """Return (item, admitted, reason). Rejects stale/missing Registry URLs."""
    url = item["endpoint_url"]
    req = urllib.request.Request(
        url,
        headers={
            "User-Agent": "DatapanHealth/1.0 (+https://status.statpan.com/datapan/)",
            "Accept": "application/xml, application/json, text/xml, */*;q=0.5",
        },
    )
    ctx = ssl.create_default_context()
    try:
        with urllib.request.urlopen(req, timeout=5, context=ctx) as resp:
            status = resp.status
            body = resp.read(2048).decode("utf-8", "replace")
    except urllib.error.HTTPError as e:
        status = e.code
        try:
            body = e.read(2048).decode("utf-8", "replace")
        except Exception:
            body = ""
    except Exception as e:
        # Network timeout / transient outage is NOT a stale spec, but at pre-admission
        # we only admit targets that responded with a valid live route.
        return item, False, f"net_error:{type(e).__name__}"

    upper = body.upper()
    if "NO_OPENAPI_SERVICE_ERROR" in upper or "SERVICE_IS_NOT_FOUND" in upper:
        return item, False, "stale_no_openapi_service"
    if status in (404, 410):
        return item, False, f"stale_http_{status}"
    if status in (200, 201, 202, 204):
        lower = body.lower()
        if "404 not found" in lower or "page not found" in lower or "존재하지 않는" in body:
            return item, False, "stale_html_404"
        return item, True, f"http_{status}"
    if status in (401, 403, 405):
        return item, True, f"http_{status}_gate"
    if any(
        tok in upper
        for tok in (
            "SERVICE_KEY_IS_NULL",
            "SERVICE_KEY_IS_NOT_REGISTERED",
            "INVALID_REQUEST_PARAMETER",
            "INVALID REQUEST PARAMETER",
            "NO_MANDATORY_REQUEST_PARAMETERS",
        )
    ):
        return item, True, f"http_{status}_gate"
    if status >= 500:
        # Real server 5xx on a valid route (admit so outages are tracked)
        return item, True, f"http_{status}_server_error"
    return item, False, f"rejected_http_{status}"


def main() -> int:
    parser = argparse.ArgumentParser(description="Generate liveness targets manifest from canonical registry.")
    parser.add_argument("--registry", type=Path, default=DEFAULT_REGISTRY)
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument(
        "--limit",
        type=int,
        default=0,
        help="Optional target cap (0 = include all valid REST datasets from canonical registry)",
    )
    parser.add_argument("--verify-live", action="store_true", help="Pre-verify live endpoints and exclude stale/migrated Registry URLs")
    parser.add_argument("--drift-out", type=Path, default=None, help="Optional JSON report of excluded stale Registry URLs")
    parser.add_argument(
        "--registry-snapshot-date",
        default="",
        help="ISO-8601 UTC timestamp of canonical registry snapshot (defaults to registry file mtime UTC)",
    )
    args = parser.parse_args()

    raw_bytes = args.registry.read_bytes()
    registry_sha256 = hashlib.sha256(raw_bytes).hexdigest()
    datasets = json.loads(raw_bytes.decode("utf-8"))

    candidates = []
    for ds in datasets:
        if not isinstance(ds, dict):
            continue
        dataset_id = str(ds.get("id") or "").strip()
        if not dataset_id:
            continue
        best = pick_best_rest_operation(ds)
        if not best:
            continue
        title = str(ds.get("title") or "").strip()[:180]
        org = str(ds.get("organization") or "").strip()[:120]
        candidates.append(
            {
                "dataset_id": dataset_id,
                "title": title,
                "organization": org,
                "category": best["category"],
                "operation_name": best["operation_name"],
                "request_count": best["request_count"],
                "endpoint_url": best["endpoint_url"],
                "host": best["host"],
            }
        )

    total_rest = len(candidates)
    candidates.sort(key=lambda x: (-x["request_count"], x["dataset_id"]))
    cap = args.limit if args.limit and args.limit > 0 else total_rest

    excluded_drift = []
    if args.verify_live:
        admitted = []
        cursor = 0
        batch_size = 64
        with ThreadPoolExecutor(max_workers=8) as pool:
            while len(admitted) < cap and cursor < len(candidates):
                batch = candidates[cursor : cursor + batch_size]
                cursor += len(batch)
                for item, ok, reason in pool.map(verify_endpoint_not_stale, batch):
                    if ok:
                        admitted.append(item)
                        if len(admitted) >= cap:
                            break
                    else:
                        excluded_drift.append(
                            {
                                "dataset_id": item["dataset_id"],
                                "title": item["title"],
                                "organization": item["organization"],
                                "endpoint_url": item["endpoint_url"],
                                "reason": reason,
                            }
                        )
        selected = admitted[:cap]
    else:
        selected = candidates[:cap]

    selected.sort(key=lambda x: (-x["request_count"], x["dataset_id"]))

    now_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    snapshot_date = args.registry_snapshot_date.strip()
    if not snapshot_date:
        snapshot_date = datetime.fromtimestamp(args.registry.stat().st_mtime, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    doc = {
        "schema_version": "datapan.health-liveness-targets.v1",
        "generated_at": now_utc,
        "registry_snapshot_date": snapshot_date,
        "source_registry_sha256": registry_sha256,
        "total_rest_datasets_in_registry": total_rest,
        "targets": selected,
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(doc, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

    if args.drift_out is not None:
        args.drift_out.parent.mkdir(parents=True, exist_ok=True)
        args.drift_out.write_text(
            json.dumps(
                {
                    "generated_at": doc["generated_at"],
                    "excluded_count": len(excluded_drift),
                    "items": excluded_drift,
                },
                ensure_ascii=False,
                indent=2,
            )
            + "\n",
            encoding="utf-8",
        )

    print(
        f"wrote {args.output} (targets={len(selected)}, excluded_stale={len(excluded_drift)}, "
        f"total_rest_datasets={total_rest}, bytes={args.output.stat().st_size})"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
