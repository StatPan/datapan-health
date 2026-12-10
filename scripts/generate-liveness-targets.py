#!/usr/bin/env python3
"""Generate bounded REST liveness target manifest from canonical datapan-registry."""

from __future__ import annotations

import argparse
import hashlib
import ipaddress
import json
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

DEFAULT_REGISTRY = Path("/home/statpan/workspace/opensource/datapan-registry/data/data-go-kr.registry.json")
DEFAULT_OUTPUT = Path("config/liveness-targets.v1.json")
ALLOWED_PORTS = {None, 80, 443, 8080, 8443}
FORBIDDEN_QUERY_KEYS = {"servicekey", "apikey", "api_key", "key", "token", "authorization"}
PINNED_CANARY_DATASET_IDS = {
    "15000480",
    "15000897",
    "15001697",
    "15001839",
    "15000863",
    "15025329",
    "15158782",
    "15052669",
    "15158559",
    "15029006",
}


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

    # Strip any accidental credential query params and fragments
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
        # Prefer https apis.data.go.kr concrete operation paths over bare roots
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


def main() -> int:
    parser = argparse.ArgumentParser(description="Generate liveness targets manifest from canonical registry.")
    parser.add_argument("--registry", type=Path, default=DEFAULT_REGISTRY)
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument("--limit", type=int, default=500)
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
                "pinned_canary": dataset_id in PINNED_CANARY_DATASET_IDS,
            }
        )

    total_rest = len(candidates)
    # Sort: pinned canaries + highest request_count first
    pinned = [c for c in candidates if c["pinned_canary"]]
    others = [c for c in candidates if not c["pinned_canary"]]
    others.sort(key=lambda x: (-x["request_count"], x["dataset_id"]))
    selected = pinned + others[: max(0, args.limit - len(pinned))]
    selected.sort(key=lambda x: (-x["request_count"], x["dataset_id"]))

    # Strip helper flag before serializing
    for item in selected:
        item.pop("pinned_canary", None)

    doc = {
        "schema_version": "datapan.health-liveness-targets.v1",
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "source_registry_sha256": registry_sha256,
        "total_rest_datasets_in_registry": total_rest,
        "targets": selected,
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(doc, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(f"wrote {args.output} (targets={len(selected)}, total_rest_datasets={total_rest}, bytes={args.output.stat().st_size})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
