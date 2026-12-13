# Registry rotation: offline approval inventory

[Approval CSV](../cmd/health-registry-rotation/approval-map.csv) is an **inquiry**, not an allowlist.
It contains 7,425 distinct data.go.kr `list_id` values (keep as strings), with
305 provider `org_cd` groups. The proposed maximum is **one actual request per
service per quota day**, including zero retries, and at most 452 requests in
aggregate. The confirmed allocation is **zero for every service**. The command
has no live mode, network adapter, key input, or scheduler. Nothing here
changes the separate static eight-shard release producer or authorizes any
of its services for rotation.

`key_group` groups the entire proposed allocation. `agency_group` conservatively
groups services by agency; neither field asserts that upstream quotas are
independent or that a given service accepts the gateway key. Infra must supply
actual shared pools, reset boundaries, remaining caps and approved services.
The 452 cap belongs to this producer, not to each provider. An approved subset
is sufficient. For an unknown reset window, additionally require at least 24
hours between service calls and no retries; neither replaces service approval
or remaining-quota evidence. Stop the entire run on HTTP 429 or gateway code
22 or 23 even when the scope of the limit is unknown.
A service also needs a Registry-approved safe operation, contract and parameter
binding. Never send the gateway key to an arbitrary endpoint from the manifest.

## Reproduce the inventory

Use the raw `reports/data-go-kr/operation-manifest.json` at StatPan/datapan-registry
`a22ff041959deeee4a72353d0118e3394a7552f7`, upstream refresh [artifact
16647506188](https://github.com/StatPan/datapan-registry/actions/runs/49046097475/artifacts/16647506188)
(as ZIP), and `evidence.json` from shadow [artifact
16650111069](https://github.com/StatPan/datapan-registry/actions/runs/49046462731/artifacts/16650111069).
The generator checks all three content hashes before parsing. From the repo root:

```sh
.venv/bin/python -I scripts/rotation-approval-map.py "$MANIFEST" "$LIST_ZIP" "$SHADOW" > "$NEW_CSV"
cmp "$NEW_CSV" cmd/health-registry-rotation/approval-map.csv
go run ./cmd/health-registry-rotation -cursor 0
```

The reviewed list at 2026-12-13T00:32:24Z contains 12,170 IDs. Intersect it
with non-excluded operations having an endpoint, remove `needs_review` IDs,
and deduplicate by dataset ID. Check each against `source.raw.list_id` and
use its `org_cd` and `org_nm`. All 12,169 remaining operations are
`approval_required`; 7,425 is a **planning** population, not a verified count.
A source change requires fresh review and new digest pins. The population
digest covers lexically sorted UTF-8 IDs each terminated by LF. The preview
includes the immutable source fingerprints, zero allocation and a hypothetical
slice. The plan digest for downstream binding is SHA-256 of its exact stdout
bytes, including the trailing LF. No preview is importable evidence.

## Capacity and failure semantics

`-cursor` is an absolute offset, not a date. At 452 hypothetical uninterrupted
attempts/day the first pass takes 17 days; the last day's slice wraps only
after the final ID. Reaching 12,170 successes in 30 days needs at least 406
per day on average and also requires specs for the other 4,745 IDs. A blocked
service, missing permission or failed attempt reduces real coverage.

The internal engine operates only on preauthorized items. Before any future
live adapter, a single writer must intersect grants with reviewed contracts,
reserve remaining global, shared and service budgets atomically, and persist
charges, stop markers and cursor against the pinned population across runs.
No same-day retry or concurrent writer is allowed. A changed population needs
explicit cursor reconciliation. The callback must enforce one bounded request
(no redirects or retries). The engine serializes calls, waits at least one
second after completion, and gives the callback a ten-second deadline.
Rate or credential stops charge the blocking attempt but retain its cursor
until a later quota day; credential stops identify the affected service.
An empty authorization set makes no calls.

Redacted outcomes bind dataset, operation, identity key and contract digest.
Only explicit semantic verification with a 2xx response can be `verified`.
Timeout or transport failure alone is not proof of an upstream outage; a
mismatch requires explicit response evidence. Neither a skipped item nor
an unobserved item is a verification failure. Do not replace catalogue
reconciliation reasons using dataset ID alone. Registry must admit a separate
Health-origin envelope and verify provenance before any result contributes to
V1; these offline examples are not Registry workflow receipts.
