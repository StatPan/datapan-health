# Local 24-hour canary receipt readback

From a reviewed Health checkout, run:

```sh
go run ./cmd/health-canary-window \
  -receipts /path/to/local-scheduler-receipts.jsonl \
  -as-of 2026-12-13T12:00:00Z
```

Use a stable, operator-verified **production scheduler** export of the detailed
redacted `RECEIPT_ARCHIVE` JSONL (the canary `health-runner` sink). Do not use
smoke/test archives, direct CLI samples, liveness/heartbeat state, the delivery
journal, or operation-plan receipts. The command requires an explicit local
file and UTC reference; it does not discover or download an archive, run probes,
read credentials, push status, or write files. `-canaries` defaults to
`config/canaries.json` and uses the reviewed runtime lock beside it. Use the
checkout/config for the revision you intend to measure; a number of receipts
from a different revision is not evidence for this one.

The JSON report is aggregate-only, for the ten configured canaries at the
reported Registry Dataset revision and catalog SHA-256. The interval is exactly
`[as-of − 24h, as-of)` in UTC, using the receipt's `observed_at`, not archive
append time or Gatus ingestion time. Receipt identity, provenance, policy,
execution ceilings and parameter names must match Health's reviewed binding.
The CLI release field must match the runtime lock, except for the explicitly
recognized receipt-less scheduler fallback. The report never prints raw
records, input paths, operation/dataset/probe IDs, or provider details.

| Report field | Interpretation |
| --- | --- |
| `cli_reported_attempts` | Distinct accepted CLI receipts with `attempted=true` and the one-request budget. This is a CLI claim, **not** a count of network requests. |
| `observed_attempts` | Subset with a recorded HTTP response status, irrespective of that status's numerical value. Counts CLI response evidence, not proof of origin-server receipt. |
| `successful_observations`, `failed_observations`, `unknown_observations` | Partition of `observed_attempts` by the CLI's `healthy`, `unhealthy`, or `indeterminate` assessment. HTTP 2xx alone does not imply success. |
| `unconfirmed_attempts` | CLI reported an attempt but recorded no HTTP response status. The pinned CLI also sets `attempted=true` for some errors before sending, so this includes failures that may or may not have reached the network. |
| `skipped_receipts` | Bound CLI evidence explicitly reporting a skipped, unattempted check; not a count of scheduler-skipped slots. |
| `missing_cli_receipts` | Bound scheduler fallback evidence. The fallback's `attempted=true` cannot confirm a CLI or provider attempt. Missing records without a fallback are not measurable. |
| `mismatched_receipts`, `other_execution_receipts` | Bound-window identities excluded due to catalog/revision/policy mismatch or nonmatching/inconsistent execution claims, respectively. |
| `before_window_rows`, `at_or_after_as_of_rows`, `malformed_rows` | Excluded rows. The second count includes the exclusive endpoint and future times relative to `as-of`. Invalid or non-receipt records cannot be reliably placed in the interval. |
| `duplicate_rows`, `conflicting_ids` | Repeated normalized receipts count once across an export, including restart/replay. If any decoded variant for the same probe ID conflicts, none of its variants count (even across time or revision); conflict IDs overlapping the window are counted only here. |

`coverage=partial` means there is at least one accepted piece of evidence in
the interval, including an explicit skip or scheduler fallback. `unknown` means
there is none. A zero count is zero qualifying evidence, not proof of zero
activity. This sink has no continuous scheduler/slot ledger or authenticated
producer identity: missing files/rotation, write failures, missed slots, lane
cutover, and scheduler downtime cannot be reconstructed. The v1 wire format
also cannot distinguish a one-shot or synthetic transport that emits a receipt
identical to the pinned CLI's production shape. Known incompatible records are
excluded, but a mixed or unverified export is not suitable for this readback.
The command never claims completeness, current availability, incident state,
Gatus delivery, data freshness, or Registry fleet coverage.
