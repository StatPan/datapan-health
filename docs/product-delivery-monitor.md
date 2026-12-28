# Product delivery mismatch monitor

`cmd/health-product-delivery` is a separate, read-only monitor for **product
delivery results**. It does not observe upstream source collection, provider
availability, or Registry storage and does not duplicate Platform's existing
`datapan-health-canary` checks. It never calls provider APIs and never changes
product data.

## Checks

1. **Web public copy** (`datapan-web-freshness`, target `[web-catalog]`)
   - Reads the configured approved canonical `datapan.public-catalog-index.v1`
     snapshot and the configured public catalog artifact (the actual site
     public file, for example
     `https://datapan.statpan.com/data/public-catalog-top500.v1.json`).
   - Compares effective `source_rights_generated_at` (falling back to
     `generated_at`) and `generated_at` for snapshot lag/ahead, the complete
     summary count projection (`total_datasets`, live/deleted counts, zone
     counts, and policy/API-type/category maps), slice contract, and
     per-dataset rights/policy/zones for every dataset present in the public
     copy.
   - A failed lookup, timeout, non-200 response, or invalid public/approved
     contract is `observation_failed`, never a match.
2. **CLI deployed copy** (`datapan-cli-fallback`, target `[cli-release]`)
   - Reads the approved canonical release version from inline config or a
     bounded `datapan.health-product-delivery-cli-release.v1` URL.
   - Executes the configured deployed binary with `version --json` in a fresh
     temporary working directory, with a fixed minimal environment (no
     inherited credentials) and a bounded timeout.
   - Detects old semantic-version fallback separately from other version
     mismatches. Missing/unexecutable binaries, non-zero exits, timeouts, and
     invalid output are `observation_failed`.
3. **Registry publication ACK** (`datapan-registry-publication-ack`, target
   `[registry-ack]`)
   - Reads the latest approved publication projection
     `datapan.health-product-delivery-publication.v1` (`source_sha`,
     `published_at`).
   - Reads the existing Registry ACK receipt
     `datapan.catalogue-publication-ack.v1` through a template containing
     `{source_sha}`.
   - Missing ACK (confirmed HTTP 404) is pending within 6 hours, WARN after
     6 hours, and CRITICAL after 24 hours. Wrong `source_sha` or non-confirmed
     status is a mismatch. Lookup errors, timeouts, other HTTP failures, and
     invalid receipts are `observation_failed`.
   - One-shot scheduled passes and the built-in periodic loop share the same
     due-selection path driven by persisted `next_run_at` state; `-once -force`
     executes every check immediately when an explicit forced pass is needed.

## Scheduling

Each check has its own `interval_minutes` in configuration (`web`, `cli`, and
`registry_ack`, each 1 through 525,600 minutes), for example daily web,
weekly CLI, and 6-hour Registry ACK. The optional top-level `interval_minutes`
remains supported as a fallback for older configurations; a per-check value
takes precedence. The normalized effective interval is also written to the
status file for each check.

The durable state file records `checks.<name>.next_run_at` for `web`, `cli`,
and `registry_ack`. A fresh state runs every check on the first pass. Later
`-once` or periodic passes execute only checks whose `next_run_at` is due,
reporting skipped checks as `not_due` with reason `check_not_due`, and advance
each executed check's `next_run_at` from the pass time plus that check's
interval. Restarting the process preserves the schedule. The built-in loop
polls on a one-minute default heartbeat (or `-interval`) so the process
liveness file stays fresh even when no check is due.

## State and handoff contract

Each pass persists durable state atomically under a file lock. Alerts are
tracked per canonical source/target pair, so stopping or restarting the
process does not lose an open alert, duplicate a recent alert, or duplicate a
recovery.

Message format is one line, no newlines, bounded to 2,000 characters:

- `🔴 CRITICAL [source] [target] summary`
- `🟠 WARN [source] [target] summary`
- `✅ RESOLVED [source] [target] summary`

When the gateway receives `level="RESOLVED"`, the structured payload keeps the
standard `level`, `source`, `summary`, and `delivery_id` fields, where
`summary` starts with the fixed target key. Platform owns rendering of the
standard `✅ RESOLVED [source] summary` wire format; no recovery-marker field
is sent to the gateway. `handoff.recovery_marker` is a local `file`-handoff
override only (default `✅ RESOLVED`, printable, single-line, at most 64
characters), affecting the local one-line outbox message; `gateway` mode
rejects any non-default override so the setting cannot silently appear to
change gateway rendering.

The source and target keys are fixed:

| Check | Source | Target |
|---|---|---|
| Web public copy | `datapan-web-freshness` | `[web-catalog]` |
| CLI deployed copy | `datapan-cli-fallback` | `[cli-release]` |
| Registry publication ACK | `datapan-registry-publication-ack` | `[registry-ack]` |

The stable common incident key is the fixed leading bracketed target key in
`summary` for both occurrence and recovery: `[web-catalog]`,
`[cli-release]`, or `[registry-ack]`. Only alphanumeric characters and `-`,
`_`, `.`, `:` are allowed inside the brackets; no spaces are allowed. All
three sources emit the same target key identically so trailing detail text
changes do not change the responder's incident identity or block the 6-hour
dedup release or immediate same-cause re-alert after recovery.

Rules:

- Only `ok` results with an actual confirmed match (`MatchConfirmed`) can
  resolve an open alert. A pending Registry ACK inside the 6-hour window, an
  observation failure, a timeout, or an invalid response never emits
  `RESOLVED`.
- Recovery is sent only for an incident with a prior successful warning/alert
  send record. A pending warning is reconciled before applying a newer check
  result: while its retry keeps failing, no `RESOLVED` is emitted and no alert
  is opened; once a retry succeeds (including after a lost gateway response),
  a matching observation in the same pass emits `RESOLVED`. A failed recovery
  keeps the open alert and retries the same transition; if the incident
  recurs while that recovery retry is pending, the pending `RESOLVED` is
  delivered first and the current mismatch then opens a new alert. A due
  observation that completes while its pending retry still fails keeps the
  configured cadence (its next run is advanced and its result is persisted in
  an ordered deferred-observation queue; consecutive equivalent outcomes are
  coalesced so only transition-relevant changes grow the queue, which is
  bounded by the 1 MiB state-file limit rather than a silent entry cap); once
  the pending transition is accepted, deferred observations are replayed in
  observation order before any newer result, stopping if replay creates a new
  pending send failure and processing at most 4,096 deferred transitions per
  pass so a very large queue drains across heartbeat passes. A current
  observation arriving while older deferred entries remain is appended behind
  them rather than overtaking them. Immediately after each due observation
  completes, it is persisted together with its advanced next run, durable
  last-observed outcome, and queued transition work before the next check runs
  or any potentially interruptible handoff starts, so interruption or later
  cancellation cannot leave a completed observation without a schedule or
  rerun it early on restart. Graceful cancellation preserves already-completed
  staged observations and schedules (their queued transitions replay on a
  later pass) instead of rerunning those checks, while checks whose
  observations did not complete remain due and capacity failures leave that
  unsaved due check due for a later pass. Pending transitions are stored
  compactly (source/target come from the map key, default marker and canonical
  resolved detail are implicit) to reserve state budget for replay, and a
  replayed observation is removed from the queue as its pending transition is
  persisted. Send outages therefore never cause checks to run at heartbeat
  frequency or lose observed recurrence/recovery transitions.
- Observation failures remain their own state and hand off a WARN alert; an
  open mismatch alert stays open through observation failures.
- Duplicate alerts for the same source/target and severity are suppressed for
  6 hours. Crossing from WARN to CRITICAL sends one escalation immediately.
  After recovery, the alert is closed; a later mismatch opens a new alert
  immediately even inside 6 hours of the previous incident.
- A successful handoff is the acceptance boundary. Before sending, the
  transition and its deterministic UUID v5 `delivery_id` are persisted as a
  pending delivery, including its resolved recovery marker. Send failures
  preserve the exact pending delivery body and idempotency key, and every
  later pass retries the same `delivery_id` and body until accepted even if
  configuration changes in between. The gateway is expected to return 200 for
  a retry with the same `delivery_id` and identical body and 409 for the same
  `delivery_id` with a different body.
- The `gateway` handoff mode posts the structured notify-gateway contract:
  `tag=alerts`, `level` (`WARN`, `CRITICAL`, or `RESOLVED`), `source`,
  `summary="[target] detail"`, and `delivery_id` (UUID v5). URLs and bearer
  tokens are read only from named environment variables; they are never stored
  in the configuration, report, state, or outbox. The `file` mode writes the
  exact canonical line and `delivery_id` to a private JSONL outbox for isolated
  validation and local operation without external dispatch.

## Liveness and freshness status file

The monitor writes a separate non-SQLite canonical JSON status file for an
external liveness/freshness monitor. Its path is `-status` (or
`PRODUCT_DELIVERY_STATUS`, default `data/product-delivery-status.json`). The
file is written atomically by temp-file rename, must be a regular non-symlink
file with mode `0600`, and is bounded to 1 MiB. Its schema is
`datapan.health-product-delivery-status.v1`:

- `schema_version`
- `last_pass_at` (required RFC3339 UTC timestamp of the last scheduled pass)
- `last_success_at` (RFC3339 UTC timestamp or `null`)
- `last_error_at` (RFC3339 UTC timestamp or `null`)
- `last_error` (short fixed error classification, never URLs, tokens, or rows)
- `consecutive_errors` (integer >= 0)
- `process_heartbeat_at` (RFC3339 UTC timestamp updated on every loop pass)
- `checks` with fixed keys `web`, `cli`, `registry_ack`, each containing
  `last_pass_at`, `last_success_at`, `last_error_at`, `last_error`,
  `consecutive_errors`, and `interval_minutes`

A stopped process leaves `process_heartbeat_at` stale while the file remains
valid. While a pass is active, a background heartbeat refreshes
`process_heartbeat_at` independently of synchronous checks, pending retries,
and deferred replay (at most every 250 ms, using pass start plus elapsed
monotonic time, with immediate refreshes at handoff boundaries), so a slow
healthy observation or a large replay backlog does not make the live process
look stopped before the pass completes. Completed per-check observations and
known send-failure classifications are also published to the status file
before the next interruptible check or handoff, and progress errors are
counted once per pass so finalization does not double-count them; restart
retains this history even when retry immediately succeeds. A running process with a send failure updates `last_error` and
`check_observation_failed` globally and the fixed reason code under that
check. A not-due heartbeat tick advances `last_pass_at` and
`process_heartbeat_at` but preserves each check's last execution/success
times. Status updates are serialized with a private adjacent lock file and
merge by timestamp so a concurrent failed pass (for example
`state_unavailable`) cannot erase a newer recorded error, discard a completed
successful pass's `last_success_at`, or move timestamps backward. A newer
ordinary failure (including an unrelated state-read/save failure or
unavailable lock-storage failure after send recovery) replaces the previous
`last_error` classification, but real lock contention (flock busy, not a local
lock-storage error) and older-timestamp concurrent pass errors merge with an
existing class only when that prior error is still unresolved regardless of
completion order (for example `handoff_send_failed` and `state_unavailable`).
A prior classification already recovered by a later success is replaced by new
contention rather than relabeled as a current send failure. An active pass
detects contention recorded in the status file after its initial snapshot and
preserves both classes, without moving `last_error_at` backward or
double-counting the same pass in `consecutive_errors`, so a completed failure
remains visible while the pass is active, if it is interrupted, and after
subsequent retries. Each check's
durable schedule state also records its last observed outcome (state, reason,
timestamp) in the same atomic state write. At the start of each pass the
engine reconciles any previously persisted durable observations into the
separate status file before running due checks or staging new observations,
and records current observations again at the end, so an interrupted error or
success history is not lost when the next check is due and overwrites the
durable last-observed slot or when a second interruption occurs during
handoff. This reconciliation also restores global `check_observation_failed`
history at the latest durable failed observation timestamp when the process
died after state persistence or after publishing per-check status but before
publishing progress errors, counting one durable failed observation timestamp
once even if multiple checks failed in that pass and never moving
`last_error_at` backward. Overlapping unresolved contention in either timestamp
order remains merged with `check_observation_failed`, while a recovered prior
classification can be replaced. A durable failure that was already recorded and
then recovered by a later successful observation of the same check is not
reintroduced into global `last_error` during final reconciliation, so it cannot
contaminate a newer handoff failure. An interrupted or cancelled observation that did not
complete does not advance its schedule or record per-check status, so that
check remains due on the next pass.

## Configuration and operation

`LoadConfig` validates `datapan.health-product-delivery-config.v1` strictly
and rejects credential-bearing or non-HTTP(S) URLs. Relative binary/outbox
paths resolve against the configuration directory. No configuration or
deployment resources are added to this repository; runtime owners must supply
the approved canonical input URLs, deployed binary path, handoff environment
variables, per-check intervals, and periodic invocation/state/status paths.
The runtime image contains `/health-product-delivery`; use
`--entrypoint /health-product-delivery` when invoking it. Existing public
status, scheduler readiness, and Gatus canary contracts are unchanged.

```sh
# Built-in periodic loop (immediate scheduled pass, then poll/heartbeat ticks)
go run ./cmd/health-product-delivery \
  -config /secure/product-delivery.json \
  -state /secure/product-delivery-state.json \
  -status /secure/product-delivery-status.json

# For an external scheduler/timer, one scheduled pass with redacted JSON report
go run ./cmd/health-product-delivery \
  -config /secure/product-delivery.json \
  -state /secure/product-delivery-state.json \
  -status /secure/product-delivery-status.json -once

# Controlled validation: force every check immediately regardless of next_run_at
go run ./cmd/health-product-delivery \
  -config /secure/product-delivery.json \
  -state /secure/product-delivery-state.json \
  -status /secure/product-delivery-status.json -once -force
```

Reports contain only fixed source/target keys, states, reasons, alert status,
and handoff event kinds. URLs, executable paths, response bodies, credentials,
dataset identities, and provider data are never projected into the report.

## Isolated validation

Tests use only loopback fixture servers and temporary fake executables; no
live site, provider, Registry, or gateway is contacted. They cover:

- web lag/count/rights mismatches and observation failures;
- CLI old-release fallback/version mismatch and execution/output failures;
- Registry ACK within-window/match, >6h WARN, >24h CRITICAL, mismatch, lookup
  failure, and 404 missing handling;
- normal match, natural recovery, observation failure never resolving,
  recurrence after recovery, 6-hour dedup, WARN->CRITICAL escalation, send
  failure retry, stop/restart state continuity, and periodic invocation;
- independent per-check schedules, persisted `next_run_at`, forced passes, and
  repeated pass compatibility with `-once` and the periodic loop;
- stable target-key summaries across detail changes and recovery, 6-hour dedup
  release, immediate re-alert after recovery, recovery only after a successful
  warning send, and configurable recovery marker;
- deterministic UUID v5 `delivery_id`, exact pending-body retry reuse, fake
  loopback gateway 200 idempotency and 409 conflict rejection;
- separate status JSON fields, 0600 regular non-symlink file, 1 MiB bound,
  heartbeat/freshness transitions, and send-failure versus observation-failure
  classification.

```sh
go test ./internal/productdelivery ./cmd/health-product-delivery
```

The runtime image includes `/health-product-delivery`. Isolated container
checks may run one-shot or periodic validation with `--network none` against
loopback-only fixture servers and a local fake gateway; no live canonical site,
Registry, CLI download, or external gateway is contacted.

## Rollback and boundaries

There is no deployment or infrastructure change in this repository. To
disable a future runtime invocation, stop its timer/process and leave the
durable state file until operators archive or clear it; no product data or
existing Health canary/Gatus state is modified. Activation against real
canonical inputs and the existing notify-gateway/responder remains an
operational change owned outside this repository.
