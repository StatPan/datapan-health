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
   - The command's default loop and `-once` mode both invoke the full check, so
     periodic timers or the built-in loop share one periodic path.

## State and handoff contract

Each pass persists durable state atomically under a file lock. Alerts are
tracked per canonical source/target pair, so stopping or restarting the
process does not lose an open alert, duplicate a recent alert, or duplicate a
recovery.

Message format is one line, no newlines, bounded to 2,000 characters:

- `🔴 CRITICAL [source] [target] summary`
- `🟠 WARN [source] [target] summary`
- `🟢 RESOLVED [source] [target] summary`

The source and target keys are fixed:

| Check | Source | Target |
|---|---|---|
| Web public copy | `datapan-web-freshness` | `[web-catalog]` |
| CLI deployed copy | `datapan-cli-fallback` | `[cli-release]` |
| Registry publication ACK | `datapan-registry-publication-ack` | `[registry-ack]` |

Rules:

- Only `ok` results with an actual confirmed match (`MatchConfirmed`) can
  resolve an open alert. A pending Registry ACK inside the 6-hour window, an
  observation failure, a timeout, or an invalid response never emits
  `RESOLVED`.
- Observation failures remain their own state and hand off a WARN alert; an
  open mismatch alert stays open through observation failures.
- Duplicate alerts for the same source/target and severity are suppressed for
  6 hours. Crossing from WARN to CRITICAL sends one escalation immediately.
  After recovery, the alert is closed; a later mismatch opens a new alert.
- A successful handoff is the acceptance boundary. If sending fails, the
  previous state is preserved and the same event is retried on the next pass.
- The `gateway` handoff mode posts the existing structured notify-gateway
  contract (`tag=alerts`, `level`, `source`, `summary="[target] detail"`). URLs
  and bearer tokens are read only from named environment variables; they are
  never stored in the configuration, report, state, or outbox. The `file` mode
  writes the exact canonical line to a private JSONL outbox for isolated
  validation and local operation without external dispatch.

## Configuration and operation

`LoadConfig` validates `datapan.health-product-delivery-config.v1` strictly
and rejects credential-bearing or non-HTTP(S) URLs. Relative binary/outbox
paths resolve against the configuration directory. No configuration or
deployment resources are added to this repository; runtime owners must supply
the approved canonical input URLs, deployed binary path, handoff environment
variables, and periodic invocation/state path. Existing public status,
scheduler readiness, and Gatus canary contracts are unchanged.

```sh
# Built-in periodic loop (immediate pass, then configured interval)
go run ./cmd/health-product-delivery -config /secure/product-delivery.json

# For an external scheduler/timer, one bounded pass with redacted JSON report
go run ./cmd/health-product-delivery -config /secure/product-delivery.json -once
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
  failure retry, stop/restart state continuity, and periodic invocation.

```sh
go test ./internal/productdelivery ./cmd/health-product-delivery
```

## Rollback and boundaries

There is no deployment or infrastructure change in this repository. To
disable a future runtime invocation, stop its timer/process and leave the
durable state file until operators archive or clear it; no product data or
existing Health canary/Gatus state is modified. Activation against real
canonical inputs and the existing notify-gateway/responder remains an
operational change owned outside this repository.
