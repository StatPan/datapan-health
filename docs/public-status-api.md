# Datapan public status boundary

`health-public` is a read-only adapter. It distinguishes Datapan-owned public
services from observations of external data dependencies; it does not deploy,
route, or prove availability of any Datapan product.

## Routes and scope

| Route | Contract | Meaning |
| --- | --- | --- |
| `GET /datapan/` | Korean HTML API directory | Searchable, paginated one-column list of all API metadata in the pinned `data.go.kr` Registry snapshot, with Korean title/institution/purpose and exact joined Health results. APIs with a recent result sort first, configured APIs next; every API remains searchable and paginated. |
| `GET /datapan/apis/{registry_api_id}/` | Korean HTML API detail | Full source description and API functions, paged at 50 rows. Shows status only for an exact configured-function join; never infers API-wide health. |
| `GET /datapan/services/` | Korean HTML | Datapan-owned service status and a separate aggregate scheduler readiness projection. |
| `GET /datapan/dependencies/` | Korean HTML | Results for the ten configured external API functions, with allowlisted explanation/actions and up to 50 Gatus result-receipt history points per function. |
| `GET /datapan/v1/pipelines` | `datapan.pipeline-freshness-status.v1` | Redacted content-advancement and HF-to-DB projection status for `assembly`, `camping`, `fsc`, `macro`, `weather`. Flags `content_stalled` at `2×` expected refresh even when job exit codes succeed; supports `br`/`gzip` negotiation and encoding-specific `ETag`. Sending `Accept: application/vnd.datapan.pipeline-release-gate.v1+json` returns the `datapan.pipeline-release-gate.v1` document instead (`Vary: Accept`); when no receipt is present this is `HTTP 503` with `gate_passed: false` and `receipt_state: unavailable`, never `404`. |
| `GET /datapan/v1/pipelines/gate` | `datapan.pipeline-release-gate.v1` | Release gate verdict (`?domains=weather,camping` optional). Returns `HTTP 200` (`gate_passed: true`) when every requested domain is `healthy` or `paused`, or `HTTP 503` (`gate_passed: false`, `Cache-Control: no-store`) when any domain is stalled/stale/unknown, including missing or invalid receipts. Deployments whose edge exposes only `/datapan/v1/pipelines` can select the same document there with the vendor `Accept` media type above. |
| `GET /datapan/v1/pipelines/history` | `datapan.pipeline-job-history.v1` | Private bounded read-only job history for one known `domain` over inclusive RFC3339 `from`/`to` (maximum 31 days, optional `limit` 1–200, default 100). Invalid or overbroad queries return `HTTP 400`, source failures `HTTP 503`, and all responses `Cache-Control: no-store`. Not part of the public ingress allowlist unless separately exposed. |
| `GET /datapan/v1/liveness` | `datapan.health-liveness.v1` | Paginated summary-only liveness list (`limit` default 100, max 500; `offset` default 0, max 100000; `status`, `q` max 128B, `sort`). Strictly omits `history` arrays; supports `br`/`gzip` negotiation and encoding-specific `ETag`. |
| `GET /datapan/v1/liveness/{dataset_id}` | `datapan.health-liveness-detail.v1` | Single-dataset liveness detail with `compact.v1` history tuples `[t, s, c, ms, r]`. Rejects query strings; supports `br`/`gzip` negotiation and encoding-specific `ETag`. |
| `GET /datapan/v1/services` | `datapan.service-status.v1` | Dataset API, Registry distribution, Datapan Web/Atlas, and Health itself. A service is `unknown` unless its own check supplies a public surface and immutable deployment identity. |
| `GET /datapan/v1/dependencies` | `datapan.dependency-observation.v1` | The ten Registry-owned `dpr-op-*` canaries. This is not a Datapan service SLA or catalogue-coverage claim. |
| `GET /datapan/v1/coverage` | `datapan.health-spec-sweep.v1` | Redacted full-catalog spec-sweep summary. Unqualified counts/rates are confirmed-only; provisional outcomes and cadence bases are reported separately. |
| `GET /datapan/v1/coverage/lookup` | `datapan.health-coverage-lookup.v1` | Per-dataset lookup from the summary/entries, with explicit `confirmed` and `evidence_state` (`confirmed`, `provisional`, `missing_value`, `unregistered_not_target`). |
| `GET /datapan/v1/status` | `datapan.dependency-status-legacy.v1` | Dependency-only compatibility alias for one release. It emits `Deprecation: true`, `Sunset: Thu, 31 Dec 2026 23:59:59 GMT`, and links to both successors. |
| `GET /v1/status` | `datapan.health-public-status.v1` | Private upstream for the installed Status gateway's fixed `/datapan/v1/status` adapter. It projects only the historical five-key, ten-canary browser ABI; this does not add a public ingress route. |

The legacy alias can be removed only with a separately reviewed decision that
records one full release of consumer evidence, successor parity, a visible
warning period, and the exact removal release. It never represents
Datapan-owned service status.

## Spec sweep coverage semantics

`datapan.health-spec-sweep.v1` separates declared cadence from inferred cadence
and the 365-day fallback. Inferred and fallback outcomes are provisional and
never set `freshness_verified`. Unqualified `verdict_counts` (`healthy`,
`stalled`, `missing_value`), `judged_count`, `judged_pct`, unqualified
`metrics` rates/counts, and unqualified `by_source` counts/rates are
confirmed-only. Datasets with no registered operation spec (`no_spec`, zero
operations) are a separate `verdict_counts.unregistered_not_target` status
(entry verdict/evidence label `unregistered_not_target`, Korean `미등록/비대상`);
they are never `healthy`, `stalled`, or `missing_value`, and are excluded from
the judgment population. `missing_value_causes.no_operation_spec` is the
diagnostic cause count for these unregistered items, while `missing_value`
covers only the remaining causes.

Provisional outcomes are reported separately in
`verdict_counts.provisional_*`, `metrics.provisional_*`, `by_source.provisional_*`,
`provisional_breakdown` (with per-basis reasons), and confirmed stalled bases
live only in `stalled_basis`. Inferred/fallback provisional outcomes are the
`provisional_estimate` bucket and are excluded from the gate-judged population;
direct-blocked provisional stalled outcomes (`degraded_not_reprobed`,
`spec_broken_unconfirmed`) remain in the gate-judged population denominator
until directly verified. Degraded datasets without an executed re-probe
are provisional `degraded_not_reprobed`; `spec_broken` reasons such as
`NO_OPENAPI_SERVICE` or `HTTP_404` without direct evidence are provisional
`spec_broken_unconfirmed`, not confirmed `schema_mismatch`. Confirmed
connection/schema evidence requires an executed direct re-probe; preflight URL
defects remain separately counted as `url_defect` and never become confirmed
connection failures. `direct_recheck` states whether actual re-probes ran and,
when not, the known reason (`disabled`, `not_requested`, etc.), separating
metadata fallback from missing authorization. Per-dataset lookup output carries
`confirmed` and `evidence_state` (`confirmed`, `provisional`, `missing_value`,
`unregistered_not_target`) so provisional, missing, and unregistered rows are
never labeled confirmed. A `no_spec` result is emitted only for an actual
unregistered row in the sweep entries. Lookup requests for IDs absent from the
loaded entries artifact return `missing_value` without a `no_spec` claim
(`primary_reason`/`missing_cause` is `not_in_sweep`, or `sweep_not_loaded` when
no entries artifact is available; `primary_defect` is null and `defect_codes`
is empty). The file-backed lookup loader
treats entry rows as untrusted: it recomputes confirmed/freshness/evidence
fields, validates timestamps (missing, malformed, or future values are cleared
and become provisional), clears source names not declared by the summary, and
canonicalizes/redacts free text and enum fields, so a tampered entry cannot
serve contradictory confirmed evidence or echo arbitrary markers. Candidate source
profiles (`status=candidate`, `sweep_eligibility=excluded_candidate`) are
excluded before counts, gate, queue, and lookup aggregation whether they appear
inside legacy `entries` or the current separate `candidate_sources` array; this
never double-subtracts current inventories and never excludes real deleted
datasets.

Summary artifacts are also validated before serving: invalid or future
`generated_at` values are rejected, provenance path/digest/commit fields are
sanitized to contract-safe values, and a summary older than 24 hours is marked
`stale: true` with `stale_reason` (and any `complete` input status is
downgraded to `partial`). Lookup documents from a stale summary carry
`sweep_stale`/`sweep_stale_reason`; an old snapshot is never presented as a
current complete sweep.

The sweep fails closed on incomplete pagination, malformed pages, duplicate or
inconsistent entry metadata, any liveness page with a missing, malformed, or
future `generated_at`, differing liveness page `generated_at` values, or
missing liveness/dependency inputs: `input_completeness.status` becomes
`partial` with a reason, and the gate requires complete requested inputs and no
`failed_sources`. Dependency responses must match the complete
`datapan.dependency-observation.v1` contract and the reviewed expected
operation set (not merely a non-empty array), with unique operation IDs and
valid observation timestamps no later than `generated_at`; malformed incident
states, missing observation timestamps, or truncated/incorrect operation sets
fail closed. The gate reconciles confirmed/provisional verdicts, stalled
bases, source and provider breakdowns, and exception-queue totals. The
95% gate evaluates the judgeable population, not the full catalog:
`gate_judged_population = total_datasets - unregistered_not_target -
provisional_estimate`, and `gate_confirmed_ratio = confirmed /
gate_judged_population`. `full_catalog_confirmed_ratio = confirmed /
total_datasets` is emitted separately so the full-catalog confirmed share is
never conflated with gate coverage. Both ratios are percentages on `[0,100]`.
The minimum judged threshold must stay in `[0,100]`, rejects non-finite/negative
values, and compares the unrounded confirmed ratio, so a ratio that rounds to
the threshold from below still fails. Non-finite gate policy values still emit
a serializable gate diagnostic (the failure text records `NaN`/`+Inf`) instead
of dropping the artifact. `dashboard_aggregate` reports
`unregistered_not_target`, `gate_judged_population`, `gate_confirmed_ratio`,
and `full_catalog_confirmed_ratio`, with `confirmed.denominator` equal to the
gate-judged population and `remaining_work` splitting direct-blocked work from
provisional estimates. See [spec-sweep-gate-policy.md](spec-sweep-gate-policy.md)
for the complete population and gate policy. Failed or partial refreshes never
replace canonical output files: diagnostic evidence is written to
`<path>.failed` alongside them. All outputs
for a run are staged before any canonical rename and rolled back to the
last-good snapshot if a staging or commit write fails, so an I/O failure cannot
leave a mix of old and new files.
Exception-queue artifacts redact upstream payloads, transport causes, and query
secrets; scheduled CI joins only Health-owned status endpoints and does not
run upstream provider re-probes.

The checked-in metadata artifact describes the complete pinned `data.go.kr`
Registry source snapshot at revision `dce8f2c73008fea5500e9604a2a6b39db13aa659`:
12,462 API entities, 12,941 REST/SOAP API operations, 8,522 separately
classified LINK operations, 473 operationless entries, and 418 source
institutions. This is not a complete inventory of every Registry adapter;
`registry_wide_metadata_complete` remains false. Counts describe source
metadata, not safe-to-call, entitled, or currently observed APIs. The Health
catalog configures ten exact API-function observations. This fixed Registry
snapshot is not a claim about the portal's current full registration state.
The HTML keeps the metadata source revision and Health observation-catalog
revision distinct in a disclosure. Its recent-result times and history points
are the times Gatus received status results, not original provider request
times. Each function's strip retains at most the latest 50 result-receipt
points, with only timestamp and success/failure; the public v1 JSON is unchanged.

HTML pages also show the private scheduler `/status` aggregate as “Datapan
관제”. The public adapter accepts only the pinned readiness schema, exact
configured-canary identity set, allowlisted reason codes and internally
consistent timestamps; it discards all per-canary rows and identities. It
uses a one-second timeout, one-second coalesced cache and the shorter of the
cache interval, scheduler-loop freshness deadline, and canary heartbeat
deadlines. A null, stale, invalid, or unavailable report becomes a generic
monitoring-system problem and never changes an API-function result.

Only inventory HTML accepts bounded navigation parameters: `/datapan/` accepts
`page` and `q`, and API detail accepts `page`. Search is limited to 128 Unicode
characters and 256 UTF-8 bytes; URL, host, credential, internal-target, and
query/path-shaped search values receive a generic Korean 400 response without
echo. JSON routes, services, and dependency HTML continue to reject query
parameters. Search responses use `no-store`; ordinary HTML uses a byte-derived
ETag and short cache. Listing and detail requests only read the pinned metadata
artifact and cached Gatus summary; they never start provider work.

The dependency adapter deliberately excludes Gatus key/name, dataset ID,
provider host/path/message, query data, receipt, credential identity, response
data, and support references. A missing, future, or heartbeat-expired canary
is `unknown`; it cannot promote an owned service. Diagnosis is projected only
from a separately reviewed accepted input, otherwise it is `unknown` with no
action IDs.

For the two migrated fixed keys, a private scheduler delivery anchor must
match the current Registry revision before Gatus results are eligible. The
latest result, history and incident exclude results before the anchor;
results at the anchor count. Missing or invalid anchor evidence does not
change other canaries. See [the cutover requirements](health-self-readiness.md#revision-cutover-for-the-two-migrated-gatus-keys).

The Korean HTML projection displays only source-sanitized title, institution,
description, and operation-name metadata from the pinned artifact. Missing or
unsafe field states remain visible. Registry operation hashes and internal
Health IDs are used for exact joins and internal navigation only; endpoint
addresses, paths, request examples, query values, credentials, and response
rows are not rendered.

## Liveness API v1 contract

The broad-coverage REST liveness JSON API separates the paginated summary list
from single-dataset detail history to avoid multi-megabyte full-snapshot
responses.

### 1. List endpoint: `GET /datapan/v1/liveness`

Accepted query parameters (duplicates or unknown keys return `400 Bad Request`):

| Parameter | Type | Default | Bounds / allowed values |
| --- | --- | --- | --- |
| `limit` | integer | `100` | `1..500` |
| `offset` | integer | `0` | `0..100000` |
| `status` | string | `all` | `all`, `operational`, `degraded`, `spec_broken`, `pending` |
| `q` | string | `""` | UTF-8 byte length `<= 128` (case-insensitive substring match over title, organization, dataset ID, operation name, host) |
| `sort` | string | `issues` | `issues` (degraded → spec_broken → pending → operational, then popular), `popular` (`request_count` desc), `slowest` (`latency_ms` desc) |

Schema: `schemas/datapan.health-liveness-list.v1.schema.json` (`schema_version`: `datapan.health-liveness.v1`).

- `summary`: aggregate counts across the full monitored catalog (`total_monitored`, `total_rest_in_catalog`, `operational`, `spec_broken`, `degraded`, `pending`, `operational_pct`, `avg_latency_ms`).
- `pagination`: `{ total, limit, offset, returned, has_more, next_offset }` where `next_offset` is `null` when `has_more` is `false`. Out-of-range offsets return `200 OK` with `entries: []`.
- `entries`: summary-only records containing `history_count` and **strictly excluding `history`**.

### 2. Detail endpoint: `GET /datapan/v1/liveness/{dataset_id}`

- `dataset_id` must match `^[A-Za-z0-9._-]{1,64}$`; malformed IDs return `400 Bad Request`, missing IDs/trailing slash/nested paths return `404 Not Found`, and query strings return `404 Not Found`.
- Schema: `schemas/datapan.health-liveness-detail.v1.schema.json` (`schema_version`: `datapan.health-liveness-detail.v1`).
- Returns `entry` (same summary shape as list entries), `history_encoding: "compact.v1"`, `history_fields: ["t", "s", "c", "ms", "r"]`, and `history` as an array of 5-tuples:
  - `t`: Unix timestamp in seconds (UTC; `0` if absent/unparseable)
  - `s`: 1-char status code (`o` = `operational`, `d` = `degraded`, `s` = `spec_broken`, `p` = `pending`, `u` = unknown)
  - `c`: HTTP status code (`0` when no HTTP response)
  - `ms`: latency in milliseconds
  - `r`: bounded reason token (e.g., `AUTH_GATE_OK`, `HTTP_200_OK`, `TIMEOUT`)

### 3. Compression, caching, and conditional requests

- `Accept-Encoding` negotiation selects `br` (Brotli level 4) > `gzip` (default level) > identity, honoring `;q=` weights (`q=0` disables).
- Responses emit `Vary: Origin, Accept-Encoding` and `Content-Encoding: br` or `gzip` when compressed.
- `ETag` is derived from the SHA-256 of the encoded body (`"sha256-<hex>"`, `"sha256-<hex>-br"`, or `"sha256-<hex>-gzip"`). Matching `If-None-Match` returns `304 Not Modified`.
- Cache policy:
  - Non-search list and detail responses: `Cache-Control: public, max-age=30, stale-if-error=60` (no `no-transform`) backed by a bounded snapshot-scoped in-memory response cache keyed by snapshot metadata, canonical query, and encoding.
  - Search list responses (`q` non-empty): `Cache-Control: no-store` (bypass cache).
- Note: Other JSON routes (`/datapan/v1/services`, `/datapan/v1/dependencies`, `/datapan/v1/status`, `/v1/status`, `/datapan/v2/operations`) retain their existing `Vary: Origin` and `no-transform` headers unchanged.

## Pipeline freshness & HF-to-DB projection contract

`GET /datapan/v1/pipelines` and `GET /datapan/v1/pipelines/gate` evaluate
**content advancement** (output hash delta, row-count delta, `max_data_timestamp`,
`last_content_changed_at`) ahead of execution timestamps so jobs that exit `0`
without advancing data still trigger `content_stalled` (`critical`), active
alerts, and release-gate blocks.

- **Input receipt (`PIPELINE_FRESHNESS_STATE`)**: strict schema
  `schemas/datapan.pipeline-freshness-receipt.v1.schema.json`
  (`additionalProperties: false`, zero DB DSNs/SQL/bucket URIs/raw rows).
- **Output status**: `schemas/datapan.pipeline-freshness-status.v1.schema.json`
  covering `assembly`, `camping`, `fsc`, `macro`, and `weather`.
- **Gate verdict**: `schemas/datapan.pipeline-release-gate.v1.schema.json`
  via `GET /datapan/v1/pipelines/gate` (`?domains=...&services=...`, `HTTP 200`
  pass / `HTTP 503` block, `Cache-Control: no-store`) or CLI
  `health-pipeline-gate` (exit `0` / `1`). Reports `service_axis` and
  `data_axis` separately with `failure_axis: none | service_only | data_only | both`.
  `GET /datapan/v1/pipelines` with the vendor `Accept` media type
  `application/vnd.datapan.pipeline-release-gate.v1+json` returns the same gate
  document on the already-public status path (`Vary: Accept`); missing or
  invalid receipts yield `HTTP 503` `gate_passed: false` with
  `receipt_state: unavailable` or `invalid` and per-domain
  `unknown:receipt_unavailable` / `unknown:receipt_invalid`, not `404`.
- **Owned-service probing**: when `OWNED_SERVICE_PROBES_ENABLED=true` (or
  one-shot `health-public -probe-services`), Health checks all four customer
  surfaces (`dataset-api`, `datapan-web-atlas`, `registry-distribution`,
  `datapan-health`) for HTTP status, response contract schema, latency budgets
  (`3s` API / `5s` others), and 40–64 hex deployment identity (explicit release
  header/build revision or deterministic contract/entry fingerprint).
- **UI separation**: `/datapan/services/` renders owned service availability
  and `"데이터 갱신 (업스트림·투영 신선도)"` in separate sections with distinct
  badge palettes so unobserved data never reads as healthy service status.
- **Active alerting**: `health-pipeline-gate` optionally pushes per-domain
  results (`pipeline_<domain>`) to Gatus and posts concise redacted alerts to
  `PIPELINE_ALERT_WEBHOOK_URL` whenever any domain is blocked or stalled.
- **Receipt heartbeat**: receipts older than `30m` mark `receipt_state: "stale"`
  and fail active domains closed to `stale` (`warn`). Missing or invalid
  receipts fail all domains closed to `unknown` and block the gate.
- **Thresholds (`2×` expected refresh for `content_stalled`)**:
  - `weather`: refresh `6h` → content stall `> 12h`; lag warn `> 3h` / stalled `> 12h`; data date warn `> 1d` / critical `> 2d`.
  - `fsc` (and active `assembly`): refresh `24h` → content stall `> 48h`; lag warn `> 6h` / stalled `> 24h`; data date warn `> 4d` / critical `> 7d`.
  - `macro`: refresh `24h` → content stall `> 48h`; lag warn `> 6h` / stalled `> 24h`; data date warn `> 3d` / critical `> 7d`.
  - `camping`: refresh `24h` → content stall `> 48h`; lag warn `> 12h` / stalled `> 48h`; data date warn `> 7d` / critical `> 14d`.
  - `assembly` with `schedule_state: "paused_by_policy"` reports `paused` (`ok`, non-blocking).

### Pipeline job judgment source and history

Health can build the existing five-domain pipeline freshness status and gate
from append-only per-job judgments instead of the legacy receipt. The
`/datapan/v1/pipelines` status keeps schema version v1 and adds the observation
fields `observation_started_at`, `pre_start_history_unknown`, and
`observation_period_short`, plus the `awaiting_first_execution` state; the
release gate and `/datapan/services/` keep their existing shapes.

- **Source selection**: `PIPELINE_JOB_JUDGMENTS_FILE` (offline or synthetic
  strict JSON array for verification) takes precedence over
  `PIPELINE_JOB_JUDGMENT_DSN`; when neither is set, the legacy
  `PIPELINE_FRESHNESS_STATE` receipt remains in use. With a PostgreSQL DSN,
  `PIPELINE_JOB_JUDGMENT_RELATION` defaults to
  `dataops.pipeline_job_judgments`; the relation name is validated as a plain
  `schema.table` identifier. The source opens a read-only pool with
  `default_transaction_read_only=on`, uses parameterized `SELECT` statements
  only with a 5-second query timeout, and never writes or changes permissions.
  The relation must expose `judgment_id`, `job`, `domain`, `slot`, `observed_at`,
  and `judgment` (strict judgment JSON); rows whose columns disagree with the
  embedded judgment fail closed. Judgment production and database account
  provisioning remain platform-owned. The product `datapan` database does not
  yet contain `dataops.pipeline_job_judgments`; access is requested separately
  on infra #2985 (read-only Health account and private connection path only).
- **Disposable PostgreSQL integration**: the reader contract columns are
  `judgment_id`, `job`, `domain`, `slot`, `observed_at`, and `judgment`
  (JSONB), with a single-column non-deferrable primary key on `judgment_id`.
  CI provisions a disposable PostgreSQL 16 instance with the canonical table
  definition from the `datapan-data` #1778 migration
  (`alembic/versions/2027_01_02_0100-add_pipeline_job_judgments.py`, revision
  `2027_01_02_0100`, source commit
  `f03157132be31a7da8059280c7eafdd991bdd67c`, migration SHA-256
  `dadb7d476305088127b47f5a4b9468bd86f5cf44af22138f4710446e490decd8`),
  including the `(job, slot, observed_at)` index, and exercises the real
  read-only reader. CI also loads the byte-checked #1778 export artifact
  (run `53225436419`, six insert-only KOSIS mock-flow scenarios, SHA-256
  `7770e0d9ea852833c09e77a97b6acf5c0c44c0e4517711843800e361f1c60ec2`) and
  checks each scenario is read as one recovered slot without duplicate
  executions or transitions. These are isolated synthetic/mock-flow fixtures;
  actual production rows, database access, and operational state remain
  unconfirmed.
- **As-of state and history sweep**: all judging is derived from one as-of
  calculation. `state(T)` receives only observations at or before time `T`
  and computes interval verdicts, the previous healthy data-date baseline,
  recovery linkage and storage confirmation, and summary counts in one place.
  Current freshness and the release gate use `state(now)`; history walks the
  observed timestamps and missing deadlines in actual chronological order and
  records only points where a slot's state changes, so the final history
  state equals the current state and extending a query's end time never
  changes an earlier transition. If a later observation changes the meaning
  of an earlier interval (for example an older slot's baseline becomes
  defective), the earlier event is kept and a new transition is emitted at the
  later observation time. Observations are grouped by execution ID
  (`execution.flow_run_id`); records without an execution ID are not split by
  judgment ID and are grouped by job, slot, and scheduled time so identical
  content is one execution. Check-only observations (`verdict: not_applied`
  with `execution.outcome: unknown` and no failure/recovery object) are
  neutral: they are not counted as healthy, recovered, or failed and never
  replace a prior failure or recovery state. Timestamps accept RFC3339 UTC
  offsets (`Z`, `+00:00`, `+09:00`) as the same instant and retain full
  subsecond precision in comparison, chronological sorting, and RFC3339Nano
  output. Observations sharing one instant are evaluated as one batch, never
  ordered by `judgment_id` (which is used only for list output ordering); a
  recovery and its verified re-confirmations at the same instant merge to a
  single recovered transition, while distinct results at the same instant and
  slot are conflict-unknown: no result is selected, `original_verdict` is
  `execution_unknown`, all involved record numbers are retained as conflict
  evidence, and swapping `judgment_id` values never changes verdicts,
  `original_verdict`, recovery counts, or event order. Two observations
  conflict when their verdict-determining judgment content differs in any one
  of: declared verdict; execution outcome or scheduled time; storage status,
  receipt kind, receipt hash, stored time, rows, location class, or expected,
  complete, and zero-row output counts; data as-of, basis, row count, reference
  times, or whether reference times are known; or failure classification or
  reason. Comparison excludes judgment and execution identifiers, recovery
  linkage, execution lifecycle timestamps and state labels, schedule,
  validity, and previous-state metadata so that a recovery and its
  retransmission have equal judgment content. Semantic invalid observations
  (for example incomplete storage, output-count mismatch, or unknown data
  basis) differ from a normal observation at the same instant and therefore
  form a conflict.
- **Retransmission and metadata update removal runs before conflict detection
  and instant batching**: for each execution, a new observation whose full
  comparison content equals an active state's content and whose deduplicated
  recovery-link set is a subset of the links already held by that state is a
  retransmission, even when its freshness validity or schedule values differ.
  A link not already held by the current state is new evidence, not a
  retransmission. Only validity and schedule values are updated from the
  latest observation for that state; effective time, history transitions,
  inter-execution ordering, and same-instant state batches stay unchanged,
  regardless of how many copies arrive or whether a later failure was already
  observed. The latest observation's values apply only at and after its own
  observation time, so a query at an earlier cutoff sees only the values
  received up to that cutoff. When multiple metadata updates share one
  execution, slot, and instant, all of them are merged once into conservative
  worst values rather than applied one by one in arrival order. `state_name`
  never affects this identity.
- **Same-instant merge and conservative verdict metadata**: after
  retransmission removal, instantaneous batches are formed only by first
  effective time; raw arrival observation times are not used to split a
  batch again. Equal-content observations at one job, slot, and instant are
  merged into one state rather than choosing a representative: execution IDs,
  judgment IDs, and recovery linkages are retained as evidence lists, and
  excluded display metadata such as `state_name` does not change the state.
  The merge is input-order independent and idempotent under repeated copies
  of the same observation. Verdict-relevant excluded metadata is evaluated
  per observation and the worse result is kept; in particular freshness
  validity takes the earliest expiry, and a missing expiry stays missing,
  independently of `state_name` or judgment identifiers. Every recovery
  linkage in a merged list is validated separately: if at least one matches
  the original failure, original slot, and receipt, the slot is recovered
  with recovered count one; non-matching links remain evidence without
  changing the state; if none match, the recovery is rejected as before. A
  same-content success carrying only rejected recovery links does not cancel a
  previously confirmed recovery for that content; the rejected linkage stays
  as evidence, and without a prior confirmed recovery the slot is not counted
  as recovered. Unresolved same-instant conflicts are evaluated before
  pending-activation state handling, so a pause or activation schedule update
  cannot hide a conflict. These rules apply equally within one execution and
  across multiple executions. A later ordinary success is not a
  re-confirmation and does not resolve a conflict;
  the slot stays conflict-unknown with recovered count zero until a recovery
  observed strictly after the conflict has a matching original failure
  execution, original slot, and storage receipt. An invalid recovery leaves
  the conflict unresolved. When the original failure execution itself has a
  same-instant conflict (for example failed and cancelled, or failed and
  success, under one execution identifier), a later valid recovery still
  keeps recovered count one but its event `original_verdict` is
  `execution_unknown`; when the conflict is between different executions, the
  recovery event uses the linked execution's result. A conflict between
  successful observations whose contents differ has no original failed
  execution to link, so no recovery can resolve it; the slot remains
  conflict-unknown and blocks the release gate until it falls outside the
  query period. This fail-closed behavior is intentional in v1; manual review
  and cleanup is tracked in issue #223. A
  `recovery_link_missing` history event means recovery linkage
  was not established at that historical observation time; it is not the
  current state or summary count and is retained when a genuinely earlier
  unlinked success precedes a later confirmed recovery.
- **Strict job judgment**: one JSON record matches
  `schemas/datapan.job-judgment.v1.schema.json` and includes an execution
  outcome, storage confirmation, data date and `reference_times` when known,
  schedule lifecycle, validity window, observed timestamp, and optional
  `failure` / `recovery` linkage objects. Unknown jobs, rows over 32 KiB,
  unsupported fields, or schedule/timezone changes against the effective
  pinned schedule period fail closed. The pinned scheduled population is 27
  jobs (24 active, 3 paused); schedule-less observe jobs are excluded. Weather
  requires three complete outputs and a target source reference cycle six
  hours aligned to the scheduled slot: scheduled `02:30` UTC targets the
  previous day `18:00Z`, `08:30` targets `00:00Z`, `14:30` targets `06:00Z`,
  and `20:30` targets `12:00Z` (8h30m lag; the slot label is that source-cycle
  key). Zero rows, missing target reference time (for example a stored file
  whose actual run_id cycle is `06Z` when the original interval was `00Z`), or
  incomplete outputs are distinguished from healthy execution success.
- **Schedule history periods**: effective `[start, end)` periods are pinned per
  job. Read-only Prefect metadata checked on 2027-01-02 shows all 27 scheduled
  deployments created on 2026-12-23 around 07:20 UTC; 26 jobs kept one
  time-of-day throughout 2026-12-23..2027-01-02 (paused and monthly jobs have
  no periodic auto-scheduled runs in that window). Research used
  `0 6 * * *` UTC through 2026-12-29 (2026-12-26..29 observed as 06:00 UTC) and
  `23 6 * * *` UTC from 2026-12-30. The pinned known-history start is
  2026-12-23T07:21:00Z; earlier periods are unknown. Only the interval before
  that known start is marked `schedule_history_unknown`; expected slots at or
  after the known start (including both sides of a schedule period change) are
  judged normally with the period effective at each slot time, and the
  pre-start marker never replaces post-start failure, stall, missing, or
  recovery verdicts. A job whose schedule start itself is unknown (no explicit
  effective start) remains unknown as `schedule_history_unknown`.
  `observation_started_at` records the known schedule-history start;
  `pre_start_history_unknown` marks that the seven-day window begins before it;
  `observation_period_short` marks that less than seven days have elapsed since
  it. When no post-start expected slot has become due yet, the state is
  `awaiting_first_execution` (severity unknown, blocked by the gate) rather
  than healthy; history emits an `awaiting_first_execution` event. Webhook and
  Gatus alerts keep the actual `state:reason` and append
  `; notes=pre_start_history_unknown,observation_period_short` when those
  notes apply. `/datapan/services/` renders `첫 실행 대기` and the notes
  `시작 이전 이력 미확인` / `관측 기간 7일 미만`.
- **Failure and recovery linkage**: a `failure` object carries
  `original_execution_id` (must match `execution.flow_run_id`),
  `classification` (fixed enum), and a short safe `reason` with no URLs,
  query strings, credentials, or raw rows (schema and parser both allow only
  `A-Za-z0-9`, space, `_`, `,`, `-`, starting alphanumeric, at most 160
  characters); failed/cancelled outcomes require it. A `recovery` object
  carries `recovery_execution_id` (must match the succeeding
  `execution.flow_run_id`), `original_slot`, and optional
  `original_failure_execution_id` and `stored_original_slot`. Recovery
  executions are matched by original slot (not by their later
  `execution.scheduled_for`, which may be 37 minutes to 3h39m after the
  original interval). Linkage, original-slot storage confirmation, and
  service reflection are separate evidence:
  - Requested link: when `original_failure_execution_id` is present, the
    matching original failure execution must exist in the loaded slot, precede
    the recovery, and be non-healthy. A different known failure ID, an
    unrecorded ID, a healthy-only slot, a scheduled-only record, a recovery
    execution scheduled or observed before the original slot's expected
    scheduled time, or a missing failure execution returns unknown
    `recovery_link_mismatch`, never `recovered`. When
    `original_failure_execution_id` is absent/null the claim is accepted only
    as an explicit missing-execution fill: the original slot must be an
    expected interval, the recovery execution must not be scheduled or
    observed before the original expected scheduled time, no other execution
    may exist in the slot inside loaded coverage, and original-slot storage
    must be confirmed; it is reported separately as `missing_execution_filled`
    (summary counter
    `missing_execution_filled`, event `slot_missing_execution_filled`,
    `recovered: false`), never as failure `recovered`. A healthy success
    without a `recovery` object is never inferred as a fill: if an earlier
    failure exists in the slot, the slot was missing by its deadline, or the
    slot label does not match the execution's own scheduled slot, it stays
    unknown `recovery_link_missing`. If the original slot predates the loaded
    coverage (history/source loads include 48 hours before the query window
    and all rows for slots from that lower bound), the absence of a failure
    execution is not read as "no execution": the result is unknown
    `recovery_scope_unknown`.
  - Original-slot storage confirmation: the record must have a verified
    storage with a receipt (`receipt_kind` and `receipt_sha256`), a healthy
    original-slot execution/storage/data verdict (including weather target
    reference cycle/actual stored reference time and interval), and
    `stored_original_slot` (when present) must equal `original_slot`.
    `storage.stored_at` must be at or after the original slot's expected
    scheduled time and not in the future (nor after the observation time).
    A stored artifact reused by a recovery normally predates the recovery
    execution's end, so stored-at ordering against the recovery execution is
    not a rejection. A missing receipt or a receiptless timestamp copied from
    the original failure end time remains unconfirmed. Otherwise the link may
    be confirmed but storage stays unknown `recovery_storage_unverified`.
  - Confirmed recovery stays confirmed across re-confirmation: once a slot has
    a valid confirmed recovery, later verified re-confirmation successes
    (success outcome, complete verified storage, healthy same-slot data
    judgment, and no new recovery claim) do not downgrade the slot and do not
    add another recovery count; the recovered count remains one. A later
    observed failure or storage defect downgrades the slot normally.
  - Service reflection: `GET /datapan/v1/pipelines/history` events expose
    `recovery_link`, `original_slot_storage`, and `service_reflection`
    separately. `service_reflection` is `unknown` for recovery/fill claims
    until independently confirmed (it is not inferred from stored artifacts),
    and `not_applicable` for ordinary events.
  A later healthy record observed after the two-hour missing deadline without
  any recovery object remains unknown `recovery_link_missing` with
  `original_verdict: record_missing`, unless it is a verified re-confirmation
  success after an already confirmed recovery in the same slot. In history, a
  `recovery_link_missing` event records that linkage was not established at
  that event time; it is not a claim about the current state or counts.
- **Schema version rule**: Health's JSON schema is canonical and v1 is frozen
  once production writes begin. Because v1 uses `additionalProperties: false`,
  any later field addition or semantic/enum change requires a new
  `datapan.job-judgment/v2` version and coordinated reader/writer rollout;
  readers reject unknown versions. As of this change no production
  `dataops.pipeline_job_judgments` table/rows exist, so all failure/recovery
  fields (`failure`, `recovery` with optional `original_failure_execution_id`
  and `stored_original_slot`) are finalized into v1 before the table is
  created.
- **Freshness**: `/datapan/v1/pipelines` evaluates the rolling seven-day lookback.
  A missing expected slot after a two-hour grace is recorded as
  `record_missing` instead of being hidden by healthy neighbors, and a healthy
  record arriving after that deadline without an explicit recovery link stays
  `recovery_link_missing` unknown. For daily and weekly jobs, an expired
  freshness validity or old latest observation is still reported as
  stale/unknown. Receipt heartbeat selection prevents a monthly record from
  masking a stopped daily/weekly heartbeat: while any started, non-paused
  daily or weekly job exists, only those jobs' observations determine receipt
  staleness, and an absent or older-than-seven-day daily/weekly observation
  (including rows missing from the bounded query because they are older than
  nine days) makes `receipt_state` `stale`. Only when no such daily/weekly job
  exists and active monthly jobs run does receipt validity follow each active
  monthly job's due-slot validity through the next expected slot's two-hour
  grace; an expired or missing current monthly receipt is `stale`. A stale
  judgment receipt makes all domains unknown with `judgment_history_stale` and
  blocks the gate. A tracked domain whose jobs are all paused remains
  `paused` (`paused_by_policy`) rather than `no_active_job` unknown. For
  schedules restricted by day-of-month (monthly and month-end pinned jobs), the
  current state is instead tied to the latest expected slot whose two-hour
  missing grace has passed: that slot's outcome remains current until the next
  expected slot's grace expires. A healthy slot therefore stays healthy
  through the month, a failed, missing, or data-date-stalled slot keeps that
  reason until the next normal slot, and an expected slot with no record past
  its grace becomes `record_missing`. The seven-day receipt staleness and
  record `freshness_valid_until` expiry checks do not override that monthly
  due-slot state. A leading first-slot `data_date_baseline_missing` stays in
  history and in slot results, but once a later slot is healthy with date
  advancement confirmed the current status is healthy (with the
  short-observation note); if no later healthy slot exists it remains unknown,
  and a more recent baseline-missing slot still blocks the healthy override.
  Leading baseline-missing is ranked below actual faults, recovery warnings,
  and later healthy evidence; `awaiting_first_execution` ranks above plain
  healthy and below real outcomes. For those monthly day-of-month jobs, the
  read-only source selects by exact slot key only the latest due slot and the
  single expected slot immediately before it as the date baseline; the rolling
  seven-day observed range is not widened. Baseline-only rows seed the date
  comparison but are excluded from current executions, slot plans, history
  events, counts, alerts, and gate evidence; a missing, failed, unverified, or
  conflicting prior slot leaves the next slot baseline-missing unknown. An
  unreadable or invalid source fails closed with `receipt_state: unavailable`
  / `invalid`, `unknown` domains, and a blocked gate; the release gate also
  blocks requested domains whenever `receipt_state` is not `fresh`.
- **Bounded history**: `GET /datapan/v1/pipelines/history` requires `domain`,
  `from`, and `to`; it returns observed fault, healthy, and recovered events
  with `original_verdict` and `recovered` so recovery within the window shows
  both the original fault and the recovery even when the original slot
  predates `from` (a recovery observed in the window is included), and an
  empty result returns `events: []`. Records dated before known
  schedule-history coverage are excluded from expected/healthy slot counters
  and surface as a `schedule_history_unknown` marker at query start while
  post-start slot events remain visible; a post-start wait for the first due
  slot emits `awaiting_first_execution`. The summary has a separate
  `missing_execution_filled` counter (`recovered` counts only explicit
  failure recovery), and each event includes `recovery_link`,
  `original_slot_storage`, and `service_reflection`. The window is at most 31 days,
  `limit` is capped at 200 events (default 100), and at most 5,000 source rows
  are accepted per query. Unknown parameters, duplicate parameters, invalid
  domains/timestamps, a future `to`, or an overbroad result return `HTTP 400`;
  an unavailable source returns `HTTP 503`. Responses use the strict
  `schemas/datapan.pipeline-job-history.v1.schema.json` document with
  `Cache-Control: no-store` and never include DSNs, SQL, or raw rows.
- **Offline fixtures**: `testdata/pipeline-freshness/job-judgments/` contains
  synthetic-only judgment arrays for local verification, including a
  reconstructed kosis recovery/replay sequence fixture (only its check-only
  record matches a data evidence record; the other rows, including replay
  execution IDs, timestamps, and rebuilt judgment hashes, are locally
  generated test values, not raw flow-produced records). They are not claims
  about production observations.

## Dependency observation and incident meaning

Each dependency operation keeps raw observation, incident, and diagnosis
separate. `availability` is the latest raw observation: `operational`,
`degraded`, or `unknown`. It is never a root-cause claim.

- `raw_observation_state` is `succeeded`, `failed`, or `unknown`.
- `incident_state` is `pending` after an isolated failure, `confirmed` after
  the configured consecutive-failure threshold, `recovering` after the first
  success following a confirmed incident, `operational` after the matching
  consecutive-success threshold, or `unknown` when observation is stale or
  missing.
- `consecutive_failure_threshold` and `pending_count` expose the bounded
  alert-state calculation without exposing provider requests or responses.

The reviewed ten-canary `scope` remains explicit in every dependency response:
it is neither whole-catalog coverage nor a data.go.kr/provider SLA. `observed_at`
is per operation; stale and missing observations retain no incident claim.

## `health-public` input files

The public process requires the byte-pinned API metadata artifact and source
pin, the reviewed operator-display artifact
(`config/registry/operator-operation-display.v1.json`), and its exact Registry
760 manifest/evidence subset
(`config/registry/operation-display-registry-760/`). The display artifact
contains operator-authored labels for four partial Registry identities; the
evidence subset supplies only the KOSIS and Seoul document facts it binds.
Missing or changed required inputs prevent startup, with a fixed failure-stage
label and no raw path, parser error, or input value in the log.

The complete-operation read model is a separate optional startup input. Its
plan root, image-owned plan pin, and read-only attempt-store directory must be
configured together using `REGISTRY_OPERATION_PLAN_ROOT`,
`REGISTRY_OPERATION_PLAN_PIN`, and `HEALTH_OPERATION_ATTEMPT_STATE`. If none
are configured, `health-public` still starts and serves the pinned API
directory and the existing ten-canary compatibility views; full-plan pages
remain unavailable. A partial or invalid plan configuration also fails closed
to unavailable operation progress. The public process reads the durable store
for current progress and never runs provider checks or fills missing results.
For a full-coverage claim, the plan release, all pinned artifacts, the runtime
binding, a complete read-model refresh, and the rendered-page acceptance must
each be verified separately.

When the scheduler's activated operation lane is enabled, `health-public` also
needs the same read-only `HEALTH_OPERATION_GATUS_ACTIVATION` and SHA-256 pin,
`HEALTH_GATUS_BASE_CONFIG`, generated config, identity map, and runtime pin.
It verifies the activation against the installed plan and the existing canary
config, then validates that `/status` reports every configured canary exactly
once as either a legacy row or a transferred ID. A transferred ID is accepted
only while the operation lane reports a fresh complete persisted-evidence
sweep; no legacy delivery is fabricated for it. If this bundle is missing or
does not match, self-readiness is unavailable.

## CORS and caching

`PUBLIC_STATUS_ALLOWED_ORIGINS` is required and contains comma-separated exact
HTTPS origins. JSON routes never reflect an unapproved origin, emit
credentials, accept an authorization header, or use a wildcard. Approved
GET/HEAD preflight returns only `GET, HEAD`; other origin, method, and header
shapes fail closed.

JSON responses and ordinary HTML pages use a byte-derived strong ETag and
`Cache-Control: public, max-age=30, stale-if-error=60, no-transform`.
`If-None-Match` returns 304. Search responses and errors use `no-store`; errors
are generic and contain no upstream/parser detail. JSON responses vary on
`Origin`; preflight also varies on its requested method and headers.

## Readiness report

`make public-status-doctor` produces the value-free
`datapan.public-status-doctor.v1` report without a Gatus or provider call. It
names both contracts, fixes the external scope at ten canaries, and reports the
four owned services with their explicit `unknown_reason`. It never turns a
dependency observation into a service incident or readiness claim.

When a private full-population schedule authority state is mounted, the same
Doctor path may include its bounded schedule receipt state and aggregate counts.
It contains no operation IDs, queue members, endpoints, provider values,
credentials, parameters, or response data, and does not change any browser
route or dependency coverage meaning.

## Local container smoke

The Compose `public-status` profile uses the private Gatus status URL and the
reviewed canary map. Add the scheduler profile to show its aggregate readiness;
its local configuration deliberately lacks an executable CLI and provider
credentials, so it cannot make provider calls:

```sh
docker compose --profile public-status --profile scheduler up --build gatus scheduler public-status
curl -H 'Origin: https://datapan.statpan.com' http://127.0.0.1:8082/datapan/v1/dependencies
curl -H 'Origin: https://datapan.statpan.com' http://127.0.0.1:8082/datapan/v1/services
```

`make smoke` verifies the dependency schema/identity and CORS boundary. Public
service checks remain `unknown` in this repository until the owning product
supplies its own reviewed immutable deployment identity. Opening a public
route, adding an origin, connecting a live service check, or deploying a new
runtime image is a separate infra-owned approval and rollout.
