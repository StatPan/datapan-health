# Datapan Status

공공데이터 API가 어떤 기관의 어떤 기능을 제공하는지, 연결된 기능의 검사 결과가 어떤지 한국어로 보여주는 공개 상태 페이지입니다. `/datapan/`은 고정된 Registry 원본 시점의 `data.go.kr` 목록을 페이지로 나누어 표시하며, 다른 제공처와 나머지 API 기능은 연결 중인 상태를 그대로 보여줍니다. 익숙한 한 열 세로 목록과 API 상태·이력은 고정된 [upstream Gatus v5.36.0](https://github.com/TwiN/gatus/releases/tag/v5.36.0)을 사용합니다. Health의 한국어 화면은 저장된 API 설명과 Gatus 결과를 읽기 전용으로 연결합니다.

## Governance

Datapan-authored code, documentation, configuration, and schemas are available
under [Apache-2.0](LICENSE), subject to the boundary in [NOTICE](NOTICE).
Provider data, pinned cross-repository artifacts, datasets, container images,
and third-party components retain their own terms and are not relicensed here.
See [third-party notices](THIRD_PARTY_NOTICES.md),
[contribution guidance](CONTRIBUTING.md), [security reporting status](SECURITY.md),
and [Datapan mark guidance](TRADEMARKS.md). Run `make governance-check` before
making a source release; it verifies the required files are tracked and present
in the Git source archive. `make release-oci` also emits a reproducible,
checksum-bound `governance-bundle.tar` containing these notices, the selected
component manifests, and the resolved Go-module inventory for the exact source
revision. It fails closed when tracked, staged, or non-ignored untracked
source changes would make the build context differ from that revision. This
bundle is a promotion artifact, not a live runtime input.

## 로컬 실행

Go 1.26.4와 Docker Compose v2가 필요합니다.

```sh
make test
make quality
make smoke
make archive-smoke
```

`docker compose --profile scheduler up scheduler` starts the separate
scheduler health surface on `:8081` (`/live`, `/ready`, `/status`, `/metrics`). The local
profile deliberately has no Datapan CLI credential or provider executable, so
it cannot call a real provider.

`health-public` renders the Korean read-only pages at `/datapan/`,
`/datapan/dependencies/` and `/datapan/services/`; it reads the scheduler's
private `/status` aggregate to show Health pipeline readiness separately from
API results. It also provides separate versioned browser contracts defined in
[docs/public-status-api.md](docs/public-status-api.md): owned service status at
`/datapan/v1/services` and external canary observations at
`/datapan/v1/dependencies`. The latter maps exact Registry operation identity
to current Gatus availability and never promotes a Datapan-owned service.
Owned services fail closed to `unknown` until their own product supplies a
reviewed immutable deployment identity. Both use an explicit non-credentialed
CORS allowlist and are not routed or deployed by this repository.

`make smoke`는 Gatus, ephemeral PostgreSQL, runner 이미지를 빌드하고 CLI 계약과 같은 형태의 합성 receipt 두 개를 push합니다. Gatus가 PostgreSQL table을 생성하고 healthy/unhealthy 상태를 기록했는지도 확인한 뒤 컨테이너를 정리합니다. 로컬 DB user/password는 개발 전용 비밀값이 아닌 `datapan_health` / `local-dev-only`입니다. 수동으로 화면을 유지하려면 다음을 실행합니다.

```sh
docker compose up -d gatus
docker compose --profile fixtures run --rm runner-healthy
docker compose --profile fixtures run --rm runner-unhealthy
```

## Runtime images

`runtime` is the minimal runner/scheduler/public-status image. `archive` is a separate
batch-only image containing `/health-archive` and the pinned `hf` CLI; it is
the only image that may receive `HF_TOKEN` at runtime. Neither image contains
a credential. `make image-smoke` builds both images and performs an offline
synthetic publish check with a fake `hf` command. Release, digest promotion,
and rollback inputs for `statpan-infra#475` are in
[docs/release-images.md](docs/release-images.md).

로컬 기본 토큰은 합성 테스트 전용입니다. 실제 환경에서는 `GATUS_TOKEN`을 secret으로 주입해야 하며 Git, receipt, URL 또는 로그에 넣지 않습니다. 이 저장소는 배포하지 않으며 `statpan-infra`를 수정하지 않습니다.

## Receipt 계약

M003의 원인 진단 범위, 현재 구분 가능한 증거, 공통 계약에 필요한 최소 필드와
호환성 경계는 [diagnostic evidence boundary](docs/diagnostic-evidence-boundary.md)에
정리되어 있습니다. 이 문서는 Registry PR #569에서 병합된
`datapan.diagnostic-envelope.v1` draft의 Health 소비자 요구사항이며, Registry #567의
evidence mapping과 #568의 소비자 호환성 증거 전에는 runtime/publication 권위로
사용하지 않습니다.

입력 계약은 merged `datapan-cli`의 `datapan.health-probe.v1`입니다. 이 저장소는 CLI commit `2fc8343993b7704b50f7d50fcba2642fca439c7f`에서 가져온 [pinned schema](schemas/datapan.health-probe.v1.schema.json)와 [provenance](schemas/PROVENANCE.md)를 보관합니다. runner는 이 schema를 embed하여 runtime에 검증하고, CI test는 합성 healthy/unhealthy CLI-style receipt의 호환성과 pinned digest를 확인합니다.

receipt의 `probe_id`는 CLI가 생성하는 UUID이며 공개 서비스 식별자가 아닙니다. `config/canaries.json`은 immutable `operation.operation_key`를 Gatus external endpoint key에 명시적으로 매핑합니다. 알 수 없거나 중복된 operation은 push하지 않습니다.

Gatus에는 `assessment.outcome`, `assessment.category`, `observation.latency_ms`만 projection합니다: `healthy` outcome은 success, 나머지는 failed이며 public error string은 enum-only `outcome:category`입니다. dataset ID, endpoint host/path, provider code/message, reason code, next actions, safe parameter names, query data, credential, body 및 response row는 Gatus URL/error/log에 넣지 않습니다.

## Bounded correlation replay

`health-correlation`은 immutable Health observation reference와 검토된 provider-notice
projection으로부터 redacted offline receipt를 결정적으로 생성합니다. 동일 dependency와
reviewed non-secret canary scope에서 여러 affected operation과 healthy control을 모두 요구하므로 단일
timeout 또는 5xx만으로 provider outage를 확정하지 않습니다. 상세 계약과 notice
supersession 규칙은 [bounded correlation replay](docs/correlation-replay.md)에 있습니다.
이 명령은 alert policy, public status output, provider state 또는 deployment를 변경하지
않습니다.

## 구조와 저장 경계

```text
CLI-style redacted receipt -> strict Go adapter -> Gatus external endpoint -> public vertical UI
                                  |                         |
                         local ReceiptSink       PostgreSQL live state
```

Gatus live state와 UI history는 PostgreSQL에만 둡니다. Production은 `statpan-infra#472`의 platform PostgreSQL에서 dedicated `datapan_health` database와 least-privilege `datapan_health` role을 만들고, runtime secret/render boundary가 `GATUS_DATABASE_URL`을 주입합니다. runner는 PostgreSQL에 연결하지 않습니다. Local Compose/CI smoke만 ephemeral PostgreSQL container를 사용합니다.

`ReceiptSink`는 detailed but redacted receipt 보존을 교체 가능한 경계로 만들며, MVP 구현은 권한 `0600`의 로컬 JSONL append sink입니다. 이 sink만 receipt의 dataset/provenance/operation metadata를 보존합니다.

Hugging Face Dataset은 선택적 장기 archive만 담당합니다. 향후 별도 batch worker가 로컬 redacted receipt를 시간/일 단위로 모아 commit할 수 있지만, 요청 경로에서 commit하지 않고 heartbeat나 live 상태 판단에 사용하지 않습니다. HF 장애가 Gatus push를 막아서는 안 되며 transactional database로 취급하지 않습니다.

스케줄러 canary 10종의 오프라인 집계는 [24시간 로컬 receipt 조회](docs/canary-window.md)를 참고하세요. 이 집계는 전체 관측 범위나 현재 가용성을 보장하지 않습니다.

## Long-term Parquet archive

`health-archive` is a separate batch command, not part of `health-runner` or the Compose live-status path. It accepts local, redacted receipt JSONL and writes deterministic UTC partitions for ZSTD-compressed `observations`, `incidents`, `daily_rollups`, and `services`. A checkpoint makes re-runs and interrupted local batches idempotent; monthly compaction is verified with DuckDB before it replaces a completed monthly file.

```sh
go run ./cmd/health-archive -input RECEIPTS.jsonl -output archive
go run ./cmd/health-archive -input RECEIPTS.jsonl -output archive -publish
```

The public observation schema is [datapan.health-archive.v1](schemas/datapan.health-archive.v1.schema.json). It is a strict projection: public service identity, UTC time, registry revision, enum outcome/category, latency, data/schema/freshness state, and schedule tier. It excludes all dataset IDs, endpoint URLs/paths, provider details, query data, credentials, response rows, reason code, and next actions. The [dataset card](dataset-card/README.md) provides the public schema, privacy rules, cadence, provenance, and DuckDB examples.

Publishing is optional and retried only after a complete local export; it is never called by the live runner. The publisher stages only Parquet plus the safe manifest and dataset card, excluding checkpoints. `make hf-publish-smoke` performs an authenticated CLI availability check without printing credentials and records a skipped result if the environment has no usable Hugging Face CLI/session.

## Cadence, incidents, and retention

`config/canaries.json` is a versioned scheduling boundary: Tier A/B/C mean 5/10/15 minute intended schedules. It also requires a heartbeat of exactly two schedule intervals and `2` consecutive failed observations before the configured Gatus incident alert fires. Direct API unhealthy observations still push immediately; Gatus’s alert/incident threshold avoids public alert noise from a single observation. Runner silence is separate: heartbeat fires only after two missed schedules.

`health-runner` remains intentionally one-shot. The separately deployed `health-scheduler` consumes this same Registry-pinned cadence boundary with bounded concurrency and jitter; it does not add an archive or Hugging Face dependency to the live delivery path.

## Immutable operation denominator

The ten public service canaries are a deliberately small observation input,
not a coverage denominator. `make manifest-verify` validates the Health-owned,
redacted receipt and the vendored July Registry operation-manifest fixture. It
reproduces 12,385 operation-status subjects (12,350 REST and 35 SOAP) and 7,365
API metadata records. A status subject is the Registry operation identity:
REST includes its method and SOAP includes its action. API, dataset, host, and
endpoint are metadata only and cannot collapse subjects.

The July fixture is pinned to Registry commit
`420edc34b16d1243e2a2389226615fff9e5b708f`. It remains contract-test input and
does not set the validator's accepted protocol counts. The receipt is checked
for exact supported protocol and exclusion keys, nonnegative counts, and
matching operation, eligibility, protocol, and API-metadata totals.

On 2026-10-07, the CLI verifier also accepted the current Registry `main` source
at commit [`968a76d04e73016db7433018ddc4e27e9f3b2dcb`](https://github.com/StatPan/datapan-registry/tree/968a76d04e73016db7433018ddc4e27e9f3b2dcb)
using the operation manifest and release manifest fetched by their immutable
commit paths into a private temporary directory and an ephemeral Health
receipt. The operation manifest was 24,366,827 bytes with SHA-256
`b68601aee31acdb90b0a655dcb079c185af2c7fdd107333712c9b84e6a2700be`; the
release manifest was 50,272 bytes with SHA-256
`687dd364ab5a3fa1d208bde08e9ca94bb407e5b90ebc1d54c9f7eb1f4192a069`; and the
schema, fetched and hashed separately at the same commit, was 5,981 bytes with
SHA-256 `5373b37df4e6b21cae52cb3735ed5d2c156102d5457d3be9e68531b9b96290d7`.
The release manifest binds both the operation-manifest and schema artifact
hashes.
The operation manifest records its source snapshot as 139,155,499 bytes with
SHA-256 `0520d0db0d9ee07b7cbccce0c08439d0b02be901bf10e8491187d96e59d7a0d0`;
the raw source snapshot was not fetched for this verification.

That October artifact contains 12,662 API-operation subjects (12,627 REST and
35 SOAP) across 7,587 dataset metadata identities. Its 8,871 `link_operations`
are separate catalog entries, giving 21,533 rows only when the two inventories
are combined. The operation eligibility summary has 12,520 `approval_required`
and 142 `excluded` entries. All REST records carry method `GET` with
`registry_default_get` evidence, which is a Registry generator inference; SOAP
records carry `soap_action`. The Health verifier preserves these method checks.

This October verification run used an ephemeral receipt for verification only. The
default receipt and fixture remain on the July commit. Neither verification
proves provider entitlement, quota, call safety, or live provider health; the
ten service canaries remain a separate observation input and scheduler boundary.
The October manifest is not a runtime probe-admission pin.

## Product delivery monitor

`cmd/health-product-delivery` is a separate read-only monitor for product
delivery results: web public catalog readback, isolated deployed CLI version
execution, and Registry publication ACK timing. It keeps observation failures
distinct from mismatch matches, never emits `RESOLVED` for an observation
failure, and hands off only canonical product-delivery source/target incidents.
See [product-delivery-monitor.md](docs/product-delivery-monitor.md) for the
configuration, independent per-check schedules, periodic invocation path,
stable incident keys, UUID v5 delivery idempotency, separate liveness/freshness
status file, recovery marker contract, and isolated test boundary. This repository does
not deploy or activate it against live canonical inputs or external alert
destinations.

## Registry API metadata directory

`config/registry/api-metadata.v1.json` is a bounded, redacted projection of the
complete pinned `data.go.kr` source snapshot. Its source pin records immutable
Registry snapshot revision `dce8f2c73008fea5500e9604a2a6b39db13aa659`, the source SHA-256
and byte count, the ten-entry Health catalog SHA-256, expected category counts,
and the generated artifact SHA-256. The snapshot contains 12,462 API entities,
12,941 REST/SOAP API operations (12,906 REST and 35 SOAP), and 8,522 separate
LINK operations. It has 473 operationless entities, no filedata entities, and
418 distinct source institution names. Those counts describe different source
objects and do not assert that an operation is safe to call or is being
observed. The current Gatus observations still cover only the ten canaries.

This metadata source is provider-scoped, not a Registry-wide catalogue of every
adapter: `scope.registry_wide_metadata_complete` is false. Its API, operation,
institution, and purpose fields are copied only from the pinned source and have
explicit state values when absent, blank, malformed, or unsafe to show. The
projection omits endpoint addresses and paths, query data, credentials,
request/response examples, and response rows. A canary link joins by exact
dataset ID, upstream operation sequence, and operation name. Its CLI operation
key remains a Health-local selector; the link alone is not a provider
observation.

Regenerate from a local copy of the exact pinned Registry source with:

```sh
go run ./cmd/health-registry-metadata \
  --source /path/to/data-go-kr.registry.json
```

The command makes no network or provider calls. It streams the top-level source
array, verifies source and catalog hashes, and bounds input at 160 MiB, each
record at 16 MiB, JSON nesting at 128, all operation values (including LINK)
at 50,000, and the artifact at 32 MiB. Operation arrays are counted before
typed decoding; duplicate case-insensitive `operations` fields fail closed.
Prose projection removes
credential assignments and authorization tokens along with URLs, paths, and
structured examples. It writes the pinned metadata artifact and a receipt
containing the generated timestamp, source/catalog and artifact hashes, and
separate counts. Runtime code does not load the 141 MB Registry source.

## Registry API metadata directory

`config/registry/api-metadata.v1.json` is a bounded, redacted projection of the
complete pinned `data.go.kr` source snapshot. Its source pin records immutable
Registry snapshot revision `dce8f2c73008fea5500e9604a2a6b39db13aa659`, the source SHA-256
and byte count, the ten-entry Health catalog SHA-256, expected category counts,
and the generated artifact SHA-256. The snapshot contains 12,462 API entities,
12,941 REST/SOAP API operations (12,906 REST and 35 SOAP), and 8,522 separate
LINK operations. It has 473 operationless entities, no filedata entities, and
418 distinct source institution names. Those counts describe different source
objects and do not assert that an operation is safe to call or is being
observed. The current Gatus observations still cover only the ten canaries.

This metadata source is provider-scoped, not a Registry-wide catalogue of every
adapter: `scope.registry_wide_metadata_complete` is false. Its API, operation,
institution, and purpose fields are copied only from the pinned source and have
explicit state values when absent, blank, malformed, or unsafe to show. The
projection omits endpoint addresses and paths, query data, credentials,
request/response examples, and response rows. A canary link joins by exact
dataset ID, upstream operation sequence, and operation name. Its CLI operation
key remains a Health-local selector; the link alone is not a provider
observation.

Regenerate from a local copy of the exact pinned Registry source with:

```sh
go run ./cmd/health-registry-metadata \
  --source /path/to/data-go-kr.registry.json
```

The command makes no network or provider calls. It streams the top-level source
array, verifies source and catalog hashes, and bounds input at 160 MiB, each
record at 16 MiB, JSON nesting at 128, all operation values (including LINK)
at 50,000, and the artifact at 32 MiB. Operation arrays are counted before
typed decoding; duplicate case-insensitive `operations` fields fail closed.
Prose projection removes
credential assignments and authorization tokens along with URLs, paths, and
structured examples. It writes the pinned metadata artifact and a receipt
containing the generated timestamp, source/catalog and artifact hashes, and
separate counts. Runtime code does not load the 141 MB Registry source.

## Full-population schedule coverage

`health-schedule-coverage` deterministically queues every pinned Registry
operation identity once per ten-minute UTC interval. It emits private queue
coverage evidence (expected, assigned, attempted, completed, late and missing)
bound to the Registry revision and manifest digest. It does not invoke a
provider or change the archive policy. `health-scheduler` can opt into the
same dry-run-only lifecycle with pinned manifest inputs; that path is rejected
unless `SCHEDULE_COVERAGE_DRY_RUN=true` and never attaches full-population work
to the canary runner. See
[schedule coverage](docs/schedule-coverage.md) for lease/fencing semantics,
durable dry-run authority state, Doctor readiness, capacity assumptions,
shard-count changes and rollback.

## Scheduler

`health-scheduler` is the composition layer for ticket #4. It pins the signed
Registry `v2026.07.14` ten-canary catalog in `config/registry`, selects reviewed
`operation_id` values from `config/canaries.json`, and invokes only the CLI’s
documented one-shot surface: `datapan verify --ref … --operation … --health
--output … --json`. CLI owns Registry trust, safe parameter generation,
timeouts, request budget, and receipt classification; the scheduler validates
the returned receipt against the pinned entry and invokes the existing
`health-runner` adapter exactly once.

The pinned canary configuration separately records the immutable Registry
Dataset revision, catalog source SHA-256, release tag and manifest SHA-256.
They have distinct meanings: public archive rows use the Dataset revision,
while the source SHA validates the signed catalog input and must never replace
that revision.

Slots are aligned to cadence boundaries and receive deterministic, bounded
jitter. A state file is fsynced before an invocation claims a slot. Restarting
therefore skips an in-flight/overdue slot rather than replaying it; there is no
catch-up burst. Global concurrency is capped at two and a canary cannot overlap
itself. The catalog’s request budget is one, so provider/CLI retries are
intentionally forbidden: a timeout or rate-limit receipt is delivered as-is,
not amplified into more provider traffic. Adapter delivery is also single-shot
because it is not externally idempotent.

For every invocation, the CLI receives `--timeout` exactly equal to the pinned
catalog entry’s `execution.timeout_ceiling_ms`. The scheduler also applies a
deadline of that ceiling plus one second solely to allow the CLI to atomically
write its redacted timeout receipt. If the child still leaves no valid receipt,
the scheduler writes a redacted `indeterminate/timeout` (or
`indeterminate/indeterminate`) receipt from the pinned catalog and pushes it
as a failed external status. It never reads or logs child output, so a missing
receipt cannot expose request data or leave a stale successful public status.

Each probe stages its receipt in a unique, mode-0700 directory below the
configured scheduler state path (the mounted receipt volume in production),
then removes that directory after delivery or failure. The scheduler never
uses the container root `TMPDIR` for receipts. If that mounted boundary is not
writable, it records a bounded redacted scheduler failure without starting the
CLI; it does not weaken the read-only root filesystem or expose filesystem
diagnostics.

Registry가 승인한 operation assertion policy의 정확한 revision 아래에서만 contract,
presence, semantic, freshness를 판정한다. 현재 v1은 contract field vocabulary만
asserted이며, 나머지 차원과 빈 관찰은 실패나 stale로 추론하지 않는다. 고정된 계약,
판정 결과, 안전한 evidence 경계는
[assertion policy compatibility](docs/assertion-policy-compatibility.md)에 설명한다.

공개 어댑터는 Gatus availability와 reviewed diagnosis snapshot을 독립적으로 합성한다.
진단 파일이 없거나 일부 operation이 stale·future·중복·변조된 경우 해당 진단만
`unknown`으로 닫히며 availability는 유지된다. snapshot 생성, atomic update, doctor와
runtime 비배포 경계는 [public diagnosis snapshot](docs/public-diagnosis-snapshot.md)에
정리되어 있다.

Provider credentials are passed only to the CLI child through the explicit
comma-separated `CLI_CREDENTIAL_ENV` variable-name allowlist. Its non-secret
runtime state (for example `DATAPAN_HOME`) is separately allowlisted through
`CLI_RUNTIME_ENV`. Do not include `GATUS_TOKEN` in either list. The adapter
child receives only its Gatus/archive settings; the scheduler never logs CLI or
provider output. A real deployment must mount a pinned `datapan` CLI binary plus
its immutable Registry installation and state directory; this repository does
not deploy or alter `statpan-infra`.

Gatus retains at most 2,016 results per endpoint (seven days at the fastest five-minute tier) and 100 state-change events. Observation volume is `288×A + 144×B + 96×C` results/day for A/B/C canaries. With twenty canaries entirely in one tier, that is 5,760 / 2,880 / 1,920 observations/day; seven-day maxima are 40,320 / 20,160 / 13,440 results. Platform backup, restore, and longer retention are infra-owned under `statpan-infra#472`, not a second application persistence path.
