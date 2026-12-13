# Health #33: Registry release-observation producer

This is the Health-owned producer boundary for Registry #592. The dedicated
workflow accepts no dispatch inputs, runs only from `StatPan/datapan-health`
`main`, and skips all reruns. It stages bytes against exactly Registry candidate
`dce8f2c73008fea5500e9604a2a6b39db13aa659`. It is independent of the public
status scheduler, the prior generic freshness jobs, and the runtime image.

The embedded `health-runtime-observation-plan.v1.json` is copied byte-for-byte
from `reports/health-runtime-observation-plan.v1.json` at that commit. The
producer checks its SHA-256, each of the eight one-member digests, the raw
manifest SHA-256, the canonical plan/manifest projection, the selection policy,
the release admission policy, and the full source payload (not the Git LFS
pointer). For the Health receipt, `source_revision` is the candidate checkout
commit; `policy_sha256` is the Registry release-admission policy hash, not the
selection hash. The embedded plan separately binds the selection policy.

## Keyless preflight

The [runtime lock](../config/runtime-dependencies.json) pins the observe-capable
`datapan-cli` **v0.1.44** at source `a0577afc1f863ef4a90b05618782a4f5440c1c98`.
The [workflow](../.github/workflows/registry-observation-producer.yml) checks
public bytes before its only authenticated step. On Linux amd64, use the
materialized candidate above and the release archive already downloaded to
an absolute path. Set `candidate` and `archive` to those paths. No service
key is needed for checkout, build, download, or any of these checks.

```sh
set -eu
stage=$(mktemp -d)
trap 'rm -rf -- "$stage"' EXIT
go build -trimpath -o "$stage/producer" ./cmd/health-registry-producer
env -i "$stage/producer" --check-candidate --registry-dir "$candidate"
env -i "$stage/producer" --check-release
lock=config/runtime-dependencies.json
version=$(jq -er .cli.release "$lock")
sha=$(jq -er .cli.linux_binaries.amd64.archive_sha256 "$lock")
printf '%s  %s\n' "$sha" "$archive" | sha256sum --check --status
tar -xOzf "$archive" "datapan-cli_${version}_linux_amd64/datapan" > "$stage/datapan"
chmod 0500 "$stage/datapan"
env -i "$stage/producer" --check-transport --datapan-cli "$stage/datapan"
```

All three checks are silent on success (exit 0). Stop on any failure.
`--check-release` checks the embedded lock, not a remote tag. Verify the
archive before extraction; `--check-transport` hashes the executable without
running it. These checks prove neither access to the provider nor a live run.
Use the workflow run history, not the pin, to establish whether a run occurred.

## Authentication boundary

Infra verifies the source of the existing Health credential and arranges
its temporary availability **only** to `Attempt bounded observation (requires a reviewed CLI pin)`
through the Actions secret binding `DATAPAN_DATA_GO_KR_SERVICE_KEY` of the
same name. A matching name in another product is not proof of origin. Do not
copy a key across repositories, pass it as a dispatch input, expose it to the
job, checkout, preflight or upload, or put it in a local file or log. Missing
or blank credentials stop the producer before any observation. Preflight
success does not provision a credential or authorize a dispatch.

Coordinate a fresh manual `main` run with Registry so the candidate and
admission window still match. The eight-member static plan is separate from
the generic CLI plans, which remain unadmitted for these counterparts. Do not
substitute generic plans, infer inputs, or fall back to an earlier CLI.

The expected CLI interface is `datapan health observe --plan PATH
--plan-sha256 SHA --shard-index INDEX`. The reviewed CLI must enforce HTTPS,
no redirect or proxy, no retries, exactly the selected member, the reviewed
static request parameters, and provider-semantic success. Its stdout is a
single typed JSON receipt: `schema_version` =
`datapan.health-static-observation.v1`, `plan_sha256`, `shard_index`,
`membership_digest`, `request_started`, `response_observed`, and
`terminal_state`. Only an exact verified receipt and exit zero pass; a 200,
unknown response, extra field, or exit zero alone never passes. CLI stderr is
discarded. The CLI archive and executable are independently checked against
the reviewed lock before the workflow can access a credential. Each worker
rechecks the candidate and executes the verified binary by descriptor, not
by reopening its path. The sole credential is `DATAPAN_DATA_GO_KR_SERVICE_KEY`,
scoped to the observation step and propagated only in child environment, never
through flags or logs.

The existing bounded Health runner isolates each subprocess, passes one typed
shard, and enforces serial execution and a ten-second hard timeout. It waits
one second after each completed shard before starting the next, outside the
per-shard timeout. The overall observation budget is 78 seconds so pacing
does not relax the existing 80-second receipt bound. A private staging directory is
always removed. Only a complete verified run, with each shard inside the
600-second window, can export `runs/<run-id>.json` and all eight
`shards/<index>/receipt.json` files. The aggregate contains the exact SHA-256 of
each shard. The artifact upload runs only on successful export and is scoped to
those producer bytes (default retention). The workflow logs the aggregate
SHA-256 as its export digest. The immutable revision and run/attempt are part of the
artifact name; Registry still needs to independently associate it with its
producer revision, build the outer admission envelope, recheck freshness at
admission time, and admit or reject it. Health does not admit itself or change
prior handoff files. Offline rehearsal is not live evidence.

## Scheduled keyless preflight (not live admission)

`registry-observation-preflight.yml` runs daily at 03:37 UTC or by manual
main dispatch, first attempt only. It builds a separate checker, checks the
same immutable Registry revision and materialized source, manifest, policy,
selection, all eight ordered membership digests and reviewed CLI archive and
binary. The downloaded CLI is hashed, not executed. The checker receives only
six GitHub identity fields, no service key. `credential_unavailable` describes
this deliberately keyless process, not the existence of a repository secret,
a refusal by the provider or the authorization state of an individual service.

The immutable upload `health-registry-preflight-<sha>-<run>-1` contains only
`preflight.json` (`datapan.health-registry-preflight.v1`). Record the Actions
artifact ID and ZIP digest independently of the logged JSON SHA-256. Each
shard has `checked_at` for the completed structural check, `skipped`,
`request_started=false` and `response_observed=false`. A failed input check
fails the job without an artifact. No preflight supplies `observed_at`, proves
provider availability, increments verified coverage, or belongs under the
live `runs/` or `shards/` paths. Do not re-date or promote these bytes.

Live cutover still requires Infra-confirmed authorization and remaining quota
for **all eight** fixed operations, exclusive use and temporary credential
injection in the dedicated manual producer only. This is independent of the
rotating subset. Before dispatch, coordinate a ready Registry admission
consumer: authenticate the producer workflow, commit, run and logged digest,
then admit the original aggregate and eight verified receipts only if each
observation and the producer completion fall in `[admission time − 600s,
admission time]`. No future timestamp, partial set or refreshed copy qualifies.
