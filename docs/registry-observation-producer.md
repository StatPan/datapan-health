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

## Dispatch blocker

**Do not dispatch.** The observe-capable `datapan-cli` release is not yet
reviewed and pinned. The candidate's existing generic CLI observation plans do
not authorize these eight operations: the static release-plan keys are not
present, and all eight source-identity counterparts are `not_admitted`
(`request_plan_incomplete`, `runtime_binding_unbound`). The static plan is
separate; it does not admit those generic plans and is not permission to guess
request inputs. The producer fails closed until an immutable observe-capable
CLI binary (v0.1.43) is reviewed and pinned in the existing runtime dependency
lock. On an eligible lock, the workflow provisions
exactly that binary. The earlier non-observe CLI is not a fallback.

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

To verify an already-materialized candidate checkout offline, run:

```sh
go run ./cmd/health-registry-producer --check-candidate --registry-dir /absolute/candidate-checkout
```
