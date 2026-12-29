# Independent review CI gate

Health pull requests run three review-gate lanes before the aggregate `go`
check can pass:

| Lane | Purpose | Fail-closed behavior |
| --- | --- | --- |
| `review-gate` | Conformance tests for review requests, the shared verifier, base binding, policy precondition handling, and the CI contract | Any test failure fails the lane |
| `review-gate-base` | Rejects a stale PR base and a head that is not a descendant of the base, then checks canonical policy blob drift separately | Missing commits, missing live refs, unreadable trees/blobs, git errors, or nonzero guard exits fail the lane |
| `review-gate-verify` | Runs the head/base-bound receipt verifier extracted from the PR base commit | Any nonzero verifier exit, including `1` (unobservable) and `3` (rejected), fails the lane |

The aggregate `go` job always runs (`if: always()`) and depends on all of the
above lanes plus `changes`, `governance`, `go-tests`, `docker-smoke`, and
`diagnostics`. On `pull_request` events it requires `review-gate-base` and
`review-gate-verify` to be `success`; outside pull requests those two lanes
must be `skipped`. A failed lane or wrong skip state makes `go` exit nonzero.

## Base binding and policy drift

`review-gate-base` keeps two checks separate:

1. `scripts/check-review-base-binding.sh --base-sha <base> --head-sha <head>
   --base-ref <branch>` verifies that the PR base commit equals the live
   `refs/remotes/origin/<branch>` commit and is an ancestor of the PR head.
   Unreadable or missing refs and commits exit `1`. An unrelated live commit
   that touches no policy file fails this guard even though the canonical
   policy drift guard returns `0`.
2. `scripts/check-stale-base-policy.sh --base-sha <base> --live-base-sha
   <live>` compares the `.gira/config.yaml` and
   `config/independent-review-gate.v1.json` blobs. Before invoking it, the
   workflow step verifies that both commit trees and both mandatory blobs are
   readable, so missing Git objects cannot silently look like unchanged policy.

`scripts/check-stale-base-policy-ci-precondition-test.sh` extracts the actual
workflow step and exercises successful current bases, policy drift, missing
tree objects, and missing mandatory policy files against Git fixtures.

## Trusted verifier execution

`review-gate-verify` runs only on `pull_request` events with `fetch-depth: 0`
and read-only `contents`, `issues`, and `pull-requests` permissions. It does
not execute the verifier from the PR checkout. Instead it runs:

```sh
git show "${BASE_SHA}:scripts/ops/independent_review_gate.py" \
  > "$RUNNER_TEMP/trusted_independent_review_gate.py"
python3 -B "$RUNNER_TEMP/trusted_independent_review_gate.py" verify \
  --pr "${{ github.event.pull_request.number }}" \
  --repo "${{ github.repository }}" \
  --expect-head "${{ github.event.pull_request.head.sha }}"
```

`GH_TOKEN` is supplied only through the step environment. `--expect-head` binds
verification to the workflow event head, so rerunning an old workflow cannot
approve a newer head. The verifier never falls back to the git origin when
`--repo` is absent; explicit `--repo` and `--pr` are always passed here.

Verifier exit codes are:

| Exit | Meaning | CI result |
| --- | --- | --- |
| `0` | Confirmed current independent `GO` receipt | Lane may pass |
| `1` | Unobservable, including missing receipt, stale base/head, or unreadable policy | Lane and aggregate `go` fail |
| `2` | Usage error | Lane and aggregate `go` fail |
| `3` | Rejected, including invalid receipt or blocking finding | Lane and aggregate `go` fail |

## Receipt and rerun procedure

1. Submit the `<!-- gira:independent-review/v1 -->` receipt as a `COMMENTED`
   PR review pinned to the exact reviewed head SHA and matching base SHA.
2. Re-run the failed jobs at the **same head**. Do not push a new head merely
   to clear a receipt failure; moving the head requires a new receipt bound to
   that head.
3. CI rechecks the live base binding on every rerun. If the base branch moved,
   rebase the PR, push the new head, and obtain a new independent receipt.

A controlled workflow rerun is the supported re-evaluation path after posting
a receipt. PR CI does not depend on its own completion to accept the receipt,
and receipt submission does not require changing the reviewed commit.

This workflow records CI rejection. Whether GitHub blocks web merges on the
required `go` check depends on repository protection settings outside this
repository; this change does not modify protection settings or treat a CI
configuration file as proof that web merge enforcement is enabled.

## Upstream source pin

The shared verifier, conformance suite, schema, stale-policy guard, base
binding guard, and base binding test were imported byte-for-byte from the
verified upstream Data main commit
`35fdfdae90cf4b4150623bc50f3dc2c5b2d3f6de` through the earlier part-1 and
part-2 changes. Health adds no validator fork; the pins below are also
asserted by `scripts/review-gate-ci-contract-test.py`.

| File | SHA-256 |
| --- | --- |
| `scripts/ops/independent_review_gate.py` | `16cf63852e9a4a339c25b8b120a1151b7cd3642f2e5bbc0e493820e1696d2969` |
| `scripts/ops/test_independent_review_gate.py` | `e501244793990ad58864ee9d4582897c8291c23e965fe0c35e70f072dc196d7b` |
| `config/independent-review-gate.v1.schema.json` | `74a4eadbab06695502ba6b3fd1e08bb232f91f9b40e42fd6daeabcbe8b409fb3` |
| `scripts/check-stale-base-policy.sh` | `8fe3dfc87df4d986636bdea136dde4a2285c14380cb946c3eaedd9c48bfb11a1` |
| `scripts/check-review-base-binding.sh` | `8a7d74032e67ce126941c9afe53bbb443f315e776c5b89a4cc0ae0e8cd41108a` |
| `scripts/test_review_base_binding.py` | `044ad8752795b2d866b4dbe96fb79e26689972ccf1cf5815d13c9d05be113eca` |

## Observed PR behavior

On Health PR #214, run
`https://github.com/StatPan/datapan-health/actions/runs/52320507788`, head
`b3652bfb2d03f4dff8315c6576a1ef05bd10c1ca` and base
`eba733c8ba9379cd83878f1bd81ee2c4b74f55f2`:

- The first attempt failed `Review gate verify` with exit `1` and
  `recorded_review_absent`; the aggregate `go` check failed.
- After the independent `GO` receipt was posted as a `COMMENTED` review bound
  to that same head and base, the failed jobs were rerun at the same head.
- Attempt 3 passed `Review gate verify` and the aggregate `go` check at the
  same head.

The checked-in contract test proves the workflow's read-only permissions,
trusted base extraction, explicit arguments, event-head binding, aggregate
propagation, and upstream byte pins without contacting GitHub. The conformance
suite proves verifier behavior for exit codes `0`, `1`, `2`, and `3`.
