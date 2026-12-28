# Immutable runtime images

Ticket #7 supplies application-owned OCI artifacts for the runtime request in
`statpan-infra#475` / PR #476. The local release command does not publish an
image, materialize a secret, deploy a Compose project, or enable ingress.
Ticket #66 adds the only repository-owned publisher:
`.github/workflows/publish-runtime-image.yml`.

## Role split

| Infra input | Docker target | Contents | Must not contain |
| --- | --- | --- | --- |
| `DATAPAN_HEALTH_IMAGE` | `runtime` | `/health-runner`, `/health-scheduler`, `/health-public`, `/health-product-delivery` | `/health-archive`, `hf`, Python, Hugging Face dependencies |
| `DATAPAN_HEALTH_ARCHIVE_IMAGE` | `archive` | `/health-archive`, pinned `hf` CLI | Gatus runtime settings or an `HF_TOKEN` value |

`runtime` is a scratch image. `archive` is intentionally separate because
DuckDB's archive compaction library is glibc-targeted and because the publisher
requires the exact `hf` command selected by `internal/archive.HFCLI`. The
archive is batch-only and isolated by infra's separate Compose project; it
cannot join the live Gatus/scheduler network.

Pinned bases and runtime dependency set are recorded in `Dockerfile` and
`docker/hf-requirements.txt`: Go 1.26.12 Alpine for the static live binaries,
Go 1.26.4 Bookworm plus Python 3.13 Bookworm for the archive, and
`huggingface-hub==1.0.0` with its fully version-pinned CLI set. Image labels
record source, revision, and a deterministic release creation time supplied by
the build script.

## Checks

```sh
make test
make quality
make image-smoke
```

`image-smoke` builds both targets, proves all assigned executables start,
starts scheduler readiness without a provider or HF dependency, and asserts the
live filesystem does not contain archive tooling. It also checks the patched Go
and `golang.org/x/text` version floors in Health-owned live binaries; the
separately built CLI is verified against its own lock. It then runs an archive
publish using only the mounted `scripts/testdata/fake-hf` command and the
synthetic `hf-smoke-not-a-secret-7` runtime token. The test checks the fake
upload arguments, emitted archive files, image config/history, and all exported
image layers: that token must not appear in any of them. No network upload or
real Hugging Face credential is used.

Both image smoke and the build-only ARM64 inventory check the **linked**
modules of all eight Health binaries (including the product delivery monitor)
and the bundled CLI. The minimum versions
are Go 1.26.12 on the 1.26 line, `golang.org/x/net` v0.64.0 (CVE-2026-97044
and CVE-2026-97047) and `golang.org/x/text` v0.41.0. Both modules must be
present in the CLI. A passing version gate does not replace a new scan of
the resulting OCI digest.

## Release handoff to infra

Build the target platform as local OCI archives; this command never pushes:

```sh
PLATFORM=linux/arm64 OUTPUT_DIR=dist/images ./scripts/build-release-oci.sh
```

The command first verifies governance files and creates a reproducible
`governance-bundle.tar`. The bundle contains the required legal notices,
component-input manifests, and the resolved Go module inventory; it is a
promotion artifact and is not added to either runtime image. The command emits
`runtime.oci.tar`, `archive.oci.tar`, `governance-bundle.tar`, checksums, and
`infra-image-inputs.env`. The latter contains the exact OCI manifest digests
and the governance-bundle checksum/source revision that an approved release
tool must preserve when it promotes the archives to:

- `ghcr.io/statpan/datapan-health-runtime@sha256:...`
- `ghcr.io/statpan/datapan-health-archive@sha256:...`

The OCI Docker context is the checkout itself, so release refuses tracked,
staged, or non-ignored untracked changes before creating the governance bundle
or an OCI archive. This prevents the revision recorded in the bundle, image
labels, and promotion input from naming bytes other than the bytes built.

Before providing the values to infra, an app owner must verify the promoted
registry digest equals the generated manifest digest, preserve the SHA-256
checksums, source revision, and `governance-bundle.tar` with its
`DATAPAN_HEALTH_GOVERNANCE_BUNDLE_*` binding as release evidence, and fill the prior deployed
pair in the generated rollback fields. Copy the two current and two prior
references into the separate mode-0600 infra role bundles; never place a tag,
`HF_TOKEN`, `GATUS_TOKEN`, or database URL in this repository, image label,
image argument, or release manifest.

## Trusted runtime publication

The manual workflow defaults to **build only** (`publish: false`). Select
`main` and set `source_sha` to the current merged tip; omit `rollback_image`.
The read-only job checks that the dispatch SHA, requested SHA and fetched
`main` agree. It shares the release checks and ARM64 build with the publisher,
but never runs the GHCR login, copy, reconciliation or release-receipt steps.
It does not deploy or grant package write access.

The `datapan-health-runtime-evidence-<source_sha>` artifact contains
`runtime.oci.tar`, `runtime-build-receipt.json`, `infra-image-inputs.env`,
`sha256sums.txt` and `runtime-inventory.json`. The inventory describes linked
packages in the eight Health executables and bundled CLI, not just the source
module graph. Verify the artifact ID and ZIP digest against the Actions API,
then compare the archive SHA-256 and OCI manifest digest with the receipt and
inventory. These are three distinct identities. Package versions are not a
vulnerability scan. This artifact is neither published nor deployable.

### Explicit publication

Only an authorized dispatch with `publish: true` enters the package-writing
job. A full immutable `rollback_image` is mandatory for that job and is checked
before checkout. Callers previously supplying only a SHA and rollback image
must opt in explicitly to publish; otherwise they get build-only evidence.

After the local release checks, the publisher validates the runtime OCI
blob digests, descriptor sizes, ARM64 configuration and exact source label.
It uploads `datapan-health-runtime-build-<source_sha>` before registry login
or publication. This preserves reviewable bytes when registry access fails.
The build artifact contains `runtime-build-receipt.json`,
`infra-image-inputs.env`, `sha256sums.txt` and `runtime.oci.tar`.

Its separate `statpan.datapan-health-runtime-build.v1` receipt declares
`published: false` and `deployment_admissible: false`. It records local build
digests and workflow identity without a successful workflow conclusion or
verified package identity. A failed run can still have a valid build artifact;
this does not satisfy the successful publication or deployment contracts.
The existing successful release artifact below remains separate.

The runtime publisher is manual by design. It accepts only a full lowercase
`source_sha` that is still the exact `main` tip at execution and a declared,
immutable prior runtime image for a future rollback handoff. It checks out that
SHA without persisted credentials, runs the existing functional, quality,
container, archive, governance, and local-OCI release contracts, and produces
the `runtime` target for `linux/arm64` only.

The only registry marker is `sha-<source_sha>`. It is a reconciliation key, not
a deploy reference: an existing marker must resolve to the same locally
generated manifest digest or the job fails. The receipt and every Infra input
use only `ghcr.io/statpan/datapan-health-runtime@sha256:<digest>`. The workflow
then pulls that digest for `linux/arm64` and verifies both architecture and
`org.opencontainers.image.revision` before uploading its secret-free receipt.

The receipt is a short-lived observation, not an admission token: it carries
an RFC3339 `issued_at`, `expires_at`, and a fixed 900-second maximum age. Its
GitHub identity names the exact repository, workflow path/ref, run ID, source
SHA, successful conclusion, and expected artifact name; it also names the
immutable package digest and its local release inputs. An Infra consumer must
independently re-read the GitHub Actions run and workflow blob at the source
SHA, require the exact successful `workflow_dispatch` provenance, query the
single unexpired named artifact and its provider ZIP digest, then download and
validate the artifact bytes before relying on the receipt. It must independently
inspect the GHCR package digest, architecture, and OCI revision label, and must
reject stale, missing, mismatched, edited, or self-authored-only evidence.

That publisher artifact has exactly four members:

- `runtime-release-receipt.json`
- `infra-image-inputs.env`
- `sha256sums.txt`
- `runtime.oci.tar`

`runtime.oci.tar` is the publisher-created `linux/arm64` OCI layout. Its byte
SHA-256 must equal both the `runtime.oci.tar` entry in `sha256sums.txt` and
`local_release.runtime_oci_sha256` in the receipt. This archive SHA is distinct
from the immutable GHCR OCI manifest digest in `package.digest`. The provider
ZIP digest is not self-authored by the publisher: a consumer must obtain it
from GitHub's artifact API while independently validating the exact four-member
ZIP before staging the archive.

The publication job does not start Compose, contact a runtime host, change
DNS/Tunnel/Kong, or perform a runtime deployment. The `rollback_image` input
is a declared handoff field, not evidence that it is current; Infra must
recapture live identity and obtain its own short-lived approval before any
mutation.

For rollback, stop scheduler/archive work and set both current inputs back to
the recorded `*_PREVIOUS` immutable references. PostgreSQL restore is a
separate approved recovery action under infra; image rollback does not alter
the live database.
