#!/bin/sh
set -eu

root=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)
runtime_image=${RUNTIME_IMAGE:-datapan-health-runtime:test}
archive_image=${ARCHIVE_IMAGE:-datapan-health-archive:test}
synthetic_token=hf-smoke-not-a-secret-7
work=$(mktemp -d)
scheduler_id=

cleanup() {
  if [ -n "$scheduler_id" ]; then docker rm -f "$scheduler_id" >/dev/null 2>&1 || true; fi
  if [ -d "$work" ]; then
    docker run --rm --entrypoint /bin/sh -v "$work:/work" "$archive_image" -c 'rm -rf /work/archive /work/hf-args' >/dev/null 2>&1 || true
  fi
  rm -rf "$work"
}
trap cleanup EXIT INT TERM

docker run --rm --entrypoint /health-runner "$runtime_image" -h >/dev/null
docker run --rm --entrypoint /health-public "$runtime_image" -h >/dev/null
docker run --rm --entrypoint /health-archive "$archive_image" -h >/dev/null
docker run --rm --entrypoint hf "$archive_image" --help >/dev/null
"$root/scripts/verify-runtime-dependencies.sh" "$runtime_image"

# Live inventory includes the reviewed minimal CLI bundle and verifier.
runtime_container=$(docker create "$runtime_image")
docker export "$runtime_container" > "$work/runtime.tar"
docker rm "$runtime_container" >/dev/null
# Check the embedded versions in Health-owned binaries, not the prebuilt CLI.
# Preserve the patched baseline selected for StatPan/statpan-infra#1790.
for binary in health-runner health-scheduler health-public health-liveness health-gatus-config health-runtime-dependencies; do
  tar -xOf "$work/runtime.tar" "$binary" > "$work/$binary"
  build_info=$(go version -m -json "$work/$binary")
  if ! printf '%s\n' "$build_info" | jq -e '
    (.GoVersion | test("^go1\\.26\\.[0-9]+$") and (split(".")[2] | tonumber >= 12))
    and all(.Deps[]? | select(.Path == "golang.org/x/text");
      (.Replace == null) and
      (.Version | test("^v0\\.[0-9]+\\.[0-9]+$") and (split(".")[1] | tonumber >= 41)))
  ' >/dev/null; then
    echo "$binary: expected Go 1.26.12 or newer on the 1.26 line and, if linked, unmodified x/text v0.41.0 or newer" >&2
    printf '%s\n' "$build_info" >&2
    exit 1
  fi
done
tar -tf "$work/runtime.tar" | grep -qx 'opt/datapan-cli/datapan'
if tar -tf "$work/runtime.tar" | grep -Eq '^opt/datapan-cli/\.datapan/data-go-kr\.registry\.json$'; then
  echo "canonical source snapshot must not enter the live image" >&2
  exit 1
fi
if tar -tf "$work/runtime.tar" | grep -Eq '(^|/)health-archive$|(^|/)hf$'; then
  echo "archive publication tooling leaked into the live image" >&2
  exit 1
fi

# An explicit empty manifest disables liveness probes even before readiness.
# Network isolation independently prevents any provider or publication calls.
printf '%s\n' '{"schema_version":"datapan.health-liveness-targets.v1","targets":[]}' > "$work/liveness.json"
scheduler_id=$(docker run -d --network none --entrypoint /health-scheduler \
  -e CANARY_CONFIG=/config/canaries.json \
  -e SCHEDULER_STATE=/data/scheduler-state.json \
  -e LIVENESS_TARGETS=/fixture/liveness.json \
  -v "$root/config:/config:ro" \
  -v "$work/liveness.json:/fixture/liveness.json:ro" \
  "$runtime_image")
# The archive image already contains Python; share only the isolated network
# namespace, without publishing a host port or using proxy configuration.
docker run --rm --network "container:$scheduler_id" --entrypoint python "$archive_image" -I -c '
import time
import urllib.error
import urllib.request

opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
for attempt in range(20):
    try:
        with opener.open("http://127.0.0.1:8081/live", timeout=1) as response:
            if response.status != 200:
                raise RuntimeError("unexpected live status")
        break
    except (OSError, urllib.error.URLError):
        time.sleep(1)
else:
    raise SystemExit("scheduler live endpoint unavailable")

try:
    with opener.open("http://127.0.0.1:8081/ready", timeout=1) as response:
        raise SystemExit("scheduler unexpectedly returned readiness status %s" % response.status)
except urllib.error.HTTPError as error:
    if error.code != 503:
        raise SystemExit("unexpected readiness status %s" % error.code)
'
docker rm -f "$scheduler_id" >/dev/null
scheduler_id=

# Use an unmodified real CLI producer fixture for the active Registry release;
# schema fixtures carry synthetic pins and are not export provenance evidence.
jq -c . "$root/testdata/receipts/cli-catalog/v0.1.40-sisul-gateway-candidate.json" > "$work/receipts.jsonl"
docker run --rm \
  -e "HF_TOKEN=$synthetic_token" \
  -e "PATH=/tmp/fake:/usr/local/bin:/usr/bin:/bin" \
  -e HF_SMOKE_OUTPUT=/work/hf-args \
  -v "$root/config:/config:ro" \
  -v "$root/dataset-card:/dataset-card:ro" \
  -v "$root/testdata:/fixtures:ro" \
  -v "$root/scripts/testdata/fake-hf:/tmp/fake/hf:ro" \
  -v "$work:/work" \
  "$archive_image" \
  -input /work/receipts.jsonl -output /work/archive \
  -config /config/archive.json -canaries /config/canaries.json \
  -dataset-card /dataset-card/README.md -publish
test -s "$work/hf-args"
if docker run --rm --entrypoint /bin/sh -v "$work:/work" "$archive_image" -c "grep -R -F '$synthetic_token' /work >/dev/null 2>&1"; then
  echo "synthetic token was emitted by archive output" >&2
  exit 1
fi

# Inspect config, history, and every uncompressed image layer. The synthetic
# token only crossed the docker run environment and must not be baked anywhere.
if docker image inspect "$archive_image" | grep -F "$synthetic_token" >/dev/null \
  || docker history --no-trunc "$archive_image" | grep -F "$synthetic_token" >/dev/null; then
  echo "synthetic token was baked into archive metadata" >&2
  exit 1
fi
docker image save "$archive_image" -o "$work/archive-image.tar"
for layer in $(tar -tf "$work/archive-image.tar" | grep '/layer.tar$'); do
  if tar -xOf "$work/archive-image.tar" "$layer" | grep -a -F "$synthetic_token" >/dev/null; then
    echo "synthetic token was baked into an archive layer" >&2
    exit 1
  fi
done
