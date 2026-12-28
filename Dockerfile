# syntax=docker/dockerfile:1.7
# The live target deliberately stays scratch-only. DuckDB's prebuilt archive
# library needs glibc, so only the archive target uses the Debian/Python path.
ARG LIVE_GO_IMAGE=golang:1.26.12-alpine3.24@sha256:331a6c8bb44067c328e5bf9b1dece056b1583432ece8f14fd160166c12fc98ef
ARG ARCHIVE_GO_IMAGE=golang:1.26.4-bookworm@sha256:b305420a68d0f229d91eb3b3ed9e519fcf2cf5461da4bef997bf927e8c0bfd2b
ARG HF_IMAGE=python:3.13-slim-bookworm@sha256:fcbd8dfc2605ba7c2eca646846c5e892b2931e41f6227985154a596f26ab8ed7

FROM --platform=$BUILDPLATFORM ${LIVE_GO_IMAGE} AS live-build
ARG TARGETARCH
ARG VCS_REF=unknown
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
COPY schemas ./schemas

# The live processes must not pull archive's CGO/DuckDB or Python dependency
# graph into their final image.
RUN CGO_ENABLED=0 GOARCH=$TARGETARCH go build -trimpath -buildvcs=false -ldflags='-s -w' -o /health-runner ./cmd/health-runner \
 && CGO_ENABLED=0 GOARCH=$TARGETARCH go build -trimpath -buildvcs=false -ldflags="-s -w -X main.healthBuildRevision=${VCS_REF}" -o /health-scheduler ./cmd/health-scheduler \
 && CGO_ENABLED=0 GOARCH=$TARGETARCH go build -trimpath -buildvcs=false -ldflags="-s -w -X main.healthBuildRevision=${VCS_REF}" -o /health-public ./cmd/health-public \
 && CGO_ENABLED=0 GOARCH=$TARGETARCH go build -trimpath -buildvcs=false -ldflags='-s -w' -o /health-liveness ./cmd/health-liveness \
 && CGO_ENABLED=0 GOARCH=$TARGETARCH go build -trimpath -buildvcs=false -ldflags='-s -w' -o /health-pipeline-gate ./cmd/health-pipeline-gate \
 && CGO_ENABLED=0 GOARCH=$TARGETARCH go build -trimpath -buildvcs=false -ldflags='-s -w' -o /health-gatus-config ./cmd/health-gatus-config \
 && CGO_ENABLED=0 GOARCH=$TARGETARCH go build -trimpath -buildvcs=false -ldflags='-s -w' -o /health-product-delivery ./cmd/health-product-delivery \
 && CGO_ENABLED=0 GOARCH=$TARGETARCH go build -trimpath -buildvcs=false -ldflags='-s -w' -o /health-runtime-dependencies ./cmd/health-runtime-dependencies \
 && CGO_ENABLED=0 go build -trimpath -buildvcs=false -ldflags='-s -w' -o /dependency-installer ./cmd/health-runtime-dependencies \
 && install -d -m 1777 /runtime-tmp

FROM live-build AS runtime-inputs
ARG TARGETARCH
COPY config/runtime-dependencies.json /runtime-dependencies.json
RUN /dependency-installer -lock /runtime-dependencies.json -arch "$TARGETARCH" -directory /runtime-cli

FROM ${ARCHIVE_GO_IMAGE} AS archive-build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
COPY schemas ./schemas
RUN CGO_ENABLED=1 go build -trimpath -buildvcs=false -ldflags='-s -w' -o /health-archive ./cmd/health-archive

FROM scratch AS runtime
ARG VCS_REF=unknown
ARG CREATED=1970-01-01T00:00:00Z
LABEL org.opencontainers.image.title="Datapan Health runtime" \
      org.opencontainers.image.description="Runner, scheduler, public status adapter, and product delivery monitor; no archive or Hugging Face tooling" \
      org.opencontainers.image.source="https://github.com/StatPan/datapan-health" \
      org.opencontainers.image.revision="${VCS_REF}" \
      org.opencontainers.image.created="${CREATED}"
COPY --from=live-build /health-runner /health-runner
COPY --from=live-build /health-scheduler /health-scheduler
COPY --from=live-build /health-public /health-public
COPY --from=live-build /health-liveness /health-liveness
COPY --from=live-build /health-pipeline-gate /health-pipeline-gate
COPY --from=live-build /health-gatus-config /health-gatus-config
COPY --from=live-build /health-product-delivery /health-product-delivery
COPY --from=live-build /health-runtime-dependencies /health-runtime-dependencies
COPY --from=runtime-inputs /runtime-cli /opt/datapan-cli
COPY config /opt/datapan-health/config
ENV DATAPAN_BIN=/opt/datapan-cli/datapan \
    HEALTH_RUNNER_BIN=/health-runner \
    CANARY_CONFIG=/opt/datapan-health/config/canaries.json \
    LIVENESS_TARGETS=/opt/datapan-health/config/liveness-targets.v1.json \
    REGISTRY_API_METADATA=/opt/datapan-health/config/registry/api-metadata.v1.json \
    REGISTRY_API_METADATA_PIN=/opt/datapan-health/config/registry/api-metadata-source-pin.v1.json \
    HEALTH_SELF_READINESS_URL=http://scheduler:8081/status \
    ASSERTION_POLICY_PIN=/opt/datapan-health/config/registry/assertion-policy-contract-pin.json \
    RUNTIME_DEPENDENCY_LOCK=/opt/datapan-health/config/runtime-dependencies.json
WORKDIR /opt/datapan-cli
# The image-owned static CLI performs HTTPS provider probes.
COPY --from=live-build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=live-build --chmod=1777 /runtime-tmp /tmp
ENTRYPOINT ["/health-runner"]

FROM ${HF_IMAGE} AS archive
ARG VCS_REF=unknown
ARG CREATED=1970-01-01T00:00:00Z
ENV PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PIP_NO_CACHE_DIR=1 \
    PYTHONDONTWRITEBYTECODE=1
COPY docker/hf-requirements.txt /tmp/hf-requirements.txt
RUN python -m pip install --requirement /tmp/hf-requirements.txt \
 && rm -f /tmp/hf-requirements.txt \
 && command -v hf >/dev/null
LABEL org.opencontainers.image.title="Datapan Health archive" \
      org.opencontainers.image.description="Asynchronous health archive with Hugging Face CLI; never a live runtime role" \
      org.opencontainers.image.source="https://github.com/StatPan/datapan-health" \
      org.opencontainers.image.revision="${VCS_REF}" \
      org.opencontainers.image.created="${CREATED}"
COPY --from=archive-build /health-archive /health-archive
ENTRYPOINT ["/health-archive"]

# Existing local Compose builds intentionally use Docker's default target for
# the live runner/scheduler profile. Keep it role-correct after the archive
# target above.
FROM runtime AS default
