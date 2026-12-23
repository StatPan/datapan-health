# Repository Instructions

## Purpose and source of truth (Datapan Core)

**Core objective** (statpan_docs `projects/datapan/STRATEGY_CONTROL.md`):
공공데이터 전반을 파악하고, 필요한 데이터를 지속적으로 확보·갱신·검증하여 여러 사업에서 재사용할 수 있게 유지·공급한다.
This repo is one part of the Datapan Core product (Registry, Data, CLI, Health, Web, Infra). The product is a maintainable public-data foundation, not a single business model, procurement product, or sample cohort.

**Read order for agents** (private repo `StatPan/statpan_docs`, read `origin/main`, not a stale local checkout; reviewed at `578aebc`, 2026-10-17):
1. `projects/datapan/README.md` — source precedence.
2. `projects/datapan/REPO_CONTRACTS.md` — this repo's goal and standing feature IDs (see "Repository development goals" and its own section).
3. `projects/datapan/PM_DECISION_POLICY.md` — how requirements become Goals/issues; acceptance and escalation.
4. `projects/datapan/core/OPERATING_MODEL.md` — production vs delivery, reuse/isolation, cost, CTR/NFR/FLEX requirements.
Precedence: accepted strategy > REPO_CONTRACTS > OPERATING_MODEL > business/ research (hypotheses, not decisions) > historical docs. Implementation truth is default-branch code/tests; operational claims need dated runtime evidence; execution state lives in GitHub Goals/issues/PRs.

**Principles that bind every change**
- Production, publication, delivery, consumer receipt and customer acceptance are separate facts. Never report one as another.
- Failed/partial/unknown/not-measured are distinct states; unmeasured cost or coverage is not zero or complete. A failed refresh must not overwrite the last good version.
- Identity, provenance, observation time, and rights stay explicit. Name similarity or model inference alone is not a fact.
- Open/DIY local use stays genuinely useful; do not weaken it to push paid use. Paid value = recurring responsibility (collect, validate, refresh, source-change response, history/recovery, delivery).
- Customer-private/specific work is isolated from shared Core; reuse needs named evidence, rights, and bounded maintenance cost.
- Do not adopt a business model, price, offer, or market from an engineering ticket. Business research is not a decision; a Core release does not prove demand.
- Opening an issue/PR does not mean it is approved or prioritized. Deployment, publication, commercial activation, secrets, and ownership changes need their own explicit approval.
- Record gaps honestly: when code, docs, or runtime disagree, open/refresh an issue rather than silently changing one side.

**Health-specific purpose and boundaries**
Read `projects/datapan/REPO_CONTRACTS.md` directly with `git -C /home/statpan/workspace/statpan_docs show origin/main:projects/datapan/REPO_CONTRACTS.md`; the local `statpan_docs` checkout is stale and dirty and must remain read-only (no checkout or modification). Health's goal is operational visibility through reviewed, scoped observations and status/diagnosis contracts, not ownership of upstream calls, provider credentials, data production, or delivery acceptance. HEALTH-01 covers reviewed Registry-pinned observation scheduling and redacted receipt intake; HEALTH-02 covers observation history, incident lifecycle, silence/staleness detection, and recovery; HEALTH-03 covers bounded policy-bound diagnosis and safe next actions; HEALTH-04 covers public-safe status API/presentation that keeps owned-service status and external-dependency observations separate. The repository is complete only when those declared capabilities have their corresponding bounded contracts, evidence, and tests/runtime acceptance as stated by the source-of-truth contract and current GitHub issue/PR acceptance criteria.

Health must preserve the boundary that upstream/source state is not Datapan service state and neither is data freshness or delivery evidence; an execution stopping or going silent must itself be detectable, and unknown or stale evidence must remain explicit. Infra owns deployment, effective runtime, credential delivery, and recovery; this repository must not imply or take those responsibilities. Verify current work status in GitHub, for example with `gh issue list --repo StatPan/datapan-health --state open`, and consult the relevant issue and PR acceptance criteria. `main ≠ deployed`: when authorized, verify the public status at `https://status.statpan.com/datapan/` and obtain dated evidence of the effective deployed image revision from the infra-owned runtime or its operational records; compare that revision with the relevant source commit rather than assuming the public UI reflects `main`. If evidence is unavailable or stale, report it as unknown and coordinate with Infra; do not infer deployment or recovery from a successful HTTP response alone.

- GitHub issues and pull requests are the execution source of truth.
- Run `gira guide agent` before issue work and use the Gira ticket lifecycle with dry-runs before mutations.
- Keep public status output redacted: never expose credentials, full query URLs, or response rows.
- Keep the public UI as a familiar one-column vertical status list backed by pinned upstream Gatus.
- Do not deploy or modify `statpan-infra` from this repository.
- Before merge, run functional, code-quality, container, and mobile/desktop visual checks.
- Record current-HEAD source review and the required QA evidence on the PR before `gira ticket finish`; resolve outstanding review findings first.
- 머지 전 저장소 안에서 별도 리뷰어 프로세스(`scripts/request-astra-review.sh request` → `gira run start --role reviewer`)를 실행한다. 전송 완료(`REQUEST_SENT`)나 실행 완료(`completed`/`RESULT_RECEIVED`)는 승인이 아니다.
- 머지 게이트는 `scripts/request-astra-review.sh verify`만 사용하며, base 커밋의 `config/independent-review-gate.v1.json` 정책(없거나 읽을 수 없으면 fail-closed, 종료 코드 `1`)·원격 `head`/`base`에 결속되고 이전 차단 사항이 해소된 `<!-- gira:independent-review/v1 -->` PR review(`COMMENTED`) 영수증이 `APPROVED`(종료 코드 `0`)가 아니면 머지하지 않는다. 머지 직전 `scripts/request-astra-review.sh merge`로 재검증하고 검증한 `head` 커밋에 고정(`--match-head-commit`)한다. 독립성은 계정 분리가 아니라 에이전트·프로세스 실행 단위(`reviewer`와 `implementer`의 실행 ID·`run_ref` 분리)로 기록하며, `allowed_recorders`는 위생 검사일 뿐 독립성 증명이 아니다. 통과(`GO`)는 코드 리뷰 소견이 아니라 **모든 수용 조건이 실제 동작 관측으로 충족됐을 때만** 인정한다: `acceptance_checks[]`(수용 조건·명령/입력·관측 출력 원문·충족 여부·실행 환경 `live`/`substitute`, 대체면 `substitute_scope` 명시)가 모두 `met: true`이고 `falsification`(틀렸을 때 보일 징후·실제 관측)이 있어야 하며, 하나라도 미충족이거나 증거가 비면 `CHANGES_REQUIRED`(종료 코드 `3`)로 차단한다. 코드 소견은 `code_notes`에 별도로 적되 통과 근거로 쓰지 않는다.
- 머지 게이트는 GitHub 브랜치 보호가 아니라 `gira`의 `finish_review_policy: required_or_recorded_independent`와 PR base 커밋의 `config/independent-review-gate.v1.json`이다. `gira ticket finish`가 base 커밋 정책을 읽어 영수증 없는 PR을 차단한다.

## Agent runbook
- One issue, one branch, and one explicitly stated scope per change; keep unrelated work out.
- Run `make test` directly; if it is long, run it in the background and record the result in the PR body.
- Run relevant quality, container, and visual checks before review, as required by the change.
- Do not make unauthorized live calls, deployments, secret changes, or infrastructure changes; infra work uses a `statpan-infra` operational packet.
- Delegate only a bounded issue packet with paths, acceptance criteria, and prohibited actions.
- Record evidence as `[command / exit code / actual output / interpretation / unconfirmed]`.
- Never shorten hashes in evidence; preserve complete SHA values.
- H1/MVP: scoped observation and diagnosis with correct unknown/stale handling and redaction.
- H2/Beta: approved runtime and canary observation with bounded live receipt admission.
- H3/v1: budgeted observation expansion, recovery operations, and explicit unobserved coverage.
