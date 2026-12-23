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
- 머지 전 원본 작업 트리 밖의 깨끗한 독립 전체 clone 루트(`--workdir`, 수정·스테이징·미추적 파일 없음, shallow clone·`objects/info/alternates` 등으로 객체를 빌린 clone·상속 Git 환경 재지정 거부)에서 `scripts/request-astra-review.sh request --ticket <이슈 번호> --workdir <격리 clone 루트> ...`로 로컬 격리 Gira 리뷰어 프로세스(`gira run start --role reviewer`)를 실행한다. `--ticket`은 생략하거나 PR 번호로 대체하지 않으며, 스크립트는 원본 작업 트리·원본 Git 메타데이터를 공유하는 linked worktree와 하위 디렉터리를 거부하고, clone 상태 확인 명령이나 객체 alternate·shallow 여부를 확인할 수 없으면 fail-closed로 중단한다. 실행 전 `gh pr view`로 원격 PR을 해석해 clone HEAD가 원격 PR head와 정확히 같은지 확인하고, Gira `--dry-run --json` 매니페스트의 `run_id`·`work_dir`(정규 격리 clone 경로)·`repo`·`ticket`·`role`·`pull_request`·`head_sha`·`base_sha`/`base_ref`를 요청값·해석된 PR과 대조해 모두 일치할 때만 `--apply --exec`한다. 리뷰어는 로컬 실행 결과에 증거만 반환하며 PR 리뷰/코멘트 게시·커밋·푸시 등 저장소/원격 변경을 하지 않는다. 신뢰된 기록자는 별도로 `gira run receipt`(dry-run 후 apply)를 사용해 영수증을 게시한다. 전송 완료(`REQUEST_SENT`)나 실행 완료(`completed`/`RESULT_RECEIVED`)는 승인이 아니다.
- `scripts/request-astra-review.sh verify`는 머지 전 저장소 사전 점검(precheck)·second line of defense일 뿐 최종 머지 게이트가 아니다. 이 precheck는 base 커밋의 `config/independent-review-gate.v1.json` 정책(없거나 읽을 수 없으면 fail-closed, 종료 코드 `1`)·원격 `head`/`base`에 결속되고 이전 차단 사항이 해소된 `<!-- gira:independent-review/v1 -->` PR review(`COMMENTED`) 영수증이 `APPROVED`(종료 코드 `0`)가 아니면 머지를 중단한다. 권위 있는 머지 판정과 차단은 Gira가 PR base 커밋 정책(`finish_review_policy: required_or_recorded_independent`와 gate 파일)을 읽어 수행하는 `gira ticket finish`가 담당한다. 머지 직전 precheck `scripts/request-astra-review.sh verify --pr <PR> --head <HEAD>` 통과 후 `gira ticket finish <TICKET> --repo OWNER/REPO --expect-head <HEAD> --dry-run`을 통과해야 하며, 그 다음 같은 `--expect-head`로 `gira ticket finish ... --apply`만 실행한다. verify precheck 통과만으로 머지하지 않으며 `gh pr merge`를 직접 호출하지 않는다. 영수증 계약은 Gira `docs/finish-review-policy.md` 하나만 따른다: Health는 표준 Gira v1 필드만 검증하고 추가 필수 필드를 만들지 않으며, 파일·테스트 모드 우회로 없이 원격 `gh api` 관측만 사용한다. 실패 이유는 Gira와 동일한 `review_required_but_absent`·`review_policy_stale_base`·`review_policy_invalid`·`review_policy_not_configured`를 보존한다. 독립성은 계정 분리가 아니라 에이전트·프로세스 실행 단위(`reviewer`와 `implementer`의 실행 ID·`run_ref` 분리)로 기록하며, `allowed_recorders`는 위생 검사일 뿐 독립성 증명이 아니다. 각 수용 조건의 실제 동작 관측 증거(수용 조건·명령/입력·관측 출력 원문·충족 여부·실행 환경 `live`/`substitute`와 대체 시 `substitute_scope`, 반증 관측)는 영수증 필드가 아니라 별도 QA 요구사항으로 PR에 기록하고, 영수증의 검사 가능한 https `evidence_refs`에서 연결한다. 코드 리뷰 소견은 통과 근거가 아니며, 하나라도 미충족이거나 증거가 비면 `CHANGES_REQUIRED`(종료 코드 `3`)로 차단한다.
- 머지 게이트는 GitHub 브랜치 보호가 아니라 `gira`의 `finish_review_policy: required_or_recorded_independent`와 PR base 커밋의 `config/independent-review-gate.v1.json`이며, `gira ticket finish`가 이를 읽어 영수증 없는 PR을 차단한다.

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
