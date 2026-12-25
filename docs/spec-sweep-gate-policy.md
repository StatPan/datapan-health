# Spec sweep gate policy

`datapan.health-spec-sweep.v1` evaluates the periodic full-catalog spec sweep
against the judgeable population, not the raw catalog total. The 95% threshold
is unchanged.

## Population states

| State | Definition | Gate numerator | Gate denominator |
| --- | --- | --- | --- |
| Confirmed | Healthy or stalled with declared cadence and confirmed evidence | Included | Included |
| Direct-blocked | Provisional `degraded_not_reprobed` or `spec_broken_unconfirmed` stalled awaiting direct verification | Excluded | Included |
| Provisional estimate | Inferred or fallback-365d provisional outcome | Excluded | Excluded |
| Unregistered/not-target | `no_spec` with zero registered operations and no executable spec | Excluded | Excluded |

- `verdict_counts.unregistered_not_target` is a separate status alongside
  `healthy`, `stalled`, `missing_value`, and `provisional_*`. It is never a
  health verdict and never counted as `missing_value`.
- `missing_value_causes.no_operation_spec` carries the diagnostic count of
  `unregistered_not_target`; the remaining missing-value causes sum to
  `verdict_counts.missing_value`.
- `provisional_estimate` counts inferred/fallback provisional outcomes;
  `direct_blocked` counts degraded/spec-broken unconfirmed stalled outcomes.
  Their sum equals `verdict_counts.provisional_healthy + provisional_stalled`.
- Candidate profiles (`status=candidate`, `sweep_eligibility=excluded_candidate`)
  remain excluded before all counts, gate, queue, and lookup aggregation.

## Gate arithmetic

```
gate_judged_population        = total_datasets - unregistered_not_target - provisional_estimate
gate_confirmed_ratio          = confirmed / gate_judged_population * 100
full_catalog_confirmed_ratio  = confirmed / total_datasets * 100
```

- The gate compares the unrounded confirmed ratio against
  `min_judged_rate_pct` (default `95.00`).
- `gate_judged_population == 0` fails closed; the gate never passes on an empty
  judgeable population.
- `full_catalog_confirmed_ratio` is always reported separately and is never used
  as the gate ratio.
- Existing thresholds and fail-closed conditions remain unchanged: zero retry
  exhausted, zero canary escalated, zero URL defects, zero probe blocked,
  connection failures at most 50, complete pagination/inputs, no failed
  sources, and reconciled verdict/source/provider/queue arithmetic.
- Candidate validation rejects an entry classified as `unregistered_not_target`
  when the pinned inventory reports `operations_count > 0`.

## Dashboard and response fields

The summary exposes `unregistered_not_target`, `provisional_estimate`,
`direct_blocked`, `gate_judged_population`, `gate_confirmed_ratio`, and
`full_catalog_confirmed_ratio`. The generation-stamped `dashboard_aggregate`
carries the same gate population/ratios, reports `confirmed.denominator` as the
gate-judged population, and separates `remaining_work.direct_blocked` from
`remaining_work.provisional_estimate`. The `/datapan/` coverage panel shows the
gate ratio and full-catalog rate together, plus the unregistered and
provisional-estimate counts; it never labels either excluded group as a health
verdict. Legacy persisted summaries without the new fields remain schema-valid
but fail delivery validation and show the unavailable explanation rather than
fabricated figures. The pre-existing fail-closed dashboard rule also applies
when any `missing_value` remains: such a summary can still be judged by the
gate, but dashboard aggregate delivery stays unavailable until unclassified
missing rows are resolved. Lookup requests for IDs absent from the entries
artifact return `missing_value` with `not_in_sweep` (or `sweep_not_loaded` when
entries are unavailable) and make no `no_spec`/unregistered claim; sources
containing only `unregistered_not_target` rows are not counted as failed
sources.

Regression coverage lives in
`internal/health/spec_sweep_policy_test.go`, `spec_sweep_dashboard_test.go`,
and `liveness_dashboard_coverage_test.go`.
