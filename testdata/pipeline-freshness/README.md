# Pipeline freshness receipt fixtures

These fixtures are the exact redacted `datapan.pipeline-freshness-receipt.v1`
JSON produced by `scripts/ops/export_pipeline_freshness.py` from
`StatPan/datapan-data` commit `e577af7d5d492053759f109549dce42c38de6c75`.

Generation used synthetic, secret-free inputs only:

- `worker-queue/worker-queue.sqlite` with allowlisted `done` collection rows.
- `weather-projector-runs/apply-20261226T0130Z.json`, matching the actual
  weather projector `apply-<slot>.json` summary schema.
- Existing refine and PG projection receipts under `publish/`.
- Synthetic read-only aggregate results passed through the exporter's
  `read_readonly_aggregates(query_fn=...)` parser.

The fixtures are synthetic test data; they do not claim operational state or
contain credentials, DSN, SQL, bucket URI, or raw rows.

- `fresh.json`: all five domains have recent collection/projection timestamps,
  observed aggregate rows and a current data date.
- `unprojected-rows.json`: projection receipts exist, but aggregate observation
  is absent (`projected_rows_positive: false`, `latest_data_date: null`).
- `missing-projection.json`: aggregate observation exists, but no valid
  projection receipt exists (`last_project_ok_at: null`).

SHA-256:

```text
626734f633c619c00bcf5780b864dbc35e397625ad1dd19296a6e00531fac1a1  fresh.json
8c1dc6f95a478e5dc95a75107c5693fe5b2063ab3333ebe582f9d9d362a7cbce  unprojected-rows.json
5c866732b4de8af7f88473a765bf50c3b1587af28c13d8b628c2a90a10937c5f  missing-projection.json
```
