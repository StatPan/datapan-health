# Pinned Registry probe catalog

Health vendors the exact `reports/health-probe-catalog.json` bytes from
Registry source `dce8f2c73008fea5500e9604a2a6b39db13aa659`. That source commit
is **not** the CLI's distribution revision. Its catalog and canonical source
blob match the immutable anonymous Hugging Face payload already published by
Registry from `05ec92d8b8e8bf52445d61ac1f84902178e15182`.
[Publication run 49052095039](https://github.com/StatPan/datapan-registry/actions/runs/49052095039)
verified 651 artifacts and recorded the exact source/workflow binding. Health's
runtime lock records the independently read-back distribution pointer:

- HF payload revision and CLI install release tag: `45b9d38ac3ea3ae4168348a7aaeb26db052339e0`.
- HF distribution pointer revision: `9c78ec6904f2687c98fc225b9a1d59101ca3a929`.
- Distribution manifest SHA-256: `01f1ea10bac7341c961a91a67eefbd10e01a01641d50d22ac7c84b1dbcca144e`.
- Published release manifest SHA-256: `f9b055891b37acd9424f328603286a0530cfb88347520a48c76a5e0712226a16`.
- Canonical source SHA-256: `6eb07efbbfa345b0a21ede2ac0a75f3795f8ea3c12781fffc25604d389e719f9`.
- Catalog SHA-256: `cb4c41b7d009f2a2061dc1bbe77ffdfec5e3ab604765f2de193e6272139465c4`.

The two policy v1 → v2 migrations are Registry-reviewed in
[Registry #874](https://github.com/StatPan/datapan-registry/pull/874):

| Health operation | Before | After | Unchanged Gatus key |
| --- | --- | --- | --- |
| `dpr-op-00000004` | Dataset `15001839`, operation `26193`, `http://apis.data.go.kr/B554287/resrceInfoInqireService/getPrvateResrcByProvdServiceInfoInqire` | Same dataset, operation `71297`, native `https://apis.data.go.kr/B554287/resrceInfoInqireService2/getPrvateResrcByProvdServiceInfoInqire2` | `public-data_private-resource-services` |
| `dpr-op-00000007` | KORAD dataset `15004206`, operation `6836`, `http://www.korad.or.kr/openapi/service/weatherMoniterSvc/getWeatherMoniterDataList` (`external_endpoint`) | Official `data.go.kr` gateway dataset `15158782`, operation `69212`, `https://apis.data.go.kr/B553023/weatherMoniterSvc/getWeatherMoniterDataList` (`data_go_kr_gateway`) | `public-data_weather-nearby-realtime` |

This is an explicit route and identity change, not an HTTP redirect, transport
fallback, or claim of upstream endpoint retirement. The ten Health operation
IDs, Gatus mappings, schedules, request budgets and credential policy remain
unchanged. Previous routes, policies and release receipts cannot become current
healthy evidence. SISUL remains on the Registry #724/#727 version 2 gateway.
The legacy Gatus result API carries no catalog or route version. For these two
migrated keys the public legacy projection therefore reports unknown, without
relabeling old rows as v2 or mixing them into incident history. Gatus writes and
keys remain unchanged. Revision-aware readback is a separate runtime gate.

Assertion policy, reference model and release candidate are exact source bytes
from `dce8f2c73008fea5500e9604a2a6b39db13aa659`; the source pin is separate from
published CLI install provenance. The correlation rule and public diagnosis
snapshot pin the new catalog/policy tuple; stale snapshots fail closed. The
redacted API metadata is regenerated from the exact canonical LFS blob and
catalog at the same source revision. The offline diagnostic contract and the
archive/operation denominator fixtures retain their separate historical
sources. No new Registry distribution or Health publication, deployment,
provider entitlement or live Health observation is asserted by this refresh.

## Archive-only historical catalogs

- `archive-history/health-probe-catalog-10f37518.json`: original exact catalog
  SHA-256 `e84f0da2f532a32833def1118a4610bf2322f370783d120b84cf85306d244840`, HF payload `10f375182f992bc700468dd9d6e2930acd3bf8e8`, manifest `0b78c286b8cfa889ddccf51f83a9d8adc4eac8617ea6d9fd2d66d1fcf668281f`.
- `archive-history/health-probe-catalog-247975f0.json`: exact catalog
  SHA-256 `827433dec514fa10ebef780ff611f6314b6e1d7270acde81ce6d60ec7a46e27e`, HF payload `247975f0ba5872cb84d22f007fc4b8a934539b7b`, manifest `c40e661c4e3fa6dd2c9e43f6aca17e9544a09831d83300b624df14d68123d5d2`.
- `archive-history/health-probe-catalog-1715bb67.json`: exact catalog
  SHA-256 `0503ddd9c93c31781c7920ccccdaf55aa5f3ed7e8061cb7dd16f0d8eb95611d2`, HF payload `1715bb67c11f97a601c85b9f2a3c45ff50968224`, manifest `d63b22b378a3af30564fea5f8a39fcd96b2c4b4f76392ec0f7c191652a58d2b5`.
  [Publication run 37231785611](https://github.com/StatPan/datapan-registry/actions/runs/37231785611)
  verified 196 artifacts from source `71bb7628daeed352b7a85cb013bc17e7a9eb7457`.
  Distribution pointer `d7dba637a06e345cba7ae058cba96fe53d3e532b` has SHA-256
  `5d0e6c7a7f2bb4069bf9eb46489764354974ba4ba11eac5943d48b5e552d6dbf`.

`config/archive.json` and compiled archive mapping bind the three complete
historical release tuples. Only asynchronous export admits their observations,
retaining original identity. Canonical CLI #150 and Registry #557 contract
metadata remains historical and distinct from active and input release metadata.

## M003 diagnostic compatibility inputs

`diagnostic-contract-pin.json` pins the exact Registry #566/#567 consumer-proof
inputs merged at Registry commit
`8c5d397f13929ec2b85e63e4ca600887f37929b8`. The vendored schema, mapping,
Health consumer packet, and eleven fixtures live under `diagnostic/`. Their
schema, mapping, and consumer-packet SHA-256 values are respectively:

- `da254b40947462347fcda90fdd7686b6632c76943b438f2046a28f079f33e403`
- `da55d52d2ee1f197969ac63a1d5ab5b98e3b88fd65f90d6a48800d2e3c522d33`
- `e831df46e50107c116132f423525af5b1ea8c9743c014956a2fc3732077db70c`

`diagnostic-test-manifest.json` is a Health-owned, non-self-referential proof
input with SHA-256
`0987b3cb7e9136fa067cef64bec6b5cc3ae4bf2f5bf2694e476bc86dbdc2d56f`.
It pins the exact compatibility test names and the source digests for
`internal/health/diagnostic_test.go` and the preserved v1 compatibility test in
`internal/health/health_test.go`. The receipt generator validates those bytes
and Go test declarations before reporting compatibility.

These files remain offline compatibility inputs while Registry #568 is
pending. They are not a public release, a runtime diagnosis authority, or a
deployment instruction. The compatibility loader rejects any other Registry
revision or artifact digest.
