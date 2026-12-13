These unmodified redacted receipts were produced by actual locally built CLI candidate source 7758eb2647ecfd44e0aa10feba10b9e5f80120ee, labeled v0.1.40, against loopback-only responses in a network-disabled container. The CLI candidate is not a published release. The locally assembled health_catalog_only QA input contains exact anonymous immutable readback bytes from genuinely published Registry payload 1715bb67c11f97a601c85b9f2a3c45ff50968224, manifest SHA256 d63b22b378a3af30564fea5f8a39fcd96b2c4b4f76392ec0f7c191652a58d2b5 and catalog SHA256 0503ddd9c93c31781c7920ccccdaf55aa5f3ed7e8061cb7dd16f0d8eb95611d2. Publication run37231785611 verified all196 artifacts. The canonical Registry digest was independently checked before assembling the QA provenance; this is not proof of a published CLI archive or a deployed production bundle.

v0.1.40-candidate.json is the first canary receipt. v0.1.40-sisul-gateway-candidate.json preserves the actual policy-version2 receipt for SISUL dataset15158559. No operational credential or response row is included. Recorded timestamps are unchanged; admission regressions use each receipt timestamp as their fixed reference time. Previous version/API/revision substitutions must be rejected.

The `v0.1.40-registry-45b9d38a-opNN.json` files are unmodified redacted receipts
from the pinned v0.1.40 **source** (`2c6e9842c1b50c901a2361b03dfa445923a13528`),
compiled as a local Go test with the release version stamped. The CLI consumed
the exact catalog and release manifest from the published payload
`45b9d38ac3ea3ae4168348a7aaeb26db052339e0` (see Registry provenance). Its
injected in-process HTTP transport received one request per canary and checked
the exact scheme, host and path before returning a synthetic empty success.
No external connection or operational credential was used. These fixtures do
not claim that the release binary or any provider was contacted. The two older
candidate receipts above remain unchanged historical evidence.
