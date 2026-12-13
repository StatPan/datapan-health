# Manual ECMWF AIFS index observation

This standalone Actions workflow is independent of the Korea pre-admission list,
Registry admission, the scheduler, and public status. It has no schedule, inputs,
or provider credentials. Only the first attempt of a manual dispatch from `main`
can observe the provider. A receipt is evidence about one index object at one
instant, not proof that a forecast is complete, fresh, published, or usable.

The [committed manifest](../cmd/ecmwf-index-observation/targets.v1.json) contains
only AIFS Single `oper/fc` and AIFS ENS `enfo/ep` at `0p25`, step 360h. The
path follows the official [`ecmwf-opendata` 0.3.34 package](https://pypi.org/project/ecmwf-opendata/0.3.34/):
`urls.py` fixes the ECMWF source, `client.py` defines `HOURLY_PATTERN` and
replaces the data file extension with `.index` in `get_parts`. For `ep`,
`user_to_url` maps interval end steps over 240h to the 360h file. The check
never requests the underlying GRIB object.

The command derives the latest 00Z or 12Z run at least eight hours old. This
buffer allows for publication lag; it is not an ECMWF delivery guarantee. A
404 alone permits one attempt for the preceding 00Z/12Z run of that product.
There are at most four requests per dispatch, with at least one second after
each completed attempt before the next starts. Each attempt has a ten-second
absolute deadline and uses direct HTTPS without redirects, proxies, cookies,
queries, or authentication. Headers are capped at 16 KiB, and at most 256 KiB
plus one overflow-check byte of an HTTP 200 identity-encoded response is read
into memory. Non-200 response bodies are not inspected.

`index_identity_ok` requires readable JSON-line index metadata for the expected
run and product, offsets and lengths with the expected shape, and a 360h end
step. An ENS probability bucket may also contain shorter intervals. The
artifact records only the target URL's SHA-256, observation time in UTC, HTTP
status class, observation class, elapsed milliseconds, product identity, UTC
run, and step, plus an optional fixed validation `reason`. For `unexpected_index`,
the first failing check reports `empty_index`, `row_too_large`, `invalid_row`,
`missing_metadata`, `invalid_byte_range`, `run_mismatch`, `product_mismatch`,
`step_mismatch`, or `horizon_missing`. Existing `unexpected_encoding` and
`response_too_large` receipts report `unsupported_encoding` and `body_too_large`
respectively. Reasons are not provider errors or field values. The artifact uses the repository's default artifact retention and contains
no URLs, headers, response rows, or raw errors. A completed upload means receipts
were written; it does not mean the index check succeeded.

Verify offline with `go test ./cmd/ecmwf-index-observation`; its HTTP behavior
uses fake transports and loopback TLS only.
