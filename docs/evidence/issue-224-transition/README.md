# Issue 224 visual fixture

These PNGs are static Chrome headless renders of `data-freshness-fixture.html`.
The fixture embeds the exact style block and section markup from
`internal/health/public_status_html.go` and the exact label/detail strings
produced by `buildPublicHTMLDataFreshness`; rows are synthetic illustrative
values. They are not live-server screenshots, because local Go build/test is
prohibited for this session. No external requests are made.

- `data-freshness-390x1000.png`: 390px width, one-column layout, no mid-word wrap.
- `data-freshness-1280x900.png`: 1280px width, full rows visible.
- `visual-proof.json`: machine-readable dimensions, strings, and unconfirmed note.
