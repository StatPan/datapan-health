# Issue 232 wording visual fixture

These files are static Chrome headless renders of `before.html` and `after.html`.
The fixtures embed the exact style block and status section markup from
`internal/health/public_status_html.go` and the exact label/detail strings
produced by `buildPublicHTMLDataFreshness`; rows are synthetic illustrative
values. They are not live-server screenshots because local Go build/test is
prohibited in this session. No external requests are made.

- `before-390.png`, `after-390.png`: 390px width, one-column layout, full page including footer.
- `before-768.png`, `after-768.png`: 768px width, full page including footer.
- `before-1440.png`, `after-1440.png`: 1440px width, single centered column, full page including footer.
- `visual-proof.json`: dimensions, wording comparison, and unconfirmed note.
