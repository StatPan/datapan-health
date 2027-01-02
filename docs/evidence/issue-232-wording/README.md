# Issue 232 wording visual fixture

Both HTML files are CI artifacts rendered by tests that execute the actual
`publicStatusPages` template and `buildPublicHTMLDataFreshness` with synthetic
rows. They are not hand-written HTML and not live-server screenshots. No
external requests are made.

- `ci-rendered-before-status.html`: actual main template before this change,
  rendered by CI on the `issue/232-before-artifact` branch.
- `ci-rendered-status.html`: actual PR template after this change, rendered by CI
  on the `issue/232-issue` branch.
- `ci-artifacts.json`: CI run, commit, artifact, and test names for both files.
- `before-390.png`, `after-390.png`: 390px width, 2100px height, full page including service list and footer.
- `before-768.png`, `after-768.png`: 768px width, 2000px height, full page including service list and footer.
- `before-1280.png`, `after-1280.png`: 1280px width, 2000px height, full page including service list and footer.
- `before-1440.png`, `after-1440.png`: 1440px width, 2000px height, full page including service list and footer.
- `visual-proof.json`: dimensions, wording comparison, and unconfirmed note.
