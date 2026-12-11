# Next session

## Status

- Status: In review
- Updated: 2026-12-11
- This session: built Raftkeep from a blank repo: Raft (elections, replication, snapshots, membership), the key-value store with locks, leases, fencing and watches, a real HTTP node, the fault-injection harness with Porcupine checks (1,500 fixed seeds, 3,000 histories in CI), the `raftkeep` binary, the WebAssembly browser demo with a consensus explainer, CI, release workflow and docs.
- Next step: Vin reviews and merges the PR, then publishes the first release and deploys the demo (steps below).
- Waiting on Vin: merge the PR; push a `v0.1.0` tag to publish the release; deploy `dist/web` to Cloudflare Pages.

## Before anything

- Read `CLAUDE.md` (safety rules, git identity) and `docs/guarantees.md` (what is promised and tested).
- Commit only as `vincentwesley <221810966+vincentwesley@users.noreply.github.com>`; CI rejects other authors.
- The project's "done when" is met once the PR is merged, the release is published and the demo is live. After that, fix real bugs only.

## How to work here

- `go test -short ./...` for quick checks, `go run ./cmd/raftkeep check` for the full fault-injection suites CI runs, `go run ./cmd/raftkeep sim -seed S` to replay one run with a narration.
- `sh scripts/build-web.sh` builds the demo into `dist/web`; `node scripts/smoke-wasm.mjs` drives it headless.
- The simulator is deterministic: never add wall-clock time or a second random source to `raft`, `kv`, `server` or `sim`.
- Changing the CI suites changes which histories are checked: update the table in README.md and the counts in `web/index.html` if you do.

## Current state

- All tests pass with `-race`. The full suites: 1,500 runs, 3,000 histories, about 355,000 operations, 0 failures.
- Planted bugs used to test the harness (all caught): stale local reads, votes without the log check, ignoring fencing tokens, no deduplication. Commit-by-counting old terms is caught by a unit test only.
- The demo page was tested in a headless DOM (jsdom) and the WebAssembly module in Node; it has not been looked at in a real browser yet.

## Waiting on Vin: exact steps

1. **Merge the PR** after reading it.
2. **Publish the first release** (GitHub Actions builds and uploads the binaries; nothing to install):
   ```sh
   git checkout main && git pull
   git tag v0.1.0
   git push origin v0.1.0
   ```
   The Release workflow runs the checks again, then creates the "Raftkeep v0.1.0" release with Linux, macOS and Windows binaries, `SHA256SUMS` and `raftkeep-web-demo.tar.gz`.
3. **Deploy the demo to Cloudflare Pages** (free plan, Direct Upload, no build step on Cloudflare):
   - Get the files: either download the `raftkeep-web` artifact from the PR's latest CI run, or the `raftkeep-web-demo.tar.gz` file from the release, or run `sh scripts/build-web.sh` locally (needs Go 1.24).
   - Cloudflare dashboard > Workers & Pages > Create > Pages > Upload assets. Project name `raftkeep`. Upload the folder's contents (`index.html`, `app.js`, `style.css`, `wasm_exec.js`, `raftkeep.wasm`, `_headers`).
   - Or from a terminal: `npx wrangler pages deploy dist/web --project-name raftkeep`.
   - Open the `*.pages.dev` address and check that the cluster appears and elects a leader. The `_headers` file sets the CSP; the page needs `'wasm-unsafe-eval'` and nothing from other sites.
4. Optional: add the live demo address to the README.

## Known gaps

- No authentication or TLS on the network service (documented; out of scope for this project).
- Whole-file state rewrites, no learner stage, client deduplication table never trimmed (all in `docs/guarantees.md`).
