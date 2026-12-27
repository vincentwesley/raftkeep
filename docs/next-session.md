# Next session

## Status

- Status: In review
- Updated: 2026-12-27
- 27 Dec (builder, Inbox 399): with a Windows contrast theme on, the colour key and the tour's progress were gone; redrawn with the theme's own colours at the end of web/style.css. Anything new that is only a background or a shadow needs a line there.
- This session (24 Dec, builder): the three open drafts (#6 leader removal reply, #7 cover and live link, #8 leadership transfer) are now one draft, so Vin merges once. Also (25 Dec): the README opens with the live link, the stage and a picture; the demo site asks browsers to always use HTTPS. Dependabot now follows house's preset (monthly, one group, a week's wait after a release).
- Earlier (23 Dec, builder): leadership transfer (Raft thesis 3.10: `TransferLeadership`, MsgTimeoutNow, `POST /v1/leader`, `raftkeep transfer ID`) and a duplicated-message fault in the simulator; new CI suite seeds 30001-30300 with transfers and duplicates. Full `raftkeep check`: 1,800 runs, 3,600 histories, 426,955 operations, 0 failed. A planted transfer bug failed 8 of 40 seeds. Draft PR stacked on the docs draft (#7). `web/` CI counts still say 1,500 (left to the manager's web/ claim).
- Earlier (23 Dec, manager DevPulse session): the live demo has a picture now: `docs/screenshots/demo-1280.png` (taken from https://raftkeep.pages.dev at 1280 px, node 1 leading term 1), shown in the README, and `.devpulse.json` names it as the DevPulse cover plus the live site (the repo has no GitHub Website field). Cloudflare Pages is set up and `v0.1.0` is tagged, so those steps are done.
- Earlier (22 Dec, manager bug hunt with finecomb): fixed the leader-removal reply in `server.process` (apply committed entries first, then fail what is still pending); `server/server_test.go`. Draft PR from `review/2026-12-22-leader-removal-reply` into main (#6).
- Also (24 Dec, builder): release files are built without a build cache (found by zizmor).
- Next step: Vin merges top of the stack down: the leadership transfer draft (#8) into #7's branch, #7 into #6's branch, then #6.
- Waiting on Vin: those three merges.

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

- All tests pass with `-race`. The full suites: 1,800 runs, 3,600 histories, about 427,000 operations, 0 failures.
- Planted bugs used to test the harness (all caught): stale local reads, votes without the log check, ignoring fencing tokens, no deduplication. Commit-by-counting old terms is caught by a unit test only.
- The demo page was tested in a headless DOM (jsdom, driving the real WebAssembly cluster through the whole tour) and the WebAssembly module in Node; it has not been looked at in a real browser yet, so layout and colours are unchecked by eye.
- Page logic that reads the cluster state lives in `web/explain.js` (pure, tested). `app.js` only draws and forwards clicks. The background-clients switch parks each workload client's next step (`Sim.bgPaused` / `parked`); the CI suites never set it, and the check table is unchanged (1,500 runs, 355,222 operations).

## Waiting on Vin: exact steps

### 1. Merge the PRs

Open https://github.com/vincentwesley/raftkeep/pull/1, read it, and merge it (squash is fine). CI must be green first; it was green on the last push.

Then open https://github.com/vincentwesley/raftkeep/pull/2 (the demo upgrade). After #1 is merged, GitHub retargets it to `main`; if it shows a conflict, ask me to update the branch. Click **Ready for review**, wait for CI to go green, and merge it (squash is fine).

### 2. Put the demo live on Cloudflare Pages (free plan)

Recommended: connect the repo, so Cloudflare rebuilds the demo on every push to `main`. Cloudflare's build image can install any Go version through `GO_VERSION`.

1. Cloudflare dashboard > **Workers & Pages** > **Create** > **Pages** tab > **Connect to Git**.
2. Pick GitHub, and when asked, let the Cloudflare Pages app access the `vincentwesley/raftkeep` repository (only that repository is enough). Select `raftkeep` and click **Begin setup**.
3. Fill in the build settings exactly:
   - Project name: `raftkeep` (the demo will be at `raftkeep.pages.dev` if the name is free)
   - Production branch: `main`
   - Framework preset: `None`
   - Build command: `sh scripts/build-web.sh`
   - Build output directory: `dist/web`
   - Root directory: leave empty
   - Environment variables (expand **Environment variables (advanced)**): add `GO_VERSION` = `1.24.7`
4. Click **Save and Deploy**. The first build takes a minute or two.
5. Open the `*.pages.dev` address. You should see three nodes elect a leader within a few seconds. If the page says it could not load the cluster, open the browser console and send me the error.
6. Optional, to save build minutes: in the project's build settings, set preview deployments to **None**, so only `main` builds.

If you would rather not connect GitHub, use Direct Upload instead:

1. Download the `raftkeep-web` artifact from the latest green CI run on the PR (Checks tab > CI > Summary > Artifacts), and unzip it. Or run `sh scripts/build-web.sh` on your PC (needs Go 1.24), which writes `dist/web`.
2. Cloudflare dashboard > **Workers & Pages** > **Create** > **Pages** tab > **Upload assets**, project name `raftkeep`, then drag in the folder's seven files: `index.html`, `app.js`, `explain.js`, `style.css`, `wasm_exec.js`, `raftkeep.wasm`, `_headers`.
3. Click **Deploy site**. (From a terminal instead: `npx wrangler pages deploy dist/web --project-name raftkeep`.)
4. With Direct Upload, later changes need a new upload.

The `_headers` file sets a strict Content Security Policy. The page needs nothing from other sites; `'wasm-unsafe-eval'` is there only so the browser can run the WebAssembly.

### 3. Publish the first release

After the merge, on your PC:

```sh
git checkout main
git pull
git tag v0.1.0
git push origin v0.1.0
```

The Release workflow then runs the checks again and creates the "Raftkeep v0.1.0" GitHub release with Linux, macOS and Windows binaries, `SHA256SUMS` and `raftkeep-web-demo.tar.gz`. Check it under the repo's **Releases**. Nothing else to set up; it uses GitHub's built-in token.

### 4. Afterwards

Add the live demo address to the top of README.md (or ask me to), and mark the project done.

## Known gaps

- No authentication or TLS on the network service (documented; out of scope for this project).
- Whole-file state rewrites, no learner stage, client deduplication table never trimmed (all in `docs/guarantees.md`).
