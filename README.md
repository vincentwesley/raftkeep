# Raftkeep

A small replicated key-value store and lock service, in the spirit of etcd, built from scratch on the Raft consensus algorithm. Three or more nodes keep the same data; any minority can crash or be cut off and the rest keep working, and no client ever sees an answer that could not have happened in one consistent order.

**Live:** https://raftkeep.pages.dev · **Stage:** finished; only real bugs get fixed

![The browser demo: node 1 leads term 1 while the guided tour's first step, Watch the first election, has just passed](docs/screenshots/demo-1280.png)

- **Raft from the paper:** leader election with pre-vote and check quorum, log replication, snapshots, single-server membership changes, and leadership transfer (`raftkeep transfer ID`).
- **Key-value store:** get, put, delete, compare-and-swap, prefix ranges, revisions, exactly-once retries.
- **Locks with leases and fencing tokens**, session-bound keys, and **watches** that never skip or repeat an event.
- **Fault-injection harness:** a deterministic in-process network that crashes nodes, splits the network, loses and duplicates messages and hands leadership around, with every history checked for linearizability by [Porcupine](https://github.com/anishathalye/porcupine).
- **Browser demo:** the same code compiled to WebAssembly. An eight-step guided tour for newcomers, a live picture of elections (with each node's election timer), the nodes' logs side by side, and buttons to crash nodes, split the network, send requests and check the result yourself.

Developed and owned by Vin, Vin's Atelier.

## The check CI runs

Every push runs 1,800 simulated clusters with fixed seeds (so every run checks the same histories) and publishes the table on the workflow summary:

| Suite | Seeds | Histories checked |
|---|---|---|
| 3 nodes, crashes, partitions, message loss | 1 to 1000 | 2,000 |
| 5 nodes, crashes, partitions, message loss | 10001 to 10200 | 400 |
| 3 to 5 nodes, plus membership changes | 20001 to 20300 | 600 |
| 3 to 5 nodes, membership changes, leadership transfers, duplicated messages | 30001 to 30300 | 600 |

Each run checks a key-value history and a lock history with Porcupine (about 427,000 operations in all), plus election safety, state machine safety, watch order, replica convergence and liveness after healing. It takes well under a minute. Several deliberately planted bugs (stale local reads, votes without the log check, ignored fencing tokens, no deduplication, transfer votes without the log check) are each caught; see [docs/guarantees.md](docs/guarantees.md).

## Try it

You need Go 1.24 or newer.

```sh
go run ./cmd/raftkeep check                 # the same suites CI runs
go run ./cmd/raftkeep sim -seed 3           # narrate one simulated run
go build -o raftkeep ./cmd/raftkeep

./raftkeep local                            # three nodes on 127.0.0.1:7001-7003, data in ./raftkeep-data
./raftkeep put colour green                 # in another terminal
./raftkeep get colour
./raftkeep status
./raftkeep watch col                        # stream changes under a prefix
./raftkeep session-new -ttl 10s             # then: lock NAME SESSION, put-fenced KEY VALUE NAME TOKEN
```

Run nodes as separate processes with `raftkeep serve -id 1 -peers 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003 -data ./n1` (and the same for 2 and 3). Add a fourth with `serve -id 4 ... -join` and `raftkeep members add 4 127.0.0.1:7004`. `raftkeep help` lists every command.

### The browser demo

The same code, compiled to WebAssembly: https://raftkeep.pages.dev.

```sh
sh scripts/build-web.sh                     # writes dist/web
cd dist/web && python3 -m http.server 8000  # then open http://localhost:8000
```

`dist/web` is a plain static site (HTML, CSS, JavaScript and a 4 MB WebAssembly file) with a strict Content Security Policy in `_headers`, ready for Cloudflare Pages.

The page draws what the real cluster reports; nothing on it is a canned animation. `web/explain.js` turns the cluster state into the plain-language status line, the side-by-side log view and the guided tour's checks. `node --test web/explain.test.js` tests it, and `node scripts/smoke-wasm.mjs` walks the whole tour against the WebAssembly cluster (both run in CI).

## Guarantees and limits

The short version: linearizable reads and writes, exactly-once retries, safe locks through fencing tokens, gap-free watches, as long as a majority of voters is up and disks keep what was synced. The full list, with what is tested and what is not, is in [docs/guarantees.md](docs/guarantees.md).

This is a learning project, not a production database:

- **No authentication and no TLS.** Only run nodes on loopback or a private network you trust.
- Each node rewrites its whole state file on every change.
- New members join straight away as voters (no learner stage).

## Layout

| Path | What |
|---|---|
| `raft/` | The Raft state machine: deterministic, no goroutines, no I/O. |
| `kv/` | The replicated store: keys, revisions, sessions, locks, events, snapshots. |
| `server/` | Glue between Raft and the store: proposals, replies, lease expiry, watches. |
| `sim/` | The deterministic network simulator, workloads, invariants, CI suites and the demo API. |
| `check/` | Porcupine models for the key-value and lock histories. |
| `netnode/`, `filestore/` | The real node over HTTP and its on-disk state. |
| `cmd/raftkeep/` | The command-line tool and release binary. |
| `cmd/wasm/`, `web/` | The browser demo. |

## Network calls and secrets

The tool makes network calls only between the nodes and clients you configure. The browser demo makes no requests after loading and stores nothing. No secrets, API keys or accounts are needed.

## Licence

MIT, see [LICENSE](LICENSE). Third-party code and its licences are listed in [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md). Provided as is, with no warranty.
