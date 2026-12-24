# Guarantees and known limits

This is what Raftkeep promises, what is tested, and where it stops. "Tested" means the fixed-seed fault-injection suites that CI runs on every push (`raftkeep check`), plus the unit tests.

## Fault model

Raftkeep is built for **crash-stop faults with durable disks** and an **asynchronous, unreliable network**:

- Any minority of voters may crash at any time and restart later from their disk.
- Messages may be lost, delayed, reordered and partitioned in any pattern, including partitions that separate clients from some nodes.
- Disks are assumed to keep everything that was synced. Raft's safety depends on this: a node that forgets its vote or log after a crash can break every guarantee below.

Not covered: Byzantine (lying) nodes, disk corruption or loss of synced data, and clocks that run at very different speeds.

## Consensus (the `raft` package)

| Guarantee | How it is enforced | Tested by |
|---|---|---|
| **Election safety**: at most one leader per term. | One vote per term, persisted before answering; a candidate needs a majority of the current configuration. | Every simulated run records each term's leader and fails on a second one. |
| **Log matching** and **leader completeness**: committed entries are never lost or changed. | Votes only go to candidates whose log is at least as up to date; followers check the previous entry before appending; a follower panics rather than overwrite a committed entry. | Unit tests; every run checks that every replica applies the same entry at each index (state machine safety). |
| **Commit only through current-term entries** (Raft paper, figure 8). | The leader advances the commit index only for an entry from its own term. | `TestNoCommitByCountingOldTerms` (the simulator alone did not catch a planted bug here, so this unit test exists for it). |
| **No disruption from returning nodes.** | Pre-vote, plus followers ignore vote requests while they have heard from a leader within an election timeout. | `TestPartitionedFollowerDoesNotDisruptWithPreVote`. |
| **A cut-off leader steps down.** | Check quorum: a leader that has not heard from a majority within an election timeout becomes a follower. | Simulated partitions; the demo's "Split the network". |
| **Membership changes are safe.** | One voter added or removed at a time; a change takes effect when it is appended; a new leader must commit an entry in its term before it accepts a change; only one change may be pending. A leader that removes itself steps down when the change commits. | 300 simulated runs with random membership changes between 3 and 5 voters; `TestMembershipAddAndRemoveLeader`. |
| **Leadership transfer** hands leadership to a chosen voter. | The leader stops taking proposals, brings the target's log up to date, then sends it TimeoutNow; the target campaigns at once and its vote requests skip the leader lease, but voters still check its log. The leader gives up after an election timeout. | `TestTransferLeadership`, `TestTransferCatchesUpTargetFirst`, `TestTransferGivesUpAfterElectionTimeout`; 300 simulated runs with random transfers. A planted bug (transfer votes skipping the log check, TimeoutNow sent before catch-up) failed 8 of 40 seeds. |
| **Snapshots**: lagging or new nodes catch up. | Logs are compacted after a fixed number of applied entries; a follower behind the compaction point is sent the snapshot. | `TestSnapshotCatchesUpLaggingFollower`; thousands of snapshot transfers per CI run. |

**Liveness** is not guaranteed in general (no consensus protocol can promise it in an asynchronous network). The simulator checks a practical version: once the network heals and every node restarts, every outstanding client request completes within 8 seconds of simulated time, and all replicas converge to the same state.

## Key-value store (the `kv` package)

- **Linearizable reads and writes.** Every operation, reads included, goes through the Raft log, so it takes effect at one point between its call and its answer. Get, put, delete and compare-and-swap histories are checked with Porcupine in every simulated run (key by key).
- **Exactly-once writes per client.** Each request carries a client ID and a sequence number. The store remembers the last sequence number and answer for each client, so a retried request is answered from memory rather than applied twice. A client must send one request at a time with increasing sequence numbers; an older number is refused as stale.
- **Revisions.** Every change gets the next revision number, as in etcd. Keys record their create and modify revisions and a version count.
- **Range reads** return keys in order under a prefix, at most 1000 per request. They are linearizable but are not part of the Porcupine check.
- **Limits:** keys up to 256 bytes, values up to 64 KiB, at most 64 open watch streams per node over HTTP.

## Sessions, locks and fencing

- A **session** has a time to live between 100 ms and 1 hour and is kept alive by keep-alive requests. Keys can be bound to a session and are deleted when it ends.
- **Lease expiry is decided by the leader** using its own clock, and the expiry itself is a log entry, so every replica ends the session at the same point in the log. The entry carries the last renewal it saw, so an expiry that races with a keep-alive is ignored.
- After a leader change, the new leader gives every session a fresh full time to live. A session can therefore outlive its time to live by up to one time to live plus an election. Expiry is never early: a session is not ended before the leader has gone a full time to live without hearing from it.
- **Locks** belong to sessions. A grant returns a **fencing token**: the log index of the grant. Tokens only ever increase across all grants of a lock.
- **Fenced writes** (a put that names a lock and a token) are refused unless the token is the current holder's. This is what makes locks safe: a client that stalled past its lease may still believe it holds the lock, but its writes are rejected. Lock safety does not depend on clocks; only how quickly a dead holder's lock is freed does.
- Lock histories (acquire, release, fenced write, with leases that may silently expire) are checked with Porcupine in every simulated run. A planted bug that ignored tokens was caught.

## Watches

- A watch streams every change to a key or prefix from a chosen revision, **in revision order, with no gaps and no duplicates**, and every event matches what every other replica produced at that revision. The simulator checks all three on every run, across crashes and reconnects.
- Each node keeps the last 1024 events. Watching from an older revision fails as compacted; the client must read the current state and watch from there.
- A watch is served by the node you connect to. On a node cut off from the majority it simply stops receiving events (it never shows events that were not committed). Reconnect to another node to continue from the next revision.

## The networked node (`raftkeep serve`)

- HTTP between nodes and for clients: Raft messages as Go gob, client requests as JSON, watches as newline-delimited JSON.
- **No authentication and no TLS.** Anyone who can reach the port controls the cluster. Use it on loopback or a trusted private network only.
- State is saved by rewriting one file per node, then syncing and renaming it into place. This is crash-safe but slow for large data; it suits a demo, not a database.
- Snapshots are taken every 1024 applied entries. The client deduplication table grows with the number of distinct client IDs and is never trimmed.
- Membership changes add a node as a full voter at once (there are no non-voting learners), so add a node only while the existing ones are healthy.
- A removed node is not shut down for you: stop its process. Until then it keeps asking for pre-votes, which the remaining members refuse, so it cannot disrupt them.

## What the simulator does and does not model

The simulator runs the real `raft`, `kv` and `server` code in one process, with a single seeded random source, so every run can be replayed exactly (`raftkeep sim -seed S`).

Modelled: crashes and restarts at any point, partitions (random splits, isolating the leader, clients on either side), message loss up to 25%, random delays with occasional long tails, membership changes, leadership transfers, duplicated messages (about 1 in 20), background key-value, lock and watch clients, stalled lock holders.

Not modelled: disk faults, clock skew between nodes, real wall-clock timing and real network sockets (those are covered only by `netnode`'s integration test).

A passing check means no bug was found in these histories, not that none exists.
