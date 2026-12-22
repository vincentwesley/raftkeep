# Security policy

Raftkeep is a learning project and is provided as is, with no warranty. It is not meant to guard real data.

## Known security limits

- The network service (`raftkeep serve` and `raftkeep local`) has **no authentication and no TLS**. Anyone who can reach a node's port can read and change every key, take locks, add or remove cluster members, and send Raft messages that the node will trust. Only run it on loopback or on a private network you control. `raftkeep serve` prints a warning when it listens on a non-loopback address. Even on loopback, a web page you have open could try to make your browser send requests to a node; nodes refuse requests the browser marks as cross-site and any POST without the content type raftkeep's own clients send, which a page can't send to another site without the server's approval. Nodes also refuse a request whose Host header is not an IP address, `localhost` or a cluster member's host name, so a site that points its own name at your machine (DNS rebinding) can't talk to a node either.
- Raft messages between nodes are decoded with Go's `encoding/gob` from any sender. The HTTP layer caps request bodies (64 MiB for Raft batches, 1 MiB for client requests) but does not rate-limit.
- The browser demo runs entirely in your browser. It makes no network requests after loading, collects nothing and stores nothing.

## Reporting a problem

Please open a GitHub issue, or use GitHub's private vulnerability reporting on this repository if the problem should not be public yet. Do not include secrets or personal data in reports.
