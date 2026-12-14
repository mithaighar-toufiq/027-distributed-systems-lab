# #27 Distributed Systems Lab — Advanced

A working **Raft-style consensus simulation**: 5 nodes elect a leader, replicate a log, commit entries only on majority, and survive node kills and network partitions — all visualised live in one page.

## Features

- **Leader election (Raft rules)** — followers with randomised election timeouts become candidates, increment their term, vote for themselves and send `RequestVote` with their last log index/term. A node grants its vote only if the candidate's term is current, it has not voted for someone else this term, and the candidate's log is at least as up-to-date. Majority (3 of 5) wins; heartbeats (`AppendEntries`) keep followers from timing out.
- **Log replication** — client writes go to the leader, which appends `{index, term, key, value}` and replicates with `prevLogIndex`/`prevLogTerm` consistency checks. Followers reject mismatches, the leader backs up `nextIndex` and retries, and conflicting uncommitted entries on a follower are truncated and replaced.
- **Commit rule** — an entry commits only when a majority hold it **and** it is from the leader's current term. On election the leader appends a `_noop` entry in its own term (standard Raft), so committing it also commits any earlier-term entries stranded by a partition. Committed entries are applied to each node's key-value store and shown as green chips; the leader broadcasts the new commit index on the next heartbeat.
- **Client writes** — key/value form with validation (key charset, non-empty value, length cap, clear "no leader — election in progress" error instead of silently dropping the write).
- **Fault injection** — kill/restart any node (its log and term survive, like a disk), partition the network into `[N1,N2] | [N3,N4,N5]`, heal it, force an election, pause/resume, reset.
- **Live visualisation** — SVG cluster diagram (leader/candidate/down colours, dashed red links across a partition), per-node cards with state, term, vote, commit index, log chips, applied key-value state and a consistency verdict (`SYNCED` / `LAGGING` / `DIVERGED` / `DOWN`), plus leader/term/commit/message counters.
- **Message/event log** — every election, vote, commit, truncation, kill and partition is timestamped in simulated time.
- **Tunable timing** — election-timeout base (600–3000 ms), heartbeat interval (100–1000 ms) and simulation speed (0.5×–4×); settings persist in `localStorage`.

Try this: write `color=teal` and watch it commit. Partition the network — the majority side elects a new leader in a higher term and keeps committing, while a write forced onto the minority side stays uncommitted. Heal, and the stale leader steps down and its conflicting entry is truncated. Kill the leader and time the re-election.

## Architecture

One self-contained `index.html` (inline CSS/JS, no CDN/external assets, works from `file://` offline).

- Simulated clock: `tick(dt)` advances time, delivers due messages from a queue (30–70 ms simulated latency), then runs per-node timers (heartbeat due / election deadline). The UI drives it with a 50 ms interval; `step(ms)` advances deterministically for tests.
- Messages: `RequestVote`, `VoteReply`, `AppendEntries`, `AppendReply` — dropped if either side is down or across a partition.
- Each node is a plain object: `{state, term, votedFor, log, commitIndex, lastApplied, kv, deadline, votes, nextIndex, matchIndex}`.
- `window.DistLab` exposes `step`, `clientWrite`, `kill`, `restart`, `setPartition`, `forceElection`, `getLeader` etc. so the simulation core is testable without clicking.

## How to run

Open `index.html` in any browser. Wait ~1–2 seconds for the first leader, then use the client-write form and the fault controls. No server or internet needed.

## Tech

Vanilla HTML/CSS/JavaScript + inline SVG. No frameworks, no build step, no network calls. Only the timing settings are stored, in `localStorage` under `tousi027.config`.

## Honest limits

- **Simulated in one page** — all 5 "nodes" are objects in a single browser tab sharing one clock. There are no real sockets, processes, disks or clock skew; message delay is a random 30–70 ms, and messages are never reordered beyond that, duplicated, or corrupted.
- Raft is simplified: no log compaction/snapshots, no membership changes, no leadership transfer, no `PreVote`, and a restarted node keeps its log in memory rather than on a real disk. The core safety rules (one vote per term, log up-to-date check, majority commit, current-term commit rule, truncation of conflicts) are implemented faithfully.
- A client write is acknowledged when the leader appends it, not when it commits — watch the chips turn green to confirm commitment. A real system would wait for commit before replying.
- Timing is scaled for visibility (heartbeats every 300 ms by default); production Raft runs far tighter.

Built by MITHAIGHAR TOUFIQ
