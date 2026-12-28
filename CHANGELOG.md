# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

---


## [Unreleased]

---

## [1.4.2] - 2026-12-27

A power cut during a `WalLog` compaction can no longer leave a node with an
empty log.

### Fixed

- **On Windows, a power cut during a compaction could leave the node with an
  empty log.** NTFS replaces a file by a rename in two steps: the old file is
  removed, then the new one takes its name. A power cut between them left the
  log file missing and the compacted log whole under `<path>.compact`. The
  next `WalLog::open` removed `<path>.compact` as an interrupted compaction
  and created an empty log, so the node came back at term 0 with no vote and
  no entries: it could vote twice in a term and lose entries the cluster
  counted as stored. `open` now checks `<path>.compact` on a copy (a whole log
  holding a snapshot, the entries above it and the hard state) and puts it in
  place. If the check fails, `open` returns `Error::Storage` and keeps the
  file as it is. Every version with compaction, 1.2.0 to 1.4.1, is affected.
  ext4 and XFS rename in one step.

  If it happened: do not start the node on an earlier version. Rename
  `<path>.compact` to `<path>` first, or start it on 1.4.2, which does that.
  A node an earlier version already started after the cut has lost the copy
  and holds an empty log: remove it from the cluster's configuration and add
  it back as a new member, as for a node that lost its disk.
- **A failed rename at a compaction could leave an empty log.** When the
  rename failed after removing the log file, the compacted file was removed
  and the log reopened, which created it empty. The rename is now tried once
  more; if it fails again the log stays closed with an error, and the
  compacted file is kept for the next `open`.
- **The name of a compacted log, and of a new log, is made durable on Unix.**
  Entries acknowledged after a compaction are in the compacted file, and a
  power cut could lose the rename before the next directory flush. The
  directory is now synced after the rename, before `apply_snapshot` returns,
  and after a new log file is created, before `open` returns. On Windows a
  directory cannot be synced.
- The `wal-db` requirement is now 1.1.1, for `Wal::truncated_on_open` and the
  directory flush at a log's first sync.

### Tests

- `WalLog`: a compacted file left without the log file is put in place, with
  its term, vote and entries; a cut-off one, or one that is not a log, is
  refused and kept; a rename that fails after removing the log file is tried
  again; one that keeps failing leaves the log closed, never empty.

## [1.4.1] - 2026-12-16

A leadership transfer now holds writes until it ends, as documented, and an
unanswered snapshot is resent less and less often.

### Fixed

- **A leader took proposals again once it had sent `TimeoutNow`.** The
  transfer ended at the leader as soon as the signal went out, though
  `Error::TransferInProgress` says proposals are declined until the hand-off
  completes. A write appended in that gap put the other voters' logs past the
  target's, so the target's forced vote failed and the old leader, with the
  longest log, could win the next election and hand over again. Under steady
  writes this repeated for seconds. The transfer now stays pending until the
  leader steps down or abandons it after one election timeout.
- **A lost `TimeoutNow` ended the transfer anyway.** The target never heard
  it, so no hand-off happened. With the transfer still pending, the leader
  sends `TimeoutNow` again on each reply from the caught-up target; a target
  already campaigning ignores the repeats, which carry the old term.
- **A snapshot still in transit was sent again every two election timeouts.**
  A snapshot that takes longer than that to deliver, such as a large one on
  a slow link, was queued behind itself copy after copy, and the follower's
  heartbeats waited behind all of them. Each resend now waits twice as long
  as the one before, up to 16 times the first interval, until the follower
  acknowledges one.

### Tests

- `tests/regressions.rs`: a leader with `TimeoutNow` in flight declines a
  proposal, and the target then wins; a dropped `TimeoutNow` is sent again
  at the next heartbeat and the target wins; a snapshot that never arrives
  is sent at most 5 times in 640 ticks, against 16 before, and the follower
  catches up once one arrives. All three fail on 1.4.0.

---

## [1.4.0] - 2026-12-14

A node can join a running cluster as a learner from its first tick, and
peers that share a seed no longer split the vote forever. 1.4 and 1.3 nodes
run together.

### Added

- **`RaftConfig::learner(id, voters)`.** A node made with `RaftConfig::new`
  counts itself as a voter until its log says otherwise. A node joining a
  running cluster that way ran an election timer and asked for votes before
  the leader reached it. It could not win, since every member's log was ahead
  of its empty one, but it moved terms and disrupted the cluster. The usual
  workarounds were a very long election timeout or a hand-made snapshot that
  named it a learner. A node made with `learner` starts with `voters` as the
  voting set and itself as a learner: it never campaigns and counts toward no
  quorum until a configuration entry promotes it. As before, a configuration
  in the node's log or snapshot comes first, so the same configuration is
  right for every restart: a learner that crashes before its promotion comes
  back a learner, and one that was promoted comes back a voter.
- **`RaftConfig::is_learner`.**

### Fixed

- **Peers that shared a seed split the vote forever.** The election-timeout
  generator used the seed as its state and ignored the node id. Nodes given
  the same seed drew the same timeouts, so when they ticked together every
  election split. Seeds that differ by the generator's own step gave streams
  one draw apart, with the same risk. The node id is now hashed into the
  state. A given seed and id still repeat exactly, but the timeouts differ
  from 1.3's for the same seed.

### Tests

- `tests/joining.rs`: a joining learner that hears nothing from the leader for
  500 election timeouts never asks for votes and never moves the term; one
  made with `new` does. A learner caught up under load and promoted then
  counts toward the quorum: with the old leader gone, three of four commit
  with it. A learner that crashes before the leader reached it, half caught
  up, or after its promotion comes back as its log says. A property test runs
  random joins, additions, promotions, drops and crashes (256 cases), checking
  at every step that the joiner asks for votes only as a voter and that no two
  nodes apply different commands at one index.
- Fuzz target `joining`: the same checks under fuzzer-chosen schedules.
- `tests/lockstep.rs`: 2, 3 and 5 nodes ticking together elect a leader
  within 50 election timeouts on one shared seed (0 to 63), on seeds a
  generator step apart, and on the default seed. Before the fix, two nodes on
  seed 0 never did.

---

## [1.3.0] - 2026-12-12

Four additions that came out of running raft-io across nine cloud regions on
a simulated network that delays and reorders messages. All are opt-in or
read-only: with the defaults a node behaves exactly as in 1.2, and 1.3 and 1.2
nodes run together.

Measured with 2,000 writes of 1 KiB from random regions to a leader in East
US, nine Azure regions, delivery time divided by the fiber floor:

| | p50 | p99 | max | bytes per write |
|---|---:|---:|---:|---:|
| 1.2 | 5.45x | 72.93x | 115.30x | 28,578 |
| 1.3, both options on | 5.09x | 65.82x | 72.14x | 13,670 |

### Added

- **`RaftConfig::with_commit_broadcast`.** A follower used to learn the commit
  index only from the leader's next append or heartbeat. With this on, the
  leader sends the new commit index as soon as it moves, as an empty
  `AppendEntries` at each follower's match point. An empty append never
  changes a follower's log. Most of the p99 drop above is this: followers
  no longer wait up to a heartbeat to apply.
- **`RaftConfig::with_reorder_window`.** The leader pipelines appends to a
  follower that is keeping up. When two of them crossed on the network, the
  follower refused the later one, and the leader went back to probing and
  sent everything from the gap again. With a window, the follower holds an
  append that arrives ahead of a gap for up to that many ticks and applies it
  when the gap fills. In the run above it halved the bytes sent per write:
  each entry now crosses the network about once instead of three times.
- **`RaftNode::progress`**, with the new `PeerProgress`: the leader's view of
  each follower's match and next index.
- **`Debug` for `RaftNode`**, when its log implements `Debug`.

### Tests

- The seeded whole-cluster simulation runs a second time with the commit
  broadcast and a reorder window on, against every safety property it
  checks. 2,000 seeds each, clean.
- New tests for each addition in `tests/pipelining.rs`.

---

## [1.2.0] - 2026-11-12

Safety fixes from the 2026-11 independent review. Upgrade every node.

### Fixed

- **Membership changes wait for a commit in the leader's own term.** A newly
  elected leader whose log was fully committed could start a single-server
  configuration change at once, while another node still held an uncommitted
  change from an earlier term; in rare schedules two different entries could
  then be committed at one index. Every leader now appends its election no-op
  (previously only when it held an uncommitted tail), and a configuration
  change returns `ConfigInProgress` until an entry of the leader's term has
  committed, normally one round trip after election.
- **The election no-op keeps learners.** It carried the voters only, so every
  node that appended it dropped the learner set, and learners stopped
  receiving entries after the next leader change.
- **Commit and applied indexes never move backwards.** A reordered or
  duplicated `AppendEntries` covering less than a follower had committed
  lowered its commit index, after which an older `InstallSnapshot` could roll
  applied state back and re-emit `Apply` for entries already applied.
- **Leadership transfer is bounded.** A transfer to a node that never catches
  up (down or partitioned) used to block proposals and membership changes
  until the leader lost its role. It is now abandoned after one maximum
  election timeout, or when the target stops being a voter.
- **`WalLog` compacts on snapshot.** The docs promised a bounded file, but the
  single-file WAL never dropped anything. Installing a snapshot now rewrites
  the file as the snapshot, the live tail and the hard state (via
  `<path>.compact` and a rename), so disk use and restart time follow the live
  state, not the history. The record format is unchanged.
- **Snapshots are not resent on every heartbeat.** After sending a snapshot
  the leader waits for the reply, resending only after two maximum election
  timeouts.
- **Peer messages are checked before they are trusted.** Replies claiming more
  than the leader holds, vote and pre-vote grants from non-voters, and appends
  that are not contiguous, carry a term above the RPC's, or would overwrite a
  committed entry are ignored.
- `framing::decode` accepts only the canonical encoding, as
  `docs/PROTOCOL.md` §8 always stated.

### Added

- `Error::TransferInProgress { target }`: returned by proposals and
  membership changes during a leadership transfer (previously `NotLeader`
  naming the leader itself). Retryable.
- `framing::decode_limit` and `framing::decode_with_config`.
- `tests/regressions.rs` (deterministic schedules for each fix) and
  `tests/simulation.rs` (a seeded cluster simulation with crash-restart on a
  lossy log, partitions, loss, reordering, duplication, membership churn
  including an isolated leader holding an uncommitted change, transfers,
  snapshots and reads, checking state machine safety and monotonic commit and
  apply indexes).

### Changed

- `pack-io` (feature `framing`) moves to `2.1`. `framing::decode` decodes under
  pack-io's network preset (16 MiB), widened to twice the frame length for
  larger frames, so decode memory is bounded relative to the frame while large
  snapshots still decode.
- Commit advancement selects the quorum index from the voters' match indexes
  instead of walking the uncommitted tail.
- Every new leader writes one extra entry (the no-op) at election, so the
  first entry a new cluster applies is index 2. Applied indexes were already
  documented as strictly increasing but not contiguous.
- Docs: `RaftTransport` is described as the optional helper it is (the node
  returns `Action::Send` and never calls it); `docs/PROTOCOL.md` §5 to §9 and
  §11 state the rules above.

### Upgrading

No wire or disk format changes: the no-op is an ordinary configuration entry
(byte-identical to 1.1 when there are no learners, and carrying the learner
section 1.0 and 1.1 already decode when there are), and `WalLog` files written
by 1.0 and 1.1 open unchanged. A rolling upgrade works. The membership fix
protects a term only when its leader runs 1.2, so finish the upgrade before
making membership changes, or make them only while a 1.2 node leads.

---

## [1.1.0] - 2026-11-11

### Security

- The `framing` feature now decodes with `pack-io` 2, whose decoder is safe on
  untrusted input: it never panics, and allocation is bounded by the input
  length rather than by lengths the input declares. `framing::decode` runs on
  bytes from peers, so upgrade if you use `framing`.

### Changed

- `pack-io` dependency (feature `framing`) moved from `1.0` to `2`. The wire
  bytes are unchanged: `tests/wire_compat.rs` checks `framing::encode` against
  vectors written by raft-io 1.0.0 and decodes them back, for every message
  variant. Nodes on 1.0.x and 1.1.x interoperate.
- The `pack_io::Serialize` / `Deserialize` impls derived on the message types
  now implement the pack-io 2 traits. Code that calls those impls directly
  through its own `pack-io = "1"` dependency must move to `pack-io = "2"`.
  `framing::encode` and `framing::decode` are unchanged.

### Added

- `tests/hostile_decode.rs`: adversarial decode tests that track the largest
  allocation `framing::decode` makes for short inputs declaring huge lengths.

---

## [1.0.0] - 2026-06-08

**Stable.** The protocol is complete and the public API, wire format, and durable
log format are frozen — no backward-incompatible change before `2.0`. This release
is the 1.0 polish: documentation, examples, and the final specification pass. No
behavioural change from `0.10.1`.

### Added

- `examples/learner.rs` — a runnable demonstration of adding a non-voting learner,
  catching it up while the voter quorum is unchanged, and promoting it to a voter.

### Changed

- All documentation finalized for `1.0`: the API reference
  ([`docs/API.md`](docs/API.md)) covers every public item, the protocol
  specification ([`docs/PROTOCOL.md`](docs/PROTOCOL.md)) is declared the `1.0`
  contract, and version-progression notes ("added in v0.x") have been removed
  throughout in favour of the stable, complete description.

### Fixed

- Two examples in `docs/API.md` constructed `RequestVote` without its `force`
  field (it predated the field); corrected so every documented example is valid.

---

## [0.10.1] - 2026-06-08

Release-candidate hardening: performance baselines and an extended soak. No
library code or public API changed.

### Added

- A committed performance baseline. The `criterion` benchmark suite
  (`benches/raft_bench.rs`) now covers every hot path of
  [`RaftNode::step`](https://docs.rs/raft-io): the steady-state follower and
  leader-heartbeat ticks, a follower applying a batch, a leader committing on a
  follower's acknowledgement, a single-node proposal, an inbound vote, a
  linearizable read, and a snapshot install. `docs/BENCHMARKS.md` records the
  reference numbers, methodology, and the 5%-regression policy (REPS).
- Extended soak: the full property suite — including the jepsen-style hardening
  nemesis and the key-value consumer — was run at elevated case counts
  (`PROPTEST_CASES=2000`–`6000`) with no failure.

---

## [0.10.0] - 2026-06-08

Beta: non-voting learner members. All additions are MINOR-compatible — no
existing signature changes, and the configuration encoding is byte-identical to
v0.9 for any cluster that uses no learners.

### Added

- **Learner (non-voting) members.** A learner receives the replicated log and
  catches up like a follower but counts toward **no quorum** — commit, election,
  or read confirmation — until promoted. Adding a far-behind node as a learner
  therefore never weakens availability while it catches up. New events
  [`Event::AddLearner`] and [`Event::PromoteLearner`]; [`Event::RemoveServer`] now
  drops a learner as well as a voter. Query the set with the new
  [`RaftNode::learners`] accessor; [`RaftNode::members`] continues to report only
  voters.
- `LogEntry::config_with_learners` and `LogEntry::learners`, and the learner-aware
  configuration encoding. With no learners the encoding is byte-for-byte identical
  to before — a reserved sentinel (`u64::MAX`, never a valid node id) separates
  voters from learners only when learners are present, so existing logs, snapshots,
  and clusters are wholly unaffected.

### Changed

- The configuration carried by a snapshot now records learners alongside voters
  (packed into the existing `config` field via the same sentinel scheme), so a node
  that catches up from a snapshot recovers the full membership. Snapshots of
  learner-free clusters are unchanged.

---

## [0.9.0] - 2026-06-08

Beta: linearizable reads. All additions are MINOR-compatible — no existing
signature, wire encoding, or WAL record changed.

### Added

- **Linearizable reads (the ReadIndex protocol, Raft thesis §6.4).** A new
  [`Event::Read { id }`] asks the leader for a read; the leader confirms it still
  leads a quorum and waits until its applied state covers the read point, then
  emits [`Action::ReadReady { id, index }`]. At that moment the state machine
  reflects every command committed before the read was requested, so a read never
  returns stale state from a leader that has silently lost its mandate. Reads are
  served entirely off the existing log — no entry is appended.
- New `Message::ReadProbe` / `Message::ReadProbeReply` variants carry the
  leadership-confirmation round. Like the v0.8 pre-vote messages, these are
  additive `#[non_exhaustive]` enum variants and leave every existing message
  encoding unchanged.
- `examples/kv_store.rs` now demonstrates a linearizable read, and
  `tests/kv_consumer.rs` asserts that a read on a healed cluster is never stale —
  its read index always covers everything committed before the request.

### Changed

- On winning an election a leader now appends a **no-op entry of its own term**
  when it took over with an uncommitted tail, so that committing the no-op carries
  those earlier-term entries over the commit line and establishes an accurate
  commit index (required for ReadIndex correctness, Raft thesis §6.4 / §8). The
  no-op is a configuration entry re-asserting the current membership and is never
  surfaced to the application. A consequence, shared with ordinary membership
  entries: applied indices increase strictly but are **not** contiguous — a
  consumer keys its applied state by the index in each `Action::Apply`, never by
  counting.

---

## [0.8.0] - 2026-06-08

Alpha: integration against the library's first real consumer, and the liveness
fix that consumer surfaced. All additions are MINOR-compatible — no existing
signature, wire encoding, or WAL record changed.

### Added

- **Pre-vote elections (Raft thesis §9.6).** A node now runs a pre-vote round
  before a real election: it asks peers whether they *would* grant a vote at the
  next term without incrementing its own term, and campaigns for real only once a
  quorum agrees. A partitioned node therefore never inflates its term, so on
  rejoin it cannot force the sitting leader to step down. New `Message::PreVote`
  and `Message::PreVoteReply` variants carry the probe; they are additive
  `#[non_exhaustive]` enum variants and leave every existing message encoding
  unchanged.
- `prelude` module (`use raft_io::prelude::*;`) re-exporting the everyday surface
  — `RaftNode`, `RaftConfig`, `Event`, `Action`, `Error`/`Result`, the log and
  transport traits and their in-memory implementations.
- `examples/kv_store.rs` — a replicated key-value store built on the core, end to
  end: it elects a leader, replicates writes so every node converges, then adds a
  node that catches up from a snapshot to the identical state.
- `tests/kv_consumer.rs` — application-level convergence: a replicated key-value
  store is driven through writes, partitions, and snapshotting, and after the
  cluster heals every node's materialized map must equal a single-threaded model
  of the committed command sequence — including a node rebuilt from a snapshot.

### Fixed

- A rejoining node that had been partitioned long enough to inflate its term
  could briefly stall the cluster: its stale-term `AppendEntries` rejection forced
  the leader to step down, churning leadership until an up-to-date node won an
  election. Pre-vote removes the term inflation at its source, so convergence
  under partition-heal is now prompt. Surfaced by the new key-value consumer
  property test under heavy fault injection.

---

## [0.7.0] - 2026-06-08

Hardening and the API/protocol freeze. No new features — the public traits and the
wire and WAL formats are frozen as of this release and will not break before 2.0.

### Added

- `tests/hardening.rs` — a jepsen-style harness that turns every fault mode on at
  once (partitions, message loss, reorder, duplication, membership churn, and
  snapshotting under a randomised schedule) and asserts all five Raft safety
  properties continuously: Election Safety, Leader Append-Only, Log Matching,
  Leader Completeness / State Machine Safety, and apply ordering. The two
  properties the earlier suites did not cover explicitly — Leader Append-Only and
  Log Matching — are now checked.
- Decode-path fuzzing: `proptest` no-panic coverage for `framing::decode` and the
  `WalLog` record decoder (cross-platform, in the default suite), plus a
  `cargo-fuzz` target (`fuzz/`) for coverage-guided fuzzing on nightly.
- `docs/PROTOCOL.md` — a normative specification of the protocol, the message set
  and wire framing, the durable WAL record format, and the safety invariants.

### Changed

- **API and protocol freeze.** The public traits (`RaftLog`, `RaftTransport`),
  the `Message` set and its `pack-io` framing, and the `WalLog` record format are
  frozen; future additions remain backward-compatible via the `#[non_exhaustive]`
  enums and tagged encodings. Cross-platform verification of the persistent path
  runs on the Linux/macOS/Windows CI matrix.

### Security

- The `WalLog` snapshot-record decoder now bounds the declared configuration
  length against the bytes actually present before allocating, rejecting a
  corrupt or hostile record instead of attempting a multi-exabyte
  `Vec::with_capacity` that would abort the process. Surfaced by the new decode
  fuzzing.

---

## [0.6.0] - 2026-06-08

Membership changes and leadership transfer. The protocol is now feature complete;
hardening and the API/protocol freeze follow in v0.7.

### Added

- Single-server membership changes: `Event::AddServer` / `Event::RemoveServer`
  append a configuration entry that the node adopts immediately (Raft applies a
  config change on append, not on commit). One change is processed at a time —
  a request made while a previous change is uncommitted returns the new
  `Error::ConfigInProgress`. A leader removed from the configuration steps down
  once the change commits.
- Dynamic quorum: the voting membership (`RaftNode::members`) drives elections
  and commitment and is recovered from the log or a snapshot on restart.
- `Action::MembershipChanged` notifies the application of the new membership so
  it can update its transport's peer set.
- Leadership transfer: `Event::TransferLeadership` brings the target up to date
  and sends it the new `TimeoutNow` message so it campaigns immediately.
- Leader stickiness (Raft §4.2.3): a node ignores a `RequestVote` while a leader
  it recognises is still active, so a removed or partitioned server cannot
  disrupt the cluster with ever-higher terms. A forced election during a
  leadership transfer (new `RequestVote.force` flag) bypasses it.
- `EntryKind` (`Normal` / `Config`) on `LogEntry`, with `LogEntry::config` and
  `LogEntry::members`. Snapshots carry the configuration (`Snapshot.config`,
  `Snapshot::with_config`) so a node catching up via snapshot knows the
  membership. `WalLog` and the `framing` codec persist and frame both.
- Membership test suite (`tests/membership.rs`): add and remove a server under
  load, leadership transfer, and an adversarial churn proptest. Plus unit tests
  for configuration recovery, one-change-at-a-time, and stickiness.
- `membership` example (add a node, remove a node, transfer leadership).

### Changed

- `LogEntry` gains a `kind` field, `RequestVote` a `force` field, and `Snapshot`
  a `config` field (all pre-1.0 shape changes). `Message` gains a `TimeoutNow`
  variant; `Event` and `Action` gain the membership/transfer variants.

### Fixed

- A follower that had already caught up past an `InstallSnapshot`'s index (via
  normal replication, or holding a newer snapshot) no longer installs the older
  snapshot and resets its state backwards; it acknowledges the index it already
  covers instead.

---

## [0.5.0] - 2026-06-08

Snapshots and log compaction, plus typed wire framing. A node can now bound its
log growth by snapshotting its state machine, and a follower too far behind to
replicate is caught up with an `InstallSnapshot`. The protocol is feature-complete
except for membership changes.

### Added

- Snapshots and log compaction. The `RaftLog` trait gains `snapshot`,
  `apply_snapshot`, and `snapshot_index`; `MemoryLog` and `WalLog` implement them,
  compacting the log behind a snapshot boundary (`base_index` / `base_term`).
- Snapshot-policy hint: `RaftConfig::with_max_batch`'s sibling
  `with_snapshot_threshold` (default `0` = disabled). When the applied log grows
  past the threshold the node emits an `Action::Snapshot` hint; the application
  serializes its state and returns it via `Event::Snapshot`, and the log compacts.
- `InstallSnapshot` / `InstallSnapshotReply` RPCs (new `Message` variants): the
  leader ships its snapshot to a follower whose next entry has been compacted
  away. The follower installs it (`Action::RestoreSnapshot` resets the state
  machine) and resumes tail replication.
- `Snapshot` value type (index, term, opaque data).
- `WalLog` snapshot durability: a snapshot record is persisted and the WAL is
  physically compacted (earlier records dropped, current hard state re-persisted),
  so the file stays bounded.
- `framing` feature: `framing::encode` / `framing::decode` for `Message`, built
  on `pack-io`; the message types derive `pack_io::Serialize` / `Deserialize`.
- `Error::Encoding` variant for framing failures.
- Snapshot test suite (`tests/snapshot.rs`): a lagging follower caught up via
  snapshot then tail, compaction-never-exceeds-applied, and an adversarial
  proptest with snapshots and partitions asserting no divergence. Plus
  `framing` round-trip tests for every message variant and node/log unit tests.
- `snapshot_catchup` example.

### Changed

- `Message` gains `InstallSnapshot` / `InstallSnapshotReply` variants. The follower
  log-consistency check now accounts for a compacted boundary, fixing a
  non-contiguous-append path a stale post-compaction RPC could otherwise trigger.

---

## [0.4.0] - 2026-06-08

Durable persistence and crash recovery. A node can now back its log with a
`wal-db`-backed store whose entries and hard state survive a restart, so a
crashed node recovers and rejoins without violating safety.

### Added

- `WalLog` (feature `persistence`): a durable `RaftLog` backed by `wal-db`. It is
  log-structured — each appended entry, hard-state update, and truncation is a
  checksummed WAL record — with an in-memory index for reads, rebuilt exactly by
  replaying the WAL on `WalLog::open`.
- `persistence` feature flag, wiring the optional `wal-db` dependency
  (byte-record API only; `raft-io` frames its own records).
- Crash-recovery test suite (`tests/recovery.rs`, feature-gated): a property test
  that interleaves node crashes into an adversarial schedule and asserts
  committed entries never diverge, plus deterministic tests that a fully
  replicated log survives a full-cluster restart and that hard state is durable.
- A durability-contract unit test proving the node persists and `sync`s its vote
  before replying, and makes no durable write on a no-op.
- `persistent_node` example (run with `--features persistence`): a node whose log
  survives being dropped and reopened.

### Changed

- CI now exercises both the default (in-memory) and `--all-features` (with
  `persistence`) build, test, and clippy paths.

---

## [0.3.0] - 2026-06-08

Log replication and a correct multi-node cluster. On top of v0.2's election
layer, a leader now replicates its log to followers, tracks each one's progress,
and advances the commit index once a quorum stores an entry — verified by an
adversarial property-test suite that reorders, drops, duplicates, and partitions
messages.

### Added

- Full `AppendEntries` replication: the leader carries log entries in bounded
  batches (`RaftConfig::with_max_batch`, default 64), tracks per-follower
  progress, and pipelines optimistically once a follower's match point is found.
- Fast conflict-hint backtracking: a rejected append carries `conflict_index` /
  `conflict_term` (new `AppendEntriesReply` fields) so the leader skips back a
  whole term in one round trip instead of one entry at a time.
- Commit on a quorum with Raft's current-term safety rule (§5.4.2): an entry is
  committed by counting replicas only if it was created in the current term.
- Followers reconcile divergent tails (truncate-then-append) and advance their
  commit index from the leader, applying committed entries in log order.
- `RaftConfig::with_max_batch` / `max_batch` — replication batch-size control.
- `RaftLog::entries(from, to)` — bulk range read for assembling replication
  batches (default implementation over `entry`; `MemoryLog` overrides with a
  slice copy).
- Adversarial `proptest` suite (`tests/replication.rs`): 3- and 5-node clusters
  driven through reordered / dropped / duplicated / partitioned schedules,
  asserting committed entries never diverge and applies stay in order. Plus
  deterministic replication, partition, and heal tests.
- Examples: `replicated_log` (propose and watch all nodes agree) and
  `partition_recovery` (minority stalls, majority commits, heal reconciles).
- `criterion` benchmark for the follower replication-receive path.

### Changed

- `AppendEntriesReply` gains `conflict_index` and `conflict_term` fields (the
  backtracking hint). Pre-1.0 wire-shape change.

---

## [0.2.0] - 2026-06-07

The deterministic sans-I/O protocol core: leader election with full term and
vote safety, the leader heartbeat, and single-node commit, all driven through
one `step(event) -> Vec<Action>` function with no clock and no I/O.

### Added

- `RaftNode` — the deterministic consensus state machine. Drive it with
  `step(Event) -> Result<Vec<Action>>`; it never reads a clock, opens a socket,
  or touches a disk.
- `Event` (`Tick`, `Message`, `Propose`) and `Action` (`Send`, `Apply`,
  `#[non_exhaustive]`) — the input and output vocabulary of `step`.
- Leader election with the term and vote-safety rules: one vote per term, the
  up-to-date-log election restriction, and step-down on a higher term. Election
  timeouts are randomised per node from a seeded, deterministic RNG.
- Single-node commit: a one-node cluster elects itself and commits and applies
  its own proposals immediately.
- `RaftConfig` with a Tier-2 builder (`with_election_timeout`,
  `with_heartbeat_interval`, `with_seed`) and the `new` / `single` constructors.
- `RaftLog` trait and the in-memory `MemoryLog`; the node adopts a log's
  persisted `HardState` on construction, the seam durable persistence plugs into
  in v0.4.
- `RaftTransport` trait and the in-memory `MemoryTransport`.
- `Message` (`#[non_exhaustive]`) with the `RequestVote` / `AppendEntries` RPCs
  and their replies.
- `Error` (`#[non_exhaustive]`) built on `error-forge`, with `Result<T>`.
- Value types: `NodeId`, `Term`, `Index`, `Role`, `LogEntry`, `HardState`.
- `proptest` suite asserting Election Safety (no two leaders in one term) over
  randomised schedules on 3- and 5-node clusters, plus a convergence test.
- `criterion` benchmarks for the `step` hot path.
- `docs/API.md` reference for the full public surface and a `docs/release/`
  release note.

### Changed

- `Cargo.toml`: the protocol core takes a hard dependency on `error-forge` for
  its error type. The `std` feature and the `persistence` / `framing` flags are
  deferred to the phases that introduce code using them (v0.4 / v0.5), since an
  optional dependency without a gated code path would violate REPS.

---

## [0.1.0] - 2026-05-30

Initial scaffold and repository bootstrap. No raft-io logic yet &mdash; this release establishes the structure, tooling, and quality gates the implementation will be built on.

### Added

- `Cargo.toml` with full crate metadata, Rust 2024 edition, MSRV 1.85, dual `Apache-2.0 OR MIT` license, `docs.rs` configuration, perf-tuned release profile.
- `std` feature flag (default) gating the eventual `no_std` core. The `persistence` and `framing` flags, plus their first-party dependencies, are deferred to the phases that introduce code using them (v0.4 / v0.5).
- Dev-dependencies for the test stack: `criterion`, `proptest`, and `loom` under `cfg(loom)`.
- `README.md` &mdash; overview, positioning, install, and "where it fits".
- `docs/API.md` reference skeleton.
- `REPS.md` compliance baseline at the repository root.
- `.github/workflows/ci.yml` &mdash; Linux/macOS/Windows CI matrix on stable and MSRV, plus loom and audit/deny jobs.
- `deny.toml`, `clippy.toml`, `rustfmt.toml`, `.gitattributes`, `.gitignore`.

[Unreleased]: https://github.com/jamesgober/raft-io/compare/v1.4.2...HEAD
[1.4.2]: https://github.com/jamesgober/raft-io/compare/v1.4.1...v1.4.2
[1.4.1]: https://github.com/jamesgober/raft-io/compare/v1.4.0...v1.4.1
[1.4.0]: https://github.com/jamesgober/raft-io/compare/v1.3.0...v1.4.0
[1.3.0]: https://github.com/jamesgober/raft-io/compare/v1.2.0...v1.3.0
[1.2.0]: https://github.com/jamesgober/raft-io/compare/v1.1.0...v1.2.0
[1.1.0]: https://github.com/jamesgober/raft-io/compare/v1.0.0...v1.1.0
[1.0.0]: https://github.com/jamesgober/raft-io/compare/v0.10.1...v1.0.0
[0.10.1]: https://github.com/jamesgober/raft-io/compare/v0.10.0...v0.10.1
[0.10.0]: https://github.com/jamesgober/raft-io/compare/v0.9.0...v0.10.0
[0.9.0]: https://github.com/jamesgober/raft-io/compare/v0.8.0...v0.9.0
[0.8.0]: https://github.com/jamesgober/raft-io/compare/v0.7.0...v0.8.0
[0.7.0]: https://github.com/jamesgober/raft-io/compare/v0.6.0...v0.7.0
[0.6.0]: https://github.com/jamesgober/raft-io/compare/v0.5.0...v0.6.0
[0.5.0]: https://github.com/jamesgober/raft-io/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/jamesgober/raft-io/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/jamesgober/raft-io/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/jamesgober/raft-io/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/jamesgober/raft-io/releases/tag/v0.1.0
