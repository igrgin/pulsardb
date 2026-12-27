# How PulsarDB processes a command

PulsarDB runs one Raft group for the entire keyspace. Each process owns a
replica, an in-memory key-value store, two gRPC listeners and optional
HTTP metrics. The leader accepts mutations. Every replica applies committed
entries. The distinction between **committed**, **applied** and **recoverable**
matters throughout these flows. See [correctness](correctness.md) for the
expected behavior and how to verify it.

## Ownership and startup

| Component | Owns |
|---|---|
| [Process](../cmd/main.go) and [configuration](../internal/configuration/loader.go) | YAML overlays, service wiring, startup deadline and signals |
| [Transport](../internal/transport/server.go) | Separate client and peer gRPC servers and handler registration |
| [Command processor](../internal/command/processor.go) and [batcher](../internal/command/batcher.go) | Validation, read/write routing, pending replies and proposal formation |
| [Coordinator](../internal/raft/coordinator/coordinator.go) | Raft event loop, application progress, read waiters, join and promotion |
| [Node](../internal/raft/node.go) and [peer client](../internal/raft/client.go) | etcd/raft node, peer addresses, outbound queues and RPCs |
| [Raft storage](../internal/raft/storage.go) | WAL, snapshot files and the Raft library's in-memory log |
| [State machine](../internal/statemachine/statemachine.go) and [store](../internal/storage/service.go) | Applying commands, notifying callers and capturing or restoring key-value data |

The process loads [base settings](../internal/static/application.yml) and
the `APP_PROFILE` overlay. Metrics can start before Raft. The
[node configuration](../internal/raft/config.go) opens storage, bootstraps
fresh voters with `StartNode` or calls `RestartNode` for saved state or a
joining node. A joining node requests admission from peers.

The peer server starts before the coordinator. The coordinator attempts
application recovery, restores peer state and starts the event, metrics
and promotion loops. During `WaitForQuorum` a leader requests a read index.
A follower asks the leader for an index and waits for local application.
After this check the process launches peer reconciliation, starts the client
listener and logs `Database Ready`. A timeout can end the process with status
zero. Even a ready node can have incorrect data after recovery.

## Writes

```mermaid
sequenceDiagram
    participant C as Client
    participant P as Processor and batcher
    participant R as Leader coordinator
    participant W as Leader WAL
    participant F as Raft peers
    participant S as State machine
    C->>P: SET or DELETE
    P->>P: Validate, check leader, queue and flush
    P->>R: Propose serialized BatchedCommands
    R->>W: SaveReady and sync when required
    R->>F: Replicate via peer queues
    F-->>R: Replication acknowledgements
    R->>R: Process Ready with committed entries
    R->>S: Apply each command in order
    S-->>P: HandleApplied for each event ID
    P-->>C: Command result if still waiting
```

The [unary RPC](../internal/transport/protos/command_events.proto) carries
one operation. The [handler](../internal/transport/handler/command.go)
maps errors such as a follower write to gRPC status and details. A normal
response can also carry `success=false` and an error. Read both channels.

Before batching, the processor checks the key and requires a selected
value type for SET. The leader batches writes
until 35 commands or 20 ms by default. A flush filters expired callers,
then a goroutine registers each remaining reply channel by client-supplied
`event_id` and proposes one encoded batch. The proposal inherits the earliest
deadline, or a 30-second fallback when no caller has a deadline.

A proposal error can fail all remaining callers. After admission, client
cancellation cannot retract an entry. Each replica executes the committed
batch in order and invokes callbacks for individual commands. Pending replies
are local to each process. ID reuse can overwrite a waiter, and successful
delivery leaves the registration in the map. This internal batching provides
neither a client transaction nor retry deduplication.

### What a Ready contains

The [main loop](../internal/raft/coordinator/loop.go) handles ticks, incoming
peer messages via `Step`, and work returned by etcd/raft in `Ready`.
Replication and commit can span several Ready cycles. For each cycle the
coordinator performs these steps in order.

1. `SaveReady` handles an incoming snapshot, appends each new entry and
   changed hard state (term, vote and commit) to the WAL, and updates
   `MemoryStorage`. With the default `raft.wal.no-sync: true`, tidwall/wal
   skips per-write sync. `rd.MustSync` still triggers an explicit WAL sync
   before outbound messages. Membership and snapshot paths also sync
   separately. A failure returned by `SaveReady` stops the main loop.
2. Check [snapshot recipients](#snapshots-and-restart) and enqueue outbound
   Raft messages. A peer processes incoming messages through its own
   coordinator and persistence path.
3. Restore a received snapshot into the application store, then match
   returned read states with waiting requests.
4. [Apply committed entries](../internal/raft/coordinator/apply.go). Normal
   entries go to the state machine, including a fallback decoder for a
   single command. Configuration entries update membership. Applied index
   changes can release read waiters.
5. Call `Advance`, then check the automatic snapshot threshold. Some apply
   errors are logged while progress advances. This is a correctness gap.

## Reads

```mermaid
flowchart TD
    G[GET on a replica] --> M{Read mode}
    M -->|Lease| L{Local leader?}
    L -->|No| N[Reject follower read]
    L -->|Yes| I[Request lease-based ReadIndex]
    M -->|Quorum| Q[Request safe ReadIndex through leader]
    I --> R[Match ReadState by request context]
    Q --> R
    R --> A{Local applied index reached?}
    A -->|No| W[Wait for application or deadline]
    W -->|Applied| V[Look up key locally]
    W -->|Expired| T[Return error]
    A -->|Yes| V
    V --> D[Return typed value or NotFound]
```

The default lease mode enables quorum checking but relies on leader timing.
Quorum mode allows followers to request a read barrier via Raft. Unlike the
startup check, a regular follower GET calls the local Raft node's
`ReadIndex`. The [coordinator](../internal/raft/coordinator/propose.go)
registers a waiter with a [locally generated context](../internal/raft/ops/readindex.go)
such as `read-1`. Two followers can send the same context to the leader.

A read state carries the index the replica must reach. The coordinator
can complete the waiter immediately or when application catches up.
The processor then reads the local store. A valid barrier cannot detect
an incorrectly restored store. See [read checks](correctness.md#read-freshness-and-progress).

## Snapshots and restart

The [snapshot trigger](../internal/raft/coordinator/snapshot.go) compares
applied progress with the last snapshot index. The default interval is
30,000 Raft entries. Automatic and manual snapshots record the current
voters and learners in Raft's `ConfState`.

The [Raft loop](../internal/raft/coordinator/loop.go) handles manual requests
between Ready batches. When a leader [adds or promotes a peer](../internal/raft/coordinator/apply.go),
it captures at the index of the change, before applying the next entry.
This keeps the image, voter list and index together. Local capture skips an
empty keyspace. Snapshot work delays ticks, incoming messages, heartbeats and
subsequent writes. With the default 100 ms tick and 10 election ticks,
followers can start an election after about a second without a heartbeat.

Before manual, membership or transfer capture, a multi-voter leader suspends
lease reads for the current term. A direct GET returns gRPC `Unavailable`.
The leader also rejects a follower's forwarded `MsgReadIndex`. That peer
RPC error leaves the follower without a read index. Quorum reads use the
client's deadline when supplied. Otherwise the coordinator limits the wait
to `raft.timeout` (10 seconds by default) and returns `DeadlineExceeded`
if no result arrives. Closing a pending read during shutdown returns an
error instead of releasing the read with index zero.

After capture, the [coordinator](../internal/raft/coordinator/snapshot_lease.go)
tags ordinary heartbeats with a fresh identifier. Raft echoes it back.
Reads resume when the voting configuration confirms a quorum in the same
term within one election timeout. The leader counts its own vote.
Expired rounds and new captures get a new identifier. This works on an
idle cluster and adds no WAL entry. An election in a new term follows
Raft's normal leadership rules.

Periodic capture and other process pauses still carry the
[timing risk of lease reads](correctness.md#read-freshness-and-progress).

The store serializes the whole keyspace. Storage writes and syncs a separate
file under `snapshot/`, then records metadata in `wal/` and syncs the WAL.

Memory compaction and disk reclamation are separate. Saving the snapshot
removes index mappings through its index. Later `Compact` can fail to find
a physical WAL position for the older cutoff, leaving old records on disk.

```mermaid
flowchart TD
    O[Open saved storage] --> P[Scan WAL records in physical order]
    P --> S[Select readable snapshot and later entries]
    S --> M[Rebuild Raft MemoryStorage and hard state]
    M --> C[Supply hard state and latest saved membership through InitialState]
    C --> R[Restart Raft with recovered applied index]
    R --> A[Restore stored application snapshot]
    A --> E[Rescan WAL with EntriesAfter]
    E --> K[Replay commands into local store]
    K --> Q[Start loops and wait for quorum]
    A -->|Restore error logged| Q
    Q -->|Ready| G[Start client listener]
    Q -->|Timeout| X[Shut down]
```

Two recovery paths must agree. [Storage replay](../internal/raft/storage.go)
reconstructs the log and reports the larger of snapshot index and commit
as applied to Raft. Raft reads the hard state and latest saved membership
through `InitialState`, even when the WAL contains no snapshot. A peer named
in the saved snapshot receives its original bytes, index, term, voters and
learners, even if a learner has since become a voter.

Raft rejects a snapshot that omits the recipient. For a member admitted
after capture, the [coordinator](../internal/raft/coordinator/snapshot_transfer.go)
serializes a separate image after saving the Ready and before applying its
entries. It uses the last applied index, the log term at that index and the
applied membership. The sender keeps its saved snapshot and log intact.
If capture fails or the coordinator detected gaps during recovery or
application, it withholds the new image and reports failure to Raft for retry.

The recipient persists and restores the image, then replication continues
after its index. An indexed zero-byte protobuf represents an empty keyspace.
The recipient writes the empty file and clears any previous keys on install
and restart.

[Application recovery](../internal/raft/coordinator/apply.go) separately
restores the original bytes and scans WAL records after the stored snapshot
through commit. It uses `replayEntry` and `applyToStorage`, bypassing live
callbacks. Scanning physical entries does not reconstruct the logical log
when a later term replaces a suffix. Restore errors can be logged during
startup and replay errors can be skipped. See [recovery checks](correctness.md#recovery-and-membership).

## Failover and membership

```mermaid
sequenceDiagram
    participant C as Client
    participant A as Original leader
    participant B as Remaining voters
    C->>A: Submit write
    Note over A: Pause or lose connectivity
    C-->>C: Deadline expires, outcome unknown
    B->>B: Elect a leader with a majority
    C->>B: Send a new operation to the new leader
    B-->>C: Result after application
    Note over A: Resume and reconnect
    B->>A: Reconcile log or send snapshot
    A->>A: Apply committed history
    C->>B: Check state before deciding on a retry
```

This shows the recovery path when a majority can communicate. A paused
leader can briefly retain an obsolete view on resume. A pending response
channel does not move with leadership.

The leader can propose admission as a learner. The promotion loop checks
replication progress, pause state and lag before proposing a voter change.
[Applying a configuration change](../internal/raft/coordinator/apply.go)
updates Raft, saves membership and adjusts peer senders and clients.
Membership IDs and routable addresses are different pieces of state.
After startup, `ReconcileConfiguredPeers` can propose adding or removing
members using the local peer map. Stale addresses can put a runtime-added
voter at risk after a leadership change.

On interrupt or SIGTERM, the process stops transport, command processing,
the coordinator and metrics in that order. The coordinator attempts
leadership transfer when applicable, waits for in-flight work, cancels read
waiters, drains peer queues and stops the node. Shutdown races remain open.

## Where multiple groups would change the design

Every key currently shares a leader, log, commit index and snapshot
boundary. A future design could assign key ranges to separate Raft groups.
It would need range routing, group-specific persistence and request identity,
fair scheduling of shared transport and explicit cross-range semantics.
A single hot range could still saturate one leader. Measure that workload
and prove independent recovery before selecting a design.

## Architectural decisions

Record a design choice in the issue or pull request where it was made.
Link the evidence behind the decision and answer four questions.

1. What problem are we solving?
2. What alternatives did we investigate?
3. What did we choose and why?
4. What would make us reconsider?

Reserve a separate file for decisions that span components, are costly
to reverse and depend on assumptions the code cannot explain. For example,
how long PulsarDB remembers request IDs for retries could affect the client
API, replicated state and snapshot format. Record which retry patterns
justify the retention period.
