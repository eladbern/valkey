# Formal model of cluster mode

A TLA+ specification of Valkey cluster mode, checked with the TLC model
checker. It models the code at tag 9.2.2:

- the cluster bus: header processing, `currentEpoch` and `configEpoch`,
  slot ownership, UPDATE messages, configEpoch collisions
- failure detection: PFAIL, failure reports, FAIL
- replica elections and `CLUSTER FAILOVER TAKEOVER`
- replication, with full sync as one step
- `nodes.conf` saves, crash and restart
- atomic slot migration (`CLUSTER MIGRATESLOTS` and the `SYNCSLOTS` protocol)

`notes/` has the protocol as read from the source, with file and line
references. The spec cites those lines in its comments.

## Files

| file | content |
|---|---|
| `ValkeyCluster.tla` | the specification |
| `models/MC.tla` | topologies used by the models |
| `models/*.cfg` | one TLC model each: topology, bounds, enabled faults, invariants |
| `models.json` | which models run in CI, and the expected result of each |
| `KNOWN.md` | violations the models find in 9.2.2 |
| `run.sh` | runs one model |
| `check.py` | runs a suite of models and compares with `models.json` |
| `trace.py` | prints a TLC counterexample as a short list of steps |

## Running

Java 11 or later and `tla2tools.jar`
(https://github.com/tlaplus/tlaplus/releases) are needed.

```
export TLA2TOOLS=/path/to/tla2tools.jar
./run.sh MigrHappy                 # one model
./check.py --suite pr              # the models CI runs on pull requests
./check.py --model MigrCancel      # one model, checked against models.json
./run.sh MigrCancel | ./trace.py   # show a counterexample
```

## How the model works

Each node keeps its own view: its epochs, the owner and configEpoch of every
slot and node, roles, and failure state. A node changes its view only when it
processes a message or runs a local action. The cluster bus is one FIFO queue
per ordered pair of nodes. Messages carry a header snapshot taken when they
are queued, as `clusterBuildMessageHdr` does.

Time is not modeled. Every timeout can fire whenever it is enabled, so the
model also explores timings that need a very slow or stopped node. Two
timing assumptions are written into the model, and both are marked in the
spec:

- A restarted node accepts no writes until it has heard from every running
  node. This stands for `CLUSTER_WRITABLE_DELAY`. The `nowritabledelay`
  fault removes it; `KNOWN.md` K3 shows what breaks then.
- A write is acknowledged only when no `nodes.conf` save is pending. Client
  replies are written after `clusterBeforeSleep` saved the config.

Faults are switched on per model with the `Faults` constant: crashes,
message loss, false failure suspicion, elections, `TAKEOVER`, the
best-effort config save mode, slot migration cancel, pause timeout and
migration link drops.

To keep the state space small the model also:

- sends a PING/PONG only when it carries something the receiver does not
  know yet (`NewToReceiver`)
- counts failure reports from every primary that suspects the node, instead
  of carrying report sets in gossip (unless the `gossipreports` fault is on)
- turns failure detection on only in models with elections or `TAKEOVER`
- does the AUTH and ESTABLISH handshake, and the fork snapshot, in one step

Large models run in TLC's simulation mode, which checks random behaviors
instead of all of them. A simulation run that finds nothing is weaker
evidence than an exhaustive run.

## Invariants

| invariant | meaning |
|---|---|
| `OneVotePerEpoch` | a primary votes at most once in an epoch |
| `OneWinnerPerEpoch` | at most one node wins an epoch (election, takeover or migration bump) |
| `EpochOrder` | a primary's configEpoch is at most its currentEpoch |
| `NoLostWrite` | every acknowledged write is stored on some node |
| `NoLostDurableWrite` | every write that reached all replicas (WAIT) is stored on some node |
| `NoSameEpochOwners` | two primaries that both own a slot have different configEpochs |
| `MigrationComplete` | after a successful migration the target has all the source's writes for the slots |

`NoLostWrite` does not hold when elections are on, because replication is
asynchronous. Models with elections check `NoLostDurableWrite` instead.

## CI

`.github/workflows/formal-cluster.yml` runs the `pr` suite on pull requests
that change cluster source files or this directory, and the `nightly` suite
once a day. A model fails CI when its result differs from `models.json`:
a new violation, or a known violation that no longer reproduces.

## Limits

The spec does not read the C code. A pull request that changes cluster
behavior needs a matching change to the spec for these checks to cover it.

Not modeled yet: legacy `SETSLOT` migration and `MIGRATE`, `ADDSLOTS` and
`DELSLOTS`, manual failover without `TAKEOVER`, replica migration between
shards, `FORGET`, `RESET`, partial resync, more than one migration at a
time, and client routing (`MOVED`, `ASK`).
