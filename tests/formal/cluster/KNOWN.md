# Known violations

Results of the models in `models.json` against the 9.2.2 code. A model with
an `expect` of `violation:<Invariant>` reproduces one of these. CI fails when
such a model stops reproducing its violation, so a fix shows up as a CI
failure that asks for this file and `models.json` to be updated.

## K1. CANCELSLOTMIGRATIONS after FAILOVER-GRANTED loses writes

Model: `MigrCancel`. Invariant: `NoLostWrite`.

1. Node 1 migrates slot 1 to node 2. Node 2 asks for failover and node 1
   sends FAILOVER-GRANTED (export state `failover-granted`).
2. The operator runs `CLUSTER CANCELSLOTMIGRATIONS` on node 1.
   `clusterCommandCancelSlotMigrations` cancels every in-progress export,
   including one in `failover-granted`, and `finishSlotMigrationJob`
   unpauses node 1.
3. Node 1 still owns slot 1 in its view and acknowledges a client write.
4. Node 2 received the grant and takes the slot with a higher configEpoch.
5. Node 1 learns this from node 2's PONG, gives up slot 1 and deletes its
   keys in the slot. The write from step 3 is on no node.

This needs no timing assumption: the cancel can come at any time.
Open upstream pull requests address it: valkey-io/valkey#5973 and #5418.

## K2. Pause timeout in FAILOVER-GRANTED loses writes

Model: `MigrPauseTimeout`. Invariant: `NoLostWrite`.

Same steps as K1, with the pause timing out in step 2 instead of a cancel.
The code logs `Write loss risk!` on this path
(`cluster_migrateslots.c`, export state `SLOT_EXPORT_FAILOVER_GRANTED`). It
needs the target's ownership claim to take longer than the pause (at least
2 s after the grant). The model has no time, so it always finds this.
Related upstream pull requests: valkey-io/valkey#5410 and #5977.

## K3. Source restart after FAILOVER-GRANTED relies on CLUSTER_WRITABLE_DELAY

Model: `MigrCrashSourceNoDelay`. Invariant: `NoLostWrite`.

1. Node 1 sends FAILOVER-GRANTED and node 2 takes slot 1 with a higher
   configEpoch.
2. Node 1 crashes before it hears node 2's claim. The export job and the
   pause are not persisted.
3. Node 1 restarts. Its `nodes.conf` says it owns slot 1, so it accepts and
   acknowledges a write.
4. Node 1 then hears node 2's claim, gives up the slot and deletes the
   write.

The only guard is `CLUSTER_WRITABLE_DELAY` (2 s, `cluster_legacy.c`): a
restarted primary rejects queries for 2 s. The writes are safe only if node
2's claim reaches node 1 within those 2 s. Nothing logs this path. The other
migration models assume the delay is enough (fault `nowritabledelay` off).

## Checked and not reproduced

| model | what it covers |
|---|---|
| `MigrHappy` | migration with client writes, no faults |
| `MigrLinkDrop` | the migration connection drops at any point |
| `MigrCrashSource` | the source crashes and restarts at any point, with the writable delay assumption |
| `MigrCrashTarget` | the target crashes and restarts at any point |
| `MigrCrashDeferred` | as `MigrCrashTarget`, with the takeover's nodes.conf save in the next event loop |

| `ElectTwo` | primary 1 crashes, replicas 4 and 5 compete (simulation) |
| `ElectTwoDeferred` | as `ElectTwo`, elections run from `clusterBeforeSleep`, replicas crash too (simulation) |
| `ElectTwoSuspect` | as `ElectTwo`, with false suspicion and message loss (simulation) |
| `MigrFailover` | migration while the target crashes and its replica is elected (simulation) |

The migration models hold within their bounds (3 nodes, 1 migrated slot, at most 2
writes, 1 crash) and its two timing assumptions (see README.md).
