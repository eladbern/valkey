---- MODULE MC ----
\* Topologies and fault sets used by the model configs in this directory.
EXTENDS ValkeyCluster

\* Three primaries, one slot each.
P3_PrimaryOf == <<0, 0, 0>>
P3_Owner     == <<1, 2, 3>>

\* Three primaries, node 4 is a replica of node 2 (the migration target).
P3R1_PrimaryOf == <<0, 0, 0, 2>>
P3R1_Owner     == <<1, 2, 3>>

\* Three primaries, node 4 is a replica of node 1.
P3R1a_PrimaryOf == <<0, 0, 0, 1>>

\* Three primaries, nodes 4 and 5 are replicas of node 1.
P3R2_PrimaryOf == <<0, 0, 0, 1, 1>>

\* Reachability checks. Each one must be violated, which shows the
\* model reaches the state (the other invariants are not vacuous).
NotMigrated == ~(exp.st = "success" /\ imp[MigrTarget] = "success"
                 /\ \A n \in Nodes : \A s \in MigrSlots : owner[n][s] = MigrTarget
                 /\ \E w \in acked : w.slot \in MigrSlots /\ w.node = MigrSource)
NoCrashAfterGrant == ~(crashes > 0 /\ imp[MigrTarget] = "success" /\ MigrTarget \in up
                       /\ \A n \in Nodes : owner[n][1] = MigrTarget)
NotFailedOver == winners = {} \/ \A w \in winners : w[2] = MigrTarget
====
