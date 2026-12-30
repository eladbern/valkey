--------------------------- MODULE ValkeyCluster ---------------------------
(***************************************************************************)
(* Model of Valkey cluster mode at tag 9.2.2.                              *)
(*                                                                         *)
(* Covers the cluster bus (header processing, epochs, slot ownership,      *)
(* UPDATE), failure detection (PFAIL, failure reports, FAIL), replica      *)
(* elections, CLUSTER FAILOVER TAKEOVER, replication, nodes.conf           *)
(* persistence with crash/restart, and atomic slot migration               *)
(* (CLUSTER MIGRATESLOTS / SYNCSLOTS).                                     *)
(*                                                                         *)
(* Each node keeps its own view of the cluster. Nothing global is read by  *)
(* a node, except full sync, which copies the primary's data in one step.  *)
(* Time is not modeled: every timeout may fire whenever it is enabled.     *)
(*                                                                         *)
(* Source references are to src/ files at 9.2.2. notes/ has the details.  *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, Sequences, TLC

CONSTANTS
    N,              \* nodes are 1..N; a larger id is a larger node name
    K,              \* slots are 1..K
    InitPrimaryOf,  \* <<p1, ..., pN>>: 0 for a primary, else the primary's id
    InitOwner,      \* <<o1, ..., oK>>: initial owner of each slot
    MaxEpoch,       \* bound on currentEpoch
    MaxWrites,      \* bound on client writes
    WriteSlots,     \* slots that receive client writes
    MaxCrashes,     \* bound on crashes
    Crashable,      \* nodes that may crash
    MaxElections,   \* bound on started elections
    MaxBusQueue,    \* bound on messages queued on one bus link
    MigrSource,     \* atomic slot migration source, 0 = no migration
    MigrTarget,     \* atomic slot migration target
    MigrSlots,      \* slots to migrate
    Faults          \* enabled faults, see FaultNames

FaultNames ==
    { "crash",          \* a node crashes and later restarts from nodes.conf
      "suspect",        \* a node may suspect (PFAIL) a node that is up
      "loss",           \* a bus message is lost (link reset)
      "failover",       \* automatic replica elections
      "takeover",       \* CLUSTER FAILOVER TAKEOVER
      "deferredsave",   \* actions run from clusterBeforeSleep save in the next loop
      "besteffort",     \* cluster-config-save-behavior best-effort: votes may not be saved
      "cancel",         \* CLUSTER CANCELSLOTMIGRATIONS
      "pausetimeout",   \* the source's write pause times out
      "migrlinkdrop",   \* the migration connection drops
      "replmigration",  \* cluster-allow-replica-migration yes
      "gossipreports",  \* failure reports travel in gossip; else see MarkFail
      "nowritabledelay" \* a restarted node accepts writes before hearing from peers
    }

ASSUME Faults \subseteq FaultNames

Nodes == 1..N
Slots == 1..K
None  == 0
F(x)  == x \in Faults

Max(a, b) == IF a > b THEN a ELSE b
Last(q) == q[Len(q)]
MaxSet(S) == CHOOSE x \in S : \A y \in S : x >= y

VARIABLES
    up,          \* set of running nodes
    role,        \* role[n] \in {"P","R"}: n's own role
    prim,        \* prim[n]: n's own primary (None if primary)
    shard,       \* shard[n]: shard id of n (ids are node ids)
    curEpoch,    \* curEpoch[n]: currentEpoch
    cfg,         \* cfg[n][m]: n's view of m's configEpoch
    owner,       \* owner[n][s]: n's view of the owner of slot s
    vRole,       \* vRole[n][m]: n's view of m's role
    vPrim,       \* vPrim[n][m]: n's view of m's primary
    fst,         \* fst[n][m] \in {"ok","pfail","fail"}
    reports,     \* reports[n][m]: nodes that reported m as failing to n
    lastVote,    \* lastVote[n]: lastVoteEpoch
    elec,        \* elec[n]: replica election in progress
    disk,        \* disk[n]: nodes.conf contents
    dirty,       \* dirty[n]: state changed, nodes.conf save pending
    bus,         \* bus[<<a,b>>]: cluster bus FIFO from a to b
    data,        \* data[n][s]: write ids stored on n for slot s
    acked,       \* acknowledged client writes [id, slot, node]
    nextW,       \* next write id
    rq,          \* rq[r]: replication stream to replica r
    exp,         \* export job on MigrSource
    imp,         \* imp[n]: import job state on n (target or target replica)
    importing,   \* importing[n]: slots whose keys are hidden on n
    paused,      \* paused[n]: client writes paused for slot migration
    conn,        \* migration connection open
    mS2T,        \* migration connection, source to target
    mT2S,        \* migration connection, target to source
    votes,       \* history: <<voter, epoch, candidate>> votes granted
    winners,     \* history: <<epoch, node>> election and takeover wins
    crashes,     \* number of crashes so far
    nElections,  \* number of elections started
    migrStarted, \* the migration was started
    durable,     \* history: write ids stored on every replica of their primary
    heard        \* heard[n]: nodes n received a header from since it started

busVars   == <<bus>>
dataVars  == <<data, acked, nextW, rq>>
migrVars  == <<exp, imp, importing, paused, conn, mS2T, mT2S, migrStarted>>
ghostVars == <<votes, winners, crashes, nElections, durable>>
viewVars  == <<curEpoch, cfg, owner, vRole, vPrim, fst, reports, lastVote, elec>>
nodeVars  == <<up, role, prim, shard>>
vars == <<nodeVars, viewVars, disk, dirty, busVars, dataVars, migrVars, ghostVars, heard>>

-----------------------------------------------------------------------------
(* Helpers *)

Links == {l \in Nodes \X Nodes : l[1] # l[2]}

\* n's view: m is a primary that owns at least one slot (nodeIsVotingPrimary).
VotingPrimary(n, m) == vRole[n][m] = "P" /\ \E s \in Slots : owner[n][s] = m

\* cluster->size as seen by n.
Size(n)   == Cardinality({m \in Nodes : VotingPrimary(n, m)})
Quorum(n) == Size(n) \div 2 + 1

\* The primary whose slots n serves (myself if primary, else my primary).
Cur(n) == IF role[n] = "P" THEN n ELSE prim[n]

SlotsOf(n, m) == {s \in Slots : owner[n][s] = m}

\* nodeEpoch(myself): a replica advertises its primary's configEpoch.
NodeEpoch(n) == IF role[n] = "P" THEN cfg[n][n] ELSE cfg[n][prim[n]]

NoElec == [active |-> FALSE, epoch |-> 0, acks |-> {}]

\* All bus messages share one record shape.
Msg(t, from, ce, cfgE, pr, sl, susp, about) ==
    [t |-> t, from |-> from, ce |-> ce, cfgE |-> cfgE, prim |-> pr,
     slots |-> sl, susp |-> susp, about |-> about]

NoHdr == Msg("none", 0, 0, 0, 0, {}, {}, 0)

\* Header built when a message is queued (clusterBuildMessageHdr).
Hdr(n, t, about) ==
    Msg(t, n, curEpoch[n], NodeEpoch(n), prim[n], SlotsOf(n, Cur(n)),
        {m \in Nodes : fst[n][m] # "ok"}, about)

Send(b, a, c, m) == [b EXCEPT ![<<a, c>>] = Append(@, m)]
Bcast(b, a, m) == [l \in Links |-> IF l[1] = a THEN Append(b[l], m) ELSE b[l]]

DiskRec(n) ==
    [role |-> role[n], prim |-> prim[n], shard |-> shard[n],
     ce |-> curEpoch[n], cfg |-> cfg[n], owner |-> owner[n],
     vRole |-> vRole[n], vPrim |-> vPrim[n], lastVote |-> lastVote[n]]

\* Save nodes.conf (with fsync) as part of this step. Used after every
\* state change that is saved before the event loop writes to sockets.
SaveNow(n) ==
    /\ disk'  = [disk EXCEPT ![n] = DiskRec(n)']
    /\ dirty' = [dirty EXCEPT ![n] = FALSE]

\* Save in the next clusterBeforeSleep. clusterBeforeSleep clears
\* todo_before_sleep before it handles failover and slot migration
\* (cluster_legacy.c:7250-7275), so the save requested there waits for the
\* next loop. Messages queued in the same step (an AUTH_REQUEST, the
\* replication stream) are written before that save. Later bus messages and
\* client replies are written after it (SendHB and Write require ~dirty).
SaveLater(n) ==
    IF F("deferredsave")
    THEN /\ dirty' = [dirty EXCEPT ![n] = TRUE]
         /\ UNCHANGED disk
    ELSE SaveNow(n)

ExpInProgress == exp.st \in {"connecting", "wait_snap", "streaming", "paused", "granted"}
ImpInProgress(n) == imp[n] \in {"wait_ack", "recv_snap", "wait_paused", "failover_req"}

-----------------------------------------------------------------------------
(* Initial state: a stable cluster with distinct configEpochs. *)

InitRole == [n \in Nodes |-> IF InitPrimaryOf[n] = 0 THEN "P" ELSE "R"]
InitShard(n) == IF InitPrimaryOf[n] = 0 THEN n ELSE InitPrimaryOf[n]
InitCfg(m) == IF InitPrimaryOf[m] = 0 THEN m ELSE 0
InitEpoch == MaxSet({InitCfg(m) : m \in Nodes})

Init ==
    /\ up = Nodes
    /\ role = InitRole
    /\ prim = [n \in Nodes |-> InitPrimaryOf[n]]
    /\ shard = [n \in Nodes |-> InitShard(n)]
    /\ curEpoch = [n \in Nodes |-> InitEpoch]
    /\ cfg = [n \in Nodes |-> [m \in Nodes |-> InitCfg(m)]]
    /\ owner = [n \in Nodes |-> [s \in Slots |-> InitOwner[s]]]
    /\ vRole = [n \in Nodes |-> InitRole]
    /\ vPrim = [n \in Nodes |-> [m \in Nodes |-> InitPrimaryOf[m]]]
    /\ fst = [n \in Nodes |-> [m \in Nodes |-> "ok"]]
    /\ reports = [n \in Nodes |-> [m \in Nodes |-> {}]]
    /\ lastVote = [n \in Nodes |-> 0]
    /\ elec = [n \in Nodes |-> NoElec]
    /\ disk = [n \in Nodes |->
                 [role |-> InitRole[n], prim |-> InitPrimaryOf[n], shard |-> InitShard(n),
                  ce |-> InitEpoch, cfg |-> [m \in Nodes |-> InitCfg(m)],
                  owner |-> [s \in Slots |-> InitOwner[s]],
                  vRole |-> InitRole, vPrim |-> [m \in Nodes |-> InitPrimaryOf[m]],
                  lastVote |-> 0]]
    /\ dirty = [n \in Nodes |-> FALSE]
    /\ bus = [l \in Links |-> <<>>]
    /\ data = [n \in Nodes |-> [s \in Slots |-> {}]]
    /\ acked = {}
    /\ nextW = 1
    /\ rq = [n \in Nodes |-> <<>>]
    /\ exp = [st |-> "none"]
    /\ imp = [n \in Nodes |-> "none"]
    /\ importing = [n \in Nodes |-> {}]
    /\ paused = [n \in Nodes |-> FALSE]
    /\ conn = FALSE
    /\ mS2T = <<>>
    /\ mT2S = <<>>
    /\ migrStarted = FALSE
    /\ votes = {}
    /\ winners = {}
    /\ crashes = 0
    /\ nElections = 0
    /\ durable = {}
    /\ heard = [n \in Nodes |-> Nodes]

-----------------------------------------------------------------------------
(* Client writes and replication *)

\* Replicas of n in the real topology.
ReplicasOf(n) == {r \in Nodes : role[r] = "R" /\ prim[r] = n /\ r \in up}

FeedReplicas(q, n, item) ==
    [r \in Nodes |-> IF r \in ReplicasOf(n) THEN Append(q[r], item) ELSE q[r]]

\* A client write to slot s accepted by n (getNodeByQuery: n owns s,
\* the slot is not importing on n, and writes are not paused).
Write(n, s) ==
    /\ n \in up
    /\ nextW <= MaxWrites
    /\ role[n] = "P"
    /\ owner[n][s] = n
    /\ s \notin importing[n]
    /\ ~paused[n]
    \* the reply is written in beforeSleep after clusterBeforeSleep saved
    \* nodes.conf, so a write is never acked while a save is pending
    /\ ~dirty[n]
    \* CLUSTER_WRITABLE_DELAY (cluster_legacy.c:7514): a restarted node
    \* rejects queries for 2 s. The model assumes that is enough to hear
    \* from every running node.
    /\ F("nowritabledelay") \/ (up \ {n}) \subseteq heard[n]
    /\ data' = [data EXCEPT ![n][s] = @ \cup {nextW}]
    /\ acked' = acked \cup {[id |-> nextW, slot |-> s, node |-> n]}
    /\ nextW' = nextW + 1
    /\ rq' = FeedReplicas(rq, n, [t |-> "data", slot |-> s, ws |-> {nextW}])
    \* clusterFeedSlotExportJobs: writes to migrating slots go to the target
    \* once the snapshot has started.
    /\ mS2T' = IF n = MigrSource /\ s \in MigrSlots /\ conn
                  /\ exp.st \in {"streaming", "paused", "granted"}
               THEN Append(mS2T, [t |-> "data", slot |-> s, ws |-> {nextW}])
               ELSE mS2T
    /\ UNCHANGED <<nodeVars, viewVars, disk, dirty, busVars,
                   exp, imp, importing, paused, conn, mT2S, migrStarted, ghostVars, heard>>

\* WAIT: a write is durable once every other node of its shard has it.
MarkDurable(w) ==
    /\ w \in acked
    /\ w.id \notin durable
    /\ w.node \in up
    /\ role[w.node] = "P"
    /\ \E r \in Nodes \ {w.node} : shard[r] = shard[w.node]
    /\ \A r \in Nodes \ {w.node} : shard[r] = shard[w.node] => w.id \in data[r][w.slot]
    /\ durable' = durable \cup {w.id}
    /\ UNCHANGED <<nodeVars, viewVars, disk, dirty, busVars, dataVars, migrVars,
                   votes, winners, crashes, nElections, heard>>

\* A replica applies the next item of its replication stream.
ReplApply(r) ==
    /\ r \in up
    /\ rq[r] # <<>>
    /\ LET it == Head(rq[r]) IN
       /\ data' = CASE it.t = "data" -> [data EXCEPT ![r][it.slot] = @ \cup it.ws]
                    [] it.t = "del"  -> [data EXCEPT ![r][it.slot] = {}]
                    [] OTHER         -> data
       /\ importing' = CASE it.t = "establish" -> [importing EXCEPT ![r] = @ \cup MigrSlots]
                         [] it.t = "finish"    -> [importing EXCEPT ![r] = @ \ MigrSlots]
                         [] OTHER              -> importing
       /\ imp' = CASE it.t = "establish" -> [imp EXCEPT ![r] = "tracking"]
                   [] it.t = "finish"    -> [imp EXCEPT ![r] = "none"]
                   [] OTHER              -> imp
       \* chained replicas get the same stream
       /\ rq' = [FeedReplicas(rq, r, it) EXCEPT ![r] = Tail(rq[r])]
    /\ UNCHANGED <<nodeVars, viewVars, disk, dirty, busVars, acked, nextW,
                   exp, paused, conn, mS2T, mT2S, migrStarted, ghostVars, heard>>

\* Full sync of replica r from its primary (also covers PSYNC after a
\* reconnect, which ends in the same data). Keys, importing marks and the
\* tracking job come from the primary's RDB (RDB_OPCODE_SLOT_IMPORT).
FullSync(r) ==
    /\ r \in up
    /\ role[r] = "R"
    /\ prim[r] \in up
    /\ role[prim[r]] = "P"
    /\ data[r] # data[prim[r]] \/ importing[r] # importing[prim[r]]
    /\ data' = [data EXCEPT ![r] = data[prim[r]]]
    /\ importing' = [importing EXCEPT ![r] = importing[prim[r]]]
    /\ imp' = [imp EXCEPT ![r] = IF importing[prim[r]] # {} THEN "tracking" ELSE "none"]
    /\ rq' = [rq EXCEPT ![r] = <<>>]
    /\ UNCHANGED <<nodeVars, viewVars, disk, dirty, busVars, acked, nextW,
                   exp, paused, conn, mS2T, mT2S, migrStarted, ghostVars, heard>>

-----------------------------------------------------------------------------
(* Cluster bus: header processing                                          *)
(* clusterProcessPacket, cluster_legacy.c:4258-4882                         *)

\* Ownership result of clusterUpdateSlotsConfigWith(sender, E, claimed) on n,
\* given n's owner and epoch views ow, cf (cluster_legacy.c:3341-3665).
\* clusterSlotFailoverGranted (cluster_migrateslots.c:1314) lets the
\* migration target take the slot whatever its epoch.
FailoverGranted(n, s, sender) ==
    n = MigrSource /\ exp.st = "granted" /\ sender = MigrTarget /\ s \in MigrSlots

Taken(n, ow, cf, sender, E, claimed, s) ==
    /\ s \in claimed
    /\ ow[s] # sender
    /\ (ow[s] = None \/ cf[ow[s]] < E \/ FailoverGranted(n, s, sender))

NewOwner(n, ow, cf, sender, E, claimed) ==
    [s \in Slots |-> IF Taken(n, ow, cf, sender, E, claimed, s) THEN sender ELSE ow[s]]

\* Export side reaction to an ownership change on the source
\* (clusterUpdateSlotExportsOnOwnershipChange, cluster_migrateslots.c:2046).
ExportAfter(ow) ==
    IF ~ExpInProgress THEN exp
    ELSE IF \A s \in MigrSlots : ow[s] = MigrTarget THEN [st |-> "success"]
    ELSE IF \A s \in MigrSlots : ow[s] = MigrSource THEN exp
    ELSE [st |-> "failed"]

\* Process a PING/PONG header from s on n.
RecvHB(n, s) ==
    /\ n \in up
    /\ bus[<<s, n>>] # <<>>
    /\ Head(bus[<<s, n>>]).t = "hb"
    /\ LET m == Head(bus[<<s, n>>])
           claimsP == m.prim = None
           wasP == vRole[n][s] = "P"
           ce1 == Max(curEpoch[n], m.ce)
           cfS == IF claimsP /\ m.cfgE > cfg[n][s] THEN m.cfgE ELSE cfg[n][s]
           cf1 == [cfg[n] EXCEPT ![s] = cfS]
           \* an election is aborted when a primary with a configEpoch
           \* >= the election epoch is seen (L4368)
           abortElec == elec[n].active /\ claimsP /\ cfS >= elec[n].epoch
           P == m.prim
           \* stale replica claim from a former primary: ignore the packet (L4651)
           stale == ~claimsP /\ wasP /\ P # None /\ shard[P] = shard[s]
                    /\ (cfg[n][s] > m.cfgE \/ cfg[n][P] > m.cfgE)
           \* role change: failover in s's shard moves s's slots to P (L4669)
           shardFailover == ~claimsP /\ wasP /\ P # None /\ shard[P] = shard[s]
                            /\ vRole[n][P] = "R"
           ow1 == CASE claimsP -> owner[n]
                    [] shardFailover ->
                          [x \in Slots |-> IF owner[n][x] = s THEN P ELSE owner[n][x]]
                    [] ~claimsP /\ wasP /\ (P = None \/ shard[P] # shard[s]) ->
                          [x \in Slots |-> IF owner[n][x] = s THEN None ELSE owner[n][x]]
                    [] OTHER -> owner[n]
           cf2 == IF shardFailover THEN [cf1 EXCEPT ![P] = m.cfgE] ELSE cf1
           vr1 == IF claimsP THEN [vRole[n] EXCEPT ![s] = "P"]
                  ELSE IF shardFailover THEN [vRole[n] EXCEPT ![s] = "R", ![P] = "P"]
                  ELSE [vRole[n] EXCEPT ![s] = "R"]
           vp1 == IF claimsP THEN [vPrim[n] EXCEPT ![s] = None]
                  ELSE IF shardFailover THEN [vPrim[n] EXCEPT ![s] = P, ![P] = None]
                  ELSE [vPrim[n] EXCEPT ![s] = P]
           \* slot update (L4812-4870)
           doSlots == claimsP /\ (~wasP \/ {x \in Slots : ow1[x] = s} # m.slots)
           ow2 == IF doSlots THEN NewOwner(n, ow1, cf2, s, m.cfgE, m.slots) ELSE ow1
           cur == Cur(n)
           lostToS == {x \in Slots : ow1[x] = cur /\ ow2[x] = s}
           newPrimary == doSlots /\ lostToS # {}
           curEmpty == cur = None \/ ~\E x \in Slots : ow2[x] = cur
           sameShard == shard[s] = shard[n]
           follow == newPrimary /\ curEmpty /\ (F("replmigration") \/ sameShard)
           \* first slot claimed by s whose owner has a newer epoch: send UPDATE
           staleSlots == {x \in m.slots : ow2[x] # s /\ ow2[x] # None /\ cf2[ow2[x]] > m.cfgE}
           updAbout == IF doSlots /\ staleSlots # {}
                       THEN ow2[CHOOSE x \in staleSlots : \A y \in staleSlots : x <= y]
                       ELSE None
           \* configEpoch collision (L2743): the smaller name moves
           collide == role[n] = "P" /\ claimsP /\ ~follow /\ cfS = cfg[n][n] /\ s > n
           ce2 == IF collide THEN ce1 + 1 ELSE ce1
           cf3 == IF collide THEN [cf2 EXCEPT ![n] = ce1 + 1] ELSE cf2
           \* gossip: failure reports from voting primaries (L3077-3225)
           voting == vr1[s] = "P" /\ \E x \in Slots : ow2[x] = s
           rep1 == [x \in Nodes |->
                      IF x = n \/ x = s THEN reports[n][x]
                      ELSE IF x \in m.susp
                           THEN IF voting /\ fst[n][x] # "fail"
                                THEN reports[n][x] \cup {s} ELSE reports[n][x]
                           ELSE reports[n][x] \ {s}]
           \* s answered: clear PFAIL, and FAIL of a node with no slots (L4607, L2913)
           fs1 == IF fst[n][s] = "pfail" \/ (fst[n][s] = "fail" /\ ~voting)
                  THEN [fst[n] EXCEPT ![s] = "ok"] ELSE fst[n]
       IN
       /\ IF stale
          THEN /\ curEpoch' = [curEpoch EXCEPT ![n] = ce1]
               /\ cfg' = [cfg EXCEPT ![n] = cf1]
               /\ elec' = IF abortElec THEN [elec EXCEPT ![n] = NoElec] ELSE elec
               /\ bus' = [bus EXCEPT ![<<s, n>>] = Tail(@)]
               /\ UNCHANGED <<owner, vRole, vPrim, fst, reports, role, prim, shard,
                              data, rq, exp, imp, importing, paused, conn, mS2T, mT2S>>
          ELSE
          /\ curEpoch' = [curEpoch EXCEPT ![n] = ce2]
          /\ cfg' = [cfg EXCEPT ![n] = cf3]
          /\ owner' = [owner EXCEPT ![n] = ow2]
          /\ vRole' = [vRole EXCEPT ![n] = IF follow THEN [vr1 EXCEPT ![n] = "R"] ELSE vr1]
          /\ vPrim' = [vPrim EXCEPT ![n] = IF follow THEN [vp1 EXCEPT ![n] = s] ELSE vp1]
          /\ reports' = IF F("gossipreports") THEN [reports EXCEPT ![n] = rep1] ELSE reports
          /\ fst' = [fst EXCEPT ![n] = fs1]
          /\ elec' = IF abortElec \/ follow THEN [elec EXCEPT ![n] = NoElec] ELSE elec
          \* clusterSetPrimary: become a replica of s; data comes from full sync
          /\ role' = IF follow THEN [role EXCEPT ![n] = "R"] ELSE role
          /\ prim' = IF follow THEN [prim EXCEPT ![n] = s] ELSE prim
          /\ shard' = IF follow THEN [shard EXCEPT ![n] = shard[s]] ELSE shard
          \* a primary deletes keys of slots it lost (dirty slots, L3635-3661)
          /\ data' = IF role[n] = "P"
                     THEN [data EXCEPT ![n] = [x \in Slots |->
                             IF owner[n][x] = n /\ ow2[x] # n THEN {} ELSE data[n][x]]]
                     ELSE data
          /\ rq' = IF follow THEN [rq EXCEPT ![n] = <<>>] ELSE rq
          \* slot migration hooks on ownership change
          /\ exp' = IF n = MigrSource THEN ExportAfter(ow2) ELSE exp
          /\ paused' = IF n = MigrSource /\ ExpInProgress /\ ExportAfter(ow2).st \in {"success", "failed"}
                       THEN [paused EXCEPT ![n] = FALSE] ELSE paused
          /\ conn' = IF n = MigrSource /\ ExpInProgress /\ ExportAfter(ow2).st \in {"success", "failed"}
                     THEN FALSE ELSE conn
          /\ mS2T' = IF n = MigrSource /\ ExpInProgress /\ ExportAfter(ow2).st \in {"success", "failed"}
                     THEN <<>> ELSE mS2T
          /\ mT2S' = IF n = MigrSource /\ ExpInProgress /\ ExportAfter(ow2).st \in {"success", "failed"}
                     THEN <<>> ELSE mT2S
          \* clusterUpdateSlotImportsOnOwnershipChange: the target gives up when
          \* the source no longer owns the slots (cluster_migrateslots.c:1088)
          /\ imp' = IF ImpInProgress(n) /\ (follow \/ \E x \in MigrSlots : ow2[x] # MigrSource)
                    THEN [imp EXCEPT ![n] = IF follow THEN "tracking" ELSE "cleanup"]
                    ELSE imp
          /\ importing' = importing
          /\ LET b1 == [bus EXCEPT ![<<s, n>>] = Tail(@)] IN
             bus' = IF updAbout # None
                    THEN Send(b1, n, s, Msg("update", n, ce2, cf3[updAbout], None,
                                            {x \in Slots : ow2[x] = updAbout}, {}, updAbout))
                    ELSE b1
    /\ heard' = [heard EXCEPT ![n] = @ \cup {s}]
    /\ UNCHANGED <<up, lastVote, acked, nextW, migrStarted, ghostVars>>
    /\ SaveNow(n)

\* UPDATE message (L4955-4974).
RecvUpdate(n, s) ==
    /\ n \in up
    /\ bus[<<s, n>>] # <<>>
    /\ Head(bus[<<s, n>>]).t = "update"
    /\ LET m == Head(bus[<<s, n>>])
           x == m.about
           ce1 == Max(curEpoch[n], m.ce)
       IN
       IF x = n \/ cfg[n][x] >= m.cfgE
       THEN /\ bus' = [bus EXCEPT ![<<s, n>>] = Tail(@)]
            /\ curEpoch' = [curEpoch EXCEPT ![n] = ce1]
            /\ UNCHANGED <<cfg, owner, vRole, vPrim, role, prim, shard, data, rq,
                           exp, paused, conn, mS2T, mT2S, imp, heard>>
       ELSE
       LET cf1 == [cfg[n] EXCEPT ![x] = m.cfgE]
           ow2 == NewOwner(n, owner[n], cf1, x, m.cfgE, m.slots)
           cur == Cur(n)
           lost == {y \in Slots : owner[n][y] = cur /\ ow2[y] = x}
           curEmpty == cur = None \/ ~\E y \in Slots : ow2[y] = cur
           follow == lost # {} /\ curEmpty /\ (F("replmigration") \/ shard[x] = shard[n])
           done == n = MigrSource /\ ExpInProgress /\ ExportAfter(ow2).st \in {"success", "failed"}
       IN
       /\ bus' = [bus EXCEPT ![<<s, n>>] = Tail(@)]
       /\ curEpoch' = [curEpoch EXCEPT ![n] = ce1]
       /\ cfg' = [cfg EXCEPT ![n] = cf1]
       /\ owner' = [owner EXCEPT ![n] = ow2]
       /\ vRole' = [vRole EXCEPT ![n][x] = "P", ![n][n] = IF follow THEN "R" ELSE @]
       /\ vPrim' = [vPrim EXCEPT ![n][x] = None, ![n][n] = IF follow THEN x ELSE @]
       /\ role' = IF follow THEN [role EXCEPT ![n] = "R"] ELSE role
       /\ prim' = IF follow THEN [prim EXCEPT ![n] = x] ELSE prim
       /\ shard' = IF follow THEN [shard EXCEPT ![n] = shard[x]] ELSE shard
       /\ data' = IF role[n] = "P"
                  THEN [data EXCEPT ![n] = [y \in Slots |->
                          IF owner[n][y] = n /\ ow2[y] # n THEN {} ELSE data[n][y]]]
                  ELSE data
       /\ rq' = IF follow THEN [rq EXCEPT ![n] = <<>>] ELSE rq
       /\ exp' = IF n = MigrSource THEN ExportAfter(ow2) ELSE exp
       /\ paused' = IF done THEN [paused EXCEPT ![n] = FALSE] ELSE paused
       /\ conn' = IF done THEN FALSE ELSE conn
       /\ mS2T' = IF done THEN <<>> ELSE mS2T
       /\ mT2S' = IF done THEN <<>> ELSE mT2S
       /\ imp' = IF ImpInProgress(n) /\ (follow \/ \E y \in MigrSlots : ow2[y] # MigrSource)
                 THEN [imp EXCEPT ![n] = IF follow THEN "tracking" ELSE "cleanup"]
                 ELSE imp
    /\ UNCHANGED <<up, fst, reports, lastVote, elec, acked, nextW, importing,
                   migrStarted, ghostVars, heard>>
    /\ SaveNow(n)

\* A header from n carries something m does not know yet.
NewToReceiver(n, m) ==
    LET h == Hdr(n, "hb", None) IN
    \/ curEpoch[m] < h.ce
    \/ n \notin heard[m]
    \/ fst[m][n] # "ok"
    \/ vPrim[m][n] # h.prim
    \/ vRole[m][n] # (IF h.prim = None THEN "P" ELSE "R")
    \/ h.prim = None /\ (cfg[m][n] # h.cfgE \/ SlotsOf(m, n) # h.slots)
    \/ F("gossipreports") /\ \E x \in Nodes \ {n, m} : (x \in h.susp) # (n \in reports[m][x])
    \/ \E x \in h.slots : owner[m][x] # n

\* Queue a PING/PONG from n to m (clusterCron / clusterSendPing).
SendHB(n, m) ==
    /\ n \in up
    /\ n # m
    \* bus writes happen after the next beforeSleep, which saves first
    /\ ~dirty[n]
    \* State reduction: skip a header that would change nothing on the
    \* receiver, and a header equal to the one already queued last.
    /\ m \in up
    /\ NewToReceiver(n, m)
    /\ IF bus[<<n, m>>] = <<>> THEN TRUE ELSE Last(bus[<<n, m>>]) # Hdr(n, "hb", None)
    /\ bus' = Send(bus, n, m, Hdr(n, "hb", None))
    /\ UNCHANGED <<nodeVars, viewVars, disk, dirty, dataVars, migrVars, ghostVars, heard>>

\* Loss of the head message on a link (link freed and reconnected).
Lose(a, b) ==
    /\ F("loss")
    /\ bus[<<a, b>>] # <<>>
    /\ bus' = [bus EXCEPT ![<<a, b>>] = Tail(@)]
    /\ UNCHANGED <<nodeVars, viewVars, disk, dirty, dataVars, migrVars, ghostVars, heard>>

\* Messages a node does not act on are consumed without effect: FAIL from
\* an unknown sender, ACKs with no election, and so on are covered by
\* the guards of each receive action. A crashed node's links are emptied.

-----------------------------------------------------------------------------
(* Failure detection *)

\* PFAIL: no PONG within node timeout (clusterCron L7199). Without the
\* "suspect" fault only crashed nodes are suspected.
Suspect(n, m) ==
    /\ n \in up
    /\ n # m
    /\ fst[n][m] = "ok"
    \* failure detection matters only when elections can follow
    /\ F("failover") \/ F("takeover")
    /\ m \notin up \/ F("suspect")
    /\ fst' = [fst EXCEPT ![n][m] = "pfail"]
    /\ UNCHANGED <<nodeVars, curEpoch, cfg, owner, vRole, vPrim, reports, lastVote, elec,
                   disk, dirty, busVars, dataVars, migrVars, ghostVars, heard>>

\* markNodeAsFailingIfNeeded (L2879): PFAIL plus a quorum of reports.
\* Without "gossipreports", a report is taken to have arrived from every
\* primary that currently suspects m (in n's view of who votes), which
\* removes the report sets from the state.
Reporters(n, m) ==
    IF F("gossipreports") THEN reports[n][m] \ {n}
    ELSE {x \in Nodes \ {n} : x \in up /\ VotingPrimary(n, x) /\ fst[x][m] # "ok"}

MarkFail(n, m) ==
    /\ n \in up
    /\ fst[n][m] = "pfail"
    /\ Cardinality(Reporters(n, m)) + (IF VotingPrimary(n, n) THEN 1 ELSE 0) >= Quorum(n)
    /\ fst' = [fst EXCEPT ![n][m] = "fail"]
    /\ bus' = Bcast(bus, n, Msg("fail", n, curEpoch[n], NodeEpoch(n), prim[n], {}, {}, m))
    /\ UNCHANGED <<nodeVars, curEpoch, cfg, owner, vRole, vPrim, reports, lastVote, elec,
                   disk, dirty, dataVars, migrVars, ghostVars, heard>>

\* FAIL message: trusted from any known node (L4883).
RecvFail(n, s) ==
    /\ n \in up
    /\ bus[<<s, n>>] # <<>>
    /\ Head(bus[<<s, n>>]).t = "fail"
    /\ LET x == Head(bus[<<s, n>>]).about IN
       fst' = IF x # n THEN [fst EXCEPT ![n][x] = "fail"] ELSE fst
    /\ bus' = [bus EXCEPT ![<<s, n>>] = Tail(@)]
    /\ UNCHANGED <<nodeVars, curEpoch, cfg, owner, vRole, vPrim, reports, lastVote, elec,
                   disk, dirty, dataVars, migrVars, ghostVars, heard>>

\* clearNodeFailureIfNeeded, voting primary case: reachable again after
\* 2 * node timeout while nobody took over its slots.
ClearFail(n, m) ==
    /\ n \in up
    /\ m \in up
    /\ fst[n][m] = "fail"
    /\ VotingPrimary(n, m)
    /\ fst' = [fst EXCEPT ![n][m] = "ok"]
    /\ UNCHANGED <<nodeVars, curEpoch, cfg, owner, vRole, vPrim, reports, lastVote, elec,
                   disk, dirty, busVars, dataVars, migrVars, ghostVars, heard>>

-----------------------------------------------------------------------------
(* Replica election: clusterHandleReplicaFailover (L6464-6713) *)

StartElection(r) ==
    /\ F("failover")
    /\ r \in up
    /\ role[r] = "R"
    /\ fst[r][prim[r]] = "fail"
    /\ ~elec[r].active
    /\ curEpoch[r] < MaxEpoch
    /\ nElections < MaxElections
    /\ LET e == curEpoch[r] + 1 IN
       /\ curEpoch' = [curEpoch EXCEPT ![r] = e]
       /\ elec' = [elec EXCEPT ![r] = [active |-> TRUE, epoch |-> e, acks |-> {}]]
       \* AUTH_REQUEST carries the primary's configEpoch and slots (L5925)
       /\ bus' = Bcast(bus, r, Msg("authreq", r, e, cfg[r][prim[r]], prim[r],
                                   SlotsOf(r, prim[r]), {}, None))
    /\ nElections' = nElections + 1
    \* run from clusterCron (saved before sending) or clusterBeforeSleep
    \* (saved one loop later)
    /\ UNCHANGED <<nodeVars, cfg, owner, vRole, vPrim, fst, reports, lastVote,
                   dataVars, migrVars, votes, winners, crashes, durable, heard>>
    /\ SaveLater(r)

\* A replica gives up an election (auth timeout); it may start a new one.
ElectionTimeout(r) ==
    /\ r \in up
    /\ elec[r].active
    /\ elec' = [elec EXCEPT ![r] = NoElec]
    /\ UNCHANGED <<nodeVars, curEpoch, cfg, owner, vRole, vPrim, fst, reports, lastVote,
                   disk, dirty, busVars, dataVars, migrVars, ghostVars, heard>>

\* clusterSendFailoverAuthIfNeeded (L6014-6125).
RecvAuthReq(v, r) ==
    /\ v \in up
    /\ bus[<<r, v>>] # <<>>
    /\ Head(bus[<<r, v>>]).t = "authreq"
    /\ LET m == Head(bus[<<r, v>>])
           ce1 == Max(curEpoch[v], m.ce)
           P == vPrim[v][r]
           staleSlot == \E s \in m.slots : owner[v][s] # None /\ cfg[v][owner[v][s]] > m.cfgE
           grant == /\ VotingPrimary(v, v)
                    /\ m.ce >= ce1
                    /\ lastVote[v] # ce1
                    /\ vRole[v][r] = "R"
                    /\ P # None
                    /\ fst[v][P] = "fail"
                    /\ ~staleSlot
       IN
       /\ curEpoch' = [curEpoch EXCEPT ![v] = ce1]
       /\ lastVote' = IF grant THEN [lastVote EXCEPT ![v] = ce1] ELSE lastVote
       /\ votes' = IF grant THEN votes \cup {<<v, ce1, r>>} ELSE votes
       /\ LET b1 == [bus EXCEPT ![<<r, v>>] = Tail(@)] IN
          bus' = IF grant THEN Send(b1, v, r, Msg("authack", v, ce1, 0, None, {}, {}, None))
                 ELSE b1
    /\ UNCHANGED <<nodeVars, cfg, owner, vRole, vPrim, fst, reports, elec,
                   dataVars, migrVars, winners, crashes, nElections, durable, heard>>
    \* the vote is saved with fsync before the ACK is written, except in
    \* best-effort mode where a bio job saves it later (L7285)
    /\ IF F("besteffort")
       THEN /\ dirty' = [dirty EXCEPT ![v] = TRUE]
            /\ UNCHANGED disk
       ELSE SaveNow(v)

\* FAILOVER_AUTH_ACK: counted if the header epoch is >= the election epoch.
RecvAuthAck(r, v) ==
    /\ r \in up
    /\ bus[<<v, r>>] # <<>>
    /\ Head(bus[<<v, r>>]).t = "authack"
    /\ LET m == Head(bus[<<v, r>>]) IN
       /\ curEpoch' = [curEpoch EXCEPT ![r] = Max(@, m.ce)]
       /\ elec' = IF elec[r].active /\ m.ce >= elec[r].epoch /\ VotingPrimary(r, v)
                  THEN [elec EXCEPT ![r].acks = @ \cup {v}] ELSE elec
    /\ bus' = [bus EXCEPT ![<<v, r>>] = Tail(@)]
    /\ UNCHANGED <<nodeVars, cfg, owner, vRole, vPrim, fst, reports, lastVote,
                   disk, dirty, dataVars, migrVars, ghostVars, heard>>

\* Promotion of r: clusterFailoverReplaceYourPrimary (L6412-6462), shared by
\* an election win and CLUSTER FAILOVER TAKEOVER.
Promote(r, e) ==
    LET old == prim[r]
        ow == [s \in Slots |-> IF owner[r][s] = old THEN r ELSE owner[r][s]]
    IN
    /\ role' = [role EXCEPT ![r] = "P"]
    /\ prim' = [prim EXCEPT ![r] = None]
    /\ cfg' = [cfg EXCEPT ![r][r] = Max(@, e)]
    /\ owner' = [owner EXCEPT ![r] = ow]
    /\ vRole' = [vRole EXCEPT ![r][r] = "P"]
    /\ vPrim' = [vPrim EXCEPT ![r][r] = None]
    /\ elec' = [elec EXCEPT ![r] = NoElec]
    /\ winners' = winners \cup {<<e, r>>}
    \* clusterCleanSlotImportsOnPromotion + verifyClusterConfigWithData:
    \* fail the tracked import and delete keys in slots r does not own
    /\ imp' = [imp EXCEPT ![r] = IF imp[r] = "tracking" THEN "none" ELSE @]
    /\ importing' = [importing EXCEPT ![r] = {}]
    /\ data' = [data EXCEPT ![r] = [s \in Slots |-> IF ow[s] = r THEN data[r][s] ELSE {}]]
    /\ rq' = [rq EXCEPT ![r] = <<>>]

WinElection(r) ==
    /\ r \in up
    /\ role[r] = "R"
    /\ elec[r].active
    /\ Cardinality(elec[r].acks) >= Quorum(r)
    /\ Promote(r, elec[r].epoch)
    \* won from clusterBeforeSleep: saved in the next loop (S1 in notes/01)
    /\ UNCHANGED <<up, shard, curEpoch, fst, reports, lastVote, busVars, acked, nextW,
                   exp, paused, conn, mS2T, mT2S, migrStarted, votes, crashes, nElections, durable, heard>>
    /\ SaveLater(r)

\* clusterBumpConfigEpochWithoutConsensus (L2666-2694) on n's view.
BumpEpoch(n) ==
    LET mx == MaxSet({cfg[n][m] : m \in Nodes \ {n}})
        ce1 == Max(curEpoch[n], mx)
        bump == cfg[n][n] = 0 \/ cfg[n][n] <= mx \/ cfg[n][n] < ce1
    IN [ce |-> IF bump THEN ce1 + 1 ELSE ce1, cfg |-> IF bump THEN ce1 + 1 ELSE cfg[n][n]]

\* CLUSTER FAILOVER TAKEOVER on replica r (L9150-9224).
Takeover(r) ==
    /\ F("takeover")
    /\ r \in up
    /\ role[r] = "R"
    /\ curEpoch[r] < MaxEpoch
    /\ nElections < MaxElections
    /\ LET b == BumpEpoch(r) IN
       /\ curEpoch' = [curEpoch EXCEPT ![r] = b.ce]
       /\ Promote(r, b.cfg)
    /\ nElections' = nElections + 1
    /\ UNCHANGED <<up, shard, fst, reports, lastVote, busVars, acked, nextW,
                   exp, paused, conn, mS2T, mT2S, migrStarted, votes, crashes, durable, heard>>
    /\ SaveNow(r)

-----------------------------------------------------------------------------
(* Crash and restart *)

Crash(n) ==
    /\ F("crash")
    /\ n \in up
    /\ n \in Crashable
    /\ crashes < MaxCrashes
    /\ up' = up \ {n}
    /\ crashes' = crashes + 1
    \* TCP links to and from n are reset
    /\ bus' = [l \in Links |-> IF n \in {l[1], l[2]} THEN <<>> ELSE bus[l]]
    /\ rq' = [r \in Nodes |-> IF r = n \/ prim[r] = n THEN <<>> ELSE rq[r]]
    \* export jobs and the pause are not persisted; the connection closes
    /\ exp' = IF n = MigrSource /\ ExpInProgress THEN [st |-> "failed"] ELSE exp
    /\ paused' = [paused EXCEPT ![n] = FALSE]
    /\ conn' = IF n \in {MigrSource, MigrTarget} THEN FALSE ELSE conn
    /\ mS2T' = IF n \in {MigrSource, MigrTarget} THEN <<>> ELSE mS2T
    /\ mT2S' = IF n \in {MigrSource, MigrTarget} THEN <<>> ELSE mT2S
    /\ UNCHANGED <<role, prim, shard, viewVars, disk, dirty, data, acked, nextW,
                   imp, importing, migrStarted, votes, winners, nElections, durable, heard>>

\* Restart from nodes.conf (clusterLoadConfig). Data survives (AOF with
\* appendfsync always). A primary fails in-progress imports and deletes
\* keys in slots it does not own (clusterCleanSlotImportsAfterLoad,
\* verifyClusterConfigWithData). A replica's own configEpoch reloads as 0.
Restart(n) ==
    /\ n \notin up
    /\ LET d == disk[n]
           isP == d.role = "P"
       IN
       /\ up' = up \cup {n}
       /\ role' = [role EXCEPT ![n] = d.role]
       /\ prim' = [prim EXCEPT ![n] = d.prim]
       /\ shard' = [shard EXCEPT ![n] = d.shard]
       /\ curEpoch' = [curEpoch EXCEPT ![n] = MaxSet({d.ce} \cup {d.cfg[m] : m \in Nodes})]
       /\ cfg' = [cfg EXCEPT ![n] = IF isP THEN d.cfg ELSE [d.cfg EXCEPT ![n] = 0]]
       /\ owner' = [owner EXCEPT ![n] = d.owner]
       /\ vRole' = [vRole EXCEPT ![n] = d.vRole]
       /\ vPrim' = [vPrim EXCEPT ![n] = d.vPrim]
       /\ lastVote' = [lastVote EXCEPT ![n] = d.lastVote]
       /\ fst' = [fst EXCEPT ![n] = [m \in Nodes |-> "ok"]]
       /\ reports' = [reports EXCEPT ![n] = [m \in Nodes |-> {}]]
       /\ elec' = [elec EXCEPT ![n] = NoElec]
       /\ dirty' = [dirty EXCEPT ![n] = FALSE]
       /\ data' = IF isP
                  THEN [data EXCEPT ![n] = [s \in Slots |->
                          IF d.owner[s] = n THEN data[n][s] ELSE {}]]
                  ELSE data
       /\ heard' = [heard EXCEPT ![n] = {}]
       /\ importing' = importing
       \* cleanupSlotImportsWithReason("Process restarted")
       /\ imp' = IF isP /\ (ImpInProgress(n) \/ imp[n] = "tracking")
                 THEN [imp EXCEPT ![n] = "cleanup"] ELSE imp
    /\ UNCHANGED <<disk, busVars, acked, nextW, rq, exp, paused, conn, mS2T, mT2S,
                   migrStarted, ghostVars>>

\* The deferred nodes.conf save of clusterBeforeSleep.
Flush(n) ==
    /\ n \in up
    /\ dirty[n]
    /\ UNCHANGED <<nodeVars, viewVars, busVars, dataVars, migrVars, ghostVars, heard>>
    /\ SaveNow(n)

-----------------------------------------------------------------------------
(* Atomic slot migration (cluster_migrateslots.c)                          *)
(* The AUTH and ESTABLISH handshake is one step; the fork snapshot is one  *)
(* step, which keeps the byte order on the connection: snapshot, EOF, then *)
(* writes buffered during the snapshot.                                    *)

S == MigrSource
T == MigrTarget

\* CLUSTER MIGRATESLOTS on S (cluster_migrateslots.c:1332).
MigrStart ==
    /\ S # None
    /\ ~migrStarted
    /\ S \in up
    /\ role[S] = "P"
    /\ \A s \in MigrSlots : owner[S][s] = S
    /\ vRole[S][T] = "P"
    /\ migrStarted' = TRUE
    /\ exp' = [st |-> "connecting"]
    /\ conn' = TRUE
    /\ mS2T' = <<[t |-> "establish", slot |-> 0, ws |-> {}]>>
    /\ mT2S' = <<>>
    /\ UNCHANGED <<nodeVars, viewVars, disk, dirty, busVars, dataVars,
                   imp, importing, paused, ghostVars, heard>>

\* Target side: next message from the source.
TRecv ==
    /\ T \in up
    /\ conn
    /\ mS2T # <<>>
    /\ LET m == Head(mS2T) IN
       CASE m.t = "establish" ->
              \* guard3: T must agree that S owns the slots (CMS:690-810)
              IF role[T] = "P" /\ imp[T] \notin {"wait_ack", "recv_snap", "wait_paused", "failover_req", "cleanup"}
                 /\ \A s \in MigrSlots : owner[T][s] = S
              THEN /\ imp' = [imp EXCEPT ![T] = "wait_ack"]
                   /\ importing' = [importing EXCEPT ![T] = @ \cup MigrSlots]
                   /\ mT2S' = Append(mT2S, [t |-> "ok", slot |-> 0, ws |-> {}])
                   /\ rq' = FeedReplicas(rq, T, [t |-> "establish", slot |-> 0, ws |-> {}])
                   /\ mS2T' = Tail(mS2T)
                   /\ UNCHANGED <<data, conn, heard>>
              ELSE /\ mT2S' = Append(mT2S, [t |-> "err", slot |-> 0, ws |-> {}])
                   /\ mS2T' = Tail(mS2T)
                   /\ UNCHANGED <<imp, importing, rq, data, conn, heard>>
         [] m.t = "ack" ->
              /\ imp' = IF imp[T] = "wait_ack" THEN [imp EXCEPT ![T] = "recv_snap"] ELSE imp
              /\ mS2T' = Tail(mS2T)
              /\ UNCHANGED <<importing, mT2S, rq, data, conn, heard>>
         [] m.t = "data" ->
              \* the import client applies the bytes and proxies them to T's replicas
              /\ data' = [data EXCEPT ![T][m.slot] = @ \cup m.ws]
              /\ rq' = FeedReplicas(rq, T, m)
              /\ mS2T' = Tail(mS2T)
              /\ UNCHANGED <<imp, importing, mT2S, conn, heard>>
         [] m.t = "eof" ->
              IF imp[T] = "recv_snap"
              THEN /\ imp' = [imp EXCEPT ![T] = "wait_paused"]
                   /\ mT2S' = Append(mT2S, [t |-> "reqpause", slot |-> 0, ws |-> {}])
                   /\ mS2T' = Tail(mS2T)
                   /\ UNCHANGED <<importing, rq, data, conn, heard>>
              ELSE /\ imp' = [imp EXCEPT ![T] = "cleanup"]
                   /\ conn' = FALSE /\ mS2T' = <<>> /\ mT2S' = <<>>
                   /\ UNCHANGED <<importing, rq, data, heard>>
         [] m.t = "paused" ->
              IF imp[T] = "wait_paused"
              THEN /\ imp' = [imp EXCEPT ![T] = "failover_req"]
                   /\ mT2S' = Append(mT2S, [t |-> "reqfailover", slot |-> 0, ws |-> {}])
                   /\ mS2T' = Tail(mS2T)
                   /\ UNCHANGED <<importing, rq, data, conn, heard>>
              ELSE /\ imp' = [imp EXCEPT ![T] = "cleanup"]
                   /\ conn' = FALSE /\ mS2T' = <<>> /\ mT2S' = <<>>
                   /\ UNCHANGED <<importing, rq, data, heard>>
         [] m.t = "granted" ->
              \* the expected case is ImportTakeover
              /\ imp[T] # "failover_req"
              /\ imp' = [imp EXCEPT ![T] = "cleanup"]
              /\ conn' = FALSE /\ mS2T' = <<>> /\ mT2S' = <<>>
              /\ UNCHANGED <<importing, rq, data>>
    /\ UNCHANGED <<nodeVars, viewVars, disk, dirty, busVars, acked, nextW,
                   exp, paused, migrStarted, ghostVars, heard>>

\* Source side: next message from the target.
SRecv ==
    /\ S \in up
    /\ conn
    /\ mT2S # <<>>
    /\ ExpInProgress
    /\ LET m == Head(mT2S) IN
       CASE m.t = "ok" /\ exp.st = "connecting" ->
              /\ exp' = [st |-> "wait_snap"]
              /\ mS2T' = Append(mS2T, [t |-> "ack", slot |-> 0, ws |-> {}])
              /\ mT2S' = Tail(mT2S)
              /\ UNCHANGED <<paused, conn, heard>>
         [] m.t = "reqpause" /\ exp.st = "streaming" ->
              \* TryPause: pause all client writes on S, then send PAUSED
              /\ exp' = [st |-> "paused"]
              /\ paused' = [paused EXCEPT ![S] = TRUE]
              /\ mS2T' = Append(mS2T, [t |-> "paused", slot |-> 0, ws |-> {}])
              /\ mT2S' = Tail(mT2S)
              /\ UNCHANGED conn
         [] m.t = "reqfailover" /\ exp.st = "paused" ->
              /\ exp' = [st |-> "granted"]
              /\ mS2T' = Append(mS2T, [t |-> "granted", slot |-> 0, ws |-> {}])
              /\ mT2S' = Tail(mT2S)
              /\ UNCHANGED <<paused, conn, heard>>
         [] OTHER ->
              \* error reply or unexpected transition: fail and close
              /\ exp' = [st |-> "failed"]
              /\ paused' = [paused EXCEPT ![S] = FALSE]
              /\ conn' = FALSE /\ mS2T' = <<>> /\ mT2S' = <<>>
    /\ UNCHANGED <<nodeVars, viewVars, disk, dirty, busVars, dataVars,
                   imp, importing, migrStarted, ghostVars, heard>>

\* Fork snapshot: the snapshot of the slots, then SNAPSHOT-EOF. Writes
\* after this step are appended after EOF.
Snapshot ==
    /\ S \in up
    /\ conn
    /\ exp.st = "wait_snap"
    /\ exp' = [st |-> "streaming"]
    /\ mS2T' = mS2T \o [i \in 1..Cardinality(MigrSlots) |->
                          LET s == CHOOSE x \in MigrSlots :
                                     Cardinality({y \in MigrSlots : y <= x}) = i
                          IN [t |-> "data", slot |-> s, ws |-> data[S][s]]]
                     \o <<[t |-> "eof", slot |-> 0, ws |-> {}]>>
    /\ UNCHANGED <<nodeVars, viewVars, disk, dirty, busVars, dataVars,
                   imp, importing, paused, conn, mT2S, migrStarted, ghostVars, heard>>

\* FAILOVER-GRANTED on the target, then performSlotImportJobFailover
\* (CMS:864, CMS:1040): bump configEpoch without consensus, claim the
\* slots, finish the import. The takeover runs in the clusterBeforeSleep of
\* the same loop, so it is one step with the receive. Its nodes.conf save
\* waits for the next loop, after FINISH reached the replicas.
ImportTakeover ==
    /\ T \in up
    /\ conn
    /\ mS2T # <<>>
    /\ Head(mS2T).t = "granted"
    /\ imp[T] = "failover_req"
    /\ role[T] = "P"
    /\ mS2T' = Tail(mS2T)
    /\ LET b == BumpEpoch(T) IN
       /\ curEpoch' = [curEpoch EXCEPT ![T] = b.ce]
       /\ cfg' = [cfg EXCEPT ![T][T] = b.cfg]
    /\ owner' = [owner EXCEPT ![T] = [s \in Slots |-> IF s \in MigrSlots THEN T ELSE owner[T][s]]]
    /\ imp' = [imp EXCEPT ![T] = "success"]
    /\ importing' = [importing EXCEPT ![T] = @ \ MigrSlots]
    /\ rq' = FeedReplicas(rq, T, [t |-> "finish", slot |-> 0, ws |-> {}])
    /\ winners' = winners \cup {<<b.cfg, T>> : b \in {BumpEpoch(T)}}
    /\ UNCHANGED <<nodeVars, vRole, vPrim, fst, reports, lastVote, elec, busVars,
                   data, acked, nextW, exp, paused, conn, mT2S, migrStarted,
                   votes, crashes, nElections, durable, heard>>
    /\ SaveLater(T)

\* Import failure cleanup on the target primary (CMS:2238): delete keys in
\* slots not owned, then FINISH failed to replicas.
ImportCleanup(n) ==
    /\ n \in up
    /\ imp[n] = "cleanup"
    /\ role[n] = "P"
    /\ LET gone == {s \in MigrSlots : owner[n][s] # n}
           dels == [i \in 1..Cardinality(gone) |->
                      [t |-> "del", slot |-> CHOOSE x \in gone :
                                               Cardinality({y \in gone : y <= x}) = i,
                       ws |-> {}]]
       IN
       /\ data' = [data EXCEPT ![n] = [s \in Slots |-> IF s \in gone THEN {} ELSE data[n][s]]]
       /\ rq' = [r \in Nodes |-> IF r \in ReplicasOf(n)
                                 THEN rq[r] \o dels \o <<[t |-> "finish", slot |-> 0, ws |-> {}]>>
                                 ELSE rq[r]]
    /\ imp' = [imp EXCEPT ![n] = "failed"]
    /\ importing' = [importing EXCEPT ![n] = @ \ MigrSlots]
    /\ UNCHANGED <<nodeVars, viewVars, disk, dirty, busVars, acked, nextW,
                   exp, paused, conn, mS2T, mT2S, migrStarted, ghostVars, heard>>

\* The target notices the connection closed before it took over
\* (clusterHandleSlotMigrationClientClose).
ImportConnLost ==
    /\ T \in up
    /\ ~conn
    /\ ImpInProgress(T)
    /\ imp' = [imp EXCEPT ![T] = "cleanup"]
    /\ UNCHANGED <<nodeVars, viewVars, disk, dirty, busVars, dataVars,
                   exp, importing, paused, conn, mS2T, mT2S, migrStarted, ghostVars, heard>>

\* Source: the pause timed out (FAILOVER_PAUSED or FAILOVER_GRANTED), or the
\* operator cancelled. In FAILOVER_GRANTED the code logs "Write loss risk!".
ExportAbort ==
    /\ S \in up
    /\ \/ F("pausetimeout") /\ exp.st \in {"paused", "granted"}
       \/ F("cancel") /\ ExpInProgress
    /\ exp' = [st |-> "failed"]
    /\ paused' = [paused EXCEPT ![S] = FALSE]
    /\ conn' = FALSE /\ mS2T' = <<>> /\ mT2S' = <<>>
    /\ UNCHANGED <<nodeVars, viewVars, disk, dirty, busVars, dataVars,
                   imp, importing, migrStarted, ghostVars, heard>>

\* The migration connection drops. In FAILOVER_GRANTED the source keeps
\* the job and waits for the ownership change.
MigrLinkDrop ==
    /\ F("migrlinkdrop")
    /\ conn
    /\ conn' = FALSE /\ mS2T' = <<>> /\ mT2S' = <<>>
    /\ exp' = IF exp.st \in {"connecting", "wait_snap", "streaming", "paused"}
              THEN [st |-> "failed"] ELSE exp
    /\ paused' = IF exp.st \in {"connecting", "wait_snap", "streaming", "paused"}
                 THEN [paused EXCEPT ![S] = FALSE] ELSE paused
    /\ UNCHANGED <<nodeVars, viewVars, disk, dirty, busVars, dataVars,
                   imp, importing, migrStarted, ghostVars, heard>>

-----------------------------------------------------------------------------

Next ==
    \/ \E n \in Nodes, s \in WriteSlots : Write(n, s)
    \/ \E n \in Nodes : ReplApply(n) \/ FullSync(n)
    \/ \E w \in acked : MarkDurable(w)
    \/ \E n, m \in Nodes : n # m /\ (SendHB(n, m) \/ RecvHB(n, m) \/ RecvUpdate(n, m)
                                    \/ Lose(m, n) \/ Suspect(n, m) \/ MarkFail(n, m)
                                    \/ RecvFail(n, m) \/ ClearFail(n, m)
                                    \/ RecvAuthReq(n, m) \/ RecvAuthAck(n, m))
    \/ \E n \in Nodes : StartElection(n) \/ ElectionTimeout(n) \/ WinElection(n)
                        \/ Takeover(n) \/ Crash(n) \/ Restart(n) \/ Flush(n)
                        \/ ImportCleanup(n)
    \/ MigrStart \/ TRecv \/ SRecv \/ Snapshot \/ ImportTakeover \/ ImportConnLost
    \/ ExportAbort \/ MigrLinkDrop

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
(* Properties *)

TypeOK ==
    /\ up \subseteq Nodes
    /\ role \in [Nodes -> {"P", "R"}]
    /\ prim \in [Nodes -> Nodes \cup {None}]
    /\ curEpoch \in [Nodes -> Nat]
    /\ owner \in [Nodes -> [Slots -> Nodes \cup {None}]]
    /\ exp.st \in {"none", "connecting", "wait_snap", "streaming", "paused", "granted",
                   "success", "failed"}

\* A voter grants at most one vote per epoch (lastVoteEpoch).
OneVotePerEpoch ==
    \A v \in Nodes, e \in 0..MaxEpoch :
        Cardinality({c \in Nodes : <<v, e, c>> \in votes}) <= 1

\* At most one node wins each epoch (election or epoch bump).
OneWinnerPerEpoch ==
    \A e \in 0..MaxEpoch : Cardinality({n \in Nodes : <<e, n>> \in winners}) <= 1

\* A primary's configEpoch never exceeds its currentEpoch.
EpochOrder == \A n \in up : role[n] = "P" => cfg[n][n] <= curEpoch[n]

\* Every acknowledged write is still stored on some node. Without
\* failover this checks that slot migration and restarts lose no write.
NoLostWrite ==
    \A w \in acked : \E n \in Nodes : w.id \in data[n][w.slot]

\* Writes confirmed by WAIT on all replicas survive failover.
NoLostDurableWrite ==
    \A w \in acked : w.id \in durable => \E n \in Nodes : w.id \in data[n][w.slot]

\* Two primaries never both own a slot in their own view with the same
\* configEpoch (configEpoch collisions on a shared slot cannot be ordered).
NoSameEpochOwners ==
    \A a, b \in up : \A s \in Slots :
        (a # b /\ role[a] = "P" /\ role[b] = "P" /\ owner[a][s] = a /\ owner[b][s] = b)
            => cfg[a][a] # cfg[b][b]

\* After the migration succeeded on both sides, the target has every
\* acknowledged write of the migrated slots that the source accepted.
MigrationComplete ==
    (exp.st = "success" /\ imp[T] = "success")
        => \A w \in acked : (w.slot \in MigrSlots /\ w.node = S) => w.id \in data[T][w.slot]

\* State bounds for model checking.
Bounds ==
    /\ \A l \in Links : Len(bus[l]) <= MaxBusQueue
    /\ \A n \in Nodes : Len(rq[n]) <= 3
    /\ Len(mS2T) <= 4

=============================================================================
