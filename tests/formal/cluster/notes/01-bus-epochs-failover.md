# 01 — Cluster bus core: discovery, epochs, failure detection, failover

Source: `src/cluster_legacy.c`, `src/cluster_legacy.h` at tag 9.2.2 (commit c94947734).
All `L<n>` references are line numbers in `src/cluster_legacy.c` unless another file is named.
`H<n>` = line in `src/cluster_legacy.h`.

Notation: `n` = the local node (myself), `s` = sender of a packet, `N[x]` = n's local view of node x.
Pseudo-code uses TLA+ style: `Action(n, m): IF guard THEN var' = ...`. Ordering of updates inside one
action matters and is preserved as in the C code. Everything inside one event handler is atomic with
respect to other handlers (single-threaded main loop; I/O threads only frame bytes, see L4998).

Important version facts (differ from older Redis papers/specs):
- There is **no `voted_time`** field. Redis's "do not vote for a replica of the same primary within
  2*node_timeout" rule does not exist in 9.2.2 (`grep voted_time` finds nothing). The only per-voter
  vote guard is `lastVoteEpoch == currentEpoch`.
- 9.2.2 has `FAILOVER_AUTH_NACK` (type 11) with reasons, per-voter `voter_election_state`, and a
  "fast-fail" election reset when quorum becomes unreachable.
- Failure reports are a rax keyed by (ceil-to-next-second time, sender pointer).
- "Best ranked replica" can start the election immediately and set FORCEACK in automatic failover.
- nodes.conf save can be SYNC (default) or BEST_EFFORT (bio thread); see §2.12.

---------------------------------------------------------------------------------------------------

## 1. State variables

### 1.1 clusterState (`H540-H620`), one per process

| Field | Type | Meaning | Persisted in nodes.conf? |
|---|---|---|---|
| `myself` | node* | self | yes (`myself` flag) |
| `currentEpoch` | uint64 | Lamport-ish logical clock of the cluster | yes, `vars currentEpoch` (L1120-1125, loaded L778) |
| `lastVoteEpoch` | uint64 | epoch of the last vote this primary granted | yes, `vars lastVoteEpoch` |
| `state` | {OK, FAIL} | cluster health as seen locally. Init `CLUSTER_FAIL` (L1623) | no |
| `fail_reason` | enum | NOT_FULL_COVERAGE / MINORITY_PARTITION | no |
| `safe_to_join` | bool | 0 for the first 2 s (CLUSTER_WRITABLE_DELAY) after first `clusterUpdateState` while primary and state FAIL. Gate for voting (L6029) | no |
| `size` | int | number of voting primaries (primary && numslots>0), recomputed in `clusterUpdateState` (L7566-7580) | no |
| `nodes` | dict name->node | membership view | yes (except HANDSHAKE nodes, filter in L1121) |
| `shards` | dict shard_id->list | shard membership | indirectly (shard-id aux field) |
| `nodes_black_list` | dict name->expire(unix s) | forgotten nodes | **no** |
| `migrating_slots_to`, `importing_slots_from` | dict slot->node | manual (SETSLOT) migration | yes, only on myself line (`[slot->-id]`, `[slot-<-id]`, L7890-7905) |
| `slots[16384]` | node* | slot owner in local view | yes (slot ranges per node line) |
| `owner_not_claiming_slot` | bitmap | owner stopped claiming slot (still bound); treated as unclaimed by `isSlotUnclaimed` (L247) | no |
| `failover_auth_time` | mstime | time of previous or next election; 0 = none | no |
| `failover_auth_count` | int | ACKs received | no |
| `failover_auth_sent` | bool | request already broadcast | no |
| `failover_auth_rank` | int | replica rank used for delay | no |
| `failover_failed_primary_rank` | int | rank among failed primaries (shard_id order) | no |
| `failover_auth_epoch` | uint64 | epoch of current election | no |
| `cant_failover_reason` | enum | logging only | no |
| `mf_end` | mstime | manual failover deadline; 0 = no MF (used on BOTH primary and replica) | no |
| `mf_replica` | node* | (primary side) the replica doing MF | no |
| `mf_primary_offset` | long long | (replica side) primary offset received with PAUSED flag; -1 = not yet | no |
| `mf_can_start` | bool | (replica side) MF may request votes | no |
| `todo_before_sleep` | bitset | deferred work: HANDLE_FAILOVER, UPDATE_STATE, SAVE_CONFIG, FSYNC_CONFIG, HANDLE_MANUALFAILOVER, BROADCAST_ALL, HANDLE_SLOT_MIGRATION (H28-H35) | no |
| `stats_pfail_nodes` | int | count of PFAIL nodes with address, recomputed each cron (L7067, L6941); controls how many PFAIL gossip entries are appended | no |

Restart: everything except `currentEpoch`, `lastVoteEpoch`, node table, slots, open slots is reset by
`clusterInit` (L1618-1718). `mf_*` reset by `resetManualFailover()` (L1709). Election state zeroed (L1632-1639).

### 1.2 clusterNode (`H459-H507`), one per (local node, known node)

| Field | Meaning | Persisted |
|---|---|---|
| `name[40]` | node id. Random for HANDSHAKE nodes until first PONG (rename L4547) | yes |
| `shard_id[40]` | shard id; replica must equal its primary's (`updateShardId` L1507) | yes (aux `shard-id`) |
| `flags` | PRIMARY, REPLICA, PFAIL, FAIL, MYSELF, HANDSHAKE, NOADDR, MEET, MIGRATE_TO, NOFAILOVER, EXTENSIONS_SUPPORTED, LIGHT_HDR_*, MULTI_MEET, MY_PRIMARY_FAIL, FAILOVER_AUTH_NACK_SUPPORTED (H96-H118) | only myself,master,slave,fail?,fail,handshake,noaddr,nofailover (table L7770-7778). **MEET, MIGRATE_TO, MY_PRIMARY_FAIL not persisted** |
| `configEpoch` | last configEpoch observed for this node | written as `nodeEpoch(node)` = primary's epoch for a replica (L7849, L1583). On load replicas with a known primary get **0** (L1010) |
| `slots`, `numslots` | slots owned | yes |
| `replicaof` | primary pointer (may be NULL for a replica whose primary is unknown) | yes |
| `replicas[]`, `num_replicas` | sorted by name (L2438) | rebuilt on load |
| `ping_sent` | time of outstanding PING, 0 = none | written as number; on load **any non-zero becomes `mstime()`** (L1004) |
| `pong_received` | last PONG time | same: non-zero -> `mstime()` at load (L1005) |
| `data_received` | last time any packet arrived from node | no |
| `meet_sent` | last MEET sent | no |
| `fail_time` | when FAIL was set | no; loaded `fail`/`noaddr` sets `fail_time = mstime()` (L967, L971) |
| `orphaned_time` | start of orphaned condition | no |
| `outbound_link_attempt_time`, `inbound_link_freed_time` | reconnect throttling | no |
| `repl_offset` | last offset advertised in header (L4388) | no |
| `ip`, `tcp_port`, `tls_port`, `cport` | address | yes |
| `link` / `inbound_link` | outbound / inbound connection | no (`connected/disconnected` written but ignored on load) |
| `fail_reports` | rax of (time_bucket, reporter) | **no** |
| `replica_priority` | ranking tie-breaker (lower is better) | yes (aux) |
| `voter_election_state` | CAN_RESPOND / ACKED / NACKED / FAILED_WITHOUT_RESPONSE for the *current* election (H120-H131) | no |

Derived predicates (header macros H133-H146, L168):
- `VotingPrimary(x) == PRIMARY ∈ flags(x) ∧ numslots(x) > 0` (`clusterNodeIsVotingPrimary` L168).
- `nodeInNormalState(x) == flags ∩ {HANDSHAKE, MEET, PFAIL, FAIL} = ∅`.
- `nodeEpoch(x) == IF replicaof(x) ≠ NULL THEN configEpoch(replicaof(x)) ELSE configEpoch(x)` (L1583).
- `isSlotUnclaimed(j) == slots[j] = NULL ∨ owner_not_claiming_slot[j]` (L247).
- `quorum == size ÷ 2 + 1` (used in L2881, L6467, L7588, L6216).

### 1.3 Message header fields that matter (clusterMsg, H322-H350; built in `clusterBuildMessageHdr` L5390-5451)

Header is **snapshotted when the message block is created** (`createClusterMsgSendBlock` L1925-1936),
not when it is written to the socket. Fields:
- `sender` = myself->name
- `currentEpoch` = cluster.currentEpoch
- `configEpoch` = P->configEpoch where `P = (replica ∧ replicaof≠NULL) ? replicaof : myself` (L5398, L5442).
  A replica advertises its **primary's** configEpoch and its **primary's** slot bitmap (`myslots`, L5418).
- `replicaof` = myself->replicaof->name or all zeros (zeros means "I claim to be primary", L4295).
- `flags` = myself->flags (includes PFAIL? no — flags of myself; includes NOFAILOVER, MY_PRIMARY_FAIL, capability bits).
- `offset` = replica: `replicationGetReplicaOffset()`; primary: `server.primary_repl_offset` (L5445-5449).
- `mflags[0]`: PAUSED if `primary(myself) ∧ mf_end≠0` (L5446); FORCEACK set by auth request (L5933, L5944); EXT_DATA.
- `state` = cluster.state (not read by receivers in this area).

Gossip entry (`clusterSetGossipEntry` L5453-5471): name, `ping_sent/1000`, `pong_received/1000`
(**seconds**, truncated), ip, ports, flags.

### 1.4 Links

Each node pair may have two TCP links: `x->link` (outbound, we connected) and `x->inbound_link`.
PING/MEET are sent on outbound links by cron; PONG is a reply on the link the PING/MEET arrived on
(possibly inbound). Broadcasts (`clusterBroadcastMessage` L5362, `clusterBroadcastPong` L5651) go
only over `node->link` (outbound). Freeing a link drops its queued messages (L2040-2042), so the
network is lossy, FIFO per link, and can be cut at any time. A FIFO per *link* is guaranteed (L6105-6108
relies on UPDATE-before-NACK ordering on one link).

---------------------------------------------------------------------------------------------------

## 2. Events / actions

### 2.1 Node discovery: CLUSTER MEET and handshake

**CmdMeet(n, ip, port, cport)** — `clusterCommandSpecial` L8892-8930 → `clusterStartHandshake` L2974-3014
```
IF ip parses ∧ ¬∃ x ∈ nodes: HANDSHAKE∈flags(x) ∧ ip(x)=ip ∧ port(x)=port ∧ cport(x)=cport   (L2952-2971, L2997)
THEN nodes' = nodes ∪ {x} where x.name = random, x.shard_id = random,
                 x.flags = {HANDSHAKE, MEET}, x.ip/port/cport set, ctime = now   (L3005-3012)
(no config save here; HANDSHAKE nodes are never written to nodes.conf)
```
Note: replies OK even when a handshake to the same address is in progress (EAGAIN path, L8919-8929).

**CronReconnect(n, x)** — `clusterNodeCronHandleReconnect` L6937-7003, run for every node each cron tick (100 ms)
```
IF x ∈ {MYSELF} ∪ NOADDR: skip
IF PFAIL ∈ flags(x): stats_pfail_nodes++
IF HANDSHAKE ∈ flags(x) ∧ now - x.ctime > max(node_timeout, 1000):   (L6946, L6920-6931)
    log "Clusterbus handshake timeout %s:%d"; clusterDelNode(x); RETURN
IF nodeInNormalState(x) ∧ x.link≠NULL ∧ x.inbound_link=NULL
   ∧ now - x.inbound_link_freed_time > HT ∧ now - x.meet_sent > HT ∧ MULTI_MEET ∈ flags(x):   (L6951-6962)
    x.flags += MEET; send MEET on x.link (sets x.meet_sent = now)
IF x.link = NULL:
    IF x.inbound_link=NULL ∧ now - outbound_link_attempt_time < (node_timeout/2)/10 ∧ budget=0: skip  (L6973)
    connect async; on success -> LinkConnected(n, x)
    on synchronous connect error: IF x.ping_sent=0 THEN x.ping_sent' = now   (L6991)
```
Note the MEET re-send path is the "asymmetric membership" repair (we know x, x does not know us).

**LinkConnected(n, x)** — `clusterLinkConnectHandler` L5110-5156
```
old = x.ping_sent
send (MEET IF MEET∈flags(x) ELSE PING) on new link   (sets x.ping_sent = now for PING)
IF old ≠ 0 THEN x.ping_sent' = old     (an outstanding ping keeps its original time: failure detection keeps aging)
MEET flag is NOT cleared here; only cleared on any PING/PONG/MEET received from x (L4511).
```

### 2.2 Packet receive common prefix — `clusterProcessPacket` L4258-4400

Invalid packets (length/version/type checks, `clusterIsValidPacket` L4060-4224) are dropped, link kept.
Light-header packets are only pub/sub/module; a light first message closes the link (L4276-4285).

```
Recv(n, link, m):
  s := getNodeFromLinkAndMsg(link, m)            (L3974-3992)
       = link.node IF link.node ≠ NULL ∧ HANDSHAKE ∉ flags(link.node)
         ELSE lookup(m.sender); IF found ∧ link.node=NULL THEN bind inbound link to s
  claims_primary := m.replicaof == 0^40            (L4295)
  was_replica := s≠NULL ∧ REPLICA∈flags(s);  was_primary := s≠NULL ∧ PRIMARY∈flags(s)   (snapshot BEFORE updates)
  IF s ≠ NULL: copy capability bits and MY_PRIMARY_FAIL from m.flags into flags(s)   (L4307-4348)
               s.data_received' = now                (L4355)
  IF s ≠ NULL ∧ HANDSHAKE ∉ flags(s):              (L4357-4399)  -- applies to EVERY message type
      IF m.currentEpoch > currentEpoch THEN currentEpoch' = m.currentEpoch          (L4361)
      IF claims_primary ∧ m.configEpoch > s.configEpoch:                             (L4364)
          s.configEpoch' = m.configEpoch; todo += SAVE|FSYNC
          IF failover_auth_time≠0 ∧ failover_auth_sent ∧ s.configEpoch' ≥ failover_auth_epoch:   (L4368)
              failover_auth_time' = 0; todo += HANDLE_FAILOVER     -- abort our running election
              log WARNING "Failover election in progress for epoch %llu, but received a claim from ..."
      s.repl_offset' = m.offset
      IF mf_end≠0 ∧ REPLICA∈flags(myself) ∧ myself.replicaof = s ∧ PAUSED∈m.mflags ∧ mf_primary_offset = -1:  (L4392)
          mf_primary_offset' = s.repl_offset; todo += HANDLE_MANUALFAILOVER
```
Note: currentEpoch only moves forward; it is never decreased except by CLUSTER RESET HARD.
Note: the configEpoch update for `s` happens before role processing, and it is raised only if `s`
claims to be a primary in this packet.

### 2.3 PING / MEET reply and MEET handling (L4401-4491)

```
IF m.type ∈ {PING, MEET}:
   IF (m.type = MEET ∨ myself.ip = "") ∧ cluster_announce_ip = NULL:
       myself.ip' = local socket address (if different); log "IP address for this node updated to %s"; todo += SAVE
   IF m.type = MEET:
       IF s = NULL:
           IF link.node = NULL:          -- first MEET on a new inbound link
               x := new node{name=random, flags={HANDSHAKE} (+EXT_SUPPORTED), ip from m.myip or peer addr,
                             ports from header}; bind link as x.inbound_link; nodes += x; todo += SAVE   (L4447-4457)
           ELSE: no-op (second MEET during handshake)  (L4459-4468)
           ProcessGossip(m) -- only updates already-known nodes; sender is NULL so no new nodes are added
       ELSE IF s.link≠NULL ∧ now - s.ctime > HT:           (L4472)
           free s.link   (known node thinks we don't know it; force reconnect + PING)
           log "Freeing outbound link to node %.40s (%s) after receiving a MEET packet from this known node"
   send PONG on the same link   (L4491)   -- ALWAYS, even to unknown senders of PING
```
A PING from an unknown node gets a PONG but no state is learned (all later blocks need `s ≠ NULL`).

### 2.4 PING/PONG/MEET config processing (L4508-4882)

Order inside one packet (all with the `s` resolved above):

```
(a) IF s≠NULL ∧ MEET∈flags(s): flags(s) -= MEET; log "Successfully completed handshake with %.40s (%s)"   (L4510)
(b) IF ¬link.inbound:                                    (L4516)
      IF HANDSHAKE ∈ flags(link.node):
          IF s ≠ NULL:                                   -- address already known under real name
              nodeUpdateAddressIfNeeded(s, link, m); clusterDelNode(link.node); RETURN (link freed)   (L4519-4531)
          IF m.sender invalid: free link; RETURN
          rename link.node to m.sender; flags -= HANDSHAKE; flags += m.flags ∩ {PRIMARY, REPLICA}; todo += SAVE  (L4547-4551)
          -- NOTE: s is still NULL for the rest of this packet (it was computed before rename),
          --       so epochs/roles/slots/gossip of this PONG are NOT processed.
      ELSE IF link.node.name ≠ m.sender:                 -- node changed id (e.g. RESET HARD)
          flags(link.node) += NOADDR; clear ip/ports; free link
          IF FAIL ∉ flags: markNodeAsFailing(link.node); clusterSendFail(link.node.name)   (L4577-4580)
          todo += SAVE|UPDATE_STATE; RETURN
(c) IF s≠NULL: flags(s).NOFAILOVER' = m.flags.NOFAILOVER (save if changed)     (L4590-4598)
(d) IF s≠NULL ∧ type=PING ∧ HANDSHAKE∉flags(s) ∧ nodeUpdateAddressIfNeeded(s, link, m): todo += SAVE|UPDATE_STATE  (L4601)
     nodeUpdateAddressIfNeeded (L3254-3293): only if link ≠ s.link; on change frees s.link, clears NOADDR,
     and if s is my primary calls replicationSetPrimary.
(e) IF ¬link.inbound ∧ type=PONG:                        (L4607-4622)
      link.node.pong_received' = now; link.node.ping_sent' = 0
      IF PFAIL ∈ flags(link.node): flags -= PFAIL; todo += SAVE|UPDATE_STATE
      ELSE IF FAIL ∈ flags(link.node): clearNodeFailureIfNeeded(link.node)
    -- PFAIL/FAIL can only be cleared by a PONG on OUR OUTBOUND link (or FAIL undo below).
(f) Role switch, see 2.5.
(g) Slots, see 2.6.
(h) IF s≠NULL ∧ PRIMARY∈flags(myself) ∧ PRIMARY∈flags(s) ∧ m.configEpoch = myself.configEpoch:
        clusterHandleConfigEpochCollision(s)            (L4873-4876)
(i) IF s≠NULL: ProcessGossip(m) (2.8); ProcessPingExt(m) (2.9)   (L4879-4882)
```
Note (h) uses `nodeIsPrimary(sender)` *after* the role update of (f).

### 2.5 Role changes learned from headers (L4625-4796)

```
IF s≠NULL ∧ claims_primary:
    IF was_replica:   clusterSetNodeAsPrimary(s)         (log DEBUG "... announces that it is a primary in shard")
    ELSE IF ¬was_primary: clusterSetNodeAsPrimary(s)     (log "had no role and now announces as a primary")
IF s≠NULL ∧ ¬claims_primary:
    P := lookup(m.replicaof)   (may be NULL)
    IF was_primary:
        IF P≠NULL ∧ sameShard(P, s):
            IF nodeEpoch(s) > m.configEpoch ∨ nodeEpoch(P) > m.configEpoch:
                log "Ignore stale message from ..."; RETURN 1      -- WHOLE rest of packet skipped (incl. gossip)  (L4651-4662)
            ELSE IF REPLICA ∈ flags(P):              -- failover in s's shard; P is the new primary
                clusterMoveNodeSlots(s, P) (slots + importing/migrating pointers)
                clusterSetNodeAsPrimary(P); P.configEpoch' = m.configEpoch   (L4669-4672)
                log "A failover occurred in shard %.40s; node %.40s (%s) lost %d slot(s) and failed over to ..."
                assert s.numslots = 0
            (ELSE P already primary: slots stay with s until P's own message / UPDATE arrives)
        ELSE:                                         -- s moved to another shard
            clusterDelNodeSlots(s); log "Node ... is no longer primary of shard ...; removed all %d slot(s)"
        flags(s) -= {PRIMARY, MIGRATE_TO}; flags(s) += REPLICA; todo += SAVE|UPDATE_STATE|FSYNC
    ELSE IF ¬was_replica:  delete s's slots; flags(s) := REPLICA (log "had no role and now announces as a replica")
    IF P≠NULL ∧ s.replicaof ≠ P:
        IF replicaChainReaches(P, s): log "Ignoring claim ... would close a replicaof cycle"   (L4746-4751)
        ELSE:
            remove s from old primary's replicas; add to P; s.replicaof' = P
            log "Node %.40s (%s) is now a replica of node %.40s (%s) in shard %.40s"
            IF myself.replicaof ≠ NULL ∧ myself.replicaof.replicaof ∉ {NULL, myself}:   -- I became a sub-replica
                log "I'm a sub-replica! Reconfiguring myself as a replica of %.40s from %.40s"
                clusterSetPrimary(myself.replicaof.replicaof, closeSlots=1,
                                  full_sync = ¬sameShard(grandparent, myself))
                todo += SAVE|UPDATE_STATE|FSYNC|BROADCAST_ALL
            updateShardId(s, P.shard_id); todo += SAVE
```
`clusterSetNodeAsPrimary(x)` (L3296-3317): IF x already primary: no-op. Else remove x from
`x.replicaof.replicas`, set MIGRATE_TO (if x≠myself), flags: REPLICA→PRIMARY, replicaof=NULL; if x=myself
clear MY_PRIMARY_FAIL and `replicationUnsetPrimary()`; todo += SAVE|UPDATE_STATE.
Log: `"Reconfiguring node %.40s (%s) as primary for shard %.40s"`.
It does **not** change configEpoch or slots.

### 2.6 Slot ownership from headers and UPDATE

**HeaderSlots(n, s, m)** (L4812-4870)
```
IF s≠NULL ∧ claims_primary ∧ (was_replica ∨ s.slots ≠ m.myslots):
    assert PRIMARY ∈ flags(s)
    log "Mismatch in topology information for sender node %.40s (%s) in shard %.40s"
    clusterUpdateSlotsConfigWith(s, m.configEpoch, m.myslots)
    -- reverse check: first slot j ∈ m.myslots with owner o≠s, ¬unclaimed(j), o.configEpoch > m.configEpoch:
    send UPDATE(o) on s.link; stop after the first such owner (TODO comment L4860-4862)
```

**clusterUpdateSlotsConfigWith(s, E, bitmap)** (L3341-3665). Core rule for epoch-based ownership:
```
cur := IF primary(myself) THEN myself ELSE myself.replicaof      (may be NULL)
IF s = myself: log "Discarding UPDATE message about myself."; RETURN
FOR j IN 0..16383:
  IF bitmap[j]:
     IF slots[j] = s: clear owner_not_claiming[j]; CONTINUE
     IF unclaimed(j) ∨ slots[j].configEpoch < E ∨ clusterSlotFailoverGranted(j, s):   -- STRICT <
         (dirty slot bookkeeping if slots[j]=myself and keys exist)
         IF slots[j] = cur: new_primary := s; migrated_our_slots++
         (migrating/importing pointer fix-ups; slot-migration area)
         slots[j] := s (DelSlot + AddSlot); todo += SAVE|UPDATE_STATE|FSYNC
  ELSE:
     IF slots[j] = s: owner_not_claiming[j] := 1        -- slot stays bound to s
     (migration target failover fix-up; importing-source finalize which may call
      clusterBumpConfigEpochWithoutConsensus, L3539-3560)
IF module NO_REDIRECTION flag: RETURN
IF new_primary=NULL ∧ myself.replicaof ≠ s ∧ |bitmap|=0 ∧ myself.numslots=0
   ∧ nodeEpoch(myself) < E ∧ sameShard(s, myself):  new_primary := s       (L3578-3581)
IF new_primary≠NULL ∧ (cur=NULL ∨ cur.numslots = 0):                         (L3607)
    IF allow_replica_migration ∨ sameShard(s, myself):
        log "Configuration change detected. Reconfiguring myself as a replica of node %.40s (%s) in shard %.40s"
        clusterSetPrimary(s, closeSlots=¬sameShard, full_sync=¬sameShard)
        todo += SAVE|UPDATE_STATE|FSYNC|BROADCAST_ALL
    ELSE IF primary(myself) ∧ |bitmap| ≥ migrated_our_slots ∧ ¬sameShard:
        log "My last slot was migrated to node ... I am now an empty primary."; delete dirty keys
ELSE IF dirty slots: delete keys in dirty slots
```
This is how an old primary demotes itself to replica of the winner after a failover: the winner's
PONG (higher configEpoch) takes all of the old primary's slots, `cur.numslots` becomes 0 and
`sameShard` holds.

**RecvUpdate(n, s, m)** (L4955-4974)
```
IF s=NULL: drop.  x := lookup(m.nodename); IF x=NULL: drop
IF x.configEpoch ≥ m.configEpoch: drop                 -- "Nothing new"
log "Processing UPDATE message received from ... old configEpoch %llu, new configEpoch %llu"
IF REPLICA ∈ flags(x): clusterSetNodeAsPrimary(x)
x.configEpoch' = m.configEpoch; todo += SAVE|FSYNC
clusterUpdateSlotsConfigWith(x, m.configEpoch, m.slots)
```
UPDATE content (`clusterSendUpdate` L5746-5766): name, configEpoch, slots of x **minus**
`owner_not_claiming_slot`. Sent only on `s.link` (outbound); dropped if NULL.

### 2.7 Epoch handling

**EpochCollision(n, s)** — `clusterHandleConfigEpochCollision` L2743-2756
```
IF s.configEpoch = myself.configEpoch ∧ PRIMARY∈flags(s) ∧ PRIMARY∈flags(myself) ∧ s.name > myself.name (memcmp):
    currentEpoch' = currentEpoch + 1; myself.configEpoch' = currentEpoch'
    todo += SAVE|FSYNC|BROADCAST_ALL
    log "configEpoch collision with node %.40s (%s). configEpoch set to %llu"
```
The guard uses `s.configEpoch` (already raised in 2.2 if `s` claims primary). The node with the
**smaller** name moves; the greatest name never moves. Called only from PING/PONG/MEET processing.
Note: two primaries with configEpoch 0 also collide (fresh cluster) — this resolves them.

**BumpEpochWithoutConsensus(n)** — `clusterBumpConfigEpochWithoutConsensus` L2666-2694; used by
CLUSTER BUMPEPOCH, CLUSTER FAILOVER TAKEOVER, SETSLOT NODE finalize (L8870+), importing-finalize (L3556).
```
max := max{ x.configEpoch : x ∈ nodes, MYSELF ∉ flags(x) }
IF max > currentEpoch THEN currentEpoch' = max
IF myself.configEpoch = 0 ∨ myself.configEpoch ≤ max ∨ myself.configEpoch < currentEpoch':
    currentEpoch'' = currentEpoch' + 1; myself.configEpoch' = currentEpoch''
    todo += SAVE|FSYNC|BROADCAST_ALL; log "New configEpoch set to %llu"; reply BUMPED
ELSE reply STILL
```

**SetConfigEpoch(n, e)** — L9228-9254
```
IF e ≥ 0 ∧ |nodes| = 1 ∧ myself.configEpoch = 0:
    myself.configEpoch' = e; IF currentEpoch < e THEN currentEpoch' = e
    todo += UPDATE_STATE|SAVE         -- NO FSYNC (comment L9248-9250)
    log "configEpoch set to %llu via CLUSTER SET-CONFIG-EPOCH"
```

**Load**: after reading nodes.conf, `currentEpoch := max(currentEpoch, max configEpoch of all nodes)` (L1108-1111).

Every place that writes currentEpoch: L778 (load), L1111, L1865 (RESET HARD → 0), L2678, L2687,
L2750, L4362, L6670-6675 (election), L9245.

### 2.8 Gossip section — `clusterProcessGossipSection` L3077-3225

```
s' := link.node IF link.node≠NULL ∧ HANDSHAKE∉flags ELSE lookup(m.sender)
IF any gossip entry has an invalid id: free link; RETURN 0
FOR g IN m.gossip:
  x := lookup(g.name)
  IF x ≠ NULL ∧ x ≠ myself:
     IF s' ≠ NULL:
        IF g.flags ∩ {FAIL, PFAIL} ≠ ∅:
            IF VotingPrimary(s') ∧ AddFailureReport(x, s'): log VERBOSE "... reported node ... as not reachable."
            markNodeAsFailingIfNeeded(x)                  (L3131)  -- evaluated even if s' is not voting
        ELSE IF DelFailureReport(x, s'): log VERBOSE "... reported node ... is back online."
     IF g.flags ∩ {FAIL,PFAIL} = ∅ ∧ nodeInNormalState(x) ∧ x.ping_sent = 0 ∧ FailureReportsCount(x) = 0:
        pt := g.pong_received * 1000
        IF pt ≤ now + 500 ∧ pt > x.pong_received: x.pong_received' = pt     (L3144-3158)
     IF x.flags ∩ {FAIL,PFAIL} ≠ ∅ ∧ NOADDR ∉ g.flags ∧ g.flags ∩ {FAIL,PFAIL} = ∅ ∧ address differs:
        free x.link; x.addr' = g.addr; clear NOADDR; (if x is my primary: replicationSetPrimary)
        log "Address updated for node %.40s (%s), now %s:%d"; todo += SAVE|UPDATE_STATE
  ELSE IF x = NULL ∧ s' ≠ NULL ∧ NOADDR ∉ g.flags ∧ ¬blacklisted(g.name):
     add node{name=g.name, flags = g.flags \ {MYSELF}, addr = g.addr, shard_id = random}   (L3205-3216)
```
Notes:
- A gossip-created node takes **all** gossiped flags (PRIMARY/REPLICA/PFAIL/FAIL/NOFAILOVER/…), but
  `replicaof = NULL`, `configEpoch = 0`, no slots, `fail_time = 0` even if FAIL is set.
- Gossip pong_received is in whole seconds, so it can move pong_received backward-in-precision only
  forward-in-value (guard `pt > x.pong_received`).

### 2.9 Ping extensions — `clusterProcessPingExtensions` L3853-3972

Relevant to this area:
- FORGOTTEN_NODE(name, ttl) (L3893-3913): IF named node = sender: free link, RETURN 0. IF named node
  exists, ≠ myself, and is not my primary: blacklist[name] := now + ttl; clusterDelNode(node);
  todo += UPDATE_STATE|SAVE. (Note: no log line on the success path.)
- SHARDID: `updateShardId(sender, id)`; if absent, the sender's primary's shard id is used (L3951).
  updateShardId (L1507-1545) refuses a replica shard id that differs from its primary's
  (log `"Shard id %.40s update request for node id %.40s diverges from existing primary shard id %.40s, rejecting!"`).
- REPLICA_PRIORITY: sets `sender.replica_priority` (0 if absent).
Sent extensions (`writePingExtensions` L3757-3835): hostname etc., one FORGOTTEN_NODE per non-expired
blacklist entry with remaining ttl, SHARDID always, REPLICA_PRIORITY if ≠ 0.

### 2.10 Failure detection

**CronPfail(n, x)** — `clusterCron` loop L7134-7212, for each x ∉ {MYSELF, NOADDR, HANDSHAKE}:
```
ping_delay := now - x.ping_sent; data_delay := now - x.data_received
IF x.link ∧ now - x.link.ctime > NT ∧ x.ping_sent ∧ ping_delay > NT/2 ∧ data_delay > NT/2: free x.link   (L7145)
IF x.link ∧ now - x.link.ctime > NT ∧ x.ping_sent ∧ ping_delay > NT: free x.link                      (L7161)
IF x.link ∧ x.ping_sent = 0 ∧ now - x.pong_received > PI: send PING(x); CONTINUE       (L7171-7176)
     where PI = cluster_ping_interval (hidden) or NT/2
IF mf_end ∧ primary(myself) ∧ mf_replica = x ∧ x.link: send PING(x); CONTINUE           (L7180-7184)
IF x.ping_sent = 0: CONTINUE
IF min(ping_delay, data_delay) > NT ∧ x.flags ∩ {PFAIL,FAIL} = ∅:                      (L7199-7210)
    log "NODE %.40s (%s) possibly failing."; flags(x) += PFAIL; update_state := 1
    IF VotingPrimary(myself): markNodeAsFailingIfNeeded(x)
```
Plus once per second (every 10th tick) PING the node with the oldest pong among 5 random nodes
having a link and no ping outstanding (L7086-7107).
Note: any inbound data from x (`data_received`) suppresses PFAIL even if our PING got no PONG.
Note: PFAIL is NOT saved immediately (only via update_state → clusterUpdateState; no SAVE flag).

**AddFailureReport(x, r)** (L2292-2335): IF FAIL∈flags(x): return 0. bucket := ⌊now/1000⌋·1000 + 1000.
If r already has entry with same bucket: return 0; else replace r's entry with (bucket, r).
Returns 1 only for a new reporter.
**CleanupFailureReports(x)** (L2345-2370): drop entries with bucket ≤ now − 2·NT.
**FailureReportsCount(x)** = cleanup then size (L2403-2406).
Model: `reports[x] ⊆ Nodes × Time`, valid while `t > now − 2·NT`, where `t` ≤ report time + 1 s.

**markNodeAsFailingIfNeeded(x)** (L2879-2904)
```
IF PFAIL ∉ flags(x) ∨ FAIL ∈ flags(x): RETURN
f := FailureReportsCount(x) + (IF VotingPrimary(myself) THEN 1 ELSE 0)
IF f < size÷2 + 1: RETURN
log "Marking node %.40s (%s) as failing (quorum reached)."
markNodeAsFailing(x); clusterSendFail(x.name)    -- broadcast FAIL on all outbound links
```
Reports from non-voting senders are never added (L3127), but existing reports are not removed
when the reporter later loses its slots; they expire by time only.

**markNodeAsFailing(x)** (L2834-2856)
```
flags(x) += FAIL; IF x.voter_state = CAN_RESPOND THEN x.voter_state := FAILED_WITHOUT_RESPONSE
x.fail_time := now; flags(x) -= PFAIL
IF REPLICA∈flags(myself) ∧ myself.replicaof = x: myself.flags += MY_PRIMARY_FAIL; todo += HANDLE_FAILOVER
todo += SAVE|UPDATE_STATE
```

**RecvFail(n, s, m)** (L4883-4895)
```
IF s = NULL: log "Ignoring FAIL message from unknown node %.40s about %.40s"; drop
x := lookup(m.about)
IF x ≠ NULL ∧ x.flags ∩ {FAIL, MYSELF} = ∅:
    log "FAIL message received from %.40s (%s) about %.40s (%s)"; markNodeAsFailing(x)
```
No check that `s` is a voting primary, no check that x was PFAIL locally. FAIL is not re-broadcast.

**clearNodeFailureIfNeeded(x)** (L2913-2950), called only on PONG on our outbound link to x while FAIL:
```
IF ¬VotingPrimary(x):
    log "Clear FAIL state for node %.40s (%s): %s is reachable again."   ("replica" | "primary without slots")
    clear FAIL; FAILED_WITHOUT_RESPONSE→CAN_RESPOND; IF x is my primary: clear MY_PRIMARY_FAIL; todo += UPDATE_STATE|SAVE
IF VotingPrimary(x) ∧ now - x.fail_time > 2·NT:
    log "Clear FAIL state for node %.40s (%s): is reachable again and nobody is serving its slots after some time."
    same updates
```
"Nobody is serving its slots" is implied by `VotingPrimary(x)` (x still owns ≥1 slot locally).
Note both `if` blocks are independent (not else-if), but the second can't fire after the first
because the first only fires when x is not voting.

### 2.11 Replica election (automatic and manual)

Entry points: `clusterCron` every tick if replica (L7226-7229), `clusterBeforeSleep` when
HANDLE_FAILOVER or HANDLE_MANUALFAILOVER is set (L7254-7271). Skipped if module flag NO_FAILOVER.

Constants inside `clusterHandleReplicaFailover` (L6464-6713):
- `auth_timeout = max(2·NT, 2000)`; `auth_retry_time = 2·auth_timeout` (L6481-6483)
- `delay = min(NT/30, 500)` (or `debug_cluster_failover_delay`) (L6487-6488)
- `auth_age = now − failover_auth_time` computed at entry (L6466)
- `manual = mf_end ≠ 0 ∧ mf_can_start` (L6468)

```
HandleReplicaFailover(n):
  todo -= HANDLE_FAILOVER
  IF PRIMARY∈flags(myself) ∨ myself.replicaof = NULL ∨ (FAIL ∉ flags(myself.replicaof) ∧ ¬manual)
     ∨ (no_failover = YES ∧ ¬manual):                                   (L6496-6504)
      cant_failover_reason := NONE; RETURN                               -- election state is NOT cleared
  data_age := (unixtime − (connected ? primary.last_interaction : repl_down_since))·1000
  IF data_age > NT THEN data_age −= NT
  IF validity_factor ≠ 0 ∧ data_age > repl_ping_period·1000 + NT·validity_factor ∧ ¬manual:
      LogCant(DATA_AGE); RETURN                                          (L6522-6529)
  IF no_failover = IF_EMPTY ∧ ¬manual ∧ replOffset = 0: LogCant(NO_DATA); RETURN  (L6542-6546)

  -- schedule a new election
  IF auth_age > auth_retry_time:                                          (L6550)
      failover_auth_time := now + delay + random()%delay     (debug: now + delay)
      failover_auth_count := 0; failover_auth_sent := 0
      failover_auth_rank := ReplicaRank(); failover_auth_time += rank·2·delay
      IF replOffset(myself) = 0: failover_auth_time += 500
      failover_failed_primary_rank := FailedPrimaryRank(); failover_auth_time += fprank·delay
      IF mf_end ≠ 0: failover_auth_time := now; rank := 0; fprank := 0
      IF mf_end = 0 ∧ BestRanked(): failover_auth_time := now; log "This is the best ranked replica and can initiate the election immediately."
      IF failover_auth_time = now: auth_age := 0
      log "Start of election delayed for %lld milliseconds (rank #%d, primary rank #%d, offset %lld, replica priority %u)."
      broadcast PONG to replicas of my primary (CLUSTER_BROADCAST_LOCAL_REPLICAS)  (L6604)
      IF now < failover_auth_time: RETURN

  -- re-rank while waiting (automatic only)
  IF failover_auth_sent = 0 ∧ mf_end = 0 ∧ failover_auth_time ≠ now:   (L6624-6650)
      r := ReplicaRank(); IF r ≠ rank: failover_auth_time += (r − rank)·2·delay; rank := r
          log "Replica rank updated to #%d, added %lld milliseconds of delay."
      fr := FailedPrimaryRank(); IF fr ≠ fprank: failover_auth_time += (fr − fprank)·delay; fprank := fr
          log "Failed primary rank updated to #%d, added %lld milliseconds of delay."
      IF BestRanked(): failover_auth_time := now; log "Myself become the best ranked replica, initiate the election immediately."
  IF now < failover_auth_time: LogCant(WAITING_DELAY); RETURN
  IF auth_age > auth_timeout: LogCant(EXPIRED); RETURN                  (L6659)

  -- request votes
  IF failover_auth_sent = 0:                                              (L6665-6687)
      currentEpoch := currentEpoch + 1         (debug: := debug_cluster_failover_epoch, once)
      failover_auth_epoch := currentEpoch
      log "Starting a failover election for epoch %llu, node config epoch is %llu"
      ResetVoterStates()       -- each node: FAIL ? FAILED_WITHOUT_RESPONSE : CAN_RESPOND  (L6128-6138)
      RequestFailoverAuth()    -- broadcast AUTH_REQUEST (2.11.1)
      failover_auth_sent := 1; todo += SAVE|UPDATE_STATE|FSYNC; RETURN
  -- count votes
  IF failover_auth_count ≥ size÷2 + 1:                                    (L6688-6710)
      log "Failover election won: I'm the new primary."
      IF myself.configEpoch < failover_auth_epoch:
          myself.configEpoch := failover_auth_epoch; todo += SAVE|FSYNC|BROADCAST_ALL
          log "configEpoch set to %llu after successful failover"
      ReplaceYourPrimary()     (2.11.4)
  ELSE LogCant(WAITING_VOTES)
```
Observations for the model:
- `size` here is the local `cluster.size` at the time of the check, not at request time.
- No check at win time that `failover_auth_epoch` still equals `currentEpoch`, or that the primary
  is still FAIL beyond the precondition at function entry.
- `auth_age` is relative to the *scheduled* time, so the window for collecting votes is
  `[failover_auth_time, failover_auth_time + auth_timeout]`.
- An election aborted with `failover_auth_time := 0` (L4374, L6223, L6453, L7775, L6862) makes
  `auth_age` huge, so the next call schedules a fresh election immediately (with delays).

**ReplicaRank()** (L6247-6289): count of other replicas r of my primary with NOFAILOVER ∉ flags(r) and
(r.repl_offset > myoff) ∨ (= ∧ r.priority < mine) ∨ (= ∧ = ∧ r.name < myname). Uses gossiped offsets
(`repl_offset` from headers), my own offset is live.
**FailedPrimaryRank()** (L6291-6326): count of nodes x with FAIL, VotingPrimary(x), num_replicas>0,
(validity_factor=0 ∨ now − x.fail_time ≤ NT·validity_factor), and x.shard_id < myself.shard_id.
**BestRanked()** (L174-180): `mf_end = 0 ∧ replOffset(myself) ≠ 0 ∧ rank = 0 ∧ fprank = 0 ∧
∀ r ∈ replicas(my primary): MY_PRIMARY_FAIL ∈ flags(r)` (L6330-6345; includes myself).

#### 2.11.1 AUTH_REQUEST send — `clusterRequestFailoverAuth` L5925-5950
Header: currentEpoch = new epoch, configEpoch = primary's configEpoch, myslots = primary's slots.
`FORCEACK` IF `mf_end ≠ 0` (any MF, including after the 'default' MF got the offset)
or IF `mf_end = 0 ∧ BestRanked() ∧ now − myself.replicaof.fail_time ≤ 2·NT`.
Broadcast on all outbound links (also to replicas, which ignore it).

#### 2.11.2 Vote — `clusterSendFailoverAuthIfNeeded(s, m)` L6014-6125 (after 2.2 already raised currentEpoch)
```
P := s.replicaof
IF ¬VotingPrimary(myself): RETURN (silent, no NACK)
IF ¬safe_to_join: NACK(NOT_SAFE); RETURN
IF m.currentEpoch < currentEpoch: NACK(REQ_EPOCH_OLD); RETURN
IF lastVoteEpoch = currentEpoch: NACK(ALREADY_VOTED); RETURN
IF PRIMARY∈flags(s): NACK(REQ_IS_PRIMARY); RETURN
IF P = NULL: NACK(NO_PRIMARY); RETURN
IF FAIL ∉ flags(P) ∧ ¬FORCEACK: NACK(PRIMARY_UP); RETURN
FOR j ∈ m.myslots: IF ¬unclaimed(j) ∧ slots[j].configEpoch > m.configEpoch:
    send UPDATE(slots[j]) to s; NACK(STALE_CONFIG); RETURN
lastVoteEpoch := currentEpoch; todo += SAVE|FSYNC
send AUTH_ACK to s (on s.link; dropped if NULL)
log "Failover auth granted to %.40s (%s) for epoch %llu"
```
- The vote is for epoch `currentEpoch` (= max(old, request epoch)); since currentEpoch was raised
  first, `m.currentEpoch < currentEpoch` is the only "old" case.
- `P` is the voter's view of the requester's primary. The voter does **not** check that `P` is the
  owner of `m.myslots` or that it has slots at all.
- NACK only sent if `s.link ≠ NULL` and `s` advertised FAILOVER_AUTH_NACK_SUPPORTED (L5985-5990).
  NACK payload echoes `m.currentEpoch` (request epoch).
- One vote per epoch per voter, across ALL shards.

#### 2.11.3 ACK / NACK receive
```
RecvAck(n, s, m) (L4904-4911, L6140-6162):
  IF s ≠ NULL ∧ VotingPrimary(s) ∧ m.currentEpoch ≥ failover_auth_epoch
     ∧ failover_auth_time ≠ 0 ∧ failover_auth_sent ∧ s.voter_state ∉ {ACKED, NACKED}:
      s.voter_state := ACKED; failover_auth_count++; todo += HANDLE_FAILOVER
      log "Failover auth ACK from %.40s (%s) for epoch %llu (ACKs %d, quorum %d)"
  -- FAILED_WITHOUT_RESPONSE voters CAN still ack (partial netsplit).
  -- An ACK from an older epoch's grant is accepted if the voter's currentEpoch has since reached
  --    failover_auth_epoch (check is on the HEADER currentEpoch, not the voted epoch).

RecvNack(n, s, m) (L4912-4928, L6178-6209):
  IF s ≠ NULL ∧ failover_auth_time ≠ 0 ∧ failover_auth_sent ∧ VotingPrimary(s) ∧ m.nack.epoch = failover_auth_epoch
     ∧ s.voter_state = CAN_RESPOND:
      IF reason ∉ {ALREADY_VOTED, REQ_EPOCH_OLD, STALE_CONFIG}:
          log "Ignoring failover auth NACK [%s] from %.40s (%s) for epoch %llu: a new election would draw the same answer."
      ELSE s.voter_state := NACKED; todo += UPDATE_STATE
          log "Failover auth NACK [%s] from %.40s (%s) for epoch %llu"

QuorumUnreachable (in clusterUpdateState, L7582 → L6211-6245):
  IF nacked > 0 ∧ failover_auth_time ≠ 0 ∧ failover_auth_sent ∧ size − nacked − failed_wo_resp < size÷2+1:
      failover_auth_time := 0; todo += HANDLE_FAILOVER
      log "Failover election for epoch %llu cannot reach quorum %d (ACKs %d, NACKs %d, dead voters %d). Resetting ..."
```

#### 2.11.4 Taking over — `clusterFailoverReplaceYourPrimary` L6412-6462
```
old := myself.replicaof; IF PRIMARY ∈ flags(myself) ∨ old = NULL: RETURN
log "Setting myself to primary in shard %.40s after failover; my old primary is %.40s (%s)"
clusterSetNodeAsPrimary(myself)                  -- replicationUnsetPrimary (new replid)
FOR j ∈ old.slots: slots[j] := myself
clusterUpdateState()                             -- immediate
todo += SAVE|FSYNC|BROADCAST_ALL
resetManualFailover(); verifyClusterConfigWithData(); failover_auth_time := 0
```
The old primary keeps `PRIMARY` in the winner's view until the old primary's own packet says
otherwise (it now owns 0 slots, so it is not voting). Other nodes learn via PONG broadcast →
2.6 (higher configEpoch takes slots) and → 2.5 when the old primary later announces it is a replica.

### 2.12 Manual failover

**CmdFailover(n, mode)** (L9150-9224), mode ∈ {default, FORCE, TAKEOVER}; REPLICAID only from the
primary client (shutdown auto-failover, L1749-1806).
```
IF REPLICAID given ∧ ≠ myself.name: reply OK, no-op
IF PRIMARY ∈ flags(myself): error; IF myself.replicaof = NULL: error
IF mode = default ∧ (FAIL ∈ flags(myself.replicaof) ∨ myself.replicaof.link = NULL): error  (L9188)
resetManualFailover(); mf_end := now + mf_timeout      (default mf_timeout 5000 ms, config.c:3666)
CASE TAKEOVER: log "Taking over the primary (user request from '%s')."
               BumpEpochWithoutConsensus(); ReplaceYourPrimary()   -- no votes, no pause
CASE FORCE:    log "Forced failover user request accepted ..." (or "... primary request accepted ...")
               manualFailoverCanStart(); todo += HANDLE_MANUALFAILOVER
CASE default:  log "Manual failover user request accepted ..."; send MFSTART to primary (on link; dropped if NULL)
```
`manualFailoverCanStart()` (L6846-6870): assert ¬mf_can_start; IF failover_auth_time ≠ 0:
failover_auth_time := 0 (log "Failover election in progress for epoch %llu, but received a new manual failover. Resetting the election.");
mf_can_start := 1.

**RecvMfstart(primary n, s)** (L4929-4954)
```
IF s = NULL ∨ s.replicaof ≠ myself: log ignore; drop
resetManualFailover(); mf_end := now + mf_timeout; mf_replica := s
pauseActions(PAUSE_DURING_FAILOVER, until now + 2·mf_timeout, CLIENT_WRITE|EXPIRE|EVICT|REPLICA)
log "Manual failover requested by replica %.40s (%s)."
send PING to s on the receiving link (carries PAUSED + offset)
```
Note: no check that `myself` is a primary (if it was demoted but `s.replicaof = myself` in our view,
it would pause). Cron then PINGs `mf_replica` every tick (L7180).

**HandleManualFailover(replica n)** (L6894-6918)
```
IF mf_end = 0 ∨ mf_can_start: RETURN
IF mf_primary_offset = -1: RETURN
IF mf_primary_offset = replicationGetReplicaOffset():
    manualFailoverCanStart(); log "All primary replication stream processed, manual failover can start."
    todo += HANDLE_FAILOVER
ELSE todo += HANDLE_MANUALFAILOVER   (re-check next loop)
```
Then the election of 2.11 runs with `mf_end ≠ 0` → zero delay, FORCEACK.

**MF timeout** `manualFailoverCheckTimeout` (L6885-6891), each cron on both roles:
`IF mf_end ≠ 0 ∧ mf_end < now: log "Manual failover timed out."; resetManualFailover()`.
`resetManualFailover` (L6872-6883): IF mf_replica ≠ NULL: unpause; mf_end := 0; mf_can_start := 0;
mf_replica := NULL; mf_primary_offset := -1. Note: it does not reset `failover_auth_*`.
Also called by ReplaceYourPrimary, clusterSetPrimary, CLUSTER RESET, REPLICATE NO ONE.

### 2.13 Replica migration — `clusterHandleReplicaMigration` L6735-6815

Cron pre-check (L7134-7144, L7232): myself replica; `orphaned` = count of non-FAIL primaries with
0 non-FAIL replicas, numslots>0, MIGRATE_TO; `max_replicas` = max non-FAIL replicas of a non-FAIL
primary; call if orphaned>0 ∧ max_replicas ≥ 2 ∧ my primary has max_replicas ∧ allow_replica_migration.
```
IF state ≠ OK: RETURN
IF myself.replicaof = NULL: RETURN
ok := |{r ∈ replicas(my primary): FAIL,PFAIL ∉ flags(r)}|; IF ok ≤ migration_barrier: RETURN  (default 1)
candidate := min-name replica among all primaries having exactly max_replicas non-FAIL replicas (starting from myself)
target := first (dict order) orphaned primary with numslots > 0; maintain orphaned_time per node
IF target ∧ candidate = myself ∧ now − target.orphaned_time > 5000 ∧ ¬module NO_FAILOVER:
    log "Migrating to orphaned primary %.40s (%s) in shard %.40s"
    clusterSetPrimary(target, 1, 1); todo += SAVE|FSYNC|BROADCAST_ALL
```
MIGRATE_TO is set when a primary gains a replica (L2439), when a primary gets its first slot and
some primary has replicas (L7366), and on another node that is promoted (L3304). It is cleared when
`num_replicas` reaches 0 in `clusterNodeRemoveReplica` (L2423) and when the node is demoted
(L4710, L7731). So a primary whose replicas all *fail* (but stay in its replica list) keeps MIGRATE_TO.

### 2.14 Local role changes: clusterSetPrimary, REPLICATE

**clusterSetPrimary(x, closeSlots, full_sync)** (L7727-7780)
```
assert x ≠ myself ∧ myself.numslots = 0
IF PRIMARY ∈ flags(myself): flags −= {PRIMARY, MIGRATE_TO}; flags += REPLICA
ELSE IF myself.replicaof ≠ NULL: remove myself from old primary's replicas
IF closeSlots: clear migrating/importing dicts
myself.replicaof := x
MY_PRIMARY_FAIL := (FAIL ∈ flags(x))
updateShardId(myself, x.shard_id); add myself to x.replicas
replicationSetPrimary(x.ip, port, full_sync, true); drop shard-channel subs not owned
resetManualFailover(); slot-migration job transitions
IF failover_auth_time ≠ 0: failover_auth_time := 0
```
Callers: UPDATE/PONG demotion (L3615), sub-replica fix (L4786), replica migration (L6811),
SETSLOT NODE losing last slot (L8846), CLUSTER REPLICATE (L9137).
Note: myself.configEpoch is NOT reset on demotion; but after restart a replica loads configEpoch 0 (L1010).

**CmdReplicate(n, id)** (L9089-9139)
```
x := lookup(id); require x ≠ NULL, x ≠ myself, REPLICA ∉ flags(x)
IF PRIMARY ∈ flags(myself) ∧ (myself.numslots ≠ 0 ∨ db not empty): error
IF myself.replicaof = x: OK
clusterSetPrimary(x, 1, 1); todo += UPDATE_STATE|SAVE|BROADCAST_ALL      -- NO FSYNC
```
Not allowed inside scripts (CVE fix, commit fabaf96e3).
Note: `x` may be a primary with 0 slots or one we consider FAIL.

**CmdReplicateNoOne(n)** (L9072-9086)
```
IF primary: OK. ELSE log "Stop replication and turning myself into empty primary (request from '%s')."
clusterSetNodeAsPrimary(myself); flush all data; verifyClusterConfigWithData(); close slots; resetManualFailover()
updateShardId(myself, random)  log "Moving myself to a new shard %.40s."
todo += UPDATE_STATE|SAVE|BROADCAST_ALL
```
configEpoch kept (it advertises its old configEpoch as an empty primary; collisions possible, 2.7).

### 2.15 FORGET and blacklist

**CmdForget(n, id)** (L9041-9066)
```
x := lookup(id)
IF x = NULL: OK IF blacklisted(id) ELSE error
IF x = myself: error; IF REPLICA∈flags(myself) ∧ myself.replicaof = x: error "Can't forget my master!"
log "Cluster forget %s (user request from '%s')."
blacklist[x.name] := time(NULL) + blacklist_ttl   (default 60 s)   (L2799-2811)
clusterDelNode(x); todo += UPDATE_STATE|SAVE
```
**clusterDelNode(x)** (L2504-2535): clear importing/migrating pointers to x, unassign x's slots
(slots become NULL, not reassigned), remove failure reports *made by* x from all nodes,
remove from shard, `freeClusterNode` (x's replicas get `replicaof = NULL`; x removed from its
primary's replicas; links freed).
Blacklist effects: gossip will not re-add the id while `expire ≥ unixtime` (L3205, L2785-2830).
MEET to the same address creates a new HANDSHAKE node; when its PONG arrives with the forgotten id,
`lookup(sender)` is NULL (deleted) so the node is renamed and re-added — the blacklist does not block
handshakes. FORGOTTEN_NODE extension propagates forget with the remaining TTL (2.9).
Blacklist is in memory only.

### 2.16 CLUSTER RESET — `clusterReset(hard)` L1843-1920; command L9256-9284

Refused for a primary that has keys. Then:
```
close all slots; resetManualFailover(); purge hotkeys; unassign all slots
empty shards dict; clusterDelNode every node ≠ myself; empty blacklist
drop slot import/export jobs
IF hard: currentEpoch := 0; lastVoteEpoch := 0; myself.configEpoch := 0
         log "configEpoch set to 0 via CLUSTER RESET HARD"; new random name; log "Node hard reset, now I'm %.40s"
new random shard_id (both soft and hard); log "Moving myself to a new shard %.40s."
IF replica: clusterSetNodeAsPrimary(myself); flush all data
todo += SAVE|UPDATE_STATE|FSYNC
```
Soft reset keeps the node id and epochs. HARD reset lowers `lastVoteEpoch`: if the node later rejoins
with the same id this is a vote-safety risk; with a new id it is a new voter (see §5).

### 2.17 Cron, beforeSleep, cluster state

**clusterCron** (L7049-7243) every 100 ms (server.c:1784):
1. hostname refresh, `clusterSlotMigrationCron()`.
2. per-node: free links over the send-queue limit; CronReconnect (2.1).
3. every 10th tick: random PING (2.10).
4. per-node loop: orphan stats, link-reset rules, PINGs, PFAIL (2.10).
5. IF replica ∧ primary_host = NULL ∧ myself.replicaof has address: `replicationSetPrimary` (L7217-7219).
6. `manualFailoverCheckTimeout()`.
7. IF replica: `HandleManualFailover`; `HandleReplicaFailover` (unless module NO_FAILOVER); replica migration.
8. IF update_state ∨ state = FAIL: `clusterUpdateState()`.

**clusterBeforeSleep** (L7245-7298), once per event-loop iteration, before sockets are written:
```
IF UPDATE_STATE ∈ todo: clusterUpdateState()     (may abort an election and add HANDLE_FAILOVER)
flags := todo; todo := 0
IF HANDLE_MANUALFAILOVER ∈ flags ∧ replica: HandleManualFailover(); HandleReplicaFailover()
ELSE IF HANDLE_FAILOVER ∈ flags ∧ replica: HandleReplicaFailover()
IF HANDLE_SLOT_MIGRATION: clusterSlotMigrationCron()
IF SAVE_CONFIG ∈ flags:
    fsync := FSYNC_CONFIG ∈ flags
    IF save_behavior = SYNC (default): drain bio; clusterSaveConfigOrDie(fsync)     -- exit(1) on failure
    ELSE IF BEST_EFFORT: queue bio job (content snapshotted now), failures only logged
IF BROADCAST_ALL ∈ flags: PONG to every node with an outbound link, not in handshake
```
Note: flags set *during* step HandleReplicaFailover (e.g. SAVE|FSYNC after `currentEpoch++`) are
added to `todo`, not to `flags`, so they are handled at the NEXT beforeSleep — but the
AUTH_REQUEST queued in the same step is written by the event loop in between. See §5.

**clusterUpdateState** (L7516-7647)
```
todo −= UPDATE_STATE
first_call_time := first_call_time or now      (static; first call after process start)
IF PRIMARY ∈ flags(myself) ∧ state = FAIL ∧ now − first_call_time < 2000:
    safe_to_join := 0; RETURN                 -- size is NOT recomputed
safe_to_join := 1
new := OK
IF require_full_coverage ∧ ∃ j: slots[j] = NULL ∨ FAIL ∈ flags(slots[j]): new := FAIL (NOT_FULL_COVERAGE)
size := |{x: VotingPrimary(x)}|; reachable := |{x: VotingPrimary(x) ∧ flags ∩ {FAIL,PFAIL} = ∅}|
nacked, fwr := counts of voter states among voting primaries
IF nacked > 0: QuorumUnreachable(nacked, fwr)   (2.11.3)
IF reachable < size÷2+1: new := FAIL (MINORITY_PARTITION); among_minority_time := now
IF new ≠ state:
    rejoin := clamp(NT, 500, 5000)
    IF new = OK ∧ PRIMARY ∈ flags(myself) ∧ now − among_minority_time < rejoin: RETURN
    log "Cluster state changed: %s" ("ok" | "fail"); state := new; on FAIL log reason
```
Note the minority test counts PFAIL as unreachable but the coverage test only FAIL.
Note: myself counts as reachable (it never has PFAIL/FAIL).

### 2.18 nodes.conf save / load / fsync

Content (`clusterGenNodesConfContent` L1120-1125): one line per non-HANDSHAKE node
(`clusterGenNodeDescription` L7818-7910): `id ip:port@cport[,hostname][,aux=val...] flags replicaof|-
ping_sent pong_received nodeEpoch(node) connected|disconnected slots... [open slots, myself only]`,
then `vars currentEpoch <E> lastVoteEpoch <V>`.

Write (`clusterSaveConfigImpl` L1147-1250): write temp file → (fsync if requested) → close →
rename over nodes.conf → (fsync directory if requested). Atomic replace: after a crash either the old
or the new file exists. Without fsync, a crash after rename can lose the new content (old file comes back).

Which state changes request FSYNC (the durable ones):
- `currentEpoch++` for election (L6683), collision (L2752), bump (L2689)
- `lastVoteEpoch` grant (L6119)
- configEpoch raise from header (L4366) and from UPDATE (L4968), win (L6696)
- ReplaceYourPrimary (L6443), clusterReset (L1919), demotion via slots/role (L3487, L3515, L3557, L3618, L4715, L4787)
- replica migration (L6813), SETSLOT NODE loss of last slot, myself shard-id change from primary (L1542)
SAVE without FSYNC: FAIL/PFAIL-clear, address changes, handshake rename, REPLICATE, FORGET,
SET-CONFIG-EPOCH, REPLICATE NO ONE, role learned via `clusterSetNodeAsPrimary`, FORGOTTEN_NODE.

Synchronous saves outside beforeSleep: `clusterInit` when no config (fsync, L1671);
`verifyClusterConfigWithData` when it changed slots (fsync, L7700-7703);
`CLUSTER SAVECONFIG` (fsync, L9031-9038); shutdown (`clusterHandleServerShutdown`, fsync, L1813-1815).

Load (`clusterLoadConfig` L720-1117), relevant semantics:
- missing or empty file → C_ERR → new random id, PRIMARY|MYSELF, save (L1660-1671).
- `fail?` → PFAIL, `fail` → FAIL with `fail_time = now`, `noaddr` → NOADDR|FAIL, `handshake` → HANDSHAKE.
- replica with known primary: configEpoch := 0; primary: configEpoch from file.
- ping_sent / pong_received: non-zero → `now`, zero stays zero. So a restarted node with
  `ping_sent ≠ 0` restarts PFAIL timing from load time.
- replicaof cycles → panic (L1094-1100); corrupted line → panic.
- after load `currentEpoch := max(currentEpoch, max configEpoch)`.
- MEET, MIGRATE_TO (recomputed), MY_PRIMARY_FAIL, failure reports, blacklist, election and MF state are lost.
After load, `verifyClusterConfigWithData` (server.c:8240) may claim unassigned slots that have keys
(primary only), without bumping configEpoch (L7680-7686).

---------------------------------------------------------------------------------------------------

## 3. Constants, timeouts and use of time

NT = `cluster-node-timeout` (default 15000 ms, config.c:3657). Cron period 100 ms (server.h:737).

| Constant | Value | Where | Role |
|---|---|---|---|
| Handshake timeout HT | max(NT, 1000) | L6920-6926 | delete HANDSHAKE node; MEET re-send gap; "known node re-MEETs us" check |
| PING interval | `cluster-ping-interval` or NT/2 | L7170-7172 | ping a node with no outstanding ping |
| Link reset 1 | link age > NT ∧ ping outstanding > NT/2 ∧ no data > NT/2 | L7145 | reconnect |
| Link reset 2 | link age > NT ∧ ping outstanding > NT | L7161 | reconnect |
| PFAIL | min(ping_delay, data_delay) > NT | L7199 | local suspicion |
| Fail report validity | 2·NT (`CLUSTER_FAIL_REPORT_VALIDITY_MULT`, H13); reports bucketed to next whole second | L2258-2370 | FAIL quorum window |
| FAIL undo for voting primary | 2·NT (`CLUSTER_FAIL_UNDO_TIME_MULT`, H14) | L2906-2935 | clear FAIL when reachable and still owning slots |
| FORCEACK by best-ranked replica | only while now − primary.fail_time ≤ 2·NT | L5944-5946 | |
| Reconnect backoff | (NT/2)/10 per node, budget per cron | L6966-6975, L7036-7047 | |
| `delay` | min(NT/30, 500) | L6487 | base election delay |
| Election start | now + delay + rand[0,delay) + 2·delay·rank + (500 if offset 0) + delay·fprank; 0 if MF or best-ranked | L6550-6588 | |
| `auth_timeout` | max(2·NT, 2000) (`CLUSTER_OPERATION_TIMEOUT` cluster.h:32) | L6481 | vote collection window |
| `auth_retry_time` | 2·auth_timeout | L6483 | min gap between election starts |
| Data age limit | repl_ping_replica_period·1000 + NT·validity_factor (factor default 10), after subtracting NT | L6507-6529 | automatic failover only |
| MF timeout | `cluster-manual-failover-timeout` default 5000 | L4944, L9193 | mf_end on both sides |
| MF client pause | 2·mf_timeout (`CLUSTER_MF_PAUSE_MULT`, H15) | L4946 | primary pauses writes |
| Replica migration delay | 5000 ms (`CLUSTER_REPLICA_MIGRATION_DELAY`, H16) | L6806 | |
| Writable delay | 2000 ms (`CLUSTER_WRITABLE_DELAY`) | L7514, L7531 | safe_to_join=0, primary stays FAIL after restart |
| Rejoin delay | clamp(NT, 500, 5000) | L7598-7609 | primary that was in minority waits before OK |
| Blacklist TTL | `cluster-blacklist-ttl` 60 s | L2809, config.c:3652 | |
| Gossip pong tolerance | +500 ms in the future | L3155 | |
| Gossip count | max(3, nodes·gossip_perc/100) capped at nodes−2, plus all PFAIL nodes | L5512-5517 | |

Time sources: `mstime()` (wall-clock ms), `server.unixtime` (cached seconds; data_age and blacklist),
`server.mstime` (cached ms, gossip). Gossip times are transmitted in seconds (truncation).
No clock synchronization is assumed except in: gossip pong_received (accepted ≤ local now + 500 ms),
and blacklist TTL in FORGOTTEN_NODE (relative seconds, re-anchored on receiver's clock).

Where correctness depends on timing (not only liveness):
- None of the safety guards of the election are time-based (votes are per epoch). Timing only
  orders replicas (rank delays) to avoid split votes.
- **Data loss** (not split-brain) depends on timing: a replica can be promoted while the old
  primary still accepts writes in a minority partition until it sees state FAIL (reachable <
  quorum after PFAIL ⇒ ≥ NT). Writes accepted during that window are lost.
- FAIL undo after 2·NT for a primary whose slots were not taken over relies on the assumption that a
  failover would have completed within 2·NT.
- Manual failover relies on the primary's write pause (2·mf_timeout) outlasting the replica's MF
  (mf_timeout) so the offset stays equal. The pause is lifted early by `resetManualFailover` on the
  primary when its own mf_end expires (mf_timeout).

## 4. Invariants the code intends

From asserts, comments and docs in the source (no separate spec docs exist in this repo):

I1 (one vote per epoch per voter): a voter grants at most one AUTH_ACK per value of `currentEpoch`,
    and `lastVoteEpoch` is monotonic except CLUSTER RESET HARD (L6049, L6118, L1866). Persistence
    before send relies on the SYNC save mode (§5 S1).
I2 (epochs monotonic): `currentEpoch` never decreases at runtime except RESET HARD; `x.configEpoch`
    in any local view only increases (L4364, L4962) except: load sets replica configEpoch to 0
    (L1010), failover in shard sets `P.configEpoch := m.configEpoch` unconditionally (L4672 — can
    lower it), RESET HARD.
I3 (unique election epochs): two replicas that win elections win with different epochs, because each
    needs a majority of voting primaries and each voter votes once per epoch (comment L2702-2706).
I4 (eventual unique configEpoch among primaries): collision handling ensures primaries end with
    distinct configEpochs (comment L2737-2741). Equal configEpochs for primaries serving different
    slots are "not harmful".
I5 (last failover wins): slot ownership goes to the claim with strictly greater configEpoch
    (L3400-3402). `BumpEpochWithoutConsensus` may violate it (comment L2654-2657).
I6 (replica owns no slots): `serverAssert(sender->numslots == 0)` after demotion (L4698, L4709,
    L4728); `serverAssert(myself->numslots == 0)` in clusterSetPrimary (L7729).
I7 (no replicaof cycles): load refuses cycles (L1094); gossip/header refuses claims that close a
    cycle (L4746); `clusterNodeGetPrimary` debug-asserts (L8558).
I8 (replica shard id = primary shard id): updateShardId rejects divergence (L1519-1527).
I9 (header consistency): a replica's header carries its primary's slots and configEpoch, never its own.
I10 (voter state accounting): each voting primary is in exactly one voter state per election; a
    voter that responded keeps its state when later marked FAIL (H120-H125, L2839, L6159).
I11 (FAIL needs majority): FAIL is set locally only with failure reports from ≥ quorum voting
    primaries within 2·NT (counting itself), or by a FAIL message, or PONG id mismatch
    (L2879-2904, L4883-4895, L4577). Comment L2864-2874: agreement is "weak".
I12 (vote requires failed primary or FORCEACK) and (vote requires requester's config not older than
    any slot owner's configEpoch for claimed slots) (L6059, L6082-6110).
I13 (MF no data loss): in default MF the replica requests votes only once its replication offset
    equals the offset the paused primary advertised (L6904).
I14 (atomic nodes.conf): readers see either old or new file (L1131-1140).

---------------------------------------------------------------------------------------------------

## 5. Suspicious spots / model-checking targets

S1. **Election epoch sent before it is persisted.** When `HandleReplicaFailover` runs from
    `clusterBeforeSleep` (HANDLE_FAILOVER/HANDLE_MANUALFAILOVER), it does `currentEpoch++`, queues
    AUTH_REQUEST and adds SAVE|FSYNC to `todo` (L6672-6683). `clusterBeforeSleep` already copied and
    cleared `todo` (L7250-7254), so the save happens at the *next* beforeSleep, after the event loop
    may have written the request. A crash in between restarts the replica with the old currentEpoch.
    Effect: candidate may reuse an epoch number; voters that already voted at that epoch refuse
    (lastVoteEpoch), so likely safe, but worth checking with crash/restart actions. The same ordering
    applies to the "won" branch (L6694-6699, L6443): SAVE|FSYNC|BROADCAST_ALL are deferred to the next
    beforeSleep, so the winner serves its new slots as primary before the promotion is durable. A crash
    in that gap reloads the old nodes.conf (replica, configEpoch 0). Model: a restart can undo a won
    election that clients and possibly peers already observed.
S2. **BEST_EFFORT save mode breaks vote durability.** With `cluster-config-save-behavior best-effort`
    the vote's `lastVoteEpoch` is saved by a bio job that can lag the ACK (L7285-7289). A crash after
    the ACK but before the bio write ⇒ the voter can vote again in the same epoch after restart ⇒
    two winners in one epoch ⇒ equal configEpochs for the same slots ⇒ collision handling picks the
    larger name, not the later failover. Model both modes.
S3. **No voted_time rule.** A voter can vote for replica A of primary P in epoch e and for replica B
    of P in epoch e+1 immediately. Both can be promoted; B wins by configEpoch, A's writes are lost.
    Check: "at most one primary per shard accepts writes at a time" will fail; "slots converge to the
    highest configEpoch" should hold.
S4. **ACK epoch check uses header currentEpoch** (L4908), not the epoch the vote was granted for.
    Safety depends on the header snapshot rule (§1.3): the voter grants with
    `lastVoteEpoch = currentEpoch = e` and builds the ACK header immediately, so the ACK carries `e`
    and is rejected by a candidate now running `e' > e`. Model check: "no ACK granted in epoch e is
    counted in an election for epoch e' ≠ e". `clusterProcessFailoverAuthAck` also ignores ACKs
    when no request is outstanding (L6146).
S5. **Election state survives precondition failure.** If the primary's FAIL is cleared mid-election
    (non-voting primary, or 2·NT undo), the function returns at L6496 without clearing
    `failover_auth_sent/count`. If the primary fails again within `auth_timeout` of
    `failover_auth_time`, the old election resumes with old ACKs.
S6. **Size used for quorum is local and changes.** `cluster.size` is recomputed in
    `clusterUpdateState`; during the 2 s writable delay on a restarted primary it is not recomputed
    (L7531-7536). Quorum for FAIL (L2881) and election win (L6688) uses whatever value is current.
    Partitions where nodes disagree on the set of voting primaries (e.g. after FORGET or after a
    slot owner change not yet seen) can produce different quorums.
S7. **FAIL message trusted from any known node** (L4883-4895), not only voting primaries, and FAIL can
    be set via PONG id mismatch (L4577-4580) without quorum.
S8. **Stale-message return skips gossip** (L4651-4662): `return 1` drops the rest of the packet,
    including gossip and extensions.
S9. **Handshake PONG not processed**: after the rename (L4547) `sender` stays NULL so the PONG's
    epochs, role, slots and gossip are ignored; learned only from the next packet.
S10. **Failover in shard lowers configEpoch** (L4672): `P.configEpoch := m.configEpoch` without
    comparing with the current `P.configEpoch`.
S11. **Header snapshot vs send time**: headers are built when queued (L1925-1936). A queued PING
    carries the configEpoch/slots/role at queue time; after a role change older messages may arrive
    later on the same link. The stale-message check (L4651) exists for exactly this case.
S12. **MFSTART accepted by a node that is not a primary** if its view says `sender.replicaof = myself`
    (L4936); it then pauses writes.
S13. **Manual failover offset equality**: the replica compares `mf_primary_offset` (from a header
    with PAUSED) with its own offset (L6904). If the primary's offset advances after the header was
    built (e.g. replication stream items not covered by the pause), the replica waits until MF timeout.
    PAUSED is set only on headers built while `mf_end ≠ 0` (L5446), so a header queued before
    MFSTART was processed cannot carry it.
S14. **TAKEOVER and BUMPEPOCH** create configEpochs without consensus; a concurrent normal election
    can produce the same epoch (comment L2702-2715). Collision resolution then picks by node name,
    which may revert the latest failover.
S15. **RESET HARD** zeroes `lastVoteEpoch` and `currentEpoch`; the node id changes so it is a new
    voter. RESET SOFT keeps them. Check that a soft-reset node rejoining cannot vote twice.
S16. **Forget/blacklist races**: blacklist is in memory only; a restart forgets it, and gossip from a
    node that did not receive FORGET re-adds the node. FORGOTTEN_NODE naming the sender itself is
    rejected (L3895), but it can delete a primary that has known replicas: their `replicaof` becomes
    NULL (L2459) and they stop being failover candidates in our view.
S17. **clearNodeFailureIfNeeded only on outbound PONG**: a node reachable only via its inbound link
    stays FAIL/PFAIL.
S18. **Gossip-created node with FAIL flag** has `fail_time = 0` (L2226), so `now − fail_time` is huge:
    FailedPrimaryRank ignores it when validity_factor ≠ 0, and clearNodeFailureIfNeeded's 2·NT test
    passes immediately.
S19. **Interactions with other areas**:
    - Failover during atomic slot migration: `clusterSlotFailoverGranted` lets a target take a slot
      regardless of epoch (L3402); importing-finalize calls BumpEpochWithoutConsensus (L3556).
    - Failover during legacy SETSLOT migration: migrating/importing pointers are re-targeted inside the
      same shard (L3448-3480, L3497-3516, L7445-7480).
    - Replica migration racing with failover: comment L6773-6777 admits multiple replicas may migrate.
    - Restart mid-election or mid-MF: all election/MF state is lost; the primary's pause is lost
      (process restart), the replica's mf_end is lost.
S20. **Shutdown auto-failover** (L1749-1806) sends `CLUSTER FAILOVER FORCE REPLICAID` through the
    replication stream; the replica runs a FORCE manual failover (votes with FORCEACK) while the old
    primary is shutting down.

---------------------------------------------------------------------------------------------------

## 6. Key log lines (exact format strings)

Discovery / links:
- `"Cluster meet %s:%lld (user request from '%s')."` (L8925)
- `"Clusterbus handshake timeout %s:%d"` (L6947)
- `"Sending MEET packet to node %.40s (%s) because there is no inbound link for it"` (L6961)
- `"Freeing outbound link to node %.40s (%s) after receiving a MEET packet from this known node"` (L4484)
- `"Successfully completed handshake with %.40s (%s)"` (L4513)
- `"Handshake: we already know node %.40s (%s), updating the address if needed."` (VERBOSE, L4522)
- `"Handshake with node %.40s (%s) completed."` (DEBUG, L4548)
- `"PONG contains mismatching sender ID. About node %.40s (%s) in shard %.40s added %d ms ago, having flags %d"` (L4559)
- `"Address updated for node %.40s (%s), now %s:%d"` (L3176, L3283)
- `"IP address for this node updated to %s"` (L4420)
- `"No cluster configuration found, I'm %.40s"` (L1666), `"Node configuration loaded, I'm %.40s"` (L1103)

Failure detection:
- `"NODE %.40s (%s) possibly failing."` (L7203)
- `"Node %.40s (%s) reported node %.40s (%s) as not reachable."` (VERBOSE, L3128)
- `"Node %.40s (%s) reported node %.40s (%s) is back online."` (VERBOSE, L3134)
- `"Marking node %.40s (%s) as failing (quorum reached)."` (L2891)
- `"FAIL message received from %.40s (%s) about %.40s (%s)"` (L4889)
- `"Ignoring FAIL message from unknown node %.40s about %.40s"` (L4893)
- `"Clear FAIL state for node %.40s (%s): %s is reachable again."` (L2922)
- `"Clear FAIL state for node %.40s (%s): is reachable again and nobody is serving its slots after some time."` (L2938)
- `"Cluster state changed: %s"` (L7612); `"Cluster is currently down: %s"` (L7505)

Epochs:
- `"New configEpoch set to %llu"` (L2690)
- `"configEpoch collision with node %.40s (%s). configEpoch set to %llu"` (L2753)
- `"configEpoch set to %llu via CLUSTER SET-CONFIG-EPOCH"` (L9244)
- `"configEpoch set to 0 via CLUSTER RESET HARD"` (L1885)
- `"Failover election in progress for epoch %llu, but received a claim from node %.40s (%s) with an equal or higher epoch %llu. Resetting the election since we cannot win an election in the past."` (L4376)

Election (replica side):
- `"Start of election delayed for %lld milliseconds (rank #%d, primary rank #%d, offset %lld, replica priority %u)."` (L6596)
- `"This is the best ranked replica and can initiate the election immediately."`
- `"Replica rank updated to #%d, added %lld milliseconds of delay."`
- `"Failed primary rank updated to #%d, added %lld milliseconds of delay."`
- `"Myself become the best ranked replica, initiate the election immediately."`
- `"Starting a failover election for epoch %llu, node config epoch is %llu"` (L6678)
- `"Failover auth ACK from %.40s (%s) for epoch %llu (ACKs %d, quorum %d)"` (L6154)
- `"Failover auth NACK [%s] from %.40s (%s) for epoch %llu"` (L6198)
- `"Ignoring failover auth NACK [%s] from %.40s (%s) for epoch %llu: a new election would draw the same answer."` (L6190)
- `"Failover election for epoch %llu cannot reach quorum %d (ACKs %d, NACKs %d, dead voters %d). Resetting the election since we cannot win an election without quorum."` (L6219)
- `"Currently unable to failover: %s"` (L6396) and `"Needed quorum: %d. Number of votes received so far: %d"` (L6402)
- `"Failover election won: I'm the new primary."` (L6691)
- `"configEpoch set to %llu after successful failover"` (L6697)
- `"Setting myself to primary in shard %.40s after failover; my old primary is %.40s (%s)"` (L6417)

Voting (primary side):
- `"Failover auth granted to %.40s (%s) for epoch %llu"` (L6121)
- `"Failover auth denied to %.40s (%s): it is not safe to vote in this moment)"` (L6030)
- `"Failover auth denied to %.40s (%s): reqEpoch (%llu) < curEpoch(%llu)"` (L6041)
- `"Failover auth denied to %.40s (%s): already voted for epoch %llu"` (L6050)
- `"Failover auth denied to %.40s (%s) for epoch %llu: it is a primary node"`
- `"Failover auth denied to %.40s (%s) for epoch %llu: I don't know its primary"`
- `"Failover auth denied to %.40s (%s) for epoch %llu: its primary is up"`
- `"Failover auth denied to %.40s (%s): slot %d epoch (%llu) > reqConfigEpoch (%llu)"`

Manual failover:
- `"Manual failover user request accepted (user request from '%s')."` (L9218)
- `"Forced failover user request accepted (user request from '%s')."` / `"Forced failover primary request accepted (primary request from '%s')."` (L9209-9211)
- `"Taking over the primary (user request from '%s')."` (L9201)
- `"Manual failover requested by replica %.40s (%s)."` (L4948)
- `"Ignoring MFSTART message from unknown node %.40s."`, `"Ignoring MFSTART message from node %.40s (%s) that is not my replica."`
- `"Received replication offset for paused primary manual failover: %lld"` (L4396)
- `"All primary replication stream processed, manual failover can start."` (L6908)
- `"Failover election in progress for epoch %llu, but received a new manual failover. Resetting the election."` (L6859)
- `"Manual failover timed out."` (L6887)
- `"Perform auto failover to replica %s on shutdown."` (L1804)

Roles / slots:
- `"Reconfiguring node %.40s (%s) as primary for shard %.40s"` (L3299)
- `"Node %.40s (%s) had no role and now announces as a primary in shard %.40s"` (L4636)
- `"Node %.40s (%s) had no role and now announces as a replica in shard %.40s"` (L4719)
- `"Ignore stale message from %.40s (%s) in shard %.40s; gossip config epoch: %llu, current config epoch: %llu"` (L4654)
- `"A failover occurred in shard %.40s; node %.40s (%s) lost %d slot(s) and failed over to node %.40s (%s) with a config epoch of %llu"` (L4675)
- `"Node %.40s (%s) is no longer primary of shard %.40s; removed all %d slot(s) it used to own"` (L4701)
- `"Node %.40s (%s) is now a replica of node %.40s (%s) in shard %.40s"` (L4753)
- `"Ignoring claim of node %.40s (%s) that it replicates node %.40s (%s): in our view the claimed primary replicates it, directly or through a chain, so adopting the claim would close a replicaof cycle"` (L4748)
- `"I'm a sub-replica! Reconfiguring myself as a replica of %.40s from %.40s"` (L4784)
- `"Mismatch in topology information for sender node %.40s (%s) in shard %.40s"` (L4817)
- `"Node %.40s (%s) has old slots configuration, sending an UPDATE message about %.40s (%s)"` (VERBOSE)
- `"Processing UPDATE message received from %.40s (%s) in shard %.40s about node %.40s (%s) in shard %.40s. old configEpoch %llu, new configEpoch %llu"` (L4965)
- `"Configuration change detected. Reconfiguring myself as a replica of node %.40s (%s) in shard %.40s"` (L3610)
- `"My last slot was migrated to node %.40s (%s) in shard %.40s. I am now an empty primary."` (L3626)
- `"Migrating to orphaned primary %.40s (%s) in shard %.40s"` (L6808)
- `"Stop replication and turning myself into empty primary (request from '%s')."` (L9079)
- `"Moving myself to a new shard %.40s."`

Forget / reset / config:
- `"Cluster forget %s (user request from '%s')."` (L9060)
- `"Received invalid FORGOTTEN_NODE extension from node %.40s naming itself; closing link"` (L3897)
- `"Cluster reset (user request from '%s')."`, `"Node hard reset, now I'm %.40s"`
- `"Saving the cluster configuration file before exiting."` (L1813)
- `"Fatal: can't update cluster config file."` (L1283)
- `"Failed to save the cluster config file in background. ..."` (bio.c:334)

Note: DEBUG-level lines (role announcements L4630/L4644, handshake completion) need `loglevel debug`;
VERBOSE lines need `loglevel verbose`. Line numbers for log calls without an `L` reference can be
found with `grep -n` on the format string.
