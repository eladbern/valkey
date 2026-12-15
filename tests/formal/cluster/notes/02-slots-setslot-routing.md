# 02 - Slot ownership, legacy slot admin, SETSLOT, routing

Source: valkey-io/valkey tag 9.2.2 (`git describe` = `9.2.2`), checkout
`/home/eladbern/workplace/valkey-formal`. All line numbers are at that tag.
Files: `src/cluster_legacy.c` (CL), `src/cluster.c` (C), `src/server.c` (S),
`src/replication.c` (R), `src/blocked.c` (B), `src/networking.c` (N),
`src/cluster_migrateslots.c` (MS, atomic slot migration; only its touch points
are described here).

Scope: how a node learns slot owners from message headers
(`clusterUpdateSlotsConfigWith`), UPDATE messages, the role-switch logic in
`clusterProcessPacket` that moves slots, CLUSTER ADDSLOTS / ADDSLOTSRANGE /
DELSLOTS / DELSLOTSRANGE / FLUSHSLOTS, CLUSTER SETSLOT (all four forms, with
replication to replicas, TIMEOUT, and the epoch bump), legacy MIGRATE, and
client routing (MOVED / ASK / ASKING / TRYAGAIN / CLUSTERDOWN / READONLY).
Epoch elections and failure detection are only referenced where they touch
ownership.

Notation: `n` = local node, `self` = `myself`, `V[n]` = n's local view.
`slots[j]` means `server.cluster->slots[j]` on the node doing the action.
`X'` is the next-state value. Pseudo-code is written as close to the code
order as possible, because the order of updates matters in several places.

---------------------------------------------------------------------------

## 1. State variables

### 1.1 Per node view: `clusterState` (CL .h 530-595)

| Field | Type | Meaning | Persisted (nodes.conf)? |
|---|---|---|---|
| `myself` | `clusterNode*` | this node | yes (line flagged `myself`) |
| `currentEpoch` | `uint64` | highest epoch seen | yes: `vars currentEpoch %U lastVoteEpoch %U` (CL 1122) |
| `lastVoteEpoch` | `uint64` | election vote guard | yes (same line) |
| `slots[16384]` | `clusterNode*` | local belief of slot owner, NULL = unassigned | yes, as the slot list of each node line (derived from `node->slots` bitmap) |
| `owner_not_claiming_slot[16384/8]` | bitmap | slot is still bound to `slots[j]` but the owner's last header did not claim it | NO (memset 0 at init, CL 1654) |
| `migrating_slots_to` | dict slot -> `clusterNode*` | legacy MIGRATING state (`SETSLOT MIGRATING`) | yes, only on the `myself` line as `[slot->-<nodeid>]` (CL 7889-7900) |
| `importing_slots_from` | dict slot -> `clusterNode*` | legacy IMPORTING state | yes, `[slot-<-<nodeid>]` |
| `shards` | dict shard_id -> list | shard membership index | derived from per-node `shard_id` aux |
| `slot_migration_jobs` | list | atomic slot migration jobs (MS) | no (see area for ASM) |
| `state` | `CLUSTER_OK/FAIL` | global health used by routing | no (recomputed) |
| `todo_before_sleep` | bitmask | deferred SAVE_CONFIG / FSYNC / UPDATE_STATE / BROADCAST_ALL | no |

Notes on persistence of open slots:
- In nodes.conf only ONE of the two states is written per slot: the writer
  does `if (mn) ... else if (in) ...` (CL 7891-7900). A slot that is both
  migrating and importing on the same node loses the importing side on
  restart. (Both at once needs operator error; listed in section 5.)
- The open slot states are also shipped to replicas during a FULL SYNC as RDB
  aux field `cluster-slot-states` (registered CL 1692). Encoder
  `clusterEncodeOpenSlotsAuxField` (CL 9417) only emits when
  `rdbflags & RDBFLAGS_REPLICATION`; decoder `clusterDecodeOpenSlotsAuxField`
  (CL 9444) only loads under the same flag, and it does NOT clear existing
  entries first; it only `set*` each listed slot. Format:
  `<slot><'<'|'>'><40-char node id>,` (importing first, then migrating).
  Unknown node ids are created with `createClusterNode(name, 0)` (no flags).

### 1.2 Per known node: `clusterNode` (CL .h ~471-525), fields that matter here

| Field | Type | Meaning | Persisted? |
|---|---|---|---|
| `name[40]` | hex | node id | yes |
| `shard_id[40]` | hex | shard id | yes (aux `shard-id=`) |
| `flags` | int | `PRIMARY`, `REPLICA`, `MYSELF`, `PFAIL`, `FAIL`, `HANDSHAKE`, `NOADDR`, `MIGRATE_TO`, `NOFAILOVER`, `MY_PRIMARY_FAIL`, ... | role/fail flags yes |
| `configEpoch` | `uint64` | last config epoch seen for this node | yes, BUT a replica line loads 0: `n->configEpoch = (nodeIsReplica(n) && n->replicaof) ? 0 : strtoull(argv[6])` (CL 1010) |
| `slots[16384/8]` | bitmap | slots this node owns in local view | yes |
| `numslots` | int | popcount of `slots` | derived |
| `replicaof` | `clusterNode*` | primary, NULL for a primary | yes |
| `replicas`, `num_replicas` | array | inverse of `replicaof` | derived |
| `link` | `clusterLink*` | OUTBOUND link (this node -> that node) | no |

Invariant kept by the helpers (CL 7349-7417):
`slots[j] == x  <=>  bitmapTestBit(x->slots, j)`, and `x->numslots` =
popcount. `clusterAddSlot` fails if `slots[j] != NULL`, so every reassignment
is `clusterDelSlot(j); clusterAddSlot(new, j)`.

### 1.3 Message fields (header built by `clusterBuildMessageHdr`, CL 5390-5440)

```
primary := (nodeIsReplica(self) && self.replicaof) ? self.replicaof : self
hdr.myslots     := V[n].primary.slots          -- replica sends its PRIMARY's bitmap
hdr.replicaof   := self.replicaof ? self.replicaof.name : 0^40
hdr.configEpoch := V[n].primary.configEpoch    -- replica sends its PRIMARY's epoch
hdr.currentEpoch:= currentEpoch
hdr.flags       := self.flags
hdr.offset      := repl offset
```
A receiver treats `hdr.replicaof == 0^40` as "sender claims to be primary"
(`sender_claims_to_be_primary`, CL 4296).

UPDATE body (`clusterSendUpdate`, CL 5746-5764):
```
nodecfg.nodename    := node.name
nodecfg.configEpoch := node.configEpoch
nodecfg.slots       := node.slots AND NOT owner_not_claiming_slot   -- per byte
```

Shard id travels in a PING extension (CLUSTERMSG_EXT_TYPE_SHARDID, written CL
3807), not in the header. It is applied by `clusterProcessPingExtensions`
(CL 3853-3971) at the END of PING/PONG/MEET processing, after the role switch
and after `clusterUpdateSlotsConfigWith` (call order CL 4878-4880).

### 1.4 Client state used by routing (client flags)

| Flag | Set by | Cleared by |
|---|---|---|
| `c->flag.asking` | `ASKING` (C 1631-1638) | after the next command unless in MULTI or the command was ASKING: `if (!c->flag.multi && prevcmd != askingCommand) c->flag.asking = 0;` (N 3858); also N 2345 |
| `c->flag.readonly` | `READONLY` (C 1643) | `READWRITE` (C 1649) |
| `c->slot`, `c->read_flags` | `clusterSlotByCommand` (C 996-1018) | per command |
| `c->flag.replication_done`, `c->flag.pending_command` | SETSLOT wait (CL 8791-8794, R 5889) | reset per command (N 3840) |

---------------------------------------------------------------------------

## 2. Events / actions

### 2.0 Helpers (exact semantics)

```
isSlotUnclaimed(j) == slots[j] == NULL \/ owner_not_claiming_slot[j]      (CL 247-248 macro)
areInSameShard(a,b) == a.shard_id == b.shard_id                          (CL 1558)
nodeEpoch(x) == IF x.replicaof # NULL THEN x.replicaof.configEpoch ELSE x.configEpoch   (CL 1583)

clusterAddSlot(x, j):            (CL 7389)
  IF slots[j] # NULL THEN return ERR
  x.slots[j]' = 1; x.numslots' += 1   (if newly set)
  IF x.numslots == 1 /\ clusterPrimariesHaveReplicas() THEN x.flags |= MIGRATE_TO
  slots[j]' = x; owner_not_claiming[j]' = 0; slotStats[j] reset

clusterDelSlot(j):               (CL 7401)
  IF slots[j] == NULL THEN return ERR
  removeChannelsInSlot(j)        -- shard pubsub unsubscribed
  assert slots[j].slots[j] == 1; clear it; numslots -= 1
  slots[j]' = NULL; owner_not_claiming[j]' = 0

clusterDelNodeSlots(x):          (CL 7419) clusterDelSlot for every bit of x.slots
clusterCloseAllSlots():          (CL 7482) migrating_slots_to' = {}; importing_slots_from' = {}

clusterMoveNodeSlots(from, to):  (CL 7445)  assert areInSameShard(from,to)
  FOR j: IF from.slots[j] THEN DelSlot(j); AddSlot(to,j)
         IF importing[j] == from THEN importing[j]' = to
         IF migrating[j] == from THEN migrating[j]' = to
```
Note: `clusterDelSlot` does not touch `migrating_slots_to` / `importing_slots_from`.

`clusterSetNodeAsPrimary(x)` (CL 3296-3316):
```
IF x is PRIMARY THEN skip
IF x.replicaof # NULL THEN remove x from x.replicaof.replicas; IF x # self THEN x.flags |= MIGRATE_TO
x.flags' = x.flags \ {REPLICA} ∪ {PRIMARY}; x.replicaof' = NULL
IF x == self THEN self.flags \= MY_PRIMARY_FAIL; replicationUnsetPrimary()
todo |= SAVE_CONFIG | UPDATE_STATE
```
It does not change slots or configEpoch.

`clusterSetPrimary(p, closeSlots, full_sync_required)` (CL 7727-7765), "self becomes replica of p":
```
assert p # self; assert self.numslots == 0
IF self is PRIMARY THEN self.flags' = (flags \ {PRIMARY, MIGRATE_TO}) ∪ {REPLICA}
ELSE IF self.replicaof THEN remove self from old primary's replicas
IF closeSlots THEN clusterCloseAllSlots()
self.replicaof' = p
self.flags MY_PRIMARY_FAIL' = nodeFailed(p)
updateShardId(self, p.shard_id)
add self to p.replicas
replicationSetPrimary(p.ip, port, full_sync_required, true)
removeAllNotOwnedShardChannelSubscriptions()
resetManualFailover()
clusterUpdateSlotExportsOnOwnershipChange(); clusterUpdateSlotImportsOnOwnershipChange()   -- ASM
failover_auth_time' = 0
```
No config save flag is set inside; callers add `SAVE_CONFIG|UPDATE_STATE|FSYNC_CONFIG|BROADCAST_ALL`.

`clusterBumpConfigEpochWithoutConsensus()` (CL 2666-2694):
```
maxEpoch := max{ x.configEpoch : x in nodes, x # self }       -- clusterGetMaxEpoch(MYSELF)
IF maxEpoch > currentEpoch THEN currentEpoch' = maxEpoch
IF self.configEpoch == 0 \/ self.configEpoch <= maxEpoch \/ self.configEpoch < currentEpoch'
THEN currentEpoch'' = currentEpoch' + 1
     self.configEpoch' = currentEpoch''
     todo |= SAVE_CONFIG | FSYNC_CONFIG | BROADCAST_ALL
     log "New configEpoch set to %llu"; return OK
ELSE return ERR
```
Note: `clusterGetMaxEpoch` includes replicas' configEpoch entries, which may be
stale (a replica's entry is only updated when it claims to be primary, CL 4364-4366,
and is 0 after reload, CL 1010).

`clusterHandleConfigEpochCollision(sender)` (CL 2743-2755) (epoch area owns it; summary):
```
guard: sender.configEpoch == self.configEpoch /\ both PRIMARY /\ sender.name > self.name (memcmp)
currentEpoch' = currentEpoch + 1; self.configEpoch' = currentEpoch'
todo |= SAVE_CONFIG | FSYNC_CONFIG | BROADCAST_ALL
```
Called from PING/PONG/MEET when `nodeIsPrimary(self) && nodeIsPrimary(sender) &&
sender_claimed_config_epoch == self.configEpoch` (CL 4871-4875).

`updateShardId(x, sid)` (CL 1507-1545):
```
IF sid # NULL /\ x is REPLICA /\ clusterNodeGetPrimary(x).shard_id # sid
THEN log "...diverges from existing primary shard id ..., rejecting!"; return
IF sid # NULL /\ x.shard_id # sid THEN move x to shard sid; todo |= SAVE_CONFIG
IF sid # NULL /\ x # self /\ self.replicaof == x /\ self.shard_id # sid
THEN move self to shard sid; todo |= SAVE_CONFIG | FSYNC_CONFIG
```

### 2.1 Receive PING / PONG / MEET: header processing that affects ownership

`clusterProcessPacket(link)` (CL 4258-4980). `sender` = node named in
`hdr.sender` if known, `NULL` otherwise (`getNodeFromLinkAndMsg`, CL 3973).
Captured at entry (CL 4296-4298):
```
claimsPrimary        := hdr.replicaof == 0^40
wasReplica           := sender # NULL /\ sender is REPLICA   (local view BEFORE this packet)
wasPrimary           := sender # NULL /\ sender is PRIMARY
```

Step A, epochs (CL 4357-4390), for ANY message type with a known, non-handshake sender:
```
IF sender # NULL /\ ~HANDSHAKE(sender) THEN
  ce := hdr.currentEpoch; cfe := hdr.configEpoch
  IF ce > currentEpoch THEN currentEpoch' = ce
  IF claimsPrimary /\ cfe > sender.configEpoch THEN
     sender.configEpoch' = cfe; todo |= SAVE_CONFIG | FSYNC_CONFIG
     (election reset if our own election epoch <= cfe; election area)
  sender.repl_offset' = hdr.offset
```
`sender.configEpoch` only grows here. It is assigned by the
`clusterMoveNodeSlots` caller (CL 4672) and the UPDATE handler if larger, and
by nodes.conf reload (0 for replicas).

Step B, role switch (only for PING/PONG/MEET, CL 4625-4800). Runs before the
slot update ("this MUST happen after we update the primary/replica state",
CL 4802-4805).

```
RoleSwitch(n, sender, hdr):
  IF sender = NULL THEN skip
  IF claimsPrimary THEN
     IF wasReplica  THEN log DEBUG "announces that it is a primary"; clusterSetNodeAsPrimary(sender)
     ELIF ~wasPrimary THEN log "had no role and now announces as a primary"; clusterSetNodeAsPrimary(sender)
  ELSE  -- sender claims replica of P := lookup(hdr.replicaof)  (P may be NULL)
     IF wasPrimary THEN
        IF P # NULL /\ areInSameShard(P, sender) THEN
           IF nodeEpoch(sender) > cfe \/ nodeEpoch(P) > cfe THEN
               log "Ignore stale message ..."; RETURN (drop rest of packet, incl. gossip)
           ELIF P is REPLICA (in our view) THEN       -- failover inside shard
               clusterMoveNodeSlots(sender, P)        -- slots + importing/migrating pointers
               clusterSetNodeAsPrimary(P)
               P.configEpoch' = cfe                   -- plain assignment; the guard above ensures nodeEpoch(P) <= cfe
               logs "A failover occurred in shard ..." (if slots>0), importing/migrating variants
               assert sender.numslots == 0
           -- ELSE (P already PRIMARY in our view): nothing here; sender keeps its slots in our view
           --       until a header/UPDATE from P takes them (see 5.x)
        ELSE                                          -- moved to another shard
           k := clusterDelNodeSlots(sender)           -- slots become UNASSIGNED locally
           log "Node %.40s (%s) is no longer primary of shard %.40s; removed all %d slot(s) it used to own"
           IF P # NULL THEN log "Node ... is now part of shard %.40s"
           assert sender.numslots == 0
        sender.flags' = flags \ {PRIMARY, MIGRATE_TO} ∪ {REPLICA}
        todo |= SAVE_CONFIG | UPDATE_STATE | FSYNC_CONFIG
     ELIF ~wasReplica THEN  -- no role yet
        log "had no role and now announces as a replica"
        k := clusterDelNodeSlots(sender); IF k THEN log "... became a replica in shard ..., removed %d slot(s)"
        sender.flags' = REPLICA ...; todo |= SAVE_CONFIG | UPDATE_STATE
     -- primary pointer change
     changed := P # NULL /\ sender.replicaof # P
     IF changed /\ clusterReplicaChainReaches(P, sender) THEN log "Ignoring claim ... would close a replicaof cycle"
     ELIF changed THEN
        move sender from old primary's replica list to P's; sender.replicaof' = P
        log "Node %.40s (%s) is now a replica of node %.40s (%s) in shard %.40s"
        IF self.replicaof # NULL /\ self.replicaof.replicaof # NULL /\ self.replicaof.replicaof # self THEN
            log "I'm a sub-replica! Reconfiguring myself as a replica of %.40s from %.40s"
            clusterSetPrimary(self.replicaof.replicaof, closeSlots=1,
                              full_sync = ~areInSameShard(self.replicaof.replicaof, self))
            todo |= SAVE_CONFIG|UPDATE_STATE|FSYNC_CONFIG|BROADCAST_ALL
        updateShardId(sender, P.shard_id)
        todo |= SAVE_CONFIG
```
Important: in the "moved to another shard" branch the sender's slots become
NULL (unassigned) locally, not reassigned. Clients get `CLUSTERDOWN Hash slot
not served` for them until the new owner's header arrives. The "same shard,
P already primary" sub-case leaves the sender's slots on the sender (now a
replica in our view) until P's own header arrives; meanwhile
`clusterNodeGetPrimary` / routing sends MOVED to a replica (see 5.6).

Step C, slot table update (CL 4812-4867):
```
SlotsFromHeader(n, sender, hdr):
  IF sender # NULL /\ claimsPrimary /\ (wasReplica \/ sender.slots # hdr.myslots) THEN
     assert sender is PRIMARY
     log "Mismatch in topology information for sender node %.40s (%s) in shard %.40s"
     clusterUpdateSlotsConfigWith(sender, cfe, hdr.myslots)          -- 2.2
     -- reverse check: tell a stale sender
     FOR each slot j set in hdr.myslots, ascending, STOP at first hit:
        o := slots[j]
        IF o == sender \/ isSlotUnclaimed(j) THEN continue
        IF o.configEpoch > cfe THEN
           log VERBOSE "Node %.40s (%s) has old slots configuration, sending an UPDATE message about %.40s (%s)"
           clusterSendUpdate(sender.link, o)            -- one UPDATE per received packet
           break
```
Note `wasReplica` (not the current flag) forces the full scan after a
replica->primary transition even if bitmaps match.
Note `sender.link` is the OUTBOUND link to the sender; if it is NULL,
`clusterSendUpdate` returns silently (CL 5747).
Note `o.configEpoch > cfe` is strict. Equal epochs never trigger an UPDATE.

Step D, collision (CL 4871-4875) then Step E gossip and ping extensions
(CL 4878-4880). Shard id from the extension is applied in step E, i.e.
AFTER steps B and C used the old shard ids.

### 2.2 `clusterUpdateSlotsConfigWith(sender, senderConfigEpoch, slots)` (CL 3341-3667)

Called from: header path (CL 4823), UPDATE handler (CL 4976). Full logic:

```
UpdateSlotsConfigWith(n, s, e, S):     -- s = sender (may be "about" node for UPDATE), e = epoch, S = bitmap
  cur_primary := IF self is PRIMARY THEN self ELSE self.replicaof      -- may be NULL
  IF s == self THEN log "Discarding UPDATE message about myself."; RETURN
  same := areInSameShard(s, self)            -- evaluated once, with shard ids BEFORE this call
  new_primary := NULL; sender_slots := 0; migrated_our_slots := 0
  dirty := <<>>; exporting := 0; importing := 0

  FOR j IN 0..16383 (ascending):
    IF S[j] THEN
      sender_slots += 1
      IF slots[j] == s THEN owner_not_claiming[j]' = 0; CONTINUE
      IF isSlotUnclaimed(j) \/ slots[j].configEpoch < e \/ clusterSlotFailoverGranted(j, s) THEN
         (range logging of cross-shard moves, see 6)
         IF slots[j] == self /\ countKeysInSlot(j) > 0 /\ s # self THEN dirty' = Append(dirty, j)
         IF clusterIsSlotExporting(j) THEN exporting += 1        -- ASM job
         IF clusterIsSlotImporting(j) THEN importing += 1        -- ASM job
         IF slots[j] == cur_primary THEN new_primary := s; migrated_our_slots += 1
                 -- NB: cur_primary = NULL matches an unassigned slot
         mn := migrating[j]
         IF mn # NULL /\ ~same THEN log "Slot %d is no longer being migrated to node ..."; migrating[j]' = NULL
         in := importing[j]
         IF in # NULL /\ in # s THEN
            IF areInSameShard(s, in) THEN log VERBOSE "Failover occurred in migration source..."; importing[j]' = s
            ELSE log "Slot %d is no longer being imported from node ..."; importing[j]' = NULL
                 IF ~same THEN hotkeysPurgeSlot(j)
         prev := slots[j]
         clusterDelSlot(j); clusterAddSlot(s, j)                  -- slots[j]' = s
         hotkeys bookkeeping
         owner_not_claiming[j]' = 0
         todo |= SAVE_CONFIG | UPDATE_STATE | FSYNC_CONFIG
      -- ELSE: slot held by a node with epoch >= e: ignore silently
    ELSE  -- s does not claim j
      IF slots[j] == s THEN owner_not_claiming[j]' = 1          -- do NOT unbind
      mn := migrating[j]
      IF mn # NULL /\ mn # s /\ (mn.configEpoch < e \/ mn is REPLICA) /\ areInSameShard(mn, s) THEN
         log VERBOSE "Failover occurred in migration target. Slot %d is now being migrated to node ..."
         migrating[j]' = s; todo |= SAVE_CONFIG|UPDATE_STATE|FSYNC_CONFIG
      IF self is PRIMARY /\ importing[j] == s THEN
         log "Slot %d is no longer being imported from node ...; Clear my importing source for the slot."
         importing[j]' = NULL
         IF slots[j] # self THEN
            clusterDelSlot(j); clusterAddSlot(self, j)            -- self takes the slot
            clusterBumpConfigEpochWithoutConsensus()
            todo |= SAVE_CONFIG|UPDATE_STATE|FSYNC_CONFIG

  IF a range is open THEN log range (6)
  IF module NO_REDIRECTION flag THEN RETURN                       -- skips demotion and dirty-slot deletion

  -- special case: two empty primaries/replicas of the same shard
  IF new_primary == NULL /\ self.replicaof # s /\ sender_slots == 0 /\ self.numslots == 0
     /\ nodeEpoch(self) < e /\ same
  THEN new_primary := s

  delete_dirty := FALSE
  IF new_primary # NULL /\ (cur_primary == NULL \/ cur_primary.numslots == 0) THEN
     IF allow_replica_migration \/ same THEN
        log "Configuration change detected. Reconfiguring myself as a replica of node %.40s (%s) in shard %.40s"
        clusterSetPrimary(s, closeSlots = ~same, full_sync = ~same)
        todo |= SAVE_CONFIG|UPDATE_STATE|FSYNC_CONFIG|BROADCAST_ALL
        -- dirty slots NOT deleted here: the full sync / psync rebuilds the keyspace
     ELIF self is PRIMARY /\ sender_slots >= migrated_our_slots /\ ~same THEN
        log "My last slot was migrated to node %.40s (%s) in shard %.40s. I am now an empty primary."
        delete_dirty := TRUE
     -- ELSE (replica, migration disallowed, other shard): nothing, replica stays on an empty primary
  ELIF Len(dirty) > 0 THEN delete_dirty := TRUE

  IF exporting > 0 THEN clusterUpdateSlotExportsOnOwnershipChange()    -- MS 2046
  IF importing > 0 THEN clusterUpdateSlotImportsOnOwnershipChange()    -- MS 1088
  IF delete_dirty THEN FOR j IN dirty:
       log "Deleting keys in dirty slot %d on node %.40s (%s) in shard %.40s"
       delKeysInSlot(j, lazyfree_lazy_server_del, propagate_del=TRUE, send_del_event=FALSE)
```

Facts about this function that a model must keep:
1. Acceptance rule is per slot and uses the CURRENT owner's epoch in the
   local view: accept iff unassigned, or owner stopped claiming
   (`owner_not_claiming_slot`), or `owner.configEpoch < e` (strict), or an
   ASM failover grant to `s` (MS 1314-1327: an EXPORT job in progress,
   containing `j`, in state `SLOT_EXPORT_FAILOVER_GRANTED`, target name ==
   `s.name`).
2. A sender never REMOVES a slot from itself in other nodes' views by not
   claiming it. It only sets `owner_not_claiming_slot`. The slot stays bound
   to the old owner until someone else claims it, and any claimer wins
   regardless of epoch while the bit is set.
3. "Dirty" is tracked only on the node that owned `j` itself (`slots[j] ==
   self`), so only on primaries. Replicas get DELs through replication
   (`propagate_del=TRUE` in `delKeysInSlot`, CL 8376-8400).
4. Demotion happens only when this node's shard has ZERO slots after the loop
   (`cur_primary.numslots == 0`). Partial loss keeps the role and deletes keys.
5. A replica follows the sender (`clusterSetPrimary(s, ...)`) when its
   primary lost all slots and (`allow_replica_migration` or same shard).
6. `clusterSetPrimary` asserts `self.numslots == 0` (CL 7729). For a replica
   that always holds. For a primary it holds because `cur_primary == self`
   and the guard checked `numslots == 0`.
7. The epoch bump inside the loop ("importing source stopped claiming") can
   fire once per slot in one call; each call to Bump is a no-op after the
   first if `self.configEpoch` is already top (returns ERR).

### 2.3 UPDATE message

Send rule: only in step C of 2.1 (CL 4843-4866). Preconditions: received a
PING/PONG/MEET from a primary `s` that claims slot `j`, local owner `o =
slots[j]`, `o # s`, `~isSlotUnclaimed(j)`, `o.configEpoch > hdr.configEpoch`.
Effect: enqueue UPDATE(o.name, o.configEpoch, o.slots \ owner_not_claiming)
on `s.link` (outbound). At most one UPDATE per received packet, about the
owner of the lowest such slot (TODO comment CL 4861).

Receive (CL 4954-4977):
```
RecvUpdate(n, sender, m):
  IF sender == NULL THEN drop
  x := lookup(m.nodename); IF x == NULL THEN drop
  IF x.configEpoch >= m.configEpoch THEN drop                    -- "Nothing new."
  log "Processing UPDATE message received from %.40s (%s) in shard %.40s about node %.40s (%s) in shard %.40s. old configEpoch %llu, new configEpoch %llu"
  IF x is REPLICA THEN clusterSetNodeAsPrimary(x)
  x.configEpoch' = m.configEpoch
  todo |= SAVE_CONFIG | FSYNC_CONFIG
  clusterUpdateSlotsConfigWith(x, m.configEpoch, m.slots)
```
Note the ordering: `x.configEpoch` is raised BEFORE the slot loop, so slots
already on `x` are skipped (`slots[j] == x`), and the comparison is against
other owners. The `s == self` guard ("Discarding UPDATE message about myself")
fires after `x.configEpoch` and role were already changed (if `x == self`).

### 2.4 Light messages, FAIL, gossip sections

Light headers (PUBLISH/MODULE light, CL 4275-4290) carry no slots and do not
touch ownership. Gossip sections carry no slot bitmaps. FAIL marks a node; it
does not move slots (failover area). So slot ownership is learned ONLY from
(a) PING/PONG/MEET headers of primaries, (b) UPDATE, (c) local admin
commands, (d) local failover (`clusterFailoverReplaceYourPrimary`, CL
6412-6455, takes all of `old_primary`'s slots and then calls
`verifyClusterConfigWithData`), (e) nodes.conf load and
`verifyClusterConfigWithData`, (f) node deletion (`clusterDelNode` unassigns
its slots and drops importing/migrating entries pointing to it, CL 2511-2516),
(g) CLUSTER RESET (CL 1843-1880: close all slots, unassign every slot).

### 2.5 `verifyClusterConfigWithData()` (CL 7649-7708)

Called at startup, after a replica becomes primary (CL 6449, 9395
`clusterPromoteSelfToPrimary`), and on `CLUSTER REPLICATE NO ONE` (CL 9083).
```
IF NO_REDIRECTION module flag \/ self is REPLICA THEN RETURN
clusterCleanSlotImportsAfterLoad()          -- ASM
FOR j with keys:
  IF slots[j] == self \/ importing[j] # NULL THEN continue
  IF slots[j] == NULL THEN log "I have keys for unassigned slot %d. Taking responsibility for it."
                           clusterAddSlot(self, j)            -- NO epoch bump
  ELSE log "I have keys for slot %d, but the slot is assigned to another node. Deleting keys in the slot."
       delKeysInSlot(j, lazy, TRUE, FALSE)
IF changed THEN save config (fsync) or die
```
(The branch logging "I am importing keys from node ... but the slot is now
owned by ..." is unreachable: `in` is always NULL there because of the
`continue` above. Harmless dead code.)

### 2.6 CLUSTER ADDSLOTS / DELSLOTS / ADDSLOTSRANGE / DELSLOTSRANGE (CL 8947-9020, 8087-8118)

```
AddDelSlots(n, del, list):
  guard: self is PRIMARY   (else "Please use ADDSLOTS/DELSLOTS only with primaries." /
                            "Please use ADDSLOTSRANGE/DELSLOTSRANGE only with primaries.")
  guard: every slot parses to 0..16383
  guard (checkSlotAssignmentsOrReply, per slot in order):
     del  /\ slots[j] == NULL  -> "Slot %d is already unassigned"
     ~del /\ slots[j] # NULL   -> "Slot %d is already busy"
     duplicate                -> "Slot %d specified multiple times"
     RANGE form: start > end  -> "start slot number %d is greater than end slot number %d"; odd argc -> arity
  -- all-or-nothing: validation completes before any mutation
  FOR j in set (ascending):
     IF importing[j] # NULL THEN importing[j]' = NULL
     IF del THEN clusterDelSlot(j); hotkeysPurgeSlot(j) ELSE clusterAddSlot(self, j)
  todo |= UPDATE_STATE | SAVE_CONFIG          -- no FSYNC, no BROADCAST, no epoch change
  reply +OK
```
- DELSLOTS removes ANY owner's slot in the local view, not only self's.
- ADDSLOTS does not bump the epoch. The new claim wins on other nodes only
  where the slot is unassigned/unclaimed or the previous owner's epoch is
  lower. Equal epochs leave both claims; the collision handler then bumps the
  lower node id, which then wins the slot (5.3).
- DELSLOTS of own slot does not propagate as "unassigned": other nodes only
  set `owner_not_claiming_slot` (2.2 fact 2).
- Keys in deleted slots are kept (no key check, no delete).
- `migrating_slots_to` is not cleared by ADD/DEL.

### 2.7 CLUSTER FLUSHSLOTS (CL 8930-8946)

```
guard: self is PRIMARY ("Please use FLUSHSLOTS only with primaries.")
guard: all DBs empty ("DB must be empty to perform CLUSTER FLUSHSLOTS.")
clusterDelNodeSlots(self); hotkeysPurgeAll()
todo |= UPDATE_STATE | SAVE_CONFIG
```
Importing/migrating state untouched. (`CLUSTER FLUSHSLOT <slot>`, C 1675-1691,
is different: it deletes keys of one slot locally, `propagate_del=false`, and
does not touch ownership.)

### 2.8 CLUSTER SETSLOT

Entry: `clusterCommandSpecial` "setslot" with argc >= 4 (CL 9021-9026) ->
`clusterCommandSetSlot` (CL 8713-8890). Command flags:
`NO_ASYNC_LOADING, ADMIN, STALE, MAY_REPLICATE` (commands/cluster-setslot.json).

#### 2.8.1 Parse / guards: `clusterParseSetSlotCommand` (CL 8599-8711)

Evaluated on EVERY execution, including the re-execution after the replica
wait and the execution on replicas.
```
timeout := commandTimeSnapshot() + CLUSTER_OPERATION_TIMEOUT (2000 ms)
G0: ~(c is not primary-client /\ self is REPLICA)        else "Please use SETSLOT only with masters."
G1: ~clusterIsAnySlotImporting()                         else "Slot import in progress."   (ASM)
G2: ~clusterIsAnySlotExporting()                         else "Slot export in progress."   (ASM)
assert ~(self is REPLICA) \/ c == server.primary
slot := parse argv[2]                                    else "Invalid or out of range slot"
CASE argv[3] of
 MIGRATING <id> (argc>=5):
   IF self is PRIMARY /\ slots[slot] # self              -> "I'm not the owner of hash slot %u"
   t := lookup(id); t == NULL                           -> "I don't know about node %s"
   t == self                                            -> "Target node is myself"
   t is REPLICA                                         -> "Target node is not a master"
 IMPORTING <id> (argc>=5):
   slots[slot] == self                                  -> "I'm already the owner of hash slot %u"
   t := lookup(id); NULL / self / REPLICA errors as above
 STABLE (argc>=4): no extra guard
 NODE <id> (argc>=5):
   t := lookup(id); NULL                                -> "Unknown node %s"
   t is REPLICA                                         -> "Target node is not a master"
   slots[slot] == self /\ t # self /\ countKeysInSlot(slot) # 0
        -> "Can't assign hashslot %d to a different node while I still hold keys for this hash slot."
 else -> "Invalid CLUSTER SETSLOT action or number of arguments. Try CLUSTER HELP"
optional "TIMEOUT <ms>" after the fixed args: timeout := absolute deadline (0 = no timeout,
   via getTimeoutFromObjectOrReply UNIT_MILLISECONDS); missing value -> "Missing timeout value"
```
On a replica (`self` REPLICA): MIGRATING owner check is skipped (guarded by
`nodeIsPrimary(self)`), the NODE key check never applies (`slots[slot] ==
self` is false). Lookup errors and the ASM guards still apply. A replica's
error reply to the primary client is discarded, so a replica that fails a
guard silently diverges (5.8).

#### 2.8.2 Replicate-before-apply (CL 8750-8798), Valkey 8.0+

```
SetSlotPrimaryPhase1(n, c):
  IF self is PRIMARY /\ self.num_replicas # 0 /\ ~c.replication_done THEN
     k := |{ r in server.replicas : r.repl_state == ONLINE /\ r.replica_version > 0x702ff }|
     IF k # 0 /\ c.deny_blocking THEN               -- MULTI / script / cannot block
        forceCommandPropagation(c, PROPAGATE_REPL)  -- apply now, replicate after
        (fall through to apply)
     ELIF k # 0 THEN
        forceCommandPropagation(c, PROPAGATE_REPL)
        blockClientForReplicaAck(c, timeout, primary_repl_offset + 1, k, 0)
        c.pending_command' = 1
        replicationRequestAckFromReplicas()
        RETURN                                       -- NOT applied on primary yet
  apply (2.8.3)
```
How the wait completes (R 5850-5893, B 300-315):
- `call()` propagates the command when it returns even though the client is
  blocked: `force_repl` set -> `alsoPropagate(..., PROPAGATE_REPL)` (S
  4380-4404). AOF is NOT written (only `PROPAGATE_REPL`). So the command is
  in the replication stream to ALL replicas (not only the `k` counted ones)
  before the primary applies it.
- `processClientsWaitingReplicas`: when `replicationCountAcksByOffset(off) >=
  k`, sets `c.replication_done = 1` (because `pending_command`) and unblocks.
  The command is re-executed from the top (parse guards again), skips the
  wait (`replication_done`), is not propagated again (`force_repl` not set,
  `dirty` 0), and applies.
- On timeout: `replyToBlockedClientTimedOut` replies `-NOREPLICAS Not enough
  good replicas to write.` (B 306-312, shared string S 2295). The command is
  NOT applied on the primary, but it was already propagated, so any replica
  that processes the stream applies it.
- `TIMEOUT 0` means wait forever.
- If `k == 0` (no replicas, all offline, or all pre-7.2.255), the command is
  applied immediately. Since `dirty` is not incremented and `force_repl` is
  not set in this path, it is NOT replicated at all.

#### 2.8.3 Apply (CL 8800-8889)

```
SetSlotApply(n, slot, sub, t):
 CASE sub of
 MIGRATING: log "Migrating slot %d to node %.40s (%s)"; migrating[slot]' = t
 IMPORTING: log "Importing slot %d from node %.40s (%s)"; importing[slot]' = t
 STABLE:    log "Marking slot %d stable"; importing[slot]' = NULL; migrating[slot]' = NULL
 NODE:
   log "Assigning slot %d to node %.40s (%s) in shard %.40s"
   IF countKeysInSlot(slot) == 0 /\ migrating[slot] # NULL THEN migrating[slot]' = NULL
   my_primary := clusterNodeGetPrimary(self)
   prev := slots[slot]; was_mine := prev == my_primary
   clusterDelSlot(slot); clusterAddSlot(t, slot)                 -- slots[slot]' = t  (local view only)
   empty := my_primary.numslots == 0
   IF allow_replica_migration /\ was_mine /\ empty THEN
      assert t # my_primary
      log "Lost my last slot during slot migration. Reconfiguring myself as a replica of %.40s (%s) in shard %.40s"
      protect c if self is REPLICA
      clusterSetPrimary(t, closeSlots=1, full_sync=1)
      todo |= SAVE_CONFIG|UPDATE_STATE|FSYNC_CONFIG|BROADCAST_ALL
   IF ~allow_replica_migration /\ self is PRIMARY /\ was_mine /\ empty THEN
      log "My last slot was migrated to node %.40s (%s) in shard %.40s. I am now an empty primary."
   IF (t == self \/ t == self.replicaof) /\ importing[slot] # NULL THEN
      importing[slot]' = NULL
      IF t == self THEN
         IF clusterBumpConfigEpochWithoutConsensus() == OK THEN log "ConfigEpoch updated after importing slot %d"
         todo |= BROADCAST_ALL
 todo |= SAVE_CONFIG | UPDATE_STATE
 reply +OK
```
Facts:
- SETSLOT NODE changes only the local view. Other nodes learn it only via
  headers/UPDATE, under the epoch rule of 2.2.
- The epoch bump happens ONLY on the node that is the new owner AND had an
  importing entry for the slot. `SETSLOT NODE self` without a prior
  `IMPORTING` does not bump. A replica (t == self.replicaof) clears its
  importing entry but never bumps.
- MIGRATING on a slot with keys is kept after NODE (`countKeysInSlot` check);
  the source then keeps `migrating[slot] = t` while not owning the slot. In
  routing this is inert (migrating only matters when `n == my primary`).
- STABLE / MIGRATING / IMPORTING set `SAVE_CONFIG` but not FSYNC.
- The save happens in `clusterBeforeSleep` before client replies are written
  (S beforeSleep: `clusterBeforeSleep` at offset 54, `handleClientsWithPendingWrites`
  at offset 138), so in SYNC save mode the +OK is sent after the write.

#### 2.8.4 Replica execution

The replica runs the same function from the replication stream
(`c == server.primary`, `c.flag.primary`). It skips 2.8.2 (`self` not
PRIMARY). It applies 2.8.3 with its own local view. In particular, on the
source shard's replicas `my_primary` = their primary A, so `SETSLOT s NODE B`
can make the shard empty in their view and trigger `clusterSetPrimary(B, 1, 1)`
on the replica (if `allow_replica_migration`), before A itself applies it.

### 2.9 CLUSTER BUMPEPOCH, REPLICATE (ownership-relevant)

- `CLUSTER BUMPEPOCH` (CL 9027-9032): `clusterBumpConfigEpochWithoutConsensus()`,
  reply `+BUMPED <epoch>` or `+STILL <epoch>`.
- `CLUSTER REPLICATE <id>` (CL 9105-9137): guards `t` known, `t # self`, `t`
  PRIMARY, and if self is PRIMARY then `self.numslots == 0 /\ no keys` ("To
  set a master the node must be empty and without assigned slots."). If
  already `self.replicaof == t` -> OK. Else `clusterSetPrimary(t, 1, 1)`.
- `CLUSTER REPLICATE NO ONE` (CL 9066-9093): replica -> empty primary: 
  `clusterSetNodeAsPrimary(self)`, flush all data, `verifyClusterConfigWithData`,
  close all slots, reset MF, new random shard_id, `todo |= UPDATE_STATE|SAVE_CONFIG|BROADCAST_ALL`.
  configEpoch is not changed.

### 2.10 Legacy MIGRATE (C 435-778)

```
Migrate(c, host, port, key|"" , db, timeout, [COPY] [REPLACE] [AUTH..] [KEYS k...]):
  timeout := IF timeout <= 0 THEN 1000 ELSE timeout          (ms)
  K := keys that exist locally (lookupKeyRead); IF K = {} THEN reply +NOKEY
  try_again:
    cs := cached socket to host:port (C 345; TTL 10 s, max 64 sockets, C 325-326)
    send (AUTH)? (SELECT db if cs.last_dbid # db)? then for each non-expired k:
         "RESTORE-ASKING k ttl payload [REPLACE]"   (cluster mode; "RESTORE" otherwise)
    -- synchronous writes/reads with `timeout`, blocking the main thread
    read AUTH reply, SELECT reply, then one reply per key:
       on '+' for key k and ~COPY: dbDelete(k) locally, server.dirty++, add k to DEL argv
       on '-' : first error -> reply "Target instance replied with error: %s"; last_dbid := -1
    IF socket error on the FIRST key reply /\ may_retry /\ errno # ETIMEDOUT THEN retry once (goto socket_err -> try_again)
    rewrite command as "DEL k1..km" (only acked keys) for replication/AOF
    IF socket error (not retried) THEN reply "-IOERR error or timeout reading to target instance"
    ELSE IF no target error THEN cs.last_dbid := db; reply +OK
```
`RESTORE-ASKING` has the `ASKING` command flag (commands/restore-asking.json),
so on the importing node `getNodeByQuery` accepts it without a client ASKING.
MIGRATE itself is routed locally when the slot is open (C 1295-1297). The
target's RESTORE fails with BUSYKEY if the key exists and REPLACE is absent.

### 2.11 Client routing: `getNodeByQuery` (C 1066-1338) and redirection

Called from `processCommand` when `cluster_enabled /\ ~obey_client /\
~is_keyless` (S 4797-4813). `obey_client` covers the primary link and AOF, so
replicated commands are never redirected. If the result is not self, the
transaction is flagged/discarded and `clusterRedirectClient` replies.

```
Route(n, c):
  IF NO_REDIRECTION module flag THEN serve
  -- slot
  IF c.cmd == EXEC THEN
     IF ~c.multi \/ c.dirty_exec THEN serve
     IF CROSSSLOT THEN -CROSSSLOT
     slot := common slot of queued commands (else -CROSSSLOT); c.slot := slot
  ELIF CROSSSLOT THEN -CROSSSLOT
  IF c.slot == -1 THEN serve                         -- no keys
  o := slots[c.slot]
  IF o == NULL THEN -CLUSTERDOWN Hash slot not served          (DOWN_UNBOUND, checked BEFORE health)
  mig := FALSE; imp := FALSE
  IF self is PRIMARY \/ c.readonly THEN
     IF o == clusterNodeGetPrimary(self) /\ migrating[c.slot] # NULL THEN mig := TRUE
     ELIF importing[c.slot] # NULL THEN imp := TRUE
  IF mig \/ imp THEN
     FOR every key of every (queued) command:
        track first key; multiple := imp /\ some key differs from the first
        IF cmd == MOVE THEN -TRYAGAIN                           (UNSTABLE)
        IF cmd == COPY with DB # current db THEN -TRYAGAIN
        IF ~shard-pubsub /\ (~c.multi \/ cmd is EXEC) THEN
           IF key exists in (current) db THEN existing++ ELSE missing++
  IF state # OK THEN
     IF shard-pubsub THEN IF ~allow_pubsubshard_when_down THEN -CLUSTERDOWN The cluster is down
     ELIF ~allow_reads_when_down THEN -CLUSTERDOWN The cluster is down
     ELIF cmd is WRITE THEN -CLUSTERDOWN The cluster is down and only accepts read commands
  IF (mig \/ imp) /\ cmd == MIGRATE /\ self is PRIMARY THEN serve
  IF mig /\ missing > 0 THEN
     IF existing > 0 THEN -TRYAGAIN Multiple keys request during rehashing of slot
     ELSE -ASK <slot> <migrating[slot] endpoint>
  IF imp /\ (c.asking \/ cmd has ASKING flag) THEN
     IF multiple /\ missing > 0 THEN -TRYAGAIN ELSE serve
  IF (c.readonly \/ shard-pubsub) /\ ~write /\ self is REPLICA /\ clusterNodeGetPrimary(self) == o THEN serve
  IF o # self THEN -MOVED <slot> <o endpoint> ELSE serve
```
Reply formats (`clusterRedirectClient`, C 1348-1373):
`-CROSSSLOT Keys in request don't hash to the same slot`,
`-TRYAGAIN Multiple keys request during rehashing of slot`,
`-CLUSTERDOWN The cluster is down`,
`-CLUSTERDOWN The cluster is down and only accepts read commands`,
`-CLUSTERDOWN Hash slot not served`,
`-ASK <slot> <endpoint>:<port>` / `-MOVED <slot> <endpoint>:<port>`.

Points for the model:
- Routing reads only the local `slots[]`, `migrating_slots_to`,
  `importing_slots_from`, `state`, key existence, and client flags. No epoch.
- "ASK target" is `migrating[slot]`, which can be stale or a node that is no
  longer primary (it is repointed only by 2.2 / 2.1 B).
- On the importing node, a request WITHOUT ASKING falls to the base case and
  gets MOVED to `o` (the source), even if the key already exists locally.
- A replica considers migrating/importing only for READONLY clients. A
  READONLY write on an importing replica with ASKING returns "serve" here; the
  write is then rejected later in `processCommand` by the replica's
  read-only check (outside this function).
- Keyless commands with `CLIENT_CAPA_REDIRECT` on a replica without READONLY
  get `-REDIRECT <primary endpoint>:<port>` (S 4818-4840).
- Health is checked after the unbound-slot check, so an unbound slot always
  reports "Hash slot not served".

Blocked clients (`clusterRedirectBlockedClientIfNeeded`, C 1384-1440), run
from `clientsCron`/timeout handling (timeout.c 70) and blocked.c 371:
```
FOR client blocked on LIST/ZSET/STREAM/MODULE-on-keys:
  IF state # OK THEN -CLUSTERDOWN The cluster is down; unblock
  o := slots[slot of first key]; IF readonly /\ ~write /\ self REPLICA /\ primary(self) == o THEN o := self
  IF o # self /\ importing[slot] == NULL THEN
     IF o == NULL THEN -CLUSTERDOWN Hash slot not served ELSE -MOVED slot o; unblock
```

### 2.12 Deferred work: `clusterBeforeSleep` (CL 7245-7293)

Order inside one event-loop iteration:
1. `UPDATE_STATE` -> `clusterUpdateState()` (health; CL 7516).
2. failover handling flags (failover area).
3. `HANDLE_SLOT_MIGRATION` -> ASM cron.
4. `SAVE_CONFIG` -> save nodes.conf. SYNC mode: drain BIO and
   `clusterSaveConfigOrDie(fsync)`. BEST_EFFORT mode: background save via BIO
   thread; failure is logged and retried on the next change.
5. `BROADCAST_ALL` -> `clusterBroadcastPong(ALL)`.
Client replies are written after `clusterBeforeSleep` returns (beforeSleep order).

### 2.13 Health used by routing: `clusterUpdateState` (CL 7516-7629)

```
IF self is PRIMARY /\ state == FAIL /\ now - first_call_time < 2000 THEN RETURN (stay FAIL)
new := OK
IF require_full_coverage /\ EXISTS j: slots[j] == NULL \/ slots[j] has FAIL THEN new := FAIL (NOT_FULL_COVERAGE)
size := #{x : x PRIMARY /\ x.numslots > 0}
IF #{such x without FAIL/PFAIL} < size/2 + 1 THEN new := FAIL (MINORITY_PARTITION); among_minority_time := now
IF new # state THEN
   IF new == OK /\ self is PRIMARY /\ now - among_minority_time < clamp(node_timeout, 500, 5000) THEN RETURN
   log "Cluster state changed: %s"; state := new
```
`owner_not_claiming_slot` keeps a slot bound, so a cross-node move does not
create a NOT_FULL_COVERAGE window on observers (intended, CL 3490-3497).
A cross-shard role change (2.1 B "moved to another shard") does unassign.

---------------------------------------------------------------------------

## 3. Constants and timing

| Constant | Value | Where | Use |
|---|---|---|---|
| `CLUSTER_SLOTS` | 16384 | cluster.h 10 | slot space |
| `CLUSTER_OPERATION_TIMEOUT` | 2000 ms | cluster.h 32 | default SETSLOT replica-ack wait |
| SETSLOT `TIMEOUT 0` | infinite | CL 8698-8704 | wait forever for acks |
| `CLUSTER_WRITABLE_DELAY` | 2000 ms | CL 7514 | a primary stays FAIL for 2 s after first `clusterUpdateState` call |
| `CLUSTER_MIN/MAX_REJOIN_DELAY` | 500 / 5000 ms | CL 7512-7513 | primary leaving minority waits `clamp(node_timeout)` before OK |
| MIGRATE default timeout | 1000 ms if <= 0 | C 513 | sync I/O timeout per op |
| `MIGRATE_SOCKET_CACHE_TTL` | 10 s | C 326 | cached socket idle close |
| `MIGRATE_SOCKET_CACHE_ITEMS` | 64 | C 325 | cache size |
| replica version gate | `> 0x702ff` | CL 8772 | replicas >= 7.2.256 counted for SETSLOT ack |

How time is used here:
- No timer drives ownership. Ownership converges only when headers arrive.
  PING cadence (clusterCron, other area) decides how fast an observer learns.
  `BROADCAST_ALL` after a bump or a demotion speeds this up.
- SETSLOT uses absolute deadlines (`commandTimeSnapshot() + timeout`).
- Correctness depending on timing:
  1. SETSLOT replica wait: if replicas do not ack within the timeout, primary
     and replicas diverge (5.1).
  2. The order "finalize target first, then source" is a convention
     (comment CL 8720-8747); nothing enforces it (5.4).
  3. The writable delay / rejoin delay hide a restarted or healed stale
     primary from clients until headers can correct it. Ownership itself is
     corrected only by UPDATE/headers, not by the delay.
  4. MIGRATE blocks the event loop for up to `timeout` per sync I/O step.

---------------------------------------------------------------------------

## 4. Intended invariants

From comments and asserts:

I1 (bitmap consistency) `slots[j] == x <=> x.slots[j]`, `numslots == popcount`
   (`serverAssert(clusterNodeClearSlotBit(n, slot) == 1)`, CL 7409).
I2 (replicas own nothing) after any role change to replica, `numslots == 0`:
   `serverAssert(sender->numslots == 0)` (CL 4695, 4708, 4730);
   `serverAssert(myself->numslots == 0)` in `clusterSetPrimary` (CL 7729).
I3 (UPDATE reflects claims) UPDATE never advertises a slot whose owner
   stopped claiming it (CL 5757-5760, comment CL 587-591).
I4 (keys follow slots) a primary holds keys only for slots it owns or
   imports: dirty-slot deletion (CL 3346-3353, 3655-3661),
   `verifyClusterConfigWithData` (CL 7630-7647), SETSLOT NODE key guard
   (CL 8680-8688), FLUSHSLOTS empty-DB guard.
I5 (one owner per slot, eventually) different primaries end with different
   configEpochs (collision handler comment CL 2697-2741); the slot goes to
   the strictly larger configEpoch. Safety property for the model:
   `[]<>` (after quiescence) all nodes agree on `slots[]`, and no two
   primaries both believe they own `j` and both accept writes for it.
I6 (SETSLOT durability) "after a command is successfully executed, the new
   state won't be lost due to a primary node failure" (CL 8720-8724). Holds
   only for the +OK path with all `k` counted replicas acked.
I7 (no replicaof cycle) `debugServerAssert(primary->replicaof == NULL)` in
   `clusterNodeGetPrimary` (CL 8558); claims that would close a cycle are
   ignored (CL 4744-4751); nodes.conf with a cycle refuses to load (CL 1093).
I8 (shard id) a replica's shard id equals its primary's (updateShardId
   comment CL 1508-1520).
I9 (routing) a key is served by exactly one primary at a time: either the
   owner (not migrating), or for a migrating slot the source while the key
   exists there and the target for ASKING requests when it does not
   (cluster spec semantics encoded in C 1300-1323).
I10 (migration state cleanup) a cross-shard ownership change clears the
   local migrating/importing state for that slot; a same-shard change
   (failover) repoints it (CL 3437-3476, 7456-7472).

---------------------------------------------------------------------------

## 5. Suspicious spots (model-checker targets)

5.1 SETSLOT timeout leaves replicas ahead of the primary.
   The command is propagated before the primary applies it (2.8.2). On
   timeout the client gets `-NOREPLICAS` and the primary did NOT apply it,
   while every replica that reads the stream did. Example: `SETSLOT s NODE B`
   on target B times out: B' has `slots[s]=B`, importing cleared; B still
   has `importing[s]=A` and did not bump. If B fails now, B' is primary and
   claims `s` only after it is promoted, with whatever epoch it wins; the
   operator was told the command failed. The valkey-cli tests explicitly
   ignore NOREPLICAS on the last SETSLOT
   (`tests/unit/cluster/replica-migration.tcl` "valkey-cli make source node
   ignores NOREPLICAS error when doing the last CLUSTER SETSLOT").

5.2 SETSLOT re-execution re-runs guards with a changed state.
   Between propagation and re-execution (up to the timeout), gossip can
   change `slots[s]`, the role of self, or delete keys. Re-execution may now
   fail a guard (e.g. "Please use SETSLOT only with masters." if self was
   demoted, or "I'm not the owner of hash slot" for MIGRATING) while replicas
   already applied it. Also `k == 0` path does not replicate at all, so a
   replica that comes back later never sees it except via full sync RDB aux.

5.3 ADDSLOTS / equal epochs.
   `slots[j].configEpoch < e` is strict. Two primaries with the same
   configEpoch claiming the same slot both keep it in their own view and
   neither sends UPDATE (strict `>` at CL 4853). The collision handler
   bumps the lower node id, which then takes the slot from the other on all
   observers. Who wins is decided by node id order, not by the operator's
   last action. Model: two ADDSLOTS of the same slot on two nodes before
   they gossip.

5.4 Finalization order is not enforced.
   If `SETSLOT s NODE B` runs on source A first (A: `slots[s]=B`, stops
   claiming s), and B has not bumped: observers set `owner_not_claiming[s]`
   for A. Any primary claiming `s` now wins on observers regardless of epoch
   (`isSlotUnclaimed`). A stale primary C claiming `s` (e.g. a partitioned
   old owner) could grab it. Also A's replicas (which applied the replicated
   SETSLOT) get A's next header still claiming `s` if A applied after them,
   and may hand `s` back to A if `B.configEpoch < A.configEpoch`.

5.5 `owner_not_claiming_slot` lets any claimer win.
   Combined with 5.4: while set, the epoch check is bypassed. The bit is not
   persisted; after restart it is 0, and the old (non-claiming) owner is again
   protected by its epoch. Model the bit as volatile.

5.6 Same-shard demotion where P is already primary in our view.
   Role switch branch (CL 4650-4699) only moves slots when the claimed
   primary P is still a REPLICA locally. If P is already PRIMARY (we saw P's
   header first, but P's header did not yet carry the sender's slots, or
   carried them with epoch not greater), the sender is marked REPLICA but
   KEEPS its slots in our view. Routing then sends MOVED to a replica, and
   `clusterNodeIsVotingPrimary` excludes it from quorum size while slots stay
   bound. Check whether I2 ("replicas own nothing") can be violated for
   non-self nodes in this order.

5.7 "Ignore stale message" returns early.
   CL 4651-4661 returns before gossip and ping extensions are processed. A
   node whose epoch view is wrong (e.g. after a nodes.conf reload set a
   replica's configEpoch to 0, or after `clusterBumpConfigEpochWithoutConsensus`
   raised `currentEpoch` from a stale entry) may drop all packets from a
   former primary until epochs line up.

5.8 Replica-side SETSLOT guard failures diverge silently.
   A replica rejects a replicated SETSLOT if it does not know the node id yet
   ("I don't know about node", "Unknown node"), if it sees the target as a
   replica, or if an ASM import/export is running locally. The error goes to
   the primary link and is dropped. The primary's ack count still counts that
   replica (offset advanced), so the +OK is returned. New nodes learned by
   the primary through MEET but not yet gossiped to the replica trigger this.

5.9 Shard id is applied after slot processing in the same packet.
   `areInSameShard` in 2.1 B/C and 2.2 uses shard ids from before the
   packet's SHARDID extension. After `CLUSTER REPLICATE NO ONE` (new random
   shard id) or a replica move, the first packet is judged with the old
   shard id. This decides: keep vs clear migrating/importing, follow-as-replica
   with psync vs full sync (`clusterSetPrimary(s, !same, !same)`), and
   "moved to another shard" vs "failover in shard". A wrong "same shard"
   allows PSYNC across different histories (the code comment at CL 4759-4771
   names this data-loss risk).

5.10 Taking a slot back when the import source stops claiming.
   CL 3534-3560: a primary importing `j` from `s` that sees `s` not claiming
   `j` takes `j` itself and bumps its epoch without consensus. The comment
   admits that if `s` actually gave `j` to a third shard, the bump can revert
   that assignment. Model: A migrating j to B, operator finalizes j to C;
   B (with stale importing[j]=A) sees A's header without j.

5.11 Epoch bump without consensus can collide with a failover.
   SETSLOT NODE (importing) and the import-takeover above both call Bump. If
   a replica elsewhere wins an election with the same epoch at the same
   time, the collision handler resolves by node id, which can let the
   non-consensus side win ("may violate the last failover wins rule", CL
   2659-2664). Also `clusterGetMaxEpoch` counts stale replica entries.

5.12 Persist-before-send is not guaranteed in BEST_EFFORT save mode.
   Bump's comment says "Persist the configuration on disk before sending
   packets with the new configuration" (CL 2638-2639). In
   `CLUSTER_CONFIGFILE_SAVE_BEHAVIOR_BEST_EFFORT` the save is async on a BIO
   thread while `BROADCAST_ALL` sends pongs in the same `clusterBeforeSleep`
   pass (CL 7277-7292). A crash can then restart the node with an older
   configEpoch/slot set than the cluster already saw. Model restart as
   "reload last durable nodes.conf" with a flag for this mode.

5.13 Restart with open slots.
   nodes.conf keeps `[slot->-id]` XOR `[slot-<-id]` per slot (migrating
   wins). Replicas get open states only from FULL SYNC aux, which does not
   clear entries that the replica already had (no reset before decode); a
   psync gets nothing (they rely on replicated SETSLOT). `owner_not_claiming`
   is lost. Replica configEpoch entries reload as 0.

5.14 UPDATE is best-effort and one at a time.
   Sent only on `sender.link` (outbound link) if it exists, one per received
   header, about the lowest stale slot's owner (TODO CL 4861). A stale
   primary that owns slots of several new owners needs several round trips.
   UPDATE requires `o.configEpoch > cfe` strictly. A stale primary with an
   EQUAL epoch is never told; only the collision path changes things.

5.15 Dirty-slot deletion and the demotion branch.
   When the node is demoted to replica (follow sender), dirty slots are NOT
   deleted; keys go away only through the following sync. When the node is
   demoted but neither `allow_replica_migration` nor same shard applies and
   self is a replica, nothing happens: the replica stays attached to an
   empty primary. When self is primary and `sender_slots < migrated_our_slots`
   (impossible since each migrated slot was counted in sender_slots), the
   dirty keys would be kept; the condition is effectively always true.

5.16 `NO_REDIRECTION` module flag returns before demotion and before dirty
   deletion (CL 3572): slots move in the table but keys and roles do not.

5.17 DELSLOTS/FLUSHSLOTS do not unassign cluster-wide.
   Other nodes keep the old owner bound (with `owner_not_claiming`). Only a
   new claimer or `CLUSTER FORGET`/delete changes that. The old owner now has
   `slots[j] == NULL` and answers `CLUSTERDOWN Hash slot not served`, while
   other nodes answer MOVED to the old owner. Model this as unavailability of
   the slot, not as a split brain.

5.18 Routing with stale migrating pointer.
   ASK goes to `migrating[slot]`. After the target shard fails over, the
   pointer moves only when the new target's header shows up (2.2 else branch,
   or 2.1 B `clusterMoveNodeSlots`). Until then ASK points at the failed node.
   On the importing side, `importing[slot]` is repointed on a source failover
   by the same mechanisms.

5.19 SETSLOT NODE on a replica can turn it into a replica of another shard
   (2.8.4) before its own primary applied the command, and with
   `closeSlots=1, full_sync=1`. Its primary may still be serving that slot
   (it applies after the ack). Check that the replica's ack is still counted
   (the replica switched primary and its offset relationship changed).

5.20 MIGRATE partial success.
   Keys acked by the target are deleted locally and replicated as DEL; keys
   that failed stay. With a socket error after some acks, the reply is
   `-IOERR` but some keys moved. The single retry after a first-reply socket
   error re-sends the whole batch; without REPLACE the target answers BUSYKEY
   for keys it already restored.

Interactions with other areas:
- Failover during legacy migration: handled by repointing (I10). The SETSLOT
  replication (8.0+) is what keeps `migrating/importing` on the new primary.
- ASM (atomic slot migration) and legacy SETSLOT exclude each other:
  `CLUSTER MIGRATESLOTS` refuses if any manual importing/migrating state
  exists (MS 657-678), SETSLOT refuses while an ASM job imports/exports
  (CL 8611-8618). `clusterSlotFailoverGranted` lets ASM bypass the epoch rule.
- Epoch collisions: see 5.3, 5.11.

---------------------------------------------------------------------------

## 6. Log lines (exact format strings)

Header path / role switch (`clusterProcessPacket`):
- CL 4630 DEBUG `"Node %.40s (%s) announces that it is a primary in shard %.40s"`
- CL 4636 NOTICE `"Node %.40s (%s) had no role and now announces as a primary in shard %.40s"`
- CL 4645 DEBUG `"Node %.40s (%s) announces that it is a replica in shard %.40s"`
- CL 4654 NOTICE `"Ignore stale message from %.40s (%s) in shard %.40s; gossip config epoch: %llu, current config epoch: %llu"`
- CL 4675 NOTICE `"A failover occurred in shard %.40s; node %.40s (%s) lost %d slot(s) and failed over to node %.40s (%s) with a config epoch of %llu"`
- CL 4683 NOTICE `"A failover occurred in migration source. Update importing source of %d slot(s) to node %.40s (%s) in shard %.40s."`
- CL 4690 NOTICE `"A failover occurred in migration target. Update migrating target of %d slot(s) to node %.40s (%s) in shard %.40s."`
- CL 4701 NOTICE `"Node %.40s (%s) is no longer primary of shard %.40s; removed all %d slot(s) it used to own"`
- CL 4705 NOTICE `"Node %.40s (%s) is now part of shard %.40s"`
- CL 4719 NOTICE `"Node %.40s (%s) had no role and now announces as a replica in shard %.40s"`
- CL 4727 NOTICE `"Node %.40s (%s) became a replica in shard %.40s, removed %d slot(s) it owned"`
- CL 4747 NOTICE `"Ignoring claim of node %.40s (%s) that it replicates node %.40s (%s): in our view the claimed primary replicates it, directly or through a chain, so adopting the claim would close a replicaof cycle"`
- CL 4753 NOTICE `"Node %.40s (%s) is now a replica of node %.40s (%s) in shard %.40s"`
- CL 4784 NOTICE `"I'm a sub-replica! Reconfiguring myself as a replica of %.40s from %.40s"`
- CL 4817 NOTICE `"Mismatch in topology information for sender node %.40s (%s) in shard %.40s"`
- CL 4855 VERBOSE `"Node %.40s (%s) has old slots configuration, sending an UPDATE message about %.40s (%s)"`
- CL 4965 NOTICE `"Processing UPDATE message received from %.40s (%s) in shard %.40s about node %.40s (%s) in shard %.40s. old configEpoch %llu, new configEpoch %llu"`

`clusterSetNodeAsPrimary`:
- CL 3299 NOTICE `"Reconfiguring node %.40s (%s) as primary for shard %.40s"`

`clusterUpdateSlotsConfigWith`:
- CL 3371 NOTICE `"Discarding UPDATE message about myself."`
- CL 3323 NOTICE (range, via `clusterLogSlotRangeMigration`) `"Slot range [%d, %d] is migrated from node %.40s (%s) in shard %.40s to node %.40s (%s) in shard %.40s."` (only for moves between different shards; contiguous runs from the same source are merged)
- CL 3449 NOTICE `"Slot %d is no longer being migrated to node %.40s (%s) in shard %.40s."`
- CL 3463 VERBOSE `"Failover occurred in migration source. Update importing source for slot %d to node %.40s (%s) in shard %.40s."`
- CL 3471 NOTICE `"Slot %d is no longer being imported from node %.40s (%s) in shard %.40s."`
- CL 3511 VERBOSE `"Failover occurred in migration target. Slot %d is now being migrated to node %.40s (%s) in shard %.40s."`
- CL 3537 NOTICE `"Slot %d is no longer being imported from node %.40s (%s) in shard %.40s; Clear my importing source for the slot."`
- CL 3610 NOTICE `"Configuration change detected. Reconfiguring myself as a replica of node %.40s (%s) in shard %.40s"`
- CL 3626 NOTICE `"My last slot was migrated to node %.40s (%s) in shard %.40s. I am now an empty primary."`
- CL 3657 NOTICE `"Deleting keys in dirty slot %d on node %.40s (%s) in shard %.40s"`

`clusterMoveNodeSlots` (VERBOSE): same two "Failover occurred in migration source/target" strings as above (CL 7458, 7467).

Epochs:
- CL 2690 NOTICE `"New configEpoch set to %llu"`
- CL 2753 NOTICE `"configEpoch collision with node %.40s (%s). configEpoch set to %llu"`

SETSLOT (`clusterCommandSetSlot`):
- CL 8802 NOTICE `"Migrating slot %d to node %.40s (%s)"`
- CL 8805 NOTICE `"Importing slot %d from node %.40s (%s)"`
- CL 8809 NOTICE `"Marking slot %d stable"`
- CL 8814 NOTICE `"Assigning slot %d to node %.40s (%s) in shard %.40s"`
- CL 8838 NOTICE `"Lost my last slot during slot migration. Reconfiguring myself as a replica of %.40s (%s) in shard %.40s"`
- CL 8858 NOTICE `"My last slot was migrated to node %.40s (%s) in shard %.40s. I am now an empty primary."`
- CL 8879 NOTICE `"ConfigEpoch updated after importing slot %d"` (preceded by "New configEpoch set to %llu")
- These are logged on replicas too when they apply the replicated command.
  The primary logs them only on apply (after the ack wait), not when it blocks.

Data / config check (`verifyClusterConfigWithData`):
- CL 7683 NOTICE `"I have keys for unassigned slot %d. Taking responsibility for it."`
- CL 7690 NOTICE `"I have keys for slot %d, but the slot is assigned to another node. Deleting keys in the slot."`

Shard id:
- CL 1524 NOTICE `"Shard id %.40s update request for node id %.40s diverges from existing primary shard id %.40s, rejecting!"`
- CL 9091 NOTICE `"Moving myself to a new shard %.40s."` (REPLICATE NO ONE; preceded by CL 9079 `"Stop replication and turning myself into empty primary (request from '%s')."`)

Failover takeover of slots (failover area, listed because it moves slots):
- CL 6417 NOTICE `"Setting myself to primary in shard %.40s after failover; my old primary is %.40s (%s)"`

Health:
- CL 7612 NOTICE/WARNING `"Cluster state changed: %s"` ("ok" / "fail")

No log is emitted for: ADDSLOTS/DELSLOTS/ADDSLOTSRANGE/DELSLOTSRANGE/FLUSHSLOTS,
the UPDATE send at NOTICE level (VERBOSE only), owner_not_claiming changes,
MIGRATE, and any routing decision. For trace validation these need new
instrumentation, or must be inferred from `CLUSTER NODES` / `CLUSTER SLOTS`
snapshots. VERBOSE/DEBUG lines need `loglevel verbose|debug`.

Line numbers above are the `serverLog(` call line or the first line of its
format string; they are within +-2 lines at 9.2.2.
