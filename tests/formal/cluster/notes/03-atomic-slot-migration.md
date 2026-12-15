# 03 — Atomic Slot Migration (ASM): CLUSTER MIGRATESLOTS / SYNCSLOTS

Source: valkey tag 9.2.2. All line numbers are at that tag.
Main file: `src/cluster_migrateslots.c` (2914 lines), header `src/cluster_migrateslots.h`.
Design doc: `design-docs/atomic-slot-migration.md`. Tests: `tests/unit/cluster/cluster-migrateslots.tcl`.

Abbreviations: `CMS` = `src/cluster_migrateslots.c`, `CL` = `src/cluster_legacy.c`.
`S` = source primary (exporter), `T` = target primary (importer), `TR` = a replica of T, `SR` = a replica of S.

---

## 0. One-paragraph model

The operator sends `CLUSTER MIGRATESLOTS SLOTSRANGE a b [a b ...] NODE <T>` to S. S creates an
**export job**, opens a plain replication-port TCP connection to T, optionally AUTHs, and sends
`CLUSTER SYNCSLOTS ESTABLISH SOURCE <S> NAME <job> SLOTSRANGE ...`. T creates an **import job**,
turns that connection into a "replicated client" (like a primary link), and replies `+OK`.
From then on the connection is a single FIFO byte stream in each direction:

- S → T: `ACK`, then a forked-child snapshot of the slots in AOF command format ending with
  `SNAPSHOT-EOF`, then the incremental writes for those slots that were buffered during the
  snapshot and after, then `PAUSED`, then `FAILOVER-GRANTED`, plus periodic `ACK`.
- T → S (sent as "push" replies on the import client): periodic `ACK`, `REQUEST-PAUSE`,
  `REQUEST-FAILOVER`.

S pauses **all client writes on the node** (not only the migrating slots) when it gets
`REQUEST-PAUSE` and its output buffer to T is drained, then sends `PAUSED`. T replies
`REQUEST-FAILOVER` after it has applied everything up to `PAUSED`. S re-checks it is still paused,
extends the pause to at least now+2 s, and sends `FAILOVER-GRANTED`. T then bumps its configEpoch
**without consensus**, assigns the slots to itself, and broadcasts PONG. S finishes when it sees,
through gossip, that T owns the slots (it accepts T's claim even with a lower epoch, see
`clusterSlotFailoverGranted`), then unpauses. Everything T applies is proxied verbatim to TR, and
T propagates a final `SYNCSLOTS FINISH` to TR and AOF. Imported keys are hidden from clients on T
and TR until the job finishes. On failure the target primary deletes keys in slots it does not own.

---

## 1. State variables

### 1.1 `slotMigrationJob` (CMS:59-104)

| field | type | meaning | protocol relevance |
|---|---|---|---|
| `type` | `{SLOT_MIGRATION_EXPORT, SLOT_MIGRATION_IMPORT}` (CMS:51-54) | side of the job | immutable |
| `ctime` | `time_t` (s) | creation time (`server.unixtime`) | info only |
| `last_update` | `time_t` | set on every `updateSlotMigrationJobState` (CMS:2525) | info only |
| `last_ack` | `time_t` | set when `SYNCSLOTS ACK` received (CMS:2837); initialised to ctime | **export liveness timeout** (CMS:2780-2785) |
| `target_node_name` | `char[40]` | T's node id | used by `clusterSlotFailoverGranted`, `checkSlotExportOwnership`, connect |
| `source_node_name` | `char[40]` | S's node id; empty for tracking-only imports | used by `clusterUpdateSlotImportsOnOwnershipChange` (CMS:1121-1123) |
| `name` | `char[40]` | random hex job id generated on S (`getRandomHexChars`, CMS:2120); same name on S, T, TR | key used by FINISH (CMS:941) and RDB/AOF |
| `client` | `client*` | the link to the peer. Export: created after connect+auth (CMS:1626-1633). Import: the inbound client that sent ESTABLISH (CMS:1009) | NULL after close/reset |
| `state` | `slotMigrationJobState` (CMS:20-49) | see 1.2 | main state |
| `status_msg` | `sds` | human message; on target primary it is sent as `MESSAGE` in FINISH (CMS:1173-1177) | |
| `slot_ranges` | `list<slotRange>` | non-overlapping ranges, all owned by one node at creation | immutable |
| `mf_end` | `mstime_t` (ms) | export only: pause deadline; `0` = this job does not hold the pause | pause logic |
| `post_cleanup_state` | state | import only: terminal state to enter after `SLOT_IMPORT_FINISHED_CLEANING_UP` | |
| `stat_cow_bytes` | size_t | info | |
| `is_tracking_only` | bool | import job that only tracks a migration happening elsewhere (replica, RDB load, AOF load, demoted primary) | no client, no timeouts, no ACK |
| `conn` | `connection*` | export only, before the client exists | |
| `response_buf` | sds | export only, ESTABLISH reply accumulation | |
| `auth_user`, `auth_password` | sds | export only, freed right after sending AUTH (CMS:1611) | |

Container: `server.cluster->slot_migration_jobs` — a list of jobs, newest at head
(`slotMigrationJobListAdd(job, true)` CMS:794, CMS:1445; RDB load appends at tail CMS:573).
Finished jobs stay as a log, trimmed to `cluster-slot-migration-log-max-len` (default 1000,
`config.c:3653`) by `clusterCleanupSlotMigrationLog` (CMS:2727-2739), which only deletes
**finished** jobs, scanning from the tail.

Derived index `slot_migration_index` (CMS:139-153): `slot_exporting[16384]`,
`slot_importing[16384]`, counts, list of non-terminal exports. Rebuilt lazily when dirty
(CMS:222-268). Semantically: `slot_exporting[s] ⇔ ∃ job ∈ jobs: job.type=EXPORT ∧ ¬Finished(job) ∧ s ∈ job.ranges`.
Same for importing. Note "not finished" includes `SLOT_IMPORT_FINISHED_CLEANING_UP`, so a slot is
still "importing" (keys hidden) during cleanup.

Predicates (CMS:2643-2655):
```
Finished(j)   == j.state ∈ {SUCCESS, CANCELLED, FAILED}
InProgress(j) == ¬Finished(j) ∧ j.state ≠ SLOT_IMPORT_FINISHED_CLEANING_UP
```

### 1.2 `slotMigrationJobState` (CMS:20-49) and display strings (CMS:2457-2485)

Import: `SLOT_IMPORT_WAIT_ACK` "waiting-for-ack", `SLOT_IMPORT_RECEIVE_SNAPSHOT` "receiving-snapshot",
`SLOT_IMPORT_WAITING_FOR_PAUSED` "waiting-for-paused", `SLOT_IMPORT_FAILOVER_REQUESTED` "failover-requested",
`SLOT_IMPORT_FAILOVER_GRANTED` "failover-granted", `SLOT_IMPORT_FINISHED_CLEANING_UP` "cleaning-up",
`SLOT_IMPORT_OCCURRING_ON_PRIMARY` "occurring-on-primary".

Export: `SLOT_EXPORT_CONNECTING` "connecting", `SLOT_EXPORT_SEND_AUTH` "sending-auth-command",
`SLOT_EXPORT_READ_AUTH_RESPONSE` "reading-auth-response", `SLOT_EXPORT_SEND_ESTABLISH` "sending-establish-command",
`SLOT_EXPORT_READ_ESTABLISH_RESPONSE` "reading-establish-response", `SLOT_EXPORT_WAITING_TO_SNAPSHOT` "waiting-to-snapshot",
`SLOT_EXPORT_SNAPSHOTTING` "snapshotting", `SLOT_EXPORT_STREAMING` "replicating",
`SLOT_EXPORT_WAITING_TO_PAUSE` "waiting-to-pause", `SLOT_EXPORT_FAILOVER_PAUSED` "failover-paused",
`SLOT_EXPORT_FAILOVER_GRANTED` "failover-granted".

Terminal: `SLOT_MIGRATION_JOB_FAILED` "failed", `SLOT_MIGRATION_JOB_CANCELLED` "cancelled", `SLOT_MIGRATION_JOB_SUCCESS` "success".

Note: enum order matters in one place: `clusterFeedSlotExportJobs` uses `job->state < SLOT_EXPORT_SNAPSHOTTING`
(CMS:1988) to skip jobs that are not yet snapshotting. Export states from SNAPSHOTTING onward
(SNAPSHOTTING..FAILOVER_GRANTED) receive incremental writes. Terminal states are numerically larger
but are filtered by `InProgress` first.

### 1.3 Per-node server state used by ASM

| variable | where | meaning |
|---|---|---|
| `server.cluster->slots[s]` | CL | slot owner (persisted in nodes.conf) |
| `myself->configEpoch`, `server.cluster->currentEpoch` | CL | persisted in nodes.conf; bumped by T at takeover |
| `server.client_pause_per_purpose[PAUSE_DURING_SLOT_MIGRATION]` `{end, paused_actions}` | networking.c:7026-7065 | node-wide pause; not persisted |
| `server.paused_actions` | networking.c:6961-6981 | OR of all purposes whose `end > server.mstime` |
| `server.child_type == CHILD_TYPE_SLOT_MIGRATION`, `slot_migration_pipe_read`, `slot_migration_child_exit_pipe`, `slot_migration_pipe_conn` | CMS:1837-1912 | snapshot child; only one child of any type at a time (`hasActiveChildProcess`) |
| kvstore `importing` set per db for `keys`, `expires`, `keys_with_volatile_items` | kvstore.c:76, 945-966 | hides keys (see §2.10) |
| `server.debug_slot_migration_prevent_pause`, `debug_slot_migration_prevent_failover` | debug.c:705-707 | test hooks, model as "never" |
| `server.slot_migration_max_failover_repl_bytes` | config.c:3687, default 0, `-1` disables | pause only when output buffer to T ≤ this |
| `server.cluster_mf_timeout` | config.c:3666, default 5000 ms | pause length factor |
| `server.repl_timeout` | config.c:3613, default 60 s | job liveness timeout |
| `server.server_del_keys_in_slot` | | exemption from the "no propagation while paused" assert |

### 1.4 Persistence and restart survival

| state | persisted? | how |
|---|---|---|
| slot owners, configEpoch, currentEpoch | yes, nodes.conf | `CLUSTER_TODO_SAVE_CONFIG` in beforeSleep (CL:7279-7290). Sync or best-effort async (BIO) depending on `cluster_configfile_save_behavior` |
| export jobs | **no** | never saved; a restarted S has no export job and no pause |
| in-progress import jobs (name + ranges only) | RDB | opcode `RDB_OPCODE_SLOT_IMPORT` written **before** all databases (rdb.c:1596-1598, `clusterRDBSaveSlotImports` CMS:516-543). Requires rdbver ≥ 80 else the save fails. Loaded by `clusterRDBLoadSlotImport` (CMS:546-581) → tracking-only job in `OCCURRING_ON_PRIMARY` |
| importing keys | RDB yes | rdb.c:1540 iterates with `HASHTABLE_ITER_INCLUDE_IMPORTING` |
| import lifecycle | AOF | `ESTABLISH` force-propagated to AOF (CMS:800), all applied import commands go to AOF (server.c:3957-3964), `FINISH` propagated to AOF (CMS:1188) |
| pause | no | |
| job log (finished) | no | |
| import `client`, `source_node_name` | no | RDB/AOF-loaded jobs are tracking-only, `source_node_name` empty |

After any load, a **primary** fails all in-progress imports (`clusterCleanSlotImportsAfterLoad`, CMS:1227-1233,
called from `verifyClusterConfigWithData` CL:7662). A **replica** keeps them so a later PSYNC
can deliver the FINISH.

---

## 2. Events / actions

Conventions: `Upd(j, s)` = `updateSlotMigrationJobState` (CMS:2518-2529): logs the transition,
sets `last_update`, sets `state := s`, dirties the index if Finished-ness changed.
`Finish(j, s, msg)` = `finishSlotMigrationJob` (§2.8). `Send(j, X)` = `sendSyncSlotsMessage(j, "X")`
(CMS:2711-2724): appends `*3 CLUSTER SYNCSLOTS X` to `j.client` output buffer (asserts client ≠ NULL).
On an import client the reply is forced out with `flag.pushing` because the import client has
`reply_off` (CMS:802). `Proceed(j)` = `proceedWithSlotMigration` (CMS:2210-2405), a loop that keeps
running while a case does `continue`.

Entry points that drive `Proceed` for every job: `clusterSlotMigrationCron` (CMS:2761-2813), called from
`clusterCron` (CL:7064, every `CLUSTER_CRON_PERIOD_MS` = 100 ms via server.c:1784) and from
`clusterBeforeSleep` when `CLUSTER_TODO_HANDLE_SLOT_MIGRATION` is set (CL:7274-7276).

### 2.1 Validation shared by MIGRATESLOTS and ESTABLISH

`validateSlotMigrationCanStartOrReply` (CMS:663-681):
```
CanStart(n) ==  modulesAllowASM
             ∧ isPrimary(n)
             ∧ ¬∃ slot with legacy SETSLOT IMPORTING state
             ∧ ¬∃ slot with legacy SETSLOT MIGRATING state
```
Errors: "Slot migration can only be used on primary nodes.", "Slots are being manually imported",
"Slots are being manually migrated". Conversely `CLUSTER SETSLOT` is rejected while any ASM job is
active: "Slot import in progress." / "Slot export in progress." (CL:8611-8618). ASM and legacy
migration are mutually exclusive.

`parseSlotRangesOrReply` (CMS:433-497): every slot in every range must have an owner, all slots must
have the **same** owner (`node_out`), ranges must not overlap each other, start ≤ end, ≥1 range.

### 2.2 `CLUSTER MIGRATESLOTS` on S (CMS:1332-1467)

Syntax: `CLUSTER MIGRATESLOTS (SLOTSRANGE a b [a b..] NODE <id> [AUTH user pass])+` (argc>3, CL:9288).
One command can create several export jobs, one per `SLOTSRANGE ... NODE` group.
```
MigrateSlots(S, groups):
  IF  CanStart(S)
    ∧ ∀ g ∈ groups:
        owner(g.ranges) = S                       \* "Slots are not served by this node."
      ∧ ∀ s ∈ g.ranges: ¬slot_exporting[s]       \* "I am already migrating slot %d."
      ∧ g.ranges ∩ (ranges of earlier groups) = ∅ \* "Slot ranges in migrations overlap"
      ∧ g.node known ∧ g.node ≠ S                 \* "Unknown node name", "Target node can not be this node."
  THEN all-or-nothing: for each group (in reverse parse order, list built with AddNodeHead):
        j := createSlotExportJob(T, ranges, auth)   \* CMS:2106-2127
             j.state = SLOT_EXPORT_CONNECTING, j.name = random 40 hex,
             j.source = myself, j.target = T, last_ack = ctime = now
        jobs' = <<j>> \o jobs
        log "Slot migration initiated through CLUSTER MIGRATESLOTS command: %s (user request from '%s')"
        Proceed(j)          \* starts connecting synchronously
      reply +OK
```
Notes:
- No check that T is a primary, or is reachable, or is in another shard. T itself checks it is a primary (§2.4).
- No check against `slot_importing` on S. S could be importing other slots at the same time.
- Overlap check against existing exports uses the index (non-finished jobs only).

### 2.3 Export state machine on S

```
ExportConnecting(j):   \* Proceed case SLOT_EXPORT_CONNECTING CMS:2249-2277
  IF j.conn = NULL THEN status := connectSlotExportJob(j)        \* CMS:1519-1546, non-blocking connect to T's replication port
  ELSE status := connState(j.conn) ∈ {CONNECTED→done, CONNECTING→wait, else→ERR}
  IF status = ERR THEN Finish(j, FAILED, "Unable to connect to target node: %s")
  ELSE IF connected:
     log "Slot migration %s connection established."
     IF j.auth_password ≠ NULL ∨ server.primary_auth ≠ NULL THEN Upd(j, SEND_AUTH) ELSE Upd(j, SEND_ESTABLISH)
     continue
```
The connect handler `slotExportConnectHandler` (CMS:1512-1515) calls `Proceed(j)`. Cron also polls.

```
ExportSendAuth(j):   \* CMS:1592-1622, synchronous write of AUTH
  err := replicationSendAuth(conn, user or primary_user, pass or primary_auth)
  free credentials
  IF err THEN Finish(j, FAILED, "Failed to send AUTH command to target node: %s")
  ELSE set read handler; Upd(j, READ_AUTH_RESPONSE)

ExportReadAuthResponse(j):   \* read handler CMS:1568-1588, synchronous read
  r := receiveSynchronousResponse(conn)
  IF r = NULL THEN Finish(j, FAILED, "Target node did not respond to AUTH command")
  ELSE IF r starts '-' THEN Finish(j, FAILED, "Failed to AUTH to target node: %s")
  ELSE log "Successfully authenticated slot migration %s"; Upd(j, SEND_ESTABLISH); Proceed(j)

ExportSendEstablish(j):   \* CMS:2284-2291
  j.client := createClient(j.conn); j.conn := NULL; user := NULL (superuser); client.slot_migration_job := j
  append "CLUSTER SYNCSLOTS ESTABLISH SOURCE <S> NAME <name> SLOTSRANGE a b ..." to output buffer   \* CMS:1637-1657
  set read handler slotMigrationJobReadEstablishResponse
  Upd(j, READ_ESTABLISH_RESPONSE)

ExportReadEstablishResponse(j):   \* CMS:2132-2196
  IF client has pending IO ∨ close_asap ∨ ¬InProgress(j) THEN skip
  read into response_buf
  IF conn not CONNECTED THEN freeClientAsync → ClientClose (§2.9)
  ELSE IF buffer does not end in "\r\n":
     IF buffer full THEN Finish(j, FAILED, "Response to establish job is larger than buffer limit")
     ELSE wait
  ELSE IF buf[0] = '-' THEN Finish(j, FAILED, "Received error during handshake to target: %S")
  ELSE  \* "+OK"
     Upd(j, WAITING_TO_SNAPSHOT)
     read handler := readQueryFromClient   \* from now on T's messages are executed as commands
     clusterDoBeforeSleep(HANDLE_SLOT_MIGRATION)
     Send(j, ACK)                          \* moves T out of WAIT_ACK
```
The ACK is written into the output buffer before the snapshot. This is why `WaitToSnapshot`
waits for an empty output buffer.

```
ExportWaitToSnapshot(j):   \* CMS:2295-2334
  IF hasActiveChildProcess() ∨ j.client.pending_write ∨ io_write_state≠IDLE ∨ io_read_state≠IDLE
  THEN wait (log every 5 s "Slot migration %s waiting before snapshotting due to %s.")
  ELSE log "Beginning snapshot of slot migration %s."
       IF slotExportJobBeginSnapshotToTargetSocket(j) = ERR   \* fork; CMS:1837-1912
       THEN log "Slot migration %s failed to start slot snapshot"; Finish(j, FAILED, "Failed to start snapshot")
       ELSE Upd(j, SNAPSHOTTING)
```
Fork details: two pipes. The child writes (per db, per slot in the ranges) `SELECT` + AOF rewrite
commands (`rewriteSlotToAppendOnlyFileRio`, aof.c:2581), then `SELECT <client db>`, then
`CLUSTER SYNCSLOTS SNAPSHOT-EOF` (CMS:1789-1811) into the data pipe. The parent copies pipe data to
the T connection (`slotMigrationPipeReadHandler`, replication.c:2385-2443). On pipe EOF the parent
closes the exit pipe so the child can exit.

Important: only one snapshot child at a time, and it blocks/defers for any other fork (RDB, AOF
rewrite, module). With several exports, they snapshot one after another.

While `SNAPSHOTTING`, writes to the migrating slots are appended to `j.client`'s output buffer by
`clusterFeedSlotExportJobs` but the write handler is not installed
(`clusterSlotMigrationShouldInstallWriteHandler` returns false, CMS:1961-1967; used in
networking.c:465, io_threads.c:715, 757). So the byte order on the wire is:
`ESTABLISH`, `ACK`(s), snapshot bytes, `SNAPSHOT-EOF`, buffered incremental writes, ...

```
SnapshotChildDone(exitcode, bysignal):   \* backgroundSlotMigrationDoneHandler CMS:1915-1955, from checkChildrenDone server.c:1525
  close pipes; for each export j with j.state = SNAPSHOTTING:
     IF exit OK THEN BeginStreaming(j); j.stat_cow_bytes := ...
     ELSE log "Child process failed to snapshot slot migration %s"; Finish(j, FAILED, "Failed to perform snapshot")

BeginStreaming(j):   \* CMS:1663-1676
  Upd(j, STREAMING); putClientInPendingWriteQueue(j.client)   \* flush buffered incremental writes
  log "Slot migration %s snapshot finished, starting streaming."
```
Child killed (`killSlotMigrationChild`, CMS:1816-1834, SIGUSR1) on: target client freed
(networking.c:2262-2266), FLUSHALL (db.c:860), module fork kill (module.c:15003), shutdown (server.c:5310-5313).

```
OnRequestPause(j):   \* CLUSTER SYNCSLOTS REQUEST-PAUSE from T, CMS:1701-1731
  guard: c.slot_migration_job ≠ NULL (else error reply, no state change); assert InProgress(j)
  IF j.state ∉ {STREAMING, SNAPSHOTTING}
  THEN log "Received CLUSTER SYNCSLOTS REQUEST-PAUSE for slot migration %s, but the client was not streaming incremental updates. Failing migration."
       Finish(j, FAILED, "Unexpected state machine transition")
  ELSE IF j.state = SNAPSHOTTING THEN BeginStreaming(j)   \* child not reaped yet, T already read SNAPSHOT-EOF
       IF TryPause(j) = OK THEN Upd(j, FAILOVER_PAUSED) ELSE Upd(j, WAITING_TO_PAUSE)

TryPause(j):   \* slotExportTryDoPause CMS:1681-1697
  IF debug_prevent_pause ∨ (max_failover_repl_bytes ≥ 0 ∧ j.client.reply_bytes > max_failover_repl_bytes)
  THEN ERR
  ELSE log "Pausing writes (remaining_repl_size is %lld) to allow slot migration %s to finalize failover."
       j.mf_end := now_ms + cluster_mf_timeout * CLUSTER_MF_PAUSE_MULT      \* default 5000*2 = 10 s
       pauseActions(PAUSE_DURING_SLOT_MIGRATION, j.mf_end, CLIENT_WRITE|EXPIRE|EVICT|REPLICA)
       Send(j, PAUSED)          \* queued AFTER all buffered incremental writes
       OK

ExportWaitingToPause(j):   \* Proceed CMS:2341-2345 (cron, 10 Hz, and beforeSleep when flagged)
  IF TryPause(j) = OK THEN Upd(j, FAILOVER_PAUSED)

ExportFailoverPaused(j):   \* Proceed CMS:2346-2356
  IF PauseTimedOut(j) THEN
     log "Slot migration %s timed out during slot failover."
     j.mf_end := 0; updatePausedActions()
     Finish(j, FAILED, "Timed out before streaming completed")

PauseTimedOut(j) == j.mf_end < mstime() ∨ paused_actions[PAUSE_DURING_SLOT_MIGRATION] = 0   \* CMS:2010-2013

OnRequestFailover(j):   \* CLUSTER SYNCSLOTS REQUEST-FAILOVER from T, CMS:1736-1779
  guard: c.slot_migration_job ≠ NULL; assert InProgress(j)
  IF j.state ≠ FAILOVER_PAUSED
  THEN log "...REQUEST-FAILOVER for slot migration %s, but the client was not in the paused state. Failing migration."
       Finish(j, FAILED, "Unexpected state machine transition")
  ELSE IF PauseTimedOut(j)
  THEN log "Received CLUSTER SYNCSLOTS REQUEST-FAILOVER on slot migration %s, but we are not paused. Denying failover."
       Finish(j, FAILED, "Unpaused before failover completed")
  ELSE IF j.mf_end < now_ms + CLUSTER_OPERATION_TIMEOUT (2000 ms):
          j.mf_end := now_ms + 2000; pauseActions(PAUSE_DURING_SLOT_MIGRATION, j.mf_end, WRITE_SET)
       Send(j, FAILOVER-GRANTED)
       Upd(j, FAILOVER_GRANTED)

ExportFailoverGranted(j):   \* Proceed CMS:2357-2396
  IF PauseTimedOut(j) THEN
     log "Write loss risk! During slot migration %s, new owner did not broadcast ownership before we unpaused ourselves. Any writes we have recorded since unpausing may be lost!"
     Finish(j, FAILED, "Unpaused before migration completed (migration may have succeeded with lost writes)")
  ELSE CASE checkSlotExportOwnership(j) OF
     ERR  -> Finish(j, FAILED, "Slots are no longer owned by myself")
     done -> Finish(j, SUCCESS, NULL)
     mine -> wait
```
`checkSlotExportOwnership` (CMS:2017-2041): `n := single owner of all ranges (or NULL)`.
`n = myself` → OK (still mine). `n.name = j.target` → done, log "Slot migration %s slots are now owned by target node.".
Otherwise (NULL, split, or a third node) → log "Slot migration %s contains slots that are no longer all owned by myself", ERR.

In `FAILOVER_GRANTED` S ignores the connection: client close keeps the job alive (CMS:2553),
cron skips the timeout and ACKs (CMS:2771-2773, 2799-2801). The only exits are ownership change
or pause timeout.

### 2.4 `CANCELSLOTMIGRATIONS` on S (CMS:1482-1509)
```
Cancel(S):
  IF num_exports = 0 THEN error "No migrations ongoing"
  ELSE ∀ j export, InProgress(j): Finish(j, CANCELLED, NULL)
       log "Canceled all in progress slot migrations (user request from '%s')"; +OK
```
Cancels **all** exports, including ones in `FAILOVER_GRANTED`. Imports cannot be cancelled on T
directly. Cancelling closes the link, and T fails with "Connection lost to source".
Cancelling in `FAILOVER_GRANTED` unpauses S at once, although T may already have taken over
(see §5, S1).

### 2.5 `GETSLOTMIGRATIONS` (CMS:2666-2707)
Read-only. Per job map: name, operation (IMPORT/EXPORT), slot_ranges, [target_node, source_node
when not tracking-only], create_time, last_update_time, last_ack_time, state string, message,
cow_size, remaining_repl_size (export client `reply_bytes`, else 0). Useful as an observation
function for trace checking.

### 2.6 Target (T) and target replica (TR) actions

Dispatch `clusterCommandSyncSlots` (CMS:2853-2914):
- `ESTABLISH` and `FINISH` are handled for every client.
- If the client is the replica's primary link (`c->flag.primary`), every other subcommand is
  **silently ignored** (CMS:2867). This is how TR ignores SNAPSHOT-EOF, PAUSED, FAILOVER-GRANTED,
  ACK that T proxies to it.
- An unknown subcommand from a migration client in progress → log "Received unknown SYNCSLOTS
  subcommand from slot migration %s. Failing the migration." and `Finish(j, FAILED, "Unknown SYNCSLOTS subcommand used")`.
- `CAPA` is accepted and ignored (CMS:2844-2849).
- The command flags are `NO_ASYNC_LOADING ADMIN STALE MAY_REPLICATE` (commands/cluster-syncslots.json).
  `MAY_REPLICATE` means an import client on a **paused** T is postponed (server.c:5040: only export
  clients and replicas are exempt from the pause).

```
OnEstablish(n, c, args):   \* CMS:690-810
  guard0: c.slot_migration_job = NULL                       \* "...not allowed on a client that is already a slot migration client"
  tracking := c.flag.primary ∨ c.id = CLIENT_ID_AOF
  guard1: mustObeyClient(c) ∨ CanStart(n)                   \* primary link and AOF skip validation
  parse SOURCE (ignored if tracking), NAME (40 chars), SLOTSRANGE
     for SOURCE (non-tracking): source known  ("Target node does not know the source node"),
                                source ≠ myself ("Source node is target node itself")
     for SLOTSRANGE: parseSlotRanges, and ∀ s: ¬slot_importing[s]
                     ("Slot is already being imported on the target by a different migration")
  guard2: name ∧ ranges ∧ (tracking ∨ source)                \* else syntax error
  guard3: source = NULL ∨ source = owner(ranges)             \* "Target node does not agree about current slot ownership"
  THEN
    j := createSlotImportJob(c, source, name, ranges, server.db)   \* CMS:966-1035
       ∀ db, s ∈ ranges: kvstoreSetIsImporting(db.keys/expires/volatile, s, 1)   \* asserts slot table empty, kvstore.c:955
       log "New slot import job created: %s."
       IF tracking:  j.is_tracking_only := TRUE; j.state := OCCURRING_ON_PRIMARY; j.client := NULL
       ELSE         j.state := WAIT_ACK; j.client := c; c.slot_migration_job := j
                    raise conn priority; initClientReplicationData(c)
                    if c has no private querybuf: backfill querybuf with a regenerated ESTABLISH
                    read_reploff := len(querybuf); repl_applied_dbid := c.db
    jobs' := <<j>> \o jobs
    IF forkless sync scanning: forklessSaveCancel()           \* CMS:797; replicas will retry with fork
    clusterDoBeforeSleep(HANDLE_SLOT_MIGRATION)
    forceCommandPropagation(c, REPL|AOF)
    reply +OK; then c.reply_off := 1                        \* later replies only via "pushing"
```
- Error replies are only seen by S during the handshake. After `+OK`, the import client's
  normal replies are off.
- T does **not** check that T is not already the owner (guard3 covers it), nor that the slot is
  empty. It relies on the invariant "a primary has no keys in a slot it does not own".
- How ESTABLISH reaches TR: the command is executed by a client that just became a replicated
  client. `commandProcessed` (networking.c:4359-4411) then proxies the applied bytes, starting
  at `repl_applied` (0), to the replicas through `replicationFeedStreamFromSlotImport`
  (replication.c:991-1006). The forced propagation itself only reaches AOF, because
  `alsoPropagate` drops `PROPAGATE_REPL` for commands executed by an import client
  (server.c:3957-3964). So TR gets the exact bytes T applied, and creates a tracking job.

```
OnAckImport(j):   \* clusterCommandSyncSlotsAck CMS:2830-2842 (same function on both sides)
  guard: c.slot_migration_job ≠ NULL (else error)
  j.last_ack := now_s
  IF j.state = WAIT_ACK THEN Upd(j, RECEIVE_SNAPSHOT)
```
Snapshot data and incremental writes are ordinary commands executed by the import client in
`RECEIVE_SNAPSHOT`, `WAITING_FOR_PAUSED` (and in practice any state). Neither
`SNAPSHOT-EOF` nor `PAUSED` checks the data.

```
OnSnapshotEof(j):   \* CMS:813-837
  guard: c.slot_migration_job ≠ NULL; assert InProgress(j)
  IF j.state ≠ RECEIVE_SNAPSHOT
  THEN log "Received CLUSTER SYNCSLOTS SNAPSHOT-EOF from slot migration %s, but not currently loading an AOF snapshot. Failing migration."
       Finish(j, FAILED, "Unexpected state machine transition")
  ELSE log "Slot migration %s successfully received slot snapshot. Beginning incremental stream..."
       Send(j, REQUEST-PAUSE); Upd(j, WAITING_FOR_PAUSED)

OnPaused(j):   \* CMS:841-860
  IF j.state ≠ WAITING_FOR_PAUSED
  THEN log "Received unexpected CLUSTER SYNCSLOTS PAUSED from slot migration %s, . Failing migration."
       Finish(j, FAILED, "Unexpected state machine transition")
  ELSE Send(j, REQUEST-FAILOVER); Upd(j, FAILOVER_REQUESTED)

OnFailoverGranted(j):   \* CMS:864-884
  IF j.state ≠ FAILOVER_REQUESTED
  THEN log "Received CLUSTER SYNCSLOTS FAILOVER-GRANTED from slot migration %s, but we never sent a failover request. Failing migration."
       Finish(j, FAILED, "Unexpected state machine transition")
  ELSE Upd(j, FAILOVER_GRANTED); clusterDoBeforeSleep(HANDLE_SLOT_MIGRATION)

ImportTakeover(j):   \* Proceed case SLOT_IMPORT_FAILOVER_GRANTED CMS:2227-2237, runs in cron or beforeSleep
  IF ¬debug_prevent_failover:
     performSlotImportJobFailover(j)       \* CMS:1040-1065
        clusterBumpConfigEpochWithoutConsensus()          \* CL:2666-2695
        ∀ s ∈ j.ranges: clusterDelSlot(s); clusterAddSlot(myself, s)
        clearCachedClusterSlotsResponse(); clusterUpdateState()
        clusterDoBeforeSleep(SAVE_CONFIG | FSYNC_CONFIG); clusterDoBeforeSleep(BROADCAST_ALL)
     log "Slot migration %s completed successfully. This node is now the owner of the slots"
     Finish(j, SUCCESS, NULL)              \* importing flag cleared, FINISH propagated
```
`clusterBumpConfigEpochWithoutConsensus`:
```
maxEpoch := max configEpoch over all nodes except myself
IF maxEpoch > currentEpoch THEN currentEpoch := maxEpoch
IF myself.configEpoch = 0 ∨ myself.configEpoch ≤ maxEpoch ∨ myself.configEpoch < currentEpoch
THEN currentEpoch := currentEpoch + 1; myself.configEpoch := currentEpoch
     clusterDoBeforeSleep(SAVE_CONFIG|FSYNC_CONFIG|BROADCAST_ALL); log "New configEpoch set to %llu"
ELSE no change (already strictly the highest)
```
"Highest" is relative to T's **local view**. If S (or a third node) has a higher epoch T has not
yet heard about, T's claim can lose (see §5).

Timing of the takeover inside the event loop: `OnFailoverGranted` only sets a flag. The takeover
runs in `clusterBeforeSleep` → `clusterSlotMigrationCron` (CL:7274). `clusterBeforeSleep` copied
and cleared `todo_before_sleep` at its start (CL:7250-7254). So the `SAVE_CONFIG` and
`BROADCAST_ALL` set by the takeover run in the **next** `clusterBeforeSleep`, not this one. In the
same `beforeSleep`, `flushAppendOnlyFile` (server.c:2066) and replica writes (server.c:2086) run
after `clusterBeforeSleep` (server.c:2002). Result: FINISH SUCCESS reaches the AOF and TR one event
loop iteration before nodes.conf is saved and before the PONG broadcast. A `clusterCron` in
between can still send regular PINGs, which carry the new slot bitmap and epoch.

### 2.7 FINISH on TR, and the tracking-only state machine

```
OnFinish(n, c, args):   \* CMS:888-964
  guard: mustObeyClient(c)   \* primary link, import client or AOF; else error
  parse STATE (success|failed), NAME (40), optional MESSAGE; job := lookup(name) (any state, including finished)
  IF job = NULL THEN error "No such slot migration job"   \* error reply to primary/AOF; see §5
  reply OK; forceCommandPropagation(c, REPL|AOF)        \* chained replicas and AOF get it too
  IF job.state = target_state THEN skip                  \* e.g. a replicated FLUSHALL already failed it
  ELSE Finish(job, target_state, message)
```
On a replica `Finish` does no cleanup (`cleanup_needed` requires primary). It only clears the
importing flag: the DELs for a failed import were already sent by T before the FINISH.
`Finish` on a non-tracking finished job is also possible here (lookup has no state filter): a job
already `FAILED` that receives `FINISH STATE success` moves to `SUCCESS`.

Tracking jobs (`is_tracking_only`, state `OCCURRING_ON_PRIMARY`) are created by:
1. ESTABLISH from the primary link (TR) or from AOF load.
2. RDB load of `RDB_OPCODE_SLOT_IMPORT` (CMS:572).
3. Demotion of T while importing (`clusterUpdateSlotImportsOnOwnershipChange` CMS:1096-1119).

They leave `OCCURRING_ON_PRIMARY` only via: FINISH; `clusterHandleFlushDuringSlotMigration`
(FLUSHALL/FLUSHDB/emptyData, including the empty before a full sync); `clusterCleanSlotImportsBeforeLoad`
(any RDB load); promotion (`clusterCleanSlotImportsOnPromotion`, replication.c:5254); a primary
loading data (`clusterCleanSlotImportsAfterLoad`). Proceed does nothing for them (CMS:2244-2246).
Cron never times them out (CMS:2773) and never ACKs (CMS:2757).

### 2.8 `finishSlotMigrationJob` and import cleanup (CMS:2585-2639)

```
Finish(j, state, msg):
  j.status_msg := msg                                  \* overwritten even if msg = NULL
  IF j.type = EXPORT THEN j.mf_end := 0; slotExportTryUnpause()
  cleanup := j.type = IMPORT ∧ isPrimary(myself) ∧ j.state ≠ FINISHED_CLEANING_UP
             ∧ ¬server.loading ∧ state ≠ SUCCESS
  IF cleanup THEN j.post_cleanup_state := state; state := FINISHED_CLEANING_UP
                  clusterDoBeforeSleep(HANDLE_SLOT_MIGRATION)
  Upd(j, state)
  resetSlotMigrationJob(j)          \* client.slot_migration_job := NULL; freeClientAsync(client) or connClose(conn); free auth
  IF cleanup THEN RETURN            \* rest happens after cleanup
  log "Slot migration %s finished. State: %s, Message: %s"   (WARNING if FAILED else NOTICE)
  IF j.type = IMPORT:
     ∀ db, s ∈ ranges: kvstoreSetIsImporting(.., s, 0)      \* keys become visible and counted
     IF isPrimary(myself) THEN propagateSyncSlotsFinish(j)   \* to replicas + AOF
  fire module event EXPORT/IMPORT COMPLETED or ABORTED

ImportCleanup(j):   \* Proceed case FINISHED_CLEANING_UP CMS:2238-2243, from beforeSleep/cron
  log "Cleaning up slot migration %s after %s"
  delKeysNotOwnedByMyself(j.ranges)   \* CMS:367-380: ∀ s ∈ ranges with slots[s] ≠ myself: delKeysInSlot(s, lazy=1, propagate=TRUE, false)
  Finish(j, j.post_cleanup_state, j.status_msg)   \* now j.state = CLEANING_UP, so no second cleanup
```
- `propagateSyncSlotsFinish` (CMS:1156-1195): `CLUSTER SYNCSLOTS FINISH STATE success|failed NAME <n> [MESSAGE <m>]`
  via `alsoPropagate(-1, …, REPL|AOF)` inside its own execution unit, with
  `server_del_keys_in_slot = 1` to bypass the "no propagation while paused" assert (server.c:3855).
- Cleanup deletes keys only in slots that are **not owned by myself at cleanup time**. A failure
  after a successful takeover keeps the keys.
- The DELs from cleanup are propagated with the slot, so they also feed export jobs if T is exporting
  that slot (not expected).
- `propagateNow` returns early when `server.loading` (server.c:3803). A `Finish` during loading
  therefore never propagates FINISH (it skips cleanup too, CMS:2602).
- Deletion during cleanup goes through `delKeysInSlot`, which iterates `kvstoreGetHashtableIterator`
  for that slot directly. It deletes importing keys even while the slot is still marked importing.

`slotExportTryUnpause` (CMS:2815-2827): if the purpose is paused and **no** job in the list has
`mf_end ≠ 0`, then `unpauseActions(PAUSE_DURING_SLOT_MIGRATION)`. Called from `Finish` (exports) and
at the end of every cron pass. The pause is shared by all exports (one purpose); its end is the max
`end` ever requested since the last unpause (`pauseActions` keeps the larger end, networking.c:7031).

### 2.9 Connection loss, error replies, OOM

```
ClientClose(j):   \* clusterHandleSlotMigrationClientClose CMS:2541-2567, from freeClient networking.c:2430
  j.client := NULL
  IF ¬InProgress(j) ∨ j.is_tracking_only THEN RETURN
  log "Slot migration %s connection lost"
  IF j.state ≠ SLOT_EXPORT_FAILOVER_GRANTED:
     Finish(j, FAILED, export ? "Connection lost to target. Check CLUSTER GETSLOTMIGRATIONS on the target node for more information."
                              : "Connection lost to source. Check CLUSTER GETSLOTMIGRATIONS on the source node for more information.")
  clusterDoBeforeSleep(HANDLE_SLOT_MIGRATION)
```
Causes of close: TCP error, `freeClientAsync` from `Finish` on the peer, client output buffer limit on the
export client ("Client output buffer overrun", doc error case 11), the snapshot pipe write error
(replication.c:2399-2425), and the peer killing the link.

`clusterHandleSlotMigrationErrorResponse` (CMS:2531-2538, from networking.c:1001-1003): any error
reply produced while executing a command from an import or export client →
`Finish(j, FAILED, "Failed to process command during slot migration. Check logs for more information")`.
This makes any rejected replicated command fatal to the migration (for example a write that hits an
error on T).

`clusterHandleSlotMigrationClientOOM` (CMS:2571-2580, from server.c:4908-4911): a deny-OOM command
from an import client while T is over maxmemory → log "Slot migration %s failed due to OOM",
`Finish(j, FAILED, "Ran out of memory (OOM) during slot import")`. For export clients the call
returns without action (type check), but `processCommand` still returns C_ERR.

### 2.10 Cron (CMS:2761-2813)

```
Cron(n):  \* every 100 ms, and in beforeSleep when HANDLE_SLOT_MIGRATION flagged
  ∀ j ∈ jobs (head to tail):
    IF InProgress(j) ∧ j.state ∉ {EXPORT_FAILOVER_GRANTED, IMPORT_OCCURRING_ON_PRIMARY}:
       assert j.type = EXPORT ∨ j.client ≠ NULL
       last := (EXPORT ? j.last_ack : j.client.last_interaction)
       IF last ≠ 0 ∧ now_s − last > repl_timeout:
          log "Timing out slot migration %s after not receiving ack for too long"
          Finish(j, FAILED, "Timed out after too long with no interaction"); continue
    Proceed(j)
    IF InProgress(j) ∧ j.state ≠ EXPORT_FAILOVER_GRANTED ∧ CanSendAck(j):
       IF ¬(EXPORT ∧ j.client.pending_write):
          run_with_period(1000) Send(j, ACK)
  clusterCleanupSlotMigrationLog(max_len); slotExportTryUnpause()

CanSendAck(j) == j.state ∉ {EXPORT_SNAPSHOTTING, IMPORT_WAIT_ACK, EXPORT_CONNECTING, EXPORT_SEND_AUTH,
                            EXPORT_READ_AUTH_RESPONSE, EXPORT_SEND_ESTABLISH,
                            EXPORT_READ_ESTABLISH_RESPONSE, IMPORT_OCCURRING_ON_PRIMARY}   \* CMS:2743-2758
```
- Export liveness uses `last_ack` only (ACKs from T). Import liveness uses any incoming command.
- The export timeout also applies during `CONNECTING` and the `READ_*_RESPONSE` states: they are in
  progress and not excluded, and `last_ack` starts at `ctime`. A stuck handshake fails after
  `repl_timeout` (test "Read syncslots establish response timeout", tcl:2920).
- During `SNAPSHOTTING` S sends no ACK, but T keeps ACKing S, and S's `last_ack` stays fresh. T's
  `last_interaction` is fed by snapshot bytes. Test "Migration not cancelled when snapshot takes more
  time than repl-timeout" checks this.
- `run_with_period(1000)` (server.h:742) is based on `server.cronloops`. It is evaluated per job
  in the loop and also when Cron runs from beforeSleep, so ACK cadence is approximate (≥ 0 extra
  ACKs per second). Only liveness depends on it.
- Cron never checks slot ownership for exports except in `FAILOVER_GRANTED`. Ownership changes are
  pushed in by the hooks in §2.11.

### 2.11 Topology hooks (ownership changes)

Call sites of the two hooks:
- `clusterUpdateSlotsConfigWith` (CL:3341-3662): after the slot loop, if any rebound slot was
  exporting (`exporting_slots_count`, CL:3431) call the export hook (CL:3646-3649); if any rebound
  slot was importing (CL:3433) call the import hook (CL:3650-3653). Counts only increase for slots
  that are actually **rebound** in this message (CL:3400-3402 branch).
- `clusterSetPrimary` (CL:7749-7751): on every demotion / primary change, both hooks.
- `clusterReset` (CL:1874-1876): both hooks.

Not hooked: `CLUSTER ADDSLOTS/DELSLOTS/ADDSLOTSRANGE/DELSLOTSRANGE/FLUSHSLOTS` (CL:8930-8977),
`CLUSTER FORGET`, `clusterFailoverReplaceYourPrimary` slot claim (CL:6412-6454, but promotion
cleans imports through `replicationUnsetPrimary`).

```
ExportsOnOwnershipChange(n):   \* CMS:2046-2068
  paused := 0
  ∀ j export:
     CASE checkSlotExportOwnership(j) OF          \* only for InProgress(j); else OK
        ERR  -> Finish(j, FAILED, "Slots are no longer owned by myself")
        done -> Finish(j, SUCCESS, NULL)
     IF j.mf_end ≠ 0 THEN paused++
  IF paused = 0 ∧ purpose paused THEN unpauseActions(PAUSE_DURING_SLOT_MIGRATION)
```
So "done" can be reached from **any** in-progress export state, not just `FAILOVER_GRANTED`, if T
ends up owning all slots (for example T claims them through some other path).

```
ImportsOnOwnershipChange(n):   \* CMS:1088-1133
  ∀ j import, InProgress(j):
    IF ¬isPrimary(myself):                              \* demoted
       IF j.state ≠ OCCURRING_ON_PRIMARY:
          Upd(j, OCCURRING_ON_PRIMARY); j.is_tracking_only := TRUE
          j.client.slot_migration_job := NULL; resetSlotMigrationJob(j)   \* close link to S, no FINISH, no cleanup
       continue
    IF j.source_node_name = "" THEN continue           \* tracking jobs on a primary
    o := owner(j.ranges)
    IF o ≠ NULL ∧ o.name = j.source THEN continue
    IF o = myself THEN Finish(j, FAILED, "Slots were unexpectedly assigned to myself during import")
    ELSE              Finish(j, FAILED, "Slots are no longer owned by source node")
```
Note: the hook runs only in the branch where slots were rebound. During the normal success path
T claims the slots in `performSlotImportJobFailover` and finishes the job in the same function, so
the "assigned to myself" failure is for other paths.

Source-side acceptance of T's claim, in the slot loop of `clusterUpdateSlotsConfigWith` (CL:3400-3402):
```
rebind s to sender IF isSlotUnclaimed(s)
                   ∨ slots[s].configEpoch < senderConfigEpoch
                   ∨ clusterSlotFailoverGranted(s, sender)
clusterSlotFailoverGranted(s, sender) ==       \* CMS:1314-1327
   LET j == first in-progress export job (list order) whose ranges contain s IN
   j exists ∧ j.state = EXPORT_FAILOVER_GRANTED ∧ sender.name = j.target
```
After rebinding, S's keys in the slot are "dirty" (CL:3426-3429). If S still has other slots, they
are deleted with `delKeysInSlot(..., propagate=TRUE)` (CL:3635-3661); the DELs go to SR. If S lost
**all** its slots and `cluster-allow-replica-migration` is yes (default, config.c:3500), S becomes a
replica of T (`clusterSetPrimary(sender, 1, 1)`, CL:3607-3619) and full syncs. The tests mostly
run with `cluster-allow-replica-migration no` (tcl:309, 3251, 3322), where S becomes "an empty
primary" and deletes the dirty keys (CL:3620-3634).

Third nodes have no ASM state. They accept T's claim only if T's new configEpoch is strictly greater
than the current owner's (S's) epoch in their view. If not, they send T an UPDATE about S
(CL:4843-4868), and T gives the slots back. The test "Export in failover-granted only accepts the slot
claim of the target" (tcl:1680-1758) relies on the other nodes not learning S's higher epoch.

### 2.12 Failover and restart events

Target primary demoted (manual failover TR→primary, or T loses its slots):
`clusterSetPrimary` → `ImportsOnOwnershipChange` → job becomes tracking `OCCURRING_ON_PRIMARY`,
link to S is closed. S sees "Connection lost to target" (unless in `FAILOVER_GRANTED`).

Target replica promoted (`clusterFailoverReplaceYourPrimary`, CL:6412-6454):
1. `clusterSetNodeAsPrimary(myself)` → `replicationUnsetPrimary` (CL:3311) →
   `clusterCleanSlotImportsOnPromotion` (replication.c:5254) → every in-progress import:
   `Finish(FAILED, "A failover occurred during slot import")`; we are now primary, so the job goes to
   `CLEANING_UP` and cleanup is deferred to beforeSleep.
2. Claim old primary's slots (CL:6425-6435).
3. `verifyClusterConfigWithData` (CL:6449 → CL:7649-7708): `clusterCleanSlotImportsAfterLoad` (no-op,
   job is CLEANING_UP), then delete keys in any slot not owned and not legacy-importing (CL:7672-7700).
   This already deletes the importing keys synchronously.
4. beforeSleep: `ImportCleanup` → nothing left to delete → `FAILED` + propagate FINISH failed.
Replicas of the new primary PSYNC and then receive DELs and FINISH (test "Partial data in replica
removed on failover", tcl:1497).

Source primary demoted / source replica promoted: on the old S, `clusterSetPrimary` →
`ExportsOnOwnershipChange` → owner is now SR (≠ myself, ≠ T) → FAILED "Slots are no longer owned by myself".
T: the link closes or `ImportsOnOwnershipChange` sees the owner change → FAILED, cleanup
(test "Slot export failed on failover", tcl:1542).

Restart (tcl:2574-2735 "Restart … during migration"):
- T restarts: loads RDB or AOF; tracking job from opcode/ESTABLISH; primary → `cleanupSlotImportsWithReason("Process restarted")`
  → cleanup → FAILED. S gets connection lost. Expected: failure.
- S restarts: export job and pause are gone; T sees connection lost → FAILED. Expected: failure.
- TR restarts: full or partial sync keeps the tracking job (RDB opcode), migration succeeds.
- SR restarts: no effect on the migration.

Loading an RDB (`startLoading`, rdb.c:3407-3420): sets `server.loading := 1`, then
`clusterCleanSlotImportsBeforeLoad` (CMS:1218-1224): FAILED for all in-progress imports ("A new RDB is being
loaded"; no cleanup and no FINISH because loading), then frees **all finished jobs** from the log
(`clusterCleanupSlotMigrationLog(0)`). Exports are not touched by this function.

Full sync on TR: `emptyData` → `clusterHandleFlushDuringSlotMigration` (db.c:708-714) fails tracking
jobs, then load re-creates them from the opcode in the primary's RDB. Forkless saves fall back to fork
while an import is in progress, because forkless RDB does not carry the opcode or importing keys
(rdb.c:1875-1880).

### 2.13 FLUSHALL / FLUSHDB during migration

`emptyData` (db.c:708-714): if any import or export is non-finished → `clusterHandleFlushDuringSlotMigration`
(CMS:1137-1148): every in-progress job (both types) → `Finish(FAILED, "Data was flushed")`.
`flushAllDataAndResetRDB` also kills the snapshot child (db.c:860).
- On T: import → CLEANING_UP; FLUSHALL is propagated as a command first, then FINISH failed from beforeSleep.
- On TR: the replicated FLUSHALL fails the tracking job directly (replica, no cleanup); the later
  FINISH from T is ignored by the `job.state = target_state` check (CMS:962).
- On S: exports fail; T sees connection lost and cleans up.
- Any `FLUSHDB` of any single db fails **all** migrations.

`CLUSTER FLUSHSLOT <slot>` (cluster.c:1675-1691) is **not** hooked. It calls
`delKeysInSlot(slot, lazy, propagate_del=false, true)` and relies on the command itself being
propagated. See §5 S7.

### 2.14 Hiding importing keys, and data path to TR

Hiding (T and TR, for slots in `slot_importing`):
- Client routing: T does not own the slot until takeover, so keyed commands get `-MOVED` to S
  through normal cluster routing (design doc §3.4). TR redirects to its primary's view, same result.
- Keyless reads: the kvstore `importing` set excludes those slot tables from `kvstoreSize` (DBSIZE),
  normal iteration (KEYS, SCAN), and random lookup (RANDOMKEY) (kvstore.c:443, 497, 667-673, 945-966).
  `KEYS` with a pattern hashing to an importing slot returns empty (db.c:996-1002).
- Expiry and eviction skip importing keys (tests tcl:1051, 1070). The import client itself treats
  expired keys as alive and waits for S's DELs (expire.c:681, 1005-1007).
- `CLUSTER COUNTKEYSINSLOT` is **not** hidden: `countKeysInSlot` reads the per-slot table size
  directly (cluster.c:846-856). The tests use it to watch import progress.
- RDB save includes importing keys (rdb.c:1540). AOF rewrite without RDB preamble does not (§5 S8).
- `clusterMarkImportingSlotsInDb` (CMS:1073-1083) marks a newly created db (server.c:3060-3061,
  e.g. swapdb temp db) with the importing slots.
- On `Finish`, `kvstoreSetIsImporting(…, 0)` adds the slot table back into the counters (kvstore.c:960-965).

Data path S → T → TR:
1. S: every propagated write with a slot in an exporting range is appended to every matching
   export job client (`propagateNow` server.c:3867-3871 → `clusterFeedSlotExportJobs` CMS:1971-2008),
   with a `SELECT` when the db differs. Keyless commands (slot −1) are not forwarded, including
   MULTI/EXEC wrappers, so transactions arrive as single commands.
2. T: the import client executes commands as a replicated client (`isReplicatedClient`, server.c:3789-3791;
   `mustObeyClient`). Effects are **not** re-propagated to replicas by `alsoPropagate`; only AOF
   (server.c:3957-3964).
3. T → TR: `commandProcessed` proxies the exact applied bytes (networking.c:4396-4410) through
   `replicationFeedStreamFromSlotImport`, with a leading `SELECT start_dbid` (replication.c:991-1006).
   It asserts `server.primary_host == NULL` (T must be a primary). This includes ESTABLISH,
   snapshot, incremental writes, SNAPSHOT-EOF, PAUSED, FAILOVER-GRANTED and ACKs from S. TR ignores
   the control messages (CMS:2867).
4. T's own writes (evictions, cleanup DELs, FINISH) go to TR through the normal path.

So TR sees one interleaved stream from T: T's own commands and the proxied import bytes, in the
order T executed them. TR's job state depends only on this stream (plus its own FLUSH, load and
promotion events).

---

## 3. Constants, timeouts, use of time

| name | value | where | use |
|---|---|---|---|
| `CLUSTER_MF_PAUSE_MULT` | 2 | cluster_legacy.h:16 | pause length = `cluster_mf_timeout * 2` |
| `cluster-manual-failover-timeout` | 5000 ms default, ≥1 | config.c:3666 | → default pause 10 s from `TryPause` |
| `CLUSTER_OPERATION_TIMEOUT` | 2000 ms | cluster.h:32 | minimum remaining pause after `FAILOVER-GRANTED` (CMS:1769-1774) |
| `repl-timeout` | 60 s default | config.c:3613 | job liveness (CMS:2784-2785), seconds resolution (`server.unixtime`) |
| `slot-migration-max-failover-repl-bytes` | 0 default; −1 = no limit | config.c:3687 | S pauses only once `reply_bytes ≤` this |
| `cluster-slot-migration-log-max-len` | 1000 | config.c:3653 | finished job log length |
| ACK period | 1000 ms (`run_with_period`) | CMS:2806 | |
| cron period | 100 ms | server.c:1784 | drives WAITING_TO_PAUSE retries, pause timeouts, connect polling |
| snapshot wait log | 5000 ms | CMS:2309 | log rate only |

Time sources: `mf_end` and `PauseTimedOut` use `mstime()` (real clock); `updatePausedActions` uses the
cached `server.mstime` (networking.c:6967); job timestamps use `server.unixtime` (seconds).

Where correctness depends on timing:
- **T1. Grant → claim → observe.** After `FAILOVER-GRANTED`, S stays paused for at least 2 s
  (or the rest of its 10 s pause). T must take over, and S must receive T's PING/PONG with the new
  slots, within that window. If not, S unpauses, logs "Write loss risk!" and keeps accepting writes;
  if T's claim later wins (higher epoch), those writes are lost (CMS:2358-2385 comment).
- **T2. Pause length vs. drain time.** `PAUSED` is only sent once S's output buffer to T is under the
  limit, so the pause itself only has to cover T applying the tail and the REQUEST-FAILOVER round
  trip. If T is slow, `FAILOVER_PAUSED` times out → FAILED, no loss.
- **T3. Liveness vs. long snapshot.** Snapshot length is not bounded; correctness only needs T to keep
  sending ACKs to S. T ACKs from `RECEIVE_SNAPSHOT` on.
- **T4. Takeover vs. persistence.** The epoch bump, slot claim and FINISH happen before nodes.conf
  is saved (§2.6, next beforeSleep), and nodes.conf may be saved asynchronously (best-effort mode,
  CL:7285-7289).
- Multiple exports share one node-wide pause. One job's longer `end` keeps the node paused even after
  another job's `mf_end`.

---

## 4. Intended invariants

From comments, asserts, docs and tests. Variables as in §1.

**I1 Single owner per job ranges at creation.** Export: all ranges owned by S. Import (non-tracking):
all ranges owned by the source in T's view (CMS:787-790).

**I2 No overlapping active jobs on one node per direction.** `∀ j1 ≠ j2` non-finished with same type
on a node: ranges disjoint (MIGRATESLOTS: CMS:1376-1391; ESTABLISH: CMS:766-770). Import and export of
the same slot on one node is not explicitly forbidden, but cannot both have valid owners.

**I3 Keys hidden while importing.** For every node n and slot s with `slot_importing[s]`, the slot's
keys are excluded from DBSIZE/KEYS/SCAN/RANDOMKEY/eviction/expiry (design doc §3.4). The slot table
was empty when it was marked importing (`assert`, kvstore.c:955).

**I4 Ordered stream.** The S→T link delivers, in order: ESTABLISH < ACK < snapshot < SNAPSHOT-EOF <
incremental writes (in S's propagation order) < PAUSED < FAILOVER-GRANTED. Every write S applied to a
migrating slot before `PAUSED` appears before `PAUSED` in the stream.

**I5 Pause before PAUSED.** S sends `PAUSED` only after `pauseActions(..WRITE_SET)`; while paused, no
write propagates on S except DELs of lost slots or a transaction already running
(`serverAssert(!isPausedActions(PAUSE_ACTION_REPLICA) || client_pause_in_transaction || server_del_keys_in_slot)`, server.c:3855-3856).
Together with I4: when T reads `PAUSED`, T has applied every write S accepted for those slots.

**I6 Grant only while paused.** S sends FAILOVER-GRANTED only if `¬PauseTimedOut(j)` and leaves at
least 2 s of pause (CMS:1756-1774).

**I7 T claims only after grant.** `performSlotImportJobFailover` is reachable only from state
`SLOT_IMPORT_FAILOVER_GRANTED`, which is entered only from `FAILOVER_REQUESTED` on receiving
FAILOVER-GRANTED (CMS:871-882, 2227-2229).

**I8 No-lost-writes (intended, timing-dependent).** If T owns the slots at the end, S accepted no
write to them after the point in the stream T applied. Holds when S observes T's claim before the pause
ends; the code admits it can be broken (log "Write loss risk!").

**I9 Only primaries clean up.** Key deletion for a failed import happens only on a primary
(`cleanup_needed` requires `nodeIsPrimary`, CMS:2599-2603), then FINISH is sent; replicas follow the
primary's stream (design doc §3.3.1). Demoted primaries must not clean up (CMS:1097-1109).

**I10 FINISH after cleanup.** On T, FINISH failed is propagated only after `delKeysNotOwnedByMyself`
(CMS:2238-2243, 2621-2624). So TR sees the DELs before the FINISH.

**I11 Replica tracking jobs mirror the primary.** A replica's tracking job exists iff its primary had
the job in progress at the replica's replication offset (RDB opcode, ESTABLISH in stream, FINISH in
stream). Comment CMS:1104-1108 argues the two PSYNC/full sync cases after promotion.

**I12 Slot ownership agreement at the end.** After success on both sides: S does not own the slots,
T owns them, S has deleted its keys (dirty slots), T and TR show the keys.

**I13 Index consistency.** `slot_migration_index` equals the value derived from the job list
(`debugServerAssert(verifySlotMigrationIndex())`, CMS:222-268).

**I14 Client/conn exclusivity.** A job has at most one of `client`, `conn` (`serverAssert`, CMS:2422).
In-progress non-tracking imports outside `OCCURRING_ON_PRIMARY` have a client (assert CMS:2774).

**I15 reploff advances.** Each applied command on the import client advances the replication offset
(`serverAssert(reploff > prev_offset)`, networking.c:4387). The backfilled ESTABLISH sets
`qb_applied = qb_pos` for this reason (CMS:1024-1030).

**I16 Mutual exclusion with legacy migration.** No ASM job while any slot is in legacy
IMPORTING/MIGRATING, and no SETSLOT while any ASM job is non-finished (§2.1).

**I17 Only one fork.** `SNAPSHOTTING` ⇒ `server.child_type = CHILD_TYPE_SLOT_MIGRATION` (or the child
already exited and the done handler has not run).

---

## 5. Suspicious spots (targets for the model checker)

Each item says how sure I am. "Confirmed by reading" means the code path was traced; "needs check"
means one link was not fully traced.

**S1. Cancel or pause timeout after FAILOVER-GRANTED → lost writes.** (Confirmed by reading; the code
logs it.) In `EXPORT_FAILOVER_GRANTED`, `CANCELSLOTMIGRATIONS` (CMS:1491-1499) or `PauseTimedOut`
(CMS:2358-2385) finishes the job and unpauses S. T may already have bumped its epoch and claimed the
slots. S then accepts writes; once T's claim arrives with a higher epoch, S rebinds the slots and
deletes its dirty keys (CL:3426-3429, 3655-3661). Writes in between are lost. After `Finish`,
`clusterSlotFailoverGranted` returns false, so the claim is accepted only by epoch; T's bumped epoch is
normally > S's. Model: `ExportFailoverGranted` timeout, `Cancel`, and message delay of T's PONG.

**S2. T's epoch bump uses only T's local view.** (Confirmed by reading + test tcl:1680-1758 comment.)
`clusterBumpConfigEpochWithoutConsensus` makes T's epoch greater than every epoch **T knows**. If a third
node knows a higher epoch for S, it rejects T's claim and sends T an UPDATE about S (CL:4843-4868). T then
rebinds the slots back to S (T is not in `FAILOVER_GRANTED` export state, so it uses plain epoch
comparison), and its import job is already SUCCESS. Possible outcomes: T deletes the imported keys as
dirty slots while S (which accepted T's claim through `clusterSlotFailoverGranted`) has deleted its
copy → data loss and an unowned/disputed slot. Also an epoch **collision** (T's new epoch equals another
node's) goes to the generic collision handler, which may bump one of them again. Check with a model of
epoch knowledge per node.

**S3. Takeover is not persisted before FINISH and PINGs.** (Confirmed by reading the beforeSleep order;
crash window is narrow.) The takeover runs in `clusterBeforeSleep` after `todo_before_sleep` was cleared,
so nodes.conf save and the broadcast happen in the next beforeSleep (§2.6). Meanwhile:
`flushAppendOnlyFile` writes FINISH success (server.c:2066), and a `clusterCron` can send PINGs with the new
slots. If T crashes after S has learned the new ownership (S succeeds, deletes its keys) but before
nodes.conf is saved: T restarts with the old slot map and old epoch. If it loads from AOF, the FINISH
success makes the keys visible, then `verifyClusterConfigWithData` deletes them because the slots belong
to another node (CL:7687-7700). If it loads an RDB saved before the takeover, the import is failed and
cleaned up. Either way T has no data, S has none → data loss. With `best-effort` async config save
(CL:7285-7289) the window is wider.

**S4. Restart of S while in FAILOVER_GRANTED.** (Confirmed by reading.) Exports and the pause are not
persisted. A restarted S serves writes on the slots immediately (it still owns them in nodes.conf). If T
had taken over, S later loses the slots to T's higher epoch and drops those writes. Same class as S1, but
without any log line.

**S5. Demoted T keeps a tracking job; reliance on PSYNC case analysis.** (Needs check.) On demotion the
job becomes `OCCURRING_ON_PRIMARY` without cleanup (CMS:1096-1119). The comment assumes the new primary
either is caught up (and fails the job on promotion, sending FINISH) or forces a full sync. Cases to
model: (a) the new primary was already past the import (FINISH success seen) but the demoted node's job
is still open: FINISH reached the new primary before promotion, so the demoted node's PSYNC stream
contains it → OK; (b) new primary partially behind, PSYNC succeeds from an offset before ESTABLISH:
the demoted node has a job the new primary never had. The new primary never sends FINISH; the demoted
node keeps the slot hidden forever (it is a replica, so no cleanup), and a later ESTABLISH for the same
slot replicated to it fails with "Slot is already being imported" (CMS:766-770), so its keys for the new
import are visible and FINISH fails "No such slot migration job". Whether (b) is reachable depends on
whether PSYNC can succeed to an offset **before** what the demoted node applied (normally no: a replica
cannot PSYNC to a primary that is behind it). Worth a model.

**S6. Replica promoted before it learns that T already took over.** (Needs check.) Old T performed the
takeover and broadcast, then crashed before TR received the PONG or the FINISH. TR gets elected and in
`clusterFailoverReplaceYourPrimary` claims only the slots it believes its old primary owned. Promotion
fails the import (`clusterCleanSlotImportsOnPromotion`) and `verifyClusterConfigWithData` deletes keys of
slots it does not own (CL:7672-7700) → the imported keys are deleted. S already deleted its copy after
seeing T's claim. The migrated slots stay assigned to the failed old T in everyone else's view. Data loss
+ slots served by nobody until manual action. Also note T's replicas can be behind T at takeover time
(async replication); the source paused only until **T** caught up, not TR.

**S7. Operator commands not hooked into ASM.** (Confirmed by reading call sites.)
- `CLUSTER DELSLOTS/ADDSLOTS/…RANGE/FLUSHSLOTS` change ownership but call neither ownership hook
  (CL:8930-8977). On S the export continues until `FAILOVER_GRANTED`'s ownership check. On T, ADDSLOTS of an
  importing slot is not noticed until some gossip rebinding.
- `CLUSTER FLUSHSLOT <s>` (cluster.c:1675-1691): deletes keys with `propagate_del=false`. The command is
  keyless, so if it is propagated at all it has slot −1, and `clusterFeedSlotExportJobs` returns at once
  for slot −1 (CMS:1974). On S during export: T keeps the deleted keys. On T during import: importing keys
  are deleted and the import still succeeds with missing data. Needs check of how FLUSHSLOT is propagated
  (command flags WRITE, ALL_DBS).

**S8. AOF rewrite without RDB preamble drops importing state.** (Needs check.) `rewriteAppendOnlyFileRio`
(aof.c:2615-2645) iterates with `kvstoreIteratorInit` **without** `HASHTABLE_ITER_INCLUDE_IMPORTING`, uses
`dbHasNoKeys` (importing keys not counted), and writes no `SYNCSLOTS ESTABLISH`. With
`aof-use-rdb-preamble no`, a rewrite during an import produces a base AOF with neither the imported keys
nor the job. The incremental AOF after it contains the rest of the import and a FINISH for an unknown
job ("No such slot migration job" error reply to the AOF client). On restart the early imported keys are
lost and later ones are visible immediately. With the default RDB preamble, `rdbSaveRio` includes the
opcode and the keys, so this is only for `aof-use-rdb-preamble no`.

**S9. Pause covers the whole node, not the slots.** (Confirmed.) Design doc §3.1 says writes "to the
migrating slots" are paused, but `pauseActions(…, PAUSE_ACTIONS_CLIENT_WRITE_SET)` pauses all client
writes, expiry, eviction and replica-propagation on S (networking.c:7026, server.c:5040). It also pauses
any **import** client running on S (only export clients are exempt), so concurrent imports into S stall
and can time out. For the model: the pause is a node-level boolean with one shared deadline.

**S10. Shared pause across concurrent exports.** (Confirmed.) `pauseActions` keeps the max end per purpose.
`slotExportTryUnpause` unpauses only when **no** job has `mf_end ≠ 0`. `isSlotExportPauseTimedOut` checks
the job's own `mf_end` **or** "purpose not paused". So job B can report "paused" correctly only while the
purpose is still active; job A finishing with `unpauseActions` (via `ExportsOnOwnershipChange`, CMS:2065-2067,
which counts only `mf_end ≠ 0`) cannot unpause while B holds `mf_end`. Looks consistent, but a model with
two exports should check that a grant is never sent while unpaused.

**S11. `clusterSlotFailoverGranted` looks only at the first matching job.** (Confirmed.) It returns on the
first in-progress export whose ranges contain the slot (CMS:1318-1325). I2 makes that job unique, so fine
unless I2 is violated.

**S12. Error replies make migrations fragile.** (Confirmed.) Any error reply produced while executing a
command on an import or export client fails the job (networking.c:1001-1003). Includes ACL failures
(test "Import with default user having no permission", tcl:2800), OOM, script errors.

**S13. FINISH lookup ignores state.** (Confirmed.) `OnFinish` looks up a job by name in any state and
calls `Finish` unless the state already equals the target. A FINISH success for a job a replica already
FAILED (for example by its own FLUSH) moves it to SUCCESS without re-marking keys; harmless for keys
(importing flag is cleared either way), but the final state can flip.

**S14. Cron ACK and timeout use second-resolution `unixtime`.** Liveness `now − last > repl_timeout` (strict)
in seconds. Not a safety issue; for a model, time can be abstract.

**S15. ESTABLISH backfill and proxied bytes.** (Needs check, low risk.) The import client's proxied stream
starts at `repl_applied = 0` of its query buffer. If bytes before ESTABLISH were in the same buffer
(for example AUTH), they would be proxied to TR. S sends AUTH synchronously and waits for the reply before
ESTABLISH (CMS:1568-1622), so in practice ESTABLISH is first.

**S16. `kvstoreSetIsImporting` asserts empty slot.** (Confirmed assert, reachability unclear.) ESTABLISH on T
and ESTABLISH/opcode on TR mark slots importing with `assert(!ht || hashtableSize(ht)==0)` (kvstore.c:955).
T never checks the slot is empty first. Reachable if a primary keeps keys in a slot it does not own
(for example with `CLUSTER_MODULE_FLAG_NO_REDIRECTION`, where dirty-slot deletion is skipped, CL:3572).
Also AOF replay of ESTABLISH after keys for that slot were already loaded.

**S17. Failure on T after S succeeded.** Once T has `SUCCESS`, nothing on T rechecks. If S fails later
(pause timeout) T still owns the slots; this is S1. Conversely, if T fails in `FAILOVER_REQUESTED` (for
example its link drops), S stays in `FAILOVER_PAUSED` only until the pause times out, then FAILED. S never
grants after a T failure because the job is gone with the link.

**S18. Third-node routing during the handover.** Clients get `-MOVED` from S to T only after S rebinds.
While S is paused, writes to the migrating slots on S are blocked (postponed), not redirected. After S
rebinds, `unblockPostponedClients` re-runs them and they get MOVED (test "Blocked clients are sent MOVED
after export completion", tcl:1761). Model: a postponed write must never execute on S after the rebind.

---

## 6. Log lines (exact format strings)

`%s` description = `generateSlotMigrationJobDescription` (CMS:2487-2515):
`{name: %.40s, operation: %s, %s_id: %.40s, slots: %s}` or with `, %s_human_name: %s` before `slots`.
`operation` is `export`/`import`; the id key is `target_node_id` on S and `source_node_id` on T
(`unknown` for tracking jobs). `slots` is `a-b c-d`.

### 6.1 Every state change (best single hook for trace validation)
| CMS line | level | format |
|---|---|---|
| 2520 | NOTICE | `Slot migration %s state transition: %s -> %s` (old, new state strings of §1.2) |
| 2615 | WARNING if failed else NOTICE | `Slot migration %s finished. State: %s, Message: %s` (`none` when no message) |

Every `Upd` logs the first line, including the move into `cleaning-up` and into terminal states.
Tracking jobs created directly in `occurring-on-primary` (CMS:999) and new exports in `connecting`
(CMS:2117) do **not** log a transition; use the creation lines below.

### 6.2 Creation / operator
| line | level | format |
|---|---|---|
| CMS:986 | NOTICE | `New slot import job created: %s.` |
| CMS:1446 | NOTICE | `Slot migration initiated through CLUSTER MIGRATESLOTS command: %s (user request from '%s')` |
| CMS:1502 | NOTICE | `Canceled all in progress slot migrations (user request from '%s')` |

### 6.3 Export side
| line | level | format |
|---|---|---|
| CMS:1522 | WARNING | `Slot migration %s: target node %.40s not found in cluster, aborting connection attempt.` |
| CMS:1529 | NOTICE | `Connecting slot migration %s (ip: %s, port %d)` |
| CMS:2269 | NOTICE | `Slot migration %s connection established.` |
| CMS:1585 | NOTICE | `Successfully authenticated slot migration %s` |
| CMS:2310 | NOTICE | `Slot migration %s waiting before snapshotting due to %s.` (`active child process` / `pending writes in output buffer` / `pending IO operations`) |
| CMS:2322 | NOTICE | `Beginning snapshot of slot migration %s.` |
| CMS:2326 | WARNING | `Slot migration %s failed to start slot snapshot` |
| CMS:1891 | WARNING | `Can't begin slot migration snapshot in background: fork: %s` |
| CMS:1902 | NOTICE | `Started child process %ld for slot migration %s` |
| CMS:1917 | NOTICE | `Background SLOT MIGRATION transfer terminated with success` |
| CMS:1919 | WARNING | `Background SLOT MIGRATION transfer error` |
| CMS:1921 | WARNING | `Background SLOT MIGRATION transfer terminated by signal %d` |
| CMS:1948 | WARNING | `Child process failed to snapshot slot migration %s` |
| CMS:1824 | NOTICE | `Slot migration child %ld is already exiting, not killing.` |
| CMS:1828 | NOTICE | `Killing running slot migration child: %ld` |
| CMS:1673 | NOTICE | `Slot migration %s snapshot finished, starting streaming.` |
| CMS:1711 | WARNING | `Received CLUSTER SYNCSLOTS REQUEST-PAUSE for slot migration %s, but the client was not streaming incremental updates. Failing migration.` |
| CMS:1689 | NOTICE | `Pausing writes (remaining_repl_size is %lld) to allow slot migration %s to finalize failover.` |
| CMS:1745 | WARNING | `Received CLUSTER SYNCSLOTS REQUEST-FAILOVER for slot migration %s, but the client was not in the paused state. Failing migration.` |
| CMS:1757 | WARNING | `Received CLUSTER SYNCSLOTS REQUEST-FAILOVER on slot migration %s, but we are not paused. Denying failover.` |
| CMS:2348 | WARNING | `Slot migration %s timed out during slot failover.` |
| CMS:2374 | WARNING | `Write loss risk! During slot migration %s, new owner did not broadcast ownership before we unpaused ourselves. Any writes we have recorded since unpausing may be lost!` |
| CMS:2029 | NOTICE | `Slot migration %s slots are now owned by target node.` |
| CMS:2036 | WARNING | `Slot migration %s contains slots that are no longer all owned by myself` |
| replication.c:2398 | WARNING | `Slot migration, read error sending snapshot to target: %s` |
| replication.c:2421 | WARNING | `Slot migration transfer, write error sending DB to target: %s` |
| networking.c:2264 | NOTICE | `Slot migration target dropped, killing fork child.` |
| server.c:5311 | WARNING | `There is a slot migration child. Killing it!` |

### 6.4 Import side
| line | level | format |
|---|---|---|
| CMS:1014 | WARNING | `Failed to upgrade priority for slot migration connection %d` |
| CMS:821 | WARNING | `Received CLUSTER SYNCSLOTS SNAPSHOT-EOF from slot migration %s, but not currently loading an AOF snapshot. Failing migration.` |
| CMS:830 | NOTICE | `Slot migration %s successfully received slot snapshot. Beginning incremental stream...` |
| CMS:849 | WARNING | `Received unexpected CLUSTER SYNCSLOTS PAUSED from slot migration %s, . Failing migration.` |
| CMS:872 | WARNING | `Received CLUSTER SYNCSLOTS FAILOVER-GRANTED from slot migration %s, but we never sent a failover request. Failing migration.` |
| CL:2690 | NOTICE | `New configEpoch set to %llu` (epoch bump at takeover) |
| CMS:2231 | NOTICE | `Slot migration %s completed successfully. This node is now the owner of the slots` |
| CMS:2239 | NOTICE | `Cleaning up slot migration %s after %s` |
| CMS:2576 | WARNING | `Slot migration %s failed due to OOM` |
| CMS:1221 | NOTICE | `Cleaning slot migration log in anticipation of a load operation.` |
| CMS:529 | WARNING | `Can't store slot migrations in RDB version %d` |
| CMS:552 | WARNING | `Invalid slot import job name length in RDB` |
| CMS:562 | WARNING | `Invalid slot import range in RDB: start=%llu end=%llu` |
| rdb.c:1878 | NOTICE | `Falling back to fork-based save: a slot import is in progress` |

### 6.5 Both sides
| line | level | format |
|---|---|---|
| CMS:2546 | NOTICE | `Slot migration %s connection lost` |
| CMS:2786 | WARNING | `Timing out slot migration %s after not receiving ack for too long` |
| CMS:2905 | WARNING | `Received unknown SYNCSLOTS subcommand from slot migration %s. Failing the migration.` |

### 6.6 Topology lines around the handover (cluster_legacy.c)
| line | format |
|---|---|
| CL:4817 | `Mismatch in topology information for sender node %.40s (%s) in shard %.40s` (before `clusterUpdateSlotsConfigWith`) |
| CL:3323 | `Slot range [%d, %d] is migrated from node %.40s (%s) in shard %.40s to node %.40s (%s) in shard %.40s.` (from `clusterLogSlotRangeMigration`, one line per rebound range) |
| CL:3625 | `My last slot was migrated to node %.40s (%s) in shard %.40s. I am now an empty primary.` |
| CL:3609 | `Configuration change detected. Reconfiguring myself as a replica of node %.40s (%s) in shard %.40s` |
| CL:3657 | `Deleting keys in dirty slot %d on node %.40s (%s) in shard %.40s` |
| CL:4854 | `Node %.40s (%s) has old slots configuration, sending an UPDATE message about %.40s (%s)` (VERBOSE) |
| CL:7694 | `I am importing keys from node ... Deleting keys in the slot` / CL:7690 `I have keys for slot %d, but the slot is assigned to another node. Deleting keys in the slot.` |

Status messages (`message` field of GETSLOTMIGRATIONS, and `MESSAGE` in FINISH) are listed with each
`Finish` call in §2; they are a second, more stable trace channel.

---

## 7. Behaviour pinned by tests (tests/unit/cluster/cluster-migrateslots.tcl)

- Mutual exclusion with legacy SETSLOT migration (tcl:533).
- `CANCELSLOTMIGRATIONS` cancels exports; target ends `failed` (tcl:573, 1653).
- Keys hidden on target primary and replicas: DBSIZE, KEYS, SCAN, RANDOMKEY, eviction, active expiry (tcl:985-1105).
- Simultaneous imports to one node and exports from one node are supported (tcl:1109, 1158).
- Partial data removed on cancel / failure; OOM on target fails it (tcl:1381, 1429).
- Full sync of TR during import keeps the import (RDB opcode) (tcl:1467).
- TR failover during import: both ends `failed`, keys gone on target shard, source untouched, no replication desync (tcl:1497, 2839).
- Source shard failover during export: both `failed` with either of two messages depending on event order (tcl:1542).
- A third node taking a slot with BUMPEPOCH + SETSLOT fails the job on both ends (tcl:1588).
- Pause timeout in `failover-granted` → source `failed` "Unpaused before migration completed", target "Connection lost to source", node unpaused (tcl:1623).
- In `failover-granted`, S rejects a lower-epoch claim from a non-target and accepts the target's claim even when S's epoch is higher (tcl:1680).
- Postponed writes get MOVED after export completion (tcl:1761).
- Invalid SYNCSLOTS sequences fail the job (tcl:1812-1913).
- FLUSH on target or source fails the job (tcl:1914, 1954).
- Hung peer → timeout after repl-timeout on the other side (tcl:1991, 2028); long snapshot does not time out (tcl:2519).
- Restart matrix: target primary / source primary → failure; target replica / source replica → success; with and without SAVE (tcl:2574-2735).
- AOF: imports persisted through AOF, many migrations stay consistent (tcl:2959, 3025, 3056).
- `slot-migration-max-failover-repl-bytes` −1 disables the drain wait (tcl:3146).
- Evictions and writes in other DBs on the target during import are replicated to the right DB (tcl:3259-3418).
- Swapdb full sync during import, then FINISH from primary is taken (tcl:3419).
- Forkless BGSAVE/sync fall back to fork during import (tcl:3456, 3470).

---

## 8. Suggested model shape (for the spec author)

- Per node: `role`, `slots` view (owner + epoch per node), `configEpoch`, `currentEpoch`,
  `paused` (bool + deadline), `jobs[name] = {type, state, ranges, mf_end, tracking}`, data per slot
  `{keys, importing}`.
- Channels: one FIFO per job S→T (data + control) and T→S (control), one FIFO primary→replica
  (replication stream including proxied import bytes and FINISH), unordered lossy gossip carrying
  `(sender, epoch, slot bitmap)`.
- Actions from §2: MigrateSlots, ExportConnect/Handshake (can collapse to one step), Snapshot,
  ClientWrite(S, slot), Feed, RequestPause, TryPause, Paused, RequestFailover, Grant, Takeover,
  GossipDeliver, ExportsOnOwnershipChange, PauseTimeout, Cancel, LinkDrop, Crash/Restart (losing
  export jobs and pause, keeping nodes.conf as last saved, AOF/RDB), Failover in either shard,
  Flush, Finish/Cleanup, FINISH replication.
- Separate "in-memory ownership" from "persisted nodes.conf" to explore S3.
- Properties: I3, I5, I8 (expected to fail under S1/S4 unless timing is constrained),
  I12, no slot ends up with keys on zero nodes after a completed success (S2, S3, S6), every
  replica tracking job is eventually finished (S5).
