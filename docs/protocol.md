# agreecache protocol

This document specifies the protocol implemented by `com.servpp.agreecache` and the property it guarantees.
Where it says "the test", it means the code in `agreecache/src/test`.

## 1. Roles

| Role | Class (default impl.) | Job |
|------|-----------------------|-----|
| Source | `ISource` | Owns the data. After committing a change it reports the key to the center. |
| Center | `DefaultCenter` + `IPhysicalCenter` | Per key: epoch, state, members, acknowledgements, the current value. Runs agreement cycles. |
| Client | `ClientCache` + `IPhysicalCache` | Serves reads from a local copy; takes part in agreement. |

The physical stores (`IPhysicalCenter`, `IPhysicalCache`) are SPIs: in-memory map, Caffeine, and Valkey
(`agreecache-valkey`) are provided.

## 2. Vocabulary

* **epoch**: a per-key integer that names a version of the cached value cluster-wide. It starts at 1 and
  grows by exactly 1 per agreement cycle. All clients that observe epoch *e* observe the same value.
* **member**: a client that registered for a key (it registers on its first read of that key) and has not
  been unregistered.
* **agreement moment** *T(e)*: the instant at which the center atomically changes key K from PREPARING(e-1)
  to DIRTY(e). From *T(e)* on, epoch *e* is the visible version of K (it has no value yet; the first reload creates it).
* **lease**: an optional membership lease of duration L that every client holds and renews by heartbeat (section 6a).
* **read**: one call of `get` / `getAndPutIfDirty` on a client, with a start and an end time.

## 3. States per key on the center

```
            beginCycle (source change)           flip (all members acked, or forced)
  VALID(e) ---------------------------> PREPARING(e) ---------------------------------> DIRTY(e+1)
     ^                                      |  ^ source change: coalesced (no-op)              |
     |                                      +--+                                              | source change:
     |                                                                                         | ticket++ (no cycle)
     +----------------------------- put(ticket) accepted <------------------------------------+
```

| State | Epoch | Value | Meaning |
|-------|-------|-------|---------|
| `DIRTY(e)` | e | none | Initial state of every key (e = 1). Epoch *e* is visible but nobody has loaded it. A client that sees it loads from the source and `put`s. |
| `VALID(e)` | e | present | Normal state. `get` returns the value. |
| `PREPARING(e)` | e | present | A change was reported. The *old* epoch *e* and its value remain the visible version while acknowledgements are collected. |

Fields (see `KeyRecord`): `phase`, `epoch`, `ticket` (reload token), `cycle` (id of the latest cycle), `data`.
Members and the acknowledgement set of the current cycle are kept next to it.

Transitions (each one is atomic in the store; `StoreTransitionTest` has one test per row):

| # | From | Event | To | Notes |
|---|------|-------|----|-------|
| 1 | DIRTY(e), ticket t | `put(t, data)` | VALID(e) | First reload wins. |
| 2 | DIRTY(e), ticket t | `put(t' != t, data)` | unchanged | Rejected; caller gets the current state and retries or adopts. |
| 3 | VALID(e) | `beginCycle` | PREPARING(e), cycle++, acks cleared | A cycle is started. |
| 4 | PREPARING(e) | `beginCycle` | unchanged | Coalesced into the running cycle. Correct because the reload that follows the flip reads the source after this change was committed. |
| 5 | PREPARING(e), cycle c | `ack(c, client)` | acks += client | Ignored for non-members and for old cycles. |
| 6 | PREPARING(e), cycle c | `flip(c)` with members subset of acks | DIRTY(e+1), ticket++ | **The agreement moment.** The value is dropped. |
| 7 | PREPARING(e), cycle c | `flip(c, force)` | DIRTY(e+1), ticket++ | AVAILABILITY_FIRST after `agreeTimeout`. |
| 8 | DIRTY(e) | `beginCycle` | DIRTY(e), ticket++ | Nobody has epoch *e* yet, so no agreement is needed, but a reload that already read the source must not be accepted (its data may predate the change). |
| 9 | any | `register(client, key)` | members += client, its ack cleared | A member that joins mid-cycle must acknowledge too. |
| 11 | DIRTY(e), no active claim | `claimLoad` | DIRTY(e), claim until now+C | The first asker of a dirty key is told to reload (`canPut`); others are told to wait. A claim older than C is handed to the next asker. Cleared by flips and by transition 8. |
| 12 | PREPARING(e), cycle c | `flip(c)` with every non-acked member's lease expired | DIRTY(e+1), ticket++ | Lease-based flip (section 6a). Same effect as 6. |
| 10 | any | `unregister(client)` | client removed from members and acks | May complete a cycle (the last missing ack is gone). |

If a center store evicts a value of a VALID key (Caffeine store), the center treats that as a source change
(transition 3). Re-loading at the same epoch could give a value different from the one clients already hold.

## 4. States per key on the client

The client keeps, per key, `pendingFrom` (highest `fromEpoch` seen in a PREPARE_DIRTY, initially -1) and
optionally a local copy tagged with its epoch.

| Client state | Condition | Read behaviour |
|--------------|-----------|----------------|
| NO_COPY | no local copy | Ask the center (`get`); if it has a value, store it with its epoch; if the center is DIRTY, load from the source and `put`, then adopt **the center's answer** (which may be another client's value). |
| COPY_CLEAN | copy epoch *c* > `pendingFrom` | Serve from memory. One map lookup and one volatile read; no network. |
| COPY_PENDING | copy epoch *c* <= `pendingFrom` | Ask the center for `agreedEpoch` on every read. If `agreedEpoch` > *c*, drop the copy (go to NO_COPY). Otherwise serve the old copy. |

With a lease, a copy is additionally tagged with the *lease generation* it was obtained under, and is served only
while that generation is current **and** the lease is valid on the client's monotonic clock (section 6a).

PREPARE_DIRTY(key, fromEpoch) handling: `pendingFrom = max(pendingFrom, fromEpoch)`, then acknowledge.
This is idempotent, never fails and never needs a value to exist: a client with no copy still records it,
so a copy it loads later from the center (at epoch fromEpoch, served while PREPARING) is immediately COPY_PENDING.

Using an epoch (not a boolean "agreement reached") matters: a client that acknowledged one cycle and did not
read for a long time must still treat its copy as outdated while the *next* cycle is pending.

## 5. Messages

| Message | Direction | Content | Notes |
|---------|-----------|---------|-------|
| RENEW_LEASE | client to center | name | Synchronous: returns once the center has recorded it. The client takes the send time before sending. |
| REGISTER / UNREGISTER | client to center | name, key | Registering again under the same name replaces the previous incarnation (a restarted client starts with an empty cache). |
| GET | client to center | key | Reply: epoch, value or none, reload ticket, `canPut`. Never waits for an agreement. |
| PUT | client to center | key, ticket, value | Reply: state after the call (the accepted value, or what is there instead). |
| AGREED_EPOCH | client to center | key | Newest epoch for which agreement was reached. |
| CHANGED | source to center | key | `onCacheChanged`; returns a future completed at the agreement moment. |
| PREPARE_DIRTY | center to client | key, fromEpoch | Delivery is retried until acknowledged. |
| ACK | client to center | (completion of the PREPARE_DIRTY future) | Sent only after `pendingFrom` has been updated. |

In-process, PREPARE_DIRTY/ACK are `IVirtualClient.prepareDirty(key, fromEpoch)` returning a `CompletableFuture`.
With `agreecache-valkey` they are pub/sub messages (fire and forget; safe because both are idempotent and retried).

## 6. Timeouts and retries

No thread blocks waiting for acknowledgements. A scheduler drives each cycle.

| Setting (`DefaultCenter`) | Default | Meaning |
|---------------------------|---------|---------|
| `retryInterval` | 200 ms | PREPARE_DIRTY is re-sent to every member that has not acknowledged, every `retryInterval`. Lost, failed or late messages are handled by this alone. |
| `mode` | CONSISTENCY_FIRST | See below. |
| `agreeTimeout` | 5 s | AVAILABILITY_FIRST only: after this long the cycle is forced to flip. |
| `lateRetries` | 20 | AVAILABILITY_FIRST only: after a forced flip, how many more rounds of re-sending to non-acknowledged members. |
| `loadClaim` | 2 s | Reload claim per DIRTY key: one client loads, the others poll. After this long without a `put`, the next asker gets the claim. `Duration.ZERO` disables it. |
| `ClientCache.setLease(L)` / store `setLease(L, margin)` | off | See section 6a. |
| `ClientCache.loadTimeout` | 10 s | How long a read may wait for the center to be ready to accept a reload (only happens when the center has no value while PREPARING). |

### CONSISTENCY_FIRST (default)

The key flips only when **every member has acknowledged** (or has been unregistered). Re-sending never stops.
A member that never answers (crashed, partitioned) **stalls the switch of that key**: the old version keeps
being served, consistently, until the member answers or somebody calls `unregisterClient(name)` (a failure
detector or an operator). Further source changes during the stall are coalesced and are not lost.
Safety does not depend on any clock.

### AVAILABILITY_FIRST

The key flips after `agreeTimeout` whatever happened. A member that had not acknowledged by then may keep
serving the old version after the agreement moment until a (late) PREPARE_DIRTY reaches it.

## 7. The guarantee

Let *T(e)* be the agreement moment of epoch *e* of key K. Assume CONSISTENCY_FIRST and, **either** (a) leases are on
and clock drift is within `epsilon` (section 6a), **or** (b) `unregisterClient` is only ever called for clients that
have stopped serving (stopped or dead; fail-stop). Without leases, (b) is the only way to unblock a dead member.

**G1 (switch).** Every read of K that **starts after T(e)** returns epoch >= e, on every client.

**G2 (no stale read after a newer read).** If a read of K ends before another read of K starts (on any two
clients), the later one returns an epoch >= the earlier one. Together with G1: no client observes the new
version while another client can still observe the old one after agreement. A read that overlaps T(e) may
return either side.

**G3 (single value per epoch).** All reads that return epoch *e* return the same value. Whoever's `put` wins
is the value; losers adopt it instead of using their own load.

**G4 (no lost update).** The value of epoch *e* is read from the source after T(e), hence reflects every change
committed before T(e); a change reported while the key is DIRTY invalidates reloads that started earlier.
After the last change and a quiet period every client observes it (liveness needs the members to answer).

**Proof sketch of G1.** A cycle may flip only if every member's ack is in the store, or (leases) its lease has run out, in which case it is
not serving (section 6a). A member acks only after
it stored `pendingFrom >= e-1` for K (the ack is the completion of a future that is completed after that store).
After that, any read on that member either sees a copy with epoch > `pendingFrom` (a copy it obtained from
the center after the flip: epoch >= e) or goes to the COPY_PENDING path, where `agreedEpoch >= e` (the flip has
happened) drops the old copy. A read that starts after T(e) executes its `pendingFrom` read after the ack, which
precedes T(e). A member that registers after the cycle started is added to the members atomically with the
registration, so it must acknowledge as well (transition 9); one that registers after T(e) cannot receive epoch
< e from the center. G2 follows: a read that returned epoch *e* got it from the center or from a local copy that
came from the center, after T(e).

The tests check these properties on recorded histories (section 9).

## 8. What is NOT guaranteed

* **AVAILABILITY_FIRST with a slow, partitioned or dead client:** G1 and G2 can be violated for that client until
  PREPARE_DIRTY reaches it. If it never does, forever. (Test `availabilityFirstUnderPartitionDoesNotGuaranteeConsistency`
  shows violations.)
* **Unregistering a live client** (a failure detector with false positives) has the same effect as above.
  CONSISTENCY_FIRST trades availability of the *switch* for this safety; it is not a lease-based design.
* **Network partition between the center and a member in CONSISTENCY_FIRST:** without leases the key cannot
  switch (it stalls) until the partition heals or the member is unregistered; the old version stays visible
  everywhere (not stale: the switch did not happen yet). With leases the key switches after `L + epsilon` and the
  partitioned client, unable to renew, stops serving at its lease end: it is unavailable, not inconsistent.
* **Unbounded clock drift** (leases): see section 6a. A frozen or runaway-slow monotonic clock breaks G1.
* **A paused process** (GC stall, VM freeze) that stalls *between* its lease check and returning the value returns a
  value that was current when the read began: allowed, because the read overlaps the flip. The next read finds
  the lease lapsed.
* **Overlapping reads:** a read concurrent with T(e) may return either epoch.
* **More than one key:** each key has its own epoch and agreement moment. There is no atomic switch across keys.
  Put values that must switch together (a rate table) in **one key**.
* **Uncommitted or unreported changes:** the source must commit before it reports. A change that is never
  reported is never propagated, and a reload may read a change that has not been reported yet (the epoch
  still names one value for everybody).
* **Center restarts with an in-memory store** forget membership; clients keep serving their copies without being
  flagged. Restart clients too, or use the Valkey store, which keeps membership and state in the server (its
  durability is the server's persistence/replication settings).
* **Valkey store and leases:** the lease table is one Valkey key, so the Valkey store needs a single (non-cluster) deployment; per-key state is cluster-slot-safe.
* **Coordinator failover:** a cycle is driven by the `DefaultCenter` instance that started it. With a shared
  store another instance can take over with `DefaultCenter.resume(key)`; nothing detects the failure for you.
* **Reload stampede (reduced, not eliminated):** reads of one missing key in a client are single-flight, and the center
  hands the reload to one client per epoch (`loadClaim`); the others poll the center every 2 ms. If the claimant is
  slow or dead, after `loadClaim` the next asker also loads, so the source may see a few concurrent loads. Waiting
  readers see added latency of up to one load.
* **Values are immutable** by contract; mutating a returned value is outside the guarantee.
* **Performance under agreement:** while a cycle is pending, each read on a COPY_PENDING client asks the
  center (an in-process call, or a Valkey round trip).

## 9. How the property is tested

* `StoreTransitionTest`: one test per transition of section 3.
* `CenterTest`, `ClientCacheTest`: agreement rules, retries, re-registration, late joiners, every bug
  regression, eviction.
* `ConsistencyRandomizedTest` with `ConsistencyHarness`: N clients read, a source mutates versions, PREPARE_DIRTY
  is delayed, lost or fails, clients crash and restart with empty caches. Every read is recorded as
  (key, start, end, epoch, version), with start/end conservative (taken outside the call). The checker verifies:
  (1) no read returns an older epoch than one that completed before it started (real-time order, G2);
  (2) one value per epoch (G3); (3) no read that starts after a recorded agreement moment returns an older
  epoch (G1); (4) the value of epoch *e+1* is at least as new as the source was when cycle *e* started (G4);
  (5) after quiescence every client reads at least the last reported change.
  Fault injection: delayed, lost and failing PREPARE_DIRTY; crashes with restart on an empty cache; GC-style pauses (the
  node's reads, heartbeat and message handling stall while its clock runs); transient full partitions (no center
  calls, no messages); and, in the lease runs, no manual unregister at all. Negative controls prove the
  checker bites: a client that acknowledges without remembering is caught, AVAILABILITY_FIRST under
  partition is shown to violate the property, and clients with a frozen clock (serving past their lease)
  are caught. `LeaseTest` and `ClaimTest` cover leases and claims with a fake clock.
