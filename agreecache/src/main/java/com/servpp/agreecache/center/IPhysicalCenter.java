package com.servpp.agreecache.center;

import com.servpp.agreecache.api.ICacheData;

import java.time.Duration;
import java.util.Set;

/**
 * The physical store behind a center (SPI). Every method must be atomic with respect to the same
 * key and linearizable across all centers sharing the store. The in-memory implementations use a
 * lock per key; the Valkey implementation uses Lua scripts.
 */
public interface IPhysicalCenter {
    /** Current state; a never-seen key is DIRTY at epoch 1 with ticket 0. */
    KeyRecord read(String key);

    /** Add {@code client} to the members of {@code key}. Also counts as a lease renewal of {@code client}. */
    void register(String client, String key);

    /**
     * Record that {@code client} renewed its membership lease now (the store's clock). Called when the
     * client's renewal request has been received; the client assumes its lease runs from the moment
     * it <em>sent</em> the request, which is never later than this.
     */
    void renewLease(String client);

    /** Remove {@code client} from every key; returns the keys it was a member of. */
    Set<String> unregister(String client);

    enum Outcome {
        /** VALID -&gt; PREPARING: a new cycle was started. */
        STARTED,
        /** Already PREPARING: the running cycle will cover this change. */
        COALESCED,
        /** DIRTY: nobody holds the new epoch yet; the ticket was bumped so in-flight reloads are rejected. */
        INVALIDATED_DIRTY
    }

    record BeginResult(Outcome outcome, KeyRecord record) {
    }

    /** React to a change reported by the source. */
    BeginResult beginCycle(String key);

    /** Record an acknowledgement for {@code cycle} (ignored if the cycle is no longer current). */
    void ack(String key, long cycle, String client);

    /** Members that have not acknowledged {@code cycle}; empty if the cycle is not current. */
    Set<String> pendingAcks(String key, long cycle);

    /**
     * PREPARING(cycle) -&gt; DIRTY(epoch+1) if every member acknowledged, or unconditionally if
     * {@code force}. Returns the new epoch, or 0 if nothing was flipped.
     *
     * <p>With leases enabled, a member that did not acknowledge counts as acknowledged if its lease
     * (plus the safety margin) has expired on the store's clock: it is then guaranteed to have stopped serving.
     */
    long flip(String key, long cycle, boolean force);

    record ClaimResult(boolean granted, KeyRecord record) {
    }

    /**
     * DIRTY only: hand out the right to reload for this epoch to the first asker. The claim lasts
     * {@code claimFor}; after that the next asker is granted it (fallback if the claimant died or is slow).
     * Not DIRTY, or already claimed: {@code granted} is false.
     */
    ClaimResult claimLoad(String key, Duration claimFor);

    record PutResult(boolean accepted, KeyRecord record) {
    }

    /** DIRTY(ticket) -&gt; VALID with {@code data}. Rejected if the ticket is stale or the key is not DIRTY. */
    PutResult put(String key, long ticket, ICacheData data);
}
