package com.servpp.agreecache.store;

import com.servpp.agreecache.api.ICacheData;
import com.servpp.agreecache.center.IPhysicalCenter;
import com.servpp.agreecache.center.KeyRecord;
import com.servpp.agreecache.center.Phase;

import java.time.Duration;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongSupplier;

/**
 * In-memory center store. The protocol metadata (phase, epoch, ticket, members, acks) always lives in
 * a map that never evicts; subclasses only decide where the cached <em>values</em> live, and may evict them.
 * Every operation is atomic per key (it synchronizes on that key's metadata object).
 */
public abstract class AbstractPhysicalCenter implements IPhysicalCenter {
    private static final class Meta {
        Phase phase = Phase.DIRTY;
        long epoch = 1;
        long ticket = 0;
        long cycle = 0;
        long claimUntil = 0;      // store-clock nanos; 0 = no claim
        final Set<String> members = new HashSet<>();
        final Set<String> acks = new HashSet<>();
    }

    private final ConcurrentHashMap<String, Meta> metas = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Long> leases = new ConcurrentHashMap<>();
    private volatile long leaseNanos = 0;       // lease + margin; 0 = leases disabled
    private volatile LongSupplier clock = System::nanoTime;

    /**
     * Enable lease based failure detection: a member whose last renewal is older than
     * {@code lease + margin} no longer blocks a flip. {@code margin} (epsilon) must cover the clock drift
     * between a client and this store over one lease period, plus scheduling slack. Leases off by default.
     */
    public AbstractPhysicalCenter setLease(Duration lease, Duration margin) {
        this.leaseNanos = lease.toNanos() + margin.toNanos();
        return this;
    }

    /** Replace the store's clock (tests). Must be monotonic, in nanoseconds. */
    public AbstractPhysicalCenter setClock(LongSupplier clock) {
        this.clock = clock;
        return this;
    }

    private boolean leaseExpired(String member) {
        if (leaseNanos == 0) {
            return false;
        }
        Long last = leases.get(member);
        return last != null && clock.getAsLong() - last > leaseNanos;
    }


    /** Read the value of {@code key}, or null if none (or evicted). */
    protected abstract ICacheData loadValue(String key);

    protected abstract void storeValue(String key, ICacheData data);

    protected abstract void removeValue(String key);

    private Meta meta(String key) {
        return metas.computeIfAbsent(key, k -> new Meta());
    }

    private KeyRecord snapshot(String key, Meta m) {
        ICacheData data = m.phase == Phase.DIRTY ? null : loadValue(key);
        return new KeyRecord(m.phase, m.epoch, data, m.ticket, m.cycle);
    }

    @Override
    public KeyRecord read(String key) {
        Meta m = meta(key);
        synchronized (m) {
            return snapshot(key, m);
        }
    }

    @Override
    public void register(String client, String key) {
        Meta m = meta(key);
        synchronized (m) {
            m.members.add(client);
            m.acks.remove(client);          // a (re-)registered incarnation has not acknowledged anything yet
            leases.put(client, clock.getAsLong());
        }
    }

    @Override
    public void renewLease(String client) {
        leases.put(client, clock.getAsLong());
    }

    @Override
    public Set<String> unregister(String client) {
        leases.remove(client);
        Set<String> keys = new HashSet<>();
        metas.forEach((key, m) -> {
            synchronized (m) {
                if (m.members.remove(client)) {
                    m.acks.remove(client);
                    keys.add(key);
                }
            }
        });
        return keys;
    }

    @Override
    public BeginResult beginCycle(String key) {
        Meta m = meta(key);
        synchronized (m) {
            Outcome o;
            switch (m.phase) {
                case VALID -> {
                    m.phase = Phase.PREPARING;
                    m.cycle++;
                    m.acks.clear();
                    o = Outcome.STARTED;
                }
                case PREPARING -> o = Outcome.COALESCED;
                default -> {
                    m.ticket++;
                    m.claimUntil = 0;
                    o = Outcome.INVALIDATED_DIRTY;
                }
            }
            return new BeginResult(o, snapshot(key, m));
        }
    }

    @Override
    public void ack(String key, long cycle, String client) {
        Meta m = meta(key);
        synchronized (m) {
            if (m.phase == Phase.PREPARING && m.cycle == cycle && m.members.contains(client)) {
                m.acks.add(client);
            } else if (m.cycle == cycle && m.members.contains(client)) {
                m.acks.add(client);         // late ack after a forced flip: remember it so redelivery stops
            }
        }
    }

    @Override
    public Set<String> pendingAcks(String key, long cycle) {
        Meta m = meta(key);
        synchronized (m) {
            if (m.cycle != cycle) {
                return Set.of();
            }
            Set<String> pending = new HashSet<>(m.members);
            pending.removeAll(m.acks);
            return pending;
        }
    }

    @Override
    public long flip(String key, long cycle, boolean force) {
        Meta m = meta(key);
        synchronized (m) {
            if (m.phase != Phase.PREPARING || m.cycle != cycle) {
                return 0;
            }
            if (!force) {
                for (String member : m.members) {
                    if (!m.acks.contains(member) && !leaseExpired(member)) {
                        return 0;
                    }
                }
            }
            m.phase = Phase.DIRTY;
            m.claimUntil = 0;
            m.epoch++;
            m.ticket++;
            removeValue(key);
            return m.epoch;
        }
    }

    @Override
    public ClaimResult claimLoad(String key, Duration claimFor) {
        Meta m = meta(key);
        synchronized (m) {
            boolean granted = false;
            long now = clock.getAsLong();
            if (m.phase == Phase.DIRTY && (m.claimUntil == 0 || now - m.claimUntil >= 0)) {
                m.claimUntil = now + Math.max(1, claimFor.toNanos());
                granted = true;
            }
            return new ClaimResult(granted, snapshot(key, m));
        }
    }

    @Override
    public PutResult put(String key, long ticket, ICacheData data) {
        Meta m = meta(key);
        synchronized (m) {
            boolean ok = m.phase == Phase.DIRTY && m.ticket == ticket;
            if (ok) {
                m.phase = Phase.VALID;
                storeValue(key, data);
            }
            return new PutResult(ok, snapshot(key, m));
        }
    }
}
