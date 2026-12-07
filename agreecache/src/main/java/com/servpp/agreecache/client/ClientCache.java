package com.servpp.agreecache.client;

import com.servpp.agreecache.api.CenterReply;
import com.servpp.agreecache.api.ICacheData;
import com.servpp.agreecache.api.ICompositeKey;
import com.servpp.agreecache.api.IVirtualCenterInClient;
import com.servpp.agreecache.api.IVirtualClient;
import com.servpp.agreecache.util.ILogable;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.LongSupplier;

/**
 * Client side of the protocol.
 *
 * <p>Per key the client remembers {@code pendingFrom}, the highest epoch a PREPARE_DIRTY was received
 * for. A cached copy of epoch E is served from memory only while {@code pendingFrom < E}; otherwise
 * the client asks the center for the agreed epoch on every read and drops the copy as soon as it is
 * behind. A hit on a key without a pending agreement costs one map lookup and one volatile read
 * (plus one monotonic clock read if a lease is configured).
 *
 * <p><b>Lease.</b> With {@link #setLease} the client holds a membership lease of duration L that it
 * renews by heartbeat ({@link #start()}). While the lease is not valid (by this client's own monotonic
 * clock) it serves nothing from memory: copies obtained under an earlier lease generation are discarded
 * and it goes to the center. That is what allows the center to flip without this client's
 * acknowledgement once L plus a safety margin has passed since the last renewal.
 *
 * <p>Concurrent reads of the same missing key in this client are single-flight: one thread loads, the others wait
 * on the key lock and then find the value.
 */
public class ClientCache implements ICache, IVirtualClient, ILogable, AutoCloseable {
    /** The physical cache stores the epoch (and the lease generation it was obtained under) next to the value. */
    private record Entry(long epoch, long gen, ICacheData data) implements ICacheData {
        @Override
        public Object getValue() {
            return data.getValue();
        }
    }

    private static final class KeyState {
        final ReentrantLock lock = new ReentrantLock();
        final AtomicLong pendingFrom = new AtomicLong(-1);
        volatile boolean registered;
    }

    private final IPhysicalCache physical;
    private final ConcurrentHashMap<String, KeyState> states = new ConcurrentHashMap<>();
    private volatile IClient client;
    private volatile Duration loadTimeout = Duration.ofSeconds(10);

    // lease state
    private volatile long leaseNanos = 0;                       // 0 = no lease
    private volatile LongSupplier clock = System::nanoTime;
    private volatile long validUntil;                           // clock value; valid while clock() - validUntil < 0
    private volatile long generation;                           // bumped whenever a lease lapses
    private final Object leaseLock = new Object();
    private ScheduledExecutorService heartbeat;

    public ClientCache(IPhysicalCache physical) {
        this.physical = physical;
    }

    public ClientCache setClient(IClient client) {
        this.client = client;
        return this;
    }

    /** How long {@link #getAndPutIfDirty} may wait for the center to be ready to accept a reload. */
    public ClientCache setLoadTimeout(Duration loadTimeout) {
        this.loadTimeout = loadTimeout;
        return this;
    }

    /**
     * Enable the membership lease. {@code lease} must be the same value the center store was configured
     * with. Call {@link #start()} afterwards to run the heartbeat.
     */
    public ClientCache setLease(Duration lease) {
        this.leaseNanos = lease.toNanos();
        this.validUntil = clock.getAsLong();                    // not valid until the first renewal
        return this;
    }

    /** Replace the monotonic clock (tests, fault injection). The lease argument assumes its drift is within the center's margin. */
    public ClientCache setClock(LongSupplier clock) {
        this.clock = clock;
        this.validUntil = clock.getAsLong();
        return this;
    }

    /** Start the lease heartbeat (every lease/3). No-op without a lease. */
    public synchronized ClientCache start() {
        if (leaseNanos > 0 && heartbeat == null) {
            heartbeat = Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "agreecache-heartbeat-" + client.getName());
                t.setDaemon(true);
                return t;
            });
            long period = Math.max(1, leaseNanos / 3);
            heartbeat.scheduleWithFixedDelay(() -> {
                try {
                    renew();
                } catch (Throwable t) {
                    getLogger().debug("lease renewal failed: {}", t.toString());
                }
            }, 0, period, TimeUnit.NANOSECONDS);
        }
        return this;
    }

    @Override
    public synchronized void close() {
        if (heartbeat != null) {
            heartbeat.shutdownNow();
            heartbeat = null;
        }
    }

    @Override
    public IClient getClient() {
        return client;
    }

    @Override
    public IPhysicalCache getPhysicalCache() {
        return physical;
    }

    @Override
    public String getName() {
        return client.getName();
    }

    // ------------------------------------------------------------------ lease

    private boolean leaseValid() {
        return clock.getAsLong() - validUntil < 0;
    }

    /**
     * Ask the center to renew the lease. The lease then runs from the moment the request was sent
     * (taken before sending, so never later than the center's record of it).
     */
    private void renew() {
        long sentAt = clock.getAsLong();
        client.getClientRegister().renewLease(client.getName());
        synchronized (leaseLock) {
            if (!leaseValid()) {
                generation++;                                   // the old lease lapsed: nothing obtained under it may be served again
            }
            long until = sentAt + leaseNanos;
            if (until - validUntil > 0) {
                validUntil = until;
            }
        }
    }

    /** Make sure a valid lease is held; returns the generation to tag new copies with. */
    private long ensureLease() {
        if (leaseNanos == 0) {
            return 0;
        }
        if (!leaseValid()) {
            synchronized (leaseLock) {
                if (!leaseValid()) {
                    generation++;
                }
            }
            renew();
        }
        return generation;
    }

    // ------------------------------------------------------------------ center -> client

    @Override
    public CompletableFuture<Void> prepareDirty(String key, long fromEpoch) {
        states.computeIfAbsent(key, k -> new KeyState()).pendingFrom.accumulateAndGet(fromEpoch, Math::max);
        return CompletableFuture.completedFuture(null);
    }

    // ------------------------------------------------------------------ application -> client

    /** A value together with the epoch (cluster-wide version number) it belongs to. */
    public record Versioned(long epoch, ICacheData data) {
    }

    @Override
    public ICacheData get(ICompositeKey key) {
        try {
            Versioned v = lookup(key.getCompositeKey(), null);
            return v == null ? null : v.data();
        } catch (ServiceCallException e) {
            throw new IllegalStateException(e);     // cannot happen without a service
        }
    }

    @Override
    public ICacheData getAndPutIfDirty(ICompositeKey key, IBusinessService service) throws ServiceCallException {
        return lookup(key.getCompositeKey(), service).data();
    }

    /** Like {@link #getAndPutIfDirty} but also tells which epoch the value belongs to. */
    public Versioned getVersioned(ICompositeKey key, IBusinessService service) throws ServiceCallException {
        return lookup(key.getCompositeKey(), service);
    }

    private Versioned lookup(String key, IBusinessService service) throws ServiceCallException {
        KeyState st = states.get(key);                // get first: computeIfAbsent can take the bin lock even on a hit
        if (st == null) {
            st = states.computeIfAbsent(key, k -> new KeyState());
        }
        // Fast path. The linearization point of a hit is the read of pendingFrom: a PREPARE_DIRTY is
        // acknowledged only after it has been stored there, so a read that starts after the agreement
        // moment sees it. With a lease the final check is the lease: a flip without acknowledgement needs the
        // lease to have run out, so a read that passes the check started before any such flip.
        Entry e = (Entry) physical.get(key);
        if (e != null && st.pendingFrom.get() < e.epoch
                && (leaseNanos == 0 || (e.gen == generation && leaseValid()))) {
            return new Versioned(e.epoch, e.data);
        }
        st.lock.lock();
        try {
            return slowLookup(st, key, service);
        } finally {
            st.lock.unlock();
        }
    }

    private Versioned slowLookup(KeyState st, String key, IBusinessService service) throws ServiceCallException {
        IVirtualCenterInClient center = client.getClientRegister();
        long deadline = System.nanoTime() + loadTimeout.toNanos();
        while (true) {
            long gen = ensureLease();
            Versioned v = attempt(st, key, service, center, gen, deadline);
            if (v == null) {
                return null;
            }
            if (leaseNanos == 0 || (generation == gen && leaseValid())) {
                return v;
            }
            // the lease ran out while we were talking to the center: whatever we got cannot be trusted, start over
            physical.remove(key);
        }
    }

    private Versioned attempt(KeyState st, String key, IBusinessService service, IVirtualCenterInClient center,
                              long gen, long deadline) throws ServiceCallException {
        if (!st.registered) {
            center.registerClient(client.getName(), key, this);
            st.registered = true;
        }
        Entry cur = (Entry) physical.get(key);
        if (cur != null && leaseNanos > 0 && cur.gen != gen) {
            physical.remove(key);                   // obtained under a lapsed lease
            cur = null;
        }
        if (cur != null) {
            if (st.pendingFrom.get() < cur.epoch) {
                return new Versioned(cur.epoch, cur.data);
            }
            if (center.agreedEpoch(key) <= cur.epoch) {
                return new Versioned(cur.epoch, cur.data);   // agreement not reached yet: old version is still the visible one
            }
            physical.remove(key);                   // agreement reached: the old version must not be served any more
        }
        CenterReply r = center.get(key);
        while (true) {
            if (r.data() != null) {
                physical.put(key, new Entry(r.epoch(), gen, r.data()));
                return new Versioned(r.epoch(), r.data());
            }
            if (service == null) {
                return null;
            }
            if (r.canPut()) {
                ICacheData loaded = service.getData();
                r = center.put(key, r.ticket(), loaded);    // adopt whatever won, even if it is not ours
                continue;
            }
            if (System.nanoTime() > deadline) {
                throw new ServiceCallException("center not ready for key " + key + " within " + loadTimeout);
            }
            try {
                TimeUnit.MILLISECONDS.sleep(2);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                throw new ServiceCallException(ie);
            }
            r = center.get(key);                    // the claimant has not put yet; once its claim expires we get it
        }
    }
}
