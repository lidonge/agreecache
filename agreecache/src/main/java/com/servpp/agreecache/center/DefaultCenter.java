package com.servpp.agreecache.center;

import com.servpp.agreecache.api.CenterReply;
import com.servpp.agreecache.api.ICacheData;
import com.servpp.agreecache.api.IVirtualClient;
import com.servpp.agreecache.util.ILogable;
import com.servpp.agreecache.util.LockerByName;

import java.time.Duration;
import java.util.Set;
import java.util.function.Function;
import java.util.concurrent.*;
import java.util.concurrent.locks.ReentrantLock;

/**
 * The center. Coordinates agreement cycles on top of an {@link IPhysicalCenter}.
 *
 * <p>No thread ever blocks waiting for acknowledgements: acks complete futures, a scheduler
 * re-sends PREPARE_DIRTY to members that have not answered, and (in AVAILABILITY_FIRST) a timer
 * forces the switch.
 */
public class DefaultCenter implements ICenter, ILogable {
    private final IPhysicalCenter store;
    private final ConcurrentHashMap<String, IVirtualClient> clients = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Cycle> cycles = new ConcurrentHashMap<>();
    private final LockerByName keyLocks = new LockerByName();
    private final ScheduledExecutorService scheduler;
    private final ExecutorService sender = Executors.newVirtualThreadPerTaskExecutor();

    private volatile AgreementMode mode = AgreementMode.CONSISTENCY_FIRST;
    private volatile Duration agreeTimeout = Duration.ofSeconds(5);
    private volatile Duration retryInterval = Duration.ofMillis(200);
    private volatile int lateRetries = 20;
    private volatile Duration loadClaim = Duration.ofSeconds(2);
    private volatile Function<String, IVirtualClient> proxyFactory;
    private volatile ICenterListener listener = new ICenterListener() {
    };

    public DefaultCenter(IPhysicalCenter store) {
        this.store = store;
        ScheduledThreadPoolExecutor s = new ScheduledThreadPoolExecutor(2, r -> {
            Thread t = new Thread(r, "agreecache-center-timer");
            t.setDaemon(true);
            return t;
        });
        s.setRemoveOnCancelPolicy(true);
        this.scheduler = s;
    }

    public DefaultCenter setMode(AgreementMode mode) {
        this.mode = mode;
        return this;
    }

    /** AVAILABILITY_FIRST only: how long to wait for acknowledgements before switching anyway. */
    public DefaultCenter setAgreeTimeout(Duration agreeTimeout) {
        this.agreeTimeout = agreeTimeout;
        return this;
    }

    /** How often PREPARE_DIRTY is re-sent to members that have not acknowledged. */
    public DefaultCenter setRetryInterval(Duration retryInterval) {
        this.retryInterval = retryInterval;
        return this;
    }

    /** AVAILABILITY_FIRST only: how many more times to re-send after a forced switch. */
    public DefaultCenter setLateRetries(int lateRetries) {
        this.lateRetries = lateRetries;
        return this;
    }

    /**
     * For transports where clients register straight in the shared store: how to reach a member this
     * center has never seen register. Called at most once per member name.
     */
    public DefaultCenter setProxyFactory(Function<String, IVirtualClient> proxyFactory) {
        this.proxyFactory = proxyFactory;
        return this;
    }

    /**
     * One reload per epoch: the first client that asks a DIRTY key gets {@code canPut}; the others wait for its put.
     * If it has not put within {@code loadClaim}, the next asker gets the claim (fallback to its own load).
     * {@link Duration#ZERO} disables it: every client that sees DIRTY loads.
     */
    public DefaultCenter setLoadClaim(Duration loadClaim) {
        this.loadClaim = loadClaim;
        return this;
    }

    public DefaultCenter setListener(ICenterListener listener) {
        this.listener = listener;
        return this;
    }

    public AgreementMode getMode() {
        return mode;
    }

    @Override
    public IPhysicalCenter getPhysicalCenter() {
        return store;
    }

    // ---------------------------------------------------------------- client side

    @Override
    public void registerClient(String name, String key, IVirtualClient client) {
        clients.put(name, client);          // proxy first, membership second: a cycle never sees a member without proxy
        store.register(name, key);
        Cycle c = cycles.get(key);
        if (c != null) {
            sendRound(c);                   // a late joiner must acknowledge the running cycle too
        }
    }

    @Override
    public void unregisterClient(String name) {
        clients.remove(name);
        for (String key : store.unregister(name)) {
            Cycle c = cycles.get(key);
            if (c != null) {
                tryFlip(c, false);          // may have been the last missing acknowledgement
            }
        }
    }

    @Override
    public void renewLease(String name) {
        store.renewLease(name);
    }

    @Override
    public CenterReply get(String key) {
        return read(store, key, loadClaim, this::onCacheChanged);
    }

    /** The read logic of {@link #get}; shared with transports that read the store directly. */
    public static CenterReply read(IPhysicalCenter store, String key, Duration loadClaim,
                                   java.util.function.Consumer<String> onEvicted) {
        KeyRecord r = store.read(key);
        if (r.phase() == Phase.DIRTY && !loadClaim.isZero()) {
            IPhysicalCenter.ClaimResult c = store.claimLoad(key, loadClaim);
            return new CenterReply(c.record().epoch(), null, c.record().ticket(),
                    c.granted() && c.record().phase() == Phase.DIRTY);
        }
        if (r.phase() == Phase.VALID && r.data() == null) {
            // The store evicted the value. Re-loading it at the same epoch could hand out a different value
            // than clients already hold, so evict = "changed": run a normal agreement cycle.
            onEvicted.accept(key);
        }
        return toReply(r);
    }

    @Override
    public CenterReply put(String key, long ticket, ICacheData data) {
        IPhysicalCenter.PutResult pr = store.put(key, ticket, data);
        listener.onPut(key, pr.record().epoch(), pr.accepted());
        return toReply(pr.record());
    }

    @Override
    public long agreedEpoch(String key) {
        return store.read(key).epoch();
    }

    /** Translate a store record into what a client is told. */
    public static CenterReply toReply(KeyRecord r) {
        return switch (r.phase()) {
            case DIRTY -> new CenterReply(r.epoch(), null, r.ticket(), true);
            case VALID, PREPARING -> new CenterReply(r.epoch(), r.data(), 0, false);
        };
    }

    // ---------------------------------------------------------------- source side

    @Override
    public CompletableFuture<Void> onCacheChanged(String key) {
        ReentrantLock lock = keyLocks.getLocker(key);
        lock.lock();
        try {
            IPhysicalCenter.BeginResult br = store.beginCycle(key);
            switch (br.outcome()) {
                case STARTED -> {
                    Cycle c = new Cycle(key, br.record().cycle(), br.record().epoch());
                    cycles.put(key, c);
                    listener.onCycleStart(key, c.fromEpoch);
                    start(c);
                    return c.done;
                }
                case COALESCED -> {
                    // The running cycle ends with a flip, and the reload after the flip reads the source
                    // after this change was committed, so it covers this change too.
                    Cycle c = cycles.get(key);
                    return c != null ? c.done : CompletableFuture.completedFuture(null);
                }
                default -> {
                    return CompletableFuture.completedFuture(null);
                }
            }
        } finally {
            lock.unlock();
        }
    }

    /**
     * Take over a cycle that is PREPARING in the shared store but not driven by any live center
     * (the center that started it died). Idempotent.
     */
    public CompletableFuture<Void> resume(String key) {
        ReentrantLock lock = keyLocks.getLocker(key);
        lock.lock();
        try {
            Cycle running = cycles.get(key);
            if (running != null) {
                return running.done;
            }
            KeyRecord r = store.read(key);
            if (r.phase() != Phase.PREPARING) {
                return CompletableFuture.completedFuture(null);
            }
            Cycle c = new Cycle(key, r.cycle(), r.epoch());
            cycles.put(key, c);
            start(c);
            return c.done;
        } finally {
            lock.unlock();
        }
    }

    // ---------------------------------------------------------------- agreement cycle

    private final class Cycle {
        final String key;
        final long id;
        final long fromEpoch;
        final CompletableFuture<Void> done = new CompletableFuture<>();
        volatile boolean flipped;
        volatile int lateAttempts;
        volatile ScheduledFuture<?> ticker;

        Cycle(String key, long id, long fromEpoch) {
            this.key = key;
            this.id = id;
            this.fromEpoch = fromEpoch;
        }
    }

    private void start(Cycle c) {
        c.ticker = scheduler.scheduleWithFixedDelay(() -> {
            try {
                tick(c);
            } catch (Throwable t) {
                getLogger().error("agreement tick failed for {}", c.key, t);
            }
        }, retryInterval.toMillis(), retryInterval.toMillis(), TimeUnit.MILLISECONDS);
        if (mode == AgreementMode.AVAILABILITY_FIRST) {
            scheduler.schedule(() -> {
                if (!c.flipped) {
                    getLogger().warn("agreement for {} timed out, switching anyway (availability first)", c.key);
                    tryFlip(c, true);
                }
            }, agreeTimeout.toMillis(), TimeUnit.MILLISECONDS);
        }
        sendRound(c);
    }

    private void tick(Cycle c) {
        if (!c.flipped) {
            tryFlip(c, false);              // leases: a silent member may have expired meanwhile
        }
        if (c.flipped) {
            if (++c.lateAttempts > lateRetries || store.pendingAcks(c.key, c.id).isEmpty()) {
                c.ticker.cancel(false);
                return;
            }
        } else if (mode == AgreementMode.CONSISTENCY_FIRST) {
            getLogger().warn("agreement for {} still waiting for {}", c.key, store.pendingAcks(c.key, c.id));
        }
        sendRound(c);
    }

    private void sendRound(Cycle c) {
        Set<String> pending = store.pendingAcks(c.key, c.id);
        if (pending.isEmpty()) {
            tryFlip(c, false);
            return;
        }
        for (String name : pending) {
            IVirtualClient proxy = clients.get(name);
            if (proxy == null && proxyFactory != null) {
                proxy = clients.computeIfAbsent(name, proxyFactory);
            }
            if (proxy == null) {
                continue;                   // known member without a live proxy: stays pending until it re-registers or is unregistered
            }
            IVirtualClient p = proxy;
            sender.execute(() -> deliver(c, name, p));
        }
    }

    private void deliver(Cycle c, String name, IVirtualClient proxy) {
        try {
            // Transport futures may complete on an I/O thread. Store operations can block on that same thread.
            proxy.prepareDirty(c.key, c.fromEpoch).whenCompleteAsync((v, ex) -> {
                if (ex != null) {
                    getLogger().debug("prepareDirty {} to {} failed: {}", c.key, name, ex.toString());
                    return;
                }
                if (clients.get(name) == proxy) {   // ignore acks of a replaced incarnation
                    store.ack(c.key, c.id, name);
                    tryFlip(c, false);
                }
            }, sender);
        } catch (Throwable t) {
            getLogger().debug("prepareDirty {} to {} threw: {}", c.key, name, t.toString());
        }
    }

    private void tryFlip(Cycle c, boolean force) {
        long newEpoch = store.flip(c.key, c.id, force);
        if (newEpoch == 0) {
            return;
        }
        c.flipped = true;
        listener.onFlip(c.key, newEpoch, force);
        cycles.remove(c.key, c);
        if (mode == AgreementMode.CONSISTENCY_FIRST) {
            c.ticker.cancel(false);
        }
        c.done.complete(null);
    }

    @Override
    public void close() {
        scheduler.shutdownNow();
        sender.shutdownNow();
        cycles.values().forEach(c -> c.done.cancel(false));
    }
}
