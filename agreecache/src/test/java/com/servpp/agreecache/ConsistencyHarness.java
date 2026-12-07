package com.servpp.agreecache;

import com.servpp.agreecache.api.*;
import com.servpp.agreecache.center.*;
import com.servpp.agreecache.client.*;
import com.servpp.agreecache.store.SimplePhysicalCenter;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import static com.servpp.agreecache.TestSupport.*;

/**
 * Concurrent randomized harness: N clients read, a source mutates versions, clients are delayed, lose
 * messages and crash/restart. Every read is recorded as an observation (start, end, epoch, version)
 * and checked afterwards by {@link #check}.
 */
public final class ConsistencyHarness {
    public record Obs(String key, String node, long start, long end, long epoch, long version) {
    }

    public record Flip(long newEpoch, long time) {
    }

    /** Where the center keeps its state and how messages travel. In-memory by default; the Valkey module supplies another. */
    public interface Backend extends AutoCloseable {
        /** Build the coordinating center (store with lease/claim settings, listener installed). */
        DefaultCenter newCenter(Config cfg, ICenterListener listener);

        /** True if PREPARE_DIRTY/ACK travel through a transport: the center side is then wrapped with the fault injector. */
        boolean remote();

        /** The connection a client incarnation uses. Called once per incarnation. */
        IVirtualCenterInClient connect(DefaultCenter center, String node);

        /** The process of {@code node} died: release whatever its connection holds. */
        default void drop(IVirtualCenterInClient connection) {
        }

        /** In remote mode: the raw proxy to a node, to be wrapped by the fault injector. */
        default IVirtualClient proxy(String node) {
            throw new UnsupportedOperationException();
        }

        @Override
        default void close() {
        }
    }

    public static final class InMemory implements Backend {
        public DefaultCenter newCenter(Config cfg, ICenterListener listener) {
            SimplePhysicalCenter store = new SimplePhysicalCenter();
            if (cfg.lease != null) {
                store.setLease(cfg.lease, cfg.leaseMargin);
            }
            return new DefaultCenter(store).setMode(cfg.mode).setAgreeTimeout(cfg.agreeTimeout)
                    .setRetryInterval(Duration.ofMillis(5)).setLateRetries(1_000_000).setLoadClaim(cfg.loadClaim).setListener(listener);
        }

        public boolean remote() {
            return false;
        }

        public IVirtualCenterInClient connect(DefaultCenter center, String node) {
            return center;
        }
    }

    public static final class Config {
        public long seed;
        public int nodes = 8;
        public int keys = 2;
        public long durationMs = 800;
        public AgreementMode mode = AgreementMode.CONSISTENCY_FIRST;
        public double dropProb = 0.15;         // PREPARE_DIRTY lost
        public double failProb = 0.05;         // PREPARE_DIRTY fails fast
        public int maxDelayMs = 4;             // ack delay
        public boolean crashes = true;
        /** node indexes whose client acknowledges without recording the prepare (a defective client) */
        public Set<Integer> broken = Set.of();
        /** node indexes that never receive PREPARE_DIRTY (permanent partition) */
        public Set<Integer> partitioned = Set.of();
        public Duration agreeTimeout = Duration.ofMillis(30);
        /** membership lease (null = off) and the center's safety margin */
        public Duration lease = null;
        public Duration leaseMargin = Duration.ofMillis(25);
        /** operator/failure detector unregisters crashed clients (without leases that is the only way to unblock) */
        public boolean manualUnregister = true;
        /** inject GC-stall style pauses and transient full partitions of single nodes */
        public boolean pauses = false;
        public boolean partitions = false;
        public Duration loadClaim = Duration.ofMillis(50);
        /** node indexes whose clock is frozen (a client that keeps serving past its lease) */
        public Set<Integer> frozenClock = Set.of();
        public Backend backend = new InMemory();
        public Duration waitForAgreement = Duration.ofSeconds(20);
    }

    public static final class Result {
        public final List<Obs> obs = new ArrayList<>();
        public final Map<String, List<Flip>> flips = new ConcurrentHashMap<>();
        public final Map<String, Long> versionAtCycleStart = new ConcurrentHashMap<>();   // "key#epoch" -> source version
        public long[] lastChangeVersion;          // per key: source version committed by the latest change reported for it
        public int changes;
        public int crashes;
        public int pausesInjected;
        public int partitionsInjected;
        public int convergenceFailures;
        public String convergenceDetail = "";
    }

    private static final class Node {
        final int idx;
        final String name;
        volatile ClientCache cache;
        volatile IVirtualCenterInClient connection;
        volatile boolean crashed;
        volatile boolean partitioned;
        volatile long pausedUntil;             // nanoTime
        volatile int incarnation;
        final java.util.concurrent.atomic.AtomicBoolean busy = new java.util.concurrent.atomic.AtomicBoolean();   // one fault at a time per node

        Node(int idx) {
            this.idx = idx;
            this.name = "node-" + idx;
        }

        /** a stalled process (GC pause): everything it does waits; its clock keeps running */
        void pauseGate() {
            long left;
            while ((left = pausedUntil - System.nanoTime()) > 0) {
                try {
                    Thread.sleep(Math.max(1, left / 1_000_000));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }

    private final Config cfg;
    private final Result res = new Result();
    private final AtomicLong sourceVersion = new AtomicLong(1);
    private final ScheduledExecutorService delayer = Executors.newScheduledThreadPool(2);
    private final Map<String, Node> nodeByName = new ConcurrentHashMap<>();
    private volatile boolean faultsOn = true;
    private DefaultCenter center;
    private Backend backend;

    public ConsistencyHarness(Config cfg) {
        this.cfg = cfg;
        this.backend = cfg.backend;
    }

    private String keyName(int i) {
        return "rate:" + i;
    }

    /**
     * Injects the faults on the way from the center to a node: loss, failure, delay; and a node that is crashed,
     * partitioned or paused. {@code delegate} either is the client itself (in-process) or the transport proxy.
     */
    private final class FlakyProxy implements IVirtualClient {
        final Node node;
        final IVirtualClient delegate;
        final Supplier<Boolean> stale;           // incarnation replaced
        final Random rnd;

        FlakyProxy(Node node, IVirtualClient delegate, Supplier<Boolean> stale, long seed) {
            this.node = node;
            this.delegate = delegate;
            this.stale = stale;
            this.rnd = new Random(seed);
        }

        public String getName() {
            return node.name;
        }

        public CompletableFuture<Void> prepareDirty(String key, long fromEpoch) {
            boolean lose;
            boolean fail;
            long delay;
            synchronized (rnd) {
                lose = faultsOn && rnd.nextDouble() < cfg.dropProb;
                fail = faultsOn && rnd.nextDouble() < cfg.failProb;
                delay = cfg.maxDelayMs == 0 ? 0 : rnd.nextInt(cfg.maxDelayMs + 1);
            }
            if (node.crashed || node.partitioned || cfg.partitioned.contains(node.idx) || lose) {
                return new CompletableFuture<>();          // never answers
            }
            if (fail) {
                return CompletableFuture.failedFuture(new RuntimeException("injected"));
            }
            CompletableFuture<Void> f = new CompletableFuture<>();
            long extra = Math.max(0, (node.pausedUntil - System.nanoTime()) / 1_000_000);   // a paused node handles it when it wakes up
            delayer.schedule(() -> {
                if (node.crashed || stale.get() || node.partitioned) {
                    return;                                // crashed / replaced / cut off while the message was in flight
                }
                if (cfg.broken.contains(node.idx)) {       // defective client: acks without remembering
                    f.complete(null);
                    return;
                }
                delegate.prepareDirty(key, fromEpoch).whenComplete((v, ex) -> {
                    if (ex == null) {
                        f.complete(null);
                    } else {
                        f.completeExceptionally(ex);
                    }
                });
            }, delay + extra, TimeUnit.MILLISECONDS);
            return f;
        }
    }

    private IVirtualCenterInClient wrap(Node node, IVirtualCenterInClient conn, ClientCache[] holder, long seed) {
        Runnable gate = () -> {
            node.pauseGate();
            if (node.partitioned) {
                throw new IllegalStateException("partitioned");
            }
        };
        return new IVirtualCenterInClient() {
            public void registerClient(String n, String k, IVirtualClient c) {
                gate.run();
                if (backend.remote()) {
                    // in remote mode the fault injector sits on the center side (see setProxyFactory); here only the receiver
                    ClientCache target = holder[0];
                    conn.registerClient(n, k, new IVirtualClient() {
                        public String getName() {
                            return n;
                        }

                        public CompletableFuture<Void> prepareDirty(String key, long from) {
                            if (node.crashed || node.cache != target || node.partitioned) {
                                return new CompletableFuture<>();
                            }
                            node.pauseGate();
                            return cfg.broken.contains(node.idx) ? CompletableFuture.completedFuture(null) : target.prepareDirty(key, from);
                        }
                    });
                } else {
                    ClientCache target = holder[0];
                    conn.registerClient(n, k, new FlakyProxy(node, target, () -> node.cache != target, seed));
                }
            }

            public void unregisterClient(String n) {
                conn.unregisterClient(n);
            }

            public void renewLease(String n) {
                gate.run();
                conn.renewLease(n);
            }

            public CenterReply get(String k) {
                gate.run();
                return conn.get(k);
            }

            public CenterReply put(String k, long t, ICacheData d) {
                gate.run();
                return conn.put(k, t, d);
            }

            public long agreedEpoch(String k) {
                gate.run();
                return conn.agreedEpoch(k);
            }
        };
    }

    private ClientCache newCache(Node node, long seed) {
        ClientCache[] holder = new ClientCache[1];
        IVirtualCenterInClient raw = backend.connect(center, node.name);
        node.connection = raw;
        IVirtualCenterInClient conn = wrap(node, raw, holder, seed);
        IClient client = new IClient() {
            public String getName() {
                return node.name;
            }

            public IVirtualCenterInClient getClientRegister() {
                return conn;
            }
        };
        ClientCache cc = new ClientCache(node.idx % 2 == 0 ? ClientCaches.simple() : ClientCaches.caffeine(1000)).setClient(client);
        if (cfg.lease != null) {
            cc.setLease(cfg.lease);
            if (cfg.frozenClock.contains(node.idx)) {
                long frozen = System.nanoTime();
                cc.setClock(() -> frozen);
            }
        }
        holder[0] = cc;
        if (cfg.lease != null) {
            cc.start();
        }
        return cc;
    }

    private void killProcess(Node n) {
        ClientCache old = n.cache;
        if (old != null) {
            old.close();                                   // heartbeat dies with the process
        }
        if (n.connection != null) {
            backend.drop(n.connection);
        }
    }

    public Result run() throws Exception {
        Random master = new Random(cfg.seed);
        center = backend.newCenter(cfg, new ICenterListener() {
            public void onCycleStart(String key, long epoch) {
                res.versionAtCycleStart.put(key + "#" + epoch, sourceVersion.get());
            }

            public void onFlip(String key, long newEpoch, boolean forced) {
                res.flips.computeIfAbsent(key, k -> new CopyOnWriteArrayList<>()).add(new Flip(newEpoch, System.nanoTime()));
            }
        });
        if (backend.remote()) {
            Random pr = new Random(master.nextLong());
            center.setProxyFactory(name -> new FlakyProxy(nodeByName.get(name), backend.proxy(name), () -> false, pr.nextLong()));
        }
        List<Node> nodes = new ArrayList<>();
        for (int i = 0; i < cfg.nodes; i++) {
            Node n = new Node(i);
            nodeByName.put(n.name, n);
            n.cache = newCache(n, master.nextLong());
            nodes.add(n);
        }
        IBusinessService loader = () -> {
            long v = sourceVersion.get();
            if (ThreadLocalRandom.current().nextInt(4) == 0) {
                try {
                    Thread.sleep(0, 500_000);              // slow load: widens the "change during reload" window
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            return new Val(v);
        };

        AtomicReference<Throwable> failure = new AtomicReference<>();
        volatileStop = false;
        List<List<Obs>> perReader = new ArrayList<>();
        List<Thread> threads = new ArrayList<>();
        for (Node n : nodes) {
            List<Obs> mine = new ArrayList<>();
            perReader.add(mine);
            long seed = master.nextLong();
            boolean rare = n.idx % 3 == 2;                   // some clients read rarely: they ack and then do not read for a long time
            Thread t = new Thread(() -> readerLoop(n, mine, loader, new Random(seed), rare, failure), "reader-" + n.idx);
            threads.add(t);
            t.start();
        }
        Thread crasher = null, crasher2 = null;
        if (cfg.crashes || cfg.pauses || cfg.partitions) {
            long seed = master.nextLong();
            long seed2 = master.nextLong();
            crasher = new Thread(() -> faultLoop(nodes, new Random(seed)), "faults");
            crasher.start();
            crasher2 = new Thread(() -> faultLoop(nodes, new Random(seed2)), "faults2");
            crasher2.start();
        }
        // source: mutate and report
        res.lastChangeVersion = new long[cfg.keys];
        Random srcRnd = new Random(master.nextLong());
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        long end = System.nanoTime() + cfg.durationMs * 1_000_000;
        while (System.nanoTime() < end) {
            int k = srcRnd.nextInt(cfg.keys);
            long committed = sourceVersion.incrementAndGet();   // commit in the source first ...
            res.lastChangeVersion[k] = committed;
            futures.add(center.onCacheChanged(keyName(k)));   // ... then report
            res.changes++;
            if (srcRnd.nextInt(8) == 0) {
                Thread.sleep(srcRnd.nextInt(3));
            } else if (srcRnd.nextInt(30) == 0) {
                futures.get(futures.size() - 1).get(cfg.waitForAgreement.toMillis(), TimeUnit.MILLISECONDS);   // wait for agreement now and then
            }
            if (srcRnd.nextInt(4) == 0) {
                Thread.sleep(0, srcRnd.nextInt(800_000));
            }
        }
        // quiesce
        stopFaults = true;
        if (crasher != null) {
            crasher.join();
            crasher2.join();
        }
        faultsOn = false;
        for (Node n : nodes) {
            n.partitioned = false;
            n.pausedUntil = 0;
        }
        if (cfg.mode == AgreementMode.CONSISTENCY_FIRST) {
            // without leases a crashed, never unregistered client would block forever; the harness unregisters then
            if (cfg.lease == null && !cfg.manualUnregister) {
                throw new IllegalStateException("consistency first needs leases or manual unregister");
            }
            for (CompletableFuture<Void> f : futures) {
                f.get(cfg.waitForAgreement.toMillis(), TimeUnit.MILLISECONDS);
            }
        } else {
            Thread.sleep(cfg.agreeTimeout.toMillis() * 3);
        }
        volatileStop = true;
        for (Thread t : threads) {
            t.join();
        }
        if (failure.get() != null) {
            throw new AssertionError("reader failed", failure.get());
        }
        for (Node n : nodes) {
            for (int k = 0; k < cfg.keys; k++) {
                Versioned v = finalRead(n, keyName(k), loader);
                if (Long.parseLong(String.valueOf(v.data().getValue())) < res.lastChangeVersion[k]) {
                    res.convergenceFailures++;
                    res.convergenceDetail += n.name + "/" + keyName(k) + " saw " + v.data().getValue() + " expected at least " + res.lastChangeVersion[k] + "; ";
                }
            }
        }
        perReader.forEach(res.obs::addAll);
        for (Node n : nodes) {
            killProcess(n);
        }
        delayer.shutdownNow();
        center.close();
        backend.close();
        return res;
    }

    private record Versioned(ICacheData data) {
    }

    private Versioned finalRead(Node n, String key, IBusinessService loader) throws Exception {
        if (n.crashed) {
            n.cache = newCache(n, 1);
            n.crashed = false;
        }
        return new Versioned(n.cache.getAndPutIfDirty(TestSupport.key(key), loader));
    }

    private volatile boolean volatileStop;
    private volatile boolean stopFaults;

    private void readerLoop(Node n, List<Obs> out, IBusinessService loader, Random rnd, boolean rare,
                            AtomicReference<Throwable> failure) {
        try {
            while (!volatileStop) {
                if (n.crashed) {
                    Thread.sleep(1);
                    continue;
                }
                n.pauseGate();
                int inc = n.incarnation;
                ClientCache cache = n.cache;
                String key = keyName(rnd.nextInt(cfg.keys));
                long t0 = System.nanoTime();
                ClientCache.Versioned v;
                try {
                    v = cache.getVersioned(TestSupport.key(key), loader);
                } catch (IllegalStateException partitioned) {
                    Thread.sleep(1);                        // unavailable while cut off: no observation
                    continue;
                }
                long t1 = System.nanoTime();
                if (!n.crashed && n.incarnation == inc) {    // reads of a process that crashed meanwhile are not observations
                    out.add(new Obs(key, n.name, t0, t1, v.epoch(), Long.parseLong(String.valueOf(v.data().getValue()))));
                }
                if (rare) {
                    Thread.sleep(5 + rnd.nextInt(20));
                } else if (rnd.nextInt(10) == 0) {
                    Thread.sleep(0, rnd.nextInt(200_000));
                }
            }
        } catch (Throwable t) {
            failure.compareAndSet(null, t);
        }
    }

    private void faultLoop(List<Node> nodes, Random rnd) {
        try {
            while (!stopFaults) {
                Thread.sleep(5 + rnd.nextInt(30));
                Node n = nodes.get(rnd.nextInt(nodes.size()));
                int kind = rnd.nextInt(3);
                if (!n.busy.compareAndSet(false, true)) {
                    continue;
                }
                try {
                if (kind == 0 && cfg.crashes) {
                    n.crashed = true;                           // process dies: stops reading, stops answering, stops renewing
                    killProcess(n);
                    res.crashes++;
                    Thread.sleep(5 + rnd.nextInt(cfg.lease != null ? 120 : 40));    // down time / failure detector latency
                    if (cfg.manualUnregister) {
                        center.unregisterClient(n.name);        // operator/detector declares it dead
                    }
                    Thread.sleep(rnd.nextInt(20));
                    n.incarnation++;
                    n.cache = newCache(n, rnd.nextLong());      // restart with an empty cache
                    n.crashed = false;
                } else if (kind == 1 && cfg.pauses) {
                    long ms = 30 + rnd.nextInt(150);            // GC stall: longer than the lease sometimes
                    n.pausedUntil = System.nanoTime() + ms * 1_000_000;
                    res.pausesInjected++;
                    Thread.sleep(ms);
                } else if (kind == 2 && cfg.partitions) {
                    n.partitioned = true;
                    res.partitionsInjected++;
                    Thread.sleep(30 + rnd.nextInt(150));
                    n.partitioned = false;
                }
                } finally {
                    n.busy.set(false);
                }
            }
        } catch (InterruptedException ignored) {
        }
    }

    // ------------------------------------------------------------------ the checker

    /** @return human readable violations; empty means the history is consistent. */
    public static List<String> check(Result r) {
        List<String> bad = new ArrayList<>();
        Map<String, List<Obs>> byKey = new HashMap<>();
        for (Obs o : r.obs) {
            byKey.computeIfAbsent(o.key, k -> new ArrayList<>()).add(o);
        }
        for (var e : byKey.entrySet()) {
            String key = e.getKey();
            List<Obs> all = e.getValue();
            // 1. no stale read after a newer read completed (real-time order), across all clients
            List<Obs> byStart = new ArrayList<>(all);
            byStart.sort(Comparator.comparingLong(Obs::start));
            List<Obs> byEnd = new ArrayList<>(all);
            byEnd.sort(Comparator.comparingLong(Obs::end));
            int p = 0;
            Obs maxEpochObs = null;
            for (Obs o : byStart) {
                while (p < byEnd.size() && byEnd.get(p).end < o.start) {
                    Obs d = byEnd.get(p++);
                    if (maxEpochObs == null || d.epoch > maxEpochObs.epoch) {
                        maxEpochObs = d;
                    }
                }
                if (maxEpochObs != null && o.epoch < maxEpochObs.epoch) {
                    bad.add("MIXED " + key + ": " + o.node + " read epoch " + o.epoch + "/v" + o.version
                            + " after " + maxEpochObs.node + " had read epoch " + maxEpochObs.epoch + "/v" + maxEpochObs.version);
                }
            }
            // 2. one value per epoch
            Map<Long, Long> valueOfEpoch = new HashMap<>();
            for (Obs o : all) {
                Long prev = valueOfEpoch.putIfAbsent(o.epoch, o.version);
                if (prev != null && prev != o.version) {
                    bad.add("SPLIT " + key + ": epoch " + o.epoch + " has values " + prev + " and " + o.version);
                }
            }
            // 3. after the agreement moment no read may start and still return an older epoch
            List<Flip> flips = r.flips.getOrDefault(key, List.of());
            for (Obs o : all) {
                long need = 0;
                for (Flip f : flips) {
                    if (f.time < o.start) {
                        need = Math.max(need, f.newEpoch);
                    }
                }
                if (o.epoch < need) {
                    bad.add("STALE-AFTER-AGREEMENT " + key + ": " + o.node + " read epoch " + o.epoch + " after agreement on epoch " + need);
                }
            }
            // 4. freshness: a value loaded for epoch e+1 is at least as new as the source was when the cycle e started
            for (Obs o : all) {
                Long atStart = r.versionAtCycleStart.get(key + "#" + (o.epoch - 1));
                if (atStart != null && o.version < atStart) {
                    bad.add("LOST-UPDATE " + key + ": epoch " + o.epoch + " holds v" + o.version + " but source was at v" + atStart + " when its cycle began");
                }
            }
        }
        if (r.convergenceFailures > 0) {
            bad.add("NO-CONVERGENCE " + r.convergenceDetail);
        }
        return bad;
    }
}
