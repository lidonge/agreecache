package com.servpp.agreecache.bench;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.servpp.agreecache.api.*;
import com.servpp.agreecache.center.DefaultCenter;
import com.servpp.agreecache.client.*;
import com.servpp.agreecache.store.SimplePhysicalCenter;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * Plain (non-JMH) benchmark harness: (1) cache-hit read latency against raw Caffeine, (2) agreement round
 * time against the number of in-process clients. Run: {@code mvn -q -pl agreecache-bench -am package} then
 * {@code java -cp ... com.servpp.agreecache.bench.Bench} (see README). Numbers are only meaningful together
 * with the hardware line it prints.
 */
public class Bench {
    static volatile Object sink;

    record Val(Object v) implements ICacheData {
        public Object getValue() {
            return v;
        }
    }

    public static void main(String[] args) throws Exception {
        System.out.println("hardware: " + System.getProperty("os.name") + " " + System.getProperty("os.arch")
                + ", " + System.getProperty("bench.cpu", "cpu=?") + ", cores=" + Runtime.getRuntime().availableProcessors()
                + ", JDK " + System.getProperty("java.version") + " (" + System.getProperty("java.vendor") + ")");
        hitLatency();
        for (long oneWayMicros : new long[]{0, 1000}) {
            System.out.println("\nagreement round time, in-process, ack latency " + (oneWayMicros == 0 ? "none" : oneWayMicros + " us one way"));
            System.out.printf("%8s %10s %10s %10s%n", "clients", "median_us", "p99_us", "max_us");
            for (int n : new int[]{1, 4, 16, 64}) {
                agreementRound(n, oneWayMicros);
            }
        }
        System.exit(0);
    }

    // ------------------------------------------------------------------ hit latency

    interface Op {
        Object run();
    }

    static double nsPerOp(Op op, int iters, int rounds) {
        double[] r = new double[rounds];
        for (int i = 0; i < rounds; i++) {
            long t0 = System.nanoTime();
            Object last = null;
            for (int j = 0; j < iters; j++) {
                last = op.run();
            }
            sink = last;
            r[i] = (System.nanoTime() - t0) / (double) iters;
        }
        Arrays.sort(r);
        return r[rounds / 2];
    }

    static void hitLatency() throws Exception {
        Cache<String, ICacheData> raw = Caffeine.newBuilder().maximumSize(10_000).build();
        raw.put("k", new Val("v"));

        DefaultCenter center = new DefaultCenter(new SimplePhysicalCenter());
        ClientCache cc = client("a", center, ClientCaches.caffeine(10_000));
        ICompositeKey key = ICompositeKey.of("k");
        cc.getAndPutIfDirty(key, () -> new Val("v"));
        ClientCache ccSimple = client("b", center, ClientCaches.simple());
        ccSimple.getAndPutIfDirty(key, () -> new Val("v"));

        int iters = 2_000_000, rounds = 15;
        for (int w = 0; w < 3; w++) {                                    // warm-up
            nsPerOp(() -> raw.getIfPresent("k"), iters, 3);
            nsPerOp(() -> cc.get(key), iters, 3);
        }
        System.out.println("\ncache-hit get latency, single thread, median of " + rounds + " x " + iters + " ops");
        System.out.printf("  raw Caffeine getIfPresent            %7.1f ns/op%n", nsPerOp(() -> raw.getIfPresent("k"), iters, rounds));
        System.out.printf("  agreecache over Caffeine (hit)       %7.1f ns/op%n", nsPerOp(() -> cc.get(key), iters, rounds));
        System.out.printf("  agreecache over ConcurrentHashMap    %7.1f ns/op%n", nsPerOp(() -> ccSimple.get(key), iters, rounds));

        // while an agreement is pending the client must ask the center on every read
        FakeHold hold = new FakeHold();
        center.registerClient("hold", "k", hold);
        center.onCacheChanged("k");
        Thread.sleep(50);
        System.out.printf("  agreecache, agreement pending (in-proc center call per read) %7.1f ns/op%n",
                nsPerOp(() -> cc.get(key), 200_000, rounds));
        center.close();
    }

    /** A member that never answers, to keep an agreement open. */
    static class FakeHold implements IVirtualClient {
        public String getName() {
            return "hold";
        }

        public CompletableFuture<Void> prepareDirty(String key, long fromEpoch) {
            return new CompletableFuture<>();
        }
    }

    // ------------------------------------------------------------------ agreement round time

    static ClientCache client(String name, DefaultCenter center, IPhysicalCache pc) {
        return client(name, center, pc, 0);
    }

    static ClientCache client(String name, DefaultCenter center, IPhysicalCache pc, long oneWayMicros) {
        ClientCache[] h = new ClientCache[1];
        IVirtualCenterInClient conn = new IVirtualCenterInClient() {
            public void registerClient(String n, String k, IVirtualClient c) {
                center.registerClient(n, k, new IVirtualClient() {
                    public String getName() {
                        return n;
                    }

                    public CompletableFuture<Void> prepareDirty(String key, long from) {
                        if (oneWayMicros == 0) {
                            return c.prepareDirty(key, from);
                        }
                        Executor e = delayed(oneWayMicros);
                        return CompletableFuture.supplyAsync(() -> c.prepareDirty(key, from), e).thenCompose(f -> f)
                                .thenCompose(v -> CompletableFuture.supplyAsync(() -> (Void) null, delayed(oneWayMicros)));
                    }
                });
            }

            public void unregisterClient(String n) {
                center.unregisterClient(n);
            }

            public void renewLease(String n) {
                center.renewLease(n);
            }

            public CenterReply get(String k) {
                return center.get(k);
            }

            public CenterReply put(String k, long t, ICacheData d) {
                return center.put(k, t, d);
            }

            public long agreedEpoch(String k) {
                return center.agreedEpoch(k);
            }
        };
        h[0] = new ClientCache(pc).setClient(new IClient() {
            public String getName() {
                return name;
            }

            public IVirtualCenterInClient getClientRegister() {
                return conn;
            }
        });
        return h[0];
    }

    interface Executor extends java.util.concurrent.Executor {
    }

    static Executor delayed(long micros) {
        java.util.concurrent.Executor e = CompletableFuture.delayedExecutor(micros, TimeUnit.MICROSECONDS);
        return e::execute;
    }

    static void agreementRound(int n, long oneWayMicros) throws Exception {
        DefaultCenter center = new DefaultCenter(new SimplePhysicalCenter()).setRetryInterval(Duration.ofSeconds(5));
        List<ClientCache> cs = new ArrayList<>();
        ICompositeKey key = ICompositeKey.of("rate");
        for (int i = 0; i < n; i++) {
            ClientCache c = client("c" + i, center, ClientCaches.simple(), oneWayMicros);
            c.getAndPutIfDirty(key, () -> new Val("v0"));
            cs.add(c);
        }
        int warm = 200, runs = 1000;
        long[] t = new long[runs];
        for (int i = 0; i < warm + runs; i++) {
            long t0 = System.nanoTime();
            center.onCacheChanged("rate").get(10, TimeUnit.SECONDS);
            long dt = System.nanoTime() - t0;
            if (i >= warm) {
                t[i - warm] = dt;
            }
            int v = i;
            cs.get(i % n).getAndPutIfDirty(key, () -> new Val("v" + v));   // first reloader puts, VALID again
        }
        Arrays.sort(t);
        System.out.printf("%8d %10.1f %10.1f %10.1f%n", n, t[runs / 2] / 1000.0, t[(int) (runs * 0.99)] / 1000.0, t[runs - 1] / 1000.0);
        center.close();
    }
}
