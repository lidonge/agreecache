package com.servpp.agreecache.bench;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.servpp.agreecache.api.*;
import com.servpp.agreecache.center.DefaultCenter;
import com.servpp.agreecache.client.*;
import com.servpp.agreecache.store.SimplePhysicalCenter;
import org.openjdk.jmh.annotations.*;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * JMH: cost of a cache hit. Run with {@code -t 1} and {@code -t 8} for single and multi-threaded numbers
 * (all threads read the same key). The agreement-pending case is in {@link PendingBenchmark}.
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@State(Scope.Benchmark)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(2)
public class HitPathBenchmark {
    record Val(Object v) implements ICacheData {
        public Object getValue() {
            return v;
        }
    }

    Cache<String, ICacheData> raw;
    ConcurrentHashMapHolder chm;
    DefaultCenter center;
    ClientCache plain, leased;
    final ICompositeKey key = ICompositeKey.of("k");

    static final class ConcurrentHashMapHolder {
        final java.util.concurrent.ConcurrentHashMap<String, ICacheData> m = new java.util.concurrent.ConcurrentHashMap<>();
    }

    private ClientCache client(String name, IPhysicalCache pc, Duration lease) {
        IClient c = new IClient() {
            public String getName() {
                return name;
            }

            public IVirtualCenterInClient getClientRegister() {
                return center;
            }
        };
        ClientCache cc = new ClientCache(pc).setClient(c);
        if (lease != null) {
            cc.setLease(lease).start();
        }
        return cc;
    }

    @Setup
    public void setup() throws Exception {
        raw = Caffeine.newBuilder().maximumSize(10_000).build();
        raw.put("k", new Val("v"));
        chm = new ConcurrentHashMapHolder();
        chm.m.put("k", new Val("v"));
        center = new DefaultCenter(new SimplePhysicalCenter()).setRetryInterval(Duration.ofSeconds(30));
        plain = client("plain", ClientCaches.caffeine(10_000), null);
        leased = client("leased", ClientCaches.caffeine(10_000), Duration.ofSeconds(30));
        plain.getAndPutIfDirty(key, () -> new Val("v"));
        leased.getAndPutIfDirty(key, () -> new Val("v"));
    }

    @TearDown
    public void tearDown() {
        leased.close();
        center.close();
    }

    @Benchmark
    public Object rawCaffeine() {
        return raw.getIfPresent("k");
    }

    @Benchmark
    public Object rawConcurrentHashMap() {
        return chm.m.get("k");
    }

    @Benchmark
    public Object agreecacheOverCaffeine() {
        return plain.get(key);
    }

    @Benchmark
    public Object agreecacheOverCaffeineWithLease() {
        return leased.get(key);
    }
}
