package com.servpp.agreecache.bench;

import com.servpp.agreecache.api.*;
import com.servpp.agreecache.center.DefaultCenter;
import com.servpp.agreecache.client.*;
import com.servpp.agreecache.store.SimplePhysicalCenter;
import org.openjdk.jmh.annotations.*;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/** JMH: read cost while an agreement is pending (every read asks the in-process center for the agreed epoch). */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@State(Scope.Benchmark)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(2)
public class PendingBenchmark {
    record Val(Object v) implements ICacheData {
        public Object getValue() {
            return v;
        }
    }

    DefaultCenter center;
    ClientCache cc;
    final ICompositeKey key = ICompositeKey.of("k");

    @Setup
    public void setup() throws Exception {
        center = new DefaultCenter(new SimplePhysicalCenter()).setRetryInterval(Duration.ofSeconds(30));
        cc = new ClientCache(ClientCaches.caffeine(10_000)).setClient(new IClient() {
            public String getName() {
                return "c";
            }

            public IVirtualCenterInClient getClientRegister() {
                return center;
            }
        });
        cc.getAndPutIfDirty(key, () -> new Val("v"));
        center.registerClient("hold", "k", new IVirtualClient() {      // a silent member keeps the cycle open
            public String getName() {
                return "hold";
            }

            public CompletableFuture<Void> prepareDirty(String k, long from) {
                return new CompletableFuture<>();
            }
        });
        center.onCacheChanged("k");
        Thread.sleep(100);                                              // "c" has been told: it is now COPY_PENDING
    }

    @TearDown
    public void tearDown() {
        center.close();
    }

    @Benchmark
    public Object agreecacheAgreementPending() {
        return cc.get(key);
    }
}
