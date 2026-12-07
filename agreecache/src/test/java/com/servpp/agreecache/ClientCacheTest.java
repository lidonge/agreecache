package com.servpp.agreecache;

import com.servpp.agreecache.api.*;
import com.servpp.agreecache.center.DefaultCenter;
import com.servpp.agreecache.client.*;
import com.servpp.agreecache.store.SimplePhysicalCenter;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static com.servpp.agreecache.TestSupport.*;
import static org.junit.jupiter.api.Assertions.*;

class ClientCacheTest {
    private final AtomicInteger centerGets = new AtomicInteger();
    private final DefaultCenter real = new DefaultCenter(new SimplePhysicalCenter()).setRetryInterval(Duration.ofMillis(5));
    private final ICompositeKey K = key("rate");

    /** A center that counts reads, to show the hit path does not touch it. */
    private final IVirtualCenterInClient center = new IVirtualCenterInClient() {
        public void registerClient(String n, String k, IVirtualClient c) {
            real.registerClient(n, k, c);
        }

        public void unregisterClient(String n) {
            real.unregisterClient(n);
        }

        public void renewLease(String n) {
            real.renewLease(n);
        }

        public CenterReply get(String k) {
            centerGets.incrementAndGet();
            return real.get(k);
        }

        public CenterReply put(String k, long t, ICacheData d) {
            return real.put(k, t, d);
        }

        public long agreedEpoch(String k) {
            return real.agreedEpoch(k);
        }
    };

    private final TestClient a = new TestClient("a", center, ClientCaches.simple());
    private final TestClient b = new TestClient("b", center, ClientCaches.caffeine(100));

    @AfterEach
    void close() {
        real.close();
    }

    private IBusinessService svc(String v) {
        return () -> new Val(v);
    }

    @Test
    void firstReadRegistersLoadsAndPuts() throws Exception {
        assertNull(a.cache.get(K), "no value anywhere: get() reports dirty");
        assertEquals("v1", a.cache.getAndPutIfDirty(K, svc("v1")).getValue());
        assertEquals("v1", b.cache.getAndPutIfDirty(K, svc("other")).getValue(), "second client adopts the center's value");
    }

    @Test
    void hitDoesNotContactTheCenter() throws Exception {
        a.cache.getAndPutIfDirty(K, svc("v1"));
        int before = centerGets.get();
        for (int i = 0; i < 1000; i++) {
            assertEquals("v1", a.cache.get(K).getValue());
        }
        assertEquals(before, centerGets.get());
    }

    @Test
    void prepareDirtyBeforeAnyDataDoesNotThrow() throws Exception {
        // Regression: ICache.setPrepareDirty dereferenced the not-yet-existing data -> NPE.
        a.cache.prepareDirty("rate", 1).get();
        assertEquals("v1", a.cache.getAndPutIfDirty(K, svc("v1")).getValue());
    }

    @Test
    void oldValueServedUntilAgreementThenNewOnReload() throws Exception {
        a.cache.getAndPutIfDirty(K, svc("v1"));
        b.cache.getAndPutIfDirty(K, svc("v1"));
        // freeze b so agreement cannot finish
        FakeClient fb = new FakeClient("b");
        fb.autoAck = false;
        real.registerClient("b", "rate", fb);
        CompletableFuture<Void> done = real.onCacheChanged("rate");
        await(() -> fb.last != null, 1000);
        long cycle = real.getPhysicalCenter().read("rate").cycle();
        await(() -> real.getPhysicalCenter().pendingAcks("rate", cycle).equals(java.util.Set.of("b")), 1000);
        assertEquals("v1", a.cache.getAndPutIfDirty(K, svc("v2")).getValue(), "a acked but agreement pending: still v1");
        fb.ack();
        done.get(1, TimeUnit.SECONDS);
        assertEquals("v2", a.cache.getAndPutIfDirty(K, svc("v2")).getValue());
    }

    @Test
    void loserOfTheReloadRaceAdoptsTheWinnersValue() throws Exception {
        a.cache.getAndPutIfDirty(K, svc("v1"));
        b.cache.getAndPutIfDirty(K, svc("v1"));
        real.onCacheChanged("rate").get(1, TimeUnit.SECONDS);
        a.cache.getAndPutIfDirty(K, svc("v2"));
        // b's own load would return v3, but the center already holds v2 for this epoch
        assertEquals("v2", b.cache.getAndPutIfDirty(K, svc("v3")).getValue());
    }

    @Test
    void changeDuringReloadRejectsTheStaleLoad() throws Exception {
        a.cache.getAndPutIfDirty(K, svc("v1"));
        real.onCacheChanged("rate").get(1, TimeUnit.SECONDS);   // DIRTY, nobody reloaded yet
        IBusinessService slow = () -> {
            Val stale = new Val("stale");
            real.onCacheChanged("rate");                          // source changes while we are loading
            return stale;
        };
        AtomicInteger loads = new AtomicInteger();
        IBusinessService svc = () -> loads.getAndIncrement() == 0 ? slow.getData() : new Val("fresh");
        assertEquals("fresh", a.cache.getAndPutIfDirty(K, svc).getValue());
        assertEquals(2, loads.get());
    }

    @Test
    void clientThatMissedAFlipNeverServesAnOutdatedEpochLater() throws Exception {
        // Regression: the original used a boolean "agreement reached" flag per key. A client that acked
        // cycle 1 but did not read, and then saw cycle 2 pending, believed "not reached" and served epoch 1.
        a.cache.getAndPutIfDirty(K, svc("v1"));
        b.cache.getAndPutIfDirty(K, svc("v1"));
        real.onCacheChanged("rate").get(1, TimeUnit.SECONDS);   // epoch 2; b did not read
        a.cache.getAndPutIfDirty(K, svc("v2"));                 // a holds epoch 2
        FakeClient fa = new FakeClient("a");
        fa.autoAck = false;
        real.registerClient("a", "rate", fa);                   // keeps cycle 2 open
        CompletableFuture<Void> cycle2 = real.onCacheChanged("rate");
        await(() -> fa.last != null, 1000);
        assertEquals("v2", b.cache.getAndPutIfDirty(K, svc("x")).getValue(), "b must not serve epoch 1");
        fa.ack();
        cycle2.get(1, TimeUnit.SECONDS);
    }

    @Test
    void reRegisteredClientStartsEmpty() throws Exception {
        a.cache.getAndPutIfDirty(K, svc("v1"));
        a.onStopping();
        real.onCacheChanged("rate").get(1, TimeUnit.SECONDS);
        TestClient a2 = new TestClient("a", center, ClientCaches.simple());   // restarted process, empty cache
        assertEquals("v2", a2.cache.getAndPutIfDirty(K, svc("v2")).getValue());
    }

    @Test
    void stoppedClientDoesNotBlockAgreement() throws Exception {
        a.cache.getAndPutIfDirty(K, svc("v1"));
        a.onStopping();
        real.onCacheChanged("rate").get(1, TimeUnit.SECONDS);
    }

    @Test
    void newClientDuringPreparingGetsTheStillVisibleOldValue() throws Exception {
        a.cache.getAndPutIfDirty(K, svc("v1"));
        FakeClient stuck = new FakeClient("stuck");
        stuck.fail = true;
        real.registerClient("stuck", "rate", stuck);
        TestClient c = new TestClient("c", center, ClientCaches.simple());
        CompletableFuture<Void> f = real.onCacheChanged("rate");
        assertEquals("v1", c.cache.getAndPutIfDirty(K, svc("x")).getValue(), "still PREPARING: old value served to a new client");
        assertFalse(f.isDone());
    }
}
