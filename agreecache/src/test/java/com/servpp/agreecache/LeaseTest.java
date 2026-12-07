package com.servpp.agreecache;

import com.servpp.agreecache.api.*;
import com.servpp.agreecache.center.*;
import com.servpp.agreecache.client.*;
import com.servpp.agreecache.store.SimplePhysicalCenter;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static com.servpp.agreecache.TestSupport.*;
import static org.junit.jupiter.api.Assertions.*;

/** Membership leases: a silent member stops blocking only after lease + margin, and a lapsed client serves nothing. */
class LeaseTest {
    static final Duration L = Duration.ofMillis(100), EPS = Duration.ofMillis(20);
    final AtomicLong now = new AtomicLong(1_000_000_000L);       // shared fake nanosecond clock
    final SimplePhysicalCenter store = new SimplePhysicalCenter();
    { store.setLease(L, EPS).setClock(now::get); }
    final DefaultCenter center = new DefaultCenter(store).setRetryInterval(Duration.ofMillis(5));

    @AfterEach
    void close() {
        center.close();
    }

    private void advance(Duration d) {
        now.addAndGet(d.toNanos());
    }

    private long loadValid(String k) {
        KeyRecord r = store.read(k);
        store.put(k, r.ticket(), new Val("a"));
        return r.epoch();
    }

    @Test
    void silentMemberBlocksUntilLeasePlusMarginPassed() {
        loadValid("k");
        store.register("c1", "k");
        long cycle = store.beginCycle("k").record().cycle();
        advance(L);
        assertEquals(0, store.flip("k", cycle, false), "lease itself has not run out the margin yet");
        advance(EPS.plusNanos(1));
        assertEquals(2, store.flip("k", cycle, false));
    }

    @Test
    void renewalPostponesExpiry() {
        loadValid("k");
        store.register("c1", "k");
        long cycle = store.beginCycle("k").record().cycle();
        advance(Duration.ofMillis(100));
        store.renewLease("c1");
        advance(Duration.ofMillis(100));
        assertEquals(0, store.flip("k", cycle, false));
        advance(Duration.ofMillis(30));
        assertEquals(2, store.flip("k", cycle, false));
    }

    @Test
    void anAckedMemberNeverNeedsItsLease() {
        loadValid("k");
        store.register("c1", "k");
        store.register("c2", "k");
        long cycle = store.beginCycle("k").record().cycle();
        store.ack("k", cycle, "c1");
        advance(Duration.ofMillis(500));
        store.renewLease("c1");
        assertEquals(2, store.flip("k", cycle, false), "c2 expired, c1 acked");
    }

    @Test
    void leasesOffByDefault() {
        SimplePhysicalCenter plain = new SimplePhysicalCenter();
        KeyRecord r = plain.read("k");
        plain.put("k", r.ticket(), new Val("a"));
        plain.register("c1", "k");
        long cycle = plain.beginCycle("k").record().cycle();
        assertEquals(0, plain.flip("k", cycle, false));
    }

    @Test
    void centerFlipsWithoutTheSilentClientOnceItsLeaseRanOut() throws Exception {
        loadValid("k");
        FakeClient dead = new FakeClient("dead");
        dead.fail = true;
        center.registerClient("dead", "k", dead);
        var done = center.onCacheChanged("k");
        assertThrows(java.util.concurrent.TimeoutException.class, () -> done.get(50, TimeUnit.MILLISECONDS));
        advance(L.plus(EPS).plusMillis(1));
        done.get(2, TimeUnit.SECONDS);                  // the ticker notices
        assertEquals(2, center.agreedEpoch("k"));
    }

    // ---------------------------------------------------------------- client side

    /** A client connection that substitutes a silent proxy: the client reads normally but never acknowledges. */
    private TestClient client(String name, boolean silent, AtomicLong clock) {
        IVirtualCenterInClient conn = new IVirtualCenterInClient() {
            public void registerClient(String n, String k, IVirtualClient c) {
                if (silent) {
                    FakeClient f = new FakeClient(n);
                    f.fail = true;
                    center.registerClient(n, k, f);
                } else {
                    center.registerClient(n, k, c);
                }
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
        TestClient tc = new TestClient(name, conn, ClientCaches.simple());
        tc.cache.setLease(L).setClock(clock::get);
        return tc;
    }

    private final ICompositeKey K = ICompositeKey.of("rate");

    @Test
    void clientServesFromMemoryOnlyWhileItsLeaseIsValid() throws Exception {
        TestClient a = client("a", false, now);
        AtomicInteger loads = new AtomicInteger();
        IBusinessService svc = () -> new Val("v" + loads.incrementAndGet());
        a.cache.getAndPutIfDirty(K, svc);
        advance(Duration.ofMillis(50));
        a.cache.getAndPutIfDirty(K, svc);
        assertEquals(1, loads.get());
        advance(Duration.ofMillis(60));                 // 110 ms after the renewal: lapsed
        // the copy is discarded; the center still has the value, so there is no new load, but the lease is renewed
        assertEquals("v1", a.cache.getAndPutIfDirty(K, svc).getValue());
        assertEquals(1, loads.get());
        assertNotNull(a.cache.get(K));
    }

    @Test
    void lapsedClientNeverServesTheOldVersionAfterTheCenterFlippedWithoutIt() throws Exception {
        TestClient a = client("a", false, now);
        TestClient b = client("b", true, now);          // b never acknowledges
        a.cache.getAndPutIfDirty(K, () -> new Val("v1"));
        b.cache.getAndPutIfDirty(K, () -> new Val("zzz"));
        var done = center.onCacheChanged("rate");
        assertThrows(java.util.concurrent.TimeoutException.class, () -> done.get(50, TimeUnit.MILLISECONDS));
        // b is "paused": its clock keeps running while it does nothing
        advance(L.plus(EPS).plusMillis(1));
        a.cache.getAndPutIfDirty(K, () -> new Val("v2"));   // a renews its own lease on the way
        done.get(2, TimeUnit.SECONDS);
        assertEquals("v2", a.cache.getAndPutIfDirty(K, () -> new Val("v2")).getValue());
        assertEquals("v2", b.cache.getAndPutIfDirty(K, () -> new Val("v2")).getValue(), "b lapsed: its v1 copy must be gone");
    }

    @Test
    void negativeControlClientWhoseClockStoppedServesPastItsLease() throws Exception {
        // The safety argument assumes a monotonic clock whose drift is inside the margin. A frozen clock breaks it.
        AtomicLong frozen = new AtomicLong(now.get());
        TestClient a = client("a", false, now);
        TestClient b = client("b", true, frozen);
        a.cache.getAndPutIfDirty(K, () -> new Val("v1"));
        b.cache.getAndPutIfDirty(K, () -> new Val("v1"));
        var done = center.onCacheChanged("rate");
        advance(L.plus(EPS).plusMillis(1));
        a.cache.getAndPutIfDirty(K, () -> new Val("v2"));
        done.get(2, TimeUnit.SECONDS);
        assertEquals("v2", a.cache.getAndPutIfDirty(K, () -> new Val("v2")).getValue());
        assertEquals("v1", b.cache.getAndPutIfDirty(K, () -> new Val("v2")).getValue(), "stale: the drift assumption was violated");
    }
}
