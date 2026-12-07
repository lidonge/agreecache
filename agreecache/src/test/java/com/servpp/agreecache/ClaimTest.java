package com.servpp.agreecache;

import com.servpp.agreecache.api.*;
import com.servpp.agreecache.center.*;
import com.servpp.agreecache.client.*;
import com.servpp.agreecache.store.SimplePhysicalCenter;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static com.servpp.agreecache.TestSupport.*;
import static org.junit.jupiter.api.Assertions.*;

/** Reload stampede protection: one load per epoch per client (single-flight) and one per cluster (claim). */
class ClaimTest {
    @Test
    void firstAskerGetsTheClaimOthersWaitUntilItExpires() {
        AtomicLong now = new AtomicLong(1000);
        SimplePhysicalCenter s = new SimplePhysicalCenter();
        s.setClock(now::get);
        Duration claim = Duration.ofMillis(10);
        assertTrue(s.claimLoad("k", claim).granted());
        assertFalse(s.claimLoad("k", claim).granted());
        now.addAndGet(5_000_000);
        assertFalse(s.claimLoad("k", claim).granted());
        now.addAndGet(6_000_000);
        assertTrue(s.claimLoad("k", claim).granted(), "claimant presumed dead: fallback to the next asker");
    }

    @Test
    void changeWhileDirtyClearsTheClaimSoANewLoaderCanStart() {
        SimplePhysicalCenter s = new SimplePhysicalCenter();
        assertTrue(s.claimLoad("k", Duration.ofHours(1)).granted());
        s.beginCycle("k");
        assertTrue(s.claimLoad("k", Duration.ofHours(1)).granted());
    }

    @Test
    void nothingToClaimWhenValid() {
        SimplePhysicalCenter s = new SimplePhysicalCenter();
        KeyRecord r = s.read("k");
        s.put("k", r.ticket(), new Val("a"));
        assertFalse(s.claimLoad("k", Duration.ofSeconds(1)).granted());
    }

    @Test
    void centerGetHandsOutOneLoadTicket() {
        try (DefaultCenter c = new DefaultCenter(new SimplePhysicalCenter())) {
            assertTrue(c.get("k").canPut());
            CenterReply second = c.get("k");
            assertFalse(second.canPut());
            assertNull(second.data());
        }
    }

    private int loadsPerFlip(int clients, Duration claim) throws Exception {
        try (DefaultCenter center = new DefaultCenter(new SimplePhysicalCenter()).setLoadClaim(claim)) {
            List<TestClient> cs = new ArrayList<>();
            for (int i = 0; i < clients; i++) {
                cs.add(new TestClient("c" + i, center, ClientCaches.simple()));
            }
            AtomicInteger loads = new AtomicInteger();
            IBusinessService svc = () -> {
                try {
                    Thread.sleep(10);               // a source that takes 10 ms
                } catch (InterruptedException e) {
                    throw new ServiceCallException(e);
                }
                return new Val("v" + loads.incrementAndGet());
            };
            ExecutorService pool = Executors.newFixedThreadPool(clients);
            try {
                for (int round = 0; round < 3; round++) {
                    loads.set(0);
                    CyclicBarrier barrier = new CyclicBarrier(clients);
                    List<Future<?>> fs = new ArrayList<>();
                    for (TestClient c : cs) {
                        fs.add(pool.submit(() -> {
                            barrier.await();
                            return c.cache.getAndPutIfDirty(ICompositeKey.of("k"), svc);
                        }));
                    }
                    for (Future<?> f : fs) {
                        f.get(30, TimeUnit.SECONDS);
                    }
                    if (round < 2) {
                        center.onCacheChanged("k").get(10, TimeUnit.SECONDS);
                    }
                }
                return loads.get();                  // loads of the last (post-flip) round
            } finally {
                pool.shutdownNow();
            }
        }
    }

    @Test
    void sixtyFourClientsLoadOnceWithTheClaimAndManyTimesWithout() throws Exception {
        int with = loadsPerFlip(64, Duration.ofSeconds(2));
        int without = loadsPerFlip(64, Duration.ZERO);
        System.out.println("source loads per flip, 64 clients: with claim=" + with + " without=" + without);
        assertEquals(1, with);
        assertTrue(without > 8, "without the claim the clients stampede, saw " + without);
    }

    @Test
    void concurrentReadsInOneClientAreSingleFlight() throws Exception {
        try (DefaultCenter center = new DefaultCenter(new SimplePhysicalCenter()).setLoadClaim(Duration.ZERO)) {
            TestClient c = new TestClient("c", center, ClientCaches.simple());
            AtomicInteger loads = new AtomicInteger();
            IBusinessService svc = () -> {
                try {
                    Thread.sleep(20);
                } catch (InterruptedException e) {
                    throw new ServiceCallException(e);
                }
                return new Val("v" + loads.incrementAndGet());
            };
            ExecutorService pool = Executors.newFixedThreadPool(16);
            CyclicBarrier barrier = new CyclicBarrier(16);
            List<Future<?>> fs = new ArrayList<>();
            for (int i = 0; i < 16; i++) {
                fs.add(pool.submit(() -> {
                    barrier.await();
                    return c.cache.getAndPutIfDirty(ICompositeKey.of("k"), svc);
                }));
            }
            for (Future<?> f : fs) {
                f.get(10, TimeUnit.SECONDS);
            }
            pool.shutdownNow();
            assertEquals(1, loads.get());
        }
    }

    @Test
    void waitersFallBackToTheirOwnLoadWhenTheClaimantNeverPuts() throws Exception {
        try (DefaultCenter center = new DefaultCenter(new SimplePhysicalCenter()).setLoadClaim(Duration.ofMillis(50))) {
            center.get("k");                         // a claimant that dies without loading
            TestClient c = new TestClient("c", center, ClientCaches.simple());
            long t0 = System.nanoTime();
            assertEquals("mine", c.cache.getAndPutIfDirty(ICompositeKey.of("k"), () -> new Val("mine")).getValue());
            long ms = (System.nanoTime() - t0) / 1_000_000;
            assertTrue(ms >= 40 && ms < 1000, "waited about one claim timeout, was " + ms);
        }
    }
}
