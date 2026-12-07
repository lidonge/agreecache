package com.servpp.agreecache;

import com.servpp.agreecache.api.CenterReply;
import com.servpp.agreecache.center.*;
import com.servpp.agreecache.store.CaffeinePhysicalCenter;
import com.servpp.agreecache.store.SimplePhysicalCenter;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static com.servpp.agreecache.TestSupport.*;
import static org.junit.jupiter.api.Assertions.*;

class CenterTest {
    private DefaultCenter center = new DefaultCenter(new SimplePhysicalCenter()).setRetryInterval(Duration.ofMillis(10));

    @AfterEach
    void close() {
        center.close();
    }

    private void load(String k, String v) {
        CenterReply r = center.get(k);
        assertTrue(r.canPut());
        assertNotNull(center.put(k, r.ticket(), new Val(v)).data());
    }

    @Test
    void agreementWaitsForEveryClientAndOldValueIsServedMeanwhile() throws Exception {
        load("k", "a");
        FakeClient c1 = new FakeClient("c1"), c2 = new FakeClient("c2");
        c2.autoAck = false;
        center.registerClient("c1", "k", c1);
        center.registerClient("c2", "k", c2);
        CompletableFuture<Void> done = center.onCacheChanged("k");
        await(() -> c2.last != null, 1000);
        assertFalse(done.isDone());
        assertEquals("a", center.get("k").data().getValue(), "old value served until agreement");
        assertEquals(1, center.agreedEpoch("k"));
        c2.ack();
        done.get(1, TimeUnit.SECONDS);
        assertEquals(2, center.agreedEpoch("k"));
        CenterReply dirty = center.get("k");
        assertNull(dirty.data());
        assertTrue(dirty.canPut(), "first asker of a dirty key gets the reload claim");
    }

    @Test
    void noMembersFlipsImmediately() throws Exception {
        load("k", "a");
        center.onCacheChanged("k").get(1, TimeUnit.SECONDS);
        assertEquals(2, center.agreedEpoch("k"));
    }

    @Test
    void consistencyFirstResendsToSilentClientAndNeverFlipsWithoutIt() throws Exception {
        load("k", "a");
        FakeClient c1 = new FakeClient("c1");
        c1.fail = true;
        center.registerClient("c1", "k", c1);
        CompletableFuture<Void> done = center.onCacheChanged("k");
        await(() -> c1.deliveries.get() >= 5, 2000);          // retried, not busy-waited and not given up
        assertFalse(done.isDone());
        assertEquals(1, center.agreedEpoch("k"));
        c1.fail = false;                                      // the client recovers: next retry is acknowledged
        done.get(2, TimeUnit.SECONDS);
        assertEquals(2, center.agreedEpoch("k"));
    }

    @Test
    void sourceUpdatesDuringStalledAgreementAreNotDroppedForever() throws Exception {
        // Regression: the original left onChanging=true forever after a client timeout, so every later change was ignored.
        load("k", "a");
        FakeClient c1 = new FakeClient("c1");
        c1.fail = true;
        center.registerClient("c1", "k", c1);
        CompletableFuture<Void> d1 = center.onCacheChanged("k");
        CompletableFuture<Void> d2 = center.onCacheChanged("k");   // coalesced into the running cycle
        c1.fail = false;
        d1.get(2, TimeUnit.SECONDS);
        d2.get(2, TimeUnit.SECONDS);
        load("k", "b");
        center.onCacheChanged("k").get(2, TimeUnit.SECONDS);       // a later change starts a fresh cycle
        assertEquals(3, center.agreedEpoch("k"));
    }

    @Test
    void unregisteringTheDeadClientUnblocksAgreement() throws Exception {
        load("k", "a");
        FakeClient dead = new FakeClient("dead");
        dead.fail = true;
        center.registerClient("dead", "k", dead);
        CompletableFuture<Void> done = center.onCacheChanged("k");
        assertThrows(TimeoutException.class, () -> done.get(100, TimeUnit.MILLISECONDS));
        center.unregisterClient("dead");
        done.get(1, TimeUnit.SECONDS);
    }

    @Test
    void availabilityFirstSwitchesAfterTimeoutAndKeepsRedelivering() throws Exception {
        center.close();
        center = new DefaultCenter(new SimplePhysicalCenter()).setMode(AgreementMode.AVAILABILITY_FIRST)
                .setAgreeTimeout(Duration.ofMillis(60)).setRetryInterval(Duration.ofMillis(10));
        load("k", "a");
        FakeClient c1 = new FakeClient("c1");
        c1.fail = true;
        center.registerClient("c1", "k", c1);
        long t0 = System.nanoTime();
        center.onCacheChanged("k").get(2, TimeUnit.SECONDS);
        long ms = (System.nanoTime() - t0) / 1_000_000;
        assertTrue(ms >= 50 && ms < 1000, "switched after about the agree timeout, was " + ms);
        assertEquals(2, center.agreedEpoch("k"));
        int d = c1.deliveries.get();
        await(() -> c1.deliveries.get() > d + 2, 1000);        // late redelivery continues after the forced switch
    }

    @Test
    void reRegistrationReplacesTheProxyAndStaleAcksAreIgnored() throws Exception {
        load("k", "a");
        FakeClient old = new FakeClient("c"), neu = new FakeClient("c");
        old.autoAck = false;
        center.registerClient("c", "k", old);
        CompletableFuture<Void> done = center.onCacheChanged("k");
        await(() -> old.last != null, 1000);
        neu.autoAck = false;
        center.registerClient("c", "k", neu);
        await(() -> neu.last != null, 1000);
        old.ack();                                              // ack of the dead incarnation must not count
        assertThrows(TimeoutException.class, () -> done.get(100, TimeUnit.MILLISECONDS));
        neu.ack();
        done.get(1, TimeUnit.SECONDS);
    }

    @Test
    void lateJoinerMustAcknowledgeTheRunningCycle() throws Exception {
        load("k", "a");
        FakeClient c1 = new FakeClient("c1"), late = new FakeClient("late");
        late.autoAck = false;
        c1.autoAck = true;
        center.registerClient("c1", "k", c1);
        // keep cycle open by a second, silent member
        FakeClient hold = new FakeClient("hold");
        hold.autoAck = false;
        center.registerClient("hold", "k", hold);
        CompletableFuture<Void> done = center.onCacheChanged("k");
        center.registerClient("late", "k", late);
        await(() -> late.last != null, 1000);
        hold.ack();
        assertThrows(TimeoutException.class, () -> done.get(100, TimeUnit.MILLISECONDS));
        late.ack();
        done.get(1, TimeUnit.SECONDS);
    }

    @Test
    void differentKeysCanChangeConcurrently() throws Exception {
        // Regression: isOnChangings was a plain HashMap written under per-key locks only.
        int keys = 200;
        for (int i = 0; i < keys; i++) {
            load("k" + i, "a");
        }
        CompletableFuture<?>[] fs = new CompletableFuture<?>[keys];
        var pool = java.util.concurrent.Executors.newFixedThreadPool(16);
        try {
            for (int i = 0; i < keys; i++) {
                int n = i;
                fs[i] = CompletableFuture.supplyAsync(() -> center.onCacheChanged("k" + n), pool).thenCompose(f -> f);
            }
            CompletableFuture.allOf(fs).get(10, TimeUnit.SECONDS);
        } finally {
            pool.shutdownNow();
        }
        for (int i = 0; i < keys; i++) {
            assertEquals(2, center.agreedEpoch("k" + i));
        }
    }

    @Test
    void evictedCenterValueRunsAnAgreementCycleInsteadOfRefillingTheSameEpoch() throws Exception {
        center.close();
        center = new DefaultCenter(new CaffeinePhysicalCenter(1)).setRetryInterval(Duration.ofMillis(10));
        load("k1", "a");
        load("k2", "b");
        for (int i = 0; i < 100 && center.get("k1").data() != null && center.get("k2").data() != null; i++) {
            Thread.sleep(5);                                    // caffeine evicts asynchronously
        }
        String evicted = center.get("k1").data() == null ? "k1" : "k2";
        await(() -> center.agreedEpoch(evicted) == 2, 2000);
        assertEquals(Phase.DIRTY, center.getPhysicalCenter().read(evicted).phase());
    }
}
