package com.servpp.agreecache;

import com.servpp.agreecache.center.AgreementMode;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Randomized, concurrent, fault-injecting check of the headline property. Seeds are fixed so a failure
 * can be replayed (thread scheduling still varies). Override with -Dagreecache.seeds=N -Dagreecache.durationMs=M.
 */
class ConsistencyRandomizedTest {
    static final int SEEDS = Integer.getInteger("agreecache.seeds", 14);
    static final long DURATION = Long.getLong("agreecache.durationMs", 800);

    @Test
    void noMixedVersionsAfterAgreementUnderDelayLossAndCrashes() throws Exception {
        long totalObs = 0, totalFlips = 0, totalChanges = 0, totalCrashes = 0;
        long t0 = System.currentTimeMillis();
        for (long seed = 1; seed <= SEEDS; seed++) {
            var cfg = new ConsistencyHarness.Config();
            cfg.seed = seed;
            cfg.durationMs = DURATION;
            var r = new ConsistencyHarness(cfg).run();
            List<String> bad = ConsistencyHarness.check(r);
            long flips = r.flips.values().stream().mapToLong(List::size).sum();
            System.out.printf("seed=%d obs=%d changes=%d flips=%d crashes=%d violations=%d%n",
                    seed, r.obs.size(), r.changes, flips, r.crashes, bad.size());
            assertTrue(bad.isEmpty(), "seed " + seed + ": " + bad.stream().limit(5).toList());
            totalObs += r.obs.size();
            totalFlips += flips;
            totalChanges += r.changes;
            totalCrashes += r.crashes;
        }
        System.out.printf("TOTAL seeds=%d obs=%d changes=%d flips=%d crashes=%d wall=%ds%n",
                SEEDS, totalObs, totalChanges, totalFlips, totalCrashes, (System.currentTimeMillis() - t0) / 1000);
        assertTrue(totalFlips > 100, "harness must actually exercise agreements");
    }

    @Test
    void checkerDetectsAClientThatAcknowledgesWithoutRemembering() throws Exception {
        // Negative control: if the checker cannot catch a defective client, a pass above means nothing.
        int caught = 0;
        for (long seed = 100; seed < 106; seed++) {
            var cfg = new ConsistencyHarness.Config();
            cfg.seed = seed;
            cfg.durationMs = 400;
            cfg.crashes = false;
            cfg.dropProb = 0;
            cfg.failProb = 0;
            cfg.broken = java.util.Set.of(1, 4);
            if (!ConsistencyHarness.check(new ConsistencyHarness(cfg).run()).isEmpty()) {
                caught++;
            }
        }
        System.out.println("NEGATIVE defective-client caught " + caught + "/6");
        assertTrue(caught >= 5, "checker caught " + caught + "/6 defective runs");
    }

    @Test
    void availabilityFirstUnderPartitionDoesNotGuaranteeConsistency() throws Exception {
        // Documents the non-guarantee: with AVAILABILITY_FIRST a partitioned client keeps the old version after the switch.
        int violated = 0;
        for (long seed = 200; seed < 206; seed++) {
            var cfg = new ConsistencyHarness.Config();
            cfg.seed = seed;
            cfg.durationMs = 400;
            cfg.crashes = false;
            cfg.mode = AgreementMode.AVAILABILITY_FIRST;
            cfg.partitioned = java.util.Set.of(3);
            var bad = ConsistencyHarness.check(new ConsistencyHarness(cfg).run());
            if (bad.stream().anyMatch(s -> s.startsWith("MIXED") || s.startsWith("STALE"))) {
                violated++;
            }
        }
        System.out.println("NEGATIVE availability-first partition violated " + violated + "/6");
        assertTrue(violated >= 5, "violations expected under partition + availability first, saw " + violated + "/6");
    }

    @Test
    void consistencyFirstUnderPartitionStaysConsistentButStalls() throws Exception {
        var cfg = new ConsistencyHarness.Config();
        cfg.seed = 300;
        cfg.durationMs = 300;
        cfg.crashes = false;
        cfg.partitioned = java.util.Set.of(3);
        cfg.waitForAgreement = java.time.Duration.ofSeconds(2);
        // The harness waits for agreement futures in CONSISTENCY_FIRST, which never complete for a partitioned member.
        assertThrows(java.util.concurrent.TimeoutException.class, () -> new ConsistencyHarness(cfg).run());
    }

    static ConsistencyHarness.Config leaseConfig(long seed, long durationMs) {
        var cfg = new ConsistencyHarness.Config();
        cfg.seed = seed;
        cfg.durationMs = durationMs;
        cfg.lease = java.time.Duration.ofMillis(60);
        cfg.leaseMargin = java.time.Duration.ofMillis(25);
        cfg.manualUnregister = false;       // nobody unregisters anybody: leases alone unblock the agreements
        cfg.pauses = true;
        cfg.partitions = true;
        return cfg;
    }

    @Test
    void leasesUnblockAgreementsWithoutManualUnregisterAndKeepConsistency() throws Exception {
        long obs = 0, flips = 0, changes = 0, crashes = 0, pauses = 0, parts = 0;
        for (long seed = 1000; seed < 1000 + SEEDS; seed++) {
            var r = new ConsistencyHarness(leaseConfig(seed, DURATION)).run();
            List<String> bad = ConsistencyHarness.check(r);
            long f = r.flips.values().stream().mapToLong(List::size).sum();
            System.out.printf("lease seed=%d obs=%d changes=%d flips=%d crashes=%d pauses=%d partitions=%d violations=%d%n",
                    seed, r.obs.size(), r.changes, f, r.crashes, r.pausesInjected, r.partitionsInjected, bad.size());
            assertTrue(bad.isEmpty(), "seed " + seed + ": " + bad.stream().limit(5).toList());
            obs += r.obs.size();
            flips += f;
            changes += r.changes;
            crashes += r.crashes;
            pauses += r.pausesInjected;
            parts += r.partitionsInjected;
        }
        System.out.printf("LEASE TOTAL seeds=%d obs=%d changes=%d flips=%d crashes=%d pauses=%d partitions=%d%n",
                SEEDS, obs, changes, flips, crashes, pauses, parts);
        assertTrue(flips > 100 && pauses > 20 && parts > 20 && crashes > 20, "the faults must actually happen");
    }

    @Test
    void checkerCatchesAClientThatServesPastItsLease() throws Exception {
        // Negative control: a client whose clock is frozen never notices its lease ran out. The center, which
        // trusts the lease, flips without it while it is cut off or stalled: the checker must see the stale reads.
        int caught = 0;
        for (long seed = 400; seed < 406; seed++) {
            var cfg = leaseConfig(seed, 500);
            cfg.crashes = false;
            cfg.frozenClock = java.util.Set.of(0, 1, 2, 3, 4, 5, 6, 7);
            var bad = ConsistencyHarness.check(new ConsistencyHarness(cfg).run());
            if (bad.stream().anyMatch(s -> s.startsWith("MIXED") || s.startsWith("STALE"))) {
                caught++;
            }
        }
        System.out.println("NEGATIVE served-past-lease caught " + caught + "/6");
        assertTrue(caught >= 4, "checker caught " + caught + "/6 runs with a client serving past its lease");
    }
}
