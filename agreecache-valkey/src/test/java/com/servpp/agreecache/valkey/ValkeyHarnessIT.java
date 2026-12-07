package com.servpp.agreecache.valkey;

import com.servpp.agreecache.ConsistencyHarness;
import com.servpp.agreecache.api.IVirtualCenterInClient;
import com.servpp.agreecache.api.IVirtualClient;
import com.servpp.agreecache.center.DefaultCenter;
import com.servpp.agreecache.center.ICenterListener;
import io.lettuce.core.RedisClient;
import io.lettuce.core.api.StatefulRedisConnection;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertTrue;

/** The randomized consistency harness against a real Valkey: Lua store, pub/sub transport, server-clock leases. Skipped without Docker. */
@Testcontainers(disabledWithoutDocker = true)
class ValkeyHarnessIT {
    @Container
    static final GenericContainer<?> VALKEY = new GenericContainer<>(DockerImageName.parse("valkey/valkey:8")).withExposedPorts(6379);
    static RedisClient redis;

    static final int SEEDS = Integer.getInteger("agreecache.valkey.seeds", 4);
    static final long DURATION = Long.getLong("agreecache.valkey.durationMs", 1500);

    @BeforeAll
    static void connect() {
        redis = RedisClient.create("redis://" + VALKEY.getHost() + ":" + VALKEY.getMappedPort(6379));
    }

    @AfterAll
    static void shutdown() {
        redis.shutdown();
    }

    static final class ValkeyBackend implements ConsistencyHarness.Backend {
        final String ns = "h" + UUID.randomUUID().toString().substring(0, 8);
        final List<StatefulRedisConnection<String, String>> conns = new ArrayList<>();
        ValkeyTransport.CenterSide cs;
        ConsistencyHarness.Config cfg;

        private ValkeyPhysicalCenter store() {
            StatefulRedisConnection<String, String> c = redis.connect();
            synchronized (conns) {
                conns.add(c);
            }
            return new ValkeyPhysicalCenter(c, ns, new StringCacheDataCodec());
        }

        public DefaultCenter newCenter(ConsistencyHarness.Config cfg, ICenterListener listener) {
            this.cfg = cfg;
            ValkeyPhysicalCenter s = store();
            if (cfg.lease != null) {
                s.setLease(cfg.lease, cfg.leaseMargin);
            }
            cs = new ValkeyTransport.CenterSide(redis, ns);
            return new DefaultCenter(s).setMode(cfg.mode).setAgreeTimeout(cfg.agreeTimeout).setRetryInterval(Duration.ofMillis(10))
                    .setLateRetries(1_000_000).setLoadClaim(cfg.loadClaim).setListener(listener);
        }

        public boolean remote() {
            return true;
        }

        public IVirtualCenterInClient connect(DefaultCenter center, String node) {
            return new ValkeyClientConnection(redis, ns, store()).setLoadClaim(cfg.loadClaim);
        }

        public void drop(IVirtualCenterInClient connection) {
            ((ValkeyClientConnection) connection).close();
        }

        public IVirtualClient proxy(String node) {
            return cs.proxy(node);
        }

        public void close() {
            cs.close();
            synchronized (conns) {
                conns.forEach(StatefulRedisConnection::close);
            }
        }
    }

    private void run(String label, boolean leases) throws Exception {
        long obs = 0, flips = 0, changes = 0, crashes = 0, pauses = 0, parts = 0;
        for (long seed = 1; seed <= SEEDS; seed++) {
            var cfg = new ConsistencyHarness.Config();
            cfg.seed = seed;
            cfg.durationMs = DURATION;
            cfg.nodes = 6;
            cfg.backend = new ValkeyBackend();
            cfg.dropProb = 0.1;
            cfg.failProb = 0.03;
            if (leases) {
                cfg.lease = Duration.ofMillis(300);          // server round trips are slower: longer lease and margin
                cfg.leaseMargin = Duration.ofMillis(100);
                cfg.manualUnregister = false;
                cfg.pauses = true;
                cfg.partitions = true;
            }
            var r = new ConsistencyHarness(cfg).run();
            var bad = ConsistencyHarness.check(r);
            long f = r.flips.values().stream().mapToLong(List::size).sum();
            System.out.printf("%s seed=%d obs=%d changes=%d flips=%d crashes=%d pauses=%d partitions=%d violations=%d%n",
                    label, seed, r.obs.size(), r.changes, f, r.crashes, r.pausesInjected, r.partitionsInjected, bad.size());
            assertTrue(bad.isEmpty(), "seed " + seed + ": " + bad.stream().limit(5).toList());
            obs += r.obs.size();
            flips += f;
            changes += r.changes;
            crashes += r.crashes;
            pauses += r.pausesInjected;
            parts += r.partitionsInjected;
        }
        System.out.printf("%s TOTAL seeds=%d obs=%d changes=%d flips=%d crashes=%d pauses=%d partitions=%d%n",
                label, SEEDS, obs, changes, flips, crashes, pauses, parts);
        assertTrue(flips > 5, "agreements must actually happen");
    }

    @Test
    void noMixedVersionsOnValkeyWithManualUnregister() throws Exception {
        run("VALKEY", false);
    }

    @Test
    void noMixedVersionsOnValkeyWithLeasesPausesAndPartitions() throws Exception {
        run("VALKEY-LEASE", true);
    }
}
