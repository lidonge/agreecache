package com.servpp.agreecache.valkey;

import com.servpp.agreecache.api.*;
import com.servpp.agreecache.center.*;
import com.servpp.agreecache.client.*;
import io.lettuce.core.RedisClient;
import io.lettuce.core.resource.DefaultClientResources;
import org.junit.jupiter.api.*;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Needs Docker: skipped automatically when no Docker daemon is reachable
 * (the build then reports these tests as skipped, not failed).
 */
@Testcontainers(disabledWithoutDocker = true)
class ValkeyIT {
    @Container
    static final GenericContainer<?> VALKEY = new GenericContainer<>(DockerImageName.parse("valkey/valkey:8")).withExposedPorts(6379);

    static RedisClient redis;
    static DefaultClientResources resources;
    String ns;
    ValkeyPhysicalCenter store;

    @BeforeAll
    static void connect() {
        // The store and ACK subscription share an event loop when the pool has two threads.
        resources = DefaultClientResources.builder().ioThreadPoolSize(2).build();
        redis = RedisClient.create(resources, "redis://" + VALKEY.getHost() + ":" + VALKEY.getMappedPort(6379));
    }

    @AfterAll
    static void shutdown() {
        redis.shutdown();
        resources.shutdown();
    }

    @BeforeEach
    void fresh() {
        ns = "t" + UUID.randomUUID().toString().substring(0, 8);
        store = new ValkeyPhysicalCenter(redis.connect(), ns, new StringCacheDataCodec());
    }

    private static ICacheData val(String s) {
        return () -> s;
    }

    @Test
    void storeTransitions() {
        KeyRecord r = store.read("k");
        assertEquals(Phase.DIRTY, r.phase());
        assertEquals(1, r.epoch());
        assertFalse(store.put("k", 99, val("x")).accepted());
        assertTrue(store.put("k", r.ticket(), val("a")).accepted());
        store.register("c1", "k");
        store.register("c2", "k");
        var b = store.beginCycle("k");
        assertEquals(IPhysicalCenter.Outcome.STARTED, b.outcome());
        assertEquals(IPhysicalCenter.Outcome.COALESCED, store.beginCycle("k").outcome());
        long cycle = b.record().cycle();
        assertEquals(Set.of("c1", "c2"), store.pendingAcks("k", cycle));
        store.ack("k", cycle, "c1");
        assertEquals(0, store.flip("k", cycle, false));
        assertEquals(Set.of("k"), store.unregister("c2"));
        assertEquals(2, store.flip("k", cycle, false));
        assertEquals(Phase.DIRTY, store.read("k").phase());
        assertEquals(IPhysicalCenter.Outcome.INVALIDATED_DIRTY, store.beginCycle("k").outcome());
    }

    @Test
    void agreementOverPubSub() throws Exception {
        try (DefaultCenter center = new DefaultCenter(store).setRetryInterval(Duration.ofMillis(50));
             ValkeyTransport.CenterSide cs = new ValkeyTransport.CenterSide(redis, ns);
             ValkeyClientConnection conn1 = new ValkeyClientConnection(redis, ns,
                     new ValkeyPhysicalCenter(redis.connect(), ns, new StringCacheDataCodec()));
             ValkeyClientConnection conn2 = new ValkeyClientConnection(redis, ns,
                     new ValkeyPhysicalCenter(redis.connect(), ns, new StringCacheDataCodec()))) {
            center.setProxyFactory(cs::proxy);
            ClientCache a = client("a", conn1);
            ClientCache b = client("b", conn2);
            ICompositeKey k = ICompositeKey.of("rate");
            assertEquals("v1", a.getAndPutIfDirty(k, () -> val("v1")).getValue());
            assertEquals("v1", b.getAndPutIfDirty(k, () -> val("zzz")).getValue());
            center.onCacheChanged("rate").get(10, TimeUnit.SECONDS);
            assertEquals("v2", a.getAndPutIfDirty(k, () -> val("v2")).getValue());
            assertEquals("v2", b.getAndPutIfDirty(k, () -> val("v3")).getValue());
        }
    }

    private static ClientCache client(String name, ValkeyClientConnection conn) {
        IClient c = new IClient() {
            public String getName() {
                return name;
            }

            public IVirtualCenterInClient getClientRegister() {
                return conn;
            }
        };
        return new ClientCache(ClientCaches.simple()).setClient(c);
    }

    @Test
    void leaseExpiryLetsTheFlipProceedOnTheServerClock() throws Exception {
        store.setLease(Duration.ofMillis(150), Duration.ofMillis(50));
        KeyRecord r = store.read("k");
        store.put("k", r.ticket(), val("a"));
        store.register("silent", "k");
        long cycle = store.beginCycle("k").record().cycle();
        assertEquals(0, store.flip("k", cycle, false));
        Thread.sleep(120);
        store.renewLease("silent");
        Thread.sleep(120);
        assertEquals(0, store.flip("k", cycle, false), "renewed 120 ms ago: lease + margin = 200 ms has not passed");
        Thread.sleep(150);
        assertEquals(2, store.flip("k", cycle, false));
    }

    @Test
    void oneLoadClaimPerEpoch() throws Exception {
        assertTrue(store.claimLoad("k", Duration.ofMillis(200)).granted());
        assertFalse(store.claimLoad("k", Duration.ofMillis(200)).granted());
        Thread.sleep(250);
        assertTrue(store.claimLoad("k", Duration.ofMillis(200)).granted(), "expired claim is handed to the next asker");
        KeyRecord r = store.read("k");
        assertTrue(store.put("k", r.ticket(), val("a")).accepted());
        assertFalse(store.claimLoad("k", Duration.ofMillis(200)).granted(), "valid keys have nothing to claim");
    }
}
