package com.servpp.agreecache.valkey;

import com.servpp.agreecache.api.CenterReply;
import com.servpp.agreecache.api.ICacheData;
import com.servpp.agreecache.api.IVirtualCenterInClient;
import com.servpp.agreecache.api.IVirtualClient;
import com.servpp.agreecache.center.DefaultCenter;
import com.servpp.agreecache.center.IPhysicalCenter;
import io.lettuce.core.RedisClient;

import java.time.Duration;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Client-side connection for the Valkey topology: reads, reloads and registrations go straight to the
 * shared store (atomic Lua scripts); PREPARE_DIRTY arrives over pub/sub and is acknowledged over pub/sub.
 * The coordinating {@link DefaultCenter} runs elsewhere (typically next to the source) on the same store.
 */
public class ValkeyClientConnection implements IVirtualCenterInClient, AutoCloseable {
    private final RedisClient redis;
    private final String ns;
    private final IPhysicalCenter store;
    private volatile Duration loadClaim = Duration.ofSeconds(2);
    private final ConcurrentHashMap<String, ValkeyTransport.ClientSide> endpoints = new ConcurrentHashMap<>();

    public ValkeyClientConnection(RedisClient redis, String namespace, IPhysicalCenter store) {
        this.redis = redis;
        this.ns = namespace;
        this.store = store;
    }

    /** Must match the coordinating center's setting. */
    public ValkeyClientConnection setLoadClaim(Duration loadClaim) {
        this.loadClaim = loadClaim;
        return this;
    }

    @Override
    public void renewLease(String name) {
        store.renewLease(name);
    }

    @Override
    public void registerClient(String name, String key, IVirtualClient client) {
        endpoints.computeIfAbsent(name, n -> new ValkeyTransport.ClientSide(redis, ns, n, client));
        store.register(name, key);
    }

    @Override
    public void unregisterClient(String name) {
        store.unregister(name);
        ValkeyTransport.ClientSide e = endpoints.remove(name);
        if (e != null) {
            e.close();
        }
    }

    @Override
    public CenterReply get(String key) {
        return DefaultCenter.read(store, key, loadClaim, k -> {
        });
    }

    @Override
    public CenterReply put(String key, long ticket, ICacheData data) {
        return DefaultCenter.toReply(store.put(key, ticket, data).record());
    }

    @Override
    public long agreedEpoch(String key) {
        return store.read(key).epoch();
    }

    @Override
    public void close() {
        endpoints.values().forEach(ValkeyTransport.ClientSide::close);
        endpoints.clear();
    }
}
