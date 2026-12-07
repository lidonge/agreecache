package com.servpp.agreecache.client;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.servpp.agreecache.api.ICacheData;

import java.util.concurrent.ConcurrentHashMap;

/** Ready-made physical caches for clients. */
public final class ClientCaches {
    private ClientCaches() {
    }

    /** Unbounded map. */
    public static IPhysicalCache simple() {
        ConcurrentHashMap<String, ICacheData> map = new ConcurrentHashMap<>();
        return new IPhysicalCache() {
            public ICacheData get(String key) {
                return map.get(key);
            }

            public void put(String key, ICacheData data) {
                map.put(key, data);
            }

            public void remove(String key) {
                map.remove(key);
            }
        };
    }

    /** Bounded Caffeine cache. */
    public static IPhysicalCache caffeine(long maximumSize) {
        return caffeine(Caffeine.newBuilder().maximumSize(maximumSize).<String, ICacheData>build());
    }

    public static IPhysicalCache caffeine(Cache<String, ICacheData> cache) {
        return new IPhysicalCache() {
            public ICacheData get(String key) {
                return cache.getIfPresent(key);
            }

            public void put(String key, ICacheData data) {
                cache.put(key, data);
            }

            public void remove(String key) {
                cache.invalidate(key);
            }
        };
    }
}
