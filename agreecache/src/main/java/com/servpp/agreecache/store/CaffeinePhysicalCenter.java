package com.servpp.agreecache.store;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.servpp.agreecache.api.ICacheData;

/**
 * Center store keeping values in a bounded Caffeine cache. If Caffeine evicts a value, the center
 * treats it as a change and runs an agreement cycle, so that the reloaded value gets a new epoch.
 */
public class CaffeinePhysicalCenter extends AbstractPhysicalCenter {
    private final Cache<String, ICacheData> cache;

    public CaffeinePhysicalCenter() {
        this(10_000);
    }

    public CaffeinePhysicalCenter(long maximumSize) {
        this(Caffeine.newBuilder().maximumSize(maximumSize).<String, ICacheData>build());
    }

    public CaffeinePhysicalCenter(Cache<String, ICacheData> cache) {
        this.cache = cache;
    }

    @Override
    protected ICacheData loadValue(String key) {
        return cache.getIfPresent(key);
    }

    @Override
    protected void storeValue(String key, ICacheData data) {
        cache.put(key, data);
    }

    @Override
    protected void removeValue(String key) {
        cache.invalidate(key);
    }
}
