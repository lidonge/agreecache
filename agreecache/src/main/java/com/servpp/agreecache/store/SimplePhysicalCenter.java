package com.servpp.agreecache.store;

import com.servpp.agreecache.api.ICacheData;

import java.util.concurrent.ConcurrentHashMap;

/** Center store keeping values in an unbounded map. */
public class SimplePhysicalCenter extends AbstractPhysicalCenter {
    private final ConcurrentHashMap<String, ICacheData> values = new ConcurrentHashMap<>();

    @Override
    protected ICacheData loadValue(String key) {
        return values.get(key);
    }

    @Override
    protected void storeValue(String key, ICacheData data) {
        values.put(key, data);
    }

    @Override
    protected void removeValue(String key) {
        values.remove(key);
    }
}
