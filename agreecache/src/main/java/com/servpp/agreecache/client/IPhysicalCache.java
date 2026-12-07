package com.servpp.agreecache.client;

import com.servpp.agreecache.api.ICacheData;

/**
 * The local store of a client (SPI). It may evict at will: an evicted entry is simply re-read from the center.
 * Implementations must be thread safe.
 */
public interface IPhysicalCache {
    /** @return the entry, or null if absent */
    ICacheData get(String key);

    void put(String key, ICacheData data);

    void remove(String key);
}
