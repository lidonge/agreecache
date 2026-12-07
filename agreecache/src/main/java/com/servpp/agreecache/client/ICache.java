package com.servpp.agreecache.client;

import com.servpp.agreecache.api.ICacheData;
import com.servpp.agreecache.api.ICompositeKey;

public interface ICache {
    IClient getClient();

    IPhysicalCache getPhysicalCache();

    /**
     * Read from the cache.
     *
     * @return the value, or null if the center holds none (the key is dirty: use {@link #getAndPutIfDirty})
     */
    ICacheData get(ICompositeKey key);

    /** Read from the cache; if there is no value, load it from {@code service} and put it. */
    ICacheData getAndPutIfDirty(ICompositeKey key, IBusinessService service) throws ServiceCallException;
}
