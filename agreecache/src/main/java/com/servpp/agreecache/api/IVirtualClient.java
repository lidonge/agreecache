package com.servpp.agreecache.api;

import java.util.concurrent.CompletableFuture;

/**
 * The center's view of a client: the thing a PREPARE_DIRTY message is delivered to.
 * It may be an in-process object or a proxy that talks to a remote client.
 */
public interface IVirtualClient extends IBaseClient {
    /**
     * Deliver PREPARE_DIRTY for {@code key}. The returned future completes normally when the client
     * has durably recorded that it must stop serving its cached copy as soon as agreement is reached
     * (the acknowledgement). It must complete exceptionally, or never complete, if the client could
     * not be reached. Delivery is idempotent; the center may call this repeatedly.
     *
     * @param key       the cache key
     * @param fromEpoch the epoch of the value being replaced; the client must treat any copy of
     *                  epoch &lt;= fromEpoch as stale once the center's agreed epoch moves past it
     */
    CompletableFuture<Void> prepareDirty(String key, long fromEpoch);
}
