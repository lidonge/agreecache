package com.servpp.agreecache.api;

import java.util.concurrent.CompletableFuture;

/** The center, as seen by a source. */
public interface IVirtualCenterInSource {
    /**
     * Report that the data behind {@code key} has changed (and is already committed in the source).
     *
     * @return a future that completes when the cluster has switched, i.e. when agreement is reached
     */
    CompletableFuture<Void> onCacheChanged(String key);
}
