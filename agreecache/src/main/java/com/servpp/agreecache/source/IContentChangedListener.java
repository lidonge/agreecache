package com.servpp.agreecache.source;

import com.servpp.agreecache.api.ICompositeKey;

import java.util.concurrent.CompletableFuture;

/** Called by the master-data manager when the data behind a key changed. */
public interface IContentChangedListener {
    /** @return completes when the cluster has switched to the new version */
    CompletableFuture<Void> onContentChanged(ICompositeKey key);
}
