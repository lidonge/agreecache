package com.servpp.agreecache.source;

import com.servpp.agreecache.api.ICompositeKey;
import com.servpp.agreecache.api.IVirtualCenterInSource;

import java.util.concurrent.CompletableFuture;

/**
 * A source application implements this. Call {@link #onContentChanged} <em>after</em> the change is
 * committed in the source, so any reload that follows the agreement reads the new data.
 */
public interface ISource extends IContentChangedListener {
    @Override
    default CompletableFuture<Void> onContentChanged(ICompositeKey key) {
        return getCenter().onCacheChanged(key.getCompositeKey());
    }

    IVirtualCenterInSource getCenter();
}
