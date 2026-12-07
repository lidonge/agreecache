package com.servpp.agreecache.client;

import com.servpp.agreecache.api.IApplicationListener;
import com.servpp.agreecache.api.IBaseClient;
import com.servpp.agreecache.api.IVirtualCenterInClient;

/** An application node using the cache. */
public interface IClient extends IBaseClient, IApplicationListener {
    @Override
    default void onInitializing() {
    }

    /** Leave the cluster cleanly: a stopped client must not block agreements. */
    @Override
    default void onStopping() {
        getClientRegister().unregisterClient(getName());
    }

    /** The connection to the center. */
    IVirtualCenterInClient getClientRegister();
}
