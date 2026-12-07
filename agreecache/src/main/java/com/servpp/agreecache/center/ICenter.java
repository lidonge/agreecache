package com.servpp.agreecache.center;

import com.servpp.agreecache.api.IVirtualCenterInClient;
import com.servpp.agreecache.api.IVirtualCenterInSource;

/** A center: the coordinator that clients and sources talk to. */
public interface ICenter extends IVirtualCenterInClient, IVirtualCenterInSource, AutoCloseable {
    IPhysicalCenter getPhysicalCenter();

    @Override
    void close();
}
