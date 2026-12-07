package com.servpp.agreecache.client;

import com.servpp.agreecache.api.ICacheData;

/** Loads the current value from the source of truth. */
public interface IBusinessService {
    ICacheData getData() throws ServiceCallException;
}
