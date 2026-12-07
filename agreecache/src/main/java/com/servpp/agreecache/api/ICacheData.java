package com.servpp.agreecache.api;

/**
 * A cached value. Implementations must be immutable (or at least never mutated after being
 * handed to the cache): the same instance may be shared between the center and many clients.
 */
public interface ICacheData {
    Object getValue();
}
