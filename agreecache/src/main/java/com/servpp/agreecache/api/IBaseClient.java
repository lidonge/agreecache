package com.servpp.agreecache.api;

/** Anything that takes part in the protocol as a client. */
public interface IBaseClient {
    /** Unique name of the client (the identity used for membership and acknowledgements). */
    String getName();
}
