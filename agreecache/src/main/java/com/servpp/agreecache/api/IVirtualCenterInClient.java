package com.servpp.agreecache.api;

/**
 * The center, as seen by a client.
 */
public interface IVirtualCenterInClient {
    /**
     * Register {@code client} for {@code key}. From this moment the client is a member of the key:
     * the key cannot switch to a new version before this client acknowledges. Registering the same
     * name again replaces the previous incarnation (a restarted client).
     */
    void registerClient(String name, String key, IVirtualClient client);

    /** Remove a client from all keys (graceful stop, or operator declared it dead). May unblock agreements. */
    void unregisterClient(String name);

    /**
     * Renew the membership lease of {@code name}. Returns when the center has recorded the renewal;
     * throws if it could not be reached (the lease then simply runs out on the client).
     */
    void renewLease(String name);

    /** Read the key. Never blocks on an agreement round. A DIRTY key hands out the right to reload to one client at a time ({@code canPut}). */
    CenterReply get(String key);

    /**
     * Offer a freshly loaded value. Accepted only if the key is still dirty and {@code ticket} is the
     * one handed out by the latest {@link #get}. The reply describes the state after the call: if
     * accepted, it carries the offered data; otherwise whatever the center now holds, which the
     * caller must adopt (or retry).
     */
    CenterReply put(String key, long ticket, ICacheData data);

    /**
     * The newest epoch for which agreement has been reached. A client holding a copy of an older
     * epoch must drop it.
     */
    long agreedEpoch(String key);
}
