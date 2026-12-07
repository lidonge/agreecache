package com.servpp.agreecache.center;

/** What the center does when a client does not acknowledge. */
public enum AgreementMode {
    /**
     * Never switch until every member client acknowledged (or was unregistered).
     * Unacknowledged clients are re-sent PREPARE_DIRTY forever. Safe, but one dead client stalls the key.
     */
    CONSISTENCY_FIRST,
    /**
     * Switch after the agreement timeout whatever happened. Keeps the system moving, but a client
     * that did not acknowledge may keep serving the old version until PREPARE_DIRTY reaches it.
     */
    AVAILABILITY_FIRST
}
