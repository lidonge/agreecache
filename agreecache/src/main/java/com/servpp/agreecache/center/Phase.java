package com.servpp.agreecache.center;

/** Per-key state on the center. See docs/protocol.md. */
public enum Phase {
    /** Epoch N is agreed and the center holds (or may hold) its value. */
    VALID,
    /** Epoch N is still the visible version; waiting for acknowledgements to switch to N+1. */
    PREPARING,
    /** Agreement reached: epoch N (the new one) is visible but has no value yet; the first reload creates it. */
    DIRTY
}
