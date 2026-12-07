package com.servpp.agreecache.center;

/** Observer of center events; used for metrics and by the test harness. All methods default to no-ops. */
public interface ICenterListener {
    /** A new agreement cycle started for {@code key}; {@code epoch} is the epoch being replaced. */
    default void onCycleStart(String key, long epoch) {
    }

    /** Agreement reached for {@code key}; from now on {@code newEpoch} is the visible epoch. Called after the flip took effect. */
    default void onFlip(String key, long newEpoch, boolean forced) {
    }

    /** A reload put was processed. */
    default void onPut(String key, long epoch, boolean accepted) {
    }
}
