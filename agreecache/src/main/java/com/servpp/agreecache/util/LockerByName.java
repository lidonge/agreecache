package com.servpp.agreecache.util;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;

/** One lock per name. Locks are created on demand and never removed. */
public class LockerByName {
    private final ConcurrentHashMap<String, ReentrantLock> locks = new ConcurrentHashMap<>();

    public ReentrantLock getLocker(String key) {
        return locks.computeIfAbsent(key, k -> new ReentrantLock());
    }
}
