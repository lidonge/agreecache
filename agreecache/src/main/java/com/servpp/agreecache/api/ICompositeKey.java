package com.servpp.agreecache.api;

/**
 * A key made of several parts, flattened to one string for the cache.
 */
public interface ICompositeKey {
    String DEFAULT_SEPARATOR = "_";

    static String compositeKeys(String[] keys, String separator) {
        return String.join(separator, keys);
    }

    /** The flattened key. */
    String getCompositeKey();

    /** The separator used to flatten the key parts. */
    default String getSeparator() {
        return DEFAULT_SEPARATOR;
    }

    /** A key that is already a single string. */
    static ICompositeKey of(String key) {
        return () -> key;
    }
}
