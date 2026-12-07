package com.servpp.agreecache.valkey;

import com.servpp.agreecache.api.ICacheData;

/** Codec for values whose {@code getValue()} is a String. */
public final class StringCacheDataCodec implements ICacheDataCodec {
    private record Str(String v) implements ICacheData {
        @Override
        public Object getValue() {
            return v;
        }
    }

    @Override
    public String encode(ICacheData data) {
        return String.valueOf(data.getValue());
    }

    @Override
    public ICacheData decode(String encoded) {
        return new Str(encoded);
    }
}
