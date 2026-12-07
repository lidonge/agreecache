package com.servpp.agreecache.valkey;

import com.servpp.agreecache.api.ICacheData;

/** Converts cached values to and from the string stored in Valkey. */
public interface ICacheDataCodec {
    String encode(ICacheData data);

    ICacheData decode(String encoded);
}
