package com.servpp.agreecache.api;

/**
 * What the center tells a client about a key.
 *
 * @param epoch  the current agreed epoch of the key (the epoch of {@code data} when present;
 *               when {@code data} is null and {@code canPut} is true, the epoch a put would create)
 * @param data   the cached value, or null if the center currently has none
 * @param ticket token to pass to {@link IVirtualCenterInClient#put}; only meaningful if canPut
 * @param canPut true if the key is dirty and awaiting its first reload for the new epoch
 */
public record CenterReply(long epoch, ICacheData data, long ticket, boolean canPut) {
}
