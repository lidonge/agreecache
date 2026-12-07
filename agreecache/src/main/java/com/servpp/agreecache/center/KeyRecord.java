package com.servpp.agreecache.center;

import com.servpp.agreecache.api.ICacheData;

/**
 * Immutable snapshot of the center's state for one key.
 *
 * @param phase  state
 * @param epoch  agreed epoch: epoch of the visible value (VALID, PREPARING) or of the value about to be loaded (DIRTY)
 * @param data   value for {@code epoch}; null in DIRTY, or in VALID/PREPARING if the store evicted it
 * @param ticket reload token, bumped by every flip and by every change reported while DIRTY
 * @param cycle  id of the latest agreement cycle
 */
public record KeyRecord(Phase phase, long epoch, ICacheData data, long ticket, long cycle) {
}
