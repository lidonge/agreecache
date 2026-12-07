package com.servpp.agreecache;

import com.servpp.agreecache.center.*;
import com.servpp.agreecache.center.IPhysicalCenter.Outcome;
import com.servpp.agreecache.store.SimplePhysicalCenter;
import org.junit.jupiter.api.Test;

import java.util.Set;

import static com.servpp.agreecache.TestSupport.Val;
import static org.junit.jupiter.api.Assertions.*;

/** One test per state transition of the per-key state machine on the center (docs/protocol.md section 3). */
class StoreTransitionTest {
    private final SimplePhysicalCenter s = new SimplePhysicalCenter();

    private long loadValid(String k, Object v) {
        KeyRecord r = s.read(k);
        assertTrue(s.put(k, r.ticket(), new Val(v)).accepted());
        return r.epoch();
    }

    @Test
    void unknownKeyIsDirtyEpoch1() {
        KeyRecord r = s.read("k");
        assertEquals(Phase.DIRTY, r.phase());
        assertEquals(1, r.epoch());
        assertNull(r.data());
    }

    @Test
    void dirtyPutWithCurrentTicketBecomesValid() {
        KeyRecord r = s.read("k");
        var res = s.put("k", r.ticket(), new Val("a"));
        assertTrue(res.accepted());
        assertEquals(Phase.VALID, res.record().phase());
        assertEquals(1, res.record().epoch());
        assertEquals("a", res.record().data().getValue());
    }

    @Test
    void secondPutLosesAndSeesWinner() {
        KeyRecord r = s.read("k");
        s.put("k", r.ticket(), new Val("a"));
        var res = s.put("k", r.ticket(), new Val("b"));
        assertFalse(res.accepted());
        assertEquals("a", res.record().data().getValue());
    }

    @Test
    void putWithWrongTicketIsRejected() {
        var res = s.put("k", 42, new Val("a"));
        assertFalse(res.accepted());
        assertEquals(Phase.DIRTY, res.record().phase());
    }

    @Test
    void validToPreparingOnChange() {
        loadValid("k", "a");
        var b = s.beginCycle("k");
        assertEquals(Outcome.STARTED, b.outcome());
        assertEquals(Phase.PREPARING, b.record().phase());
        assertEquals(1, b.record().epoch(), "old epoch stays visible while preparing");
        assertEquals("a", b.record().data().getValue(), "old value still served while preparing");
    }

    @Test
    void changeWhilePreparingIsCoalesced() {
        loadValid("k", "a");
        long c = s.beginCycle("k").record().cycle();
        var b2 = s.beginCycle("k");
        assertEquals(Outcome.COALESCED, b2.outcome());
        assertEquals(c, b2.record().cycle());
    }

    @Test
    void flipNeedsAllMembersToAck() {
        loadValid("k", "a");
        s.register("c1", "k");
        s.register("c2", "k");
        long c = s.beginCycle("k").record().cycle();
        assertEquals(Set.of("c1", "c2"), s.pendingAcks("k", c));
        s.ack("k", c, "c1");
        assertEquals(0, s.flip("k", c, false));
        s.ack("k", c, "c2");
        assertEquals(2, s.flip("k", c, false));
        KeyRecord r = s.read("k");
        assertEquals(Phase.DIRTY, r.phase());
        assertEquals(2, r.epoch());
        assertNull(r.data());
    }

    @Test
    void forcedFlipIgnoresMissingAcks() {
        loadValid("k", "a");
        s.register("c1", "k");
        long c = s.beginCycle("k").record().cycle();
        assertEquals(2, s.flip("k", c, true));
    }

    @Test
    void flipOfStaleCycleDoesNothing() {
        loadValid("k", "a");
        long c = s.beginCycle("k").record().cycle();
        assertEquals(2, s.flip("k", c, false));
        assertEquals(0, s.flip("k", c, false));
        assertEquals(0, s.flip("k", c + 1, true));
    }

    @Test
    void unregisterRemovesFromPendingAcks() {
        loadValid("k", "a");
        s.register("c1", "k");
        s.register("c2", "k");
        long c = s.beginCycle("k").record().cycle();
        s.ack("k", c, "c1");
        assertEquals(Set.of("k"), s.unregister("c2"));
        assertEquals(2, s.flip("k", c, false));
    }

    @Test
    void ackFromNonMemberIsIgnored() {
        loadValid("k", "a");
        s.register("c1", "k");
        long c = s.beginCycle("k").record().cycle();
        s.ack("k", c, "stranger");
        assertEquals(Set.of("c1"), s.pendingAcks("k", c));
    }

    @Test
    void registrationDuringPreparingJoinsThePendingSet() {
        loadValid("k", "a");
        s.register("c1", "k");
        long c = s.beginCycle("k").record().cycle();
        s.ack("k", c, "c1");
        s.register("late", "k");
        assertEquals(0, s.flip("k", c, false), "a client that joined mid-cycle must acknowledge as well");
        s.ack("k", c, "late");
        assertEquals(2, s.flip("k", c, false));
    }

    @Test
    void changeWhileDirtyBumpsTicketSoInFlightReloadIsRejected() {
        KeyRecord r = s.read("k");
        var b = s.beginCycle("k");
        assertEquals(Outcome.INVALIDATED_DIRTY, b.outcome());
        assertFalse(s.put("k", r.ticket(), new Val("stale")).accepted());
        assertTrue(s.put("k", s.read("k").ticket(), new Val("fresh")).accepted());
    }

    @Test
    void staleTicketFromPreviousEpochIsRejected() {
        loadValid("k", "a");
        long oldTicket = s.read("k").ticket();
        long c = s.beginCycle("k").record().cycle();
        s.flip("k", c, true);
        assertFalse(s.put("k", oldTicket, new Val("zombie")).accepted());
    }

    @Test
    void epochsIncreaseByOnePerCycle() {
        for (int i = 1; i <= 5; i++) {
            assertEquals(i, loadValid("k", "v" + i));
            long c = s.beginCycle("k").record().cycle();
            assertEquals(i + 1, s.flip("k", c, true));
        }
    }
}
