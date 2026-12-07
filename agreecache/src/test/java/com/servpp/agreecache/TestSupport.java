package com.servpp.agreecache;

import com.servpp.agreecache.api.*;
import com.servpp.agreecache.client.*;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;

final class TestSupport {
    private TestSupport() {
    }

    record Val(Object v) implements ICacheData {
        public Object getValue() {
            return v;
        }
    }

    static ICompositeKey key(String k) {
        return new ICompositeKey() {
            public String getCompositeKey() {
                return k;
            }

            public String getSeparator() {
                return "_";
            }
        };
    }

    /** A scriptable center-side proxy for tests that do not need a real client. */
    static class FakeClient implements IVirtualClient {
        final String name;
        final AtomicInteger deliveries = new AtomicInteger();
        volatile boolean autoAck = true;
        volatile boolean fail = false;
        volatile CompletableFuture<Void> last;

        FakeClient(String name) {
            this.name = name;
        }

        public String getName() {
            return name;
        }

        public CompletableFuture<Void> prepareDirty(String key, long fromEpoch) {
            deliveries.incrementAndGet();
            if (fail) {
                return CompletableFuture.failedFuture(new RuntimeException("unreachable"));
            }
            last = new CompletableFuture<>();
            if (autoAck) {
                last.complete(null);
            }
            return last;
        }

        void ack() {
            last.complete(null);
        }
    }

    /** An IClient wired directly to an in-process center. */
    static class TestClient implements IClient {
        final String name;
        final IVirtualCenterInClient center;
        final ClientCache cache;

        TestClient(String name, IVirtualCenterInClient center, IPhysicalCache pc) {
            this.name = name;
            this.center = center;
            this.cache = new ClientCache(pc).setClient(this);
        }

        public String getName() {
            return name;
        }

        public IVirtualCenterInClient getClientRegister() {
            return center;
        }
    }

    static void await(java.util.function.BooleanSupplier c, long millis) {
        long end = System.currentTimeMillis() + millis;
        while (!c.getAsBoolean()) {
            if (System.currentTimeMillis() > end) {
                throw new AssertionError("condition not reached within " + millis + " ms");
            }
            try {
                Thread.sleep(1);
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
        }
    }
}
