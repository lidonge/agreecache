package com.servpp.agreecache.valkey;

import com.servpp.agreecache.api.IVirtualClient;
import io.lettuce.core.RedisClient;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.pubsub.RedisPubSubAdapter;
import io.lettuce.core.pubsub.StatefulRedisPubSubConnection;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Pub/sub transport for PREPARE_DIRTY and ACK. Messages are small strings with ASCII unit separators:
 * <pre>
 *   channel {ns}:to:{client}   PREPARE_DIRTY   key US fromEpoch
 *   channel {ns}:ack           ACK             client US key US fromEpoch
 * </pre>
 * Pub/sub is fire-and-forget; that is fine because the center re-sends PREPARE_DIRTY until it sees an ACK and both
 * messages are idempotent.
 */
public final class ValkeyTransport {
    private static final char US = '\u001f';

    private ValkeyTransport() {
    }

    /** Center side: reaches clients through Valkey. Use as {@code DefaultCenter.setProxyFactory(t::proxy)}. */
    public static final class CenterSide implements AutoCloseable {
        private final String ns;
        private final StatefulRedisConnection<String, String> pub;
        private final StatefulRedisPubSubConnection<String, String> sub;
        private final ConcurrentHashMap<String, CompletableFuture<Void>> waiting = new ConcurrentHashMap<>();

        public CenterSide(RedisClient client, String namespace) {
            this.ns = namespace;
            this.pub = client.connect();
            this.sub = client.connectPubSub();
            sub.addListener(new RedisPubSubAdapter<>() {
                @Override
                public void message(String channel, String message) {
                    String[] p = message.split(String.valueOf(US), -1);
                    if (p.length == 3) {
                        CompletableFuture<Void> f = waiting.remove(p[0] + US + p[1] + US + p[2]);
                        if (f != null) {
                            f.complete(null);
                        }
                    }
                }
            });
            sub.sync().subscribe(ns + ":ack");
        }

        public IVirtualClient proxy(String clientName) {
            return new IVirtualClient() {
                @Override
                public String getName() {
                    return clientName;
                }

                @Override
                public CompletableFuture<Void> prepareDirty(String key, long fromEpoch) {
                    CompletableFuture<Void> f = waiting.computeIfAbsent(clientName + US + key + US + fromEpoch, k -> new CompletableFuture<>());
                    pub.sync().publish(ns + ":to:" + clientName, key + US + fromEpoch);
                    return f;
                }
            };
        }

        @Override
        public void close() {
            sub.close();
            pub.close();
        }
    }

    /** Client side: receives PREPARE_DIRTY for {@code clientName}, hands it to {@code handler}, publishes the ACK. */
    public static final class ClientSide implements AutoCloseable {
        private final StatefulRedisConnection<String, String> pub;
        private final StatefulRedisPubSubConnection<String, String> sub;

        public ClientSide(RedisClient client, String namespace, String clientName, IVirtualClient handler) {
            this.pub = client.connect();
            this.sub = client.connectPubSub();
            sub.addListener(new RedisPubSubAdapter<>() {
                @Override
                public void message(String channel, String message) {
                    int i = message.lastIndexOf(US);
                    String key = message.substring(0, i);
                    long from = Long.parseLong(message.substring(i + 1));
                    handler.prepareDirty(key, from).thenRun(() ->
                            pub.async().publish(namespace + ":ack", clientName + US + key + US + from));
                }
            });
            sub.sync().subscribe(namespace + ":to:" + clientName);
        }

        @Override
        public void close() {
            sub.close();
            pub.close();
        }
    }
}
