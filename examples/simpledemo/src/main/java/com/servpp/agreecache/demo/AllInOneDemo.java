package com.servpp.agreecache.demo;

import com.servpp.agreecache.api.ICacheData;
import com.servpp.agreecache.api.ICompositeKey;
import com.servpp.agreecache.api.IVirtualCenterInClient;
import com.servpp.agreecache.center.AgreementMode;
import com.servpp.agreecache.center.DefaultCenter;
import com.servpp.agreecache.client.ClientCache;
import com.servpp.agreecache.client.ClientCaches;
import com.servpp.agreecache.client.IClient;
import com.servpp.agreecache.client.ServiceCallException;
import com.servpp.agreecache.source.ISource;
import com.servpp.agreecache.store.SimplePhysicalCenter;

import java.io.IOException;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * One source, one center and a few clients in a single JVM. The "source of truth" is a counter per key;
 * a cached value is the string {@code "<key>=v<counter>"}.
 *
 * <pre>
 *   mvn -q install -DskipTests
 *   mvn -q -pl examples/simpledemo exec:java                      interactive: get &lt;client&gt; &lt;key&gt; | update &lt;key&gt; | exit
 *   mvn -q -pl examples/simpledemo exec:java -Dexec.args=--script  scripted run, prints what each client sees
 * </pre>
 */
public class AllInOneDemo {
    static final int CLIENTS = 3;
    static final int KEYS = 3;

    private final DefaultCenter center = new DefaultCenter(new SimplePhysicalCenter())
            .setMode(AgreementMode.CONSISTENCY_FIRST).setRetryInterval(Duration.ofMillis(50));
    private final AtomicInteger[] truth = new AtomicInteger[KEYS];
    private final ClientCache[] clients = new ClientCache[CLIENTS];
    private final ISource source = () -> center;

    public AllInOneDemo() {
        for (int k = 0; k < KEYS; k++) {
            truth[k] = new AtomicInteger(1);
        }
        for (int i = 0; i < CLIENTS; i++) {
            String name = "client-" + i;
            IClient client = new IClient() {
                public String getName() {
                    return name;
                }

                public IVirtualCenterInClient getClientRegister() {
                    return center;
                }
            };
            clients[i] = new ClientCache(ClientCaches.caffeine(1000)).setClient(client);
        }
    }

    static ICompositeKey key(int k) {
        return ICompositeKey.of("user:" + k);
    }

    /** What client {@code c} sees for key {@code k}; loads from the "source" if nobody has loaded it yet. */
    String get(int c, int k) throws ServiceCallException {
        ClientCache.Versioned v = clients[c].getVersioned(key(k), () -> {
            String value = "user:" + k + "=v" + truth[k].get();
            System.out.println("    (" + clients[c].getClient().getName() + " loads from source: " + value + ")");
            return () -> value;
        });
        return v.data().getValue() + " [epoch " + v.epoch() + "]";
    }

    /** The source changes key {@code k}; returns when every client has agreed to switch. */
    void update(int k) throws Exception {
        truth[k].incrementAndGet();
        source.onContentChanged(key(k)).get();
    }

    void shutdown() {
        center.close();
    }

    public static void main(String[] args) throws Exception {
        AllInOneDemo demo = new AllInOneDemo();
        if (args.length > 0 && args[0].equals("--script")) {
            for (int c = 0; c < CLIENTS; c++) {
                System.out.println("client-" + c + " reads user:0 -> " + demo.get(c, 0));
            }
            System.out.println("-- source changes user:0, waits for agreement --");
            demo.update(0);
            for (int c = 0; c < CLIENTS; c++) {
                System.out.println("client-" + c + " reads user:0 -> " + demo.get(c, 0));
            }
            demo.shutdown();
            return;
        }
        try {
            new CLI(demo);
        } catch (IOException e) {
            e.printStackTrace();
        } finally {
            demo.shutdown();
        }
    }
}
