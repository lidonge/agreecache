# agreecache

**A cache whose version switches at the same moment on every node.**

Most cache invalidation is *eventual*: you evict a key and, some milliseconds later, every node sees the new
value, but for a short while some nodes serve the old value and others the new one. That is fine for a product
page. It is not fine for a **fee table, a rate table, a feature rule set or a limit** that must change "at once",
where two nodes answering the same question differently, in the same second, is a defect.

agreecache keeps the old version on **every** node until **all** nodes have agreed to switch. Only then does the
key flip, and from that moment no node serves the old version.

```
 source changes key  ->  center: "prepare dirty"  ->  every client acknowledges (still serving the old value)
                                                  ->  all acked: the key flips (the agreement moment)
                                                  ->  clients drop the old copy; the first one to reload
                                                      puts the new value to the center, the others adopt it
```

The property, stated precisely in [docs/protocol.md](docs/protocol.md): after the agreement moment, no read
starts that returns the old version, and no client can observe the new version while another client can still
observe the old one. Caffeine/Valkey-style invalidation alone is only eventual.

It is used by the S++ project. Java 21+, MIT licensed.

## When NOT to use it

* You only need "fresh within a second or two". Plain TTL or pub/sub invalidation is simpler and cheaper.
* You need a consistent switch across **several keys**. Each key switches by itself; put things that must switch together into one key.
* You need the switch to complete even while some node is dead or partitioned **and** you cannot tolerate waiting about one
  lease period (`L + epsilon`, default off; you choose it, say 10 s plus margin). Without leases a node that does not answer
  **stalls the switch** of that key (the old version keeps being served consistently). `AVAILABILITY_FIRST`
  switches after a timeout and then **does not guarantee** consistency for the node that did not answer.
* Values are big and change constantly. Every change costs an agreement round plus one reload from the source.
* You need a durable, replicated coordinator out of the box. The in-memory center is a single process; a Valkey-backed
  store is provided (see Status for what was verified).
* You cannot rely on bounded clock drift between your nodes (leases need it; see the protocol document).

## Quick start

```xml
<dependency>
  <groupId>com.servpp</groupId>
  <artifactId>agreecache</artifactId>
  <version>0.1.0-SNAPSHOT</version>
</dependency>
```

Not yet on Maven Central: `mvn install` this repository first.

```java
// center (next to the source): coordinates agreement
DefaultCenter center = new DefaultCenter(new SimplePhysicalCenter());   // or CaffeinePhysicalCenter

// a client: a local cache + a connection to the center
IClient client = new IClient() {
    public String getName() { return "node-1"; }                 // unique per node
    public IVirtualCenterInClient getClientRegister() { return center; }   // in-process; Valkey: see below
};
ClientCache cache = new ClientCache(ClientCaches.caffeine(10_000)).setClient(client);

// read: from memory if it is a hit; loads from your source if nobody has loaded this version yet
ICacheData rates = cache.getAndPutIfDirty(ICompositeKey.of("fee-table"), () -> loadFeeTableFromDb());

// the source, AFTER committing a change to the fee table:
center.onCacheChanged("fee-table").get();     // completes when every node has agreed to switch

// on shutdown: leave the cluster cleanly, so you never block an agreement
client.onStopping();
```

Values (`ICacheData`) must be immutable. Try it: `mvn -q install -DskipTests && mvn -q -pl examples/simpledemo exec:java -Dexec.args=--script`
(or without the argument for an interactive shell).

### Leases (recommended in production): a dead node no longer blocks the switch

```java
SimplePhysicalCenter store = new SimplePhysicalCenter();
store.setLease(Duration.ofSeconds(10), Duration.ofSeconds(2));       // L and the clock-drift margin epsilon
DefaultCenter center = new DefaultCenter(store);
// every client, same L:
ClientCache cache = new ClientCache(ClientCaches.caffeine(10_000)).setClient(client)
        .setLease(Duration.ofSeconds(10)).start();                   // heartbeat every L/3; close() on shutdown
```

A client whose lease expired (crashed, partitioned, stalled for longer than L) serves nothing from memory and goes
back to the center. The center may therefore flip without its acknowledgement once `L + epsilon` has passed since
its last renewal, keeping the guarantee below under the assumption of bounded clock drift. Cost: one `System.nanoTime()`
per cache hit (see benchmarks; it does not scale across threads on macOS).

### Modes

```java
new DefaultCenter(store)
    .setMode(AgreementMode.CONSISTENCY_FIRST)    // default: never switch without every ack
    .setRetryInterval(Duration.ofMillis(200));   // re-send prepare-dirty to silent clients
// AVAILABILITY_FIRST: .setAgreeTimeout(Duration.ofSeconds(5)) switches after that long regardless
```

## Guarantees (summary; the full statement and proof sketch are in [docs/protocol.md](docs/protocol.md))

In `CONSISTENCY_FIRST`, with leases on and bounded clock drift (or, without leases, when clients are only ever unregistered after they stopped serving):

* **G1** every read that starts after the agreement moment returns the new version, on every client;
* **G2** if one read ends before another starts, the later one is not older (no mixed versions after agreement);
* **G3** one value per version; the client that loses the reload race adopts the winner's value;
* **G4** no lost updates: a change reported while a reload is in flight invalidates that reload.

Not guaranteed: anything in `AVAILABILITY_FIRST` under failures, unbounded clock drift with leases, reads that overlap the agreement moment (either
side is allowed), atomicity across keys, survival of an in-memory center restart. See section 8 of the protocol document.

## Modules

| Module | Contents |
|--------|----------|
| `agreecache` | Source / Center / Client, the physical-store SPIs, in-memory and Caffeine stores. Depends only on slf4j-api and Caffeine. |
| `agreecache-valkey` | Optional. Center store in Valkey (one Lua script per transition, so it can be shared by several centers; leases judged on the server's clock) and a pub/sub transport for prepare-dirty/ack (Lettuce). Single (non-cluster) Valkey. |
| `agreecache-bench` | JMH benchmarks and a plain smoke harness. |
| `examples/simpledemo` | One source, one center, three clients in a shell. |

## Tests

`mvn verify` (about 42 s with JDK 25; the Valkey tests need Docker and are skipped without it):

* one unit test per state transition of the center (15), center, client, lease and claim behaviour and a regression test for every bug found (35);
* a concurrent randomized harness: 8 clients, a mutating source, delayed, lost and failing prepare-dirty messages, clients crashing and restarting,
  GC-style pauses and transient partitions; every read is recorded and the history is checked for G1 to G4. Two configurations:
  manual unregister (no leases), and leases with **no** manual unregister at all. Default 14 seeds each, 0.8 s per seed;
  `-Dagreecache.seeds=100 -Dagreecache.durationMs=500` for more (100 lease seeds: 19.3M observations, 3,373 flips, 323 crashes, 334 pauses, 320 partitions, 0 violations).
  Negative controls show the checker catches a defective client (6/6), AVAILABILITY_FIRST under partition (6/6) and a client serving past its lease (5/6);
* the same harness on a real Valkey 8 (Testcontainers; Lua store, pub/sub transport, server-clock leases): 15 seeds x 3 s per configuration on an
  Intel Xeon E3-1275 v3, Docker 29: without leases 2.55M observations, 4,997 flips, 912 crashes; with leases, pauses and partitions 1.94M observations, 986 flips,
  256 crashes, 275 pauses, 253 partitions; 0 violations in both.

## Benchmarks

Hardware lines (JDK 25.0.5.1 Eclipse Adoptium on both, single JVM):

* **M4**: Apple M4 (Mac16,10), 10 cores (4P+6E), macOS
* **e3**: Intel Xeon E3-1275 v3 @ 3.50 GHz (Haswell, 4 cores / 8 threads), 31 GB, Linux amd64

### Cache hit, JMH (`HitPathBenchmark`, `PendingBenchmark`: 2 forks x 3 warm-up x 5 measured iterations of 1 s, average time, ns/op, +/- 99.9% error in `docs/bench/`)

All threads read the same key. `-t1` is one thread, `-t8` eight.

| ns/op | M4 -t1 | M4 -t8 | e3 -t1 | e3 -t8 |
|---|---|---|---|---|
| raw `ConcurrentHashMap.get` | 1.35 | 2.09 | 2.76 | 5.66 |
| raw Caffeine `getIfPresent` | 1.99 | 3.21 | 4.86 | 10.29 |
| agreecache over Caffeine, hit | 5.41 | 10.38 | 14.36 | 25.25 |
| agreecache over Caffeine, hit, lease on | 13.05 | **326.0** | 34.28 | 54.96 |
| agreecache, agreement pending (a center call per read) | 31.8 | 450.7 | 75.1 | 1983 (error +/- 1365) |

Reading it: a hit costs about 3 to 4 ns more than raw Caffeine on the M4 and about 9 ns more on the e3. The lease check adds one
`System.nanoTime()`: about 7 ns on one M4 thread and 20 ns on the e3 (Linux), but **on macOS it does not scale across threads**
(a standalone loop calling only `nanoTime` costs 8 ns per call on one thread and 329 ns on eight), hence 326 ns at 8 threads on the M4.
If you run leases on macOS hosts with many threads hitting the cache, measure first. While an agreement is pending every read takes the
per-key center lock, so it serializes under multi-threaded load (the last row).
(The numbers above include a small fix, `states.get` before `computeIfAbsent` on the hit path.)

### Plain smoke harness (`Bench`, single thread, median of 15 x 2M ops, not JMH)

| | M4 | e3 |
|---|---|---|
| raw Caffeine | 2.8 ns | 6.8 ns |
| agreecache over Caffeine (hit) | 6.9 ns | 18.5 ns |
| agreecache over `ConcurrentHashMap` | 5.6 ns | 15.5 ns |
| agreement pending | 29.7 ns | 79.0 ns |

### Agreement round (`onCacheChanged` until the future completes), in-process, all clients answer immediately

median / p99 microseconds, 1000 rounds:

| clients | 1 | 4 | 16 | 64 |
|---|---|---|---|---|
| M4 median | 23.3 | 27.9 | 39.1 | 112.9 |
| M4 p99 | 62.5 | 50.8 | 81.8 | 168.9 |
| e3 median | 46.8 | 31.4 | 50.3 | 162.8 |
| e3 p99 | 126.2 | 89.9 | 139.1 | 493.1 |

With a simulated 1 ms one-way ack latency a round costs about 3.1 ms (M4) and 2.6 ms (e3) at 1, 4, 16 and 64 clients:
the round time is the slowest acknowledgement, not the sum. These are in-process numbers; the real Valkey transport is slower.

### Reload stampede, 64 clients, a source load that takes 10 ms

Source loads per flip when all 64 clients read the key right after it: **64 before, 1 after** (center hands out one reload claim per epoch;
without it every client loads once, reads inside one client were already single-flight). Test: `ClaimTest.sixtyFourClientsLoadOnceWithTheClaimAndManyTimesWithout`.

Reproduce: `mvn -q install -DskipTests`, then `mvn -q -pl agreecache-bench exec:exec@jmh -Djmh.args=-t1` (or `-t8`), and the plain harness with
`mvn -q -pl agreecache-bench exec:java -Dbench.cpu="$(sysctl -n machdep.cpu.brand_string)"`.

## Status

Version 0.1.0-SNAPSHOT, a hardening of an early prototype. Core and protocol: tested as above, including leases.
`agreecache-valkey`: Lua store, pub/sub transport and leases verified against a real Valkey 8 (unit tests and the randomized harness, see Tests);
needs a single (non-cluster) server because the lease table is one key. Release profile: `mvn -Prelease verify` attaches sources and javadoc jars;
signing is the disabled `sign` profile.

## License

MIT, see [LICENSE](LICENSE). Bugs found in the original code and how they were proven: [docs/hardening-notes.md](docs/hardening-notes.md).
