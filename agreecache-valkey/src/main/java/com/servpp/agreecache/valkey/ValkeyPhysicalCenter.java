package com.servpp.agreecache.valkey;

import com.servpp.agreecache.api.ICacheData;
import com.servpp.agreecache.center.IPhysicalCenter;
import com.servpp.agreecache.center.KeyRecord;
import com.servpp.agreecache.center.Phase;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;

import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Center store in Valkey (or any Redis-compatible server with Lua). Every state transition is one Lua
 * script, so it is atomic and linearizable across all centers and clients sharing the server.
 *
 * <p>Per key three Valkey keys share a hash tag, so they live in the same cluster slot:
 * {@code ac:{key}:r} (hash: phase, epoch, ticket, cycle, data), {@code :m} (member set), {@code :a} (ack set).
 *
 * <p>Configure the server with {@code maxmemory-policy noeviction} (or no maxmemory): protocol state
 * must never be evicted.
 */
public class ValkeyPhysicalCenter implements IPhysicalCenter {
    private static final String INIT =
            "if redis.call('EXISTS',KEYS[1])==0 then redis.call('HSET',KEYS[1],'phase','D','epoch',1,'ticket',0,'cycle',0) end\n";

    private static final String BEGIN = INIT + """
            local ph = redis.call('HGET',KEYS[1],'phase')
            local code
            if ph=='V' then
              redis.call('HSET',KEYS[1],'phase','P'); redis.call('HINCRBY',KEYS[1],'cycle',1); redis.call('DEL',KEYS[3]); code=1
            elseif ph=='P' then code=2
            else redis.call('HINCRBY',KEYS[1],'ticket',1); redis.call('HSET',KEYS[1],'claim',0); code=3 end
            return {code, unpack(redis.call('HGETALL',KEYS[1]))}
            """;
    private static final String NOW = "local t = redis.call('TIME'); local now = t[1]*1000 + math.floor(t[2]/1000)\n";
    private static final String REGISTER = NOW
            + "redis.call('SADD',KEYS[2],ARGV[1]); redis.call('SREM',KEYS[3],ARGV[1]); redis.call('HSET',KEYS[4],ARGV[1],now); return 1";
    private static final String RENEW = NOW + "redis.call('HSET',KEYS[4],ARGV[1],now); return 1";
    private static final String UNREGISTER =
            "redis.call('SREM',KEYS[2],ARGV[1]); redis.call('SREM',KEYS[3],ARGV[1]); redis.call('HDEL',KEYS[4],ARGV[1]); return 1";
    private static final String ACK = """
            if redis.call('HGET',KEYS[1],'cycle')==ARGV[1] and redis.call('SISMEMBER',KEYS[2],ARGV[2])==1 then
              redis.call('SADD',KEYS[3],ARGV[2]) end
            return 1
            """;
    private static final String PENDING = """
            if redis.call('HGET',KEYS[1],'cycle')~=ARGV[1] then return {} end
            return redis.call('SDIFF',KEYS[2],KEYS[3])
            """;
    // ARGV: 1 cycle, 2 force, 3 lease+margin in ms (0 = leases off). A pending member whose last renewal (server clock)
    // is older than lease+margin counts as acknowledged: it has stopped serving.
    private static final String FLIP = NOW + """
            if redis.call('HGET',KEYS[1],'phase')~='P' or redis.call('HGET',KEYS[1],'cycle')~=ARGV[1] then return 0 end
            if ARGV[2]~='1' then
              local lease = tonumber(ARGV[3])
              for _, m in ipairs(redis.call('SDIFF',KEYS[2],KEYS[3])) do
                local last = redis.call('HGET',KEYS[4],m)
                if lease == 0 or (not last) or (now - tonumber(last) <= lease) then return 0 end
              end
            end
            redis.call('HSET',KEYS[1],'phase','D','claim',0); redis.call('HDEL',KEYS[1],'data')
            redis.call('HINCRBY',KEYS[1],'ticket',1)
            return redis.call('HINCRBY',KEYS[1],'epoch',1)
            """;
    private static final String CLAIM = INIT + NOW + """
            local ok = 0
            if redis.call('HGET',KEYS[1],'phase')=='D' then
              local c = tonumber(redis.call('HGET',KEYS[1],'claim') or '0')
              if c == 0 or now >= c then redis.call('HSET',KEYS[1],'claim',now + tonumber(ARGV[1])); ok = 1 end
            end
            return {ok, unpack(redis.call('HGETALL',KEYS[1]))}
            """;
    private static final String PUT = INIT + """
            local ok = 0
            if redis.call('HGET',KEYS[1],'phase')=='D' and redis.call('HGET',KEYS[1],'ticket')==ARGV[1] then
              redis.call('HSET',KEYS[1],'phase','V','data',ARGV[2]); ok=1 end
            return {ok, unpack(redis.call('HGETALL',KEYS[1]))}
            """;

    private final RedisCommands<String, String> cmd;
    private final String ns;
    private final ICacheDataCodec codec;
    private volatile long leaseMillis = 0;

    public ValkeyPhysicalCenter(StatefulRedisConnection<String, String> connection, String namespace, ICacheDataCodec codec) {
        this.cmd = connection.sync();
        this.ns = namespace;
        this.codec = codec;
    }

    /**
     * Enable lease based failure detection, judged on the Valkey server's clock (one clock for everybody):
     * see {@link com.servpp.agreecache.store.AbstractPhysicalCenter#setLease}. Needs a single (non-cluster)
     * deployment because the lease table is one key.
     */
    public ValkeyPhysicalCenter setLease(Duration lease, Duration margin) {
        this.leaseMillis = lease.toMillis() + margin.toMillis();
        return this;
    }

    private String leasesKey() {
        return ns + ":leases";
    }

    private String rec(String key) {
        return ns + ":{" + key + "}:r";
    }

    private String mem(String key) {
        return ns + ":{" + key + "}:m";
    }

    private String ack(String key) {
        return ns + ":{" + key + "}:a";
    }

    private String clientKeys(String client) {
        return ns + ":client:" + client;
    }

    private String[] keys(String key) {
        return new String[]{rec(key), mem(key), ack(key), leasesKey()};
    }

    @SuppressWarnings("unchecked")
    private <T> T eval(String script, ScriptOutputType type, String key, String... args) {
        return (T) cmd.eval(script, type, keys(key), args);
    }

    /** Parse a flat field/value list (HGETALL reply) starting at {@code from}. */
    private KeyRecord parse(List<Object> flat, int from) {
        Map<String, String> m = new HashMap<>();
        for (int i = from; i + 1 < flat.size(); i += 2) {
            m.put(String.valueOf(flat.get(i)), String.valueOf(flat.get(i + 1)));
        }
        if (m.isEmpty()) {
            return new KeyRecord(Phase.DIRTY, 1, null, 0, 0);
        }
        Phase phase = switch (m.get("phase")) {
            case "V" -> Phase.VALID;
            case "P" -> Phase.PREPARING;
            default -> Phase.DIRTY;
        };
        String d = m.get("data");
        return new KeyRecord(phase, Long.parseLong(m.get("epoch")), phase == Phase.DIRTY || d == null ? null : codec.decode(d),
                Long.parseLong(m.get("ticket")), Long.parseLong(m.get("cycle")));
    }

    @Override
    public KeyRecord read(String key) {
        Map<String, String> h = cmd.hgetall(rec(key));
        List<Object> flat = new java.util.ArrayList<>();
        h.forEach((k, v) -> {
            flat.add(k);
            flat.add(v);
        });
        return parse(flat, 0);
    }

    @Override
    public void register(String client, String key) {
        cmd.sadd(clientKeys(client), key);              // index first: a crash in between leaves a harmless extra entry
        eval(REGISTER, ScriptOutputType.INTEGER, key, client);
    }

    @Override
    public void renewLease(String client) {
        eval(RENEW, ScriptOutputType.INTEGER, "-", client);
    }

    @Override
    public Set<String> unregister(String client) {
        Set<String> keys = cmd.smembers(clientKeys(client));
        for (String key : keys) {
            eval(UNREGISTER, ScriptOutputType.INTEGER, key, client);
        }
        cmd.del(clientKeys(client));
        return new HashSet<>(keys);
    }

    @Override
    public BeginResult beginCycle(String key) {
        List<Object> r = eval(BEGIN, ScriptOutputType.MULTI, key);
        Outcome o = switch (((Long) r.get(0)).intValue()) {
            case 1 -> Outcome.STARTED;
            case 2 -> Outcome.COALESCED;
            default -> Outcome.INVALIDATED_DIRTY;
        };
        return new BeginResult(o, parse(r, 1));
    }

    @Override
    public void ack(String key, long cycle, String client) {
        eval(ACK, ScriptOutputType.INTEGER, key, Long.toString(cycle), client);
    }

    @Override
    public Set<String> pendingAcks(String key, long cycle) {
        List<Object> r = eval(PENDING, ScriptOutputType.MULTI, key, Long.toString(cycle));
        Set<String> s = new HashSet<>();
        for (Object o : r) {
            s.add(String.valueOf(o));
        }
        return s;
    }

    @Override
    public long flip(String key, long cycle, boolean force) {
        Long r = eval(FLIP, ScriptOutputType.INTEGER, key, Long.toString(cycle), force ? "1" : "0", Long.toString(leaseMillis));
        return r;
    }

    @Override
    public ClaimResult claimLoad(String key, Duration claimFor) {
        List<Object> r = eval(CLAIM, ScriptOutputType.MULTI, key, Long.toString(Math.max(1, claimFor.toMillis())));
        return new ClaimResult(((Long) r.get(0)) == 1L, parse(r, 1));
    }

    @Override
    public PutResult put(String key, long ticket, ICacheData data) {
        List<Object> r = eval(PUT, ScriptOutputType.MULTI, key, Long.toString(ticket), codec.encode(data));
        return new PutResult(((Long) r.get(0)) == 1L, parse(r, 1));
    }
}
