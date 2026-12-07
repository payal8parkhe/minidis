package com.you.minidis.command;

import com.you.minidis.coordination.FencedLeaseManager;
import com.you.minidis.coordination.LockResult;
import com.you.minidis.coordination.ProtectedResourceManager;
import com.you.minidis.coordination.TtlLockManager;
import com.you.minidis.metrics.ServerMetrics;
import com.you.minidis.protocol.RespValue;
import com.you.minidis.server.ClientSession;
import com.you.minidis.store.DataType;
import com.you.minidis.store.SortedSetValue;
import com.you.minidis.store.StorageEngine;
import com.you.minidis.store.WrongTypeException;

import java.nio.charset.StandardCharsets;
import java.util.*;

/**
 * Central Redis-compatible command dispatcher.
 *
 * Implements standard Redis 7 command semantics across Strings, Keys/Expiry, Lists,
 * Hashes, Sets, Sorted Sets (ZSets), Transactions (MULTI/EXEC/DISCARD), Server/Client
 * introspection, and Minidis's Dual-Mode Distributed Coordination extensions.
 */
public class CommandRegistry {

    public static final RespValue OK = new RespValue.SimpleString("OK");
    public static final RespValue PONG = new RespValue.SimpleString("PONG");
    public static final RespValue QUEUED = new RespValue.SimpleString("QUEUED");
    public static final RespValue NULL_BULK = new RespValue.NullBulkString();
    public static final RespValue NULL_ARRAY = new RespValue.NullArray();
    public static final RespValue ZERO = new RespValue.IntegerNumber(0);
    public static final RespValue ONE = new RespValue.IntegerNumber(1);

    private final Map<String, Command> commands = new HashMap<>(128);

    public CommandRegistry() {
        registerConnectionAndServerCommands();
        registerStringCommands();
        registerKeyCommands();
        registerListCommands();
        registerHashCommands();
        registerSetCommands();
        registerSortedSetCommands();
        registerCoordinationCommands();
    }

    public static CommandRegistry createDefault() {
        return new CommandRegistry();
    }

    public Command lookup(String name) {
        if (name == null) return null;
        return commands.get(toUpperAscii(name));
    }

    public Set<String> registeredCommandNames() {
        return Collections.unmodifiableSet(commands.keySet());
    }

    /**
     * Full Redis dispatch pipeline with transaction support (MULTI/EXEC/DISCARD),
     * per-session CLIENT commands, WRONGTYPE mapping, and microsecond latency telemetry.
     */
    public RespValue dispatch(CommandContext ctx, ClientSession session, String rawCmdName, List<byte[]> args) {
        String upper = toUpperAscii(rawCmdName);
        long startNanos = System.nanoTime();
        RespValue reply;

        try {
            if ("MULTI".equals(upper)) {
                if (!args.isEmpty()) {
                    reply = wrongArity("multi");
                } else if (session.isInMulti()) {
                    reply = new RespValue.Error("ERR MULTI calls can not be nested");
                } else {
                    session.beginMulti();
                    reply = OK;
                }
            } else if ("DISCARD".equals(upper)) {
                if (!args.isEmpty()) {
                    reply = wrongArity("discard");
                } else if (!session.isInMulti()) {
                    reply = new RespValue.Error("ERR DISCARD without MULTI");
                } else {
                    session.clearMulti();
                    reply = OK;
                }
            } else if ("EXEC".equals(upper)) {
                if (!args.isEmpty()) {
                    reply = wrongArity("exec");
                } else if (!session.isInMulti()) {
                    reply = new RespValue.Error("ERR EXEC without MULTI");
                } else if (session.isMultiDirty()) {
                    session.clearMulti();
                    reply = new RespValue.Error("EXECABORT Transaction discarded because of previous errors.");
                } else {
                    List<ClientSession.QueuedCommand> queued = session.drainMultiQueue();
                    List<RespValue> replies = new ArrayList<>(queued.size());
                    for (var q : queued) {
                        replies.add(executeSingle(ctx, session, q.name(), q.args()));
                    }
                    reply = new RespValue.Array(replies);
                }
            } else if (session.isInMulti()) {
                if (lookup(upper) == null && !"CLIENT".equals(upper)) {
                    session.markMultiDirty();
                    reply = unknownCommand(rawCmdName);
                } else {
                    session.enqueue(upper, args);
                    reply = QUEUED;
                }
            } else {
                reply = executeSingle(ctx, session, upper, args);
            }
        } finally {
            long elapsed = System.nanoTime() - startNanos;
            ctx.metrics().recordCommand(upper, elapsed);
        }

        return reply;
    }

    private RespValue executeSingle(CommandContext ctx, ClientSession session, String upper, List<byte[]> args) {
        if ("CLIENT".equals(upper)) {
            return handleClientCommand(ctx, session, args);
        }
        if ("SELECT".equals(upper)) {
            if (args.size() != 1) return wrongArity("select");
            try {
                int db = Integer.parseInt(asString(args.getFirst()));
                if (db != 0) {
                    return new RespValue.Error("ERR DB index is out of range");
                }
                session.setSelectedDb(0);
                return OK;
            } catch (NumberFormatException e) {
                return new RespValue.Error("ERR value is not an integer or out of range");
            }
        }

        Command cmd = commands.get(upper);
        if (cmd == null) {
            return unknownCommand(upper);
        }

        try {
            return cmd.execute(ctx, args);
        } catch (WrongTypeException e) {
            return new RespValue.Error(WrongTypeException.MESSAGE);
        } catch (Exception e) {
            return new RespValue.Error("ERR " + (e.getMessage() != null ? e.getMessage() : "internal command error"));
        }
    }

    private RespValue handleClientCommand(CommandContext ctx, ClientSession session, List<byte[]> args) {
        if (args.isEmpty()) return wrongArity("client");
        String sub = toUpperAscii(asString(args.getFirst()));
        return switch (sub) {
            case "ID" -> new RespValue.IntegerNumber(session.getId());
            case "GETNAME" -> session.getName().isEmpty()
                    ? NULL_BULK
                    : bulk(session.getName());
            case "SETNAME" -> {
                if (args.size() != 2) yield wrongArity("client|setname");
                String name = asString(args.get(1));
                if (name.contains(" ") || name.contains("\n") || name.contains("\r")) {
                    yield new RespValue.Error("ERR Client names cannot contain spaces, newlines or special characters.");
                }
                session.setName(name);
                yield OK;
            }
            case "SETINFO" -> OK; // Redis 7.2+ Jedis / redis-cli handshake compatibility
            case "LIST" -> {
                String info = "id=" + session.getId()
                        + " name=" + session.getName()
                        + " db=" + session.getSelectedDb()
                        + " mode=" + ctx.config().concurrencyMode().label() + "\n";
                yield bulk(info);
            }
            default -> new RespValue.Error("ERR unknown subcommand '" + sub + "'. Try CLIENT HELP.");
        };
    }

    private void register(String name, Command command) {
        commands.put(toUpperAscii(name), command);
    }

    // =========================================================================
    // 1. CONNECTION & SERVER COMMANDS
    // =========================================================================

    private void registerConnectionAndServerCommands() {
        register("PING", (ctx, args) -> {
            if (args.isEmpty()) return PONG;
            if (args.size() == 1) return new RespValue.BulkString(args.getFirst());
            return wrongArity("ping");
        });

        register("ECHO", (ctx, args) -> {
            if (args.size() != 1) return wrongArity("echo");
            return new RespValue.BulkString(args.getFirst());
        });

        register("QUIT", (ctx, args) -> OK);

        // HELLO [protover] - cleanly advertises RESP2 so modern clients negotiate without error
        register("HELLO", (ctx, args) -> {
            if (!args.isEmpty()) {
                String ver = asString(args.getFirst());
                if ("3".equals(ver)) {
                    return new RespValue.Error("NOPROTO unsupported protocol version");
                }
                if (!"2".equals(ver)) {
                    return new RespValue.Error("NOPROTO unsupported protocol version");
                }
            }
            return new RespValue.Array(List.of(
                    bulk("server"), bulk("minidis"),
                    bulk("version"), bulk("3.0.0"),
                    bulk("proto"), new RespValue.IntegerNumber(2),
                    bulk("mode"), bulk(ctx.config().concurrencyMode().label()),
                    bulk("role"), bulk("master")
            ));
        });

        register("DBSIZE", (ctx, args) -> {
            if (!args.isEmpty()) return wrongArity("dbsize");
            return new RespValue.IntegerNumber(ctx.storage().dbsize());
        });

        register("FLUSHALL", (ctx, args) -> {
            ctx.storage().flushAll();
            return OK;
        });

        register("FLUSHDB", (ctx, args) -> {
            ctx.storage().flushAll();
            return OK;
        });

        register("TIME", (ctx, args) -> {
            if (!args.isEmpty()) return wrongArity("time");
            long nowMs = ctx.clock().nowMillis();
            long seconds = nowMs / 1000L;
            long micros = (nowMs % 1000L) * 1000L;
            return new RespValue.Array(List.of(
                    bulk(Long.toString(seconds)),
                    bulk(Long.toString(micros))
            ));
        });

        register("COMMAND", (ctx, args) -> {
            if (!args.isEmpty() && "COUNT".equalsIgnoreCase(asString(args.getFirst()))) {
                return new RespValue.IntegerNumber(commands.size());
            }
            return new RespValue.Array(List.of());
        });

        register("CONFIG", (ctx, args) -> {
            if (args.size() >= 2 && "GET".equalsIgnoreCase(asString(args.getFirst()))) {
                String param = asString(args.get(1)).toLowerCase(Locale.ROOT);
                List<RespValue> res = new ArrayList<>();
                if ("*".equals(param) || "maxclients".equals(param)) {
                    res.add(bulk("maxclients"));
                    res.add(bulk(Integer.toString(ctx.config().maxConnections())));
                }
                if ("*".equals(param) || "port".equals(param)) {
                    res.add(bulk("port"));
                    res.add(bulk(Integer.toString(ctx.config().port())));
                }
                if ("*".equals(param) || "concurrency-mode".equals(param)) {
                    res.add(bulk("concurrency-mode"));
                    res.add(bulk(ctx.config().concurrencyMode().label()));
                }
                if ("*".equals(param) || "save".equals(param)) {
                    res.add(bulk("save"));
                    res.add(bulk(""));
                }
                if ("*".equals(param) || "appendonly".equals(param)) {
                    res.add(bulk("appendonly"));
                    res.add(bulk("no"));
                }
                return new RespValue.Array(res);
            }
            return new RespValue.Error("ERR Unsupported CONFIG subcommand");
        });

        register("INFO", (ctx, args) -> {
            ServerMetrics m = ctx.metrics();
            Runtime rt = Runtime.getRuntime();
            long usedMem = rt.totalMemory() - rt.freeMemory();
            int dbKeys = ctx.storage().dbsize();
            int expires = ctx.storage().expiresCount();
            int osThreads = java.lang.management.ManagementFactory.getThreadMXBean().getThreadCount();
            boolean vtOn = ctx.config().concurrencyMode().name().equals("VIRTUAL_THREADS");

            String info = "# Server\r\n" +
                    "redis_version:7.2.0-minidis-3.0\r\n" +
                    "minidis_engine:pin-free-virtual-threads\r\n" +
                    "java_version:" + System.getProperty("java.version") + "\r\n" +
                    "os:" + System.getProperty("os.name") + " " + System.getProperty("os.arch") + "\r\n" +
                    "cpu_cores:" + rt.availableProcessors() + "\r\n" +
                    "tcp_port:" + ctx.config().port() + "\r\n" +
                    "uptime_in_seconds:" + m.uptimeSeconds() + "\r\n" +
                    "\r\n# Concurrency\r\n" +
                    "concurrency_mode:" + ctx.config().concurrencyMode().label() + "\r\n" +
                    "virtual_threads_enabled:" + (vtOn ? "1" : "0") + "\r\n" +
                    "active_virtual_threads:" + (vtOn ? m.getActiveConnections() : 0) + "\r\n" +
                    "peak_virtual_threads:" + (vtOn ? m.getPeakConnections() : 0) + "\r\n" +
                    "os_platform_threads:" + osThreads + "\r\n" +
                    "lock_stripes:" + ctx.storage().stripeCount() + "\r\n" +
                    "lock_free_read_hits:" + m.getLockFreeReadHits() + "\r\n" +
                    "\r\n# Clients\r\n" +
                    "connected_clients:" + m.getActiveConnections() + "\r\n" +
                    "peak_clients:" + m.getPeakConnections() + "\r\n" +
                    "maxclients:" + ctx.config().maxConnections() + "\r\n" +
                    "rejected_connections:" + m.getRejectedConnections() + "\r\n" +
                    "\r\n# Memory\r\n" +
                    "used_memory:" + usedMem + "\r\n" +
                    "used_memory_human:" + String.format(Locale.US, "%.2fM", usedMem / (1024.0 * 1024.0)) + "\r\n" +
                    "maxmemory:" + rt.maxMemory() + "\r\n" +
                    "\r\n# Stats\r\n" +
                    "total_connections_received:" + m.getTotalConnections() + "\r\n" +
                    "total_commands_processed:" + m.getTotalCommands() + "\r\n" +
                    "instantaneous_ops_per_sec:" + m.getCurrentOpsPerSec() + "\r\n" +
                    "latency_p50_us:" + m.getPercentileMicros(0.50) + "\r\n" +
                    "latency_p95_us:" + m.getPercentileMicros(0.95) + "\r\n" +
                    "latency_p99_us:" + m.getPercentileMicros(0.99) + "\r\n" +
                    "expired_keys_lazy:" + m.getLazyExpirations() + "\r\n" +
                    "expired_keys_active:" + m.getActiveExpirations() + "\r\n" +
                    "\r\n# Keyspace\r\n" +
                    (dbKeys > 0 ? ("db0:keys=" + dbKeys + ",expires=" + expires + ",avg_ttl=0\r\n") : "");
            return bulk(info);
        });
    }

    // =========================================================================
    // 2. STRING COMMANDS
    // =========================================================================

    private void registerStringCommands() {
        // SET key value [NX|XX] [GET] [EX sec | PX ms | EXAT ts | PXAT ms-ts | KEEPTTL]
        register("SET", (ctx, args) -> {
            if (args.size() < 2) return wrongArity("set");
            String key = asString(args.get(0));
            byte[] value = args.get(1);

            if (args.size() == 2) {
                ctx.storage().set(key, value, null);
                return OK;
            }

            boolean nx = false;
            boolean xx = false;
            boolean getOld = false;
            boolean keepTtl = false;
            Long expireAtEpochMs = null;
            int expireOptionsCount = 0;

            for (int i = 2; i < args.size(); i++) {
                String opt = toUpperAscii(asString(args.get(i)));
                switch (opt) {
                    case "NX" -> nx = true;
                    case "XX" -> xx = true;
                    case "GET" -> getOld = true;
                    case "KEEPTTL" -> {
                        keepTtl = true;
                        expireOptionsCount++;
                    }
                    case "EX" -> {
                        if (++i >= args.size()) return syntaxError();
                        long sec;
                        try {
                            sec = Long.parseLong(asString(args.get(i)));
                        } catch (NumberFormatException e) {
                            return notIntegerError();
                        }
                        if (sec <= 0) return new RespValue.Error("ERR invalid expire time in 'set' command");
                        expireAtEpochMs = ctx.clock().nowMillis() + sec * 1000L;
                        expireOptionsCount++;
                    }
                    case "PX" -> {
                        if (++i >= args.size()) return syntaxError();
                        long ms;
                        try {
                            ms = Long.parseLong(asString(args.get(i)));
                        } catch (NumberFormatException e) {
                            return notIntegerError();
                        }
                        if (ms <= 0) return new RespValue.Error("ERR invalid expire time in 'set' command");
                        expireAtEpochMs = ctx.clock().nowMillis() + ms;
                        expireOptionsCount++;
                    }
                    case "EXAT" -> {
                        if (++i >= args.size()) return syntaxError();
                        long ts;
                        try {
                            ts = Long.parseLong(asString(args.get(i)));
                        } catch (NumberFormatException e) {
                            return notIntegerError();
                        }
                        if (ts <= 0) return new RespValue.Error("ERR invalid expire time in 'set' command");
                        expireAtEpochMs = ts * 1000L;
                        expireOptionsCount++;
                    }
                    case "PXAT" -> {
                        if (++i >= args.size()) return syntaxError();
                        long ts;
                        try {
                            ts = Long.parseLong(asString(args.get(i)));
                        } catch (NumberFormatException e) {
                            return notIntegerError();
                        }
                        if (ts <= 0) return new RespValue.Error("ERR invalid expire time in 'set' command");
                        expireAtEpochMs = ts;
                        expireOptionsCount++;
                    }
                    default -> {
                        return syntaxError();
                    }
                }
            }

            if ((nx && xx) || expireOptionsCount > 1) {
                return syntaxError();
            }

            StorageEngine.SetResult res = ctx.storage().setAdvanced(key, value, expireAtEpochMs, keepTtl, nx, xx, getOld);
            if (getOld) {
                return res.previousValue() != null ? new RespValue.BulkString(res.previousValue()) : NULL_BULK;
            }
            return res.written() ? OK : NULL_BULK;
        });

        register("GET", (ctx, args) -> {
            if (args.size() != 1) return wrongArity("get");
            byte[] val = ctx.storage().get(asString(args.getFirst()));
            return val != null ? new RespValue.BulkString(val) : NULL_BULK;
        });

        register("GETDEL", (ctx, args) -> {
            if (args.size() != 1) return wrongArity("getdel");
            byte[] val = ctx.storage().getDel(asString(args.getFirst()));
            return val != null ? new RespValue.BulkString(val) : NULL_BULK;
        });

        register("GETSET", (ctx, args) -> {
            if (args.size() != 2) return wrongArity("getset");
            byte[] old = ctx.storage().getSet(asString(args.get(0)), args.get(1));
            return old != null ? new RespValue.BulkString(old) : NULL_BULK;
        });

        register("SETNX", (ctx, args) -> {
            if (args.size() != 2) return wrongArity("setnx");
            boolean set = ctx.storage().set(asString(args.get(0)), args.get(1), null, true, false);
            return set ? ONE : ZERO;
        });

        register("SETEX", (ctx, args) -> {
            if (args.size() != 3) return wrongArity("setex");
            try {
                long sec = Long.parseLong(asString(args.get(1)));
                if (sec <= 0) return new RespValue.Error("ERR invalid expire time in 'setex' command");
                ctx.storage().set(asString(args.get(0)), args.get(2), ctx.clock().nowMillis() + sec * 1000L);
                return OK;
            } catch (NumberFormatException e) {
                return notIntegerError();
            }
        });

        register("PSETEX", (ctx, args) -> {
            if (args.size() != 3) return wrongArity("psetex");
            try {
                long ms = Long.parseLong(asString(args.get(1)));
                if (ms <= 0) return new RespValue.Error("ERR invalid expire time in 'psetex' command");
                ctx.storage().set(asString(args.get(0)), args.get(2), ctx.clock().nowMillis() + ms);
                return OK;
            } catch (NumberFormatException e) {
                return notIntegerError();
            }
        });

        register("MGET", (ctx, args) -> {
            if (args.isEmpty()) return wrongArity("mget");
            List<String> keys = new ArrayList<>(args.size());
            for (byte[] a : args) keys.add(asString(a));
            List<byte[]> vals = ctx.storage().mget(keys);
            List<RespValue> replies = new ArrayList<>(vals.size());
            for (byte[] v : vals) {
                replies.add(v != null ? new RespValue.BulkString(v) : NULL_BULK);
            }
            return new RespValue.Array(replies);
        });

        register("MSET", (ctx, args) -> {
            if (args.isEmpty() || (args.size() % 2) != 0) return wrongArity("mset");
            List<Map.Entry<String, byte[]>> pairs = new ArrayList<>(args.size() / 2);
            for (int i = 0; i < args.size(); i += 2) {
                pairs.add(Map.entry(asString(args.get(i)), args.get(i + 1)));
            }
            ctx.storage().mset(pairs);
            return OK;
        });

        register("APPEND", (ctx, args) -> {
            if (args.size() != 2) return wrongArity("append");
            int len = ctx.storage().append(asString(args.get(0)), args.get(1));
            return new RespValue.IntegerNumber(len);
        });

        register("STRLEN", (ctx, args) -> {
            if (args.size() != 1) return wrongArity("strlen");
            return new RespValue.IntegerNumber(ctx.storage().strlen(asString(args.getFirst())));
        });

        register("INCR", (ctx, args) -> {
            if (args.size() != 1) return wrongArity("incr");
            try {
                return new RespValue.IntegerNumber(ctx.storage().incrBy(asString(args.getFirst()), 1L));
            } catch (NumberFormatException e) {
                return notIntegerError();
            } catch (ArithmeticException e) {
                return overflowError();
            }
        });

        register("DECR", (ctx, args) -> {
            if (args.size() != 1) return wrongArity("decr");
            try {
                return new RespValue.IntegerNumber(ctx.storage().incrBy(asString(args.getFirst()), -1L));
            } catch (NumberFormatException e) {
                return notIntegerError();
            } catch (ArithmeticException e) {
                return overflowError();
            }
        });

        register("INCRBY", (ctx, args) -> {
            if (args.size() != 2) return wrongArity("incrby");
            try {
                long delta = Long.parseLong(asString(args.get(1)));
                return new RespValue.IntegerNumber(ctx.storage().incrBy(asString(args.get(0)), delta));
            } catch (NumberFormatException e) {
                return notIntegerError();
            } catch (ArithmeticException e) {
                return overflowError();
            }
        });

        register("DECRBY", (ctx, args) -> {
            if (args.size() != 2) return wrongArity("decrby");
            try {
                long delta = Long.parseLong(asString(args.get(1)));
                long negDelta = Math.negateExact(delta);
                return new RespValue.IntegerNumber(ctx.storage().incrBy(asString(args.get(0)), negDelta));
            } catch (NumberFormatException e) {
                return notIntegerError();
            } catch (ArithmeticException e) {
                return overflowError();
            }
        });

        register("INCRBYFLOAT", (ctx, args) -> {
            if (args.size() != 2) return wrongArity("incrbyfloat");
            try {
                double delta = Double.parseDouble(asString(args.get(1)));
                String result = ctx.storage().incrByFloat(asString(args.get(0)), delta);
                return bulk(result);
            } catch (NumberFormatException e) {
                return new RespValue.Error("ERR value is not a valid float");
            } catch (ArithmeticException e) {
                return new RespValue.Error("ERR increment would produce NaN or Infinity");
            }
        });
    }

    // =========================================================================
    // 3. GENERIC KEY & EXPIRATION COMMANDS
    // =========================================================================

    private void registerKeyCommands() {
        Command delCmd = (ctx, args) -> {
            if (args.isEmpty()) return wrongArity("del");
            List<String> keys = new ArrayList<>(args.size());
            for (byte[] a : args) keys.add(asString(a));
            return new RespValue.IntegerNumber(ctx.storage().del(keys));
        };
        register("DEL", delCmd);
        register("UNLINK", delCmd);

        register("EXISTS", (ctx, args) -> {
            if (args.isEmpty()) return wrongArity("exists");
            List<String> keys = new ArrayList<>(args.size());
            for (byte[] a : args) keys.add(asString(a));
            return new RespValue.IntegerNumber(ctx.storage().exists(keys));
        });

        register("EXPIRE", (ctx, args) -> handleExpire(ctx, args, true, false, "expire"));
        register("PEXPIRE", (ctx, args) -> handleExpire(ctx, args, false, false, "pexpire"));
        register("EXPIREAT", (ctx, args) -> handleExpire(ctx, args, true, true, "expireat"));
        register("PEXPIREAT", (ctx, args) -> handleExpire(ctx, args, false, true, "pexpireat"));

        register("PERSIST", (ctx, args) -> {
            if (args.size() != 1) return wrongArity("persist");
            return ctx.storage().persist(asString(args.getFirst())) ? ONE : ZERO;
        });

        register("TTL", (ctx, args) -> {
            if (args.size() != 1) return wrongArity("ttl");
            return new RespValue.IntegerNumber(ctx.storage().ttl(asString(args.getFirst())));
        });

        register("PTTL", (ctx, args) -> {
            if (args.size() != 1) return wrongArity("pttl");
            return new RespValue.IntegerNumber(ctx.storage().pttl(asString(args.getFirst())));
        });

        register("TYPE", (ctx, args) -> {
            if (args.size() != 1) return wrongArity("type");
            DataType t = ctx.storage().type(asString(args.getFirst()));
            return new RespValue.SimpleString(t == null ? "none" : t.redisName());
        });

        register("KEYS", (ctx, args) -> {
            if (args.size() != 1) return wrongArity("keys");
            List<String> keys = ctx.storage().keys(asString(args.getFirst()));
            List<RespValue> res = new ArrayList<>(keys.size());
            for (String k : keys) res.add(bulk(k));
            return new RespValue.Array(res);
        });

        register("SCAN", (ctx, args) -> {
            if (args.isEmpty()) return wrongArity("scan");
            long cursor;
            try {
                cursor = Long.parseLong(asString(args.getFirst()));
            } catch (NumberFormatException e) {
                return new RespValue.Error("ERR invalid cursor");
            }
            String pattern = "*";
            int count = 10;
            for (int i = 1; i < args.size(); i++) {
                String opt = toUpperAscii(asString(args.get(i)));
                if ("MATCH".equals(opt)) {
                    if (++i >= args.size()) return syntaxError();
                    pattern = asString(args.get(i));
                } else if ("COUNT".equals(opt)) {
                    if (++i >= args.size()) return syntaxError();
                    try {
                        count = Integer.parseInt(asString(args.get(i)));
                        if (count <= 0) return syntaxError();
                    } catch (NumberFormatException e) {
                        return notIntegerError();
                    }
                } else {
                    return syntaxError();
                }
            }
            StorageEngine.ScanResult sr = ctx.storage().scan(cursor, pattern, count);
            List<RespValue> keyArr = new ArrayList<>(sr.keys().size());
            for (String k : sr.keys()) keyArr.add(bulk(k));
            return new RespValue.Array(List.of(bulk(Long.toString(sr.nextCursor())), new RespValue.Array(keyArr)));
        });

        register("RENAME", (ctx, args) -> {
            if (args.size() != 2) return wrongArity("rename");
            try {
                ctx.storage().rename(asString(args.get(0)), asString(args.get(1)), false);
                return OK;
            } catch (NoSuchElementException e) {
                return new RespValue.Error("ERR no such key");
            }
        });

        register("RENAMENX", (ctx, args) -> {
            if (args.size() != 2) return wrongArity("renamenx");
            try {
                boolean renamed = ctx.storage().rename(asString(args.get(0)), asString(args.get(1)), true);
                return renamed ? ONE : ZERO;
            } catch (NoSuchElementException e) {
                return new RespValue.Error("ERR no such key");
            }
        });

        register("RANDOMKEY", (ctx, args) -> {
            if (!args.isEmpty()) return wrongArity("randomkey");
            String k = ctx.storage().randomKey();
            return k != null ? bulk(k) : NULL_BULK;
        });
    }

    private RespValue handleExpire(CommandContext ctx, List<byte[]> args, boolean inSeconds, boolean absolute, String cmdName) {
        if (args.size() < 2 || args.size() > 3) return wrongArity(cmdName);
        String key = asString(args.get(0));
        long val;
        try {
            val = Long.parseLong(asString(args.get(1)));
        } catch (NumberFormatException e) {
            return notIntegerError();
        }
        boolean nx = false, xx = false, gt = false, lt = false;
        if (args.size() == 3) {
            String flag = toUpperAscii(asString(args.get(2)));
            switch (flag) {
                case "NX" -> nx = true;
                case "XX" -> xx = true;
                case "GT" -> gt = true;
                case "LT" -> lt = true;
                default -> {
                    return new RespValue.Error("ERR Unsupported option " + flag);
                }
            }
        }
        long now = ctx.clock().nowMillis();
        long expireAt;
        if (absolute) {
            expireAt = inSeconds ? (val * 1000L) : val;
        } else {
            expireAt = (val <= 0) ? now : now + (inSeconds ? val * 1000L : val);
        }
        return ctx.storage().pexpireAtAdvanced(key, expireAt, nx, xx, gt, lt) ? ONE : ZERO;
    }

    // =========================================================================
    // 4. LIST COMMANDS
    // =========================================================================

    private void registerListCommands() {
        register("LPUSH", (ctx, args) -> {
            if (args.size() < 2) return wrongArity("lpush");
            return new RespValue.IntegerNumber(ctx.storage().lpush(asString(args.get(0)), args.subList(1, args.size())));
        });

        register("RPUSH", (ctx, args) -> {
            if (args.size() < 2) return wrongArity("rpush");
            return new RespValue.IntegerNumber(ctx.storage().rpush(asString(args.get(0)), args.subList(1, args.size())));
        });

        register("LPOP", (ctx, args) -> handleListPop(ctx, args, true, "lpop"));
        register("RPOP", (ctx, args) -> handleListPop(ctx, args, false, "rpop"));

        register("LRANGE", (ctx, args) -> {
            if (args.size() != 3) return wrongArity("lrange");
            try {
                int start = Integer.parseInt(asString(args.get(1)));
                int stop = Integer.parseInt(asString(args.get(2)));
                List<byte[]> items = ctx.storage().lrange(asString(args.get(0)), start, stop);
                List<RespValue> res = new ArrayList<>(items.size());
                for (byte[] item : items) res.add(new RespValue.BulkString(item));
                return new RespValue.Array(res);
            } catch (NumberFormatException e) {
                return notIntegerError();
            }
        });

        register("LLEN", (ctx, args) -> {
            if (args.size() != 1) return wrongArity("llen");
            return new RespValue.IntegerNumber(ctx.storage().llen(asString(args.getFirst())));
        });

        register("LINDEX", (ctx, args) -> {
            if (args.size() != 2) return wrongArity("lindex");
            try {
                int idx = Integer.parseInt(asString(args.get(1)));
                byte[] val = ctx.storage().lindex(asString(args.get(0)), idx);
                return val != null ? new RespValue.BulkString(val) : NULL_BULK;
            } catch (NumberFormatException e) {
                return notIntegerError();
            }
        });

        register("LSET", (ctx, args) -> {
            if (args.size() != 3) return wrongArity("lset");
            try {
                int idx = Integer.parseInt(asString(args.get(1)));
                ctx.storage().lset(asString(args.get(0)), idx, args.get(2));
                return OK;
            } catch (NumberFormatException e) {
                return notIntegerError();
            } catch (NoSuchElementException | IndexOutOfBoundsException e) {
                return new RespValue.Error(e.getMessage());
            }
        });
    }

    private RespValue handleListPop(CommandContext ctx, List<byte[]> args, boolean left, String cmdName) {
        if (args.isEmpty() || args.size() > 2) return wrongArity(cmdName);
        String key = asString(args.get(0));
        if (args.size() == 1) {
            List<byte[]> popped = left ? ctx.storage().lpop(key, 1) : ctx.storage().rpop(key, 1);
            if (popped == null || popped.isEmpty()) return NULL_BULK;
            return new RespValue.BulkString(popped.getFirst());
        }
        int count;
        try {
            count = Integer.parseInt(asString(args.get(1)));
            if (count < 0) return new RespValue.Error("ERR value is out of range, must be positive");
        } catch (NumberFormatException e) {
            return notIntegerError();
        }
        List<byte[]> popped = left ? ctx.storage().lpop(key, count) : ctx.storage().rpop(key, count);
        if (popped == null) return NULL_ARRAY;
        List<RespValue> res = new ArrayList<>(popped.size());
        for (byte[] b : popped) res.add(new RespValue.BulkString(b));
        return new RespValue.Array(res);
    }

    // =========================================================================
    // 5. HASH COMMANDS
    // =========================================================================

    private void registerHashCommands() {
        register("HSET", (ctx, args) -> {
            if (args.size() < 3 || (args.size() - 1) % 2 != 0) return wrongArity("hset");
            String key = asString(args.get(0));
            List<Map.Entry<String, byte[]>> pairs = new ArrayList<>((args.size() - 1) / 2);
            for (int i = 1; i < args.size(); i += 2) {
                pairs.add(Map.entry(asString(args.get(i)), args.get(i + 1)));
            }
            return new RespValue.IntegerNumber(ctx.storage().hset(key, pairs));
        });

        register("HMSET", (ctx, args) -> {
            if (args.size() < 3 || (args.size() - 1) % 2 != 0) return wrongArity("hmset");
            String key = asString(args.get(0));
            List<Map.Entry<String, byte[]>> pairs = new ArrayList<>((args.size() - 1) / 2);
            for (int i = 1; i < args.size(); i += 2) {
                pairs.add(Map.entry(asString(args.get(i)), args.get(i + 1)));
            }
            ctx.storage().hset(key, pairs);
            return OK;
        });

        register("HGET", (ctx, args) -> {
            if (args.size() != 2) return wrongArity("hget");
            byte[] v = ctx.storage().hget(asString(args.get(0)), asString(args.get(1)));
            return v != null ? new RespValue.BulkString(v) : NULL_BULK;
        });

        register("HMGET", (ctx, args) -> {
            if (args.size() < 2) return wrongArity("hmget");
            List<String> fields = new ArrayList<>(args.size() - 1);
            for (int i = 1; i < args.size(); i++) fields.add(asString(args.get(i)));
            List<byte[]> vals = ctx.storage().hmget(asString(args.get(0)), fields);
            List<RespValue> res = new ArrayList<>(vals.size());
            for (byte[] v : vals) res.add(v != null ? new RespValue.BulkString(v) : NULL_BULK);
            return new RespValue.Array(res);
        });

        register("HDEL", (ctx, args) -> {
            if (args.size() < 2) return wrongArity("hdel");
            List<String> fields = new ArrayList<>(args.size() - 1);
            for (int i = 1; i < args.size(); i++) fields.add(asString(args.get(i)));
            return new RespValue.IntegerNumber(ctx.storage().hdel(asString(args.get(0)), fields));
        });

        register("HEXISTS", (ctx, args) -> {
            if (args.size() != 2) return wrongArity("hexists");
            return ctx.storage().hexists(asString(args.get(0)), asString(args.get(1))) ? ONE : ZERO;
        });

        register("HGETALL", (ctx, args) -> {
            if (args.size() != 1) return wrongArity("hgetall");
            Map<String, byte[]> map = ctx.storage().hgetAll(asString(args.getFirst()));
            List<RespValue> res = new ArrayList<>(map.size() * 2);
            for (var e : map.entrySet()) {
                res.add(bulk(e.getKey()));
                res.add(new RespValue.BulkString(e.getValue()));
            }
            return new RespValue.Array(res);
        });

        register("HKEYS", (ctx, args) -> {
            if (args.size() != 1) return wrongArity("hkeys");
            Map<String, byte[]> map = ctx.storage().hgetAll(asString(args.getFirst()));
            List<RespValue> res = new ArrayList<>(map.size());
            for (String k : map.keySet()) res.add(bulk(k));
            return new RespValue.Array(res);
        });

        register("HVALS", (ctx, args) -> {
            if (args.size() != 1) return wrongArity("hvals");
            Map<String, byte[]> map = ctx.storage().hgetAll(asString(args.getFirst()));
            List<RespValue> res = new ArrayList<>(map.size());
            for (byte[] v : map.values()) res.add(new RespValue.BulkString(v));
            return new RespValue.Array(res);
        });

        register("HLEN", (ctx, args) -> {
            if (args.size() != 1) return wrongArity("hlen");
            return new RespValue.IntegerNumber(ctx.storage().hlen(asString(args.getFirst())));
        });

        register("HINCRBY", (ctx, args) -> {
            if (args.size() != 3) return wrongArity("hincrby");
            try {
                long delta = Long.parseLong(asString(args.get(2)));
                long next = ctx.storage().hincrBy(asString(args.get(0)), asString(args.get(1)), delta);
                return new RespValue.IntegerNumber(next);
            } catch (NumberFormatException e) {
                return new RespValue.Error("ERR hash value is not an integer");
            } catch (ArithmeticException e) {
                return overflowError();
            }
        });
    }

    // =========================================================================
    // 6. SET COMMANDS
    // =========================================================================

    private void registerSetCommands() {
        register("SADD", (ctx, args) -> {
            if (args.size() < 2) return wrongArity("sadd");
            List<String> members = new ArrayList<>(args.size() - 1);
            for (int i = 1; i < args.size(); i++) members.add(asString(args.get(i)));
            return new RespValue.IntegerNumber(ctx.storage().sadd(asString(args.get(0)), members));
        });

        register("SREM", (ctx, args) -> {
            if (args.size() < 2) return wrongArity("srem");
            List<String> members = new ArrayList<>(args.size() - 1);
            for (int i = 1; i < args.size(); i++) members.add(asString(args.get(i)));
            return new RespValue.IntegerNumber(ctx.storage().srem(asString(args.get(0)), members));
        });

        register("SISMEMBER", (ctx, args) -> {
            if (args.size() != 2) return wrongArity("sismember");
            return ctx.storage().sismember(asString(args.get(0)), asString(args.get(1))) ? ONE : ZERO;
        });

        register("SMEMBERS", (ctx, args) -> {
            if (args.size() != 1) return wrongArity("smembers");
            Set<String> members = ctx.storage().smembers(asString(args.getFirst()));
            List<RespValue> res = new ArrayList<>(members.size());
            for (String m : members) res.add(bulk(m));
            return new RespValue.Array(res);
        });

        register("SCARD", (ctx, args) -> {
            if (args.size() != 1) return wrongArity("scard");
            return new RespValue.IntegerNumber(ctx.storage().scard(asString(args.getFirst())));
        });

        register("SPOP", (ctx, args) -> {
            if (args.isEmpty() || args.size() > 2) return wrongArity("spop");
            String key = asString(args.get(0));
            if (args.size() == 1) {
                List<String> popped = ctx.storage().spop(key, 1);
                return popped.isEmpty() ? NULL_BULK : bulk(popped.getFirst());
            }
            try {
                int count = Integer.parseInt(asString(args.get(1)));
                if (count < 0) return new RespValue.Error("ERR value is out of range, must be positive");
                List<String> popped = ctx.storage().spop(key, count);
                List<RespValue> res = new ArrayList<>(popped.size());
                for (String s : popped) res.add(bulk(s));
                return new RespValue.Array(res);
            } catch (NumberFormatException e) {
                return notIntegerError();
            }
        });

        register("SINTER", (ctx, args) -> {
            if (args.isEmpty()) return wrongArity("sinter");
            List<String> keys = new ArrayList<>(args.size());
            for (byte[] a : args) keys.add(asString(a));
            Set<String> set = ctx.storage().sinter(keys);
            List<RespValue> res = new ArrayList<>(set.size());
            for (String s : set) res.add(bulk(s));
            return new RespValue.Array(res);
        });

        register("SUNION", (ctx, args) -> {
            if (args.isEmpty()) return wrongArity("sunion");
            List<String> keys = new ArrayList<>(args.size());
            for (byte[] a : args) keys.add(asString(a));
            Set<String> set = ctx.storage().sunion(keys);
            List<RespValue> res = new ArrayList<>(set.size());
            for (String s : set) res.add(bulk(s));
            return new RespValue.Array(res);
        });

        register("SDIFF", (ctx, args) -> {
            if (args.isEmpty()) return wrongArity("sdiff");
            List<String> keys = new ArrayList<>(args.size());
            for (byte[] a : args) keys.add(asString(a));
            Set<String> set = ctx.storage().sdiff(keys);
            List<RespValue> res = new ArrayList<>(set.size());
            for (String s : set) res.add(bulk(s));
            return new RespValue.Array(res);
        });
    }

    // =========================================================================
    // 7. SORTED SET (ZSET) COMMANDS
    // =========================================================================

    private void registerSortedSetCommands() {
        // ZADD key [NX|XX] [GT|LT] [CH] score member [score member ...]
        register("ZADD", (ctx, args) -> {
            if (args.size() < 3) return wrongArity("zadd");
            String key = asString(args.get(0));
            boolean nx = false, xx = false, gt = false, lt = false, ch = false;
            int idx = 1;
            while (idx < args.size()) {
                String token = toUpperAscii(asString(args.get(idx)));
                switch (token) {
                    case "NX" -> { nx = true; idx++; }
                    case "XX" -> { xx = true; idx++; }
                    case "GT" -> { gt = true; idx++; }
                    case "LT" -> { lt = true; idx++; }
                    case "CH" -> { ch = true; idx++; }
                    default -> {
                        // Start of score/member pairs
                        idx = -idx - 1;
                    }
                }
                if (idx < 0) {
                    idx = -idx - 1;
                    break;
                }
            }
            if ((nx && xx) || (gt && lt) || (nx && (gt || lt))) {
                return new RespValue.Error("ERR XX and NX options at the same time are not compatible");
            }
            int remaining = args.size() - idx;
            if (remaining < 2 || remaining % 2 != 0) return syntaxError();

            List<SortedSetValue.Entry> entries = new ArrayList<>(remaining / 2);
            for (int i = idx; i < args.size(); i += 2) {
                double score;
                try {
                    score = Double.parseDouble(asString(args.get(i)));
                    if (Double.isNaN(score)) return new RespValue.Error("ERR value is not a valid float");
                } catch (NumberFormatException e) {
                    return new RespValue.Error("ERR value is not a valid float");
                }
                entries.add(new SortedSetValue.Entry(asString(args.get(i + 1)), score));
            }
            return new RespValue.IntegerNumber(ctx.storage().zadd(key, entries, nx, xx, gt, lt, ch));
        });

        register("ZREM", (ctx, args) -> {
            if (args.size() < 2) return wrongArity("zrem");
            List<String> members = new ArrayList<>(args.size() - 1);
            for (int i = 1; i < args.size(); i++) members.add(asString(args.get(i)));
            return new RespValue.IntegerNumber(ctx.storage().zrem(asString(args.get(0)), members));
        });

        register("ZSCORE", (ctx, args) -> {
            if (args.size() != 2) return wrongArity("zscore");
            Double score = ctx.storage().zscore(asString(args.get(0)), asString(args.get(1)));
            return score != null ? bulk(StorageEngine.formatRedisFloat(score)) : NULL_BULK;
        });

        register("ZRANK", (ctx, args) -> {
            if (args.size() != 2) return wrongArity("zrank");
            Long rank = ctx.storage().zrank(asString(args.get(0)), asString(args.get(1)), false);
            return rank != null ? new RespValue.IntegerNumber(rank) : NULL_BULK;
        });

        register("ZREVRANK", (ctx, args) -> {
            if (args.size() != 2) return wrongArity("zrevrank");
            Long rank = ctx.storage().zrank(asString(args.get(0)), asString(args.get(1)), true);
            return rank != null ? new RespValue.IntegerNumber(rank) : NULL_BULK;
        });

        register("ZRANGE", (ctx, args) -> handleZRange(ctx, args, false, "zrange"));
        register("ZREVRANGE", (ctx, args) -> handleZRange(ctx, args, true, "zrevrange"));

        register("ZCARD", (ctx, args) -> {
            if (args.size() != 1) return wrongArity("zcard");
            return new RespValue.IntegerNumber(ctx.storage().zcard(asString(args.getFirst())));
        });

        register("ZINCRBY", (ctx, args) -> {
            if (args.size() != 3) return wrongArity("zincrby");
            try {
                double delta = Double.parseDouble(asString(args.get(1)));
                double score = ctx.storage().zincrBy(asString(args.get(0)), asString(args.get(2)), delta);
                return bulk(StorageEngine.formatRedisFloat(score));
            } catch (NumberFormatException e) {
                return new RespValue.Error("ERR value is not a valid float");
            }
        });
    }

    private RespValue handleZRange(CommandContext ctx, List<byte[]> args, boolean defaultRev, String cmdName) {
        if (args.size() < 3) return wrongArity(cmdName);
        String key = asString(args.get(0));
        int start, stop;
        try {
            start = Integer.parseInt(asString(args.get(1)));
            stop = Integer.parseInt(asString(args.get(2)));
        } catch (NumberFormatException e) {
            return notIntegerError();
        }
        boolean rev = defaultRev;
        boolean withScores = false;
        for (int i = 3; i < args.size(); i++) {
            String opt = toUpperAscii(asString(args.get(i)));
            if ("REV".equals(opt)) rev = true;
            else if ("WITHSCORES".equals(opt)) withScores = true;
            else return syntaxError();
        }
        List<SortedSetValue.Entry> entries = ctx.storage().zrange(key, start, stop, rev);
        List<RespValue> res = new ArrayList<>(withScores ? entries.size() * 2 : entries.size());
        for (SortedSetValue.Entry e : entries) {
            res.add(bulk(e.member()));
            if (withScores) {
                res.add(bulk(StorageEngine.formatRedisFloat(e.score())));
            }
        }
        return new RespValue.Array(res);
    }

    // =========================================================================
    // 8. NOVEL DUAL-MODE DISTRIBUTED COORDINATION COMMANDS
    // =========================================================================

    private void registerCoordinationCommands() {
        register("LOCK.ACQUIRE", (ctx, args) -> {
            if (args.size() != 3) return wrongArity("lock.acquire");
            try {
                LockResult result = ctx.ttlLockManager().acquire(
                        asString(args.get(0)), asString(args.get(1)), Long.parseLong(asString(args.get(2))));
                return result.acquired() ? OK : NULL_BULK;
            } catch (NumberFormatException e) {
                return notIntegerError();
            }
        });

        register("LOCK.RENEW", (ctx, args) -> {
            if (args.size() != 3) return wrongArity("lock.renew");
            try {
                boolean renewed = ctx.ttlLockManager().renew(
                        asString(args.get(0)), asString(args.get(1)), 0L, Long.parseLong(asString(args.get(2))));
                return renewed ? ONE : ZERO;
            } catch (NumberFormatException e) {
                return notIntegerError();
            }
        });

        register("LOCK.RELEASE", (ctx, args) -> {
            if (args.size() != 2) return wrongArity("lock.release");
            boolean released = ctx.ttlLockManager().release(asString(args.get(0)), asString(args.get(1)), 0L);
            return released ? ONE : ZERO;
        });

        register("LOCK.STATUS", (ctx, args) -> {
            if (args.size() != 1) return wrongArity("lock.status");
            TtlLockManager.LockStatus st = ctx.ttlLockManager().status(asString(args.getFirst()));
            if (!st.locked()) return NULL_BULK;
            return new RespValue.Array(List.of(
                    bulk("owner"), bulk(st.owner()),
                    bulk("remaining_ms"), new RespValue.IntegerNumber(st.remainingMs())
            ));
        });

        register("LEASE.ACQUIRE", (ctx, args) -> {
            if (args.size() != 3) return wrongArity("lease.acquire");
            try {
                LockResult result = ctx.fencedLeaseManager().acquire(
                        asString(args.get(0)), asString(args.get(1)), Long.parseLong(asString(args.get(2))));
                return result.acquired() ? new RespValue.IntegerNumber(result.fencingToken()) : NULL_BULK;
            } catch (NumberFormatException e) {
                return notIntegerError();
            }
        });

        register("LEASE.RENEW", (ctx, args) -> {
            if (args.size() != 4) return wrongArity("lease.renew");
            try {
                boolean renewed = ctx.fencedLeaseManager().renew(
                        asString(args.get(0)), asString(args.get(1)),
                        Long.parseLong(asString(args.get(2))), Long.parseLong(asString(args.get(3))));
                return renewed ? ONE : ZERO;
            } catch (NumberFormatException e) {
                return notIntegerError();
            }
        });

        register("LEASE.RELEASE", (ctx, args) -> {
            if (args.size() != 3) return wrongArity("lease.release");
            try {
                boolean released = ctx.fencedLeaseManager().release(
                        asString(args.get(0)), asString(args.get(1)), Long.parseLong(asString(args.get(2))));
                return released ? ONE : ZERO;
            } catch (NumberFormatException e) {
                return notIntegerError();
            }
        });

        register("LEASE.STATUS", (ctx, args) -> {
            if (args.size() != 1) return wrongArity("lease.status");
            FencedLeaseManager.LeaseStatus st = ctx.fencedLeaseManager().status(asString(args.getFirst()));
            if (!st.leased()) return NULL_BULK;
            return new RespValue.Array(List.of(
                    bulk("owner"), bulk(st.owner()),
                    bulk("token"), new RespValue.IntegerNumber(st.fencingToken()),
                    bulk("remaining_ms"), new RespValue.IntegerNumber(st.remainingMs())
            ));
        });

        register("RESOURCE.WRITE", (ctx, args) -> {
            if (args.size() != 3) return wrongArity("resource.write");
            try {
                String resource = asString(args.get(0));
                long token = Long.parseLong(asString(args.get(1)));
                byte[] data = args.get(2);
                ProtectedResourceManager.WriteResult writeRes = ctx.protectedResourceManager().write(resource, token, data);
                return writeRes.accepted()
                        ? new RespValue.SimpleString("ACCEPTED")
                        : new RespValue.Error(writeRes.message());
            } catch (NumberFormatException e) {
                return notIntegerError();
            }
        });

        register("RESOURCE.UNCONDITIONAL_WRITE", (ctx, args) -> {
            if (args.size() != 2) return wrongArity("resource.unconditional_write");
            ctx.protectedResourceManager().unconditionalWrite(asString(args.get(0)), args.get(1));
            return new RespValue.SimpleString("ACCEPTED");
        });

        register("RESOURCE.READ", (ctx, args) -> {
            if (args.size() != 1) return wrongArity("resource.read");
            byte[] data = ctx.protectedResourceManager().read(asString(args.getFirst()));
            return data != null ? new RespValue.BulkString(data) : NULL_BULK;
        });

        register("RESOURCE.INFO", (ctx, args) -> {
            if (args.size() != 1) return wrongArity("resource.info");
            String resource = asString(args.getFirst());
            long highest = ctx.protectedResourceManager().getHighestAcceptedToken(resource);
            byte[] data = ctx.protectedResourceManager().read(resource);
            return new RespValue.Array(List.of(
                    bulk("highest_token"), new RespValue.IntegerNumber(highest),
                    bulk("data"), data != null ? new RespValue.BulkString(data) : NULL_BULK
            ));
        });
    }

    // =========================================================================
    // HELPERS
    // =========================================================================

    private static String asString(byte[] bytes) {
        return new String(bytes, StandardCharsets.UTF_8);
    }

    private static RespValue.BulkString bulk(String s) {
        return new RespValue.BulkString(s.getBytes(StandardCharsets.UTF_8));
    }

    private static String toUpperAscii(String s) {
        int len = s.length();
        for (int i = 0; i < len; i++) {
            char c = s.charAt(i);
            if (c >= 'a' && c <= 'z') {
                char[] chars = s.toCharArray();
                for (int j = i; j < len; j++) {
                    char cj = chars[j];
                    if (cj >= 'a' && cj <= 'z') {
                        chars[j] = (char) (cj - 32);
                    }
                }
                return new String(chars);
            }
        }
        return s;
    }

    private static RespValue unknownCommand(String cmd) {
        return new RespValue.Error("ERR unknown command '" + cmd + "'");
    }

    private static RespValue wrongArity(String cmd) {
        return new RespValue.Error("ERR wrong number of arguments for '" + cmd + "' command");
    }

    private static RespValue syntaxError() {
        return new RespValue.Error("ERR syntax error");
    }

    private static RespValue notIntegerError() {
        return new RespValue.Error("ERR value is not an integer or out of range");
    }

    private static RespValue overflowError() {
        return new RespValue.Error("ERR increment or decrement would overflow");
    }
}
