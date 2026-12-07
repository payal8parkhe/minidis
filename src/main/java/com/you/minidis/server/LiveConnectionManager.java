package com.you.minidis.server;

import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Opens and manages real keep-alive TCP connections against this Minidis server's
 * RESP2 TCP port so users can directly spawn, inspect, load-test, and close hundreds
 * of real {@code minidis-vt-*} server Virtual Threads from the Console (both locally
 * and when hosted on Render).
 */
public final class LiveConnectionManager implements AutoCloseable {

    public static final int MAX_LIVE_CONNECTIONS = 1000;
    private static final byte[] PING_WIRE = "*1\r\n$4\r\nPING\r\n".getBytes(StandardCharsets.US_ASCII);

    private static final class ManagedClient {
        final int id;
        final Socket socket;
        final OutputStream out;
        final BufferedInputStream in;
        // MUST use ReentrantLock (NEVER synchronized!) around blocking socket I/O so client
        // virtual threads never pin ForkJoinPool carrier threads needed by the server!
        final ReentrantLock ioLock = new ReentrantLock();

        ManagedClient(int id, Socket socket) throws IOException {
            this.id = id;
            this.socket = socket;
            this.out = socket.getOutputStream();
            this.in = new BufferedInputStream(socket.getInputStream(), 2048);
        }

        String sendPing() throws IOException {
            ioLock.lock();
            try {
                out.write(PING_WIRE);
                out.flush();
                return readLine(in);
            } finally {
                ioLock.unlock();
            }
        }

        void sendSetAndGet(String key, String val) throws IOException {
            ioLock.lock();
            try {
                byte[] k = key.getBytes(StandardCharsets.UTF_8);
                byte[] v = val.getBytes(StandardCharsets.UTF_8);
                String req = "*3\r\n$3\r\nSET\r\n$" + k.length + "\r\n" + key + "\r\n$" + v.length + "\r\n" + val + "\r\n"
                        + "*2\r\n$3\r\nGET\r\n$" + k.length + "\r\n" + key + "\r\n";
                out.write(req.getBytes(StandardCharsets.UTF_8));
                out.flush();
                // Read +OK
                readLine(in);
                // Read $<len>\r\n<val>\r\n
                String hdr = readLine(in);
                if (hdr != null && hdr.startsWith("$")) {
                    int len = Integer.parseInt(hdr.substring(1));
                    if (len >= 0) {
                        skipFully(in, len + 2);
                    }
                }
            } finally {
                ioLock.unlock();
            }
        }

        void closeQuietly() {
            try { socket.close(); } catch (IOException ignored) {}
        }
    }

    public record ConnectSummary(int opened, int totalOpen, int failed, long elapsedMs) {}
    public record TrafficSummary(int connectionsUsed, long totalCommands, long elapsedMs, long opsPerSec, long p50Micros, long p99Micros, int errors) {}

    private final CopyOnWriteArrayList<ManagedClient> clients = new CopyOnWriteArrayList<>();
    private final AtomicInteger nextId = new AtomicInteger(1);

    public int openCount() {
        return clients.size();
    }

    public ConnectSummary openConnections(String host, int port, int requestedCount) throws InterruptedException {
        int available = Math.max(0, MAX_LIVE_CONNECTIONS - clients.size());
        int toOpen = Math.min(Math.max(1, requestedCount), available);
        if (toOpen == 0) {
            return new ConnectSummary(0, clients.size(), 0, 0);
        }

        long t0 = System.nanoTime();
        AtomicInteger opened = new AtomicInteger();
        AtomicInteger failed = new AtomicInteger();
        CountDownLatch latch = new CountDownLatch(toOpen);

        try (ExecutorService vtPool = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < toOpen; i++) {
                vtPool.submit(() -> {
                    try {
                        Socket s = new Socket();
                        s.connect(new InetSocketAddress(host, port), 3_000);
                        s.setTcpNoDelay(true);
                        s.setSoTimeout(5_000);
                        ManagedClient mc = new ManagedClient(nextId.getAndIncrement(), s);
                        String pong = mc.sendPing();
                        if (pong != null && pong.startsWith("+PONG")) {
                            clients.add(mc);
                            opened.incrementAndGet();
                        } else {
                            mc.closeQuietly();
                            failed.incrementAndGet();
                        }
                    } catch (IOException e) {
                        failed.incrementAndGet();
                    } finally {
                        latch.countDown();
                    }
                });
            }
            latch.await();
        }

        long elapsedMs = Math.max(1L, (System.nanoTime() - t0) / 1_000_000L);
        return new ConnectSummary(opened.get(), clients.size(), failed.get(), elapsedMs);
    }

    public TrafficSummary runTraffic(int roundsPerConnection) throws InterruptedException {
        List<ManagedClient> snapshot = new ArrayList<>(clients);
        int n = snapshot.size();
        if (n == 0) {
            return new TrafficSummary(0, 0, 0, 0, 0, 0, 0);
        }
        int safeRounds = Math.max(1, Math.min(roundsPerConnection, Math.max(1, 25_000 / n)));
        long[][] latencies = new long[n][safeRounds];
        AtomicLong totalCmds = new AtomicLong();
        AtomicInteger errors = new AtomicInteger();
        CountDownLatch startGate = new CountDownLatch(1);
        CountDownLatch endGate = new CountDownLatch(n);

        try (ExecutorService vtPool = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < n; i++) {
                final int idx = i;
                final ManagedClient mc = snapshot.get(i);
                vtPool.submit(() -> {
                    try {
                        startGate.await();
                        for (int r = 0; r < safeRounds; r++) {
                            long t0 = System.nanoTime();
                            mc.sendSetAndGet("vt:conn:" + (mc.id % 64), "v" + r);
                            long t1 = System.nanoTime();
                            latencies[idx][r] = Math.max(1L, (t1 - t0) / 2_000L); // per-cmd µs (SET+GET = 2 cmds)
                            totalCmds.addAndGet(2);
                        }
                    } catch (Exception e) {
                        errors.incrementAndGet();
                        clients.remove(mc);
                        mc.closeQuietly();
                    } finally {
                        endGate.countDown();
                    }
                });
            }

            long t0 = System.nanoTime();
            startGate.countDown();
            endGate.await();
            long elapsedNanos = Math.max(1L, System.nanoTime() - t0);

            int count = 0;
            for (long[] row : latencies) for (long v : row) if (v > 0) count++;
            long[] all = new long[count];
            int k = 0;
            for (long[] row : latencies) for (long v : row) if (v > 0) all[k++] = v;
            Arrays.sort(all);

            long p50 = all.length == 0 ? 0 : all[(int) (all.length * 0.50)];
            long p99 = all.length == 0 ? 0 : all[Math.min(all.length - 1, (int) (all.length * 0.99))];
            long cmds = totalCmds.get();
            long opsSec = Math.round(cmds / (elapsedNanos / 1_000_000_000.0));
            return new TrafficSummary(n, cmds, Math.max(1L, elapsedNanos / 1_000_000L), opsSec, p50, p99, errors.get());
        }
    }

    public int closeAll() {
        List<ManagedClient> snapshot = new ArrayList<>(clients);
        clients.clear();
        for (ManagedClient mc : snapshot) {
            mc.closeQuietly();
        }
        return snapshot.size();
    }

    @Override
    public void close() {
        closeAll();
    }

    private static String readLine(BufferedInputStream in) throws IOException {
        StringBuilder sb = new StringBuilder(32);
        int prev = -1;
        while (true) {
            int b = in.read();
            if (b == -1) return sb.isEmpty() ? null : sb.toString();
            if (prev == '\r' && b == '\n') {
                sb.setLength(sb.length() - 1);
                return sb.toString();
            }
            sb.append((char) b);
            prev = b;
        }
    }

    private static void skipFully(BufferedInputStream in, long n) throws IOException {
        long rem = n;
        while (rem > 0) {
            long s = in.skip(rem);
            if (s <= 0) {
                if (in.read() == -1) return;
                rem--;
            } else {
                rem -= s;
            }
        }
    }
}
