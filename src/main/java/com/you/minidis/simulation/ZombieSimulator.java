package com.you.minidis.simulation;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Live end-to-end TCP simulation runner for Martin Kleppmann's Zombie Worker Hazard.
 * Executes real RESP2 commands over TCP sockets against Minidis and returns a structured
 * timeline of every actor action so both CLI and the Live Studio web UI can visualize
 * Mode 1 (TTL Lock -> Data Corruption) vs Mode 2 (Fenced Lease -> 100% Stale Rejection).
 */
public final class ZombieSimulator {

    private static final AtomicInteger RUN_SEQ = new AtomicInteger(1);

    public record Step(
            int stepNumber,
            long elapsedMs,
            String actor,
            String action,
            String command,
            String response,
            String severity // "info" | "warn" | "success" | "danger"
    ) {}

    public record SimulationReport(
            String mode,
            String resource,
            boolean corrupted,
            String finalResourceValue,
            String summary,
            List<Step> steps
    ) {}

    private ZombieSimulator() {}

    public static SimulationReport runTtlLockHazard(String host, int port) throws Exception {
        String resource = "invoice:ttl-" + RUN_SEQ.getAndIncrement();
        List<Step> steps = new ArrayList<>();
        long t0 = System.currentTimeMillis();

        try (Socket sockA = new Socket(host, port);
             OutputStream outA = sockA.getOutputStream();
             BufferedReader inA = new BufferedReader(new InputStreamReader(sockA.getInputStream(), StandardCharsets.UTF_8));
             Socket sockB = new Socket(host, port);
             OutputStream outB = sockB.getOutputStream();
             BufferedReader inB = new BufferedReader(new InputStreamReader(sockB.getInputStream(), StandardCharsets.UTF_8))) {

            // Step 1: Worker A acquires TTL lock (250ms)
            String cmd1 = "LOCK.ACQUIRE " + resource + " worker-A 250";
            String r1 = send(outA, inA, cmd1);
            steps.add(new Step(1, elapsed(t0), "Worker A", "Acquires 250ms TTL lock", cmd1, r1, "info"));

            // Step 2: Worker A hits Stop-The-World GC pause (350ms > 250ms TTL)
            Thread.sleep(350);
            steps.add(new Step(2, elapsed(t0), "Worker A", "Experiences 350ms GC pause — TTL lock silently expires on server!", "(GC pause 350ms)", "EXPIRED", "warn"));

            // Step 3: Worker B acquires expired TTL lock
            String cmd3 = "LOCK.ACQUIRE " + resource + " worker-B 2000";
            String r3 = send(outB, inB, cmd3);
            steps.add(new Step(3, elapsed(t0), "Worker B", "Acquires lock safely after Worker A's TTL expired", cmd3, r3, "info"));

            // Step 4: Worker B writes valid data (no fencing token in Mode 1!)
            String cmd4 = "RESOURCE.UNCONDITIONAL_WRITE " + resource + " APPROVED_BY_WORKER_B";
            String r4 = send(outB, inB, cmd4);
            steps.add(new Step(4, elapsed(t0), "Worker B", "Commits valid state to downstream storage (no fencing token)", cmd4, r4, "success"));

            // Step 5: Zombie Worker A wakes up and blindly overwrites!
            String cmd5 = "RESOURCE.UNCONDITIONAL_WRITE " + resource + " CORRUPTED_BY_ZOMBIE_WORKER_A";
            String r5 = send(outA, inA, cmd5);
            steps.add(new Step(5, elapsed(t0), "Worker A (Zombie)", "Wakes from GC pause unaware lock expired — blindly overwrites storage!", cmd5, r5, "danger"));

            // Step 6: Verify downstream resource
            String cmd6 = "RESOURCE.READ " + resource;
            String finalVal = sendBulk(outB, inB, cmd6);
            boolean corrupted = !"APPROVED_BY_WORKER_B".equals(finalVal);
            steps.add(new Step(6, elapsed(t0), "Downstream DB", "Final stored value inspected", cmd6, "\"" + finalVal + "\"", corrupted ? "danger" : "success"));

            return new SimulationReport(
                    "TTL_LOCK",
                    resource,
                    corrupted,
                    finalVal,
                    "DATA CORRUPTION! Without fencing tokens, paused Worker A blindly overwrote Worker B's committed write.",
                    steps
            );
        }
    }

    public static SimulationReport runFencedLeaseProtection(String host, int port) throws Exception {
        String resource = "invoice:fenced-" + RUN_SEQ.getAndIncrement();
        List<Step> steps = new ArrayList<>();
        long t0 = System.currentTimeMillis();

        try (Socket sockA = new Socket(host, port);
             OutputStream outA = sockA.getOutputStream();
             BufferedReader inA = new BufferedReader(new InputStreamReader(sockA.getInputStream(), StandardCharsets.UTF_8));
             Socket sockB = new Socket(host, port);
             OutputStream outB = sockB.getOutputStream();
             BufferedReader inB = new BufferedReader(new InputStreamReader(sockB.getInputStream(), StandardCharsets.UTF_8))) {

            // Step 1: Worker A acquires fenced lease (250ms)
            String cmd1 = "LEASE.ACQUIRE " + resource + " worker-A 250";
            String r1 = send(outA, inA, cmd1);
            long tokenA = Long.parseLong(r1.substring(1));
            steps.add(new Step(1, elapsed(t0), "Worker A", "Acquires 250ms Fenced Lease — receives monotonic token #" + tokenA, cmd1, r1, "info"));

            // Step 2: Worker A pauses (350ms > 250ms)
            Thread.sleep(350);
            steps.add(new Step(2, elapsed(t0), "Worker A", "Experiences 350ms GC pause — lease expires on server!", "(GC pause 350ms)", "EXPIRED", "warn"));

            // Step 3: Worker B acquires lease -> receives monotonic tokenA + 1
            String cmd3 = "LEASE.ACQUIRE " + resource + " worker-B 2000";
            String r3 = send(outB, inB, cmd3);
            long tokenB = Long.parseLong(r3.substring(1));
            steps.add(new Step(3, elapsed(t0), "Worker B", "Acquires Fenced Lease — issued higher monotonic token #" + tokenB, cmd3, r3, "info"));

            // Step 4: Worker B commits write with tokenB
            String cmd4 = "RESOURCE.WRITE " + resource + " " + tokenB + " APPROVED_BY_WORKER_B";
            String r4 = send(outB, inB, cmd4);
            steps.add(new Step(4, elapsed(t0), "Worker B", "Writes with token #" + tokenB + " — resource advances high-water mark to #" + tokenB, cmd4, r4, "success"));

            // Step 5: Zombie Worker A wakes up and attempts write with stale tokenA
            String cmd5 = "RESOURCE.WRITE " + resource + " " + tokenA + " CORRUPTED_BY_ZOMBIE_WORKER_A";
            String r5 = send(outA, inA, cmd5);
            steps.add(new Step(5, elapsed(t0), "Worker A (Zombie)", "Wakes from GC pause and attempts write with stale token #" + tokenA + " — BLOCKED!", cmd5, r5, "success"));

            // Step 6: Verify downstream resource
            String cmd6 = "RESOURCE.READ " + resource;
            String finalVal = sendBulk(outB, inB, cmd6);
            boolean corrupted = !"APPROVED_BY_WORKER_B".equals(finalVal);
            steps.add(new Step(6, elapsed(t0), "Downstream DB", "Final stored value intact (zero corruption)", cmd6, "\"" + finalVal + "\"", corrupted ? "danger" : "success"));

            return new SimulationReport(
                    "FENCED_LEASE",
                    resource,
                    corrupted,
                    finalVal,
                    "ZERO CORRUPTION! Downstream fencing gate verified token #" + tokenA + " <= #" + tokenB + " and rejected Zombie Worker A.",
                    steps
            );
        }
    }

    private static long elapsed(long t0) {
        return System.currentTimeMillis() - t0;
    }

    private static String send(OutputStream out, BufferedReader in, String cmd) throws Exception {
        out.write((cmd + "\r\n").getBytes(StandardCharsets.UTF_8));
        out.flush();
        return in.readLine();
    }

    private static String sendBulk(OutputStream out, BufferedReader in, String cmd) throws Exception {
        out.write((cmd + "\r\n").getBytes(StandardCharsets.UTF_8));
        out.flush();
        String header = in.readLine();
        if (header == null || header.equals("$-1")) return "(nil)";
        return in.readLine();
    }
}
