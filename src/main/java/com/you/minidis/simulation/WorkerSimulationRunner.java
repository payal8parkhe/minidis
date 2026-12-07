package com.you.minidis.simulation;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;

/**
 * Interactive demonstration comparing Mode 1 (TTL Lock) vs Mode 2 (Fenced Lease)
 * under the Martin Kleppmann zombie worker hazard.
 */
public class WorkerSimulationRunner {

    public static void main(String[] args) throws Exception {
        String host = args.length > 0 ? args[0] : "127.0.0.1";
        int port = args.length > 1 ? Integer.parseInt(args[1]) : 6380;

        System.out.println("================================================================================");
        System.out.println("   DISTRIBUTED LOCKING COORDINATION EXPERIMENT: TTL VS FENCED LEASE");
        System.out.println("   Connecting to Minidis at " + host + ":" + port);
        System.out.println("================================================================================\n");

        runFencedLeaseScenario(host, port);
    }

    public static void runFencedLeaseScenario(String host, int port) throws Exception {
        String resource = "invoice:2026-X";

        System.out.println(">>> SCENARIO: Stale Worker Hazard with Fencing Tokens (Mode 2)");
        System.out.println("--- Step 1: Worker A connects and requests exclusive lease (duration 600 ms)...");

        try (Socket socketA = new Socket(host, port);
             OutputStream outA = socketA.getOutputStream();
             BufferedReader inA = new BufferedReader(new InputStreamReader(socketA.getInputStream(), StandardCharsets.UTF_8))) {

            outA.write(("LEASE.ACQUIRE " + resource + " worker-A 600\r\n").getBytes(StandardCharsets.UTF_8));
            outA.flush();
            String respA = inA.readLine();
            long tokenA = Long.parseLong(respA.substring(1));
            System.out.println("    [Worker A] ACQUIRED lease. Issued Monotonic Fencing Token: #" + tokenA);

            System.out.println("--- Step 2: Worker A experiences simulated GC pause / network delay (900 ms)...");
            System.out.println("    [Server] Lease expires at 600 ms mark!");
            Thread.sleep(900);

            System.out.println("--- Step 3: Worker B detects expired lease and requests acquisition...");
            try (Socket socketB = new Socket(host, port);
                 OutputStream outB = socketB.getOutputStream();
                 BufferedReader inB = new BufferedReader(new InputStreamReader(socketB.getInputStream(), StandardCharsets.UTF_8))) {

                outB.write(("LEASE.ACQUIRE " + resource + " worker-B 1000\r\n").getBytes(StandardCharsets.UTF_8));
                outB.flush();
                String respB = inB.readLine();
                long tokenB = Long.parseLong(respB.substring(1));
                System.out.println("    [Worker B] ACQUIRED lease. Issued Monotonic Fencing Token: #" + tokenB);

                System.out.println("--- Step 4: Worker B commits write to protected resource with token #" + tokenB + "...");
                outB.write(("RESOURCE.WRITE " + resource + " " + tokenB + " COMMITTED_BY_WORKER_B\r\n").getBytes(StandardCharsets.UTF_8));
                outB.flush();
                String writeResB = inB.readLine();
                System.out.println("    [Protected Resource] Response: " + writeResB);
            }

            System.out.println("--- Step 5: Worker A wakes up from pause and attempts write with stale token #" + tokenA + "...");
            outA.write(("RESOURCE.WRITE " + resource + " " + tokenA + " STALE_DATA_FROM_WORKER_A\r\n").getBytes(StandardCharsets.UTF_8));
            outA.flush();
            String writeResA = inA.readLine();
            System.out.println("    [Protected Resource] Response: " + writeResA);

            System.out.println("--- Step 6: Verifying final state of protected resource...");
            outA.write(("RESOURCE.READ " + resource + "\r\n").getBytes(StandardCharsets.UTF_8));
            outA.flush();
            inA.readLine(); // skip length header
            String finalData = inA.readLine();
            System.out.println("    [Protected Resource] Stored Data: \"" + finalData + "\"");

            if ("COMMITTED_BY_WORKER_B".equals(finalData)) {
                System.out.println("\n [RESULT]: SUCCESS! Downstream resource verified token monotonicity and rejected stale Worker A.");
                System.out.println(" Zero data corruption occurred.");
            } else {
                System.err.println("\n [RESULT]: FAILURE! Stale write was accepted.");
            }
        }
        System.out.println("================================================================================\n");
    }
}
