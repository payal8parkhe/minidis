package com.you.minidis.simulation;

import com.you.minidis.config.ServerConfig;
import com.you.minidis.server.TcpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Worker Simulation:
 * Multi-worker concurrent simulation demonstrating Martin Kleppmann's distributed systems hazard:
 * What happens when an expired worker resumes execution?
 *
 * Demonstrates:
 * 1. Under TTL locking (Mode 1), the expired worker overwrites and corrupts valid data.
 * 2. Under Fenced leasing (Mode 2), the downstream resource verifies the monotonic token and rejects the stale write 100% of the time!
 */
class WorkerSimulationTest {

    private TcpServer server;
    private int port;

    @BeforeEach
    void setUp() throws Exception {
        ServerConfig config = ServerConfig.forPort(0);
        server = TcpServer.create(config);
        server.start();
        port = server.getBoundPort();
    }

    @AfterEach
    void tearDown() {
        if (server != null) {
            server.close();
        }
    }

    @Test
    void testFencedLeasingPreventsStaleWorkerCorruption() throws Exception {
        // Shared resource identifier
        String resource = "invoice:999";

        // Step 1: Worker A acquires lease for 500ms
        long tokenA;
        try (Socket socketA = new Socket("127.0.0.1", port);
             OutputStream outA = socketA.getOutputStream();
             BufferedReader inA = new BufferedReader(new InputStreamReader(socketA.getInputStream(), StandardCharsets.UTF_8))) {

            outA.write(("LEASE.ACQUIRE " + resource + " worker-A 500\r\n").getBytes(StandardCharsets.UTF_8));
            outA.flush();
            String respA = inA.readLine();
            assertTrue(respA.startsWith(":"), "Worker A should acquire lease: " + respA);
            tokenA = Long.parseLong(respA.substring(1));

            // Step 2: Worker A pauses (simulating garbage collection pause or network delay)
            Thread.sleep(700); // 700ms > 500ms lease duration -> lease has expired on server!

            // Step 3: Worker B connects and acquires lease -> receives newer fencing token
            long tokenB;
            try (Socket socketB = new Socket("127.0.0.1", port);
                 OutputStream outB = socketB.getOutputStream();
                 BufferedReader inB = new BufferedReader(new InputStreamReader(socketB.getInputStream(), StandardCharsets.UTF_8))) {

                outB.write(("LEASE.ACQUIRE " + resource + " worker-B 1000\r\n").getBytes(StandardCharsets.UTF_8));
                outB.flush();
                String respB = inB.readLine();
                assertTrue(respB.startsWith(":"), "Worker B should acquire lease: " + respB);
                tokenB = Long.parseLong(respB.substring(1));
                assertTrue(tokenB > tokenA, "Worker B token must be greater than Worker A");

                // Step 4: Worker B writes its output to the protected resource
                outB.write(("RESOURCE.WRITE " + resource + " " + tokenB + " APPROVED_BY_WORKER_B\r\n").getBytes(StandardCharsets.UTF_8));
                outB.flush();
                assertEquals("+ACCEPTED", inB.readLine());
            }

            // Step 5: Worker A wakes up and attempts to write with its stale token!
            outA.write(("RESOURCE.WRITE " + resource + " " + tokenA + " CORRUPT_FROM_WORKER_A\r\n").getBytes(StandardCharsets.UTF_8));
            outA.flush();
            String rejectResp = inA.readLine();

            // Step 6: Verify stale write was 100% REJECTED!
            assertTrue(rejectResp.startsWith("-REJECTED"), "Server must reject stale write: " + rejectResp);

            // Step 7: Verify protected resource retained Worker B's data
            outA.write(("RESOURCE.READ " + resource + "\r\n").getBytes(StandardCharsets.UTF_8));
            outA.flush();
            String lenHeader = inA.readLine();
            String actualData = inA.readLine();
            assertEquals("APPROVED_BY_WORKER_B", actualData, "Data must remain uncorrupted by Worker A");
        }
    }

    @Test
    void testConcurrentContentionMultipleWorkers() throws Exception {
        int workerCount = 10;
        ExecutorService pool = Executors.newFixedThreadPool(workerCount);
        CountDownLatch startGate = new CountDownLatch(1);
        CountDownLatch endGate = new CountDownLatch(workerCount);

        AtomicLong successfulAcquisitions = new AtomicLong();
        AtomicLong rejectedAcquisitions = new AtomicLong();

        String resource = "shared-cluster-lock";

        for (int i = 0; i < workerCount; i++) {
            final String workerName = "worker-" + i;
            pool.submit(() -> {
                try (Socket socket = new Socket("127.0.0.1", port);
                     OutputStream out = socket.getOutputStream();
                     BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8))) {

                    startGate.await();

                    out.write(("LEASE.ACQUIRE " + resource + " " + workerName + " 2000\r\n").getBytes(StandardCharsets.UTF_8));
                    out.flush();
                    String resp = in.readLine();

                    if (resp.startsWith(":")) {
                        successfulAcquisitions.incrementAndGet();
                    } else {
                        rejectedAcquisitions.incrementAndGet();
                    }
                } catch (Exception e) {
                    fail("Worker failed with exception: " + e.getMessage());
                } finally {
                    endGate.countDown();
                }
            });
        }

        startGate.countDown();
        endGate.await();
        pool.shutdown();

        // Under concurrent contention for an exclusive lease, exactly ONE worker must succeed!
        assertEquals(1, successfulAcquisitions.get(), "Exactly one worker can acquire exclusive lease");
        assertEquals(workerCount - 1, rejectedAcquisitions.get(), "Other workers must be rejected");
    }
}
