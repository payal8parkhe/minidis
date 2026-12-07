package com.you.minidis.benchmark;

import java.util.ArrayList;
import java.util.List;

/**
 * CLI Benchmark Runner for Minidis and Original Redis.
 *
 * Usage modes:
 * <ul>
 *     <li>{@code --compare-engines [clients] [opsPerClient] [pipeline]}
 *         — Runs a full 3-way local architectural comparison (Virtual Threads vs NIO Event Loop vs Platform Pool)</li>
 *     <li>{@code --compare-redis <minidisHost> <minidisPort> <redisHost> <redisPort> [clients] [ops] [pipeline]}
 *         — Runs identical pipelined workloads head-to-head against Minidis and Original Redis</li>
 *     <li>{@code [host] [port] [clients] [opsPerClient] [pipeline]}
 *         — Benchmarks a single target endpoint across all workloads</li>
 * </ul>
 */
public class BenchmarkClient {

    public static void main(String[] args) throws Exception {
        if (args.length > 0 && "--compare-engines".equalsIgnoreCase(args[0])) {
            int clients = args.length > 1 ? Integer.parseInt(args[1]) : 64;
            int ops = args.length > 2 ? Integer.parseInt(args[2]) : 1000;
            int pipeline = args.length > 3 ? Integer.parseInt(args[3]) : 16;
            runFullEngineComparison(clients, ops, pipeline);
            return;
        }

        if (args.length > 0 && "--compare-redis".equalsIgnoreCase(args[0])) {
            String mHost = args.length > 1 ? args[1] : "127.0.0.1";
            int mPort = args.length > 2 ? Integer.parseInt(args[2]) : 6380;
            String rHost = args.length > 3 ? args[3] : "127.0.0.1";
            int rPort = args.length > 4 ? Integer.parseInt(args[4]) : 6379;
            int clients = args.length > 5 ? Integer.parseInt(args[5]) : 64;
            int ops = args.length > 6 ? Integer.parseInt(args[6]) : 2000;
            int pipeline = args.length > 7 ? Integer.parseInt(args[7]) : 16;
            runHeadToHeadVsRedis(mHost, mPort, rHost, rPort, clients, ops, pipeline);
            return;
        }

        String host = args.length > 0 ? args[0] : "127.0.0.1";
        int port = args.length > 1 ? Integer.parseInt(args[1]) : 6380;
        int clients = args.length > 2 ? Integer.parseInt(args[2]) : 50;
        int ops = args.length > 3 ? Integer.parseInt(args[3]) : 1000;
        int pipeline = args.length > 4 ? Integer.parseInt(args[4]) : 16;

        System.out.println("==============================================================================================");
        System.out.printf(" MINIDIS BENCHMARK SUITE | Target: %s:%d | Clients: %d | Ops/Client: %d | Pipeline: %d%n",
                host, port, clients, ops, pipeline);
        System.out.println("==============================================================================================");
        printHeader();

        for (BenchmarkEngine.Workload w : BenchmarkEngine.Workload.values()) {
            var res = BenchmarkEngine.runAgainstHost(host + ":" + port, "live", host, port, w, clients, ops, pipeline);
            printRow(res);
        }
    }

    private static void runFullEngineComparison(int clients, int ops, int pipeline) throws Exception {
        System.out.println("==============================================================================================");
        System.out.println(" MINIDIS 3-WAY CONCURRENCY ENGINE BENCHMARK");
        System.out.printf(" CPU Cores: %d | Java: %s | Clients: %d | Ops/Client: %d | Pipeline: %d%n",
                Runtime.getRuntime().availableProcessors(), System.getProperty("java.version"), clients, ops, pipeline);
        System.out.println(" Comparing: Virtual Threads vs Single-Thread NIO Event Loop vs Platform Thread Pool");
        System.out.println("==============================================================================================");
        printHeader();

        BenchmarkEngine.Workload[] suite = {
                BenchmarkEngine.Workload.PING,
                BenchmarkEngine.Workload.SET,
                BenchmarkEngine.Workload.GET,
                BenchmarkEngine.Workload.MIXED,
                BenchmarkEngine.Workload.INCR,
                BenchmarkEngine.Workload.ZSET,
                BenchmarkEngine.Workload.PERSISTENT_POOL,
                BenchmarkEngine.Workload.FENCED_LEASE
        };

        for (BenchmarkEngine.Workload w : suite) {
            List<BenchmarkEngine.Result> results = BenchmarkEngine.runEngineComparison(w, clients, ops, pipeline, null, -1);
            for (var r : results) {
                printRow(r);
            }
            System.out.println("----------------------------------------------------------------------------------------------");
        }
    }

    private static void runHeadToHeadVsRedis(
            String mHost, int mPort, String rHost, int rPort,
            int clients, int ops, int pipeline
    ) throws Exception {
        System.out.println("==============================================================================================");
        System.out.printf(" HEAD-TO-HEAD BENCHMARK: MINIDIS (%s:%d) vs ORIGINAL REDIS (%s:%d)%n", mHost, mPort, rHost, rPort);
        System.out.printf(" Clients: %d | Ops/Client: %d | Pipeline: %d%n", clients, ops, pipeline);
        System.out.println("==============================================================================================");
        printHeader();

        BenchmarkEngine.Workload[] workloads = {
                BenchmarkEngine.Workload.PING,
                BenchmarkEngine.Workload.SET,
                BenchmarkEngine.Workload.GET,
                BenchmarkEngine.Workload.MIXED,
                BenchmarkEngine.Workload.INCR,
                BenchmarkEngine.Workload.HASH,
                BenchmarkEngine.Workload.ZSET
        };

        List<BenchmarkEngine.Result> all = new ArrayList<>();
        for (BenchmarkEngine.Workload w : workloads) {
            var mRes = BenchmarkEngine.runAgainstHost("Minidis (VT)", "virtual-threads", mHost, mPort, w, clients, ops, pipeline);
            var rRes = BenchmarkEngine.runAgainstHost("Redis (Original)", "c-epoll", rHost, rPort, w, clients, ops, pipeline);
            all.add(mRes);
            all.add(rRes);
            printRow(mRes);
            printRow(rRes);
            double ratio = (rRes.opsPerSec() > 0) ? (mRes.opsPerSec() / rRes.opsPerSec()) * 100.0 : 0.0;
            System.out.printf("   -> Minidis throughput = %.1f%% of Original Redis on %s%n", ratio, w.code());
            System.out.println("----------------------------------------------------------------------------------------------");
        }
    }

    private static void printHeader() {
        System.out.printf("%-28s | %-12s | %12s | %8s | %8s | %8s | %6s%n",
                "Target / Engine", "Workload", "Throughput", "P50(us)", "P95(us)", "P99(us)", "Errs");
        System.out.println("----------------------------------------------------------------------------------------------");
    }

    private static void printRow(BenchmarkEngine.Result r) {
        System.out.printf("%-28s | %-12s | %,10.0f/s | %,8d | %,8d | %,8d | %6d%n",
                r.target(), r.workload(), r.opsPerSec(), r.p50Micros(), r.p95Micros(), r.p99Micros(), r.errors());
    }
}
