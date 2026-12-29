package com.cajunsystems.spindle.bench;

import java.lang.management.ManagementFactory;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

/**
 * What the JVM benches share with the Rust and Korvai ones: env vars (MODE, BENCH, WARMUP, ITERS, SCALE),
 * sizes, and the CSV. The scenarios run on a virtual thread, as Korvai's main actor does.
 */
final class Harness {

    /** One framework's five scenarios. Each returns the nanoseconds it took. */
    interface Scenarios {
        long pingPong(long rounds) throws Exception;
        long fanIn(int producers, long perProducer) throws Exception;
        long spawn(long actors) throws Exception;
        long ask(long requests) throws Exception;
        long pairs(int pairs, long rounds) throws Exception;
        default void close() {}
    }

    static final String HEADER = "framework,mode,bench,messages,median_ms,min_ms,max_ms,msgs_per_sec,cpu_ms";

    static void run(String framework, Scenarios s) throws Exception {
        String mode = env("MODE", "default");
        checkMode(mode);
        double scale = Double.parseDouble(env("SCALE", "1.0"));
        int warmup = Integer.parseInt(env("WARMUP", "3"));
        int iters = Integer.parseInt(env("ITERS", "5"));
        String b = env("BENCH", "all");
        List<String> benches = b.equals("all")
            ? List.of("ping_pong", "fan_in", "spawn", "ask", "pairs")
            : Arrays.stream(b.split(",")).map(String::trim).toList();

        long pingPongRounds = n(500_000, scale);
        int fanInProducers = 8;
        long fanInPer = n(250_000, scale);
        long spawnActors = n(100_000, scale);
        long askRequests = n(200_000, scale);
        int pairCount = 1_000;
        long pairRounds = n(1_000, scale);

        System.out.println(HEADER);
        FutureTask<Void> driver = new FutureTask<>(() -> {
            for (String bench : benches) {
                long messages = switch (bench) {
                    case "ping_pong" -> 2 * pingPongRounds;
                    case "fan_in" -> fanInProducers * fanInPer;
                    case "spawn" -> spawnActors;
                    case "ask" -> askRequests;
                    case "pairs" -> 2L * pairCount * pairRounds;
                    default -> throw new IllegalArgumentException("unknown bench " + bench);
                };
                long[] wall = new long[iters], cpu = new long[iters];
                for (int i = 0; i < warmup + iters; i++) {
                    long c0 = cpuNanos();
                    long d = switch (bench) {
                        case "ping_pong" -> s.pingPong(pingPongRounds);
                        case "fan_in" -> s.fanIn(fanInProducers, fanInPer);
                        case "spawn" -> s.spawn(spawnActors);
                        case "ask" -> s.ask(askRequests);
                        case "pairs" -> s.pairs(pairCount, pairRounds);
                        default -> throw new IllegalArgumentException(bench);
                    };
                    long c = cpuNanos() - c0;
                    if (i >= warmup) { wall[i - warmup] = d; cpu[i - warmup] = c; }
                }
                report(framework, mode, bench, messages, wall, cpu);
            }
            return null;
        });
        Thread.ofVirtual().name("driver").start(driver).join();
        driver.get();
        s.close();
        System.exit(0);
    }

    /** MODE only labels the output on the JVM: run.sh limits the virtual-thread scheduler. Refuse a mismatch. */
    static void checkMode(String mode) {
        String p = System.getProperty("jdk.virtualThreadScheduler.parallelism");
        boolean one = "1".equals(p);
        switch (mode) {
            case "single" -> { if (!one) throw new IllegalStateException("MODE=single needs -Djdk.virtualThreadScheduler.parallelism=1"); }
            case "default", "multi" -> { if (one) throw new IllegalStateException("MODE=" + mode + " with one carrier thread"); }
            default -> throw new IllegalArgumentException("MODE must be default, single or multi, not " + mode);
        }
    }

    /** CPU time of the whole process: all threads, GC and JIT included. */
    static long cpuNanos() {
        return ((com.sun.management.OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean()).getProcessCpuTime();
    }

    static void await(CountDownLatch l) throws InterruptedException {
        if (!l.await(120, TimeUnit.SECONDS)) throw new IllegalStateException("benchmark did not finish in 120 s");
    }

    static String env(String k, String d) {
        String v = System.getenv(k);
        return v == null || v.isEmpty() ? d : v;
    }

    static long n(long base, double scale) { return Math.max(1, (long) (base * scale)); }

    static void report(String fw, String mode, String bench, long messages, long[] wall, long[] cpu) {
        Arrays.sort(wall);
        Arrays.sort(cpu);
        double median = wall[wall.length / 2] / 1e6;
        System.out.printf("%s,%s,%s,%d,%.2f,%.2f,%.2f,%.0f,%.2f%n", fw, mode, bench, messages, median,
            wall[0] / 1e6, wall[wall.length - 1] / 1e6, messages / (median / 1e3), cpu[cpu.length / 2] / 1e6);
        System.out.flush();
    }
}
