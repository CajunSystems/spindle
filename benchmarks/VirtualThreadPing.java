import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.LinkedTransferQueue;

/**
 * Ping-pong between two virtual threads over standard JDK queues: the cross-check quoted on the site (docs/index.html).
 * It is not the baseline of the "jdk" rows in the CSV files here. Run it with all cores, then with one carrier thread:
 *
 * <pre>
 * java benchmarks/VirtualThreadPing.java
 * java -Djdk.virtualThreadScheduler.parallelism=1 -Djdk.virtualThreadScheduler.maxPoolSize=1 benchmarks/VirtualThreadPing.java
 * </pre>
 *
 * It uses LinkedTransferQueue, or LinkedBlockingQueue with the argument {@code blocking}. The choice matters: on JDK 25 the
 * first spins for a moment before it pauses the thread, which often avoids the pause at the price of a second busy core.
 *
 * <p>Compare it with {@code BENCH=ping_pong ./gradlew bench fiberBench} on the same machine.
 */
public class VirtualThreadPing {
    static final int ROUNDS = 200_000, WARMUP = 3, ITERS = 5;

    public static void main(String[] args) throws Exception {
        boolean blocking = args.length > 0 && args[0].equals("blocking");
        for (int i = 0; i < WARMUP + ITERS; i++) {
            double ns = run(blocking) / (2.0 * ROUNDS);
            if (i >= WARMUP) System.out.printf("%.0f ns per message%n", ns);
        }
    }

    static long run(boolean blocking) throws InterruptedException {
        BlockingQueue<Integer> toA = blocking ? new LinkedBlockingQueue<>() : new LinkedTransferQueue<>();
        BlockingQueue<Integer> toB = blocking ? new LinkedBlockingQueue<>() : new LinkedTransferQueue<>();
        long start = System.nanoTime();
        Thread a = Thread.startVirtualThread(() -> {
            try {
                for (int i = 0; i < ROUNDS; i++) { toB.put(i); toA.take(); }
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            }
        });
        Thread b = Thread.startVirtualThread(() -> {
            try {
                for (int i = 0; i < ROUNDS; i++) { toB.take(); toA.put(i); }
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            }
        });
        a.join();
        b.join();
        return System.nanoTime() - start;
    }
}
