package com.cajunsystems.spindle.bench;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.function.Predicate;
import com.cajunsystems.spindle.Actor;
import com.cajunsystems.spindle.Oneshot;
import com.cajunsystems.spindle.Spindle;
import com.cajunsystems.spindle.Task;

/**
 * spindle: a Tokio-style runtime on the JVM (com.cajunsystems.spindle), with no virtual threads. Platform
 * worker threads poll tasks; each actor is a task draining an MPSC mailbox. Same scenarios as JdkBench and
 * tokio_bench.rs. As in tokio_bench, the setup and the ask loop run as tasks inside the runtime; the
 * harness's driver thread only starts them and waits for the end.
 *
 * MODE=single: one worker thread. default and multi: one worker per core, with work-stealing.
 */
public final class SpindleBench implements Harness.Scenarios {

    final Spindle rt;

    SpindleBench(int threads) { rt = new Spindle(threads); }

    /** Hands each message to `handle` until it returns false: the same shape as tokio_bench's actor(). */
    static final class FnActor<M> extends Actor<M> {
        private final Predicate<M> handle;
        FnActor(Spindle rt, Predicate<M> handle) { super(rt); this.handle = handle; }
        @Override protected void receive(M m) { if (!handle.test(m)) stop(); }
    }

    /** Runs `body` once, on a worker. */
    static final class Once extends Task {
        private final Runnable body;
        Once(Spindle rt, Runnable body) { super(rt); this.body = body; }
        @Override protected Poll poll() { body.run(); return Poll.READY; }
    }

    /** Times `setup` run on a worker, until `done` reaches zero. */
    long timed(CountDownLatch done, Runnable setup) throws InterruptedException {
        long t = System.nanoTime();
        rt.spawn(new Once(rt, setup));
        Harness.await(done);
        return System.nanoTime() - t;
    }

    static final Object PING = new Object(), STOP = new Object();

    // ---------- ping-pong (also used by pairs) ----------

    FnActor<Object> startPair(long rounds, CountDownLatch done) {
        Object[] peer = new Object[1];
        @SuppressWarnings("unchecked")
        FnActor<Object> ponger = new FnActor<>(rt, m -> {
            if (m == STOP) return false;
            if (m == PING) ((FnActor<Object>) peer[0]).tell(PING);
            else peer[0] = m;   // SetPeer
            return true;
        });
        long[] left = {rounds + 1};   // the first message is Go, the rest are Pongs
        FnActor<Object> pinger = new FnActor<>(rt, m -> {
            if (--left[0] == 0) {
                ponger.tell(STOP);
                done.countDown();
                return false;
            }
            ponger.tell(PING);
            return true;
        });
        ponger.tell(pinger);
        return pinger;
    }

    @Override public long pingPong(long rounds) throws Exception {
        CountDownLatch done = new CountDownLatch(1);
        return timed(done, () -> startPair(rounds, done).tell(PING));
    }

    @Override public long pairs(int n, long rounds) throws Exception {
        CountDownLatch done = new CountDownLatch(n);
        return timed(done, () -> {
            List<FnActor<Object>> ps = new ArrayList<>(n);
            for (int i = 0; i < n; i++) ps.add(startPair(rounds, done));
            for (FnActor<Object> p : ps) p.tell(PING);
        });
    }

    // ---------- fan-in ----------

    record Produce(FnActor<Long> sink, long count) {}

    @Override public long fanIn(int producers, long per) throws Exception {
        CountDownLatch done = new CountDownLatch(1);
        return timed(done, () -> {
            long[] state = {(long) producers * per, 0};   // left, sum
            FnActor<Long> sink = new FnActor<>(rt, v -> {
                state[1] += v;
                if (--state[0] == 0) {
                    if (state[1] == Long.MIN_VALUE) System.out.print("");
                    done.countDown();
                    return false;
                }
                return true;
            });
            for (int i = 0; i < producers; i++) {
                new FnActor<Produce>(rt, p -> {
                    for (long k = 0; k < p.count(); k++) p.sink().tell(k);
                    return false;
                }).tell(new Produce(sink, per));
            }
        });
    }

    // ---------- spawn ----------

    @Override public long spawn(long n) throws Exception {
        CountDownLatch done = new CountDownLatch(1);
        return timed(done, () -> {
            long[] left = {n};
            FnActor<Object> collector = new FnActor<>(rt, m -> {
                if (--left[0] == 0) { done.countDown(); return false; }
                return true;
            });
            for (long i = 0; i < n; i++) {
                new FnActor<Object>(rt, m -> { collector.tell(PING); return false; }).tell(PING);
            }
        });
    }

    // ---------- ask ----------

    static final Oneshot<Long> STOP_COUNTER = new Oneshot<>();

    /**
     * The ask loop as a hand-written state machine: what `for (..) { last = ask().await }` compiles to in
     * Rust. Each request is a Oneshot in the message; while the reply is pending the task returns PENDING
     * and the Oneshot wakes it.
     */
    static final class Asker extends Task {
        private final FnActor<Oneshot<Long>> counter;
        private final long n;
        private final CountDownLatch done;
        private Oneshot<Long> pending;
        long i, last;

        Asker(Spindle rt, FnActor<Oneshot<Long>> counter, long n, CountDownLatch done) {
            super(rt);
            this.counter = counter;
            this.n = n;
            this.done = done;
        }

        @Override protected Poll poll() {
            for (int k = 0; k < Spindle.BUDGET; k++) {
                if (pending == null) {
                    pending = new Oneshot<>();
                    counter.tell(pending);
                }
                Long v = pending.poll(this);
                if (v == null) return Poll.PENDING;
                last = v;
                pending = null;
                if (++i == n) {
                    counter.tell(STOP_COUNTER);
                    done.countDown();
                    return Poll.READY;
                }
            }
            return Poll.YIELD;
        }
    }

    @Override public long ask(long n) throws Exception {
        long[] count = {0};
        FnActor<Oneshot<Long>> counter = new FnActor<>(rt, f -> {
            if (f == STOP_COUNTER) return false;
            f.complete(++count[0]);
            return true;
        });
        CountDownLatch done = new CountDownLatch(1);
        Asker asker = new Asker(rt, counter, n, done);
        long t = System.nanoTime();
        rt.spawn(asker);
        Harness.await(done);
        long e = System.nanoTime() - t;
        if (asker.last != n) throw new IllegalStateException("ask: got " + asker.last + ", expected " + n);
        return e;
    }

    @Override public void close() { rt.shutdown(); }

    public static void main(String[] args) throws Exception {
        String mode = Harness.env("MODE", "default");
        int threads = mode.equals("single") ? 1 : Runtime.getRuntime().availableProcessors();
        Harness.run("spindle", new SpindleBench(threads));
    }
}
