package com.cajunsystems.spindle.bench;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import com.cajunsystems.spindle.Fiber;
import com.cajunsystems.spindle.Oneshot;
import com.cajunsystems.spindle.Spindle;

/**
 * spindle_fiber: the same scenarios as SpindleBench, but every actor is a {@link Fiber}: direct-style code
 * that calls receive() and runs as a JDK continuation on spindle's scheduler. This is the shape Korvai's
 * actors have (a body that blocks in `receive()`), so it estimates what Korvai would get on spindle. Sends
 * inside fibers go through send()/reply(), never tell(): see Fiber for why.
 */
public final class SpindleFiberBench implements Harness.Scenarios {

    final Spindle rt;

    SpindleFiberBench(int threads) { rt = new Spindle(threads); }

    interface Body<M> { void run(F<M> self); }

    /** A fiber whose body is a lambda. */
    static final class F<M> extends Fiber<M> {
        private final Body<M> body;
        F(Spindle rt, Body<M> body) { super(rt); this.body = body; }
        @Override protected void body() { body.run(this); }
        M recv() { return receive(); }
        <T> T awaitOn(Oneshot<T> o) { return await(o); }
        <T> void sendTo(F<T> to, T m) { send(to, m); }
        <T> void reply(Oneshot<T> o, T v) { complete(o, v); }
    }

    <M> F<M> fiber(Body<M> b) { return new F<>(rt, b); }

    long timed(CountDownLatch done, Runnable setup) throws InterruptedException {
        long t = System.nanoTime();
        rt.spawn(new SpindleBench.Once(rt, setup));
        Harness.await(done);
        return System.nanoTime() - t;
    }

    static final Object PING = new Object(), STOP = new Object();

    // ---------- ping-pong (also used by pairs) ----------

    F<Object> startPair(long rounds, CountDownLatch done) {
        F<Object> ponger = fiber(self -> {
            @SuppressWarnings("unchecked")
            F<Object> peer = (F<Object>) self.recv();   // SetPeer
            for (;;) {
                if (self.recv() == STOP) return;
                self.sendTo(peer, PING);
            }
        });
        F<Object> pinger = fiber(self -> {
            for (long i = 0; ; i++) {   // Go, then a Pong for each Ping
                self.recv();
                if (i == rounds) {
                    self.sendTo(ponger, STOP);
                    done.countDown();
                    return;
                }
                self.sendTo(ponger, PING);
            }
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
            List<F<Object>> ps = new ArrayList<>(n);
            for (int i = 0; i < n; i++) ps.add(startPair(rounds, done));
            for (F<Object> p : ps) p.tell(PING);
        });
    }

    // ---------- fan-in ----------

    record Produce(F<Long> sink, long count) {}

    @Override public long fanIn(int producers, long per) throws Exception {
        CountDownLatch done = new CountDownLatch(1);
        long total = (long) producers * per;
        return timed(done, () -> {
            F<Long> sink = fiber(self -> {
                long sum = 0;
                for (long i = 0; i < total; i++) sum += self.recv();
                if (sum == Long.MIN_VALUE) System.out.print("");
                done.countDown();
            });
            for (int i = 0; i < producers; i++) {
                F<Produce> p = fiber(self -> {
                    Produce m = self.recv();
                    for (long k = 0; k < m.count(); k++) self.sendTo(m.sink(), k);
                });
                p.tell(new Produce(sink, per));
            }
        });
    }

    // ---------- spawn ----------

    @Override public long spawn(long n) throws Exception {
        CountDownLatch done = new CountDownLatch(1);
        return timed(done, () -> {
            F<Object> collector = fiber(self -> {
                for (long i = 0; i < n; i++) self.recv();
                done.countDown();
            });
            for (long i = 0; i < n; i++) {
                fiber(self -> { self.recv(); self.sendTo(collector, PING); }).tell(PING);
            }
        });
    }

    // ---------- ask ----------

    static final Oneshot<Long> STOP_COUNTER = new Oneshot<>();

    @Override public long ask(long n) throws Exception {
        F<Oneshot<Long>> counter = fiber(self -> {
            long count = 0;
            for (;;) {
                Oneshot<Long> f = self.recv();
                if (f == STOP_COUNTER) return;
                self.reply(f, ++count);
            }
        });
        CountDownLatch done = new CountDownLatch(1);
        long[] last = {0};
        F<Object> asker = fiber(self -> {
            long v = 0;
            for (long i = 0; i < n; i++) {
                Oneshot<Long> o = new Oneshot<>();
                self.sendTo(counter, o);
                v = self.awaitOn(o);
            }
            last[0] = v;
            self.sendTo(counter, STOP_COUNTER);
            done.countDown();
        });
        long t = System.nanoTime();
        rt.spawn(asker);
        Harness.await(done);
        long e = System.nanoTime() - t;
        if (last[0] != n) throw new IllegalStateException("ask: got " + last[0] + ", expected " + n);
        return e;
    }

    @Override public void close() { rt.shutdown(); }

    public static void main(String[] args) throws Exception {
        String mode = Harness.env("MODE", "default");
        int threads = mode.equals("single") ? 1 : Runtime.getRuntime().availableProcessors();
        Harness.run("spindle_fiber", new SpindleFiberBench(threads));
    }
}
