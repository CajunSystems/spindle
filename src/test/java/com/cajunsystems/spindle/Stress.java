package com.cajunsystems.spindle;

import java.util.ArrayList;
import java.util.List;
import java.util.SplittableRandom;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Predicate;

/**
 * Randomized stress test for spindle. Runs random scenarios of random size for a given time, each aimed at
 * one race-prone path, and checks exact delivery: counts, checksums and per-sender FIFO order. A scenario
 * that doesn't finish within the timeout is reported as a hang (a lost wake-up).
 *
 *   Stress <workers> <seconds> [seed]
 */
public final class Stress {

    static final long TIMEOUT_S = 30;

    static final class Fn<M> extends Actor<M> {
        private final Predicate<M> h;
        Fn(Spindle rt, Predicate<M> h) { super(rt); this.h = h; }
        @Override protected void receive(M m) { if (!h.test(m)) stop(); }
    }

    static final class Once extends Task {
        private final Runnable body;
        Once(Spindle rt, Runnable body) { super(rt); this.body = body; }
        @Override protected Poll poll() { body.run(); return Poll.READY; }
    }

    final Spindle rt;
    final SplittableRandom rnd;
    final int workers;
    long checks;

    Stress(int workers, long seed) {
        this.workers = workers;
        this.rt = new Spindle(workers);
        this.rnd = new SplittableRandom(seed);
    }

    static void check(boolean ok, String what) {
        if (!ok) throw new AssertionError(what);
    }

    static void await(CountDownLatch l, String scenario) throws InterruptedException {
        if (!l.await(TIMEOUT_S, TimeUnit.SECONDS))
            throw new AssertionError("HANG in " + scenario + ": " + l.getCount() + " still outstanding after " + TIMEOUT_S + " s");
    }

    // 1. Random mesh: messages hop between random actors until their TTL runs out. Exercises the LIFO slot,
    //    stealing, overflow to the injector, and wakes that arrive while an actor is running.
    void mesh() throws InterruptedException {
        int actors = 1 + rnd.nextInt(2000);
        int initial = 1 + rnd.nextInt(5000);
        int ttl = rnd.nextInt(200);
        long expected = (long) initial * (ttl + 1);
        AtomicLong delivered = new AtomicLong();
        CountDownLatch done = new CountDownLatch(1);
        List<Fn<Integer>> as = new ArrayList<>(actors);
        long seed = rnd.nextLong();
        for (int i = 0; i < actors; i++) {
            SplittableRandom r = new SplittableRandom(seed + i);
            as.add(new Fn<>(rt, t -> {
                if (delivered.incrementAndGet() == expected) done.countDown();
                if (t > 0) as.get(r.nextInt(as.size())).tell(t - 1);
                return true;
            }));
        }
        rt.spawn(new Once(rt, () -> { for (int i = 0; i < initial; i++) as.get(i % actors).tell(ttl); }));
        await(done, "mesh(actors=" + actors + ", initial=" + initial + ", ttl=" + ttl + ")");
        Thread.sleep(2);   // a duplicate delivery would show up as an over-count
        check(delivered.get() == expected, "mesh delivered " + delivered.get() + ", expected " + expected);
        checks++;
    }

    // 2. Fan-in with FIFO: producers (actors on workers, and plain threads outside the runtime) send
    //    numbered messages to one sink, which checks that each producer's messages arrive in order, once.
    record Seq(int producer, long n) {}

    void fanIn() throws InterruptedException {
        int actorProducers = rnd.nextInt(16);
        int threadProducers = rnd.nextInt(4) + (actorProducers == 0 ? 1 : 0);
        int producers = actorProducers + threadProducers;
        long per = 1 + rnd.nextInt(50_000);
        int chunk = 1 + rnd.nextInt(300);   // actor producers send in chunks and re-tell themselves: yields
        long[] next = new long[producers];
        long[] left = {producers * per};
        String[] err = {null};
        CountDownLatch done = new CountDownLatch(1);
        Fn<Seq> sink = new Fn<>(rt, s -> {
            if (s.n() != next[s.producer()] && err[0] == null)
                err[0] = "producer " + s.producer() + ": got " + s.n() + ", expected " + next[s.producer()];
            next[s.producer()] = s.n() + 1;
            if (--left[0] == 0) { done.countDown(); return false; }
            return true;
        });
        for (int p = 0; p < actorProducers; p++) {
            int id = p;
            long[] sent = {0};
            @SuppressWarnings("unchecked")
            Fn<Object>[] self = new Fn[1];
            self[0] = new Fn<>(rt, m -> {
                for (int i = 0; i < chunk && sent[0] < per; i++) sink.tell(new Seq(id, sent[0]++));
                if (sent[0] < per) { self[0].tell(m); return true; }
                return false;
            });
            self[0].tell(Boolean.TRUE);
        }
        List<Thread> ts = new ArrayList<>();
        for (int p = actorProducers; p < producers; p++) {
            int id = p;
            boolean pauses = rnd.nextBoolean();
            ts.add(Thread.ofPlatform().start(() -> {
                for (long n = 0; n < per; n++) {
                    sink.tell(new Seq(id, n));
                    if (pauses && (n & 1023) == 0) Thread.onSpinWait();
                }
            }));
        }
        String what = "fanIn(actorProducers=" + actorProducers + ", threadProducers=" + threadProducers + ", per=" + per + ", chunk=" + chunk + ")";
        await(done, what);
        for (Thread t : ts) t.join();
        check(err[0] == null, what + ": FIFO broken: " + err[0]);
        checks++;
    }

    // 3. Ask storm: concurrent askers against shared counters. Every reply must be unique, and the replies
    //    must add up to 1 + 2 + ... + n per counter.
    static final class Asker extends Task {
        final Fn<Oneshot<Long>> counter;
        final long n;
        final CountDownLatch done;
        final long[] sum;
        Oneshot<Long> pending;
        long i, mySum;

        Asker(Spindle rt, Fn<Oneshot<Long>> counter, long n, CountDownLatch done, long[] sum) {
            super(rt);
            this.counter = counter; this.n = n; this.done = done; this.sum = sum;
        }

        @Override protected Poll poll() {
            for (int k = 0; k < 64; k++) {
                if (pending == null) { pending = new Oneshot<>(); counter.tell(pending); }
                Long v = pending.poll(this);
                if (v == null) return Poll.PENDING;
                mySum += v;
                pending = null;
                if (++i == n) {
                    synchronized (sum) { sum[0] += mySum; }
                    done.countDown();
                    return Poll.READY;
                }
            }
            return Poll.YIELD;
        }
    }

    void askStorm() throws InterruptedException {
        int askers = 1 + rnd.nextInt(64);
        long each = 1 + rnd.nextInt(20_000);
        long[] count = {0};
        Fn<Oneshot<Long>> counter = new Fn<>(rt, f -> { f.complete(++count[0]); return true; });
        CountDownLatch done = new CountDownLatch(askers);
        long[] sum = {0};
        for (int a = 0; a < askers; a++) rt.spawn(new Asker(rt, counter, each, done, sum));
        String what = "askStorm(askers=" + askers + ", each=" + each + ")";
        await(done, what);
        long n = askers * each;
        synchronized (sum) { check(sum[0] == n * (n + 1) / 2, what + ": reply sum " + sum[0] + ", expected " + n * (n + 1) / 2); }
        checks++;
    }

    // 4. Idle wake-ups: an outside thread sends one message, waits for the reply, and sleeps a little so the
    //    workers park in between. A lost wake-up shows as a hang.
    void idleWakeups() throws InterruptedException {
        int rounds = 50 + rnd.nextInt(300);
        Fn<CountDownLatch> echo = new Fn<>(rt, l -> { l.countDown(); return true; });
        Fn<CountDownLatch> relay = new Fn<>(rt, l -> { echo.tell(l); return true; });
        for (int i = 0; i < rounds; i++) {
            CountDownLatch l = new CountDownLatch(1);
            (rnd.nextBoolean() ? relay : echo).tell(l);
            await(l, "idleWakeups(round " + i + " of " + rounds + ")");
            int pause = rnd.nextInt(4);
            if (pause == 1) Thread.onSpinWait();
            else if (pause == 2) Thread.sleep(0, 50_000);
            else if (pause == 3) Thread.sleep(1);
        }
        checks++;
    }

    // 5. Spawn tree: each actor spawns `fan` children until `depth`, each leaf reports to a collector.
    //    Wide fan-out overflows the 256-slot local queue into the injector.
    void spawnTree() throws InterruptedException {
        int fan = 1 + rnd.nextInt(600);
        int depth = 1 + rnd.nextInt(fan > 30 ? 2 : fan > 6 ? 4 : 8);
        long leaves = 1;
        for (int d = 0; d < depth; d++) leaves *= fan;
        if (leaves > 2_000_000) { depth = 1; leaves = fan; }
        long expected = leaves;
        long[] got = {0};
        CountDownLatch done = new CountDownLatch(1);
        Fn<Object> collector = new Fn<>(rt, m -> {
            if (++got[0] == expected) { done.countDown(); return false; }
            return true;
        });
        int f = fan, dep = depth;
        rt.spawn(new Once(rt, () -> spawnNode(f, dep, collector)));
        await(done, "spawnTree(fan=" + fan + ", depth=" + depth + ")");
        checks++;
    }

    void spawnNode(int fan, int depth, Fn<Object> collector) {
        new Fn<Integer>(rt, d -> {
            if (d == 0) collector.tell(Boolean.TRUE);
            else for (int i = 0; i < fan; i++) spawnNode(fan, d - 1, collector);
            return false;
        }).tell(depth);
    }

    // 6. Fiber mesh: as the mesh, but the messages hop between fibers and actors. Fibers move between workers at every
    //    pause, so this is what finds a send that goes to the queue of the wrong worker.
    static final class Hop extends Fiber<Integer> {
        final List<Task> all;
        final SplittableRandom r;
        final Runnable delivered;
        Hop(Spindle rt, List<Task> all, SplittableRandom r, Runnable delivered) {
            super(rt);
            this.all = all; this.r = r; this.delivered = delivered;
        }
        @SuppressWarnings("unchecked")
        @Override protected void body() {
            for (;;) {
                int ttl = receive();
                delivered.run();
                if (ttl == 0) continue;
                Task to = all.get(r.nextInt(all.size()));
                if (to instanceof Hop h) send(h, ttl - 1); else send((Fn<Integer>) to, ttl - 1);
            }
        }
    }

    @SuppressWarnings("unchecked")
    void fiberMesh() throws InterruptedException {
        int tasks = 2 + rnd.nextInt(1000);
        int initial = 1 + rnd.nextInt(3000);
        int ttl = rnd.nextInt(100);
        long expected = (long) initial * (ttl + 1);
        AtomicLong delivered = new AtomicLong();
        CountDownLatch done = new CountDownLatch(1);
        Runnable count = () -> { if (delivered.incrementAndGet() == expected) done.countDown(); };
        List<Task> all = new ArrayList<>(tasks);
        for (int i = 0; i < tasks; i++) {
            SplittableRandom r = rnd.split();
            if (i % 4 != 0) all.add(new Hop(rt, all, r, count));
            else all.add(new Fn<Integer>(rt, t -> {
                count.run();
                if (t == 0) return true;
                Task to = all.get(r.nextInt(all.size()));
                if (to instanceof Hop h) h.tell(t - 1); else ((Fn<Integer>) to).tell(t - 1);
                return true;
            }));
        }
        for (int i = 0; i < initial; i++) {
            Task to = all.get(i % tasks);
            if (to instanceof Hop h) h.tell(ttl); else ((Fn<Integer>) to).tell(ttl);
        }
        await(done, "fiberMesh(tasks=" + tasks + ", initial=" + initial + ", ttl=" + ttl + ")");
        Thread.sleep(2);
        check(delivered.get() == expected, "fiberMesh delivered " + delivered.get() + ", expected " + expected);
        checks++;
    }

    // 7. Fiber asks: fibers start each other, and ask one counter, which is a fiber as well.
    static final class Counter extends Fiber<Oneshot<Long>> {
        final long total;
        Counter(Spindle rt, long total) { super(rt); this.total = total; }
        @Override protected void body() { for (long i = 1; i <= total; i++) complete(receive(), i); }
    }

    static final class FiberAsker extends Fiber<Object> {
        final Counter counter;
        final int others;
        final long each;
        final AtomicLong sum;
        final CountDownLatch done;
        FiberAsker(Spindle rt, Counter counter, int others, long each, AtomicLong sum, CountDownLatch done) {
            super(rt);
            this.counter = counter; this.others = others; this.each = each; this.sum = sum; this.done = done;
        }
        @Override protected void body() {
            if (others > 0) spawn(new FiberAsker(rt, counter, others - 1, each, sum, done));
            long mine = 0;
            for (long i = 0; i < each; i++) {
                Oneshot<Long> reply = new Oneshot<>();
                send(counter, reply);
                mine += await(reply);
            }
            sum.addAndGet(mine);
            done.countDown();
        }
    }

    void fiberAsks() throws InterruptedException {
        int askers = 1 + rnd.nextInt(64);
        long each = 1 + rnd.nextInt(5_000), n = askers * each;
        AtomicLong sum = new AtomicLong();
        CountDownLatch done = new CountDownLatch(askers);
        rt.spawn(new FiberAsker(rt, new Counter(rt, n), askers - 1, each, sum, done));
        String what = "fiberAsks(askers=" + askers + ", each=" + each + ")";
        await(done, what);
        check(sum.get() == n * (n + 1) / 2, what + ": reply sum " + sum.get());
        checks++;
    }

    // 8. Fiber pairs: long conversations in small loops. That is what it takes for the JIT to inline a send into the loop
    //    and keep the thread it read there, so that the send goes to the queue of a worker the fiber has left. The fiber
    //    mesh does not find that.
    static final class Player extends Fiber<Object> {
        final long rounds;
        final CountDownLatch done;
        Player peer;
        Player(Spindle rt, long rounds, CountDownLatch done) { super(rt); this.rounds = rounds; this.done = done; }
        @Override protected void body() {
            Player to = peer;
            for (long i = 0; i < rounds; i++) {
                Object m = receive();
                send(to, m);
            }
            done.countDown();
        }
    }

    void fiberPairs() throws InterruptedException {
        int pairs = 1 + rnd.nextInt(500);
        long rounds = 1 + rnd.nextInt(2_000);
        CountDownLatch done = new CountDownLatch(2 * pairs);
        List<Player> first = new ArrayList<>(pairs);
        for (int i = 0; i < pairs; i++) {
            Player a = new Player(rt, rounds, done), b = new Player(rt, rounds, done);
            a.peer = b;
            b.peer = a;
            first.add(a);
        }
        rt.spawn(new Once(rt, () -> { for (Player p : first) p.tell(Boolean.TRUE); }));
        await(done, "fiberPairs(pairs=" + pairs + ", rounds=" + rounds + ")");
        checks++;
    }

    /** Runs random scenarios and says how many of each. Throws an AssertionError if one fails. */
    static String run(int workers, double seconds, long seed) throws InterruptedException {
        Stress s = new Stress(workers, seed);
        long end = System.nanoTime() + (long) (seconds * 1e9);
        String[] names = {"mesh", "fanIn", "askStorm", "idleWakeups", "spawnTree", "fiberMesh", "fiberAsks", "fiberPairs"};
        int[] runs = new int[names.length];
        try {
            while (System.nanoTime() < end) {
                int k = s.rnd.nextInt(names.length);
                switch (k) {
                    case 0 -> s.mesh();
                    case 1 -> s.fanIn();
                    case 2 -> s.askStorm();
                    case 3 -> s.idleWakeups();
                    case 4 -> s.spawnTree();
                    case 5 -> s.fiberMesh();
                    case 6 -> s.fiberAsks();
                    default -> s.fiberPairs();
                }
                runs[k]++;
            }
        } catch (AssertionError e) {
            throw new AssertionError("workers=" + workers + " seed=" + seed + ": " + e.getMessage(), e);
        }
        s.rt.close();
        StringBuilder sb = new StringBuilder("workers=" + workers + " seed=" + seed + " scenarios=" + s.checks);
        for (int i = 0; i < runs.length; i++) sb.append(' ').append(names[i]).append('=').append(runs[i]);
        return sb.toString();
    }

    public static void main(String[] args) {
        try {
            long seed = args.length > 2 ? Long.parseLong(args[2]) : System.nanoTime();
            System.out.println("PASS " + run(Integer.parseInt(args[0]), Double.parseDouble(args[1]), seed));
        } catch (Throwable t) {
            System.out.println("FAIL " + t);
            System.exit(1);
        }
    }
}
