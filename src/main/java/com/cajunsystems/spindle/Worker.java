package com.cajunsystems.spindle;

import java.util.SplittableRandom;
import java.util.concurrent.locks.LockSupport;

/**
 * One platform thread of the runtime. Where it looks for work, in order: every 61st tick the global
 * injector (so it isn't starved), the LIFO slot, its own queue, the injector, then other workers' queues.
 * Each step copies Tokio's multi-threaded scheduler.
 *
 * <p>The LIFO slot holds the task this worker woke most recently. When A messages B, B runs next on the
 * same core while A's message is still in cache. That is what makes ping-pong and ask cheap. Other
 * workers can't steal it, and after 3 LIFO polls in a row the task goes to the back of the queue.
 */
final class Worker extends Thread {
    static final int MAX_LIFO_POLLS = 3;
    static final int INJECTOR_INTERVAL = 61;

    final Spindle rt;
    final LocalQueue local = new LocalQueue();
    private final SplittableRandom rnd;
    private Task lifo;
    private int lifoPolls, tick;
    private boolean searching;
    volatile boolean notified;
    /** Whether a {@link Fiber} is mounted on this worker, to catch calls that a fiber must not make. */
    boolean inFiber;

    Worker(Spindle rt, int index) {
        super("spindle-" + index);
        this.rt = rt;
        this.rnd = new SplittableRandom(index * 0x9E3779B97F4A7C15L);
        setDaemon(true);
    }

    @Override
    public void run() {
        while (!rt.shutdown) {
            Task t = next();
            if (t == null && startSearching()) t = steal();
            if (t != null) {
                if (searching) stopSearching();
                t.run(this);
                Thread.interrupted();   // is not meant for the next task
                continue;
            }
            park();
        }
    }

    /** Reports what a task threw. Nothing that a handler does may end the worker. */
    void uncaught(Throwable t) {
        try {
            getUncaughtExceptionHandler().uncaughtException(this, t);
        } catch (Throwable ignored) {
            // As the JVM does with what an uncaught exception handler throws.
        }
    }

    private Task next() {
        if (++tick % INJECTOR_INTERVAL == 0) {
            Task t = rt.injector.poll();
            if (t != null) return t;
        }
        Task t = lifo;
        if (t != null) {
            lifo = null;
            if (lifoPolls++ < MAX_LIFO_POLLS) return t;
            local.push(t, rt.injector);   // LIFO cap reached: to the back of the queue, no notify (as Tokio)
        }
        lifoPolls = 0;
        t = local.pop();
        return t != null ? t : rt.injector.poll();
    }

    /** A task woken from this worker's thread goes to the LIFO slot; the one it displaces, to the queue. */
    void scheduleLocal(Task t) {
        Task prev = lifo;
        lifo = t;
        if (prev != null) {
            local.push(prev, rt.injector);
            rt.notifyParked();
        }
    }

    /** A task that yielded, or was woken while running, goes to the back of the queue. */
    void yieldTask(Task t) {
        local.push(t, rt.injector);
        rt.notifyParked();
    }

    private boolean startSearching() {
        if (searching) return true;
        if (!rt.tryStartSearching()) return false;
        searching = true;
        return true;
    }

    /** Found work. The last searcher to stop wakes another worker, so new work keeps spreading (as Tokio). */
    private void stopSearching() {
        searching = false;
        if (rt.stopSearching()) rt.notifyParked();
    }

    private Task steal() {
        Worker[] ws = rt.workers;
        int n = ws.length, start = rnd.nextInt(n);
        for (int i = 0; i < n; i++) {
            Worker v = ws[(start + i) % n];
            if (v == this) continue;
            Task t = v.local.stealInto(local);
            if (t != null) return t;
        }
        return rt.injector.poll();
    }

    /**
     * Goes idle without losing a wake-up: stop searching, join the idle list, then look at every queue once
     * more. A producer pushes before it reads the counters, and we update the counters before we look, so
     * one of us always sees the other.
     */
    private void park() {
        if (searching) {
            searching = false;
            rt.stopSearching();
        }
        rt.addIdle(this);
        if (rt.hasWork() && rt.removeIdle(this)) return;
        while (!notified) {
            if (rt.shutdown) return;
            Thread.interrupted();   // or park() would return at once, again and again
            LockSupport.park(rt);
        }
        notified = false;
        searching = true;   // whoever woke us counted us as a searcher
    }
}
