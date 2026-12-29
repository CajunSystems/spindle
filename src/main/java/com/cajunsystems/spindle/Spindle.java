package com.cajunsystems.spindle;

import java.util.ArrayDeque;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;

/**
 * A Tokio-style runtime for the JVM: N platform worker threads, a local run queue per worker plus a LIFO
 * slot, work-stealing, a global injector, and Tokio's rules for waking idle workers (at most half the
 * workers search at once, and a worker is woken only when no one is already searching).
 *
 * <p>There is no I/O reactor, no timer and no pool for blocking calls: a task that blocks its thread holds up a
 * whole worker. The workers are daemon threads, so they do not keep the JVM alive.
 */
public final class Spindle implements AutoCloseable {
    /** Messages an actor handles per poll before it yields (Tokio's coop budget is 128). */
    public static final int BUDGET = 128;

    final Worker[] workers;
    final ConcurrentLinkedQueue<Task> injector = new ConcurrentLinkedQueue<>();
    private final AtomicInteger searchers = new AtomicInteger();
    private final ArrayDeque<Worker> idle = new ArrayDeque<>();
    private volatile int idleCount;
    volatile boolean shutdown;

    /** One worker per processor. */
    public Spindle() { this(Runtime.getRuntime().availableProcessors()); }

    public Spindle(int threads) {
        if (threads < 1) throw new IllegalArgumentException("threads must be at least 1, not " + threads);
        workers = new Worker[threads];
        for (int i = 0; i < threads; i++) workers[i] = new Worker(this, i);
        for (Worker w : workers) w.start();
    }

    public int threads() { return workers.length; }

    /** Starts a task of this runtime. Callable from any thread, but not from inside a {@link Fiber}: use {@link Fiber#spawn}. */
    public void spawn(Task t) {
        if (t.rt != this) throw new IllegalArgumentException("the task belongs to another runtime");
        t.wake();
    }

    void schedule(Task t, Worker from) {
        Worker w = from;
        if (w == null && Thread.currentThread() instanceof Worker cw) {
            // Finds most mistakes, not all: in a compiled fiber, cw may be a worker that the fiber has left.
            if (cw.inFiber) {
                inject(t);   // it is marked as scheduled already, so it has to run
                throw new IllegalStateException("inside a fiber, use its send(), complete() and spawn(): see Fiber");
            }
            w = cw;
        }
        if (w != null && w.rt == this) {
            w.scheduleLocal(t);
        } else {
            inject(t);
        }
    }

    private void inject(Task t) {
        injector.add(t);
        notifyParked();
    }

    /** Wakes one idle worker if there is new work and nobody is already searching for it. */
    void notifyParked() {
        if (searchers.get() != 0 || idleCount == 0) return;
        Worker w;
        synchronized (idle) {
            if (searchers.get() != 0) return;
            w = idle.pollLast();
            if (w == null) return;
            idleCount = idle.size();
            searchers.incrementAndGet();   // the woken worker starts out searching
        }
        w.notified = true;
        LockSupport.unpark(w);
    }

    boolean tryStartSearching() {
        int s = searchers.get();
        if (2 * s >= workers.length) return false;
        searchers.incrementAndGet();
        return true;
    }

    /** True if this was the last searcher. */
    boolean stopSearching() { return searchers.decrementAndGet() == 0; }

    void addIdle(Worker w) {
        synchronized (idle) {
            idle.addLast(w);
            idleCount = idle.size();
        }
    }

    /** False if a notifier already took w off the list (and is about to wake it). */
    boolean removeIdle(Worker w) {
        synchronized (idle) {
            boolean removed = idle.remove(w);
            idleCount = idle.size();
            return removed;
        }
    }

    boolean hasWork() {
        if (!injector.isEmpty()) return true;
        for (Worker w : workers) if (!w.local.isEmpty()) return true;
        return false;
    }

    /** Stops the workers once their current polls return, without waiting for that. Tasks that are not finished are dropped. */
    public void shutdown() {
        shutdown = true;
        for (Worker w : workers) LockSupport.unpark(w);
    }

    /** {@link #shutdown()}, and waits until the workers have stopped, unless called by one of them. */
    @Override public void close() {
        shutdown();
        if (Thread.currentThread() instanceof Worker w && w.rt == this) return;
        boolean interrupted = false;
        for (Worker w : workers) {
            while (w.isAlive()) {
                try {
                    w.join();
                } catch (InterruptedException e) {
                    interrupted = true;
                }
            }
        }
        if (interrupted) Thread.currentThread().interrupt();
    }
}
