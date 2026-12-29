package com.cajunsystems.spindle;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.Objects;

/**
 * A unit of work the runtime polls: the counterpart of a Rust {@code Future} plus Tokio's task header.
 * Java has no async/await, so a task is a hand-written state machine: {@link #poll()} does what it can,
 * then returns READY (finished), PENDING (waiting for a {@link #wake()}) or YIELD (ran out of budget).
 *
 * <p>The state word works like Tokio's: wake() schedules a task at most once, and a wake that arrives while
 * the task is running sets NOTIFIED so the task is polled again instead of the wake being lost.
 *
 * <p>A poll that throws ends the task, and the exception goes to the worker thread's uncaught exception handler:
 * {@link Thread#setDefaultUncaughtExceptionHandler}, or the standard error if there is none.
 */
public abstract class Task {
    public enum Poll { READY, PENDING, YIELD }

    static final int IDLE = 0, SCHEDULED = 1, RUNNING = 2, NOTIFIED = 3, DONE = 4;

    private volatile int state = IDLE;
    final Spindle rt;
    /** The worker polling this task now. Fibers read it after every yield (see Fiber). */
    Worker carrier;
    /** With -ea only: the thread polling this task, to catch two polls at once. */
    private volatile Thread runner;

    protected Task(Spindle rt) { this.rt = Objects.requireNonNull(rt, "rt"); }

    /** Makes progress. Called by one worker at a time, never concurrently. */
    protected abstract Poll poll();

    /** Asks for this task to be polled. Safe from any thread, any number of times. Not from inside a Fiber: see Fiber. */
    public final void wake() { wake(null); }

    /** `from`: the worker the caller runs on, if it knows; otherwise found from the current thread. */
    final void wake(Worker from) {
        for (;;) {
            int s = state;
            if (s == IDLE) {
                if (STATE.compareAndSet(this, IDLE, SCHEDULED)) { rt.schedule(this, from); return; }
            } else if (s == RUNNING) {
                if (STATE.compareAndSet(this, RUNNING, NOTIFIED)) return;
            } else {
                return;   // already scheduled, already notified, or done
            }
        }
    }

    final void run(Worker w) {
        // A volatile write, then the task's reads (e.g. of its mailbox): this ordering is what stops a
        // message sent just before we go IDLE from being lost. See Mailbox.
        assert enter() : "task polled by two threads at once: " + this + " also on " + runner + ", state was " + state;
        state = RUNNING;
        carrier = w;
        Poll p;
        try {
            p = Objects.requireNonNull(poll(), "poll() returned null");
        } catch (Throwable t) {
            w.uncaught(t);
            p = Poll.READY;
        }
        assert leave();
        switch (p) {
            case READY -> state = DONE;
            case YIELD -> { state = SCHEDULED; w.yieldTask(this); }
            case PENDING -> {
                if (!STATE.compareAndSet(this, RUNNING, IDLE)) {   // woken while running: poll again
                    state = SCHEDULED;
                    w.yieldTask(this);
                }
            }
        }
    }

    private boolean enter() { return RUNNER.compareAndSet(this, null, Thread.currentThread()); }
    private boolean leave() { runner = null; return true; }

    private static final VarHandle STATE, RUNNER;
    static {
        try {
            STATE = MethodHandles.lookup().findVarHandle(Task.class, "state", int.class);
            RUNNER = MethodHandles.lookup().findVarHandle(Task.class, "runner", Thread.class);
        } catch (ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }
    }
}
