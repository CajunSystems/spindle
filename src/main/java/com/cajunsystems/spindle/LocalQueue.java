package com.cajunsystems.spindle;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.Arrays;
import java.util.Queue;

/**
 * A worker's run queue, like Tokio's: a fixed ring of 256 tasks. Only the owner pushes. The owner and any
 * number of thieves take from the head with a CAS. The head and tail are 64-bit counters that never wrap,
 * so a thief that read a stale slot always fails its CAS (no ABA). When full, the owner moves the older
 * half to the global injector.
 */
final class LocalQueue {
    static final int CAP = 256, MASK = CAP - 1;

    private final Task[] buf = new Task[CAP];
    private volatile long head;   // owner pop and thieves, by CAS
    private volatile long tail;   // written by the owner only

    int size() { return (int) Math.max(0, tail - head); }

    boolean isEmpty() { return tail <= head; }

    /** Owner only. */
    void push(Task t, Queue<Task> overflow) {
        for (;;) {
            long tl = tail, h = head;
            if (tl - h < CAP) {
                buf[(int) tl & MASK] = t;
                // Volatile, not release: notifyParked() reads the idle count next, and a worker that parks does the two the
                // other way round. On x86 a release store may still be in the store buffer when that read happens, and
                // then neither sees the other: the task waits although a worker is idle.
                tail = tl + 1;
                return;
            }
            // Full: claim the older half and move it, plus t, to the injector.
            int n = CAP / 2;
            Task[] batch = new Task[n + 1];
            for (int i = 0; i < n; i++) batch[i] = buf[(int) (h + i) & MASK];
            if (HEAD.compareAndSet(this, h, h + n)) {
                batch[n] = t;
                overflow.addAll(Arrays.asList(batch));
                return;
            }
            // A thief moved the head: there is room now, or we try again.
        }
    }

    /** Owner only. */
    Task pop() {
        for (;;) {
            long h = head;
            if (h >= tail) return null;
            Task t = buf[(int) h & MASK];
            if (HEAD.compareAndSet(this, h, h + 1)) return t;
        }
    }

    /**
     * Called by dst's owner: moves about half of this queue into dst and returns one of the moved tasks,
     * or null if there was nothing to take.
     */
    Task stealInto(LocalQueue dst) {
        long dt = dst.tail;
        if (dt - dst.head > CAP / 2) return null;   // no room; shouldn't happen, dst is empty when stealing
        for (;;) {
            long h = head, tl = tail;
            long avail = tl - h;
            if (avail <= 0) return null;
            int n = (int) Math.min(avail - avail / 2, CAP / 2);
            for (int i = 0; i < n; i++) dst.buf[(int) (dt + i) & MASK] = buf[(int) (h + i) & MASK];
            if (HEAD.compareAndSet(this, h, h + n)) {
                Task mine = dst.buf[(int) (dt + n - 1) & MASK];
                if (n > 1) TAIL.setRelease(dst, dt + n - 1);   // publish the rest
                return mine;
            }
        }
    }

    private static final VarHandle HEAD, TAIL;
    static {
        try {
            MethodHandles.Lookup l = MethodHandles.lookup();
            HEAD = l.findVarHandle(LocalQueue.class, "head", long.class);
            TAIL = l.findVarHandle(LocalQueue.class, "tail", long.class);
        } catch (ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }
    }
}
