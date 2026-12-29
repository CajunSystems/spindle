package com.cajunsystems.spindle;

import java.util.Objects;

/**
 * A single-value channel, polled like a Rust future: {@link #poll(Task)} returns the value or registers
 * the task to be woken when it arrives. Values may not be null.
 *
 * <p>For one producer, which completes it once, and one task that waits. To hand a result to a thread outside the
 * runtime, use a {@link java.util.concurrent.CompletableFuture}.
 */
public final class Oneshot<T> {
    private static final Object EMPTY = new Object();
    private volatile Object value = EMPTY;
    private volatile Task waiter;

    /** Sets the value and wakes the waiting task. Not from inside a {@link Fiber}: use {@link Fiber#complete}. */
    public void complete(T v) { complete(v, null); }

    void complete(T v, Worker from) {
        value = Objects.requireNonNull(v, "value");
        Task w = waiter;           // write value, then read waiter...
        if (w != null) w.wake(from);
    }

    /** The value, or null after registering {@code cx} to be woken. */
    @SuppressWarnings("unchecked")
    public T poll(Task cx) {
        Object v = value;
        if (v != EMPTY) return (T) v;
        waiter = cx;               // ...write waiter, then read value: one side always sees the other
        v = value;
        return v == EMPTY ? null : (T) v;
    }
}
