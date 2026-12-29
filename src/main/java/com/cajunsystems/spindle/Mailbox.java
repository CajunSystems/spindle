package com.cajunsystems.spindle;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.Objects;

/**
 * Unbounded multi-producer, single-consumer queue (Vyukov's intrusive linked queue): one atomic swap per
 * send, no CAS loop, no lock. A send costs one 24-byte node allocation, where Tokio's mpsc fills
 * 32-slot blocks.
 *
 * <p>{@code next} is volatile (not release-only) on purpose. A sender writes {@code next} and then reads
 * the task state in wake(); the consumer writes the state and then reads {@code next}. That is a
 * store-then-load on both sides, which only sequentially consistent accesses order.
 */
final class Mailbox<M> {
    static final class Node<M> {
        M value;
        volatile Node<M> next;
        Node(M value) { this.value = value; }
    }

    private Node<M> head;              // consumer only
    @SuppressWarnings("unused")
    private volatile Node<M> tail;     // producers swap it

    Mailbox() {
        Node<M> stub = new Node<>(null);
        head = stub;
        tail = stub;
    }

    @SuppressWarnings("unchecked")
    void offer(M m) {
        Node<M> n = new Node<>(Objects.requireNonNull(m, "message"));   // poll() says "empty" with null
        Node<M> prev = (Node<M>) TAIL.getAndSet(this, n);
        prev.next = n;
    }

    /**
     * The next message, or null. Can return null for a moment after a send swapped the tail but before it
     * linked the node; that send's wake() comes after the link, so the message is not lost.
     */
    M poll() {
        Node<M> n = head.next;
        if (n == null) return null;
        head = n;
        M v = n.value;
        n.value = null;
        return v;
    }

    private static final VarHandle TAIL;
    static {
        try {
            TAIL = MethodHandles.lookup().findVarHandle(Mailbox.class, "tail", Node.class);
        } catch (ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }
    }
}
