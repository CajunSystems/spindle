package com.cajunsystems.spindle;

/**
 * An actor is a task whose poll drains its mailbox: up to {@link Spindle#BUDGET} messages, then it yields
 * so one busy actor can't hog a worker (Tokio's coop budget).
 *
 * <p>It needs no {@link Spindle#spawn}: the first message starts it. An actor that nobody refers to any more is
 * garbage collected. If {@link #receive} throws, the actor ends as with {@link #stop}.
 */
public abstract class Actor<M> extends Task {
    final Mailbox<M> mailbox = new Mailbox<>();
    private boolean stopped;

    protected Actor(Spindle rt) { super(rt); }

    /** Sends a message. From any thread, but not from inside a {@link Fiber}: use {@link Fiber#send}. */
    public final void tell(M m) {
        mailbox.offer(m);
        wake();
    }

    /** Handles one message. Called by one worker at a time, so the actor's own fields need no locks. Must not block. */
    protected abstract void receive(M m);

    /** Ends the actor after the current message. Later messages are dropped. */
    protected final void stop() { stopped = true; }

    @Override
    protected final Poll poll() {
        for (int i = 0; i < Spindle.BUDGET; i++) {
            M m = mailbox.poll();
            if (m == null) return Poll.PENDING;
            receive(m);
            if (stopped) return Poll.READY;
        }
        return Poll.YIELD;
    }
}
