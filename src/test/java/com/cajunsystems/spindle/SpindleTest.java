package com.cajunsystems.spindle;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

@Timeout(60)
class SpindleTest {
    private final Spindle rt = new Spindle(2);

    @AfterEach void close() { rt.close(); }

    private <M> Actor<M> actor(Consumer<M> handler) {
        return new Actor<>(rt) {
            @Override protected void receive(M m) { handler.accept(m); }
        };
    }

    private Fiber<Object> fiber(Consumer<Fiber<Object>> body) {
        return new Fiber<>(rt) {
            @Override protected void body() { body.accept(this); }
        };
    }

    private static <T> T get(CompletableFuture<T> f) throws Exception { return f.get(10, TimeUnit.SECONDS); }

    /** What the workers report until `body` returns. */
    private static void withUncaught(ThrowingConsumer body) throws Exception {
        BlockingQueue<Throwable> seen = new LinkedBlockingQueue<>();
        Thread.UncaughtExceptionHandler old = Thread.getDefaultUncaughtExceptionHandler();
        Thread.setDefaultUncaughtExceptionHandler((t, e) -> seen.add(e));
        try {
            body.accept(seen);
        } finally {
            Thread.setDefaultUncaughtExceptionHandler(old);
        }
    }
    private interface ThrowingConsumer { void accept(BlockingQueue<Throwable> seen) throws Exception; }

    private static Throwable next(BlockingQueue<Throwable> seen) throws InterruptedException {
        Throwable t = seen.poll(10, TimeUnit.SECONDS);
        assertTrue(t != null, "nothing was reported");
        return t;
    }

    @Test void messagesArriveInOrder() throws Exception {
        List<Integer> got = new ArrayList<>();
        CompletableFuture<List<Integer>> all = new CompletableFuture<>();
        Actor<Integer> a = actor(i -> { got.add(i); if (i == 999) all.complete(got); });
        List<Integer> sent = new ArrayList<>();
        for (int i = 0; i < 1000; i++) { sent.add(i); a.tell(i); }
        assertEquals(sent, get(all));
    }

    @Test void aStoppedActorGetsNothingMore() throws Exception {
        List<Integer> got = new ArrayList<>();
        CompletableFuture<Object> stopped = new CompletableFuture<>();
        Actor<Integer> a = new Actor<>(rt) {
            @Override protected void receive(Integer i) {
                got.add(i);
                if (i == 1) { stop(); stopped.complete(i); }
            }
        };
        for (int i = 0; i < 5; i++) a.tell(i);
        get(stopped);
        rt.close();   // waits for the poll that handled it, which would go on with the rest
        assertEquals(List.of(0, 1), got);
    }

    @Test void whatATaskThrowsIsReportedAndTheWorkersGoOn() throws Exception {
        withUncaught(seen -> {
            for (int i = 0; i < 10; i++) {
                actor(m -> { throw new IllegalStateException("boom"); }).tell(1);
                assertEquals("boom", next(seen).getMessage());
                fiber(self -> { throw new IllegalStateException("fiber boom"); }).tell(1);
                assertEquals("fiber boom", next(seen).getMessage());
            }
            rt.spawn(new Task(rt) { @Override protected Poll poll() { return null; } });
            assertInstanceOf(NullPointerException.class, next(seen));
        });
        CompletableFuture<Object> ok = new CompletableFuture<>();
        actor(ok::complete).tell("still here");
        assertEquals("still here", get(ok));
    }

    @Test void aHandlerThatThrowsDoesNotEndTheWorker() throws Exception {
        Thread.UncaughtExceptionHandler old = Thread.getDefaultUncaughtExceptionHandler();
        Thread.setDefaultUncaughtExceptionHandler((t, e) -> { throw new RuntimeException("handler"); });
        try {
            for (int i = 0; i < 10; i++) actor(m -> { throw new RuntimeException("task"); }).tell(1);
            Thread.sleep(50);
        } finally {
            Thread.setDefaultUncaughtExceptionHandler(old);
        }
        for (Worker w : rt.workers) assertTrue(w.isAlive());
    }

    /** An interrupted thread cannot park, so an idle worker would spin. */
    @Test void anInterruptDoesNotStayWithTheWorker() throws Exception {
        try (Spindle one = new Spindle(1)) {
            CompletableFuture<Boolean> next = new CompletableFuture<>();
            Actor<Object> a = new Actor<>(one) {
                @Override protected void receive(Object m) {
                    if (m.equals("interrupt")) Thread.currentThread().interrupt();
                    else next.complete(Thread.currentThread().isInterrupted());
                }
            };
            a.tell("interrupt");
            assertIdle(one.workers[0]);
            one.workers[0].interrupt();
            assertIdle(one.workers[0]);

            one.spawn(new Task(one) {
                @Override protected Poll poll() {
                    a.tell("next");
                    Thread.currentThread().interrupt();
                    return Poll.READY;
                }
            });
            assertFalse(get(next), "the next task got the interrupt");
        }
    }

    private static void assertIdle(Worker w) throws InterruptedException {
        var threads = java.lang.management.ManagementFactory.getThreadMXBean();
        Thread.sleep(50);
        long before = threads.getThreadCpuTime(w.threadId());
        Thread.sleep(300);
        long millis = (threads.getThreadCpuTime(w.threadId()) - before) / 1_000_000;
        assertTrue(millis < 100, "an idle worker used " + millis + " ms of 300");
    }

    @Test void nullsAreRefused() {
        assertThrows(NullPointerException.class, () -> actor(m -> { }).tell(null));
        assertThrows(NullPointerException.class, () -> new Oneshot<>().complete(null));
    }

    @Test void theRuntimeChecksItsArguments() {
        assertThrows(IllegalArgumentException.class, () -> new Spindle(0));
        try (Spindle other = new Spindle(1)) {
            assertThrows(IllegalArgumentException.class, () -> other.spawn(actor(m -> { })));
        }
    }

    @Test void actorsOfTwoRuntimesTalk() throws Exception {
        try (Spindle other = new Spindle(1)) {
            CompletableFuture<String> got = new CompletableFuture<>();
            Actor<String> here = actor(got::complete);
            new Actor<String>(other) {
                @Override protected void receive(String m) { here.tell(m + "!"); }
            }.tell("hello");
            assertEquals("hello!", get(got));
        }
    }

    @Test void closeWaitsForTheWorkers() {
        rt.close();
        for (Worker w : rt.workers) assertFalse(w.isAlive());
        rt.close();
    }

    @Test void aWorkerCanCloseItsOwnRuntime() throws Exception {
        actor(m -> rt.close()).tell(1);
        for (Worker w : rt.workers) assertTrue(w.join(java.time.Duration.ofSeconds(10)));
    }

    /** A fiber that sends to an actor, starts a task and answers, after it has paused. */
    @Test void fibersReachEverything() throws Exception {
        CompletableFuture<String> actorGot = new CompletableFuture<>(), taskRan = new CompletableFuture<>(), answered = new CompletableFuture<>();
        Actor<String> a = actor(actorGot::complete);
        Fiber<Oneshot<String>> server = new Fiber<>(rt) {
            @Override protected void body() {
                Oneshot<String> reply = receive();
                send(a, "sent");
                spawn(new Task(rt) { @Override protected Poll poll() { taskRan.complete("ran"); return Poll.READY; } });
                complete(reply, "reply");
            }
        };
        rt.spawn(new Fiber<Object>(rt) {
            @Override protected void body() {
                Oneshot<String> reply = new Oneshot<>();
                send(server, reply);
                answered.complete(await(reply));
            }
        });
        assertEquals("sent", get(actorGot));
        assertEquals("ran", get(taskRan));
        assertEquals("reply", get(answered));
    }

    @Test void whatAFiberMustNotCallThrows() throws Exception {
        withUncaught(seen -> {
            CompletableFuture<Object> got = new CompletableFuture<>();
            Actor<Object> a = actor(got::complete);
            fiber(self -> a.tell("told")).tell(1);
            assertInstanceOf(IllegalStateException.class, next(seen));
            assertEquals("told", get(got));   // the receiver is not stuck

            fiber(self -> rt.spawn(actor(m -> { }))).tell(1);
            assertInstanceOf(IllegalStateException.class, next(seen));

            Fiber<Object> other = fiber(self -> { });
            fiber(self -> other.tell(1)).tell(1);
            assertInstanceOf(IllegalStateException.class, next(seen));

            fiber(self -> actor(m -> { }).wake()).tell(1);
            assertInstanceOf(IllegalStateException.class, next(seen));

            Oneshot<String> oneshot = new Oneshot<>();
            oneshot.poll(actor(m -> { }));   // now that actor waits for it
            fiber(self -> oneshot.complete("value")).tell(1);
            assertInstanceOf(IllegalStateException.class, next(seen));
        });
    }

    @Test void fibersReachAnotherRuntime() throws Exception {
        try (Spindle other = new Spindle(1)) {
            CompletableFuture<Thread> actorRan = new CompletableFuture<>(), taskRan = new CompletableFuture<>();
            Actor<Object> there = new Actor<>(other) {
                @Override protected void receive(Object m) { actorRan.complete(Thread.currentThread()); }
            };
            Task task = new Task(other) {
                @Override protected Poll poll() { taskRan.complete(Thread.currentThread()); return Poll.READY; }
            };
            rt.spawn(new Fiber<Object>(rt) {
                @Override protected void body() {
                    send(there, 1);
                    spawn(task);
                }
            });
            assertEquals(other.workers[0], get(actorRan));
            assertEquals(other.workers[0], get(taskRan));
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 4, 16})
    void stress(int workers) throws Exception { System.out.println(Stress.run(workers, 5, System.nanoTime())); }
}
