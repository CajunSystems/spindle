<h1 align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/logo/spindle-logo-dark.svg">
    <img src="assets/logo/spindle-logo.svg" alt="Spindle" width="360">
  </picture>
</h1>

A task runtime for the JVM, inspired by [Tokio](https://tokio.rs): a work-stealing scheduler with actors and fibers on
top. It is small, has no dependencies, and is built to make passing messages between tasks cheap.

It is the scheduler that the runtime of [Korvai](https://github.com/CajunSystems/korvai) grew out of, on its own so that others can use it.

**Status: early.** The scheduler is stress-tested, but the API may still change, and there is
[no I/O, no timers and no pool for blocking calls](#what-is-missing).

## Use it

Needs JDK 21 or later. It is not on Maven Central yet, so build it into your local Maven repository:

```bash
./gradlew publishToMavenLocal
```

```kotlin
repositories { mavenLocal() }
dependencies { implementation("com.cajunsystems:spindle:0.1.0-SNAPSHOT") }
```

### Actors

An actor handles one message at a time, so its own fields need no locks:

```java
class Counter extends Actor<Counter.Msg> {
    sealed interface Msg {}
    record Add(int n) implements Msg {}
    record Get(CompletableFuture<Integer> reply) implements Msg {}

    private int total;

    Counter(Spindle rt) { super(rt); }

    @Override protected void receive(Msg m) {
        switch (m) {
            case Add a -> total += a.n();
            case Get g -> g.reply().complete(total);
        }
    }
}
```

```java
try (Spindle rt = new Spindle()) {   // one worker per processor
    Counter counter = new Counter(rt);
    for (int i = 1; i <= 100; i++) counter.tell(new Counter.Add(i));

    CompletableFuture<Integer> reply = new CompletableFuture<>();
    counter.tell(new Counter.Get(reply));
    System.out.println(reply.get());   // 5050
}
```

`tell` never blocks, and works from any thread, though not [inside a fiber](#fibers). `stop()` ends an actor after the current message.

### Fibers

A fiber is an actor in direct style: it calls `receive()` and `await()`, which suspend it without holding up a thread.

```java
class Doubler extends Fiber<Doubler.Request> {
    record Request(int n, Oneshot<Integer> reply) {}

    Doubler(Spindle rt) { super(rt); }

    @Override protected void body() {
        for (;;) {
            Request r = receive();
            complete(r.reply(), r.n() * 2);
        }
    }
}

class Client extends Fiber<Object> {
    private final Doubler doubler;
    private final CompletableFuture<Integer> result;

    Client(Spindle rt, Doubler doubler, CompletableFuture<Integer> result) {
        super(rt);
        this.doubler = doubler;
        this.result = result;
    }

    @Override protected void body() {
        int n = 1;
        for (int i = 0; i < 10; i++) {
            Oneshot<Integer> reply = new Oneshot<>();
            send(doubler, new Doubler.Request(n, reply));
            n = await(reply);
        }
        result.complete(n);
    }
}
```

```java
rt.spawn(new Client(rt, new Doubler(rt), result));   // result: 1024
```

Fibers run on `jdk.internal.vm.Continuation`, which the JDK does not export and may change in any release. Compiling Spindle and running
fibers needs this option; code that uses no fibers runs without it:

```
--add-exports java.base/jdk.internal.vm=ALL-UNNAMED
```

An application that starts with `java -jar` can put `Add-Exports: java.base/jdk.internal.vm` in its manifest instead.

**Inside a fiber, use its own `send`, `complete` and `spawn`**, never `tell()`, `Oneshot.complete()`, `wake()` or `Spindle.spawn()`. Those
usually throw an `IllegalStateException` there, but do not count on it: they do not if the other task is awake already, and may not once the
JIT has compiled the call. The reason: a fiber can pause on one worker and go on on another, but the JIT
assumes that `Thread.currentThread()` stays the same within a compiled method. So `tell()` could use the queue of the worker that the
fiber has left, and corrupt it. For the same reason, a fiber must not rely on a `ThreadLocal`, on who owns a `ReentrantLock` or on
`synchronized` across a pause.

### Tasks

`Actor` and `Fiber` are both a `Task`, and you can write your own: `poll()` does what it can, then returns `READY` (finished), `PENDING`
(waits for a `wake()`) or `YIELD` (lets others go first). `Oneshot` hands one value to a waiting task. This is the fastest way,
and the least convenient.

### What to know

- **Do not block a worker.** A handler that sleeps, waits or does blocking I/O stalls its worker, and the task it woke last waits with it.
- **An exception ends its task**, and goes to the default uncaught exception handler of the thread. Later messages are dropped silently.
- **Mailboxes have no limit.** A producer that is faster than its consumer uses up the memory.
- **`shutdown()` and `close()` drop what is not finished.** `close()` also waits for the workers to stop.

## What is missing

- I/O, timers, and a pool for blocking calls
- Supervision, bounded mailboxes and cancelling
- Bursts of short tasks keep more cores busy than they need: workers are woken, find nothing and park again.

## Speed

Nanoseconds per message (per actor for spawn, per request for ask), with the number of cores kept busy in brackets. Apple M4 Pro (14 cores), JDK 21:

| | Tokio | virtual threads | Spindle fibers | Spindle actors |
|---|---|---|---|---|
| ping_pong, one thread | 23 | 185 (1.0) | 123 (1.0) | 13 (1.0) |
| ping_pong, all cores | 40 | 1533 (3.3) | 122 (1.0) | 10 (1.0) |
| ask, all cores | 86 | 2945 (3.4) | 246 (1.0) | 27 (1.6) |
| spawn, all cores | 671 | 1259 (9.2) | 213 (12.9) | 286 (13.0) |
| pairs, all cores | 19 | 45 (11.9) | 31 (12.8) | 4 (12.1) |

**On JDK 25, virtual threads close much of the gap.** Ping-pong on all cores of a 4-core x86 cloud machine, nanoseconds per message:

| | JDK 21 | JDK 25 |
|---|---|---|
| virtual threads, `LinkedTransferQueue` | 4205 | 304 |
| virtual threads, `LinkedBlockingQueue` | 4287 | 1035 |
| Spindle fibers | 129 | 119 |

A virtual thread that pauses is still handed to another core, but that costs about a quarter as much. `LinkedTransferQueue` often avoids the pause
by spinning first, with about two cores busy. The hardware matters a lot: on another 4-core x86 machine, `LinkedTransferQueue` took 1450 to 1780 ns on
JDK 21 and 60 to 250 ns on JDK 25. The other scenarios have not been measured on JDK 25. The virtual-thread program is
[`VirtualThreadPing.java`](benchmarks/VirtualThreadPing.java).

How to read the first table:

- **These measure the runtime and nothing else.** The tasks do no work, so a real program gains much less.
- **It is not a contest with Tokio.** Its baseline, [`tokio_bench.rs.txt`](benchmarks/tokio_bench.rs.txt), uses a separate channel and task for
  each actor, about 6 to 8 atomic operations per message. A Spindle actor is its own mailbox: one atomic swap and at most one CAS.
  Tokio also does I/O and timers, which Spindle does not have.
- **The `ask` and actors here are hand-written state machines.** Fibers are slower because switching a JDK continuation takes about 110 ns.
- **They are from the prototype**, before the volatile write in [rule 5](#what-keeps-it-correct). On a 4-core x86 machine, that and the
  other changes since made no difference beyond the noise. On x86 in the cloud, expect numbers several times higher: there, ping_pong took about 55 ns.
- **Some rows are noisy**, most of all spawn, fan_in and pairs. The raw data is in [`benchmarks/`](benchmarks/), with other frameworks.

To measure it yourself:

```bash
./gradlew bench
```

```bash
MODE=single ./gradlew fiberBench
```

| Variable | Values | Default |
|---|---|---|
| `MODE` | `single` (one worker) or `default` (one per core) | `default` |
| `BENCH` | `ping_pong`, `fan_in`, `spawn`, `ask`, `pairs` (comma-separated), or `all` | `all` |
| `SCALE` | size multiplier | `1.0` |
| `WARMUP`, `ITERS` | unmeasured and measured runs | `3`, `5` |

## How it works

**Workers.** `new Spindle(n)` starts `n` daemon platform threads. Each repeats: find a task, poll it, repeat; park
when there is nothing.

**Where a worker looks for work, in order** (`Worker.next`, `Worker.steal`):

1. Every 61st time, the global injector first, so it can't be starved.
2. The LIFO slot.
3. Its own `LocalQueue`.
4. The injector.
5. Other workers' queues, starting at a random one, taking half of what's there.

**The LIFO slot** (`Worker.scheduleLocal`). A task woken by code running on worker W goes into W's LIFO slot. The task
already there moves to W's queue. So when A sends to B, B runs next on the same core while the message is still in
cache. That makes request/reply cheap and keeps a conversation on one core. Other workers can't steal from the
slot. After 3 LIFO polls in a row, the task goes to the back of the queue instead, so two chatty tasks can't starve
the rest.

**Local queue** (`LocalQueue`). A ring of 256. Only the owner pushes. The owner pops and thieves steal, both from the
head with a CAS on a 64-bit counter that never wraps, so a thief that read a stale slot always fails its CAS (no ABA).
When the ring is full, the owner moves the older half to the injector.

**Waking idle workers** (`Spindle.notifyParked`, Tokio's rules):

- A worker is woken only if no other worker is already searching for work. That searcher will find the new work.
- At most half the workers search at once.
- A woken worker starts as a searcher. When the last searcher finds work, it wakes another, so new work keeps
  spreading.
- Pushing to the LIFO slot doesn't wake anyone; moving a task into the queue does.

**Parking without losing a wake-up** (`Worker.park`). A worker stops searching, adds itself to the idle list, then
looks at every queue once more before it parks. A producer pushes its task and then reads the searcher and idle
counts. Both sides write and then read sequentially consistent (volatile) variables, so one of them always sees
the other.

**Budget.** An actor handles at most 128 messages per poll, then returns YIELD and goes to the back of the queue
(Tokio's coop budget).

## What keeps it correct

1. **A task is in at most one queue, and polled by one thread at a time.** The state word enforces it:

   | From | Event | To |
   |---|---|---|
   | IDLE | `wake()` (CAS) | SCHEDULED, and the task is pushed to a queue. Only this transition schedules. |
   | SCHEDULED | a worker takes it | RUNNING |
   | RUNNING | `wake()` (CAS) | NOTIFIED. The wake-up isn't lost: the task is polled again. |
   | RUNNING | `poll()` returns PENDING (CAS) | IDLE |
   | NOTIFIED | `poll()` returns PENDING | SCHEDULED, and the task goes back into a queue |
   | RUNNING | `poll()` returns YIELD | SCHEDULED, back of the queue |
   | RUNNING | `poll()` returns READY | DONE; later wakes are ignored |

   `-ea:com.cajunsystems.spindle...` turns on an assertion in `Task.run` that fails if two threads poll one task at once.

2. **A sent message is never stranded in the mailbox of an idle actor.** The sender links the node (a volatile
   write), then reads the state in `wake()`. The actor sets RUNNING (a volatile write), then reads the mailbox. Both
   must be sequentially consistent, not release/acquire: it is a store-then-load on both sides. That's why
   `Mailbox.Node.next` is `volatile`.

3. **Owner-only operations** (`LocalQueue.push`, `pop`, the LIFO slot) run only on the worker's own thread.
   `Spindle.schedule` finds that worker from `Thread.currentThread()`. **The exception is fibers:** see [above](#fibers).

4. **`Oneshot`**: `complete` writes the value and then reads the waiter. `poll` writes the waiter and then reads the
   value. One side always sees the other. A spurious extra wake-up is harmless.

5. **`LocalQueue.push` publishes with a volatile write**, not a release, because `notifyParked` then reads the idle count: the same
   store-then-load as in 2. With a release write, x86 may do the read first, and a task waits although a worker is idle.

## Working on it

```bash
./gradlew build
```

```bash
./gradlew stress --args="4 60"
```

`build` runs the tests, with 5 s of the stress test on each of 1, 4 and 16 workers. `stress` runs it for longer: it takes workers, seconds and
optionally a seed, which repeats the choice of scenarios but not the timing. **Run it after any change to the scheduler,** with fewer and with
more workers than cores.

| Scenario | What it targets | What it checks |
|---|---|---|
| `mesh` | Messages hop between random actors: LIFO slot, stealing, overflow, wakes while running | the exact number of deliveries |
| `fanIn` | Actors and outside threads all send to one actor | the order per sender, and every message once |
| `askStorm` | Up to 64 tasks ask one counter | the replies sum to 1 + 2 + … + n |
| `idleWakeups` | An outside thread sends while the workers park | no lost wake-up |
| `spawnTree` | Wide, deep trees of actors: overflow into the injector | the number of leaves |
| `fiberMesh` | As `mesh`, between fibers and actors | the exact number of deliveries |
| `fiberAsks` | Fibers that start each other and ask one fiber | the sum of the replies |
| `fiberPairs` | Long conversations in small loops, where the JIT would keep the wrong thread | both ends finish |

A scenario that takes longer than 30 s fails as a hang.

## License

[MIT](LICENSE)
