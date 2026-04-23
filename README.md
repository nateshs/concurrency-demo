# Java Concurrency Quick Reference

Runnable examples for every major concurrency primitive in `java.util.concurrent`. Use this as a lookup when you need to remember how something works or which tool fits your problem.

---

## Which tool do I need?

| Problem | Use |
|---------|-----|
| Mutual exclusion with more control than `synchronized` | `ReentrantLock` |
| Many readers, occasional writers | `ReadWriteLock` |
| High-read throughput, rare writes | `StampedLock` (optimistic read) |
| Limit concurrent access to a resource | `Semaphore` |
| Wait for N tasks to finish (one-shot) | `CountDownLatch` |
| All threads wait at a checkpoint, then continue together | `CyclicBarrier` |
| Like CyclicBarrier but participants join/leave dynamically | `Phaser` |
| Run tasks on a thread pool | `ExecutorService` |
| Task with a return value + timeout/cancellation | `Callable` + `Future` |
| Non-blocking async pipelines, chaining, fan-out | `CompletableFuture` |
| Divide-and-conquer parallel computation | `ForkJoinPool` |
| Per-thread state without passing parameters | `ThreadLocal` |
| Prevent deadlock when acquiring multiple locks | `tryLock` + backoff |

---

## Locks

### ReentrantLock
**When:** Need timed acquisition, interruptible locking, or multiple wait conditions on the same lock.
```java
ReentrantLock lock = new ReentrantLock();
Condition notFull  = lock.newCondition();
Condition notEmpty = lock.newCondition();
```
- Use `lock.tryLock(timeout, unit)` to avoid blocking forever.
- Always release in `finally`.
- Multiple `Condition`s let producers and consumers signal each other independently (vs. `notifyAll` waking everyone).

See: `ReentrantLockDemo.java`

---

### ReadWriteLock
**When:** Data is read far more often than written; reads are safe to run concurrently.
```java
ReadWriteLock rwl = new ReentrantReadWriteLock();
rwl.readLock().lock();   // multiple threads can hold this simultaneously
rwl.writeLock().lock();  // exclusive
```
- **Striped locking:** shard a large map into N buckets each with its own lock to reduce contention.

See: `ReadWriteLockWithDemo.java`

---

### StampedLock
**When:** Read-heavy workload where even `ReadWriteLock` causes contention.
```java
StampedLock sl = new StampedLock();
long stamp = sl.tryOptimisticRead();
// ... read fields ...
if (!sl.validate(stamp)) {
    stamp = sl.readLock();  // fallback to real read lock
    try { /* re-read */ } finally { sl.unlockRead(stamp); }
}
```
- Optimistic read holds **no lock** — fastest path, but must validate.
- Cannot be used with `Condition`.

See: `StampedLockDemo.java`

---

### Deadlock Prevention
**When:** A thread must acquire two or more locks simultaneously.
```java
if (lock1.tryLock(timeout, unit)) {
    if (lock2.tryLock(timeout, unit)) { /* do work */ }
    else { lock1.unlock(); /* back off and retry */ }
}
```
- Back off with randomized delay to avoid livelock.
- Alternative: always acquire locks in a consistent global order.

See: `DeadlockPreventionUsingReentrantLocks.java`

---

## Synchronizers

### Semaphore
**When:** Limit the number of threads that can access a resource concurrently (connection pool, rate limiter).
```java
Semaphore sem = new Semaphore(3); // max 3 concurrent
sem.acquire();
try { /* use resource */ } finally { sem.release(); }
```

See: `SemaphoreDemo.java`

---

### CountDownLatch
**When:** One-shot coordination — either wait for N workers, or hold N workers until a signal.

```java
// Pattern 1: wait for workers
CountDownLatch done = new CountDownLatch(N);
// each worker calls done.countDown() when finished
done.await(); // manager blocks here

// Pattern 2: starting gun
CountDownLatch start = new CountDownLatch(1);
// workers call start.await(), then manager calls start.countDown()
```
- Not reusable. Use `CyclicBarrier` if you need to reset.

See: `CountDownLatchDemoWorkerManager.java`, `CountDownLatchDemoRaceStart.java`

---

### CyclicBarrier
**When:** A fixed group of threads must all reach a point before any proceeds. Reusable across phases.
```java
CyclicBarrier barrier = new CyclicBarrier(N, () -> System.out.println("phase done"));
// each thread calls:
barrier.await();
```

See: `CyclicBarrierDemo.java`

---

### Phaser
**When:** Like `CyclicBarrier` but the number of participants changes at runtime, or you need async arrival.
```java
Phaser phaser = new Phaser(1); // register self
phaser.register();             // dynamic join
phaser.arriveAndAwaitAdvance(); // sync barrier
phaser.arriveAndDeregister();  // dynamic leave
```

See: `PhaserDemo.java`

---

## Thread Pools

### ExecutorService
```java
// Fixed — predictable resource usage, CPU-bound work
ExecutorService pool = Executors.newFixedThreadPool(N);

// Cached — short-lived tasks, I/O-bound work (threads expire after 60s idle)
ExecutorService pool = Executors.newCachedThreadPool();

// Single — ordered, sequential background execution
ExecutorService pool = Executors.newSingleThreadExecutor();

// Scheduled — delayed or periodic tasks
ScheduledExecutorService pool = Executors.newScheduledThreadPool(N);
pool.scheduleAtFixedRate(task, initialDelay, period, unit);
```
- Always shut down: `pool.shutdown()` then `pool.awaitTermination(...)`.

See: `ExecutorDemo.java`

---

## Task Execution

### Callable + Future
**When:** Need a return value, checked exceptions, or timeout/cancellation from a submitted task.
```java
Future<String> future = pool.submit(() -> expensiveCall());
String result = future.get(5, TimeUnit.SECONDS); // blocks, throws on timeout
future.cancel(true);
```

See: `CallableFutureDemo.java`

---

### CompletableFuture
**When:** Non-blocking pipelines, chaining async steps, fan-out/fan-in.

```java
// Chain
CompletableFuture.supplyAsync(() -> fetch())
    .thenApply(data -> transform(data))
    .thenAccept(result -> save(result));

// Fan-out then join
CompletableFuture<String> a = CompletableFuture.supplyAsync(() -> callA());
CompletableFuture<String> b = CompletableFuture.supplyAsync(() -> callB());
CompletableFuture.allOf(a, b).thenRun(() -> merge(a.join(), b.join()));

// Error handling
.exceptionally(ex -> fallback())
.whenComplete((result, ex) -> log(result, ex))
```

See: `CompletableFutureDemo.java`

---

## Fork/Join

### ForkJoinPool
**When:** Recursive divide-and-conquer problems (sorting, tree traversal, parallel aggregation).
```java
class ParallelSum extends RecursiveTask<Long> {
    protected Long compute() {
        if (size <= THRESHOLD) return sumDirectly();
        ParallelSum left  = new ParallelSum(leftHalf);
        ParallelSum right = new ParallelSum(rightHalf);
        left.fork();                    // async
        return right.compute() + left.join(); // right inline, left async
    }
}
new ForkJoinPool().invoke(new ParallelSum(array));
```
- Parallel streams use the common `ForkJoinPool` internally.
- Avoid blocking calls inside tasks — they starve the pool.

See: `ForkJoinDemo.java`

---

## Thread-Local Storage

### ThreadLocal
**When:** Per-thread state that shouldn't be shared (request context, user session, transaction ID).
```java
ThreadLocal<String> ctx = new ThreadLocal<>();
ctx.set("user-123");
ctx.get(); // "user-123" only in this thread
```
- **Always remove in `finally`** when using thread pools — threads are reused and will carry stale values.
```java
try { ctx.set(value); doWork(); }
finally { ctx.remove(); }
```
- Use `InheritableThreadLocal` to propagate values to child threads.

See: `ThreadLocalDemo.java`

---

## Producer-Consumer

| Approach | File | Notes |
|----------|------|-------|
| Busy-wait (`synchronized` + `while` loop) | `ProducerConsumer.java` | Naive — avoid in production |
| `wait` / `notifyAll` | `ProducerConsumerBetter.java` | Correct but low-level |
| `ReentrantLock` + `Condition` | `ReentrantLockDemo.java` | Preferred — separate signals for producer/consumer |
| `BlockingQueue` | — | Best for production; handles all of the above internally |

---

## Lock-Free Patterns

### OT & CRDT (collaborative editing)
Two approaches to concurrent document editing without locks:
- **Operational Transformation (OT):** transform an incoming operation against concurrent operations to preserve intent. Used by Google Docs.
- **CRDT:** assign each character a unique logical timestamp so concurrent inserts always converge to the same order without coordination. Used in distributed/offline-first systems.

See: `EditorWithOutLocks.java`

---

## Setup

**Requirements:** Java 21+, Maven 3.6+

```bash
mvn compile
mvn exec:java -Dexec.mainClass="concurrency.CompletableFutureDemo"
```
