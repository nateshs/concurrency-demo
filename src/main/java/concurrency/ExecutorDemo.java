package concurrency;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * CPU bound tasks (computation)   → FixedThreadPool(nCores)
 * IO bound tasks (network, disk)  → FixedThreadPool(nCores * 2) or Cached
 * Short burst tasks               → CachedThreadPool (careful — unbounded)
 * Sequential ordered tasks        → SingleThreadExecutor
 * Periodic / delayed tasks        → ScheduledThreadPool
 * Production high load system     → ThreadPoolExecutor (custom, full control)
 */

public class ExecutorDemo {

    public static void main(String[] args) throws InterruptedException {

        /*
         * FIXED THREAD POOL
         * -----------------
         * N threads always alive
         * Tasks queue up when all threads busy
         * Good for CPU bound tasks — N = number of CPU cores
         * Good for controlled resource usage
         *
         * Runtime.getRuntime().availableProcessors()
         * gives you number of cores — use this for CPU bound work
         */
        ExecutorService fixed = Executors.newFixedThreadPool(4);

        for (int i = 1; i <= 10; i++) {
            int taskId = i;
            fixed.execute(() -> {
            System.out.println(Thread.currentThread().getName()
                    + " executing task " + taskId);
            try { Thread.sleep(500); }
            catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        });
        }

        /*
         * 10 tasks, 4 threads
         * First 4 tasks start immediately
         * Tasks 5-10 queue up
         * As threads finish, they pick next task from queue
         * Thread reused — no creation cost per task
         */

        /*
         * ALWAYS shutdown executor
         * Without shutdown — JVM never exits
         * Threads stay alive waiting for more tasks forever
         *
         * shutdown()         — stop accepting new tasks
         *                      let running tasks finish
         * shutdownNow()      — interrupt running tasks immediately
         *                      use only for emergency
         * awaitTermination() — block until all tasks done or timeout
         */
        fixed.shutdown();
        fixed.awaitTermination(10, java.util.concurrent.TimeUnit.SECONDS);

        System.out.println("\n--- CACHED THREAD POOL ---");

        /*
         * CACHED THREAD POOL
         * ------------------
         * Creates new threads as needed
         * Reuses idle threads if available
         * Idle threads die after 60 seconds
         * No queue — task gets thread immediately or new thread created
         *
         * Good for  — many short lived tasks, IO bound work
         * Dangerous — unbounded thread creation under high load
         *             10,000 requests = 10,000 threads = OOM
         * Never use in production without load control upstream
         */
        ExecutorService cached = Executors.newCachedThreadPool();
        for (int i = 1; i <= 5; i++) {
            int taskId = i;
            cached.execute(() ->
            System.out.println(Thread.currentThread().getName()
                    + " task " + taskId));
        }
        cached.shutdown();
        cached.awaitTermination(5, java.util.concurrent.TimeUnit.SECONDS);

        System.out.println("\n--- SINGLE THREAD EXECUTOR ---");

        /*
         * SINGLE THREAD EXECUTOR
         * ----------------------
         * Exactly one thread
         * Tasks execute sequentially in submission order
         * If thread dies — automatically replaced
         *
         * Good for — ordered task processing
         *            event loop pattern
         *            anything that must not run concurrently
         *
         * Real use — database write serialization
         *            UI event processing
         *            audit log writing
         */
        ExecutorService single = Executors.newSingleThreadExecutor();
        for (int i = 1; i <= 5; i++) {
            int taskId = i;
            single.execute(() ->
            System.out.println(Thread.currentThread().getName()
                    + " task " + taskId));
        }
        single.shutdown();
        single.awaitTermination(5, java.util.concurrent.TimeUnit.SECONDS);

        System.out.println("\n--- SCHEDULED THREAD POOL ---");

        /*
         * SCHEDULED THREAD POOL
         * ---------------------
         * Run tasks after delay or periodically
         *
         * Good for — health checks, cache refresh,
         *            cleanup jobs, retry with backoff
         */
        java.util.concurrent.ScheduledExecutorService scheduled =
        Executors.newScheduledThreadPool(2);

        // run once after 1 second delay
        scheduled.schedule(
            () -> System.out.println("Delayed task executed"),
        1, java.util.concurrent.TimeUnit.SECONDS);

        // run every 2 seconds starting after 1 second
        scheduled.scheduleAtFixedRate(
            () -> System.out.println("Periodic task executed"),
        1, 2, java.util.concurrent.TimeUnit.SECONDS);

        Thread.sleep(7000); // let it run a few times
        scheduled.shutdown();
    }
}