package concurrency;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public class CallableFutureDemo {

    /*
     * Simulate fetching user data from DB
     * Returns result — impossible with Runnable
     * Throws checked exception — impossible with Runnable
     */
    static Callable<String> fetchUser(int userId) {
        // You can replace this with lambda. see next function.
        // keeping this just for reference
        return new Callable<String>() {
            @Override
            public String call() throws Exception {
                System.out.println(Thread.currentThread().getName()
                        + " fetching user " + userId);
                Thread.sleep(1000); // simulate DB call
                if (userId < 0) {
                    throw new IllegalArgumentException("Invalid userId: " + userId);
                }
                return "User-" + userId; // return result
            }
        };
    }

    public static void main(String[] args) {
        ExecutorService executor = Executors.newFixedThreadPool(
                Runtime.getRuntime().availableProcessors());

        // =====================================================================
        // DEMO 1 — basic Callable and Future
        // =====================================================================
        System.out.println("=== DEMO 1: Basic Callable + Future ===\n");

        /*
         * submit() — accepts Callable, returns Future immediately
         * Task runs in background thread
         * Main thread continues — does not block here
         */
        Future<String> future = executor.submit(fetchUser(1));

        System.out.println("Task submitted — main thread continues");
        System.out.println("Doing other work while task runs...");

        try {
            /*
             * get() — blocks main thread until result ready
             * Returns result of Callable.call()
             * Throws ExecutionException if task threw exception
             *   wrapped — must call getCause() to get original
             * Throws InterruptedException if waiting thread interrupted
             */
            String result = future.get();
            System.out.println("Result: " + result);
        } catch (ExecutionException e) {
            /*
             * ExecutionException wraps whatever exception task threw
             * Always call getCause() to get original exception
             * Log original, not wrapper
             */
            System.out.println("Task failed: " + e.getCause().getMessage());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        // =====================================================================
        // DEMO 2 — Future with timeout
        // =====================================================================
        System.out.println("\n=== DEMO 2: Future with timeout ===\n");

        Future<String> slowFuture = executor.submit(fetchUser(2));

        try {
            /*
             * get(timeout, unit) — block up to timeout
             * Task takes 1000ms, we wait only 500ms
             * TimeoutException thrown — task still running in background
             *
             * Production critical — never call get() without timeout
             * get() without timeout blocks forever if task hangs
             * One hung task blocks calling thread forever
             * At scale = thread pool exhaustion = system down
             */
            String result = slowFuture.get(500, TimeUnit.MILLISECONDS);
            System.out.println("Result: " + result);
        } catch (TimeoutException e) {
            System.out.println("Task timed out — cancelling");
            /*
             * cancel(true) — interrupt running task
             * cancel(false) — let running task finish but dont return result
             * returns true if successfully cancelled
             * returns false if task already completed or already cancelled
             */
            slowFuture.cancel(true);
        } catch (ExecutionException e) {
            System.out.println("Task failed: " + e.getCause().getMessage());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        // =====================================================================
        // DEMO 3 — multiple Futures, parallel execution
        // =====================================================================
        System.out.println("\n=== DEMO 3: Multiple Futures in parallel ===\n");

        /*
         * Submit all tasks first — all start running in parallel
         * Then collect results
         *
         * WRONG pattern — submit and immediately get():
         *   future1 = submit(task1); result1 = future1.get(); // waits
         *   future2 = submit(task2); result2 = future2.get(); // waits
         *   Sequential — no parallelism benefit
         *
         * RIGHT pattern — submit all, then get all:
         *   future1 = submit(task1);  // starts
         *   future2 = submit(task2);  // starts
         *   future3 = submit(task3);  // starts
         *   result1 = future1.get();  // collect
         *   result2 = future2.get();  // collect
         *   result3 = future3.get();  // collect
         *   All three ran in parallel
         */
        List<Future<String>> futures = new ArrayList<>();

        // submit all — all start running in parallel immediately
        for (int i = 1; i <= 5; i++) {
            futures.add(executor.submit(fetchUser(i)));
        }

        System.out.println("All 5 tasks submitted and running in parallel");

        // collect all results
        for (Future<String> f : futures) {
            try {
                // each get() waits for that specific task
                // total wait = slowest task, not sum of all tasks
                System.out.println("Got: " + f.get(5, TimeUnit.SECONDS));
            } catch (TimeoutException e) {
                System.out.println("Task timed out");
                f.cancel(true);
            } catch (ExecutionException e) {
                System.out.println("Task failed: " + e.getCause().getMessage());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        // =====================================================================
        // DEMO 4 — exception handling
        // =====================================================================
        System.out.println("\n=== DEMO 4: Exception handling ===\n");

        /*
         * Task throws exception — userId = -1
         * Exception stored inside Future
         * get() rethrows wrapped in ExecutionException
         * Task failure does NOT affect other tasks or thread pool
         * Thread returns to pool after exception — pool healthy
         */
        Future<String> failingFuture = executor.submit(fetchUser(-1));

        try {
            failingFuture.get();
        } catch (ExecutionException e) {
            System.out.println("Caught task exception: " + e.getCause().getMessage());
            System.out.println("Thread pool still healthy — other tasks unaffected");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        // =====================================================================
        // DEMO 5 — isDone() non blocking check
        // =====================================================================
        System.out.println("\n=== DEMO 5: isDone() non blocking poll ===\n");

        Future<String> polledFuture = executor.submit(fetchUser(99));

        /*
         * isDone() — non blocking, returns immediately
         * true  = task complete (success OR exception OR cancelled)
         * false = task still running
         *
         * Use when you want to do other work while waiting
         * Instead of blocking on get()
         */
        while (!polledFuture.isDone()) {
            System.out.println("Task not done yet, doing other work...");
            try { Thread.sleep(200); }
            catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }

        try {
            System.out.println("Task done! Result: " + polledFuture.get());
        } catch (ExecutionException | InterruptedException e) {
            System.out.println("Task failed: " + e.getMessage());
        }

        // always shutdown
        executor.shutdown();
        try {
            executor.awaitTermination(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}