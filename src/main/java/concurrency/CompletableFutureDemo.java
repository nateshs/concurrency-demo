package concurrency;

/*
 * Future — three painful problems
 *
 * PROBLEM 1 — get() blocks, wastes thread
 *   Future<String> f = executor.submit(fetchUser(1));
 *   String result = f.get(); // thread parked here doing nothing
 *   At scale — 1000 requests = 1000 threads blocked waiting
 *   Thread pool exhausted = system down
 *
 * PROBLEM 2 — cannot chain operations
 *   fetchUser → fetchOrders → calculateTotal → sendEmail
 *   With Future:
 *     Future<User>   userFuture   = submit(fetchUser(1));
 *     User user                   = userFuture.get();    // blocks
 *     Future<Orders> orderFuture  = submit(fetchOrders(user));
 *     Orders orders               = orderFuture.get();   // blocks
 *     Sequential, blocking, wasteful
 *
 * PROBLEM 3 — cannot combine multiple Futures
 *   Wait for A AND B then do C
 *   No built in way — must manually get() both and combine
 *   Clunky, error prone
 */



/*
 * CREATION:
 *   supplyAsync(Supplier, executor) — async task with result
 *   runAsync(Runnable, executor)    — async task no result
 *   completedFuture(value)          — already completed future
 *
 * CHAINING (transform result):
 *   thenApply(Function)      — transform, same thread
 *   thenApplyAsync(Function) — transform, executor thread
 *   thenCompose(Function)    — flatMap, next step returns CF
 *   thenAccept(Consumer)     — consume, no further result
 *   thenRun(Runnable)        — run after, no access to result
 *
 * COMBINING:
 *   thenCombine(other, BiFunction) — combine two CF results
 *   allOf(cf1, cf2, ...)           — wait for ALL, no result
 *   anyOf(cf1, cf2, ...)           — first one wins
 *
 * EXCEPTION HANDLING:
 *   exceptionally(Function)        — catch, return fallback
 *   handle(BiFunction<T,Ex,R>)     — always runs, transform or recover
 *   whenComplete(BiConsumer<T,Ex>) — always runs, side effects only
 *
 * BLOCKING (avoid in production hot path):
 *   get()                          — block, throws checked exception
 *   get(timeout, unit)             — block with deadline
 *   join()                         — block, throws unchecked exception
 *   isDone()                       — non blocking check
 */

import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

public class CompletableFutureDemo {

    static ExecutorService executor = Executors.newFixedThreadPool(
            Runtime.getRuntime().availableProcessors());

    /*
     * Simulate async services
     * Each returns CompletableFuture — caller does not block
     * Result delivered via callback when ready
     */
    static CompletableFuture<String> fetchUser(int userId) {
        return CompletableFuture.supplyAsync(() -> {
            System.out.println(Thread.currentThread().getName()
                    + " fetching user " + userId);
            sleep(500);
            return "User-" + userId;
        }, executor);
    }

    static CompletableFuture<String> fetchOrders(String user) {
        return CompletableFuture.supplyAsync(() -> {
            System.out.println(Thread.currentThread().getName()
                    + " fetching orders for " + user);
            sleep(500);
            return "Orders-for-" + user;
        }, executor);
    }

    static CompletableFuture<String> fetchRecommendations(String user) {
        return CompletableFuture.supplyAsync(() -> {
            System.out.println(Thread.currentThread().getName()
                    + " fetching recommendations for " + user);
            sleep(700);
            return "Recommendations-for-" + user;
        }, executor);
    }

    static CompletableFuture<Double> calculateTotal(String orders) {
        return CompletableFuture.supplyAsync(() -> {
            System.out.println(Thread.currentThread().getName()
                    + " calculating total for " + orders);
            sleep(300);
            return 299.99;
        }, executor);
    }

    public static void main(String[] args) throws Exception {

        // =====================================================================
        // DEMO 1 — supplyAsync vs runAsync
        // =====================================================================
        System.out.println("=== DEMO 1: supplyAsync vs runAsync ===\n");

        /*
         * supplyAsync — runs Supplier<T>, returns result
         *               like Callable — has return value
         *
         * runAsync    — runs Runnable, no result
         *               like Runnable — fire and forget
         *
         * Both accept optional Executor
         * Without executor — uses ForkJoinPool.commonPool()
         * ALWAYS pass your own executor in production
         * commonPool is shared — other code can starve your tasks
         */
        CompletableFuture<String> supply = CompletableFuture.supplyAsync(
                () -> "result from supply", executor);

        CompletableFuture<Void> run = CompletableFuture.runAsync(
                () -> System.out.println("fire and forget"), executor);

        System.out.println("supplyAsync result: " + supply.get());
        run.get(); // just wait for completion, no result

        // =====================================================================
        // DEMO 2 — thenApply, thenAccept, thenRun (chaining)
        // =====================================================================
        System.out.println("\n=== DEMO 2: Chaining with thenApply ===\n");

        /*
         * thenApply  — transform result, like map()
         *              Function<T, R> — takes result, returns new result
         *              chain continues with new result
         *
         * thenAccept — consume result, no further chaining
         *              Consumer<T> — takes result, returns void
         *
         * thenRun    — run after completion, no access to result
         *              Runnable — no input, no output
         *
         * KEY INSIGHT — no thread is blocked waiting
         * Each step runs in a thread ONLY when previous step completes
         * Thread released immediately after each step
         * No thread parked waiting like Future.get()
         */
        CompletableFuture<Void> pipeline = fetchUser(1)
                /*
                 * thenCompose — flatMap for CompletableFuture
                 * Use when next step ITSELF returns CompletableFuture
                 * Flattens nested CompletableFuture<CompletableFuture<T>>
                 * into CompletableFuture<T>
                 *
                 * thenApply would give CompletableFuture<CompletableFuture<Orders>>
                 * thenCompose gives CompletableFuture<Orders> — correct
                 */
                .thenCompose(user -> fetchOrders(user))

                /*
                 * thenApply — transform result synchronously
                 * Simple transformation, not another async call
                 * Runs in same thread that completed previous stage
                 */
                .thenApply(orders -> orders.toUpperCase())

                /*
                 * thenAccept — terminal operation, consume result
                 * No further chaining after this
                 */
                .thenAccept(orders ->
                        System.out.println("Final orders: " + orders))

                /*
                 * thenRun — runs after everything, no access to result
                 * Good for cleanup, logging, metrics
                 */
                .thenRun(() ->
                        System.out.println("Pipeline complete"));

        pipeline.get(); // wait for entire chain to complete

        // =====================================================================
        // DEMO 3 — thenApplyAsync vs thenApply
        // =====================================================================
        System.out.println("\n=== DEMO 3: Async vs sync chaining ===\n");

        /*
         * thenApply      — runs in thread that completed previous stage
         *                  or calling thread if already complete
         *                  no thread switch, slightly faster
         *                  use for cheap transformations
         *
         * thenApplyAsync — always runs in executor thread pool
         *                  thread switch overhead
         *                  use for expensive operations
         *                  prevents blocking completing thread
         *
         * Same distinction applies to:
         *   thenCompose  vs thenComposeAsync
         *   thenAccept   vs thenAcceptAsync
         *   thenRun      vs thenRunAsync
         */
        fetchUser(2)
                .thenApply(user -> user + "-transformed")       // cheap, same thread
                .thenApplyAsync(user -> user + "-heavy",        // expensive, new thread
                        executor)
                .thenAccept(System.out::println)
                .get();

        // =====================================================================
        // DEMO 4 — thenCombine (combine two independent futures)
        // =====================================================================
        System.out.println("\n=== DEMO 4: Combining independent futures ===\n");

        /*
         * User profile page needs:
         *   orders          — from order service
         *   recommendations — from recommendation service
         *
         * Both are INDEPENDENT — no reason to run sequentially
         * Run in parallel, combine when both done
         *
         * thenCombine — run two futures in parallel
         *               when BOTH complete, combine results
         *               BiFunction<T, U, V> — takes both results, returns combined
         *
         * Total time = max(orders, recommendations) not sum
         */
        long start = System.currentTimeMillis();

        CompletableFuture<String> ordersFuture =
                fetchUser(3).thenCompose(user -> fetchOrders(user));

        CompletableFuture<String> recommendationsFuture =
                fetchUser(3).thenCompose(user -> fetchRecommendations(user));

        /*
         * Both running in parallel right now
         * thenCombine fires when BOTH complete
         * Neither blocks the other
         */
        String combined = ordersFuture
                .thenCombine(recommendationsFuture,
                        (orders, recs) -> "Page{orders=" + orders
                                + ", recs=" + recs + "}")
                .get();

        long elapsed = System.currentTimeMillis() - start;
        System.out.println("Combined: " + combined);
        System.out.println("Time: " + elapsed + "ms (parallel, not sequential)");

        // =====================================================================
        // DEMO 5 — allOf (wait for all)
        // =====================================================================
        System.out.println("\n=== DEMO 5: allOf — wait for all futures ===\n");

        /*
         * allOf — wait for ALL futures to complete
         * Returns CompletableFuture<Void> — no direct result
         * Must manually collect results from each future after
         *
         * Like CountDownLatch but for CompletableFuture
         * All run in parallel, allOf waits for slowest
         */
        List<CompletableFuture<String>> allFutures = Arrays.asList(
                fetchUser(1),
                fetchUser(2),
                fetchUser(3),
                fetchUser(4),
                fetchUser(5)
        );

        CompletableFuture<Void> allDone = CompletableFuture.allOf(
                allFutures.toArray(new CompletableFuture[0]));

        /*
         * After allOf completes, collect results
         * Each future is already done — get() returns immediately, no blocking
         */
        List<String> results = allDone.thenApply(v ->
                        allFutures.stream()
                                .map(f -> f.join()) // join() = get() without checked exception
                                .collect(Collectors.toList()))
                .get();

        System.out.println("All results: " + results);

        // =====================================================================
        // DEMO 6 — anyOf (first one wins)
        // =====================================================================
        System.out.println("\n=== DEMO 6: anyOf — first future wins ===\n");

        /*
         * anyOf — completes when ANY one future completes
         * Returns result of first completed future
         * Other futures continue running — cannot be cancelled
         *
         * Real use case:
         *   Query multiple replica DB servers
         *   Use result from whichever responds first
         *   Reduces tail latency dramatically
         *
         *   Hedged requests — same pattern used by Google, Amazon
         *   Send same request to 2-3 servers
         *   Use first response
         *   P99 latency drops significantly
         */
        CompletableFuture<Object> fastest = CompletableFuture.anyOf(
                fetchUser(10),
                fetchUser(11),
                fetchUser(12)
        );

        System.out.println("Fastest result: " + fastest.get());

        // =====================================================================
        // DEMO 7 — exception handling
        // =====================================================================
        System.out.println("\n=== DEMO 7: Exception handling ===\n");

        /*
         * exceptionally — handle exception, provide fallback value
         *                 like catch block in sync code
         *                 chain continues with fallback value
         *
         * handle        — runs whether success OR failure
         *                 BiFunction<T, Throwable, R>
         *                 one of T or Throwable will be null
         *                 like finally but with access to both result and exception
         *
         * whenComplete  — like handle but cannot transform result
         *                 BiConsumer<T, Throwable>
         *                 good for logging, metrics — side effects only
         */
        CompletableFuture<Object> withFallback = CompletableFuture
                .supplyAsync(() -> {
                    throw new RuntimeException("Service unavailable");
                }, executor)
                /*
                 * exceptionally — catches exception, returns fallback
                 * If no exception — skipped entirely
                 */
                .exceptionally(ex -> {
                    System.out.println("Caught: " + ex.getMessage());
                    return "fallback-value";
                });

        System.out.println("With fallback: " + withFallback.get());

        /*
         * handle — runs always, inspect both result and exception
         */
        CompletableFuture<Object> handled = CompletableFuture
                .supplyAsync(() -> {
                    throw new RuntimeException("DB connection failed");
                }, executor)
                .handle((result, ex) -> {
                    if (ex != null) {
                        System.out.println("handle caught: " + ex.getMessage());
                        return "default-from-handle";
                    }
                    return result;
                });

        System.out.println("Handled: " + handled.get());

        // =====================================================================
        // DEMO 8 — real world pipeline
        // =====================================================================
        System.out.println("\n=== DEMO 8: Real world pipeline ===\n");

        /*
         * E-commerce order flow:
         *   1. Fetch user
         *   2. Fetch orders (depends on user)
         *   3. Calculate total (depends on orders)
         *   4. Fetch recommendations in PARALLEL with 2+3
         *   5. Combine total + recommendations for final page
         *
         * Fully async, non blocking
         * No thread parked waiting at any step
         */
        long pipelineStart = System.currentTimeMillis();

        CompletableFuture<String> userFuture = fetchUser(42);

        // chain order flow — sequential dependency
        CompletableFuture<Double> totalFuture = userFuture
                .thenCompose(user -> fetchOrders(user))
                .thenCompose(orders -> calculateTotal(orders));

        // fetch recommendations in parallel — independent of order flow
        CompletableFuture<String> recsFuture = userFuture
                .thenCompose(user -> fetchRecommendations(user));

        // combine when both done
        String finalPage = totalFuture
                .thenCombine(recsFuture,
                        (total, recs) -> "Page{total=" + total
                                + ", recs=" + recs + "}")
                .exceptionally(ex -> "Error page: " + ex.getMessage())
                .get();

        long pipelineElapsed = System.currentTimeMillis() - pipelineStart;
        System.out.println("Final page  : " + finalPage);
        System.out.println("Total time  : " + pipelineElapsed + "ms");
        System.out.println("Sequential  : would have been ~2500ms");

        executor.shutdown();
        executor.awaitTermination(10, TimeUnit.SECONDS);
    }

    static void sleep(long ms) {
        try { Thread.sleep(ms); }
        catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }
}
