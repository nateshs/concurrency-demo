package concurrency;

/* Request comes in → Thread A handles it
Request comes in → Thread B handles it

Each thread needs:
current user context
transaction ID
database connection
request ID for logging

Options:
        1. Pass as parameter to every method — pollutes every signature
  2. Shared variable — race condition, threads overwrite each other
  3. ThreadLocal — each thread has its own private copy

 */

import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

public class ThreadLocalDemo {

    /*
     * ThreadLocal<T> — per thread storage
     *
     * Each thread that accesses ThreadLocal gets its OWN independent copy
     * No sharing, no synchronization needed
     * One thread cannot see another thread's value
     *
     * Think of it as a Map<Thread, T> internally:
     *   set(value) → map.put(currentThread, value)
     *   get()      → map.get(currentThread)
     *   remove()   → map.remove(currentThread)
     *
     * Actually stored in Thread object itself:
     *   Thread has field ThreadLocalMap threadLocals
     *   ThreadLocal is just the key
     *   Value stored IN the thread, not in ThreadLocal object
     */
    private static final ThreadLocal<String> requestId =
            ThreadLocal.withInitial(() -> {
                /*
                 * withInitial — supplier called ONCE per thread
                 * on first get() if no value set yet
                 * Each thread gets its own initial value
                 * Lazy — only created when thread first accesses it
                 */
                return "no-request";
            });

    private static final ThreadLocal<String> currentUser =
            ThreadLocal.withInitial(() -> "anonymous");

    // =========================================================================
    // DEMO 1 — basic per thread isolation
    // =========================================================================
    static void basicDemo() throws InterruptedException {
        System.out.println("=== DEMO 1: Per thread isolation ===\n");

        Runnable task = () -> {
            String threadName = Thread.currentThread().getName();

            // each thread sets its own value
            requestId.set(UUID.randomUUID().toString());
            currentUser.set("user-for-" + threadName);

            // simulate calling multiple methods
            // requestId and currentUser available anywhere
            // without passing as parameters
            methodA();
            methodB();
            methodC();

            /*
             * CRITICAL — always remove() in finally
             *
             * Thread pools REUSE threads
             * Without remove():
             *   Thread finishes request → returns to pool
             *   Next request picks up thread
             *   ThreadLocal still has PREVIOUS request's value
             *   Data leak between requests
             *   Security risk — wrong user context
             *   Hardest bug to find in production
             *
             * Always treat ThreadLocal like a lock:
             *   set() → try { ... } finally { remove() }
             */
            requestId.remove();
            currentUser.remove();
        };

        Thread t1 = new Thread(task, "Thread-1");
        Thread t2 = new Thread(task, "Thread-2");
        Thread t3 = new Thread(task, "Thread-3");

        t1.start(); t2.start(); t3.start();
        t1.join();  t2.join();  t3.join();
    }

    static void methodA() {
        // access requestId without it being passed as parameter
        System.out.println(Thread.currentThread().getName()
                + " methodA requestId=" + requestId.get());
    }

    static void methodB() {
        System.out.println(Thread.currentThread().getName()
                + " methodB user=" + currentUser.get());
    }

    static void methodC() {
        // deep in call stack — still accessible, no parameter passing
        System.out.println(Thread.currentThread().getName()
                + " methodC requestId=" + requestId.get()
                + " user=" + currentUser.get());
    }

    // =========================================================================
    // DEMO 2 — thread pool danger without remove()
    // =========================================================================
    static void threadPoolDangerDemo() throws InterruptedException {
        System.out.println("\n=== DEMO 2: Thread pool danger without remove() ===\n");

        /*
         * Fixed pool of 2 threads
         * Submit 4 tasks — threads are reused
         * First 2 tasks set value and DO NOT remove
         * Second 2 tasks get STALE value from first tasks
         * Data leak — wrong request context
         */
        ExecutorService executor = Executors.newFixedThreadPool(2);
        ThreadLocal<String> leaky = new ThreadLocal<>();

        // first round — set value, no remove
        for (int i = 1; i <= 2; i++) {
            final int taskId = i;
            executor.submit(() -> {
                leaky.set("request-" + taskId);
                System.out.println(Thread.currentThread().getName()
                        + " task " + taskId + " set value: " + leaky.get());
                // NO remove() — intentionally leaking
            });
        }

        Thread.sleep(500); // let first round complete

        // second round — threads reused, stale values present
        for (int i = 3; i <= 4; i++) {
            final int taskId = i;
            executor.submit(() -> {
                /*
                 * These tasks never called set()
                 * But they get stale value from previous tasks
                 * Because same thread is reused
                 * This is the bug — task 3 sees request-1's context
                 */
                System.out.println(Thread.currentThread().getName()
                        + " task " + taskId
                        + " sees stale value: " + leaky.get()
                        + " ← WRONG, should be null");
            });
        }

        executor.shutdown();
        executor.awaitTermination(5, TimeUnit.SECONDS);
    }

    // =========================================================================
    // DEMO 3 — correct pattern with try/finally
    // =========================================================================
    static void correctPatternDemo() throws InterruptedException {
        System.out.println("\n=== DEMO 3: Correct pattern with try/finally ===\n");

        ExecutorService executor = Executors.newFixedThreadPool(2);
        ThreadLocal<String> safe = new ThreadLocal<>();

        for (int i = 1; i <= 4; i++) {
            final int taskId = i;
            executor.submit(() -> {
                /*
                 * CORRECT PATTERN — always remove in finally
                 * Treat exactly like lock.lock() → try/finally → unlock()
                 *
                 * set()    → try {
                 *              use ThreadLocal
                 *            } finally {
                 *              remove() ← guaranteed, even if exception
                 *            }
                 */
                safe.set("request-" + taskId);
                try {
                    System.out.println(Thread.currentThread().getName()
                            + " task " + taskId
                            + " value: " + safe.get());
                    Thread.sleep(100);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    safe.remove(); // always clean up
                }
            });
        }

        executor.shutdown();
        executor.awaitTermination(5, TimeUnit.SECONDS);
    }

    // =========================================================================
    // DEMO 4 — InheritableThreadLocal: child threads inherit parent value
    // =========================================================================
    static void inheritableDemo() throws InterruptedException {
        System.out.println("\n=== DEMO 4: InheritableThreadLocal ===\n");

        /*
         * InheritableThreadLocal — child thread inherits parent's value
         * at the time of child thread creation
         *
         * Use case:
         *   Request comes in → set requestId on main thread
         *   Main thread spawns child threads for parallel work
         *   Child threads need same requestId for distributed tracing
         *
         * LIMITATION with thread pools:
         *   Thread pool threads created at startup
         *   NOT when request comes in
         *   Inheritance happens at thread CREATION not task submission
         *   Child pool threads inherit nothing from request thread
         *
         *   Fix → use TransmittableThreadLocal (TTL) library
         *          designed specifically for thread pools
         *          used heavily in distributed tracing (SkyWalking, etc)
         */
        InheritableThreadLocal<String> traceId = new InheritableThreadLocal<>();

        traceId.set("trace-abc-123");
        System.out.println("Parent set traceId: " + traceId.get());

        Thread child = new Thread(() -> {
            // inherits parent's value at creation time
            System.out.println("Child inherited traceId: " + traceId.get());

            // child can override without affecting parent
            traceId.set("child-override");
            System.out.println("Child overrode to: " + traceId.get());
        });

        child.start();
        child.join();

        // parent unaffected by child's override
        System.out.println("Parent still has: " + traceId.get());
        traceId.remove();
    }

    // =========================================================================
    // DEMO 5 — real world: request context without parameter passing
    // =========================================================================

    /*
     * Real world pattern — web framework style
     * Request comes in → middleware sets context
     * Business logic reads context anywhere in call stack
     * Response sent → middleware cleans up
     *
     * This is exactly how:
     *   Spring Security stores SecurityContext (current user)
     *   MDC in Log4j/SLF4J stores requestId for logging
     *   Hibernate stores current Session (DB connection)
     *   Spring @Transactional stores current transaction
     */
    static class RequestContext {
        private static final ThreadLocal<RequestContext> context =
                new ThreadLocal<>();

        private final String requestId;
        private final String userId;
        private final long   startTime;

        RequestContext(String requestId, String userId) {
            this.requestId = requestId;
            this.userId    = userId;
            this.startTime = System.currentTimeMillis();
        }

        static void set(RequestContext ctx)  { context.set(ctx);    }
        static RequestContext get()          { return context.get(); }
        static void clear()                  { context.remove();     }

        long elapsedMs() {
            return System.currentTimeMillis() - startTime;
        }

        @Override
        public String toString() {
            return "RequestContext{requestId='" + requestId
                    + "', userId='" + userId + "'}";
        }
    }

    static void handleRequest(String requestId, String userId) {
        // middleware sets context
        RequestContext.set(new RequestContext(requestId, userId));
        try {
            // business logic — no parameters passed
            validateUser();
            processOrder();
            sendResponse();
            System.out.println(Thread.currentThread().getName()
                    + " request completed in "
                    + RequestContext.get().elapsedMs() + "ms");
        } finally {
            RequestContext.clear(); // middleware cleans up
        }
    }

    static void validateUser() {
        // deep in call stack — context available without parameters
        RequestContext ctx = RequestContext.get();
        System.out.println(Thread.currentThread().getName()
                + " validating user: " + ctx.userId);
    }

    static void processOrder() {
        RequestContext ctx = RequestContext.get();
        System.out.println(Thread.currentThread().getName()
                + " processing order for: " + ctx.userId
                + " requestId: " + ctx.requestId);
    }

    static void sendResponse() {
        RequestContext ctx = RequestContext.get();
        System.out.println(Thread.currentThread().getName()
                + " sending response for requestId: " + ctx.requestId);
    }

    static void requestContextDemo() throws InterruptedException {
        System.out.println("\n=== DEMO 5: Real world request context ===\n");

        ExecutorService executor = Executors.newFixedThreadPool(3);

        executor.submit(() -> handleRequest("req-001", "alice"));
        executor.submit(() -> handleRequest("req-002", "bob"));
        executor.submit(() -> handleRequest("req-003", "charlie"));

        executor.shutdown();
        executor.awaitTermination(5, TimeUnit.SECONDS);
    }

    public static void main(String[] args) throws InterruptedException {
        basicDemo();
        threadPoolDangerDemo();
        correctPatternDemo();
        inheritableDemo();
        requestContextDemo();
    }
}
