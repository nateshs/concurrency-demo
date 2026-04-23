package concurrency;

/*CyclicBarrier limitations:
        Party count fixed at creation — cannot change
        All parties must participate in every phase
        Cannot add or remove threads dynamically
        No per phase control

        Real world problem:
        Phase 1 — 10 threads work
        Phase 2 — 5 of those threads done, only 5 continue
        Phase 3 — 3 new threads join
        CyclicBarrier cannot handle this — fixed party count

        Phaser — dynamic, flexible, hierarchical:

 */
import java.util.concurrent.Phaser;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

public class PhaserDemo {

    /*
     * Phaser — most powerful synchronization barrier in Java
     *
     * Advantages over CyclicBarrier:
     *   Dynamic parties — register/deregister at any time
     *   Per phase control — each thread can decide to continue or stop
     *   Hierarchical — tree of phasers for massive scale
     *   Phase number — track which phase you are in
     *   Termination — phaser can terminate automatically
     *
     * Key methods:
     *   register()            — add one party dynamically
     *   bulkRegister(n)       — add n parties at once
     *   arrive()              — arrive, do NOT wait for others
     *                           asynchronous arrival
     *   arriveAndAwaitAdvance()— arrive AND wait for all others
     *                           synchronous — like CyclicBarrier.await()
     *   arriveAndDeregister() — arrive and LEAVE — never come back
     *                           party count decremented permanently
     *   awaitAdvance(phase)   — wait for phase to complete
     *                           without arriving yourself
     *   getPhase()            — current phase number
     *   getRegisteredParties()— how many parties registered
     *   getArrivedParties()   — how many arrived this phase
     *   getUnarrivedParties() — how many still to arrive
     */

    // =========================================================================
    // DEMO 1 — basic phased execution, same as CyclicBarrier
    // =========================================================================
    static void basicDemo() throws InterruptedException {
        System.out.println("=== DEMO 1: Basic Phaser — like CyclicBarrier ===\n");

        int parties = 4;

        /*
         * Phaser(n) — create with n registered parties
         * Can also create with 0 and register dynamically
         *
         * Override onAdvance() to add barrier action
         * Called when all parties arrive at each phase
         * Return false — continue to next phase
         * Return true  — terminate phaser
         */
        Phaser phaser = new Phaser(parties) {
            @Override
            protected boolean onAdvance(int phase, int registeredParties) {
                /*
                 * Called when all parties arrive
                 * phase            — phase just completed (0, 1, 2...)
                 * registeredParties— how many still registered
                 *
                 * Return false → continue, phaser stays active
                 * Return true  → terminate, all future await calls return immediately
                 *
                 * Terminate when:
                 *   all parties deregistered (registeredParties == 0)
                 *   OR you decide based on phase number
                 */
                System.out.println("\n--- Phase " + phase
                        + " complete. Parties: " + registeredParties + " ---\n");
                return phase >= 2; // terminate after phase 2 (3 phases total: 0,1,2)
            }
        };

        ExecutorService executor = Executors.newFixedThreadPool(parties);

        for (int i = 0; i < parties; i++) {
            final int workerId = i;
            executor.submit(() -> {
                while (!phaser.isTerminated()) {
                    int phase = phaser.getPhase();

                    // do work for this phase
                    System.out.println("Worker-" + workerId
                            + " working on phase " + phase);
                    sleep(((long) (Math.random() * 500)));

                    /*
                     * arriveAndAwaitAdvance() — arrive and wait for ALL others
                     * Returns next phase number
                     * Equivalent to CyclicBarrier.await()
                     * But phaser resets automatically AND can terminate
                     */
                    phaser.arriveAndAwaitAdvance();
                }
                System.out.println("Worker-" + workerId + " done — phaser terminated");
            });
        }

        executor.shutdown();
        executor.awaitTermination(15, TimeUnit.SECONDS);
    }

    // =========================================================================
    // DEMO 2 — dynamic registration and deregistration
    // =========================================================================
    static void dynamicDemo() throws InterruptedException {
        System.out.println("\n=== DEMO 2: Dynamic parties ===\n");

        /*
         * Start with 0 parties
         * Register dynamically as threads join
         * Deregister when threads leave
         * Party count changes per phase — impossible with CyclicBarrier
         */
        Phaser phaser = new Phaser(0); // start with no parties

        // phase 0 — 4 threads participate
        System.out.println("--- Phase 0: 4 threads ---");
        for (int i = 0; i < 4; i++) {
            final int workerId = i;
            phaser.register(); // add one party dynamically
            new Thread(() -> {
                System.out.println("Worker-" + workerId + " joining phase 0");
                sleep(((long) (Math.random() * 300)));

                if (workerId >= 2) {
                    /*
                     * Workers 2 and 3 leave after phase 0
                     * arriveAndDeregister() — arrive but remove from future phases
                     * Party count decremented — these threads never participate again
                     */
                    System.out.println("Worker-" + workerId
                            + " leaving after phase 0");
                    phaser.arriveAndDeregister();
                } else {
                    // workers 0 and 1 continue to phase 1
                    phaser.arriveAndAwaitAdvance();
                    System.out.println("Worker-" + workerId + " in phase 1");

                    sleep(((long) (Math.random() * 300)));
                    phaser.arriveAndDeregister(); // leave after phase 1
                }
            }, "Worker-" + i).start();
        }

        // wait for phase 0 to complete
        phaser.awaitAdvance(0);
        System.out.println("\n--- Phase 0 complete. Registered: "
                + phaser.getRegisteredParties() + " ---");

        // phase 1 — 3 NEW threads join late
        System.out.println("\n--- Phase 1: 3 new threads join ---");
        for (int i = 4; i < 7; i++) {
            final int workerId = i;
            phaser.register(); // late registration
            new Thread(() -> {
                System.out.println("Late worker-" + workerId + " joining phase 1");
                sleep(((long) (Math.random() * 300)));
                phaser.arriveAndDeregister();
            }, "LateWorker-" + i).start();
        }

        phaser.awaitAdvance(1);
        System.out.println("\n--- Phase 1 complete. Registered: "
                + phaser.getRegisteredParties() + " ---");
    }

    // =========================================================================
    // DEMO 3 — arrive() without waiting (async arrival)
    // =========================================================================
    static void asyncArrivalDemo() throws InterruptedException {
        System.out.println("\n=== DEMO 3: Async arrival with arrive() ===\n");

        /*
         * arrive() — signal arrival but DO NOT wait for others
         * Thread continues immediately after arriving
         * Useful when thread has other work to do while waiting
         * Check phase completion separately with awaitAdvance()
         *
         * Pattern:
         *   arrive()         — signal done, keep working
         *   ...do other work...
         *   awaitAdvance(phase) — wait for others when you need to sync
         */
        Phaser phaser = new Phaser(3);

        for (int i = 0; i < 3; i++) {
            final int workerId = i;
            new Thread(() -> {
                System.out.println("Worker-" + workerId + " starting");
                sleep(((long) (Math.random() * 500)));

                int phase = phaser.getPhase();
                System.out.println("Worker-" + workerId
                        + " arrived at phase " + phase + " — not waiting");

                phaser.arrive(); // signal done, do NOT wait

                // do other work while others finish phase
                System.out.println("Worker-" + workerId
                        + " doing extra work while others finish...");
                sleep(200);

                // now actually wait for phase to complete
                phaser.awaitAdvance(phase);
                System.out.println("Worker-" + workerId
                        + " all done with phase " + phase);

                phaser.arriveAndDeregister();
            }, "Worker-" + i).start();
        }

        Thread.sleep(3000);
    }

    // =========================================================================
    // DEMO 4 — hierarchical phasers for massive scale
    // =========================================================================
    static void hierarchicalDemo() throws InterruptedException {
        System.out.println("\n=== DEMO 4: Hierarchical Phaser ===\n");

        /*
         * Problem with single Phaser at massive scale:
         *   1000 threads all calling arriveAndAwaitAdvance()
         *   All contend on single Phaser object
         *   Bottleneck
         *
         * Hierarchical Phaser — tree structure:
         *   Leaf phasers — handle subset of threads (e.g. 10 each)
         *   Root phaser  — coordinates leaf phasers
         *
         *   Leaf phase completes → leaf automatically arrives at root
         *   Root waits for all leaves → phase complete globally
         *   100 threads in 10 groups of 10 → far less contention
         *
         * Constructor: new Phaser(parent, parties)
         *   parent — root phaser
         *   When leaf phaser advances → automatically signals parent
         */
        Phaser root = new Phaser();

        // create 3 groups with their own leaf phasers
        int groups = 3;
        int threadsPerGroup = 3;

        for (int g = 0; g < groups; g++) {
            final int groupId = g;

            /*
             * Leaf phaser registered with root
             * When ALL threads in leaf arrive → leaf advances
             * → automatically signals root → root advances when all leaves done
             */
            Phaser leaf = new Phaser(root, threadsPerGroup);

            for (int t = 0; t < threadsPerGroup; t++) {
                final int threadId = t;
                new Thread(() -> {
                    System.out.println("Group-" + groupId
                            + " Thread-" + threadId + " working");
                    sleep(((long) (Math.random() * 500)));

                    // arrive at LEAF phaser — not root directly
                    // when all threads in group arrive → leaf signals root
                    leaf.arriveAndDeregister();
                    System.out.println("Group-" + groupId
                            + " Thread-" + threadId + " done");
                }).start();
            }
        }

        // root waits for all leaf phasers to complete
        root.awaitAdvance(root.getPhase());
        System.out.println("\nAll groups complete — root phaser advanced");
    }

    // =========================================================================
    // DEMO 5 — real world: multi phase data pipeline
    // =========================================================================
    static void pipelineDemo() throws InterruptedException {
        System.out.println("\n=== DEMO 5: Multi phase data pipeline ===\n");

        /*
         * ETL Pipeline:
         *   Phase 0 — EXTRACT: all workers read from source
         *   Phase 1 — TRANSFORM: only workers with valid data continue
         *             workers with no data deregister
         *   Phase 2 — LOAD: remaining workers write to destination
         *
         * Dynamic party count per phase — only Phaser can do this
         */
        int totalWorkers = 5;
        String[] data = {"valid", "invalid", "valid", "valid", "invalid"};

        Phaser phaser = new Phaser(totalWorkers) {
            @Override
            protected boolean onAdvance(int phase, int parties) {
                System.out.println("\n--- Pipeline phase " + phase
                        + " complete. Active workers: " + parties + " ---\n");
                return parties == 0; // terminate when all deregistered
            }
        };

        ExecutorService executor = Executors.newFixedThreadPool(totalWorkers);

        for (int i = 0; i < totalWorkers; i++) {
            final int workerId = i;
            final String workerData = data[workerId];

            executor.submit(() -> {
                // PHASE 0 — EXTRACT
                System.out.println("Worker-" + workerId + " extracting...");
                sleep(((long) (Math.random() * 300)));
                System.out.println("Worker-" + workerId
                        + " extracted: " + workerData);
                phaser.arriveAndAwaitAdvance();

                // PHASE 1 — TRANSFORM
                if ("invalid".equals(workerData)) {
                    /*
                     * Invalid data — this worker has nothing to load
                     * Deregister — leave pipeline
                     * Other workers continue without this one
                     */
                    System.out.println("Worker-" + workerId
                            + " has invalid data — leaving pipeline");
                    phaser.arriveAndDeregister();
                    return;
                }

                System.out.println("Worker-" + workerId + " transforming...");
                sleep(((long) (Math.random() * 300)));
                phaser.arriveAndAwaitAdvance();

                // PHASE 2 — LOAD
                System.out.println("Worker-" + workerId + " loading to DB...");
                sleep(((long) (Math.random() * 300)));
                System.out.println("Worker-" + workerId + " load complete");
                phaser.arriveAndDeregister();
            });
        }

        executor.shutdown();
        executor.awaitTermination(10, TimeUnit.SECONDS);
    }

    static void sleep(long ms) {
        try { Thread.sleep(ms); }
        catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }

    public static void main(String[] args) throws InterruptedException {
        basicDemo();
        dynamicDemo();
        asyncArrivalDemo();
        hierarchicalDemo();
        pipelineDemo();
    }
}

//CyclicBarrier vs Phaser — complete comparison:
/*
 *                    | CyclicBarrier      | Phaser
 * -------------------|--------------------|--------------------------
 * Party count        | Fixed at creation  | Dynamic — register/deregister
 * Parties per phase  | All must participate| Each thread can leave
 * New threads join   | Not possible       | register() anytime
 * Threads leave      | Not possible       | arriveAndDeregister()
 * Async arrival      | Not possible       | arrive() without waiting
 * Phase number       | Not tracked        | getPhase()
 * Termination        | Manual             | Automatic via onAdvance()
 * Hierarchical       | Not possible       | new Phaser(parent, parties)
 * Barrier action     | Constructor param  | Override onAdvance()
 * Scale              | Single object      | Tree of phasers
 * Complexity         | Simple             | Complex — more power
 *
 * Rule:
 *   Fixed parties, simple phases → CyclicBarrier
 *   Dynamic parties, threads join/leave → Phaser
 *   Massive scale (1000+ threads) → Hierarchical Phaser
 */

//Phaser method summary:
/*
 * REGISTRATION:
 *   register()              — add 1 party
 *   bulkRegister(n)         — add n parties
 *
 * ARRIVAL:
 *   arrive()                — arrive, do NOT wait (async)
 *   arriveAndAwaitAdvance() — arrive AND wait (sync, like CyclicBarrier)
 *   arriveAndDeregister()   — arrive and leave permanently
 *
 * WAITING:
 *   awaitAdvance(phase)     — wait for phase without arriving
 *
 * INSPECTION:
 *   getPhase()              — current phase number
 *   getRegisteredParties()  — total registered
 *   getArrivedParties()     — arrived this phase
 *   getUnarrivedParties()   — still to arrive
 *   isTerminated()          — is phaser done
 *
 * CONTROL:
 *   onAdvance(phase, parties) — override for barrier action + termination
 *   forceTermination()        — emergency stop
 */
