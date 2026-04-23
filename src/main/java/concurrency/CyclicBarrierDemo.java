package concurrency;

/*Simulation with multiple steps:
        Step 1 — all threads compute their part
        ALL must finish step 1 before ANY starts step 2
        Step 2 — all threads compute their part
        ALL must finish step 2 before ANY starts step 3
        ...and so on

        CountDownLatch — need new latch per phase, clunky
        CyclicBarrier  — one barrier, resets automatically each phase
 */

import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

public class CyclicBarrierDemo {

    /*
     * CyclicBarrier — all threads meet at barrier before proceeding
     *
     * Constructor:
     *   CyclicBarrier(int parties)
     *     parties = number of threads that must call await()
     *     before barrier breaks and all are released
     *
     *   CyclicBarrier(int parties, Runnable barrierAction)
     *     barrierAction — runs ONCE when all threads arrive
     *     runs in thread of last arriving thread
     *     before any thread is released
     *     good for: aggregating results, logging phase completion,
     *               preparing next phase data
     *
     * await() — thread arrives at barrier, waits for others
     *   blocks until all parties have called await()
     *   then ALL are released simultaneously
     *   barrier resets automatically — ready for next round
     *
     * Throws BrokenBarrierException:
     *   if another thread was interrupted while waiting
     *   if barrier was reset() while threads waiting
     *   if thread timed out at barrier
     *   once broken — all waiting threads get BrokenBarrierException
     *   barrier stays broken — must create new one or reset()
     */

    // =========================================================================
    // DEMO 1 — phased simulation
    // =========================================================================

    static class PhaseWorker implements Runnable {

        private final int workerId;
        private final CyclicBarrier barrier;
        private final int phases;

        PhaseWorker(int workerId, CyclicBarrier barrier, int phases) {
            this.workerId = workerId;
            this.barrier  = barrier;
            this.phases   = phases;
        }

        @Override
        public void run() {
            try {
                for (int phase = 1; phase <= phases; phase++) {
                    // simulate work for this phase
                    Thread.sleep((long)(Math.random() * 1000));
                    System.out.println("Worker-" + workerId
                            + " completed phase " + phase);

                    /*
                     * await() — arrive at barrier
                     * Block until ALL other workers also call await()
                     * Then ALL released simultaneously
                     * Barrier resets automatically — ready for next phase
                     *
                     * Returns arrival index:
                     *   last thread to arrive returns 0
                     *   first thread to arrive returns parties-1
                     *   useful if you need to know arrival order
                     */
                    int arrivalIndex = barrier.await();

                    System.out.println("Worker-" + workerId
                            + " starting phase " + (phase + 1)
                            + " (arrival index=" + arrivalIndex + ")");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (BrokenBarrierException e) {
                /*
                 * BrokenBarrierException — barrier is in broken state
                 * Happens when:
                 *   another waiting thread was interrupted
                 *   barrier was reset() while threads waiting
                 *   thread timed out at barrier
                 *
                 * Once broken — all current and future await() calls fail
                 * Cannot recover — create new CyclicBarrier
                 */
                System.out.println("Worker-" + workerId
                        + " barrier broken — stopping");
            }
        }
    }

    public static void main(String[] args) throws InterruptedException {

        int workers = 4;
        int phases  = 3;

        // =====================================================================
        // DEMO 1 — basic phased execution with barrier action
        // =====================================================================
        System.out.println("=== DEMO 1: Phased simulation ===\n");

        /*
         * Barrier action — runs when ALL threads arrive at barrier
         * Runs ONCE per cycle, in last arriving thread
         * All other threads still blocked when it runs
         * All released only AFTER barrier action completes
         *
         * Use for:
         *   Aggregate results from all workers before next phase
         *   Log phase completion with combined stats
         *   Prepare shared data for next phase
         *   Validate state before proceeding
         */
        CyclicBarrier barrier = new CyclicBarrier(workers, () -> {
            System.out.println("\n--- ALL WORKERS AT BARRIER ---");
            System.out.println("--- Barrier action: aggregating results ---");
            System.out.println("--- All proceeding to next phase ---\n");
        });

        ExecutorService executor = Executors.newFixedThreadPool(workers);

        for (int i = 1; i <= workers; i++) {
            executor.submit(new PhaseWorker(i, barrier, phases));
        }

        executor.shutdown();
        executor.awaitTermination(30, TimeUnit.SECONDS);

        // =====================================================================
        // DEMO 2 — parallel matrix computation by rows
        // =====================================================================
        System.out.println("\n=== DEMO 2: Parallel matrix computation ===\n");

        /*
         * Matrix multiplication — each thread handles one row
         * Phase 1 — compute partial results
         * Phase 2 — normalize results
         * Must complete ALL rows of phase 1 before any normalization
         *
         * Real use case:
         *   Scientific simulations
         *   Game physics engines — all entities update position,
         *     then all detect collisions, then all resolve
         *   Machine learning — all nodes compute gradients,
         *     then all apply gradients simultaneously
         */
        int rows = 4;
        double[] results = new double[rows];

        CyclicBarrier matrixBarrier = new CyclicBarrier(rows, () -> {
            // barrier action — runs between phases
            // normalize all results together
            double max = 0;
            for (double r : results) max = Math.max(max, r);
            double finalMax = max;
            System.out.println("\nBarrier action: normalizing results, max=" + finalMax);
            for (int i = 0; i < results.length; i++) {
                results[i] = results[i] / finalMax;
            }
        });

        ExecutorService matrixExecutor = Executors.newFixedThreadPool(rows);

        for (int row = 0; row < rows; row++) {
            final int r = row;
            matrixExecutor.submit(() -> {
                try {
                    // phase 1 — compute raw result for this row
                    Thread.sleep((long)(Math.random() * 500));
                    results[r] = (r + 1) * 100.0; // simulate computation
                    System.out.println("Row " + r + " computed raw result: " + results[r]);

                    barrier.await(); // wait for all rows to finish phase 1

                    // phase 2 — use normalized results
                    System.out.println("Row " + r
                            + " normalized result: " + results[r]);

                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } catch (BrokenBarrierException e) {
                    System.out.println("Row " + r + " barrier broken");
                }
            });
        }

        matrixExecutor.shutdown();
        matrixExecutor.awaitTermination(10, TimeUnit.SECONDS);

        // =====================================================================
        // DEMO 3 — barrier with timeout
        // =====================================================================
        System.out.println("\n=== DEMO 3: Barrier with timeout ===\n");

        /*
         * await(timeout, unit) — wait up to timeout for others
         * If timeout expires before all arrive:
         *   this thread throws TimeoutException
         *   barrier enters BROKEN state
         *   all other waiting threads throw BrokenBarrierException
         *
         * Production use — prevent one slow thread from blocking forever
         * If any thread times out → entire barrier breaks → all fail fast
         * Better than hanging forever waiting for slow/dead thread
         */
        CyclicBarrier timedBarrier = new CyclicBarrier(3);
        ExecutorService timedExecutor = Executors.newFixedThreadPool(3);

        // thread 1 — fast
        timedExecutor.submit(() -> {
            try {
                Thread.sleep(100);
                System.out.println("Thread 1 at barrier");
                timedBarrier.await(2, TimeUnit.SECONDS);
                System.out.println("Thread 1 released");
            } catch (Exception e) {
                System.out.println("Thread 1 failed: " + e.getClass().getSimpleName());
            }
        });

        // thread 2 — fast
        timedExecutor.submit(() -> {
            try {
                Thread.sleep(200);
                System.out.println("Thread 2 at barrier");
                timedBarrier.await(2, TimeUnit.SECONDS);
                System.out.println("Thread 2 released");
            } catch (Exception e) {
                System.out.println("Thread 2 failed: " + e.getClass().getSimpleName());
            }
        });

        // thread 3 — too slow, times out
        timedExecutor.submit(() -> {
            try {
                Thread.sleep(5000); // takes 5 seconds, barrier timeout is 2
                System.out.println("Thread 3 at barrier");
                timedBarrier.await(2, TimeUnit.SECONDS);
                System.out.println("Thread 3 released");
            } catch (Exception e) {
                /*
                 * Thread 1 and 2 time out waiting for thread 3
                 * Barrier breaks
                 * Thread 3 eventually arrives but gets BrokenBarrierException
                 */
                System.out.println("Thread 3 failed: " + e.getClass().getSimpleName());
            }
        });

        timedExecutor.shutdown();
        timedExecutor.awaitTermination(10, TimeUnit.SECONDS);
    }
}
