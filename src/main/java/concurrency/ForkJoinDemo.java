package concurrency;

import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.RecursiveTask;
import java.util.concurrent.RecursiveAction;
import java.util.Arrays;

public class ForkJoinDemo {

    /*
     * ForkJoinPool — specialized thread pool for divide and conquer
     *
     * Two task types:
     *   RecursiveTask<V>   — returns result (like Callable)
     *   RecursiveAction    — no result (like Runnable)
     *
     * Two key operations:
     *   fork()   — submit subtask to pool asynchronously
     *              push to current thread's deque
     *              returns immediately, does not block
     *
     *   join()   — wait for subtask result
     *              BUT if current thread has work in deque
     *              it processes that while waiting
     *              NOT the same as Future.get() which truly blocks
     *
     *   compute() — abstract method you implement
     *               decide: am I small enough to solve directly?
     *               or split further and fork?
     */

    // =========================================================================
    // DEMO 1 — RecursiveTask: parallel array sum
    // =========================================================================

    static class ParallelSum extends RecursiveTask<Long> {

        /*
         * THRESHOLD — critical tuning parameter
         *
         * Too small — too many tasks, fork/join overhead dominates
         *             millions of tiny tasks = worse than sequential
         *
         * Too large — not enough parallelism, cores underutilized
         *             one giant task on one thread
         *
         * Sweet spot — 1000 to 10000 elements per task
         *              enough work to justify fork overhead
         *              benchmark for your specific workload
         */
        private static final int THRESHOLD = 10_000;

        private final long[] array;
        private final int start;
        private final int end;

        ParallelSum(long[] array, int start, int end) {
            this.array = array;
            this.start = start;
            this.end   = end;
        }

        @Override
        protected Long compute() {
            int length = end - start;

            /*
             * BASE CASE — small enough, solve directly
             * No more forking — sequential sum
             * This is the leaf of the recursion tree
             */
            if (length <= THRESHOLD) {
                long sum = 0;
                for (int i = start; i < end; i++) {
                    sum += array[i];
                }
                return sum;
            }

            /*
             * RECURSIVE CASE — split and fork
             *
             * Split array in half
             * Fork left half  — push to current thread's deque, return immediately
             * Compute right half DIRECTLY in current thread — don't fork both
             *
             * WHY compute right directly instead of forking both?
             *   If we fork both and join both:
             *     current thread sits idle waiting for both
             *     wasteful — current thread could do the right half itself
             *
             *   Fork left, compute right:
             *     current thread works on right half immediately
             *     left half stolen by idle thread or done by current thread
             *     maximum utilization
             */
            int mid = start + length / 2;

            ParallelSum leftTask = new ParallelSum(array, start, mid);
            leftTask.fork(); // push left to deque, return immediately

            // compute right half in current thread while left runs elsewhere
            Long rightResult = new ParallelSum(array, mid, end).compute();

            /*
             * join() — get left result
             * Not like Future.get() — does not truly block
             * If left not done — current thread steals and processes
             * other tasks from its deque while waiting
             * Maximum CPU utilization
             */
            Long leftResult = leftTask.join();

            return leftResult + rightResult;
        }
    }

    // =========================================================================
    // DEMO 2 — RecursiveAction: parallel array sort (merge sort)
    // =========================================================================

    static class ParallelMergeSort extends RecursiveAction {

        private static final int THRESHOLD = 5_000;

        private final int[] array;
        private final int start;
        private final int end;

        ParallelMergeSort(int[] array, int start, int end) {
            this.array = array;
            this.start = start;
            this.end   = end;
        }

        @Override
        protected void compute() {
            int length = end - start;

            /*
             * BASE CASE — small enough, use Arrays.sort
             * Arrays.sort uses optimized DualPivotQuicksort
             * Faster than our merge sort for small arrays
             */
            if (length <= THRESHOLD) {
                Arrays.sort(array, start, end);
                return;
            }

            int mid = start + length / 2;

            ParallelMergeSort left  = new ParallelMergeSort(array, start, mid);
            ParallelMergeSort right = new ParallelMergeSort(array, mid, end);

            /*
             * invokeAll — fork both tasks, join both
             * Convenience method when you want to fork multiple tasks
             * and wait for all of them
             * Equivalent to:
             *   left.fork();
             *   right.compute();
             *   left.join();
             * But handles both symmetrically
             */
            invokeAll(left, right);

            // merge sorted halves
            merge(array, start, mid, end);
        }

        private void merge(int[] arr, int start, int mid, int end) {
            int[] temp = Arrays.copyOfRange(arr, start, end);
            int i = 0;
            int j = mid - start;
            int k = start;

            while (i < mid - start && j < end - start) {
                if (temp[i] <= temp[j]) arr[k++] = temp[i++];
                else                    arr[k++] = temp[j++];
            }
            while (i < mid - start) arr[k++] = temp[i++];
            while (j < end - start)  arr[k++] = temp[j++];
        }
    }

    // =========================================================================
    // MAIN
    // =========================================================================

    public static void main(String[] args) {

        /*
         * ForkJoinPool — create with parallelism level
         * parallelism = number of worker threads
         * Default = number of available processors
         *
         * ForkJoinPool.commonPool() — shared pool used by parallel streams
         * For production — create your own, don't share commonPool
         * commonPool blocked = parallel streams blocked everywhere
         */
        ForkJoinPool pool = new ForkJoinPool(
                Runtime.getRuntime().availableProcessors());

        // =====================================================================
        // DEMO 1 — parallel sum
        // =====================================================================
        System.out.println("=== DEMO 1: Parallel Array Sum ===\n");

        int SIZE = 10_000_000;
        long[] array = new long[SIZE];
        for (int i = 0; i < SIZE; i++) array[i] = i + 1;

        // sequential baseline
        long seqStart = System.currentTimeMillis();
        long seqSum = 0;
        for (long val : array) seqSum += val;
        long seqTime = System.currentTimeMillis() - seqStart;

        // parallel ForkJoin
        long parStart = System.currentTimeMillis();
        Long parSum = pool.invoke(new ParallelSum(array, 0, SIZE));
        long parTime = System.currentTimeMillis() - parStart;

        System.out.println("Sequential sum : " + seqSum + " in " + seqTime + "ms");
        System.out.println("Parallel sum   : " + parSum + " in " + parTime + "ms");
        System.out.println("Results match  : " + (seqSum == parSum));

        // =====================================================================
        // DEMO 2 — parallel merge sort
        // =====================================================================
        System.out.println("\n=== DEMO 2: Parallel Merge Sort ===\n");

        int SORT_SIZE = 5_000_000;
        int[] toSort = new int[SORT_SIZE];
        java.util.Random rand = new java.util.Random();
        for (int i = 0; i < SORT_SIZE; i++) toSort[i] = rand.nextInt();

        int[] seqArray = Arrays.copyOf(toSort, SORT_SIZE);
        int[] parArray = Arrays.copyOf(toSort, SORT_SIZE);

        // sequential
        long seqSortStart = System.currentTimeMillis();
        Arrays.sort(seqArray);
        long seqSortTime = System.currentTimeMillis() - seqSortStart;

        // parallel
        long parSortStart = System.currentTimeMillis();
        pool.invoke(new ParallelMergeSort(parArray, 0, SORT_SIZE));
        long parSortTime = System.currentTimeMillis() - parSortStart;

        System.out.println("Sequential sort: " + seqSortTime + "ms");
        System.out.println("Parallel sort  : " + parSortTime + "ms");
        System.out.println("Results match  : " + Arrays.equals(seqArray, parArray));

        // =====================================================================
        // DEMO 3 — parallel streams use ForkJoinPool internally
        // =====================================================================
        System.out.println("\n=== DEMO 3: Parallel Streams (ForkJoin under hood) ===\n");

        /*
         * Parallel streams — syntactic sugar over ForkJoinPool
         * Uses commonPool internally
         * Easy to use but less control
         *
         * Good for  — simple data processing pipelines
         * Bad for   — IO bound work (blocks commonPool threads)
         *             custom parallelism level
         *             production critical paths (use dedicated pool)
         */
        long streamStart = System.currentTimeMillis();
        long streamSum = java.util.stream.LongStream
                .rangeClosed(1, SIZE)
                .parallel()     // uses ForkJoinPool.commonPool() internally
                .sum();
        long streamTime = System.currentTimeMillis() - streamStart;

        System.out.println("Parallel stream sum  : " + streamSum + " in " + streamTime + "ms");

        /*
         * Run parallel stream in CUSTOM ForkJoinPool
         * Isolates from commonPool
         * Controls parallelism level
         * Production safe
         */
        long customStart = System.currentTimeMillis();
        long customSum = pool.submit(() ->
                java.util.stream.LongStream
                        .rangeClosed(1, SIZE)
                        .parallel()
                        .sum()
        ).join();
        long customTime = System.currentTimeMillis() - customStart;

        System.out.println("Custom pool stream   : " + customSum + " in " + customTime + "ms");

        pool.shutdown();
    }
}